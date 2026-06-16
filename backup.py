import json
import os
import re
import signal
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
import botocore.exceptions
from fastapi import FastAPI
import uvicorn


EXCLUDES = [
    "/.accesslog",
    "/.stats",
    "/.config",
    "/.trash",
    "/last-backup-start.timestamp",
    "/last-backup-finish.timestamp",
]
USAGE_BUCKET_NAME = "sandbox-usage"

force_sync = threading.Event()
app = FastAPI()


@app.get("/api/v1/last_time")
def get_last_time():
    dst = os.environ["BKUP_DST"]
    start_file = os.path.join(dst, "last-backup-start.timestamp")
    finish_file = os.path.join(dst, "last-backup-finish.timestamp")

    start_time = None
    if os.path.exists(start_file):
        try:
            mtime = os.path.getmtime(start_file)
            start_time = datetime.fromtimestamp(mtime, tz=timezone.utc).isoformat()
        except Exception:
            pass

    end_time = None
    if os.path.exists(finish_file):
        try:
            mtime = os.path.getmtime(finish_file)
            end_time = datetime.fromtimestamp(mtime, tz=timezone.utc).isoformat()
        except Exception:
            pass

    return {"start_time": start_time, "end_time": end_time}


@app.post("/api/v1/trigger")
def trigger_sync():
    force_sync.set()
    return {"message": "Backup triggered"}


def signal_sync(signum, _frame):
    force_sync.set()


def rsync_cmd(src, dst, dry_run=False):
    cmd = ["rsync", "-a", "--delete", "--numeric-ids"]
    if dry_run:
        cmd += ["--dry-run", "--stats", "--itemize-changes"]
    for item in EXCLUDES:
        cmd.append(f"--exclude={item}")
    cmd += [src.rstrip("/") + "/", dst.rstrip("/") + "/"]
    return cmd


def run(cmd):
    return subprocess.run(
        cmd,
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ).stdout


def extract_value(output, name):
    match = re.search(rf"^{re.escape(name)}:\s+([0-9,]+)", output, re.MULTILINE)
    if not match:
        return 0
    return int(match.group(1).replace(",", ""))


def extract_billable_stats(output):
    transferred_files = extract_value(output, "Number of regular files transferred")
    transferred_bytes = extract_value(output, "Total transferred file size")
    total_files = extract_value(output, "Number of files")
    total_bytes = extract_value(output, "Total file size")
    deleted_items = sum(1 for line in output.splitlines() if "*deleting" in line)

    print("Backup dry-run billable estimate (R2 Upper Bounds):", flush=True)
    print(f"  transferred files (Class A Ops base): {transferred_files}", flush=True)
    print(f"  transferred bytes (Class A Ops chunking): {transferred_bytes}", flush=True)
    print(f"  total files (Storage proxy): {total_files}", flush=True)
    print(f"  total bytes (Storage proxy): {total_bytes}", flush=True)
    print(f"  deleted entries (Free in R2): {deleted_items}", flush=True)

    return {
        "transferred_files": transferred_files,
        "transferred_bytes": transferred_bytes,
        "total_files": total_files,
        "total_bytes": total_bytes,
        "deleted_entries": deleted_items
    }


def acquire_lock(s3_client, lock_key, my_lock_id):
    while True:
        try:
            s3_client.head_object(Bucket=USAGE_BUCKET_NAME, Key=lock_key)
            # Lock file exists, someone else holds the lock. Wait and retry.
            time.sleep(2)
            continue
        except botocore.exceptions.ClientError as e:
            if e.response['Error']['Code'] != '404':
                print(f"Unrecoverable error checking lock: {e}", flush=True)
                return False

        try:
            s3_client.put_object(Bucket=USAGE_BUCKET_NAME, Key=lock_key, Body=my_lock_id)
            time.sleep(1)
            resp = s3_client.get_object(Bucket=USAGE_BUCKET_NAME, Key=lock_key)
            if resp["Body"].read().decode("utf-8") == my_lock_id:
                # this condition means my lock is winning the race
                return True
        except botocore.exceptions.ClientError as e:
            print(f"Unrecoverable error writing/reading lock: {e}", flush=True)
            return False
        except Exception as e:
            print(f"Transient error in lock cycle: {e}", flush=True)

        time.sleep(2)


def release_lock(s3_client, lock_key, my_lock_id):
    try:
        resp = s3_client.get_object(Bucket=USAGE_BUCKET_NAME, Key=lock_key)
        if resp["Body"].read().decode("utf-8") == my_lock_id:
            s3_client.delete_object(Bucket=USAGE_BUCKET_NAME, Key=lock_key)
    except Exception:
        pass


def update_usage_stats(new_stats):
    bucket_key = os.environ["JFS_S3_KEY_NAME"]
    user_str = bucket_key.split("-")[0]
    stats_key = f"{user_str}/stats.json"
    lock_key = f"{user_str}/stats.lock"

    s3_client = boto3.client(
        "s3",
        endpoint_url=os.environ["JFS_S3_ENDPOINT"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )

    try:
        s3_client.create_bucket(Bucket=USAGE_BUCKET_NAME)
    except Exception:
        pass

    my_lock_id = str(uuid.uuid4())

    print("Acquiring S3 lock for usage stats...", flush=True)
    if not acquire_lock(s3_client, lock_key, my_lock_id):
        print("Failed to acquire lock for usage stats update.", flush=True)
        return False

    try:
        try:
            resp = s3_client.get_object(Bucket=USAGE_BUCKET_NAME, Key=stats_key)
            stats_data = json.loads(resp["Body"].read().decode("utf-8"))
        except botocore.exceptions.ClientError as e:
            if e.response['Error']['Code'] == 'NoSuchKey':
                stats_data = {}
            else:
                print(f"Unrecoverable error reading stats: {e}", flush=True)
                return False
        except Exception as e:
            print(f"Error parsing or fetching stats: {e}", flush=True)
            return False

        if bucket_key not in stats_data:
            stats_data[bucket_key] = {
                "transferred_files": 0,
                "transferred_bytes": 0,
                "deleted_entries": 0,
                "current_total_files": 0,
                "current_total_bytes": 0
            }

        # Counters (accumulate)
        stats_data[bucket_key]["transferred_files"] += new_stats["transferred_files"]
        stats_data[bucket_key]["transferred_bytes"] += new_stats["transferred_bytes"]
        stats_data[bucket_key]["deleted_entries"] += new_stats["deleted_entries"]

        # Gauges (overwrite with latest snapshot)
        stats_data[bucket_key]["current_total_files"] = new_stats["total_files"]
        stats_data[bucket_key]["current_total_bytes"] = new_stats["total_bytes"]

        try:
            s3_client.put_object(Bucket=USAGE_BUCKET_NAME, Key=stats_key, Body=json.dumps(stats_data, indent=2))
        except Exception as e:
            print(f"Unrecoverable error writing stats: {e}", flush=True)
            return False

        print(f"Usage stats updated in {USAGE_BUCKET_NAME}/{stats_key}", flush=True)
        return True

    finally:
        release_lock(s3_client, lock_key, my_lock_id)


def sync_jfs_files(src, dst):
    print("Starting sandbox backup dry-run...", flush=True)
    dry_output = run(rsync_cmd(src, dst, dry_run=True))
    print(dry_output, end="", flush=True)
    stats = extract_billable_stats(dry_output)

    print("Starting sandbox backup sync...", flush=True)
    sync_output = run(rsync_cmd(src, dst))
    print(sync_output, end="", flush=True)
    print("Sandbox backup sync finished.", flush=True)
    return stats


def upload_mummy_metadata():
    metadata_path = Path("/tmp/jfs_metadata.json")
    bucket_key = os.environ["JFS_S3_KEY_NAME"]
    mummy_key = f"{bucket_key}/mummy/metadata.json"

    print("Dumping backup JuiceFS metadata...", flush=True)
    run(["juicefs", "dump", os.environ["JFS_META_BKUP"], str(metadata_path)])

    print(f"Uploading mummy metadata to {mummy_key}...", flush=True)
    s3_client = boto3.client(
        "s3",
        endpoint_url=os.environ["JFS_S3_ENDPOINT"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )
    with metadata_path.open("rb") as f:
        s3_client.put_object(
            Bucket=os.environ["JFS_S3_BUCKET_NAME"],
            Key=mummy_key,
            Body=f,
        )
    metadata_path.unlink(missing_ok=True)
    print("Mummy metadata uploaded.", flush=True)


def touch_file(dst, filename):
    try:
        file_path = os.path.join(dst, filename)
        Path(file_path).touch()
    except Exception as e:
        print(f"Failed to touch {file_path}: {e}", flush=True)


def backup_loop():
    src = os.environ["BKUP_SRC"]
    dst = os.environ["BKUP_DST"]
    interval_hours = int(os.environ["BKUP_INTERVAL_HOURS"])
    interval_seconds = interval_hours * 3600

    while True:
        force_sync.clear()

        touch_file(dst, "last-backup-start.timestamp")
        stats = sync_jfs_files(src, dst)
        touch_file(dst, "last-backup-finish.timestamp")

        upload_mummy_metadata()
        if not update_usage_stats(stats):
            print("Fatal error updating usage stats. Terminating backup process.", flush=True)
            os._exit(1)

        print(f"Sleeping {interval_hours}h.", flush=True)
        force_sync.wait(interval_seconds)


def main():
    signal.signal(signal.SIGUSR1, signal_sync)
    t = threading.Thread(target=backup_loop, daemon=True)
    t.start()
    uvicorn.run(app, host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
