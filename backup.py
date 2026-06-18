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
USAGE_QUOTA_KEYS = {
    "transferred_files": {
        "type": "counter",
        "rsync_key": "Number of regular files transferred",
    },
    "transferred_bytes": {
        "type": "counter",
        "rsync_key": "Total transferred file size",
    },
    "deleted_entries": {
        "type": "counter",
        "rsync_key": "*deleting",
    },
    "total_files": {
        "type": "gauge",
        "rsync_key": "Number of files",
    },
    "total_bytes": {
        "type": "gauge",
        "rsync_key": "Total file size",
    },
}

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
    stats = {}
    for key, spec in USAGE_QUOTA_KEYS.items():
        if spec["rsync_key"] == "*deleting":
            stats[key] = sum(1 for line in output.splitlines() if "*deleting" in line)
        else:
            stats[key] = extract_value(output, spec["rsync_key"])

    print("Backup dry-run billable estimate (R2 Upper Bounds):", flush=True)
    for key in USAGE_QUOTA_KEYS:
        print(f"  {key}: {stats[key]}", flush=True)

    return stats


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


def quota_timestamp_str(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("quota timestamp must include timezone")
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def quota_period_dir(quota):
    for key in ("s3_quota", "sub_id", "month_start", "month_end"):
        if key not in quota:
            raise ValueError(f"quota.json missing {key}")

    if not isinstance(quota["s3_quota"], dict):
        raise ValueError("quota.json s3_quota must be an object")

    for key in USAGE_QUOTA_KEYS:
        value = quota["s3_quota"].get(key)
        if not isinstance(value, int) or value < 0:
            raise ValueError(f"quota.json s3_quota.{key} must be a non-negative integer")

    if not isinstance(quota["sub_id"], int):
        raise ValueError("quota.json sub_id must be an integer")

    start = quota_timestamp_str(quota["month_start"])
    end = quota_timestamp_str(quota["month_end"])
    return f"sub-{quota['sub_id']}_{start}_{end}"


def update_usage_stats(stats):
    bucket_key = os.environ["JFS_S3_KEY_NAME"]
    user_str = bucket_key.split("-")[0]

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

    quota_key = f"{user_str}/quota.json"
    try:
        # quota.json is single-writer config from billing. S3 object replacement is
        # atomic, so readers see either the old quota file or the new one.
        resp = s3_client.get_object(Bucket=USAGE_BUCKET_NAME, Key=quota_key)
        quota = json.loads(resp["Body"].read().decode("utf-8"))
        period_dir = quota_period_dir(quota)
    except Exception as e:
        print(f"Failed to load quota file {USAGE_BUCKET_NAME}/{quota_key}: {e}", flush=True)
        return False

    period_prefix = f"{user_str}/{period_dir}"
    return update_period_usage_stats(s3_client, period_prefix, stats)


def update_period_usage_stats(s3_client, period_prefix, stats):
    stats_key = f"{period_prefix}-stats.json"
    lock_key = f"{period_prefix}-stats.lock"

    my_lock_id = str(uuid.uuid4())

    # stats.json is read-modify-write state, so it needs a lock to avoid lost updates.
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

        for key in USAGE_QUOTA_KEYS:
            stats_data.setdefault(key, 0)

        for key, spec in USAGE_QUOTA_KEYS.items():
            usage_type = spec["type"]
            if usage_type == "counter":
                stats_data[key] += stats[key]
            elif usage_type == "gauge":
                stats_data[key] = stats[key]
            else:
                raise NotImplementedError(f"Unsupported usage quota type: {usage_type}")

        try:
            s3_client.put_object(Bucket=USAGE_BUCKET_NAME, Key=stats_key,
                                 Body=json.dumps(stats_data, indent=2))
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
