import json
import math
import os
import re
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
import botocore.exceptions
from fastapi import Body, FastAPI
import uvicorn


EXCLUDES = [
    "/.accesslog",
    "/.stats",
    "/.config",
    "/.trash",
    "/last-backup-start.timestamp",
    "/last-backup-finish.timestamp",
    "/auto-backup.json",
]
USAGE_BUCKET_NAME = "sandbox-usage"
# 23/24: rsync skipped unreadable/vanished files but synced the rest. Raising on
# them would skip upload_mummy_metadata() forever, leaving R2 metadata stale.
RSYNC_OK_CODES = (0, 23, 24)
BKUP_SRC = os.environ["BKUP_SRC"]
BKUP_DST = os.environ["BKUP_DST"]
JFS_S3_KEY_NAME = os.environ["JFS_S3_KEY_NAME"]
JFS_S3_ENDPOINT = os.environ["JFS_S3_ENDPOINT"]
JFS_S3_BUCKET_NAME = os.environ["JFS_S3_BUCKET_NAME"]
JFS_META_BKUP = os.environ["JFS_META_BKUP"]
AWS_ACCESS_KEY_ID = os.environ["AWS_ACCESS_KEY_ID"]
AWS_SECRET_ACCESS_KEY = os.environ["AWS_SECRET_ACCESS_KEY"]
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
quota_exceeded = False
app = FastAPI()


@app.get("/api/v1/last_time")
def get_last_time():
    start_file = os.path.join(BKUP_DST, "last-backup-start.timestamp")
    finish_file = os.path.join(BKUP_DST, "last-backup-finish.timestamp")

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

    return {
        "start_time": start_time,
        "end_time": end_time,
        "quota_exceeded": quota_exceeded,
    }


@app.get("/api/v1/auto-backup")
def get_auto_backup():
    try:
        return json.loads(Path(BKUP_DST, "auto-backup.json").read_text())
    except FileNotFoundError:
        return {"interval_hours": 6}


@app.put("/api/v1/auto-backup")
def set_auto_backup(interval_hours: float = Body(embed=True, ge=1, le=170)):
    Path(BKUP_DST, "auto-backup.json").write_text(
        json.dumps({"interval_hours": interval_hours}),
    )
    return get_auto_backup()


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


def run(cmd, ok_codes=(0,)):
    # Never add check=True here: it raises before the ok_codes check below, so
    # exit codes the caller accepts would crash the caller instead.
    proc = subprocess.run(cmd, text=True, capture_output=True)
    if proc.stderr:
        print(proc.stderr, file=sys.stderr, end="", flush=True)
    if proc.returncode not in ok_codes:
        proc.check_returncode()
    return proc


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


def estimate_R2_cost_cents(stats):
    """Compute cost in cents from raw usage metrics using R2 pricing.

    Storage:    1.5 cents per GB-month
    Class A Ops (PutObject): 450 cents per 1,000,000 requests
    JuiceFS chunks files into 4MB blocks; each file + each 4MB chunk is a PutObject.
    """
    total_bytes = sum(stats.get("total_bytes", {}).values())
    transferred_files = stats.get("transferred_files", 0)
    transferred_bytes = stats.get("transferred_bytes", 0)

    gb_stored = total_bytes / (1024**3)
    storage_cents = gb_stored * 1.5

    estimated_puts = transferred_files + (transferred_bytes / (4 * 1024**2))
    ops_cents = estimated_puts * 450.0 / 1_000_000

    return math.ceil(storage_cents + ops_cents)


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


def timestamp_str(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("quota timestamp must include timezone")
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def validate_and_get_period_prefix(user_str, quota):
    for key in ("monthly_quota__s3_cents", "sub_id", "month_start", "month_end"):
        if key not in quota:
            raise ValueError(f"quota.json missing {key}")

    if not isinstance(quota["monthly_quota__s3_cents"], int) or quota["monthly_quota__s3_cents"] < 0:
        raise ValueError("quota.json monthly_quota__s3_cents must be a non-negative integer")

    if not isinstance(quota["sub_id"], int):
        raise ValueError("quota.json sub_id must be an integer")

    start = timestamp_str(quota["month_start"])
    return f"{user_str}/sub-{quota['sub_id']}_{start}"


def read_s3_json(s3_client, key, default=None):
    try:
        resp = s3_client.get_object(Bucket=USAGE_BUCKET_NAME, Key=key)
        return json.loads(resp["Body"].read().decode("utf-8"))
    except botocore.exceptions.ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey' and default is not None:
            return dict(default) if isinstance(default, dict) else default
        print(f"Unrecoverable error reading {USAGE_BUCKET_NAME}/{key}: {e}", flush=True)
        return None
    except Exception as e:
        print(f"Error parsing or fetching {USAGE_BUCKET_NAME}/{key}: {e}", flush=True)
        return None


def update_usage_stats(stats, new_stats):
    for key, spec in USAGE_QUOTA_KEYS.items():
        usage_type = spec["type"]
        if usage_type == "counter":
            stats[key] = stats.get(key, 0) + new_stats[key]
        elif usage_type == "gauge":
            # Gauges are kept per bucket so sandboxes of the same user do not
            # overwrite each other, e.g. {"user5-A": 30, "user5-B": 20}.
            stats.setdefault(key, {})[JFS_S3_KEY_NAME] = new_stats[key]
        else:
            raise NotImplementedError(f"Unsupported usage quota type: {usage_type}")


def check_if_usage_under_quota(s3_client, quota, period_prefix, stats):
    stats_key = f"{period_prefix}-stats.json"
    stats_data = read_s3_json(s3_client, stats_key, default={})
    if stats_data is None:
        return False

    projected_stats = dict(stats_data)
    update_usage_stats(projected_stats, stats)
    projected_cents = estimate_R2_cost_cents(projected_stats)
    budget_cents = quota["monthly_quota__s3_cents"]

    if projected_cents > budget_cents:
        print(
            f"S3 usage budget exceeded: "
            f"projected={projected_cents}¢ budget={budget_cents}¢",
            flush=True,
        )
        return False
    return True


def save_usage_stats(s3_client, period_prefix, stats):
    stats_key = f"{period_prefix}-stats.json"
    lock_key = f"{period_prefix}-stats.lock"

    my_lock_id = str(uuid.uuid4())

    # stats.json is read-modify-write state, so it needs a lock to avoid lost updates.
    print("Acquiring S3 lock for usage stats...", flush=True)
    if not acquire_lock(s3_client, lock_key, my_lock_id):
        print("Failed to acquire lock for usage stats update.", flush=True)
        return False

    try:
        # Re-read stats while holding the lock. The quota pre-check used a projection
        # from an earlier read, but another sandbox may have saved stats before us.
        # Writing that old projection would lose their update.
        stats_data = read_s3_json(s3_client, stats_key, default={})
        if stats_data is None:
            return False

        update_usage_stats(stats_data, stats)
        stats_data["used_s3_cents"] = estimate_R2_cost_cents(stats_data)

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


def sync_jfs_files(s3_client, period_prefix, quota, src, dst):
    global quota_exceeded

    print("Starting sandbox backup dry-run...", flush=True)
    dry_output = run(rsync_cmd(src, dst, dry_run=True), RSYNC_OK_CODES).stdout
    print(dry_output, end="", flush=True)
    stats = extract_billable_stats(dry_output)

    if not check_if_usage_under_quota(s3_client, quota, period_prefix, stats):
        quota_exceeded = True
        print("S3 usage quota exceeded. Skipping backup sync.", flush=True)
        return None

    quota_exceeded = False
    print("Starting sandbox backup sync...", flush=True)
    proc = run(rsync_cmd(src, dst), RSYNC_OK_CODES)
    print(proc.stdout, end="", flush=True)
    pattern = rf'"{src}/(.+)": Input/output error \(5\)$'
    for name in set(re.findall(pattern, proc.stderr, re.MULTILINE)):
        path = Path(dst) / name
        if path.parent.resolve().is_relative_to(dst):
            try:
                path.unlink()
            except FileNotFoundError:
                continue
            print(f"Removed backup file {path} after rsync source I/O error", flush=True)
        else:
            print(f"Unexpected path outside backup root: {path}", file=sys.stderr, flush=True)
    print("Sandbox backup sync finished.", flush=True)
    return stats


def wait_pending_uploads():
    # Writeback keeps blocks on local disk until uploaded. Publish metadata
    # only when juicefs_staging_blocks is 0, i.e. every block is in S3.
    while True:
        # .stats has one "name value" pair per line, e.g.
        #   juicefs_staging_blocks 5
        #   juicefs_staging_block_bytes 20971520
        lines = Path(BKUP_DST, ".stats").read_text().splitlines()
        metrics = dict(line.split() for line in lines)
        if float(metrics["juicefs_staging_blocks"]) == 0:
            break
        time.sleep(1)


def upload_mummy_metadata():
    metadata_path = Path("/tmp/jfs_metadata.json")
    mummy_key = f"{JFS_S3_KEY_NAME}/mummy/metadata.json"

    info_output = run(["juicefs", "info", "--recursive", "--strict", BKUP_DST]).stdout
    match = re.search(r"size:\s+.*?\(\s*(\d+)\s+Bytes\)", info_output)
    if not match:
        raise RuntimeError(f"Failed to parse JuiceFS backup size:\n{info_output}")
    bkup_bytes = int(match.group(1))

    print("Dumping backup JuiceFS metadata...", flush=True)
    run(["juicefs", "dump", "--subdir", "/snapshot", JFS_META_BKUP, str(metadata_path)])

    print(f"Uploading mummy metadata to {mummy_key}...", flush=True)
    s3_client = boto3.client(
        "s3",
        endpoint_url=JFS_S3_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )
    # juicefs dump writes metadata.json to disk and it can be large, so stream
    # it from a file handle.
    with metadata_path.open("rb") as f:
        s3_client.put_object(
            Bucket=JFS_S3_BUCKET_NAME,
            Key=mummy_key,
            Body=f,
            Metadata={"bkup-bytes": str(bkup_bytes)},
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
    # No backup runs at startup, so drop a stale start marker that the UI
    # would show as unfinished. Also read the finish marker, in case an
    # earlier startup already dropped it.
    start_file = Path(BKUP_DST, "last-backup-start.timestamp")
    finish_file = Path(BKUP_DST, "last-backup-finish.timestamp")
    last_attempt = max(
        (f.stat().st_mtime for f in (start_file, finish_file) if f.exists()),
        default=0,
    )
    start_file.unlink(missing_ok=True)

    while True:
        print("Sleeping until the next backup is due.", flush=True)
        while time.time() < last_attempt + get_auto_backup()["interval_hours"] * 3600:
            if force_sync.wait(60):
                break
        force_sync.clear()
        last_attempt = time.time()

        s3_client = boto3.client(
            "s3",
            endpoint_url=JFS_S3_ENDPOINT,
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        )

        try:
            s3_client.create_bucket(Bucket=USAGE_BUCKET_NAME)
        except Exception:
            pass

        user_str = JFS_S3_KEY_NAME.split("-")[0]
        quota_key = f"{user_str}/quota.json"
        # quota.json is single-writer config from billing. S3 object replacement is
        # atomic, so readers see either the old quota file or the new one.
        quota = read_s3_json(s3_client, quota_key)
        if quota is None:
            continue

        try:
            period_prefix = validate_and_get_period_prefix(user_str, quota)
        except Exception as e:
            print(f"Invalid quota file {USAGE_BUCKET_NAME}/{quota_key}: {e}", flush=True)
            continue

        touch_file(BKUP_DST, "last-backup-start.timestamp")
        if stats := sync_jfs_files(s3_client, period_prefix, quota, BKUP_SRC, BKUP_DST):
            wait_pending_uploads()
            upload_mummy_metadata()
            touch_file(BKUP_DST, "last-backup-finish.timestamp")
            if not save_usage_stats(s3_client, period_prefix, stats):
                print("Fatal error updating usage stats. Terminating backup process.", flush=True)
                os._exit(1)


def backup_loop_or_exit():
    # Any backup failure (e.g. rsync exit 24) exits the whole process, so the
    # container's restart policy retries instead of leaving the API serving
    # with a dead backup thread.
    try:
        backup_loop()
    except BaseException:
        traceback.print_exc()
        sys.stdout.flush()
        os._exit(1)


def main():
    signal.signal(signal.SIGUSR1, signal_sync)
    t = threading.Thread(target=backup_loop_or_exit, daemon=True)
    t.start()
    uvicorn.run(app, host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
