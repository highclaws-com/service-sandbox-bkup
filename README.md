# Sandbox Backup Service

A specialized backup and telemetry background service designed to perform periodic synchronizations of JuiceFS data and track storage usage statistics to S3 (R2).

## Overview

The `tonyi-sandbox_bkup` service is a Python application built on top of a custom JuiceFS Docker image. It runs continuously in the background and is responsible for:

1. **Periodic Rsync Backups:** Automatically synchronizing files from a source directory (`BKUP_SRC`) to a destination directory (`BKUP_DST`) at a configured hourly interval.
2. **Billing / Usage Telemetry:** Running an initial `rsync --dry-run` to extract statistics on transferred files, transferred bytes, and deleted entries. This telemetry is tracked to estimate billable storage ops and aggregated centrally in an S3 `stats.json` file.
3. **Mummy Metadata Backup:** Dumping the JuiceFS metadata and uploading it as `mummy/metadata.json` to S3 for disaster recovery.
4. **API Interface:** Providing a lightweight FastAPI server for querying backup status and manually triggering sync operations.
