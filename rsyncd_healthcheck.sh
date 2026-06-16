#!/bin/sh
set -eu

test -s /mnt/rsync/rsyncd.secrets
test -s /var/run/rsyncd.pid
kill -0 "$(cat /var/run/rsyncd.pid)"
