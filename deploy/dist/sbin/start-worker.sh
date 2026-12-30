#!/usr/bin/env bash
# Starts a spark-rust worker on the machine this script is executed on.
# Usage: start-worker.sh [master_host:port] [worker options...]
set -euo pipefail
sbin="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ $# -eq 0 ]; then
  master_host="${SPARK_RUST_MASTER_HOST:-127.0.0.1}"
  master_port="${SPARK_RUST_MASTER_PORT:-7077}"
  exec "$sbin/spark-rust-daemon.sh" start worker "${master_host}:${master_port}"
fi
exec "$sbin/spark-rust-daemon.sh" start worker "$@"
