#!/usr/bin/env bash
# Starts master, one local worker and the Spark Connect server connected to that master.
set -euo pipefail
sbin="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

master_host="${SPARK_RUST_MASTER_HOST:-127.0.0.1}"
master_port="${SPARK_RUST_MASTER_PORT:-7077}"

"$sbin/start-master.sh"
sleep 0.5
"$sbin/start-worker.sh" "${master_host}:${master_port}"
sleep 0.5
SPARK_RUST_MASTER="${SPARK_RUST_MASTER:-sr://${master_host}:${master_port}}" \
  "$sbin/start-connect-server.sh"
