#!/usr/bin/env bash
# Starts the spark-rust Spark Connect server daemon (mirrors Spark's sbin/start-connect-server.sh).
set -euo pipefail
sbin="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$sbin/spark-rust-daemon.sh" start connect "$@"
