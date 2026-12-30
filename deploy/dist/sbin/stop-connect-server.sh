#!/usr/bin/env bash
# Stops the spark-rust Spark Connect server daemon.
set -euo pipefail
sbin="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$sbin/spark-rust-daemon.sh" stop connect
