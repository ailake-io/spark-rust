#!/usr/bin/env bash
# Starts the spark-rust master on the machine this script is executed on.
set -euo pipefail
sbin="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$sbin/spark-rust-daemon.sh" start master "$@"
