#!/usr/bin/env bash
# Stops the spark-rust worker on the machine this script is executed on.
set -euo pipefail
sbin="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$sbin/spark-rust-daemon.sh" stop worker
