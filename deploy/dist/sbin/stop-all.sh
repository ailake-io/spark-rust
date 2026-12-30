#!/usr/bin/env bash
# Stops the Spark Connect server, local worker and master.
set -euo pipefail
sbin="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

"$sbin/stop-connect-server.sh"
"$sbin/stop-worker.sh"
"$sbin/stop-master.sh"
