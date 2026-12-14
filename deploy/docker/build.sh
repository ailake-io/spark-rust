#!/usr/bin/env bash
# Build release binaries and the spark-rust image.
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo build --release -j "${JOBS:-2}" -p spark-rust --bin master --bin worker --bin connect
mkdir -p deploy/docker/bin
cp target/release/{master,worker,connect} deploy/docker/bin/
docker build -f deploy/docker/Dockerfile -t spark-rust:local .
