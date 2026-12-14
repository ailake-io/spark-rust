#!/usr/bin/env bash
# Build release binaries and the spark-rust image.
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo build --release -j "${JOBS:-2}" -p spark-rust --bin master --bin worker --bin connect
mkdir -p deploy/docker/bin
cp target/release/{master,worker,connect} deploy/docker/bin/
# JVM bridge (optional): WITH_JVM=1 deploy/docker/build.sh
mkdir -p deploy/docker/jvm
if [ "${WITH_JVM:-0}" = 1 ]; then
  cp -r plugins/jvm-bridge/build/install/jvm-bridge/. deploy/docker/jvm/
fi
docker build --build-arg WITH_JVM="${WITH_JVM:-0}" -f deploy/docker/Dockerfile -t spark-rust:local .
