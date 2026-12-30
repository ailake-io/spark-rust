#!/usr/bin/env bash
# Build release binaries (unless SKIP_CARGO=1) and the spark-rust Docker image.
set -euo pipefail
cd "$(dirname "$0")/../.."

VERSION="${VERSION:-$(awk -F'"' '/^version *= *"/ {print $2; exit}' Cargo.toml)}"
IMAGE_TAG="${IMAGE_TAG:-spark-rust:local}"

if [ "${SKIP_CARGO:-0}" != 1 ]; then
  cargo build --release -j "${JOBS:-2}" -p spark-rust --bin master --bin worker --bin connect
fi

rm -rf deploy/docker/bin deploy/docker/jvm
mkdir -p deploy/docker/bin deploy/docker/jvm
cp target/release/{master,worker,connect} deploy/docker/bin/
if [ "${NO_STRIP:-0}" != 1 ] && command -v strip >/dev/null 2>&1; then
  strip --strip-unneeded deploy/docker/bin/{master,worker,connect} || true
fi

# JVM bridge (optional): WITH_JVM=1 deploy/docker/build.sh
if [ "${WITH_JVM:-0}" = 1 ]; then
  cp -r plugins/jvm-bridge/build/install/jvm-bridge/. deploy/docker/jvm/
fi

docker build \
  --build-arg VERSION="${VERSION}" \
  --build-arg WITH_JVM="${WITH_JVM:-0}" \
  -f deploy/docker/Dockerfile \
  -t "${IMAGE_TAG}" .
