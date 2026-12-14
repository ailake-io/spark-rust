#!/usr/bin/env bash
# Build and install spark-rust (master, worker, connect) on this machine.
#   deploy/install.sh [PREFIX]     (default ~/.local)
# No JVM, Hadoop or YARN needed. Optional: Java 21 for the JVM plugin.
set -euo pipefail
prefix="${1:-$HOME/.local}"
cd "$(dirname "$0")/.."
command -v cargo >/dev/null || { echo "install Rust first: https://rustup.rs" >&2; exit 1; }
cargo build --release -j "${JOBS:-2}" -p spark-rust --bin master --bin worker --bin connect
install -d "$prefix/bin"
install -m 0755 target/release/master "$prefix/bin/spark-rust-master"
install -m 0755 target/release/worker "$prefix/bin/spark-rust-worker"
install -m 0755 target/release/connect "$prefix/bin/spark-rust-connect"
echo "installed into $prefix/bin:"
echo "  spark-rust-master --host <ip> --token <secret>          (UI :8080, scheduler :7077)"
echo "  spark-rust-worker <master-ip>:7077 --bind <ip> --host <ip>"
echo "  SPARK_RUST_MASTER=sr://<master-ip>:7077 spark-rust-connect"
