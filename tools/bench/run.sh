#!/usr/bin/env bash
# Reproducible equal-resource benchmark runner:
#   4 CPU cores (taskset -c 0-3) + 3 GB RAM (systemd-run --user --scope -p MemoryMax=3G)
#
# Environment overrides:
#   PYTHON      Python interpreter with pyspark 4.3.0 & duckdb installed (default: python3)
#   SPARK_HOME  Optional path to Apache Spark 4.3.0 distribution
#   CONNECT_BIN Path to spark-rust connect binary (default: ./target/release/connect)
#   OUTDIR      Output directory for JSON results (default: ./target/bench_out)
#   RUNS        Timed runs per query after 1 warm-up (default: 5)
#   CPUS        CPU list for taskset (default: 0-3)
#   MEM_LIMIT   cgroup MemoryMax (default: 3G)
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BENCH="$REPO/tools/bench/run_benchmark.py"
PYTHON="${PYTHON:-python3}"
CONNECT_BIN="${CONNECT_BIN:-$REPO/target/release/connect}"
OUTDIR="${OUTDIR:-$REPO/target/bench_out}"
RUNS="${RUNS:-5}"
CPUS="${CPUS:-0-3}"
MEM_LIMIT="${MEM_LIMIT:-3G}"
BIGDATA="${BIGDATA:-0}"
BIGDATA_ROWS="${BIGDATA_ROWS:-50000000}"
ADDR="${ADDR:-127.0.0.1:15099}"
DATADIR="$(mktemp -d /tmp/spark_rust_bench_XXXX)"

BD_FLAG=()
if [ "$BIGDATA" = "1" ]; then
  BD_FLAG=(--bigdata --bigdata-rows "$BIGDATA_ROWS")
fi

if [ -n "${SPARK_HOME:-}" ]; then
  export PYTHONPATH="$SPARK_HOME/python:${PYTHONPATH:-}"
fi

cleanup() {
  kill "${CONN_PID:-0}" 2>/dev/null || true
  rm -rf "$DATADIR"
}
trap cleanup EXIT

run_limited() {
  if command -v systemd-run >/dev/null 2>&1 && systemd-run --user --scope -p "MemoryMax=$MEM_LIMIT" -- true 2>/dev/null; then
    systemd-run --user --scope -p "MemoryMax=$MEM_LIMIT" -- taskset -c "$CPUS" "$@"
  elif command -v taskset >/dev/null 2>&1; then
    taskset -c "$CPUS" "$@"
  else
    "$@"
  fi
}

mkdir -p "$OUTDIR"

if [ ! -x "$CONNECT_BIN" ]; then
  echo "Building release connect binary..."
  (cd "$REPO" && cargo build --release -p spark-rust --bin connect)
fi

echo "=== [1/4] Preparing Parquet fixtures (5M fact + 100k dim, Snappy; BIGDATA=$BIGDATA) ==="
"$PYTHON" "$BENCH" --prepare --datadir "$DATADIR" "${BD_FLAG[@]}"

echo "=== [2/4] Running DuckDB (CPUs=$CPUS, MemoryMax=$MEM_LIMIT, runs=$RUNS) ==="
run_limited "$PYTHON" "$BENCH" --engine duckdb --datadir "$DATADIR" --runs "$RUNS" --out "$OUTDIR/duckdb.json" "${BD_FLAG[@]}"

echo "=== [3/4] Running spark-rust (CPUs=$CPUS, MemoryMax=$MEM_LIMIT, runs=$RUNS) ==="
run_limited env SPARK_RUST_CONNECT_ADDR="$ADDR" SPARK_RUST_PYTHON_EXECUTABLE="$PYTHON" \
  "$CONNECT_BIN" >"$OUTDIR/connect.log" 2>&1 &
CONN_PID=$!
PORT="${ADDR##*:}"
for _ in $(seq 1 50); do
  if ss -ltn 2>/dev/null | grep -q ":${PORT} "; then break; fi
  sleep 0.2
done
SERVER_PID="$(pgrep -n -f "$CONNECT_BIN" || echo "$CONN_PID")"
"$PYTHON" "$BENCH" --engine spark-rust --addr "$ADDR" --server-pid "$SERVER_PID" \
  --datadir "$DATADIR" --runs "$RUNS" --out "$OUTDIR/spark-rust.json" "${BD_FLAG[@]}"
kill "$CONN_PID" "$SERVER_PID" 2>/dev/null || true
wait "$CONN_PID" 2>/dev/null || true
CONN_PID=0

echo "=== [4/4] Running Apache Spark (CPUs=$CPUS, MemoryMax=$MEM_LIMIT, runs=$RUNS) ==="
run_limited "$PYTHON" "$BENCH" --engine spark --datadir "$DATADIR" --runs "$RUNS" --out "$OUTDIR/spark.json" "${BD_FLAG[@]}"

echo "=== COMPARISON ==="
"$PYTHON" "$BENCH" --compare --datadir "$DATADIR" --outdir "$OUTDIR"
