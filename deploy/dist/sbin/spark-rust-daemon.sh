#!/usr/bin/env bash
# Daemon launcher modeled after Apache Spark's sbin/spark-daemon.sh.
# Usage: spark-rust-daemon.sh (start|stop|status) (master|worker|connect) [args...]
set -euo pipefail

resolve_home() {
  local src="${BASH_SOURCE[0]}"
  while [ -L "$src" ]; do
    local dir
    dir="$(cd -P "$(dirname "$src")" && pwd)"
    src="$(readlink "$src")"
    [[ "$src" != /* ]] && src="$dir/$src"
  done
  cd -P "$(dirname "$src")/.." && pwd
}

SPARK_RUST_INSTALL_DIR="${SPARK_RUST_INSTALL_DIR:-$(resolve_home)}"
SPARK_RUST_CONF_DIR="${SPARK_RUST_CONF_DIR:-$SPARK_RUST_INSTALL_DIR/conf}"
if [ -f "$SPARK_RUST_CONF_DIR/spark-rust-env.sh" ]; then
  # shellcheck disable=SC1091
  source "$SPARK_RUST_CONF_DIR/spark-rust-env.sh"
fi

SPARK_RUST_PID_DIR="${SPARK_RUST_PID_DIR:-$SPARK_RUST_INSTALL_DIR/run}"
SPARK_RUST_LOG_DIR="${SPARK_RUST_LOG_DIR:-$SPARK_RUST_INSTALL_DIR/logs}"
SPARK_RUST_IDENT_STRING="${SPARK_RUST_IDENT_STRING:-${USER:-spark}}"
BIN_DIR="$SPARK_RUST_INSTALL_DIR/bin"

action="${1:-}"
service="${2:-}"
shift 2 || {
  echo "usage: spark-rust-daemon.sh (start|stop|status) (master|worker|connect) [args...]" >&2
  exit 2
}

case "$service" in
  master|worker|connect) ;;
  *)
    echo "unknown service: $service (expected master, worker or connect)" >&2
    exit 2
    ;;
esac

binary="$BIN_DIR/spark-rust-$service"
if [ ! -x "$binary" ]; then
  echo "binary not found or not executable: $binary" >&2
  exit 1
fi

pidfile="$SPARK_RUST_PID_DIR/spark-rust-${SPARK_RUST_IDENT_STRING}-${service}.pid"
logfile="$SPARK_RUST_LOG_DIR/spark-rust-${SPARK_RUST_IDENT_STRING}-${service}.log"

is_running() {
  [ -f "$pidfile" ] || return 1
  local pid
  pid="$(cat "$pidfile" 2>/dev/null || true)"
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null
}

case "$action" in
  start)
    mkdir -p "$SPARK_RUST_PID_DIR" "$SPARK_RUST_LOG_DIR"
    if is_running; then
      echo "spark-rust-$service already running as process $(cat "$pidfile"). Stop it first."
      exit 0
    fi
    nohup "$binary" "$@" >>"$logfile" 2>&1 < /dev/null &
    pid=$!
    echo "$pid" >"$pidfile"
    sleep 0.4
    if ! kill -0 "$pid" 2>/dev/null; then
      rm -f "$pidfile"
      echo "spark-rust-$service failed to start. Check log: $logfile" >&2
      tail -n 20 "$logfile" >&2 || true
      exit 1
    fi
    echo "starting spark-rust-$service (pid $pid), logging to $logfile"
    ;;
  stop)
    if ! is_running; then
      rm -f "$pidfile"
      echo "no spark-rust-$service to stop"
      exit 0
    fi
    pid="$(cat "$pidfile")"
    echo "stopping spark-rust-$service (pid $pid)"
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 40); do
      if ! kill -0 "$pid" 2>/dev/null; then
        rm -f "$pidfile"
        exit 0
      fi
      sleep 0.25
    done
    echo "force-killing spark-rust-$service (pid $pid)" >&2
    kill -9 "$pid" 2>/dev/null || true
    rm -f "$pidfile"
    ;;
  status)
    if is_running; then
      echo "spark-rust-$service is running (pid $(cat "$pidfile"))"
      exit 0
    else
      echo "spark-rust-$service is not running"
      exit 1
    fi
    ;;
  *)
    echo "unknown action: $action (expected start, stop or status)" >&2
    exit 2
    ;;
esac
