#!/usr/bin/env bash
# Package spark-rust into an Apache Spark-style Linux distribution tarball:
#   dist/spark-rust-<version>-bin-linux-<arch>.tar.gz (+ .sha256)
#
# Usage:
#   deploy/package.sh [--skip-build] [--bin-dir DIR] [--out-dir DIR] [--with-jvm]
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
if [ "$OS" != "linux" ]; then
  echo "spark-rust v1.0.1 packages target Linux only (detected: $OS)" >&2
  exit 1
fi

RAW_ARCH="$(uname -m)"
case "$RAW_ARCH" in
  x86_64|amd64) ARCH="x86_64" ;;
  aarch64|arm64) ARCH="aarch64" ;;
  *)
    echo "unsupported Linux architecture: $RAW_ARCH (expected x86_64 or aarch64)" >&2
    exit 1
    ;;
esac

SKIP_BUILD=0
BIN_DIR=""
OUT_DIR="$REPO/dist"
WITH_JVM="${WITH_JVM:-0}"

while [ $# -gt 0 ]; do
  case "$1" in
    --skip-build) SKIP_BUILD=1; shift ;;
    --bin-dir) BIN_DIR="${2:?--bin-dir requires a path}"; shift 2 ;;
    --out-dir) OUT_DIR="${2:?--out-dir requires a path}"; shift 2 ;;
    --with-jvm) WITH_JVM=1; shift ;;
    -h|--help)
      echo "usage: deploy/package.sh [--skip-build] [--bin-dir DIR] [--out-dir DIR] [--with-jvm]"
      exit 0
      ;;
    *)
      echo "unknown option: $1" >&2
      exit 2
      ;;
  esac
done

VERSION="$(awk -F'"' '/^version = / { print $2; exit }' "$REPO/Cargo.toml")"
if [ -z "$VERSION" ]; then
  echo "could not determine workspace version from Cargo.toml" >&2
  exit 1
fi

if [ -z "$BIN_DIR" ]; then
  if [ "$SKIP_BUILD" -eq 0 ]; then
    cargo build --release -j "${JOBS:-4}" -p spark-rust --bin spark-rust-bin
  fi
  BIN_DIR="$REPO/target/release"
fi

USE_MULTICALL=0
if [ -x "$BIN_DIR/spark-rust-bin" ]; then
  USE_MULTICALL=1
else
  for bin in master worker connect; do
    if [ ! -x "$BIN_DIR/$bin" ] && [ ! -x "$BIN_DIR/spark-rust-$bin" ]; then
      echo "missing binary spark-rust-bin or $bin in $BIN_DIR (run without --skip-build first)" >&2
      exit 1
    fi
  done
fi

PKG_NAME="spark-rust-${VERSION}-bin-linux-${ARCH}"
if [ "$WITH_JVM" = "1" ]; then
  PKG_NAME="${PKG_NAME}-jvm"
fi

STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
ROOT="$STAGE/$PKG_NAME"
mkdir -p "$ROOT/bin" "$ROOT/sbin" "$ROOT/conf" "$ROOT/python" "$ROOT/kubernetes" "$ROOT/docker" "$OUT_DIR"

# Binaries (single multicall binary + symlinks keeps archives ~3x smaller)
if [ "$USE_MULTICALL" -eq 1 ]; then
  install -m 0755 "$BIN_DIR/spark-rust-bin" "$ROOT/bin/spark-rust-bin"
  if [ "${NO_STRIP:-0}" != "1" ] && command -v strip >/dev/null 2>&1; then
    strip --strip-unneeded "$ROOT/bin/spark-rust-bin" 2>/dev/null || true
  fi
  for bin in master worker connect; do
    ln -sf spark-rust-bin "$ROOT/bin/spark-rust-$bin"
  done
else
  for bin in master worker connect; do
    if [ -x "$BIN_DIR/spark-rust-$bin" ]; then
      install -m 0755 "$BIN_DIR/spark-rust-$bin" "$ROOT/bin/spark-rust-$bin"
    else
      install -m 0755 "$BIN_DIR/$bin" "$ROOT/bin/spark-rust-$bin"
    fi
    if [ "${NO_STRIP:-0}" != "1" ] && command -v strip >/dev/null 2>&1; then
      strip --strip-unneeded "$ROOT/bin/spark-rust-$bin" 2>/dev/null || true
    fi
  done
fi

# Unified CLI & sbin/ daemon scripts (Apache Spark layout)
install -m 0755 "$REPO/deploy/dist/bin/spark-rust" "$ROOT/bin/spark-rust"
for script in "$REPO"/deploy/dist/sbin/*.sh; do
  install -m 0755 "$script" "$ROOT/sbin/$(basename "$script")"
done
install -m 0644 "$REPO/deploy/dist/conf/spark-rust-env.sh.template" "$ROOT/conf/spark-rust-env.sh.template"

# Python RDD adapter & Kubernetes/Docker deployment manifests
install -m 0644 "$REPO/python/spark_rust_rdd.py" "$ROOT/python/spark_rust_rdd.py"
install -m 0644 "$REPO/python/spark_rust_hll_tables.py" "$ROOT/python/spark_rust_hll_tables.py"
install -m 0644 "$REPO/deploy/k8s/spark-rust.yaml" "$ROOT/kubernetes/spark-rust.yaml"
install -m 0644 "$REPO/deploy/docker/compose.yaml" "$ROOT/docker/compose.yaml"
install -m 0644 "$REPO/deploy/docker/compose-subnet.yaml" "$ROOT/docker/compose-subnet.yaml"
install -m 0644 "$REPO/deploy/docker/Dockerfile" "$ROOT/docker/Dockerfile"

# Docs & RELEASE metadata
install -m 0644 "$REPO/README.md" "$ROOT/README.md"
install -m 0644 "$REPO/README.pt-BR.md" "$ROOT/README.pt-BR.md"
if [ -f "$REPO/LICENSE" ]; then
  install -m 0644 "$REPO/LICENSE" "$ROOT/LICENSE"
fi
cat >"$ROOT/RELEASE" <<EOF
spark-rust ${VERSION}
target: linux-${ARCH}
spark-parity: Apache Spark 4.3.0
built: $(date -u +%Y-%m-%dT%H:%M:%SZ)
jvm-bridge: ${WITH_JVM}
EOF

if [ "$WITH_JVM" = "1" ]; then
  JVM_SRC="$REPO/plugins/jvm-bridge/build/install/jvm-bridge"
  if [ ! -d "$JVM_SRC" ]; then
    echo "JVM bridge not built at $JVM_SRC (run: cd plugins/jvm-bridge && gradle installDist)" >&2
    exit 1
  fi
  mkdir -p "$ROOT/plugins/jvm-bridge"
  cp -a "$JVM_SRC/." "$ROOT/plugins/jvm-bridge/"
fi

TARBALL="$OUT_DIR/${PKG_NAME}.tar.gz"
tar -C "$STAGE" -czf "$TARBALL" "$PKG_NAME"
(cd "$OUT_DIR" && sha256sum "${PKG_NAME}.tar.gz" > "${PKG_NAME}.tar.gz.sha256")

echo "Packaged: $TARBALL"
cat "${TARBALL}.sha256"
