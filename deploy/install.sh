#!/usr/bin/env bash
# Universal Linux installer for spark-rust (Apache Spark-style SPARK_RUST_HOME layout).
#
# Quick install from GitHub Releases (Linux x86_64 / aarch64):
#   curl -fsSL https://raw.githubusercontent.com/ailake-io/spark-rust/develop/deploy/install.sh | bash
#
# Options:
#   deploy/install.sh [PREFIX]                 (default ~/.local; builds from source inside a repo checkout)
#   deploy/install.sh --version v1.0.0         (download specific GitHub Release tarball + verify SHA-256)
#   deploy/install.sh --tarball FILE           (install from a local .tar.gz distribution archive)
#   deploy/install.sh --from-source            (compile --release from local checkout and install)
#   deploy/install.sh --no-build               (with --from-source, reuse existing target/release binaries)
#   deploy/install.sh --prefix DIR             (install root; default ~/.local)
#   deploy/install.sh --home DIR               (install home; default <prefix>/share/spark-rust)
#   deploy/install.sh --with-jvm               (download or package the JVM bridge variant)
#   deploy/install.sh --uninstall              (remove installed symlinks and home directory)
set -euo pipefail

REPO_SLUG="${SPARK_RUST_REPO:-ailake-io/spark-rust}"
PREFIX="${SPARK_RUST_PREFIX:-$HOME/.local}"
INSTALL_HOME=""
VERSION="${SPARK_RUST_VERSION:-}"
TARBALL=""
FROM_SOURCE=0
NO_BUILD=0
WITH_JVM=0
UNINSTALL=0
POSITIONAL_PREFIX=""

while [ $# -gt 0 ]; do
  case "$1" in
    --prefix) PREFIX="${2:?--prefix requires a path}"; shift 2 ;;
    --home) INSTALL_HOME="${2:?--home requires a path}"; shift 2 ;;
    --version) VERSION="${2:?--version requires a tag, e.g. v1.0.0}"; shift 2 ;;
    --tarball) TARBALL="${2:?--tarball requires a file path}"; shift 2 ;;
    --from-source) FROM_SOURCE=1; shift ;;
    --no-build) NO_BUILD=1; shift ;;
    --with-jvm) WITH_JVM=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    -h|--help)
      sed -n '2,18p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    -*)
      echo "unknown option: $1" >&2
      exit 2
      ;;
    *)
      if [ -z "$POSITIONAL_PREFIX" ]; then
        POSITIONAL_PREFIX="$1"
        PREFIX="$1"
      else
        echo "unexpected argument: $1" >&2
        exit 2
      fi
      shift
      ;;
  esac
done

INSTALL_HOME="${INSTALL_HOME:-$PREFIX/share/spark-rust}"
BIN_LINK_DIR="$PREFIX/bin"

if [ "$UNINSTALL" -eq 1 ]; then
  for name in spark-rust spark-rust-master spark-rust-worker spark-rust-connect; do
    rm -f "$BIN_LINK_DIR/$name"
  done
  rm -rf "$INSTALL_HOME"
  echo "Uninstalled spark-rust from $INSTALL_HOME and $BIN_LINK_DIR"
  exit 0
fi

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
if [ "$OS" != "linux" ]; then
  echo "spark-rust v1.0.0 currently supports Linux only (detected: $OS)." >&2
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

SCRIPT_DIR=""
if [ -n "${BASH_SOURCE[0]:-}" ] && [ -f "${BASH_SOURCE[0]}" ]; then
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fi
LOCAL_REPO=""
if [ -n "$SCRIPT_DIR" ] && [ -f "$SCRIPT_DIR/../Cargo.toml" ] && [ -f "$SCRIPT_DIR/package.sh" ]; then
  LOCAL_REPO="$(cd "$SCRIPT_DIR/.." && pwd)"
fi

# Backward compatibility: invoking `deploy/install.sh [PREFIX]` from a local
# checkout without --version or --tarball builds and installs from source.
if [ -z "$VERSION" ] && [ -z "$TARBALL" ] && [ -n "$LOCAL_REPO" ]; then
  FROM_SOURCE=1
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

install_from_tarball() {
  local archive="$1"
  local extract_dir="$TMP_DIR/extract"
  mkdir -p "$extract_dir"
  tar -xzf "$archive" -C "$extract_dir"
  local top
  top="$(find "$extract_dir" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
  if [ -z "$top" ] || [ ! -x "$top/bin/spark-rust-connect" ]; then
    echo "invalid spark-rust archive: $archive" >&2
    exit 1
  fi
  rm -rf "$INSTALL_HOME"
  mkdir -p "$(dirname "$INSTALL_HOME")" "$BIN_LINK_DIR"
  mv "$top" "$INSTALL_HOME"
  for name in spark-rust spark-rust-master spark-rust-worker spark-rust-connect; do
    ln -sf "$INSTALL_HOME/bin/$name" "$BIN_LINK_DIR/$name"
  done
}

if [ -n "$TARBALL" ]; then
  if [ ! -f "$TARBALL" ]; then
    echo "tarball not found: $TARBALL" >&2
    exit 1
  fi
  if [ -f "${TARBALL}.sha256" ] && command -v sha256sum >/dev/null 2>&1; then
    (cd "$(dirname "$TARBALL")" && sha256sum -c "$(basename "${TARBALL}.sha256")")
  fi
  install_from_tarball "$TARBALL"
elif [ "$FROM_SOURCE" -eq 1 ]; then
  if [ -z "$LOCAL_REPO" ]; then
    echo "--from-source must be run inside a spark-rust checkout" >&2
    exit 1
  fi
  command -v cargo >/dev/null || { echo "install Rust first: https://rustup.rs" >&2; exit 1; }
  pkg_args=(--out-dir "$TMP_DIR")
  [ "$NO_BUILD" -eq 1 ] && pkg_args+=(--skip-build)
  [ "$WITH_JVM" -eq 1 ] && pkg_args+=(--with-jvm)
  "$LOCAL_REPO/deploy/package.sh" "${pkg_args[@]}"
  built_archive="$(find "$TMP_DIR" -maxdepth 1 -name 'spark-rust-*.tar.gz' | head -n 1)"
  install_from_tarball "$built_archive"
else
  command -v curl >/dev/null || { echo "curl is required to download release archives" >&2; exit 1; }
  if [ -z "$VERSION" ]; then
    VERSION="$(curl -fsSL "https://api.github.com/repos/${REPO_SLUG}/releases/latest" \
      | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
    if [ -z "$VERSION" ]; then
      VERSION="v1.0.0"
    fi
  fi
  VER_NUM="${VERSION#v}"
  TAG="v${VER_NUM}"
  PKG_NAME="spark-rust-${VER_NUM}-bin-linux-${ARCH}"
  [ "$WITH_JVM" -eq 1 ] && PKG_NAME="${PKG_NAME}-jvm"
  BASE_URL="https://github.com/${REPO_SLUG}/releases/download/${TAG}"
  ARCHIVE="$TMP_DIR/${PKG_NAME}.tar.gz"
  SHA_FILE="${ARCHIVE}.sha256"

  echo "Downloading ${PKG_NAME}.tar.gz from ${BASE_URL}..."
  curl -fL --progress-bar "${BASE_URL}/${PKG_NAME}.tar.gz" -o "$ARCHIVE"
  if curl -fsSL "${BASE_URL}/${PKG_NAME}.tar.gz.sha256" -o "$SHA_FILE" 2>/dev/null; then
    if command -v sha256sum >/dev/null 2>&1; then
      (cd "$TMP_DIR" && sha256sum -c "$(basename "$SHA_FILE")")
    fi
  fi
  install_from_tarball "$ARCHIVE"
fi

echo ""
echo "Installed spark-rust into: $INSTALL_HOME"
echo "Symlinked binaries in:     $BIN_LINK_DIR"
echo "  - spark-rust             (unified CLI + daemon control)"
echo "  - spark-rust-master      (scheduler :7077, UI :8080)"
echo "  - spark-rust-worker"
echo "  - spark-rust-connect     (Spark Connect :15002)"
echo ""
echo "Apache Spark-style daemon scripts:"
echo "  $INSTALL_HOME/sbin/start-connect-server.sh"
echo "  $INSTALL_HOME/sbin/start-all.sh"
echo "  $INSTALL_HOME/sbin/stop-all.sh"
echo ""
case ":${PATH}:" in
  *":${BIN_LINK_DIR}:"*) ;;
  *)
    echo "Add to your shell profile:"
    echo "  export PATH=\"${BIN_LINK_DIR}:\$PATH\""
    echo "  export SPARK_RUST_INSTALL_DIR=\"${INSTALL_HOME}\""
    echo "  export PYTHONPATH=\"${INSTALL_HOME}/python:\${PYTHONPATH:-}\""
    ;;
esac
