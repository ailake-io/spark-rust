#!/usr/bin/env bash
# Build a PEP 427 Linux Python wheel for `pip install spark-rust` with bundled
# native binaries (spark-rust-master, spark-rust-worker, spark-rust-connect)
# plus `spark_rust`, `spark_rust_rdd` and `spark_rust_hll_tables`.
#
# Usage:
#   deploy/build-wheel.sh [--skip-build] [--bin-dir DIR] [--out-dir DIR] [--plat-tag TAG]
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
if [ "$OS" != "linux" ]; then
  echo "spark-rust v1.0.1 wheels target Linux only (detected: $OS)" >&2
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
PLAT_TAG=""

while [ $# -gt 0 ]; do
  case "$1" in
    --skip-build) SKIP_BUILD=1; shift ;;
    --bin-dir) BIN_DIR="${2:?--bin-dir requires a path}"; shift 2 ;;
    --out-dir) OUT_DIR="${2:?--out-dir requires a path}"; shift 2 ;;
    --plat-tag) PLAT_TAG="${2:?--plat-tag requires a tag}"; shift 2 ;;
    -h|--help)
      echo "usage: deploy/build-wheel.sh [--skip-build] [--bin-dir DIR] [--out-dir DIR] [--plat-tag TAG]"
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

if [ -z "$PLAT_TAG" ]; then
  MAX_GLIBC=""
  if command -v objdump >/dev/null 2>&1; then
    for b in spark-rust-bin connect master worker; do
      cand="$BIN_DIR/$b"
      [ -f "$cand" ] || cand="$BIN_DIR/spark-rust-$b"
      [ -f "$cand" ] || continue
      ver="$(objdump -T "$cand" 2>/dev/null | grep -oE 'GLIBC_[0-9]+\.[0-9]+' | sed 's/GLIBC_//' | sort -Vu | tail -n 1 || true)"
      if [ -n "$ver" ]; then
        MAX_GLIBC="$(printf '%s\n%s\n' "$MAX_GLIBC" "$ver" | grep -v '^$' | sort -Vu | tail -n 1)"
      fi
    done
  fi
  if [ -n "$MAX_GLIBC" ]; then
    PLAT_TAG="manylinux_${MAX_GLIBC/./_}_${ARCH}"
  else
    PLAT_TAG="manylinux_2_17_${ARCH}"
  fi
fi

mkdir -p "$OUT_DIR"

python3 - "$REPO" "$BIN_DIR" "$OUT_DIR" "$VERSION" "$PLAT_TAG" <<'PY'
import base64
import hashlib
import os
import stat
import sys
import zipfile
from pathlib import Path

repo = Path(sys.argv[1])
bin_dir = Path(sys.argv[2])
out_dir = Path(sys.argv[3])
version = sys.argv[4]
plat_tag = sys.argv[5]

dist_name = "spark_rust"
dist_info = f"{dist_name}-{version}.dist-info"
wheel_filename = f"{dist_name}-{version}-py3-none-{plat_tag}.whl"
wheel_path = out_dir / wheel_filename

readme_text = (repo / "README.md").read_text(encoding="utf-8")

metadata = f"""Metadata-Version: 2.1
Name: spark-rust
Version: {version}
Summary: High-performance Apache Spark 4.3.0-compatible data engine written in Rust, with zero JVM required
Home-page: https://github.com/ailake-io/spark-rust
Author: ailake-io
License: Apache-2.0
Platform: Linux
Classifier: Development Status :: 5 - Production/Stable
Classifier: License :: OSI Approved :: Apache Software License
Classifier: Operating System :: POSIX :: Linux
Classifier: Programming Language :: Python :: 3
Classifier: Programming Language :: Rust
Classifier: Topic :: Database :: Database Engines/Servers
Requires-Python: >=3.9
Provides-Extra: client
Requires-Dist: pyspark>=4.0.0; extra == "client"
Requires-Dist: pyarrow>=15.0.0; extra == "client"
Requires-Dist: pandas>=2.0.0; extra == "client"
Requires-Dist: cloudpickle>=2.2.0; extra == "client"
Description-Content-Type: text/markdown

{readme_text}
"""

wheel_meta = f"""Wheel-Version: 1.0
Generator: spark-rust deploy/build-wheel.sh
Root-Is-Purelib: false
Tag: py3-none-{plat_tag}
"""

entry_points = """[console_scripts]
spark-rust = spark_rust.cli:main
spark-rust-connect = spark_rust.cli:main_connect
spark-rust-master = spark_rust.cli:main_master
spark-rust-worker = spark_rust.cli:main_worker
"""

files: list[tuple[str, bytes, int]] = []

def add_file(arcname: str, data: bytes, mode: int = 0o644) -> None:
    files.append((arcname, data, mode))

pkg_src = repo / "python" / "spark_rust_pkg" / "spark_rust"
add_file("spark_rust/__init__.py", (pkg_src / "__init__.py").read_bytes(), 0o644)
add_file("spark_rust/cli.py", (pkg_src / "cli.py").read_bytes(), 0o644)
add_file("spark_rust/_k8s/spark-rust.yaml", (repo / "deploy" / "k8s" / "spark-rust.yaml").read_bytes(), 0o644)
add_file("spark_rust_rdd.py", (repo / "python" / "spark_rust_rdd.py").read_bytes(), 0o644)
add_file("spark_rust_hll_tables.py", (repo / "python" / "spark_rust_hll_tables.py").read_bytes(), 0o644)

def maybe_strip(data: bytes) -> bytes:
    if os.environ.get("NO_STRIP", "0") != "1":
        import shutil, subprocess, tempfile
        if shutil.which("strip"):
            with tempfile.NamedTemporaryFile(delete=False) as tf:
                tf.write(data)
                tmp_bin = tf.name
            try:
                subprocess.run(["strip", "--strip-unneeded", tmp_bin], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                data = Path(tmp_bin).read_bytes()
            finally:
                Path(tmp_bin).unlink(missing_ok=True)
    return data

multicall = bin_dir / "spark-rust-bin"
if multicall.is_file():
    add_file("spark_rust/_bin/spark-rust-bin", maybe_strip(multicall.read_bytes()), 0o755)
else:
    for bin_name in ("master", "worker", "connect"):
        src = bin_dir / f"spark-rust-{bin_name}"
        if not src.is_file():
            src = bin_dir / bin_name
        if not src.is_file():
            raise FileNotFoundError(f"missing release binary spark-rust-bin or {bin_name} in {bin_dir}")
        add_file(f"spark_rust/_bin/spark-rust-{bin_name}", maybe_strip(src.read_bytes()), 0o755)

add_file(f"{dist_info}/METADATA", metadata.encode("utf-8"), 0o644)
add_file(f"{dist_info}/WHEEL", wheel_meta.encode("utf-8"), 0o644)
add_file(f"{dist_info}/entry_points.txt", entry_points.encode("utf-8"), 0o644)
if (repo / "LICENSE").is_file():
    add_file(f"{dist_info}/LICENSE", (repo / "LICENSE").read_bytes(), 0o644)

records = []
with zipfile.ZipFile(wheel_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
    for arcname, data, mode in files:
        zi = zipfile.ZipInfo(arcname)
        zi.date_time = (2026, 12, 30, 0, 0, 0)
        zi.compress_type = zipfile.ZIP_DEFLATED
        zi.external_attr = (stat.S_IFREG | mode) << 16
        zf.writestr(zi, data)
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")
        records.append(f"{arcname},sha256={digest},{len(data)}")
    record_path = f"{dist_info}/RECORD"
    records.append(f"{record_path},,")
    zi = zipfile.ZipInfo(record_path)
    zi.date_time = (2026, 12, 30, 0, 0, 0)
    zi.compress_type = zipfile.ZIP_DEFLATED
    zi.external_attr = (stat.S_IFREG | 0o644) << 16
    zf.writestr(zi, ("\n".join(records) + "\n").encode("utf-8"))

print(f"Built wheel: {wheel_path} ({wheel_path.stat().st_size / (1024 * 1024):.1f} MiB)")
PY

(cd "$OUT_DIR" && sha256sum "spark_rust-${VERSION}-py3-none-${PLAT_TAG}.whl" > "spark_rust-${VERSION}-py3-none-${PLAT_TAG}.whl.sha256")
cat "$OUT_DIR/spark_rust-${VERSION}-py3-none-${PLAT_TAG}.whl.sha256"
