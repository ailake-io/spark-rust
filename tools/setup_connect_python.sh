#!/usr/bin/env bash
set -euo pipefail

tool_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${tool_dir}/.." && pwd)"
python_bin="${1:-python3}"
python_version="$("${python_bin}" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
venv_dir="${repo_root}/.venv/connect-worker-${python_version}"

"${python_bin}" -m venv "${venv_dir}"
"${venv_dir}/bin/python" -m pip install -r "${repo_root}/crates/engine-connect/python-requirements.txt"
"${venv_dir}/bin/python" -c 'import cloudpickle, pandas, pyarrow'

printf 'Connect worker Python: %s\n' "${venv_dir}/bin/python"
printf 'Run tests with: SPARK_RUST_PYTHON_EXECUTABLE="%s/bin/python" cargo test -p engine-connect --test native_connect_python_udf\n' "${venv_dir}"
