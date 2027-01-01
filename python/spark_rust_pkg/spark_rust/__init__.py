"""Python launcher and Spark Connect helper for spark-rust (Linux).

Supports all three Apache Spark deployment modes:
  1. ``mode="local"``      — single-node in-process engine via local Connect server
  2. ``mode="standalone"`` — distributed cluster (master + N workers + Connect)
  3. ``mode="k8s"``        — Kubernetes cluster via ``kubectl port-forward``
"""

from __future__ import annotations

import atexit
import base64
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Dict, List, Optional

__version__ = "1.0.1"
__all__ = [
    "__version__",
    "SparkRustServer",
    "SparkRustCluster",
    "bin_dir",
    "binary_path",
    "binary_command",
    "k8s_manifest_path",
    "start_connect_server",
    "start_standalone_cluster",
    "connect",
    "install_rdd",
]

_MANAGED_RESOURCES: list[object] = []


def bin_dir() -> Optional[Path]:
    """Return the directory containing bundled spark-rust binaries, if present."""
    bundled = Path(__file__).resolve().parent / "_bin"
    if bundled.is_dir():
        return bundled
    install_dir = os.environ.get("SPARK_RUST_INSTALL_DIR")
    if install_dir:
        candidate = Path(install_dir) / "bin"
        if candidate.is_dir():
            return candidate
    return None


def k8s_manifest_path() -> Optional[Path]:
    """Return the bundled Kubernetes manifest (`spark-rust.yaml`), if present."""
    bundled = Path(__file__).resolve().parent / "_k8s" / "spark-rust.yaml"
    if bundled.is_file():
        return bundled
    install_dir = os.environ.get("SPARK_RUST_INSTALL_DIR")
    if install_dir:
        candidate = Path(install_dir) / "kubernetes" / "spark-rust.yaml"
        if candidate.is_file():
            return candidate
    return None


def binary_command(name: str) -> List[str]:
    """Resolve the command argv prefix to invoke `connect`, `master`, or `worker`.

    Supports both the unified multicall binary (`spark-rust-bin <service>`) and
    standalone/symlinked `spark-rust-<service>` binaries.
    """
    canonical = name if name.startswith("spark-rust-") else f"spark-rust-{name}"
    short = name.removeprefix("spark-rust-")
    bdir = bin_dir()
    if bdir is not None:
        for candidate in (bdir / canonical, bdir / short):
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return [str(candidate)]
        multicall = bdir / "spark-rust-bin"
        if multicall.is_file() and os.access(multicall, os.X_OK):
            return [str(multicall), short]
    for candidate in (canonical, short):
        found = shutil.which(candidate)
        if found:
            return [found]
    found_multi = shutil.which("spark-rust-bin")
    if found_multi:
        return [found_multi, short]
    raise FileNotFoundError(
        f"could not locate {canonical!r} or 'spark-rust-bin'; install the Linux spark-rust wheel "
        "or run deploy/install.sh"
    )


def binary_path(name: str) -> str:
    """Resolve a spark-rust executable path (`connect`, `master`, `worker`, or `spark-rust-*`)."""
    return binary_command(name)[0]


def _pick_free_port(host: str = "127.0.0.1") -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((host, 0))
        return int(sock.getsockname()[1])


def _wait_for_port(
    host: str, port: int, timeout: float, proc: subprocess.Popen, label: str = "spark-rust-connect"
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"{label} exited early with code {proc.returncode}")
        try:
            with socket.create_connection((host, port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"timed out after {timeout:.1f}s waiting for {label} on {host}:{port}")


def _terminate_process(proc: subprocess.Popen, timeout: float = 5.0) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


class SparkRustServer:
    """Managed local spark-rust-connect (or port-forward) server."""

    def __init__(
        self,
        proc: subprocess.Popen,
        host: str,
        port: int,
        *,
        token: Optional[str] = None,
    ) -> None:
        self.process = proc
        self.host = host
        self.port = port
        self.token = token

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def remote_url(self) -> str:
        if self.token:
            return f"sc://{self.host}:{self.port}/;token={self.token}"
        return f"sc://{self.host}:{self.port}"

    def is_running(self) -> bool:
        return self.process.poll() is None

    def stop(self, timeout: float = 5.0) -> None:
        _terminate_process(self.process, timeout=timeout)

    def __enter__(self) -> "SparkRustServer":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


class SparkRustCluster:
    """Managed standalone distributed cluster (master + N workers + Connect)."""

    def __init__(
        self,
        master: subprocess.Popen,
        workers: List[subprocess.Popen],
        connect_proc: subprocess.Popen,
        *,
        master_port: int,
        ui_port: int,
        connect_port: int,
        work_dir: Path,
    ) -> None:
        self.master = master
        self.workers = workers
        self.connect = connect_proc
        self.master_port = master_port
        self.ui_port = ui_port
        self.connect_port = connect_port
        self.work_dir = work_dir

    @property
    def master_url(self) -> str:
        return f"sr://127.0.0.1:{self.master_port}"

    @property
    def ui_url(self) -> str:
        return f"http://127.0.0.1:{self.ui_port}"

    @property
    def remote_url(self) -> str:
        return f"sc://127.0.0.1:{self.connect_port}"

    def stop(self, timeout: float = 5.0) -> None:
        _terminate_process(self.connect, timeout=timeout)
        for worker in self.workers:
            _terminate_process(worker, timeout=timeout)
        _terminate_process(self.master, timeout=timeout)
        shutil.rmtree(self.work_dir, ignore_errors=True)

    def __enter__(self) -> "SparkRustCluster":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


def _cleanup_managed_resources() -> None:
    for res in reversed(list(_MANAGED_RESOURCES)):
        try:
            res.stop(timeout=3.0)  # type: ignore[attr-defined]
        except Exception:
            pass
    _MANAGED_RESOURCES.clear()


atexit.register(_cleanup_managed_resources)


def start_connect_server(
    addr: str = "127.0.0.1:0",
    *,
    master: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    wait_timeout: float = 15.0,
) -> SparkRustServer:
    """Start a local `spark-rust-connect` server (single-node or pointing to `master`)."""
    if ":" in addr:
        host, port_s = addr.rsplit(":", 1)
        port = int(port_s)
    else:
        host, port = addr, 15002
    if port == 0:
        port = _pick_free_port(host)

    child_env = os.environ.copy()
    child_env["SPARK_RUST_CONNECT_ADDR"] = f"{host}:{port}"
    child_env.setdefault("SPARK_RUST_PYTHON_EXECUTABLE", sys.executable)
    if master:
        child_env["SPARK_RUST_MASTER"] = master
    if env:
        child_env.update(env)

    cmd = binary_command("connect")
    proc = subprocess.Popen(cmd, env=child_env)
    try:
        _wait_for_port(host, port, wait_timeout, proc)
    except Exception:
        _terminate_process(proc, timeout=3.0)
        raise
    server = SparkRustServer(proc, host, port)
    _MANAGED_RESOURCES.append(server)
    return server


def start_standalone_cluster(
    *,
    workers: int = 2,
    cores_per_worker: Optional[int] = None,
    env: Optional[Dict[str, str]] = None,
    wait_timeout: float = 20.0,
) -> SparkRustCluster:
    """Start a managed standalone distributed cluster (master + N workers + Connect)."""
    if workers < 1:
        raise ValueError("workers must be >= 1")

    work_dir = Path(tempfile.mkdtemp(prefix="spark_rust_standalone_"))
    master_port = _pick_free_port("127.0.0.1")
    ui_port = _pick_free_port("127.0.0.1")
    connect_port = _pick_free_port("127.0.0.1")
    cluster_secret = os.environ.get("SPARK_RUST_CLUSTER_SECRET") or secrets.token_hex(16)

    base_env = os.environ.copy()
    base_env["SPARK_RUST_CLUSTER_SECRET"] = cluster_secret
    base_env.setdefault("SPARK_RUST_PYTHON_EXECUTABLE", sys.executable)
    if env:
        base_env.update(env)

    master_proc = subprocess.Popen(
        [
            *binary_command("master"),
            "--host",
            "127.0.0.1",
            "--port",
            str(master_port),
            "--ui-port",
            str(ui_port),
            "--data-dir",
            str(work_dir / "master"),
        ],
        env=base_env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    worker_procs: List[subprocess.Popen] = []
    connect_proc: Optional[subprocess.Popen] = None
    try:
        _wait_for_port("127.0.0.1", master_port, wait_timeout, master_proc, "spark-rust-master")
        for idx in range(workers):
            w_port = _pick_free_port("127.0.0.1")
            w_args = [
                *binary_command("worker"),
                f"127.0.0.1:{master_port}",
                "--bind",
                "127.0.0.1",
                "--host",
                "127.0.0.1",
                "--port",
                str(w_port),
                "--work-dir",
                str(work_dir / f"worker-{idx}"),
            ]
            if cores_per_worker is not None:
                w_args.extend(["--cores", str(cores_per_worker)])
            wp = subprocess.Popen(
                w_args,
                env=base_env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            worker_procs.append(wp)
        time.sleep(0.6)

        connect_env = base_env.copy()
        connect_env["SPARK_RUST_MASTER"] = f"sr://127.0.0.1:{master_port}"
        connect_env["SPARK_RUST_CONNECT_ADDR"] = f"127.0.0.1:{connect_port}"
        connect_env.setdefault("SPARK_RUST_WAREHOUSE_DIR", str(work_dir / "warehouse"))
        connect_proc = subprocess.Popen(
            binary_command("connect"),
            env=connect_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _wait_for_port("127.0.0.1", connect_port, wait_timeout, connect_proc, "spark-rust-connect")
    except Exception:
        if connect_proc is not None:
            _terminate_process(connect_proc, timeout=3.0)
        for wp in worker_procs:
            _terminate_process(wp, timeout=3.0)
        _terminate_process(master_proc, timeout=3.0)
        shutil.rmtree(work_dir, ignore_errors=True)
        raise

    cluster = SparkRustCluster(
        master_proc,
        worker_procs,
        connect_proc,
        master_port=master_port,
        ui_port=ui_port,
        connect_port=connect_port,
        work_dir=work_dir,
    )
    _MANAGED_RESOURCES.append(cluster)
    return cluster


def _start_k8s_port_forward(
    *,
    namespace: str = "default",
    service: str = "spark-rust-connect",
    token: Optional[str] = None,
    wait_timeout: float = 20.0,
) -> SparkRustServer:
    if not shutil.which("kubectl"):
        raise FileNotFoundError("kubectl is required for mode='k8s'")
    if token is None:
        out = subprocess.run(
            [
                "kubectl",
                "-n",
                namespace,
                "get",
                "secret",
                "spark-rust",
                "-o",
                "jsonpath={.data.token}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if out.returncode == 0 and out.stdout.strip():
            token = base64.b64decode(out.stdout.strip()).decode("utf-8")

    local_port = _pick_free_port("127.0.0.1")
    proc = subprocess.Popen(
        [
            "kubectl",
            "-n",
            namespace,
            "port-forward",
            f"svc/{service}",
            f"{local_port}:15002",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_for_port("127.0.0.1", local_port, wait_timeout, proc, "kubectl port-forward")
    except Exception:
        _terminate_process(proc, timeout=3.0)
        raise
    # Use `localhost` so PySpark accepts bearer tokens over loopback without TLS.
    srv = SparkRustServer(proc, "localhost", local_port, token=token)
    _MANAGED_RESOURCES.append(srv)
    return srv


def install_rdd(*, trust_server: bool = False) -> None:
    """Install the spark-rust RDD adapter (`spark.sparkContext` and `df.rdd`)."""
    import spark_rust_rdd

    spark_rust_rdd.install(trust_server=trust_server)


def connect(
    remote: Optional[str] = None,
    *,
    mode: str = "local",
    addr: str = "127.0.0.1:0",
    master: Optional[str] = None,
    workers: int = 2,
    namespace: str = "default",
    token: Optional[str] = None,
    rdd: bool = False,
    trust_server: bool = False,
    conf: Optional[Dict[str, str]] = None,
):
    """Return a PySpark `SparkSession` connected to spark-rust.

    Modes (matching Apache Spark's 3 deployment modes):
      - ``mode="local"`` (default): single-node local ``spark-rust-connect`` server.
      - ``mode="standalone"``: distributed standalone cluster (auto-starts a
        managed ``master`` + ``workers`` + ``connect`` when ``master`` is None,
        or connects through an existing ``master="sr://host:7077"``).
      - ``mode="k8s"``: Kubernetes cluster via ``kubectl port-forward`` on
        ``svc/spark-rust-connect`` in ``namespace``.

    Pass an explicit ``remote="sc://..."`` URL to connect directly to an
    already-running spark-rust Connect endpoint.
    """
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise ImportError(
            "pyspark is required to open a SparkSession; install it via "
            "`pip install 'spark-rust[client]'` or `pip install pyspark`"
        ) from exc

    if rdd:
        install_rdd(trust_server=trust_server)

    if remote is None:
        m = mode.strip().lower()
        if m == "local":
            server = start_connect_server(addr=addr, master=master)
            remote = server.remote_url
        elif m in ("standalone", "cluster", "distributed"):
            if master is not None:
                server = start_connect_server(addr=addr, master=master)
                remote = server.remote_url
            else:
                cluster = start_standalone_cluster(workers=workers)
                remote = cluster.remote_url
        elif m in ("k8s", "kubernetes"):
            server = _start_k8s_port_forward(namespace=namespace, token=token)
            remote = server.remote_url
        else:
            raise ValueError(
                f"unknown mode {mode!r}; expected 'local', 'standalone', or 'k8s'"
            )

    builder = SparkSession.builder.remote(remote)
    if conf:
        for key, value in conf.items():
            builder = builder.config(key, value)
    return builder.getOrCreate()
