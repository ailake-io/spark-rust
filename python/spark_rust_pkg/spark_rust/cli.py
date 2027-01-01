"""CLI entrypoints installed by `pip install spark-rust`."""

from __future__ import annotations

import os
import re
import secrets
import shutil
import subprocess
import sys

from . import __version__, bin_dir, binary_command, k8s_manifest_path


def _exec_binary(name: str, argv: list[str]) -> None:
    cmd = binary_command(name)
    os.execv(cmd[0], [*cmd, *argv])


def main_connect() -> None:
    _exec_binary("connect", sys.argv[1:])


def main_master() -> None:
    _exec_binary("master", sys.argv[1:])


def main_worker() -> None:
    _exec_binary("worker", sys.argv[1:])


def _run_k8s(args: list[str]) -> None:
    if not args or args[0] in ("-h", "--help", "help"):
        print(
            "Usage: spark-rust k8s <deploy|scale|status|port-forward|delete> [options]\n"
            "  deploy [--namespace NS] [--workers N] [--image IMG]\n"
            "  scale <N> [--namespace NS]\n"
            "  status [--namespace NS]\n"
            "  port-forward [--namespace NS] [--port 15002]\n"
            "  delete [--namespace NS]"
        )
        return
    if not shutil.which("kubectl"):
        print("kubectl is required for Kubernetes mode", file=sys.stderr)
        raise SystemExit(1)

    sub = args[0]
    rest = args[1:]
    ns = os.environ.get("SPARK_RUST_K8S_NAMESPACE", "default")
    workers = None
    image = None
    port = "15002"
    manifest = k8s_manifest_path()

    if sub == "scale" and rest and not rest[0].startswith("-"):
        workers = rest.pop(0)
    i = 0
    while i < len(rest):
        flag = rest[i]
        if flag in ("-n", "--namespace"):
            ns = rest[i + 1]
            i += 2
        elif flag == "--workers":
            workers = rest[i + 1]
            i += 2
        elif flag == "--image":
            image = rest[i + 1]
            i += 2
        elif flag == "--port":
            port = rest[i + 1]
            i += 2
        else:
            print(f"spark-rust k8s: unknown option {flag!r}", file=sys.stderr)
            raise SystemExit(2)

    if sub == "deploy":
        if manifest is None or not manifest.is_file():
            print("bundled Kubernetes manifest not found", file=sys.stderr)
            raise SystemExit(1)
        check = subprocess.run(
            ["kubectl", "-n", ns, "get", "secret", "spark-rust"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if check.returncode != 0:
            token = os.environ.get("SPARK_RUST_TOKEN") or secrets.token_hex(24)
            subprocess.run(
                [
                    "kubectl",
                    "-n",
                    ns,
                    "create",
                    "secret",
                    "generic",
                    "spark-rust",
                    f"--from-literal=token={token}",
                ],
                check=True,
            )
        content = manifest.read_text(encoding="utf-8")
        if image:
            content = re.sub(r"image:\s+(?:ghcr\.io/ailake-io/)?spark-rust:\S+", f"image: {image}", content)
        subprocess.run(["kubectl", "-n", ns, "apply", "-f", "-"], input=content, text=True, check=True)
        if workers:
            subprocess.run(
                ["kubectl", "-n", ns, "scale", "statefulset", "spark-rust-worker", f"--replicas={workers}"],
                check=True,
            )
    elif sub == "scale":
        if not workers:
            print("usage: spark-rust k8s scale <replicas> [--namespace NS]", file=sys.stderr)
            raise SystemExit(2)
        subprocess.run(
            ["kubectl", "-n", ns, "scale", "statefulset", "spark-rust-worker", f"--replicas={workers}"],
            check=True,
        )
    elif sub == "status":
        subprocess.run(["kubectl", "-n", ns, "get", "pods,svc,statefulset,deployment"], check=True)
    elif sub == "port-forward":
        subprocess.run(
            ["kubectl", "-n", ns, "port-forward", "svc/spark-rust-connect", f"{port}:15002"],
            check=True,
        )
    elif sub == "delete":
        if manifest and manifest.is_file():
            subprocess.run(
                ["kubectl", "-n", ns, "delete", "-f", str(manifest), "--ignore-not-found"],
                check=True,
            )
    else:
        print(f"spark-rust k8s: unknown subcommand {sub!r}", file=sys.stderr)
        raise SystemExit(2)


def main() -> None:
    args = sys.argv[1:]
    if not args or args[0] in ("-h", "--help", "help"):
        print(
            "Usage: spark-rust <connect|master|worker|k8s|version|bin-dir> [args...]\n"
            f"spark-rust {__version__} (Linux — Single-node / Standalone / Kubernetes)"
        )
        return
    cmd, rest = args[0], args[1:]
    if cmd in ("-V", "--version", "version"):
        print(f"spark-rust {__version__}")
        return
    if cmd == "bin-dir":
        bdir = bin_dir()
        print(str(bdir) if bdir else "")
        return
    if cmd in ("connect", "master", "worker"):
        _exec_binary(cmd, rest)
    if cmd == "k8s":
        _run_k8s(rest)
        return
    print(f"spark-rust: unknown command {cmd!r}", file=sys.stderr)
    raise SystemExit(2)
