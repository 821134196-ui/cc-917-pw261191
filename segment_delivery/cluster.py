"""Launch coordinator and multiple real worker OS processes."""

from __future__ import annotations

import contextlib
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

from .net import post_json

ROOT = Path(__file__).resolve().parent.parent


def find_free_port() -> int:
    return find_free_ports(1)[0]


def find_free_ports(count: int) -> list[int]:
    socks: list[socket.socket] = []
    ports: list[int] = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            ports.append(int(sock.getsockname()[1]))
            socks.append(sock)
    finally:
        for sock in socks:
            sock.close()
    return ports


def wait_for_health(url: str, timeout_s: float = 15.0, expect_workers: int = 0) -> dict[str, Any]:
    deadline = time.time() + timeout_s
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url + "/api/health", timeout=0.5) as response:
                import json

                data = json.loads(response.read().decode("utf-8"))
                if expect_workers == 0 or data.get("healthy_workers", 0) >= expect_workers:
                    return data
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            time.sleep(0.12)
    raise TimeoutError(f"service at {url} did not become ready: {last_error}")


class LocalCluster:
    def __init__(
        self,
        *,
        worker_count: int = 3,
        coordinator_port: int | None = None,
        worker_base_port: int | None = None,
        runtime_dir: str | Path | None = None,
        work_units: int = 1,
    ) -> None:
        self.worker_count = worker_count
        if coordinator_port is None and worker_base_port is None:
            free_ports = find_free_ports(worker_count + 1)
            self.coordinator_port = free_ports[0]
            self.worker_ports = free_ports[1:]
        else:
            self.coordinator_port = coordinator_port or find_free_port()
            self.worker_ports = (
                [worker_base_port + i for i in range(worker_count)]
                if worker_base_port
                else find_free_ports(worker_count)
            )
        self.runtime_dir = Path(runtime_dir or tempfile.mkdtemp(prefix="segment-delivery-"))
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.runtime_dir / "coordinator.db"
        self.log_dir = self.runtime_dir / "logs"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.coordinator_url = f"http://127.0.0.1:{self.coordinator_port}"
        self.processes: list[subprocess.Popen[Any]] = []
        self.log_files: list[Any] = []
        self.work_units = work_units

    def __enter__(self) -> "LocalCluster":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()

    def _popen(self, name: str, args: list[str]) -> subprocess.Popen[Any]:
        log_path = self.log_dir / f"{name}.log"
        log_file = log_path.open("w", encoding="utf-8")
        self.log_files.append(log_file)
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        env["PYTHONUNBUFFERED"] = "1"
        process = subprocess.Popen(
            args,
            cwd=str(ROOT),
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.processes.append(process)
        return process

    def start(self) -> None:
        python = sys.executable
        self._popen(
            "coordinator",
            [
                python,
                "-u",
                "-m",
                "segment_delivery.coordinator",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.coordinator_port),
                "--state",
                str(self.db_path),
            ],
        )
        wait_for_health(self.coordinator_url, timeout_s=20)

        for idx, port in enumerate(self.worker_ports, start=1):
            worker_id = f"worker-{idx}"
            self._popen(
                worker_id,
                [
                    python,
                    "-u",
                    "-m",
                    "segment_delivery.worker",
                    "--id",
                    worker_id,
                    "--port",
                    str(port),
                    "--coordinator",
                    self.coordinator_url,
                    "--work-units",
                    str(self.work_units),
                ],
            )

        health = wait_for_health(
            self.coordinator_url, timeout_s=20, expect_workers=self.worker_count
        )
        if health.get("healthy_workers") != self.worker_count:
            # wait_for_health uses >=; report but continue if enough.
            pass

    def stop(self) -> None:
        for process in self.processes:
            if process.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGTERM)
        deadline = time.time() + 5
        while time.time() < deadline:
            if all(p.poll() is not None for p in self.processes):
                break
            time.sleep(0.05)
        for process in self.processes:
            if process.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
        for handle in self.log_files:
            with contextlib.suppress(Exception):
                handle.close()

    def tail_logs(self, lines: int = 40) -> str:
        chunks = []
        for log_path in sorted(self.log_dir.glob("*.log")):
            try:
                text = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
                chunks.append(f"===== {log_path.name} =====\n" + "\n".join(text[-lines:]))
            except Exception:  # noqa: BLE001
                continue
        return "\n\n".join(chunks)

    def post(self, path: str, payload: dict[str, Any], timeout: float = 10.0) -> tuple[int, dict[str, Any]]:
        return post_json(self.coordinator_url + path, payload, timeout=timeout)
