"""Independent local worker process for deterministic stage operators."""

from __future__ import annotations

import argparse
import os
import sys
import threading
import time
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .net import post_json, read_json, write_json
from .operators import checksum, execute_stage


class WorkerContext:
    def __init__(self, worker_id: str, coordinator: str, work_units: int) -> None:
        self.worker_id = worker_id
        self.coordinator = coordinator.rstrip("/")
        self.work_units = work_units
        self.pid = os.getpid()
        self.started_at = time.time()
        self.lock = threading.Lock()
        self.total_executions = 0
        self.total_adoptions = 0
        self.stage_executions: dict[str, int] = defaultdict(int)
        self.last_error: str | None = None

    def metrics(self) -> dict[str, Any]:
        with self.lock:
            return {
                "worker_id": self.worker_id,
                "pid": self.pid,
                "total_executions": self.total_executions,
                "total_adoptions": self.total_adoptions,
                "stage_executions": dict(self.stage_executions),
                "uptime_s": round(time.time() - self.started_at, 3),
                "last_error": self.last_error,
            }


def _verify_envelope(envelope: dict[str, Any]) -> bool:
    token = envelope.get("output_checksum")
    return bool(token) and token == checksum(
        {k: v for k, v in envelope.items() if k != "output_checksum"}
    )


def make_handler(ctx: WorkerContext) -> type[BaseHTTPRequestHandler]:
    class WorkerHandler(BaseHTTPRequestHandler):
        server_version = "SegmentWorker/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:
            sys.stderr.write(f"[{time.strftime('%H:%M:%S')}] {ctx.worker_id}: {fmt % args}\n")

        def do_GET(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] == "/health":
                write_json(self, 200, {"ok": True, **ctx.metrics()})
                return
            if self.path.split("?", 1)[0] == "/metrics":
                write_json(self, 200, {"ok": True, **ctx.metrics()})
                return
            write_json(self, 404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            try:
                body = read_json(self)
            except Exception as exc:  # noqa: BLE001
                write_json(self, 400, {"ok": False, "error": str(exc)})
                return

            if path == "/execute":
                self._execute(body)
            elif path == "/adopt":
                self._adopt(body)
            elif path == "/admin/shutdown":
                write_json(self, 202, {"ok": True, "shutting_down": True})
                threading.Thread(target=self.server.shutdown, daemon=True).start()
            else:
                write_json(self, 404, {"ok": False, "error": "not found"})

        def _execute(self, task: dict[str, Any]) -> None:
            required = ("request_id", "stage_idx", "attempt_no", "epoch", "input")
            missing = [key for key in required if key not in task]
            if missing:
                write_json(self, 400, {"ok": False, "error": f"missing fields: {missing}"})
                return

            request_id = task["request_id"]
            stage_idx = int(task["stage_idx"])
            attempt_no = int(task["attempt_no"])
            epoch = int(task["epoch"])
            fault = task.get("fault") or {}
            fault_type = fault.get("type", "none")
            delay_s = max(0, int(fault.get("delay_ms", 0))) / 1000.0

            def deliver(envelope: dict[str, Any]) -> tuple[int, dict[str, Any]]:
                return post_json(
                    ctx.coordinator + "/internal/deliver",
                    {
                        "request_id": request_id,
                        "stage_idx": stage_idx,
                        "attempt_no": attempt_no,
                        "epoch": epoch,
                        "worker_id": ctx.worker_id,
                        "envelope": envelope,
                    },
                    timeout=5.0,
                )

            try:
                # Fault: the stage is slow before any intermediate is durable.
                if fault_type == "slow_before_delivery":
                    time.sleep(delay_s)
                elif fault_type == "error_before_delivery":
                    raise RuntimeError("injected deterministic operator failure before delivery")
                elif fault_type == "slow_after_delivery":
                    pre_delay_s = max(0, int(fault.get("pre_delivery_delay_ms", 0))) / 1000.0
                    if pre_delay_s:
                        time.sleep(pre_delay_s)

                work_units = int(task.get("work_units", ctx.work_units))
                envelope = execute_stage(stage_idx, task["input"], work_units)

                with ctx.lock:
                    ctx.total_executions += 1
                    ctx.stage_executions[str(stage_idx)] += 1

                status, delivery = deliver(envelope)
                if status >= 400 or not delivery.get("accepted", False):
                    # A fenced old attempt is expected during recovery tests.
                    write_json(
                        self,
                        409 if delivery.get("stale") else 502,
                        {
                            "ok": False,
                            "stale": bool(delivery.get("stale")),
                            "delivery": delivery,
                            "worker_id": ctx.worker_id,
                        },
                    )
                    return

                # Fault: result was durably handed to the coordinator/next stage,
                # but the synchronous execute response is lost/times out.
                if fault_type == "slow_after_delivery":
                    time.sleep(delay_s)
                    # Simulate an at-least-once relay/retry after the timeout.
                    # Recovery must fence this stale epoch and keep one output.
                    try:
                        late_status, late_delivery = deliver(envelope)
                    except Exception as exc:  # noqa: BLE001
                        late_status, late_delivery = 0, {"error": str(exc)}
                    write_json(
                        self,
                        200,
                        {
                            "ok": True,
                            "envelope": envelope,
                            "delivery": delivery,
                            "late_redelivery": {
                                "status": late_status,
                                "response": late_delivery,
                            },
                            "worker_id": ctx.worker_id,
                        },
                    )
                    return

                if fault_type == "panic_after_delivery":
                    # Best-effort response is impossible after os._exit; deliver first.
                    os._exit(13)

                write_json(
                    self,
                    200,
                    {
                        "ok": True,
                        "envelope": envelope,
                        "delivery": delivery,
                        "worker_id": ctx.worker_id,
                        "pid": ctx.pid,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                with ctx.lock:
                    ctx.last_error = str(exc)
                try:
                    post_json(
                        ctx.coordinator + "/internal/attempt-error",
                        {
                            "request_id": request_id,
                            "stage_idx": stage_idx,
                            "attempt_no": attempt_no,
                            "epoch": epoch,
                            "worker_id": ctx.worker_id,
                            "error": str(exc),
                        },
                        timeout=2.0,
                    )
                except Exception:  # noqa: BLE001
                    pass
                write_json(self, 500, {"ok": False, "error": str(exc), "worker_id": ctx.worker_id})

        def _adopt(self, body: dict[str, Any]) -> None:
            try:
                envelope = body["intermediate"]
                expected = body.get("checksum")
                if not _verify_envelope(envelope):
                    write_json(self, 422, {"ok": False, "error": "intermediate checksum invalid"})
                    return
                if expected and envelope.get("output_checksum") != expected:
                    write_json(self, 422, {"ok": False, "error": "checksum mismatch"})
                    return
                # A real takeover would warm local indexes/caches here.  The
                # important guarantee is that execute_stage is not called and
                # no output is re-emitted.
                with ctx.lock:
                    ctx.total_adoptions += 1
                write_json(
                    self,
                    200,
                    {
                        "ok": True,
                        "adopted": True,
                        "worker_id": ctx.worker_id,
                        "pid": ctx.pid,
                        "checksum": envelope["output_checksum"],
                    },
                )
            except Exception as exc:  # noqa: BLE001
                write_json(self, 400, {"ok": False, "error": str(exc)})

    return WorkerHandler


def register_loop(ctx: WorkerContext, port: int, stop: threading.Event) -> None:
    base_url = f"http://127.0.0.1:{port}"
    while not stop.is_set():
        try:
            post_json(
                ctx.coordinator + "/internal/workers/register",
                {
                    "worker_id": ctx.worker_id,
                    "base_url": base_url,
                    "pid": ctx.pid,
                    "metadata": {"work_units": ctx.work_units},
                },
                timeout=2.0,
            )
        except Exception:  # noqa: BLE001
            pass
        stop.wait(1.0)


def serve(worker_id: str, port: int, coordinator: str, work_units: int = 2) -> None:
    ctx = WorkerContext(worker_id, coordinator, work_units)
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(ctx))
    stop = threading.Event()
    registrar = threading.Thread(target=register_loop, args=(ctx, port, stop), daemon=True)
    registrar.start()
    print(f"worker {worker_id} listening on http://127.0.0.1:{port} pid={os.getpid()}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Deterministic inference stage worker")
    parser.add_argument("--id", required=True, help="worker id")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--coordinator", required=True)
    parser.add_argument("--work-units", type=int, default=2)
    args = parser.parse_args()
    serve(args.id, args.port, args.coordinator, args.work_units)


if __name__ == "__main__":
    main()
