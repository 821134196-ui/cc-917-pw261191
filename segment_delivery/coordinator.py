"""Coordinator HTTP API and static fault-injection interface."""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from .ledger import ConflictError, Ledger
from .net import read_json, write_json
from .pipeline import PipelineManager

WEB_DIR = Path(__file__).resolve().parent / "web"

STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
}


class CoordinatorServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], ledger: Ledger, pipeline: PipelineManager):
        super().__init__(address, CoordinatorHandler)
        self.ledger = ledger
        self.pipeline = pipeline


class CoordinatorHandler(BaseHTTPRequestHandler):
    server_version = "SegmentCoordinator/1.0"

    @property
    def ledger(self) -> Ledger:
        return self.server.ledger  # type: ignore[attr-defined]

    @property
    def pipeline(self) -> PipelineManager:
        return self.server.pipeline  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args: Any) -> None:
        sys.stderr.write(f"[{time.strftime('%H:%M:%S')}] coordinator: {fmt % args}\n")

    # ---------- response helpers ----------

    def _json(self, status: int, value: Any) -> None:
        write_json(self, status, value)

    def _static(self, path: str) -> None:
        if path not in STATIC_FILES:
            self._json(404, {"ok": False, "error": "static file not found"})
            return
        filename, content_type = STATIC_FILES[path]
        file_path = WEB_DIR / filename
        body = file_path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    # ---------- GET ----------

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)

        if path in STATIC_FILES:
            self._static(path)
            return

        if path == "/api/health":
            workers = self.ledger.list_workers()
            self._json(
                200,
                {
                    "ok": True,
                    "service": "segment-delivery-coordinator",
                    "time": time.time(),
                    "healthy_workers": sum(1 for w in workers if w["healthy"]),
                    "workers": workers,
                },
            )
            return

        if path == "/api/workers":
            self._json(200, {"ok": True, "workers": self.ledger.list_workers()})
            return

        if path == "/api/requests":
            self._json(200, {"ok": True, "requests": self.ledger.list_requests()})
            return

        if path == "/api/audit":
            ids = [r["request_id"] for r in self.ledger.list_requests(limit=1000)]
            reports = [self.ledger.audit_request(rid) for rid in ids]
            self._json(200, {"ok": all(r["ok"] for r in reports), "reports": reports})
            return

        match = re.fullmatch(r"/api/requests/([^/]+)", path)
        if match:
            req = self.ledger.get_request(match.group(1))
            if req is None:
                self._json(404, {"ok": False, "error": "request not found"})
            else:
                req["pipeline_running"] = self.pipeline.is_running(req["request_id"])
                self._json(200, {"ok": True, "request": req})
            return

        match = re.fullmatch(r"/api/requests/([^/]+)/audit", path)
        if match:
            try:
                report = self.ledger.audit_request(match.group(1))
                self._json(200, {"ok": report["ok"], "audit": report})
            except KeyError:
                self._json(404, {"ok": False, "error": "request not found"})
            return

        if path == "/api/events":
            request_id = query.get("request_id", [None])[0]
            limit = int(query.get("limit", ["200"])[0])
            self._json(200, {"ok": True, "events": self.ledger.events(request_id, limit=limit)})
            return

        self._json(404, {"ok": False, "error": "not found"})

    # ---------- POST ----------

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        try:
            body = read_json(self)
        except Exception as exc:  # noqa: BLE001
            self._json(400, {"ok": False, "error": str(exc)})
            return

        if path == "/api/requests":
            self._create_request(body)
            return

        match = re.fullmatch(r"/api/requests/([^/]+)/consumer/poll", path)
        if match:
            self._consumer_poll(match.group(1), body)
            return

        match = re.fullmatch(r"/api/requests/([^/]+)/consumer/ack", path)
        if match:
            self._consumer_ack(match.group(1), body)
            return

        match = re.fullmatch(r"/api/requests/([^/]+)/consumer/consume-all", path)
        if match:
            self._consume_all(match.group(1))
            return

        if path == "/internal/workers/register":
            self.ledger.upsert_worker(
                str(body["worker_id"]),
                str(body["base_url"]),
                body.get("pid"),
                body.get("metadata") or {},
            )
            self._json(200, {"ok": True})
            return

        if path == "/internal/workers/heartbeat":
            self.ledger.heartbeat(str(body["worker_id"]))
            self._json(200, {"ok": True})
            return

        if path == "/internal/deliver":
            try:
                result = self.ledger.deliver(
                    str(body["request_id"]),
                    int(body["stage_idx"]),
                    int(body["attempt_no"]),
                    int(body["epoch"]),
                    str(body["worker_id"]),
                    dict(body["envelope"]),
                )
            except ConflictError as exc:
                self._json(422, {"accepted": False, "error": str(exc)})
                return
            except (KeyError, ValueError) as exc:
                self._json(400, {"accepted": False, "error": str(exc)})
                return
            status = 200 if result.get("accepted") else (409 if result.get("stale") else 422)
            self._json(status, result)
            return

        if path == "/internal/attempt-error":
            self.ledger.add_event(
                "attempt.worker_error",
                f"{body.get('request_id')} 段 {body.get('stage_idx')} worker={body.get('worker_id')} "
                f"报告执行错误：{body.get('error')}",
                body.get("request_id"),
                level="error",
                detail=body,
            )
            self._json(200, {"ok": True})
            return

        self._json(404, {"ok": False, "error": "not found"})

    # ---------- API operations ----------

    def _create_request(self, body: dict[str, Any]) -> None:
        try:
            prompt = str(body.get("prompt") or "").strip() or "解释本地确定性算子如何完成分段推理"
            scenario = body.get("scenario")
            work_units = max(0, min(20, int(body.get("work_units", 2))))
            timeout_ms = max(100, min(30_000, int(body.get("stage_timeout_ms", 1200))))

            fault = body.get("fault")
            if fault is None and body.get("fault_type"):
                fault = {
                    "kind": scenario or "custom",
                    "stage_idx": int(body.get("fault_stage", 1)),
                    "type": body["fault_type"],
                    "delay_ms": int(body.get("fault_delay_ms", max(2000, timeout_ms + 900))),
                    "on_attempt": int(body.get("fault_on_attempt", 1)),
                }
                if body.get("target_worker_id"):
                    fault["target_worker_id"] = body["target_worker_id"]
            elif isinstance(fault, dict):
                fault.setdefault("on_attempt", 1)

            expected = self.pipeline.expected_checksum(prompt, work_units)
            req = self.ledger.create_request(
                prompt,
                scenario=scenario,
                work_units=work_units,
                stage_timeout_ms=timeout_ms,
                fault=fault,
                expected_checksum=expected,
            )
            self.pipeline.start(req["request_id"])
            self._json(202, {"ok": True, "request": req})
        except Exception as exc:  # noqa: BLE001
            self._json(400, {"ok": False, "error": str(exc)})

    def _consumer_poll(self, request_id: str, body: dict[str, Any]) -> None:
        try:
            max_messages = int(body.get("max_messages", 1))
            messages = self.ledger.consumer_poll(request_id, max_messages=max_messages)
            self._json(
                200,
                {
                    "ok": True,
                    "messages": [
                        {
                            "seq": m["seq"],
                            "stage_idx": m["stage_idx"],
                            "checksum": m["checksum"],
                            "worker_id": m["worker_id"],
                            "attempt_no": m["attempt_no"],
                        }
                        for m in messages
                    ],
                },
            )
        except KeyError:
            self._json(404, {"ok": False, "error": "request not found"})
        except ConflictError as exc:
            self._json(409, {"ok": False, "error": str(exc)})

    def _consumer_ack(self, request_id: str, body: dict[str, Any]) -> None:
        try:
            result = self.ledger.consumer_ack(request_id, int(body["seq"]))
            self._json(200, {"ok": True, **result})
        except KeyError:
            self._json(404, {"ok": False, "error": "request or seq not found"})
        except ConflictError as exc:
            self._json(409, {"ok": False, "error": str(exc)})

    def _consume_all(self, request_id: str) -> None:
        try:
            messages = self.ledger.consumer_poll(request_id, max_messages=1000)
            acks = []
            for message in messages:
                acks.append(self.ledger.consumer_ack(request_id, int(message["seq"])))
            audit = self.ledger.audit_request(request_id)
            self._json(
                200,
                {
                    "ok": True,
                    "returned": [m["seq"] for m in messages],
                    "acked": [m["seq"] for m in messages],
                    "ack_results": acks,
                    "audit": audit,
                },
            )
        except KeyError:
            self._json(404, {"ok": False, "error": "request not found"})
        except ConflictError as exc:
            self._json(409, {"ok": False, "error": str(exc)})


def serve(
    host: str = "127.0.0.1",
    port: int = 8765,
    db_path: str = ".runtime/coordinator.db",
) -> CoordinatorServer:
    ledger = Ledger(db_path)
    pipeline = PipelineManager(ledger)
    server = CoordinatorServer((host, port), ledger, pipeline)
    print(f"coordinator listening on http://{host}:{server.server_address[1]} db={db_path}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        ledger.close()
    return server


def main() -> None:
    parser = argparse.ArgumentParser(description="Segment delivery coordinator")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--state", default=".runtime/coordinator.db")
    args = parser.parse_args()
    serve(args.host, args.port, args.state)


if __name__ == "__main__":
    main()
