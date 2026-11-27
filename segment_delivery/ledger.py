"""SQLite-backed delivery and recovery ledger.

The ledger is the single source of truth for:

* fencing tokens/epochs of stage attempts;
* intermediates already delivered to the next stage;
* request-scoped monotonic output sequences;
* once-only consumer delivery and ordered acknowledgements;
* audit events and worker heartbeats.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .operators import STAGES, checksum


def now_ts() -> float:
    return time.time()


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()) + f".{int((time.time() % 1) * 1000):03d}"


class ConflictError(RuntimeError):
    pass


class Ledger:
    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.lock = threading.RLock()
        self._init_schema()

    def close(self) -> None:
        with self.lock:
            self.conn.close()

    def _init_schema(self) -> None:
        with self.lock, self.conn:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS requests (
                    request_id TEXT PRIMARY KEY,
                    req_no INTEGER NOT NULL UNIQUE,
                    scenario TEXT,
                    prompt TEXT NOT NULL,
                    status TEXT NOT NULL,
                    work_units INTEGER NOT NULL DEFAULT 2,
                    stage_timeout_ms INTEGER NOT NULL DEFAULT 1200,
                    fault_json TEXT,
                    expected_checksum TEXT,
                    final_checksum TEXT,
                    next_output_seq INTEGER NOT NULL DEFAULT 1,
                    next_return_seq INTEGER NOT NULL DEFAULT 1,
                    next_ack_seq INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    completed_at TEXT
                );

                CREATE TABLE IF NOT EXISTS stages (
                    request_id TEXT NOT NULL,
                    stage_idx INTEGER NOT NULL,
                    stage_key TEXT NOT NULL,
                    stage_label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    epoch INTEGER NOT NULL DEFAULT 1,
                    worker_id TEXT,
                    last_worker_id TEXT,
                    recovery_choice TEXT,
                    mode TEXT,
                    output_seq INTEGER,
                    input_checksum TEXT,
                    output_checksum TEXT,
                    intermediate_json TEXT,
                    error TEXT,
                    started_at TEXT,
                    updated_at TEXT NOT NULL,
                    completed_at TEXT,
                    PRIMARY KEY (request_id, stage_idx),
                    FOREIGN KEY (request_id) REFERENCES requests(request_id)
                );

                CREATE TABLE IF NOT EXISTS attempts (
                    attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    stage_idx INTEGER NOT NULL,
                    attempt_no INTEGER NOT NULL,
                    epoch INTEGER NOT NULL,
                    mode TEXT NOT NULL DEFAULT 'execute',
                    worker_id TEXT NOT NULL,
                    state TEXT NOT NULL,
                    fault_json TEXT,
                    operator_runs INTEGER NOT NULL DEFAULT 0,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_attempts_req_stage
                    ON attempts(request_id, stage_idx);

                CREATE TABLE IF NOT EXISTS intermediates (
                    request_id TEXT NOT NULL,
                    stage_idx INTEGER NOT NULL,
                    attempt_no INTEGER NOT NULL,
                    epoch INTEGER NOT NULL,
                    output_seq INTEGER NOT NULL,
                    checksum TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    delivered_to_next INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (request_id, stage_idx)
                );

                CREATE TABLE IF NOT EXISTS outputs (
                    request_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    stage_idx INTEGER NOT NULL,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    checksum TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    worker_id TEXT NOT NULL,
                    attempt_no INTEGER NOT NULL,
                    epoch INTEGER NOT NULL,
                    returned INTEGER NOT NULL DEFAULT 0,
                    return_count INTEGER NOT NULL DEFAULT 0,
                    first_returned_at TEXT,
                    last_returned_at TEXT,
                    acked INTEGER NOT NULL DEFAULT 0,
                    acked_at TEXT,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (request_id, seq)
                );

                CREATE TABLE IF NOT EXISTS workers (
                    worker_id TEXT PRIMARY KEY,
                    base_url TEXT NOT NULL,
                    pid INTEGER,
                    status TEXT NOT NULL DEFAULT 'up',
                    metadata_json TEXT,
                    started_at TEXT NOT NULL,
                    last_heartbeat REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    iso_ts TEXT NOT NULL,
                    request_id TEXT,
                    level TEXT NOT NULL DEFAULT 'info',
                    kind TEXT NOT NULL,
                    message TEXT NOT NULL,
                    detail_json TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_events_request ON events(request_id, event_id);
                """
            )

    # ---------- helpers ----------

    @staticmethod
    def _row(row: sqlite3.Row | None) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    def add_event(
        self,
        kind: str,
        message: str,
        request_id: str | None = None,
        level: str = "info",
        detail: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self.lock, self.conn:
            cur = self.conn.execute(
                """INSERT INTO events(ts, iso_ts, request_id, level, kind, message, detail_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    now_ts(),
                    now_iso(),
                    request_id,
                    level,
                    kind,
                    message,
                    json.dumps(detail or {}, ensure_ascii=False, sort_keys=True),
                ),
            )
            event_id = cur.lastrowid
        return {"event_id": event_id, "kind": kind, "message": message, "detail": detail or {}}

    def events(self, request_id: str | None = None, limit: int = 300) -> list[dict[str, Any]]:
        with self.lock:
            if request_id:
                rows = self.conn.execute(
                    "SELECT * FROM events WHERE request_id=? ORDER BY event_id DESC LIMIT ?",
                    (request_id, limit),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM events ORDER BY event_id DESC LIMIT ?", (limit,)
                ).fetchall()
        result = []
        for row in reversed(rows):
            item = dict(row)
            try:
                item["detail"] = json.loads(item.pop("detail_json") or "{}")
            except json.JSONDecodeError:
                item["detail"] = {}
            result.append(item)
        return result

    # ---------- requests ----------

    def create_request(
        self,
        prompt: str,
        *,
        scenario: str | None = None,
        work_units: int = 2,
        stage_timeout_ms: int = 1200,
        fault: dict[str, Any] | None = None,
        expected_checksum: str | None = None,
    ) -> dict[str, Any]:
        with self.lock, self.conn:
            row = self.conn.execute("SELECT COALESCE(MAX(req_no), 0) + 1 AS n FROM requests").fetchone()
            req_no = int(row["n"])
            request_id = f"req-{req_no:04d}"
            ts = now_iso()
            self.conn.execute(
                """INSERT INTO requests(request_id, req_no, scenario, prompt, status,
                       work_units, stage_timeout_ms, fault_json, expected_checksum, created_at, updated_at)
                   VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?)""",
                (
                    request_id,
                    req_no,
                    scenario,
                    prompt,
                    int(work_units),
                    int(stage_timeout_ms),
                    json.dumps(fault, ensure_ascii=False, sort_keys=True) if fault else None,
                    expected_checksum,
                    ts,
                    ts,
                ),
            )
            for idx, stage in enumerate(STAGES):
                self.conn.execute(
                    """INSERT INTO stages(request_id, stage_idx, stage_key, stage_label,
                           status, updated_at)
                       VALUES (?, ?, ?, ?, 'pending', ?)""",
                    (request_id, idx, stage["key"], stage["label"], ts),
                )
        self.add_event(
            "request.created",
            f"{request_id} 已创建：{prompt[:48]}",
            request_id,
            detail={"scenario": scenario, "fault": fault, "stage_timeout_ms": stage_timeout_ms},
        )
        return self.get_request(request_id)  # type: ignore[return-value]

    def get_request(self, request_id: str) -> dict[str, Any] | None:
        with self.lock:
            row = self.conn.execute("SELECT * FROM requests WHERE request_id=?", (request_id,)).fetchone()
            if row is None:
                return None
            req = dict(row)
            req["fault"] = json.loads(req.pop("fault_json") or "null")
            stages = [
                dict(r)
                for r in self.conn.execute(
                    "SELECT * FROM stages WHERE request_id=? ORDER BY stage_idx", (request_id,)
                ).fetchall()
            ]
            for stage in stages:
                raw = stage.pop("intermediate_json", None)
                stage["has_intermediate"] = bool(raw)
                stage["intermediate"] = json.loads(raw) if raw else None
            outputs = [
                dict(r)
                for r in self.conn.execute(
                    "SELECT request_id, seq, stage_idx, idempotency_key, checksum, worker_id, "
                    "attempt_no, epoch, returned, return_count, first_returned_at, last_returned_at, "
                    "acked, acked_at, created_at, payload_json FROM outputs "
                    "WHERE request_id=? ORDER BY seq",
                    (request_id,),
                ).fetchall()
            ]
            for out in outputs:
                out["payload"] = json.loads(out.pop("payload_json"))
            attempts = [
                dict(r)
                for r in self.conn.execute(
                    "SELECT * FROM attempts WHERE request_id=? ORDER BY attempt_id", (request_id,)
                ).fetchall()
            ]
            for att in attempts:
                att["fault"] = json.loads(att.pop("fault_json") or "null")
            req["stages"] = stages
            req["outputs"] = outputs
            req["attempts"] = attempts
            return req

    def list_requests(self, limit: int = 100) -> list[dict[str, Any]]:
        with self.lock:
            rows = self.conn.execute(
                "SELECT * FROM requests ORDER BY req_no DESC LIMIT ?", (limit,)
            ).fetchall()
            result = []
            for row in rows:
                req = dict(row)
                req.pop("fault_json", None)
                stats = self.conn.execute(
                    """SELECT
                         COUNT(*) AS output_count,
                         COALESCE(SUM(returned), 0) AS returned_count,
                         COALESCE(SUM(acked), 0) AS acked_count
                       FROM outputs WHERE request_id=?""",
                    (req["request_id"],),
                ).fetchone()
                req.update(dict(stats))
                result.append(req)
            return result

    def update_request_status(
        self, request_id: str, status: str, *, final_checksum: str | None = None
    ) -> None:
        with self.lock, self.conn:
            if status in ("completed", "failed"):
                self.conn.execute(
                    """UPDATE requests SET status=?, final_checksum=COALESCE(?, final_checksum),
                       updated_at=?, completed_at=? WHERE request_id=?""",
                    (status, final_checksum, now_iso(), now_iso(), request_id),
                )
            else:
                self.conn.execute(
                    "UPDATE requests SET status=?, updated_at=? WHERE request_id=?",
                    (status, now_iso(), request_id),
                )

    def set_final_checksum(self, request_id: str, final_checksum: str) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                "UPDATE requests SET final_checksum=?, updated_at=? WHERE request_id=?",
                (final_checksum, now_iso(), request_id),
            )

    # ---------- workers ----------

    def upsert_worker(
        self, worker_id: str, base_url: str, pid: int | None = None, metadata: dict[str, Any] | None = None
    ) -> None:
        ts = now_ts()
        with self.lock, self.conn:
            self.conn.execute(
                """INSERT INTO workers(worker_id, base_url, pid, status, metadata_json,
                       started_at, last_heartbeat)
                   VALUES (?, ?, ?, 'up', ?, ?, ?)
                   ON CONFLICT(worker_id) DO UPDATE SET
                     base_url=excluded.base_url,
                     pid=COALESCE(excluded.pid, workers.pid),
                     status='up',
                     metadata_json=excluded.metadata_json,
                     last_heartbeat=excluded.last_heartbeat""",
                (
                    worker_id,
                    base_url,
                    pid,
                    json.dumps(metadata or {}, ensure_ascii=False, sort_keys=True),
                    now_iso(),
                    ts,
                ),
            )

    def heartbeat(self, worker_id: str) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                "UPDATE workers SET last_heartbeat=?, status='up' WHERE worker_id=?",
                (now_ts(), worker_id),
            )

    def list_workers(self, healthy_after_s: float = 8.0) -> list[dict[str, Any]]:
        cutoff = now_ts() - healthy_after_s
        with self.lock:
            rows = self.conn.execute("SELECT * FROM workers ORDER BY worker_id").fetchall()
            workers = []
            for row in rows:
                worker = dict(row)
                worker["healthy"] = float(worker["last_heartbeat"]) >= cutoff
                try:
                    worker["metadata"] = json.loads(worker.pop("metadata_json") or "{}")
                except json.JSONDecodeError:
                    worker["metadata"] = {}
                workers.append(worker)
            return workers

    # ---------- stage attempts / fencing ----------

    def begin_attempt(
        self,
        request_id: str,
        stage_idx: int,
        worker_id: str,
        *,
        mode: str = "execute",
        fault: dict[str, Any] | None = None,
        input_checksum: str | None = None,
        recovery_choice: str | None = None,
    ) -> dict[str, Any]:
        ts = now_iso()
        with self.lock, self.conn:
            stage = self.conn.execute(
                "SELECT * FROM stages WHERE request_id=? AND stage_idx=?",
                (request_id, stage_idx),
            ).fetchone()
            if stage is None:
                raise KeyError(f"unknown stage {request_id}:{stage_idx}")
            attempt_no = int(stage["attempts"]) + 1
            epoch = int(stage["epoch"])
            cur = self.conn.execute(
                """INSERT INTO attempts(request_id, stage_idx, attempt_no, epoch, mode,
                       worker_id, state, fault_json, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, 'dispatched', ?, ?, ?)""",
                (
                    request_id,
                    stage_idx,
                    attempt_no,
                    epoch,
                    mode,
                    worker_id,
                    json.dumps(fault, ensure_ascii=False, sort_keys=True) if fault else None,
                    ts,
                    ts,
                ),
            )
            attempt_id = cur.lastrowid
            self.conn.execute(
                """UPDATE stages SET attempts=?, epoch=?, worker_id=?, last_worker_id=?,
                       status=?, mode=?, input_checksum=COALESCE(?, input_checksum),
                       recovery_choice=COALESCE(?, recovery_choice), started_at=COALESCE(started_at, ?),
                       updated_at=?, error=NULL
                   WHERE request_id=? AND stage_idx=?""",
                (
                    attempt_no,
                    epoch,
                    worker_id,
                    worker_id,
                    "adopting" if mode == "adopt" else "dispatched",
                    mode,
                    input_checksum,
                    recovery_choice,
                    ts,
                    ts,
                    request_id,
                    stage_idx,
                ),
            )
            return {
                "attempt_id": attempt_id,
                "attempt_no": attempt_no,
                "epoch": epoch,
                "mode": mode,
                "worker_id": worker_id,
            }

    def fence_after_timeout(
        self, request_id: str, stage_idx: int, attempt_no: int, epoch: int, error: str = "timeout"
    ) -> dict[str, Any]:
        """Mark an attempt timed out and advance the fencing epoch."""
        ts = now_iso()
        with self.lock, self.conn:
            inter = self.conn.execute(
                "SELECT * FROM intermediates WHERE request_id=? AND stage_idx=?",
                (request_id, stage_idx),
            ).fetchone()
            attempt_state = "timeout_after_delivery" if inter is not None else "timed_out"
            self.conn.execute(
                """UPDATE attempts SET state=?, error=?, updated_at=?
                   WHERE request_id=? AND stage_idx=? AND attempt_no=? AND epoch=?""",
                (attempt_state, error, ts, request_id, stage_idx, attempt_no, epoch),
            )
            self.conn.execute(
                """UPDATE stages SET status='timed_out', epoch=epoch+1, error=?, updated_at=?
                   WHERE request_id=? AND stage_idx=? AND epoch=?""",
                (error, ts, request_id, stage_idx, epoch),
            )
            new_epoch_row = self.conn.execute(
                "SELECT epoch FROM stages WHERE request_id=? AND stage_idx=?",
                (request_id, stage_idx),
            ).fetchone()
            return {
                "new_epoch": int(new_epoch_row["epoch"]),
                "intermediate": self._row(inter),
                "has_delivered_intermediate": inter is not None
                and bool(inter["delivered_to_next"]),
            }

    def deliver(
        self,
        request_id: str,
        stage_idx: int,
        attempt_no: int,
        epoch: int,
        worker_id: str,
        envelope: dict[str, Any],
    ) -> dict[str, Any]:
        """Idempotently persist an intermediate and ordered output."""
        computed_checksum = envelope.get("output_checksum")
        expected_checksum = checksum(
            {k: v for k, v in envelope.items() if k != "output_checksum"}
        )
        if computed_checksum != expected_checksum:
            raise ConflictError("checksum mismatch")

        with self.lock, self.conn:
            stage = self.conn.execute(
                "SELECT * FROM stages WHERE request_id=? AND stage_idx=?",
                (request_id, stage_idx),
            ).fetchone()
            if stage is None:
                raise KeyError("unknown stage")

            existing_output = self.conn.execute(
                "SELECT * FROM outputs WHERE idempotency_key=?",
                (f"{request_id}:stage:{stage_idx}",),
            ).fetchone()
            existing_inter = self.conn.execute(
                "SELECT * FROM intermediates WHERE request_id=? AND stage_idx=?",
                (request_id, stage_idx),
            ).fetchone()

            # A retry carrying the current epoch may safely arrive twice.
            if int(stage["epoch"]) == int(epoch) and existing_output is not None:
                return {
                    "accepted": True,
                    "duplicate": True,
                    "stale": False,
                    "seq": int(existing_output["seq"]),
                    "checksum": existing_output["checksum"],
                }

            # Once timeout recovery has fenced the epoch, all late writes lose.
            if int(stage["epoch"]) != int(epoch):
                self.add_event(
                    "delivery.rejected_stale",
                    f"{request_id} 段 {stage_idx} 的迟到交付被 fencing 拒绝 "
                    f"(worker={worker_id}, epoch={epoch}, current={stage['epoch']})",
                    request_id,
                    level="warning",
                    detail={
                        "stage_idx": stage_idx,
                        "worker_id": worker_id,
                        "epoch": epoch,
                        "current_epoch": stage["epoch"],
                    },
                )
                return {
                    "accepted": False,
                    "duplicate": False,
                    "stale": True,
                    "current_epoch": int(stage["epoch"]),
                }

            if existing_output is not None or existing_inter is not None:
                # Same epoch but missing one row should not happen; preserve once-only.
                seq = int(existing_output["seq"]) if existing_output else int(existing_inter["output_seq"])
                return {
                    "accepted": True,
                    "duplicate": True,
                    "stale": False,
                    "seq": seq,
                    "checksum": computed_checksum,
                }

            req = self.conn.execute(
                "SELECT next_output_seq FROM requests WHERE request_id=?", (request_id,)
            ).fetchone()
            seq = int(req["next_output_seq"])
            ts = now_iso()
            idem = f"{request_id}:stage:{stage_idx}"
            payload_json = json.dumps(envelope, ensure_ascii=False, sort_keys=True)

            self.conn.execute(
                """INSERT INTO intermediates(request_id, stage_idx, attempt_no, epoch,
                       output_seq, checksum, payload_json, delivered_to_next, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)""",
                (request_id, stage_idx, attempt_no, epoch, seq, computed_checksum, payload_json, ts),
            )
            self.conn.execute(
                """INSERT INTO outputs(request_id, seq, stage_idx, idempotency_key, checksum,
                       payload_json, worker_id, attempt_no, epoch, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    request_id,
                    seq,
                    stage_idx,
                    idem,
                    computed_checksum,
                    payload_json,
                    worker_id,
                    attempt_no,
                    epoch,
                    ts,
                ),
            )
            self.conn.execute(
                "UPDATE requests SET next_output_seq=?, updated_at=? WHERE request_id=?",
                (seq + 1, ts, request_id),
            )
            self.conn.execute(
                """UPDATE stages SET status='delivered', output_seq=?, output_checksum=?,
                       intermediate_json=?, updated_at=?
                   WHERE request_id=? AND stage_idx=?""",
                (seq, computed_checksum, payload_json, ts, request_id, stage_idx),
            )
            self.conn.execute(
                """UPDATE attempts SET state='delivered', operator_runs=operator_runs+1, updated_at=?
                   WHERE request_id=? AND stage_idx=? AND attempt_no=? AND epoch=?""",
                (ts, request_id, stage_idx, attempt_no, epoch),
            )

        self.add_event(
            "intermediate.delivered",
            f"{request_id} 段 {stage_idx} 的中间值已交付下一段，输出序号 seq={seq}",
            request_id,
            detail={
                "stage_idx": stage_idx,
                "seq": seq,
                "worker_id": worker_id,
                "attempt_no": attempt_no,
                "epoch": epoch,
                "checksum": computed_checksum[:16],
            },
        )
        self.add_event(
            "output.created",
            f"{request_id} seq={seq} 已写入请求内有序日志（幂等键 {idem}）",
            request_id,
            detail={"seq": seq, "stage_idx": stage_idx, "idempotency_key": idem},
        )
        return {
            "accepted": True,
            "duplicate": False,
            "stale": False,
            "seq": seq,
            "checksum": computed_checksum,
        }

    def complete_attempt(
        self,
        request_id: str,
        stage_idx: int,
        attempt_no: int,
        epoch: int,
        worker_id: str,
        *,
        operator_runs: int = 1,
    ) -> bool:
        ts = now_iso()
        with self.lock, self.conn:
            stage = self.conn.execute(
                "SELECT epoch FROM stages WHERE request_id=? AND stage_idx=?",
                (request_id, stage_idx),
            ).fetchone()
            if stage is None or int(stage["epoch"]) != int(epoch):
                self.add_event(
                    "response.late_ignored",
                    f"{request_id} 段 {stage_idx} worker={worker_id} 的迟到响应被忽略",
                    request_id,
                    level="warning",
                    detail={"attempt_no": attempt_no, "epoch": epoch},
                )
                return False
            self.conn.execute(
                """UPDATE attempts SET state='completed', operator_runs=?, updated_at=?
                   WHERE request_id=? AND stage_idx=? AND attempt_no=? AND epoch=?""",
                (operator_runs, ts, request_id, stage_idx, attempt_no, epoch),
            )
            self.conn.execute(
                """UPDATE stages SET status='completed', worker_id=?, completed_at=?, updated_at=?
                   WHERE request_id=? AND stage_idx=? AND epoch=?""",
                (worker_id, ts, ts, request_id, stage_idx, epoch),
            )
        return True

    def record_adoption(
        self,
        request_id: str,
        stage_idx: int,
        attempt_no: int,
        epoch: int,
        worker_id: str,
        checksum_value: str,
    ) -> None:
        ts = now_iso()
        with self.lock, self.conn:
            inter = self.conn.execute(
                "SELECT checksum FROM intermediates WHERE request_id=? AND stage_idx=?",
                (request_id, stage_idx),
            ).fetchone()
            if inter is None or inter["checksum"] != checksum_value:
                raise ConflictError("cannot adopt missing or mismatched intermediate")
            self.conn.execute(
                """UPDATE attempts SET state='adopted', operator_runs=0, updated_at=?
                   WHERE request_id=? AND stage_idx=? AND attempt_no=? AND epoch=?""",
                (ts, request_id, stage_idx, attempt_no, epoch),
            )
            self.conn.execute(
                """UPDATE stages SET status='adopted', worker_id=?, mode='adopt',
                       recovery_choice='adopt_existing_intermediate', output_checksum=?,
                       completed_at=?, updated_at=?
                   WHERE request_id=? AND stage_idx=? AND epoch=?""",
                (worker_id, checksum_value, ts, ts, request_id, stage_idx, epoch),
            )
        self.add_event(
            "recovery.adopt",
            f"{request_id} 段 {stage_idx} 由新 worker={worker_id} 接管已有中间值；未重算、未重发输出",
            request_id,
            level="success",
            detail={
                "stage_idx": stage_idx,
                "worker_id": worker_id,
                "attempt_no": attempt_no,
                "checksum": checksum_value[:16],
            },
        )

    def record_reexecute_choice(
        self, request_id: str, stage_idx: int, new_worker_id: str, attempt_no: int
    ) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                """UPDATE stages SET recovery_choice='reexecute_slow_stage', updated_at=?
                   WHERE request_id=? AND stage_idx=?""",
                (now_iso(), request_id, stage_idx),
            )
        self.add_event(
            "recovery.reexecute",
            f"{request_id} 段 {stage_idx} 未发现已交付中间值；改派 worker={new_worker_id} 重算慢阶段",
            request_id,
            level="warning",
            detail={"stage_idx": stage_idx, "worker_id": new_worker_id, "attempt_no": attempt_no},
        )

    # ---------- simulated ordered consumer ----------

    def consumer_poll(self, request_id: str, max_messages: int = 100) -> list[dict[str, Any]]:
        """Atomically return the next not-yet-returned contiguous outputs."""
        returned: list[dict[str, Any]] = []
        with self.lock, self.conn:
            req = self.conn.execute(
                "SELECT next_return_seq, next_ack_seq FROM requests WHERE request_id=?",
                (request_id,),
            ).fetchone()
            if req is None:
                raise KeyError(request_id)
            seq = int(req["next_return_seq"])
            rows = self.conn.execute(
                "SELECT * FROM outputs WHERE request_id=? AND seq>=? ORDER BY seq LIMIT ?",
                (request_id, seq, max(1, int(max_messages))),
            ).fetchall()
            ts = now_iso()
            for row in rows:
                if int(row["seq"]) != seq:
                    # The sequence invariant makes this unreachable; guard anyway.
                    raise ConflictError(f"non-contiguous output at seq={row['seq']}, expected {seq}")
                self.conn.execute(
                    """UPDATE outputs SET returned=1, return_count=return_count+1,
                           first_returned_at=COALESCE(first_returned_at, ?), last_returned_at=?
                       WHERE request_id=? AND seq=?""",
                    (ts, ts, request_id, row["seq"]),
                )
                seq = int(row["seq"]) + 1
                item = dict(row)
                item["payload"] = json.loads(item.pop("payload_json"))
                item["returned"] = 1
                item["return_count"] = int(item.get("return_count") or 0) + 1
                returned.append(item)
            if returned:
                self.conn.execute(
                    "UPDATE requests SET next_return_seq=?, updated_at=? WHERE request_id=?",
                    (seq, ts, request_id),
                )
        for item in returned:
            self.add_event(
                "consumer.returned",
                f"{request_id} seq={item['seq']} 已返回给模拟消费者（仅投递一次）",
                request_id,
                detail={"seq": item["seq"], "stage_idx": item["stage_idx"]},
            )
        return returned

    def consumer_ack(self, request_id: str, seq: int) -> dict[str, Any]:
        with self.lock, self.conn:
            req = self.conn.execute(
                "SELECT next_ack_seq, next_return_seq FROM requests WHERE request_id=?",
                (request_id,),
            ).fetchone()
            if req is None:
                raise KeyError(request_id)
            next_ack = int(req["next_ack_seq"])
            if seq < next_ack:
                return {"acknowledged": True, "idempotent": True, "next_ack_seq": next_ack}
            if seq > next_ack:
                raise ConflictError(
                    f"乱序 ACK 被拒绝：收到 seq={seq}，当前只能确认 seq={next_ack}"
                )
            row = self.conn.execute(
                "SELECT returned FROM outputs WHERE request_id=? AND seq=?", (request_id, seq)
            ).fetchone()
            if row is None:
                raise ConflictError(f"unknown seq {seq}")
            if not row["returned"]:
                raise ConflictError(f"seq={seq} 尚未返回给消费者，不能 ACK")
            ts = now_iso()
            self.conn.execute(
                "UPDATE outputs SET acked=1, acked_at=? WHERE request_id=? AND seq=?",
                (ts, request_id, seq),
            )
            self.conn.execute(
                "UPDATE requests SET next_ack_seq=?, updated_at=? WHERE request_id=?",
                (seq + 1, ts, request_id),
            )
        self.add_event(
            "consumer.ack",
            f"{request_id} seq={seq} 已按序确认",
            request_id,
            detail={"seq": seq},
        )
        return {"acknowledged": True, "idempotent": False, "next_ack_seq": seq + 1}

    # ---------- audit ----------

    def audit_request(self, request_id: str) -> dict[str, Any]:
        req = self.get_request(request_id)
        if req is None:
            raise KeyError(request_id)
        violations: list[str] = []
        seqs = [out["seq"] for out in req["outputs"]]
        expected = list(range(1, len(seqs) + 1))
        if seqs != expected:
            violations.append(f"输出序号不是从 1 开始的连续递增序列：{seqs} != {expected}")
        if len(set(seqs)) != len(seqs):
            violations.append("输出序号存在重复")
        idem_keys = [out["idempotency_key"] for out in req["outputs"]]
        if len(set(idem_keys)) != len(idem_keys):
            violations.append("输出幂等键重复")
        for out in req["outputs"]:
            if int(out["return_count"]) > 1:
                violations.append(f"seq={out['seq']} 被重复返回 {out['return_count']} 次")
        next_ack = int(req["next_ack_seq"])
        for seq in range(1, next_ack):
            row = next((o for o in req["outputs"] if o["seq"] == seq), None)
            if row is None or not row["acked"]:
                violations.append(f"ACK 游标越过了未确认的 seq={seq}")
        if next_ack > 1:
            missing = [seq for seq in range(1, next_ack) if seq not in seqs]
            if missing:
                violations.append(f"ACK 游标确认了不存在的序号：{missing}")

        recovery = []
        stage_decisions = []
        for stage in req["stages"]:
            if stage["recovery_choice"]:
                decision = stage["recovery_choice"]
            elif stage["attempts"] == 0:
                decision = "pending"
            elif stage["status"] == "completed" and stage["attempts"] == 1:
                decision = "normal_execute_once"
            else:
                decision = stage["status"]
            item = {
                "stage_idx": stage["stage_idx"],
                "stage_key": stage["stage_key"],
                "decision": decision,
                "choice": stage["recovery_choice"],
                "status": stage["status"],
                "worker_id": stage["worker_id"],
                "attempts": stage["attempts"],
                "output_seq": stage["output_seq"],
            }
            stage_decisions.append(item)
            if stage["recovery_choice"]:
                recovery.append(item)
        return {
            "request_id": request_id,
            "ok": not violations,
            "violations": violations,
            "sequence": seqs,
            "next_return_seq": req["next_return_seq"],
            "next_ack_seq": next_ack,
            "recovery": recovery,
            "stage_decisions": stage_decisions,
            "status": req["status"],
        }
