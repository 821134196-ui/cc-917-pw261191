"""Asynchronous request pipeline and timeout/recovery orchestration."""

from __future__ import annotations

import itertools
import random
import threading
import traceback
from typing import Any

from .ledger import Ledger
from .net import post_json
from .operators import STAGES, run_clean_pipeline


class NoHealthyWorker(RuntimeError):
    pass


class PipelineManager:
    def __init__(self, ledger: Ledger) -> None:
        self.ledger = ledger
        self._threads: dict[str, threading.Thread] = {}
        self._lock = threading.RLock()
        self._rr = itertools.count()

    def start(self, request_id: str) -> None:
        thread = threading.Thread(
            target=self._run_safely, args=(request_id,), name=f"pipeline-{request_id}", daemon=True
        )
        with self._lock:
            old = self._threads.get(request_id)
            if old and old.is_alive():
                return
            self._threads[request_id] = thread
        thread.start()

    def is_running(self, request_id: str) -> bool:
        thread = self._threads.get(request_id)
        return bool(thread and thread.is_alive())

    def _run_safely(self, request_id: str) -> None:
        try:
            self._run(request_id)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self.ledger.add_event(
                "request.failed",
                f"{request_id} 失败：{exc}",
                request_id,
                level="error",
                detail={"traceback": traceback.format_exc(limit=4)},
            )
            self.ledger.update_request_status(request_id, "failed")

    def expected_checksum(self, prompt: str, work_units: int) -> str:
        return run_clean_pipeline(prompt, work_units)[-1]["output_checksum"]

    def _select_worker(
        self, *, exclude: str | None = None, prefer: str | None = None
    ) -> dict[str, Any]:
        workers = [w for w in self.ledger.list_workers() if w.get("healthy")]
        if prefer:
            preferred = next((w for w in workers if w["worker_id"] == prefer), None)
            if preferred is not None and preferred["worker_id"] != exclude:
                return preferred
        candidates = [w for w in workers if w["worker_id"] != exclude]
        if not candidates:
            if exclude is None or not workers:
                raise NoHealthyWorker("没有健康 worker；请先启动至少两个本地 worker 进程")
            # Never silently reuse the fenced worker when a switch is required.
            raise NoHealthyWorker(f"没有不同于 {exclude} 的健康 worker 可接管")
        index = next(self._rr)
        return candidates[index % len(candidates)]

    @staticmethod
    def _fault_for_attempt(
        fault: dict[str, Any] | None, stage_idx: int, attempt_no: int, worker_id: str
    ) -> dict[str, Any] | None:
        if not fault or fault.get("type", "none") in (None, "", "none"):
            return None
        if int(fault.get("stage_idx", -1)) != stage_idx:
            return None
        if attempt_no != int(fault.get("on_attempt", 1)):
            return None
        target = fault.get("target_worker_id")
        if target and target != worker_id:
            return None
        return fault

    def _run(self, request_id: str) -> None:
        self.ledger.update_request_status(request_id, "running")
        req = self.ledger.get_request(request_id)
        if req is None:
            raise KeyError(request_id)

        prompt = req["prompt"]
        work_units = int(req["work_units"])
        timeout_ms = int(req["stage_timeout_ms"])
        fault = req.get("fault")
        upstream: dict[str, Any] = {"prompt": prompt}
        final_envelope: dict[str, Any] | None = None

        self.ledger.add_event(
            "request.started",
            f"{request_id} 开始经过 {len(STAGES)} 个确定性 CPU 算子",
            request_id,
            detail={"workers": [w["worker_id"] for w in self.ledger.list_workers()]},
        )

        for stage_idx in range(len(STAGES)):
            final_envelope = self._run_stage_with_recovery(
                request_id=request_id,
                stage_idx=stage_idx,
                upstream=upstream,
                fault=fault,
                timeout_ms=timeout_ms,
                work_units=work_units,
            )
            upstream = final_envelope

        assert final_envelope is not None
        actual = final_envelope["output_checksum"]
        expected = req.get("expected_checksum") or self.expected_checksum(prompt, work_units)
        if actual != expected:
            raise RuntimeError(f"确定性校验失败：expected={expected}, actual={actual}")
        self.ledger.set_final_checksum(request_id, actual)
        self.ledger.update_request_status(request_id, "completed", final_checksum=actual)
        audit = self.ledger.audit_request(request_id)
        if not audit["ok"]:
            raise RuntimeError("顺序审计失败：" + "; ".join(audit["violations"]))
        self.ledger.add_event(
            "request.completed",
            f"{request_id} 完成；最终校验和与干净重放一致 {actual[:16]}，顺序审计通过",
            request_id,
            level="success",
            detail={"checksum": actual, "sequence": audit["sequence"]},
        )

    def _run_stage_with_recovery(
        self,
        *,
        request_id: str,
        stage_idx: int,
        upstream: dict[str, Any],
        fault: dict[str, Any] | None,
        timeout_ms: int,
        work_units: int,
        max_iterations: int = 4,
    ) -> dict[str, Any]:
        last_worker_id: str | None = None
        prefer_worker = (fault or {}).get("target_worker_id")

        for _iteration in range(1, max_iterations + 1):
            req = self.ledger.get_request(request_id)
            assert req is not None
            stage = req["stages"][stage_idx]

            # Recovery branch 2: the timed-out attempt had already durably
            # delivered its intermediate to the next stage. Adopt it instead
            # of re-executing the operator or creating another output seq.
            if stage.get("has_intermediate"):
                envelope = stage["intermediate"]
                checksum_value = envelope["output_checksum"]
                worker = self._select_worker(exclude=last_worker_id, prefer=None)
                attempt = self.ledger.begin_attempt(
                    request_id,
                    stage_idx,
                    worker["worker_id"],
                    mode="adopt",
                    input_checksum=envelope.get("upstream_checksum"),
                )
                try:
                    status, response = post_json(
                        worker["base_url"].rstrip("/") + "/adopt",
                        {
                            "request_id": request_id,
                            "stage_idx": stage_idx,
                            "attempt_no": attempt["attempt_no"],
                            "epoch": attempt["epoch"],
                            "checksum": checksum_value,
                            "intermediate": envelope,
                        },
                        timeout=max(2.0, timeout_ms / 1000.0),
                    )
                    if status != 200 or not response.get("adopted"):
                        raise RuntimeError(f"adoption rejected: {status} {response}")
                    self.ledger.record_adoption(
                        request_id,
                        stage_idx,
                        attempt["attempt_no"],
                        attempt["epoch"],
                        worker["worker_id"],
                        checksum_value,
                    )
                    return envelope
                except Exception as exc:  # noqa: BLE001
                    self.ledger.fence_after_timeout(
                        request_id,
                        stage_idx,
                        attempt["attempt_no"],
                        attempt["epoch"],
                        error=f"adoption failed: {exc}",
                    )
                    last_worker_id = worker["worker_id"]
                    continue

            # Normal execution or recovery branch 1: no intermediate exists,
            # so dispatch/execute the deterministic stage on a worker.
            worker = self._select_worker(
                exclude=last_worker_id,
                prefer=prefer_worker if last_worker_id is None else None,
            )
            recovery_choice = "reexecute_slow_stage" if last_worker_id else None
            attempt = self.ledger.begin_attempt(
                request_id,
                stage_idx,
                worker["worker_id"],
                mode="execute",
                input_checksum=upstream.get("output_checksum") if isinstance(upstream, dict) else None,
                recovery_choice=recovery_choice,
            )
            if last_worker_id is not None:
                self.ledger.record_reexecute_choice(
                    request_id, stage_idx, worker["worker_id"], attempt["attempt_no"]
                )

            injected_fault = self._fault_for_attempt(
                fault, stage_idx, attempt["attempt_no"], worker["worker_id"]
            )
            if injected_fault:
                self.ledger.add_event(
                    "fault.injected",
                    f"{request_id} 段 {stage_idx} 在 {worker['worker_id']} 注入 "
                    f"{injected_fault.get('type')} ({injected_fault.get('delay_ms', 0)}ms)",
                    request_id,
                    level="warning",
                    detail=injected_fault,
                )

            task = {
                "request_id": request_id,
                "stage_idx": stage_idx,
                "attempt_no": attempt["attempt_no"],
                "epoch": attempt["epoch"],
                "input": upstream,
                "work_units": work_units,
                "fault": injected_fault,
            }
            try:
                status, response = post_json(
                    worker["base_url"].rstrip("/") + "/execute",
                    task,
                    timeout=max(0.05, timeout_ms / 1000.0),
                )
                if status != 200 or not response.get("ok"):
                    raise RuntimeError(f"worker {worker['worker_id']} returned {status}: {response}")
                envelope = response["envelope"]
                self.ledger.complete_attempt(
                    request_id,
                    stage_idx,
                    attempt["attempt_no"],
                    attempt["epoch"],
                    worker["worker_id"],
                )
                return envelope
            except Exception as exc:  # noqa: BLE001
                error_name = type(exc).__name__
                self.ledger.add_event(
                    "stage.timeout" if "Timeout" in error_name or "timed out" in str(exc) else "stage.dispatch_error",
                    f"{request_id} 段 {stage_idx} 第 {attempt['attempt_no']} 次派发给 "
                    f"{worker['worker_id']} 失败/超时：{exc}",
                    request_id,
                    level="warning",
                    detail={
                        "stage_idx": stage_idx,
                        "worker_id": worker["worker_id"],
                        "attempt": attempt,
                        "error": str(exc),
                    },
                )
                fenced = self.ledger.fence_after_timeout(
                    request_id,
                    stage_idx,
                    attempt["attempt_no"],
                    attempt["epoch"],
                    error=str(exc),
                )
                last_worker_id = worker["worker_id"]
                if fenced["has_delivered_intermediate"]:
                    self.ledger.add_event(
                        "recovery.detected_intermediate",
                        f"{request_id} 段 {stage_idx} 超时后查账：中间值已交付，seq="
                        f"{fenced['intermediate']['output_seq']}；将换 worker 接管",
                        request_id,
                        level="success",
                        detail={
                            "stage_idx": stage_idx,
                            "output_seq": fenced["intermediate"]["output_seq"],
                            "checksum": fenced["intermediate"]["checksum"][:16],
                            "new_epoch": fenced["new_epoch"],
                        },
                    )
                else:
                    self.ledger.add_event(
                        "recovery.no_intermediate",
                        f"{request_id} 段 {stage_idx} 超时后查账：没有已交付中间值；将换 worker 重算",
                        request_id,
                        level="warning",
                        detail={"stage_idx": stage_idx, "new_epoch": fenced["new_epoch"]},
                    )

        raise RuntimeError(f"{request_id} stage {stage_idx} exceeded recovery iterations")


def make_demo_fault(kind: str, stage_idx: int = 1, delay_ms: int = 2200) -> dict[str, Any]:
    """Canonical faults used by UI scenario buttons and headless demo."""
    if kind == "reexecute":
        return {
            "kind": "reexecute",
            "stage_idx": stage_idx,
            "type": "slow_before_delivery",
            "delay_ms": delay_ms,
            "on_attempt": 1,
        }
    if kind == "adopt":
        return {
            "kind": "adopt",
            "stage_idx": stage_idx,
            "type": "slow_after_delivery",
            # Leave a deterministic window for the consumer to acknowledge
            # earlier sequences before the faulted stage publishes its result.
            "pre_delivery_delay_ms": 700,
            "delay_ms": delay_ms,
            "on_attempt": 1,
        }
    raise ValueError(kind)


def jitter_seed() -> int:  # pragma: no cover - convenience only
    return random.randint(0, 1_000_000)
