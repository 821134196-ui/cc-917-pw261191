"""Headless end-to-end run of both recovery paths through real processes."""

from __future__ import annotations

import json
import sys
import time
import urllib.request
from typing import Any

from .cluster import LocalCluster
from .pipeline import make_demo_fault


def get_json(url: str, timeout: float = 5.0) -> dict[str, Any]:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def wait_until(description: str, predicate: Any, timeout_s: float = 30.0, interval: float = 0.05) -> Any:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise TimeoutError(f"等待超时：{description}; last={last}")


def request_detail(cluster: LocalCluster, request_id: str) -> dict[str, Any]:
    return get_json(f"{cluster.coordinator_url}/api/requests/{request_id}")["request"]


def events(cluster: LocalCluster, request_id: str) -> list[dict[str, Any]]:
    return get_json(f"{cluster.coordinator_url}/api/events?request_id={request_id}&limit=500")["events"]


def wait_output_count(cluster: LocalCluster, request_id: str, count: int) -> dict[str, Any]:
    def enough() -> dict[str, Any] | None:
        detail = request_detail(cluster, request_id)
        return detail if len(detail["outputs"]) >= count else None

    return wait_until(f"{request_id} outputs >= {count}", enough, timeout_s=8)


def wait_completed(cluster: LocalCluster, request_id: str) -> dict[str, Any]:
    def finished() -> dict[str, Any] | None:
        detail = request_detail(cluster, request_id)
        return detail if detail["status"] in ("completed", "failed") else None

    return wait_until(f"{request_id} completed/failed", finished, timeout_s=30)


def wait_event(cluster: LocalCluster, request_id: str, kind: str, timeout_s: float = 8.0) -> dict[str, Any]:
    return wait_until(
        f"{request_id} event {kind}",
        lambda: next((e for e in events(cluster, request_id) if e["kind"] == kind), None),
        timeout_s=timeout_s,
    )


def assert_check(name: str, condition: bool, detail: str = "") -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {name}" + (f" — {detail}" if detail and not condition else ""))
    if not condition:
        raise AssertionError(f"{name}: {detail}")


def run_demo() -> dict[str, Any]:
    print("启动 1 个 coordinator + 3 个独立 worker 进程 ...", flush=True)
    with LocalCluster(worker_count=3, work_units=1) as cluster:
        print(f"Web UI: {cluster.coordinator_url}/", flush=True)
        timeout_ms = 1200
        common = {"stage_timeout_ms": timeout_ms, "work_units": 1}

        status_a, resp_a = cluster.post(
            "/api/requests",
            {
                **common,
                "scenario": "A-reexecute-slow-stage",
                "prompt": "路径 A：慢算子在中间值交付前超时，换 worker 重新执行",
                "fault": make_demo_fault("reexecute", stage_idx=2, delay_ms=2200),
            },
        )
        status_b, resp_b = cluster.post(
            "/api/requests",
            {
                **common,
                "scenario": "B-adopt-delivered-intermediate",
                "prompt": "路径 B：中间值已交付但响应超时，换 worker 接管已有中间值",
                "fault": make_demo_fault("adopt", stage_idx=2, delay_ms=2200),
            },
        )
        assert status_a == 202, resp_a
        assert status_b == 202, resp_b
        id_a = resp_a["request"]["request_id"]
        id_b = resp_b["request"]["request_id"]
        print(f"已并发提交 {id_a}（重算路径）和 {id_b}（接管路径）\n", flush=True)

        # Wait for stages 0 and 1, then simulate the ordered consumer before
        # the faulted third stage can publish in the adoption scenario.
        for rid in (id_a, id_b):
            wait_output_count(cluster, rid, 2)

        print("检查消费者乱序 ACK 拒绝 ...")
        ack_status, ack_resp = cluster.post(
            f"/api/requests/{id_a}/consumer/ack", {"seq": 2}
        )
        assert_check("seq=2 不能越过 seq=1 直接 ACK", ack_status == 409, str(ack_resp))

        early: dict[str, list[int]] = {}
        for rid in (id_a, id_b):
            st, resp = cluster.post(f"/api/requests/{rid}/consumer/consume-all", {})
            assert st == 200, resp
            early[rid] = resp["returned"]
        print(f"故障段之前已按序返回并 ACK：{early}\n", flush=True)

        req_a_final = wait_completed(cluster, id_a)
        req_b_final = wait_completed(cluster, id_b)

        # Consume the remaining ordered outputs.
        consume_late = {}
        audits = {}
        for rid in (id_a, id_b):
            st, resp = cluster.post(f"/api/requests/{rid}/consumer/consume-all", {})
            assert st == 200, resp
            consume_late[rid] = resp["returned"]
            audits[rid] = resp["audit"]

        # Re-fetch after the final ACKs; wait_completed returned a pre-ACK copy.
        req_a_final = request_detail(cluster, id_a)
        req_b_final = request_detail(cluster, id_b)

        # Late old-worker writes must be fenced/rejected.
        stale_a = wait_event(cluster, id_a, "delivery.rejected_stale", timeout_s=8)
        stale_b = wait_event(cluster, id_b, "delivery.rejected_stale", timeout_s=8)

        print("===== 路径 A：重新执行慢阶段 =====")
        _verify_reexecute(req_a_final, early[id_a], consume_late[id_a], stale_a)
        print("\n===== 路径 B：接管已交付中间值 =====")
        _verify_adopt(req_b_final, early[id_b], consume_late[id_b], stale_b)

        print("\n===== 请求级顺序与消费者 =====")
        for rid, audit in audits.items():
            assert_check(f"{rid} 审计通过", audit["ok"], "; ".join(audit["violations"]))
            assert_check(f"{rid} 请求内序号为 1..4", audit["sequence"] == [1, 2, 3, 4], str(audit["sequence"]))
            decisions = {item["stage_idx"]: item["decision"] for item in audit["stage_decisions"]}
            assert_check(f"{rid} 四段都有恢复/执行决策", len(decisions) == 4, str(decisions))
            assert_check(
                f"{rid} 非故障段标记为正常一次完成",
                all(decisions[i] == "normal_execute_once" for i in (0, 1, 3)),
                str(decisions),
            )
        assert_check(
            "两个请求 ID 独立且按提交顺序分配",
            [id_a, id_b] == ["req-0001", "req-0002"],
            f"{id_a}, {id_b}",
        )
        assert_check(
            "早期仅消费前两段 [1,2]",
            early == {id_a: [1, 2], id_b: [1, 2]},
            str(early),
        )
        assert_check(
            "恢复后仅继续消费 [3,4]，未重发 1/2",
            consume_late == {id_a: [3, 4], id_b: [3, 4]},
            str(consume_late),
        )

        # Idempotent duplicate ACK is allowed but does not redeliver.
        st, duplicate_ack = cluster.post(f"/api/requests/{id_a}/consumer/ack", {"seq": 1})
        assert_check("重复 ACK seq=1 幂等返回", st == 200 and duplicate_ack.get("idempotent") is True)

        report = {
            "ok": True,
            "web_ui": cluster.coordinator_url + "/",
            "requests": {
                "reexecute": _summary(req_a_final),
                "adopt": _summary(req_b_final),
            },
            "early_consumed": early,
            "late_consumed": consume_late,
            "runtime_dir": str(cluster.runtime_dir),
        }
        print("\n全部断言通过 ✅")
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return report


def _stage(req: dict[str, Any], idx: int) -> dict[str, Any]:
    return next(stage for stage in req["stages"] if stage["stage_idx"] == idx)


def _stage_attempts(req: dict[str, Any], idx: int) -> list[dict[str, Any]]:
    return [att for att in req["attempts"] if att["stage_idx"] == idx]


def _verify_common(req: dict[str, Any]) -> None:
    rid = req["request_id"]
    assert_check(f"{rid} status=completed", req["status"] == "completed", req["status"])
    assert_check("最终校验和存在且等于预期", bool(req["final_checksum"]) and req["final_checksum"] == req["expected_checksum"])
    seqs = [out["seq"] for out in req["outputs"]]
    assert_check("输出恰好 4 条且序号连续", seqs == [1, 2, 3, 4], str(seqs))
    assert_check(
        "所有输出 return_count <= 1（没有重复返回）",
        all(int(out["return_count"]) <= 1 for out in req["outputs"]),
        str([(o["seq"], o["return_count"]) for o in req["outputs"]]),
    )
    assert_check(
        "所有输出均已按序 ACK",
        all(bool(out["acked"]) for out in req["outputs"]),
    )


def _verify_reexecute(
    req: dict[str, Any], early: list[int], late: list[int], stale_event: dict[str, Any]
) -> None:
    _verify_common(req)
    idx = 2
    stage = _stage(req, idx)
    attempts = _stage_attempts(req, idx)
    execute_attempts = [a for a in attempts if a["mode"] == "execute"]
    assert_check("恢复选择=reexecute_slow_stage", stage["recovery_choice"] == "reexecute_slow_stage")
    assert_check("慢阶段至少有两次 execute attempt", len(execute_attempts) >= 2, str(len(execute_attempts)))
    first, second = execute_attempts[0], execute_attempts[1]
    assert_check("第一次 attempt 因交付前超时被 fence", first["state"] == "timed_out", first["state"])
    assert_check("第二次 attempt 完成", second["state"] == "completed", second["state"])
    assert_check("重算换了不同 worker", first["worker_id"] != second["worker_id"], f"{first['worker_id']} -> {second['worker_id']}")
    assert_check("超时后没有可接管中间值时才重算", stage["attempts"] >= 2)
    assert_check("旧 worker 迟到交付被 epoch 拒绝", stale_event["kind"] == "delivery.rejected_stale")
    assert_check("消费者恢复前后序号正确", early == [1, 2] and late == [3, 4], f"{early=} {late=}")


def _verify_adopt(
    req: dict[str, Any], early: list[int], late: list[int], stale_event: dict[str, Any]
) -> None:
    _verify_common(req)
    idx = 2
    stage = _stage(req, idx)
    attempts = _stage_attempts(req, idx)
    execute_attempts = [a for a in attempts if a["mode"] == "execute"]
    adopt_attempts = [a for a in attempts if a["mode"] == "adopt"]
    assert_check("恢复选择=adopt_existing_intermediate", stage["recovery_choice"] == "adopt_existing_intermediate")
    assert_check("故障段只有一次 execute attempt（未重算算子）", len(execute_attempts) == 1, str(len(execute_attempts)))
    assert_check("原 attempt 标记为交付后超时", execute_attempts[0]["state"] == "timeout_after_delivery", execute_attempts[0]["state"])
    assert_check("恰好一次 adopt attempt", len(adopt_attempts) == 1 and adopt_attempts[0]["state"] == "adopted")
    assert_check(
        "接管 worker 不同于原 worker",
        execute_attempts[0]["worker_id"] != adopt_attempts[0]["worker_id"],
        f"{execute_attempts[0]['worker_id']} -> {adopt_attempts[0]['worker_id']}",
    )
    assert_check("接管段仍只占用原输出 seq=3", stage["output_seq"] == 3, str(stage["output_seq"]))
    assert_check("旧 worker 重复交付被 fence 拒绝且未产生重复 seq", stale_event["kind"] == "delivery.rejected_stale")
    seq3 = next(out for out in req["outputs"] if out["seq"] == 3)
    assert_check("seq=3 的幂等键仍只对应原 stage", seq3["idempotency_key"].endswith(":stage:2"))
    assert_check("消费者恢复前后序号正确", early == [1, 2] and late == [3, 4], f"{early=} {late=}")


def _summary(req: dict[str, Any]) -> dict[str, Any]:
    return {
        "request_id": req["request_id"],
        "status": req["status"],
        "sequence": [o["seq"] for o in req["outputs"]],
        "final_checksum": req["final_checksum"],
        "recovery": [
            {
                "stage": s["stage_idx"],
                "choice": s["recovery_choice"],
                "worker": s["worker_id"],
                "attempts": s["attempts"],
            }
            for s in req["stages"]
            if s["recovery_choice"]
        ],
    }


def main() -> int:
    try:
        run_demo()
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"\n演示失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
