"""Pure, deterministic CPU operators used by the simulated reasoning pipeline.

No model weights or network services are involved.  Re-running the same stage
with the same input and work factor must produce the same checksum on every
worker.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

STAGES: list[dict[str, str]] = [
    {"key": "tokenize", "label": "① 分段 / Tokenize"},
    {"key": "embed", "label": "② 确定性嵌入"},
    {"key": "reason", "label": "③ 推理 / 注意力算子"},
    {"key": "decode", "label": "④ 解码 / 汇总"},
]

STAGE_INDEX = {stage["key"]: i for i, stage in enumerate(STAGES)}

_TOKEN_RE = re.compile(r"[A-Za-z0-9_]+|[一-鿿]|[^\sA-Za-z0-9_]", re.UNICODE)


def canonical_json(value: Any) -> str:
    """Return stable JSON used for checksums and idempotency keys."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def checksum(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return hashlib.sha256(bytes(value)).hexdigest()
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def short_checksum(value: Any, length: int = 12) -> str:
    return checksum(value)[:length]


def cpu_stretch(seed: str, work_units: int) -> dict[str, Any]:
    """Small hash-chain workload standing in for matrix/attention CPU work."""
    units = max(0, int(work_units))
    iterations = 250 * units
    digest = hashlib.sha256(seed.encode("utf-8")).digest()
    accumulator = 0
    for i in range(iterations):
        digest = hashlib.sha256(digest + i.to_bytes(8, "little", signed=False)).digest()
        accumulator ^= int.from_bytes(digest[:8], "little", signed=False)
    return {
        "iterations": iterations,
        "proof": digest.hex()[:16],
        "accumulator": f"{accumulator:016x}",
    }


def _tokenize(payload: dict[str, Any], work_units: int) -> dict[str, Any]:
    prompt = str(payload["prompt"])
    tokens = _TOKEN_RE.findall(prompt.lower())
    if not tokens:
        tokens = ["<empty>"]
    token_records = []
    for pos, token in enumerate(tokens):
        token_seed = f"token:{pos}:{token}"
        token_records.append(
            {
                "pos": pos,
                "text": token,
                "hash": short_checksum(token_seed, 16),
            }
        )
    work = cpu_stretch("stage:tokenize:" + checksum(prompt), work_units)
    return {
        "prompt": prompt,
        "tokens": token_records,
        "token_count": len(token_records),
        "work": work,
    }


def _embed(payload: dict[str, Any], work_units: int) -> dict[str, Any]:
    tokens = payload["tokens"]
    dimensions = 16
    vectors: list[list[int]] = []
    for record in tokens:
        seed = f"embed:{record['pos']}:{record['hash']}"
        digest = hashlib.sha256(seed.encode()).digest()
        vector: list[int] = []
        for dim in range(dimensions):
            digest = hashlib.sha256(digest + dim.to_bytes(2, "little")).digest()
            # Deterministic signed pseudo-weight in [-128, 127].
            vector.append(int.from_bytes(digest[:2], "little") % 256 - 128)
        vectors.append(vector)
    work = cpu_stretch("stage:embed:" + checksum(tokens), work_units)
    return {
        "token_count": payload["token_count"],
        "dimensions": dimensions,
        "vectors": vectors,
        "work": work,
    }


def _reason(payload: dict[str, Any], work_units: int) -> dict[str, Any]:
    vectors = payload["vectors"]
    dimensions = int(payload["dimensions"])
    summary = [0] * dimensions
    attention: list[dict[str, Any]] = []

    for i, vector in enumerate(vectors):
        score = 0
        for dim, value in enumerate(vector):
            summary[dim] = (summary[dim] + value) % 1000003
            score += (dim + 1) * value
        attention.append({"i": i, "score": score, "weight_hint": score % 97})

    # A deterministic attention-like mixing pass.
    mixed = []
    for dim in range(dimensions):
        numerator = 0
        denominator = 0
        for i, vector in enumerate(vectors):
            weight = abs(attention[i]["score"]) % 31 + 1
            numerator += vector[dim] * weight
            denominator += weight
        mixed.append(round(numerator / denominator, 6) if denominator else 0)

    work = cpu_stretch("stage:reason:" + checksum(mixed), work_units)
    signals = [
        (sum(summary) + round(value * 1000)) % 65536
        for value in mixed[:8]
    ]
    return {
        "dimensions": dimensions,
        "summary_mod_prime": summary,
        "attention": attention,
        "mixed": mixed,
        "signals": signals,
        "work": work,
    }


def _decode(payload: dict[str, Any], work_units: int) -> dict[str, Any]:
    signals = payload["signals"]
    material = "-".join(f"{value:04x}" for value in signals)
    answer_code = short_checksum("answer:" + material, 10).upper()
    confidence = 0.75 + (int(answer_code[:4], 16) % 240) / 1000.0
    work = cpu_stretch("stage:decode:" + checksum(signals), work_units)
    segments = [
        "确定性算子链已完成",
        f"信号={material}",
        f"答案码=DLM-{answer_code}",
    ]
    return {
        "answer_code": f"DLM-{answer_code}",
        "confidence": round(confidence, 3),
        "segments": segments,
        "work": work,
    }


_OPERATORS = (_tokenize, _embed, _reason, _decode)


def execute_stage(stage_index: int, upstream: dict[str, Any], work_units: int = 4) -> dict[str, Any]:
    """Execute one pure stage and attach its identity/checksum metadata."""
    if not 0 <= stage_index < len(_OPERATORS):
        raise ValueError(f"invalid stage index: {stage_index}")
    stage = STAGES[stage_index]
    # A previous stage passes its envelope; the operator itself sees `.payload`.
    operator_input = upstream.get("payload", upstream) if isinstance(upstream, dict) else upstream
    result = _OPERATORS[stage_index](operator_input, work_units)
    envelope = {
        "stage_index": stage_index,
        "stage_key": stage["key"],
        "upstream_checksum": checksum(upstream),
        "payload": result,
    }
    envelope["output_checksum"] = checksum({k: v for k, v in envelope.items() if k != "output_checksum"})
    return envelope


def run_clean_pipeline(prompt: str, work_units: int = 2) -> list[dict[str, Any]]:
    """Run all operators in-process; useful for golden-result comparisons."""
    upstream: dict[str, Any] = {"prompt": prompt}
    outputs = []
    for idx in range(len(STAGES)):
        envelope = execute_stage(idx, upstream, work_units)
        outputs.append(envelope)
        upstream = envelope
    return outputs
