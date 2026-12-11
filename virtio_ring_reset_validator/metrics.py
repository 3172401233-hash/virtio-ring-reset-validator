"""Deterministic report fingerprints and latency summaries."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from .bounded import percentile


def latency_summary(values: list[float]) -> dict[str, float]:
    if not values:
        return {"count": 0, "minMs": 0.0, "p50Ms": 0.0, "p99Ms": 0.0, "p999Ms": 0.0, "maxMs": 0.0, "meanMs": 0.0}
    ordered = sorted(values)
    return {
        "count": len(values),
        "minMs": round(ordered[0], 6),
        "p50Ms": round(percentile(values, 50), 6),
        "p99Ms": round(percentile(values, 99), 6),
        "p999Ms": round(percentile(values, 99.9), 6),
        "maxMs": round(ordered[-1], 6),
        "meanMs": round(sum(values) / len(values), 6),
    }


def canonical_fingerprint(payload: Any) -> str:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:24]
