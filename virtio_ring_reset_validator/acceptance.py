"""Multi-seed acceptance campaign and deterministic gate evaluation."""

from __future__ import annotations

import json
import sys
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Sequence

from .engine import run_simulation
from .legacy import run_legacy_incident
from .models import (
    P99_RATIO_MAX,
    RESET_DEADLINE_MS,
    THROUGHPUT_RATIO_MIN,
    UNAFECTED_P99_RATIO_MAX,
    UNAFECTED_THROUGHPUT_RATIO_MIN,
    CampaignConfig,
    Mode,
    VirtioGateError,
)


@dataclass(frozen=True)
class Gate:
    gate_id: str
    name: str
    passed: bool
    expected: str
    actual: Any
    seed: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.gate_id,
            "name": self.name,
            "pass": self.passed,
            "expected": self.expected,
            "actual": self.actual,
            "seed": self.seed,
        }


def _gate(
    gate_id: str,
    name: str,
    passed: bool,
    expected: str,
    actual: Any,
    seed: int | None = None,
) -> Gate:
    return Gate(gate_id, name, bool(passed), expected, actual, seed)


def _memory_gates(report: dict[str, Any], seed: int) -> list[Gate]:
    gates: list[Gate] = []
    memory = report["memory"]
    for category, usage in memory["categories"].items():
        count_limit = usage.get("countLimit")
        byte_limit = usage.get("byteLimit")
        if count_limit is not None:
            gates.append(
                _gate(
                    f"memory-count-{category}",
                    f"{category} entry count has a fixed upper bound",
                    usage["peakCount"] <= count_limit and usage["count"] <= count_limit,
                    f"peak <= {count_limit}",
                    {"peakCount": usage["peakCount"], "currentCount": usage["count"]},
                    seed,
                )
            )
        if byte_limit is not None:
            gates.append(
                _gate(
                    f"memory-bytes-{category}",
                    f"{category} modeled bytes have a fixed upper bound",
                    usage["peakBytes"] <= byte_limit and usage["bytes"] <= byte_limit,
                    f"peak bytes <= {byte_limit}",
                    {"peakBytes": usage["peakBytes"], "currentBytes": usage["bytes"]},
                    seed,
                )
            )
    gates.append(
        _gate(
            "memory-total",
            "Total modeled memory stays below the explicit cap",
            memory["totalBytes"] <= memory["totalLimitBytes"],
            f"current bytes <= {memory['totalLimitBytes']}",
            {"currentBytes": memory["totalBytes"]},
            seed,
        )
    )
    gates.append(
        _gate(
            "memory-no-rejections",
            "The nominal performance campaign never hits a memory cap",
            memory["rejections"] == 0,
            "rejections == 0",
            {"rejections": memory["rejections"]},
            seed,
        )
    )
    return gates


def _failure_drill(seed: int, base_config: CampaignConfig) -> dict[str, Any]:
    failure_config = replace(base_config, seed=seed, include_failed_switch=True, transition_count=3)
    report = run_simulation(failure_config, Mode.SAFE)
    rollbacks = [outcome for outcome in report["transitionOutcomes"] if outcome["rolledBack"]]
    committed = [outcome for outcome in report["transitionOutcomes"] if outcome["committed"]]
    return {
        "ok": report["ok"],
        "violations": report["violations"],
        "counters": report["counters"],
        "outcomes": report["transitionOutcomes"],
        "generationState": report["generationState"],
        "rollbackCount": len(rollbacks),
        "committedCount": len(committed),
        "maxLatencyMs": max((outcome["latencyMs"] for outcome in report["transitionOutcomes"]), default=0.0),
        "memoryPeaks": {
            name: {"peakCount": item["peakCount"], "peakBytes": item["peakBytes"]}
            for name, item in report["memory"]["categories"].items()
        },
    }


def evaluate_seed(seed: int, base_config: CampaignConfig) -> dict[str, Any]:
    config = replace(base_config, seed=seed)
    performance_config = replace(config, include_failed_switch=False)
    safe = run_simulation(performance_config, Mode.SAFE)
    baseline = run_simulation(performance_config, Mode.BASELINE)
    failure_drill = _failure_drill(seed, config)
    legacy = run_legacy_incident(seed)

    safe_affected = safe["affectedDevice"]
    baseline_affected = baseline["affectedDevice"]
    safe_unaffected = safe["unaffectedDevice"]
    baseline_unaffected = baseline["unaffectedDevice"]

    throughput_ratio = safe_affected["throughputOpsPerSecond"] / max(
        baseline_affected["throughputOpsPerSecond"], 1e-9
    )
    p99_ratio = safe_affected["p99Ms"] / max(baseline_affected["p99Ms"], 1e-9)
    unaffected_throughput_ratio = safe_unaffected["throughputOpsPerSecond"] / max(
        baseline_unaffected["throughputOpsPerSecond"], 1e-9
    )
    unaffected_p99_ratio = safe_unaffected["p99Ms"] / max(
        baseline_unaffected["p99Ms"], 1e-9
    )
    max_reset_latency = max(
        [outcome["latencyMs"] for outcome in safe["transitionOutcomes"] if outcome["committed"]]
        + [outcome["latencyMs"] for outcome in failure_drill["outcomes"]],
        default=0.0,
    )

    gates: list[Gate] = []
    gates.append(_gate("safe-no-violations", "Safe generation protocol has zero invariant violations",
                       safe["ok"] and not safe["violations"], "violations == 0",
                       {"count": len(safe["violations"]), "codes": [v["code"] for v in safe["violations"]]}, seed))
    gates.append(_gate("all-requests-delivered", "Every submitted request is delivered exactly once",
                       safe["counters"]["submitted"] == safe["counters"]["delivered"]
                       and safe_affected["delivered"] == safe_affected["submitted"]
                       and safe_unaffected["delivered"] == safe_unaffected["submitted"],
                       "submitted == delivered",
                       {"submitted": safe["counters"]["submitted"], "delivered": safe["counters"]["delivered"],
                        "affected": [safe_affected["submitted"], safe_affected["delivered"]],
                        "unaffected": [safe_unaffected["submitted"], safe_unaffected["delivered"]]}, seed))
    gates.append(_gate("no-duplicate-completions", "No request observes duplicate completions",
                       safe["counters"]["duplicate_completions"] == 0,
                       "duplicateCompletions == 0", safe["counters"]["duplicate_completions"], seed))
    gates.append(_gate("no-unknown-used", "No used entry matches an unknown descriptor",
                       safe["counters"]["unknown_completions"] == 0,
                       "unknownCompletions == 0", safe["counters"]["unknown_completions"], seed))
    gates.append(_gate("no-bounds-violation", "No descriptor or used index escapes its queue",
                       safe["counters"]["descriptor_bounds_violations"] == 0,
                       "descriptorBoundsViolations == 0", safe["counters"]["descriptor_bounds_violations"], seed))
    gates.append(_gate("stale-notifications-fenced", "Late old-worker notifications are rejected",
                       safe["counters"]["stale_notifications_rejected"] > 0,
                       "> 0 rejected", safe["counters"]["stale_notifications_rejected"], seed))
    gates.append(_gate("stale-completions-fenced", "Late old-generation completions are rejected",
                       safe["counters"]["stale_completions_rejected"] > 0,
                       "> 0 rejected", safe["counters"]["stale_completions_rejected"], seed))
    gates.append(_gate("transition-atomic-count", "All nominal reset/worker transitions commit atomically",
                       safe["counters"]["transitions_committed"] == performance_config.transition_count
                       and safe["counters"]["transitions_rolled_back"] == 0,
                       f"committed={performance_config.transition_count}, rolledBack=0",
                       {"committed": safe["counters"]["transitions_committed"],
                        "rolledBack": safe["counters"]["transitions_rolled_back"]}, seed))
    gates.append(_gate("failed-switch-rollback", "Injected quiesce failure retains the previous usable generation",
                       failure_drill["ok"]
                       and failure_drill["rollbackCount"] == 1
                       and failure_drill["committedCount"] == 2
                       and failure_drill["counters"]["delivered"] == failure_drill["counters"]["submitted"]
                       and all(item["rolledBack"] for item in failure_drill["outcomes"] if not item["committed"]),
                       "one rollback, two commits, zero violations and all I/O delivered",
                       failure_drill["outcomes"], seed))
    gates.append(_gate("reset-deadline", "Reset, worker replacement and rollback finish within 500 ms",
                       max_reset_latency <= RESET_DEADLINE_MS, f"max <= {RESET_DEADLINE_MS} ms",
                       round(max_reset_latency, 6), seed))
    gates.append(_gate("generation-uniqueness", "Every queue has exactly one active generation and worker",
                       len(safe["generationState"]) == performance_config.affected_queues
                       + performance_config.unaffected_queues
                       and all(item["phase"] == "active" for item in safe["generationState"]),
                       f"{performance_config.affected_queues + performance_config.unaffected_queues} active queues",
                       safe["generationState"], seed))
    gates.append(_gate("throughput-ratio", "Affected device throughput stays at least 85% of baseline",
                       throughput_ratio >= THROUGHPUT_RATIO_MIN, f"ratio >= {THROUGHPUT_RATIO_MIN}",
                       round(throughput_ratio, 6), seed))
    gates.append(_gate("p99-ratio", "Affected P99 latency increases by at most 10%",
                       p99_ratio <= P99_RATIO_MAX, f"ratio <= {P99_RATIO_MAX}",
                       round(p99_ratio, 6), seed))
    gates.append(_gate("unaffected-throughput", "Unaffected device keeps normal throughput",
                       unaffected_throughput_ratio >= UNAFECTED_THROUGHPUT_RATIO_MIN,
                       f"ratio >= {UNAFECTED_THROUGHPUT_RATIO_MIN}", round(unaffected_throughput_ratio, 6), seed))
    gates.append(_gate("unaffected-p99", "Unaffected device P99 remains within 2% of baseline",
                       unaffected_p99_ratio <= UNAFECTED_P99_RATIO_MAX,
                       f"ratio <= {UNAFECTED_P99_RATIO_MAX}", round(unaffected_p99_ratio, 6), seed))
    gates.extend(_memory_gates(safe, seed))
    gates.append(_gate("legacy-negative-control", "Legacy ordering reproduces duplicate/loss/bounds pathologies",
                       legacy.passed_negative_control, "all pathology counters positive",
                       legacy.to_dict(), seed))

    return {
        "seed": seed,
        "config": {
            "ioCount": performance_config.io_count,
            "affectedQueues": performance_config.affected_queues,
            "unaffectedQueues": performance_config.unaffected_queues,
            "transitionCount": performance_config.transition_count,
            "arrivalIntervalMs": performance_config.arrival_interval_ms,
            "queueSizes": [outcome["queueSizes"] for outcome in safe["transitionOutcomes"]],
        },
        "gates": [gate.to_dict() for gate in gates],
        "metrics": {
            "throughputRatio": round(throughput_ratio, 6),
            "p99Ratio": round(p99_ratio, 6),
            "unaffectedThroughputRatio": round(unaffected_throughput_ratio, 6),
            "unaffectedP99Ratio": round(unaffected_p99_ratio, 6),
            "maxResetLatencyMs": round(max_reset_latency, 6),
            "safeAffected": safe_affected,
            "baselineAffected": baseline_affected,
            "safeUnaffected": safe_unaffected,
            "baselineUnaffected": baseline_unaffected,
            "safeLatency": safe["latency"],
            "resetLatency": safe["resetLatency"],
            "memory": safe["memory"],
        },
        "safeReport": safe,
        "baselineReport": baseline,
        "failureDrill": failure_drill,
        "legacyIncident": legacy.to_dict(),
    }


class AcceptanceCampaign:
    """Small object-oriented wrapper used by the package API and CLI."""

    def __init__(
        self,
        seeds: Sequence[int] = (7, 42, 101, 20261210),
        io_count: int = 4096,
        output: str | Path | None = None,
        strict: bool = False,
        config: CampaignConfig | None = None,
    ) -> None:
        self.seeds = tuple(seeds)
        self.io_count = io_count
        self.output = Path(output) if output else None
        self.strict = strict
        self.config = config or CampaignConfig(io_count=io_count)

    def run(self) -> dict[str, Any]:
        return run_acceptance(
            seeds=self.seeds,
            io_count=self.io_count,
            output=self.output,
            strict=self.strict,
            config=self.config,
        )


def _replay_fingerprint(seed: int, config: CampaignConfig) -> tuple[str, str, bool]:
    replay_config = replace(config, seed=seed, include_failed_switch=False)
    first = run_simulation(replay_config, Mode.SAFE)
    second = run_simulation(replay_config, Mode.SAFE)
    return first["fingerprint"], second["fingerprint"], first["fingerprint"] == second["fingerprint"]


def run_acceptance(
    seeds: Sequence[int] = (7, 42, 101, 20261210),
    io_count: int = 4096,
    output: str | Path | None = None,
    strict: bool = False,
    config: CampaignConfig | None = None,
) -> dict[str, Any]:
    base_config = config or CampaignConfig()
    base_config = replace(base_config, io_count=io_count)
    seed_results = [evaluate_seed(seed, base_config) for seed in seeds]

    replay_seed = seeds[0]
    fingerprint_a, fingerprint_b, replay_pass = _replay_fingerprint(replay_seed, base_config)
    replay_gate = Gate(
        "deterministic-replay",
        "Two independent runs for the same seed produce identical fingerprints",
        replay_pass,
        "fingerprints equal",
        {"first": fingerprint_a, "second": fingerprint_b},
        replay_seed,
    )

    all_gates: list[dict[str, Any]] = []
    for result in seed_results:
        all_gates.extend(result["gates"])
    all_gates.append(replay_gate.to_dict())

    passed = sum(1 for gate in all_gates if gate["pass"])
    failed = len(all_gates) - passed
    throughput_values = [result["metrics"]["throughputRatio"] for result in seed_results]
    p99_values = [result["metrics"]["p99Ratio"] for result in seed_results]
    unaffected_throughput_values = [
        result["metrics"]["unaffectedThroughputRatio"] for result in seed_results
    ]
    unaffected_p99_values = [result["metrics"]["unaffectedP99Ratio"] for result in seed_results]
    reset_values = [result["metrics"]["maxResetLatencyMs"] for result in seed_results]

    memory_peak_categories: dict[str, dict[str, Any]] = {}
    for result in seed_results:
        for category, usage in result["metrics"]["memory"]["categories"].items():
            peak = memory_peak_categories.setdefault(
                category,
                {"peakCount": 0, "peakBytes": 0, "countLimit": usage.get("countLimit"),
                 "byteLimit": usage.get("byteLimit")},
            )
            peak["peakCount"] = max(peak["peakCount"], usage["peakCount"])
            peak["peakBytes"] = max(peak["peakBytes"], usage["peakBytes"])

    overall_passed = failed == 0 and replay_pass
    report: dict[str, Any] = {
        "tool": "virtio-ring-reset-validator",
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "python": sys.version.split()[0],
        "overallPassed": overall_passed,
        "strict": strict,
        "requirements": {
            "resetDeadlineMs": RESET_DEADLINE_MS,
            "throughputRatioMin": THROUGHPUT_RATIO_MIN,
            "p99RatioMax": P99_RATIO_MAX,
            "unaffectedThroughputRatioMin": UNAFECTED_THROUGHPUT_RATIO_MIN,
            "unaffectedP99RatioMax": UNAFECTED_P99_RATIO_MAX,
        },
        "seeds": list(seeds),
        "ioCountPerSeed": io_count,
        "gateSummary": {"total": len(all_gates), "passed": passed, "failed": failed},
        "failedGates": [gate for gate in all_gates if not gate["pass"]],
        "globalMetrics": {
            "throughputRatioRange": [min(throughput_values), max(throughput_values)],
            "p99RatioRange": [min(p99_values), max(p99_values)],
            "unaffectedThroughputRatioRange": [
                min(unaffected_throughput_values), max(unaffected_throughput_values)
            ],
            "unaffectedP99RatioRange": [min(unaffected_p99_values), max(unaffected_p99_values)],
            "maxResetLatencyMs": max(reset_values, default=0.0),
            "memoryPeaks": memory_peak_categories,
            "deterministicReplay": {"pass": replay_pass, "fingerprint": fingerprint_a},
        },
        "seedResults": seed_results,
    }

    if output is not None:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    if strict and not overall_passed:
        raise VirtioGateError(
            f"acceptance failed: {failed} gate(s); see {output or 'report'}"
        )
    return report


def run_demo(seed: int = 7, io_count: int = 1024, output: str | Path | None = None) -> dict[str, Any]:
    config = CampaignConfig(seed=seed, io_count=io_count, transition_count=4)
    result = evaluate_seed(seed, config)
    report = {
        "tool": "virtio-ring-reset-validator",
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "seed": seed,
        "ioCount": io_count,
        "overallPassed": all(gate["pass"] for gate in result["gates"]),
        "gates": result["gates"],
        "metrics": result["metrics"],
        "failureDrill": result["failureDrill"],
        "legacyIncident": result["legacyIncident"],
        "fingerprint": result["safeReport"]["fingerprint"],
    }
    if output is not None:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return report


def main(argv: Sequence[str] | None = None) -> int:
    from .cli import main as cli_main

    return cli_main(argv)
