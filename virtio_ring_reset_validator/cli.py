"""Command-line interface for the virtio ring reset validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import run_acceptance, run_demo
from .engine import run_simulation
from .legacy import run_legacy_incident
from .models import CampaignConfig, Mode


def _parse_seeds(value: str) -> tuple[int, ...]:
    return tuple(int(part.strip()) for part in value.split(",") if part.strip())


def _print_json(payload: object) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="virtio-ring-reset-validator",
        description="Validate generation fencing, ring reset rollback and SLO bounds.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="Run multi-seed acceptance gates")
    acceptance.add_argument(
        "--seeds",
        default=_parse_seeds("7,42,101,20261210"),
        type=_parse_seeds,
    )
    acceptance.add_argument("--io-count", type=int, default=4096)
    acceptance.add_argument("--output", default="artifacts/virtio-ring-acceptance.json")
    acceptance.add_argument("--strict", action="store_true")

    demo = subparsers.add_parser("demo", help="Run a small deterministic demo")
    demo.add_argument("--seed", type=int, default=7)
    demo.add_argument("--io-count", type=int, default=1024)
    demo.add_argument("--output", default="artifacts/virtio-demo-report.json")

    run = subparsers.add_parser("run", help="Run one safe or baseline simulation")
    run.add_argument("--seed", type=int, default=7)
    run.add_argument("--io-count", type=int, default=2048)
    run.add_argument("--mode", choices=[mode.value for mode in Mode], default=Mode.SAFE.value)
    run.add_argument("--output", default="")

    legacy = subparsers.add_parser("legacy", help="Run the unsafe legacy negative control")
    legacy.add_argument("--seed", type=int, default=7)
    legacy.add_argument("--output", default="")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        report = run_acceptance(
            seeds=args.seeds,
            io_count=args.io_count,
            output=args.output or None,
            strict=args.strict,
        )
        summary = report["gateSummary"]
        print(
            f"acceptance gates {summary['passed']}/{summary['total']} passed; "
            f"overallPassed={report['overallPassed']}"
        )
        print(
            "throughput ratio range "
            f"{report['globalMetrics']['throughputRatioRange']}; "
            f"P99 ratio range {report['globalMetrics']['p99RatioRange']}; "
            f"max reset {report['globalMetrics']['maxResetLatencyMs']:.3f} ms"
        )
        if args.output:
            print(f"wrote {Path(args.output).resolve()}")
        return 0 if report["overallPassed"] or not args.strict else 1

    if args.command == "demo":
        report = run_demo(args.seed, args.io_count, args.output or None)
        print(
            f"demo seed={args.seed} gates={sum(g['pass'] for g in report['gates'])}/"
            f"{len(report['gates'])} passed overallPassed={report['overallPassed']}"
        )
        print(f"fingerprint={report['fingerprint']}")
        if args.output:
            print(f"wrote {Path(args.output).resolve()}")
        return 0 if report["overallPassed"] else 1

    if args.command == "run":
        config = CampaignConfig(seed=args.seed, io_count=args.io_count)
        report = run_simulation(config, Mode(args.mode))
        if args.output:
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            Path(args.output).write_text(
                json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
            )
        print(
            f"mode={report['mode']} seed={report['seed']} ok={report['ok']} "
            f"delivered={report['counters']['delivered']}/{report['counters']['submitted']} "
            f"fingerprint={report['fingerprint']}"
        )
        print(f"affected throughput={report['affectedDevice']['throughputOpsPerSecond']} ops/s")
        print(f"affected P99={report['affectedDevice']['p99Ms']} ms")
        if not report["ok"]:
            for violation in report["violations"][:10]:
                print(f"VIOLATION {violation['code']}: {violation['message']}", file=sys.stderr)
            return 1
        return 0

    if args.command == "legacy":
        incident = run_legacy_incident(args.seed).to_dict()
        if args.output:
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            Path(args.output).write_text(json.dumps(incident, ensure_ascii=False, indent=2), encoding="utf-8")
        _print_json(incident)
        return 0 if incident["passedNegativeControl"] else 1

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
