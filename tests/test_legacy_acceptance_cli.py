import json
import tempfile
import unittest
from pathlib import Path

from virtio_ring_reset_validator.acceptance import run_acceptance
from virtio_ring_reset_validator.cli import main
from virtio_ring_reset_validator.legacy import run_legacy_incident


class LegacyNegativeControlTests(unittest.TestCase):
    def test_legacy_incident_reproduces_required_pathologies(self) -> None:
        incident = run_legacy_incident(7)
        self.assertTrue(incident.passed_negative_control)
        self.assertGreaterEqual(incident.duplicate_requests, 8)
        self.assertGreater(incident.duplicate_completion_events, incident.duplicate_requests)
        self.assertGreaterEqual(incident.lost_descriptors, 8)
        self.assertGreaterEqual(incident.out_of_bounds_completions, 2)
        self.assertGreaterEqual(incident.stale_notifications_consumed, 7)
        self.assertGreaterEqual(incident.stale_used_writes, 12)
        self.assertEqual(incident.unknown_guest_completions, 2)

    def test_legacy_incident_is_deterministic(self) -> None:
        first = run_legacy_incident(42).to_dict()
        second = run_legacy_incident(42).to_dict()
        self.assertEqual(first, second)


class AcceptanceAndCliTests(unittest.TestCase):
    def test_small_acceptance_campaign_passes_strict(self) -> None:
        report = run_acceptance(seeds=[7], io_count=64, output=None, strict=True)
        self.assertTrue(report["overallPassed"])
        self.assertEqual(report["gateSummary"]["failed"], 0)
        self.assertGreaterEqual(report["gateSummary"]["total"], 32)
        self.assertTrue(report["globalMetrics"]["deterministicReplay"]["pass"])

    def test_demo_cli_writes_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "demo.json"
            rc = main(["demo", "--seed", "7", "--io-count", "64", "--output", str(output)])
            self.assertEqual(rc, 0)
            payload = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(payload["overallPassed"])
            self.assertTrue(payload["legacyIncident"]["passedNegativeControl"])

    def test_legacy_cli_returns_success(self) -> None:
        self.assertEqual(main(["legacy", "--seed", "7"]), 0)

    def test_run_cli_reports_clean_simulation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "run.json"
            rc = main(["run", "--seed", "7", "--io-count", "64", "--output", str(output)])
            self.assertEqual(rc, 0)
            payload = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(payload["ok"])


if __name__ == "__main__":
    unittest.main()
