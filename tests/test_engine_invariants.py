import unittest

from virtio_ring_reset_validator.engine import Simulation
from virtio_ring_reset_validator.models import CampaignConfig, Mode


class SafeEngineTests(unittest.TestCase):
    def config(self, **overrides: object) -> CampaignConfig:
        values = dict(
            seed=11,
            io_count=160,
            affected_queues=2,
            unaffected_queues=1,
            transition_count=4,
            transition_start_ms=100.0,
            transition_spacing_ms=120.0,
            arrival_interval_ms=0.7,
            include_failed_switch=False,
        )
        values.update(overrides)
        return CampaignConfig(**values)  # type: ignore[arg-type]

    def test_nominal_campaign_has_exactly_once_delivery_and_fences_stale_events(self) -> None:
        report = Simulation(self.config(), Mode.SAFE).run()
        self.assertTrue(report["ok"], report["violations"])
        self.assertEqual(report["violations"], [])
        counters = report["counters"]
        self.assertEqual(counters["submitted"], counters["delivered"])
        self.assertEqual(report["affectedDevice"]["submitted"], 160)
        self.assertEqual(report["affectedDevice"]["delivered"], 160)
        self.assertEqual(report["unaffectedDevice"]["delivered"], 256)
        self.assertEqual(counters["duplicate_completions"], 0)
        self.assertEqual(counters["unknown_completions"], 0)
        self.assertEqual(counters["descriptor_bounds_violations"], 0)
        self.assertGreater(counters["stale_notifications_rejected"], 0)
        self.assertGreater(counters["stale_completions_rejected"], 0)
        self.assertEqual(counters["transitions_committed"], 4)
        self.assertEqual(counters["transitions_rolled_back"], 0)
        self.assertLessEqual(report["resetLatency"]["maxMs"], 500.0)
        self.assertEqual(len(report["generationState"]), 3)

    def test_failed_switch_rolls_back_and_still_delivers_all_io(self) -> None:
        report = Simulation(self.config(transition_count=3, include_failed_switch=True), Mode.SAFE).run()
        self.assertTrue(report["ok"], report["violations"])
        counters = report["counters"]
        self.assertEqual(counters["transitions_committed"], 2)
        self.assertEqual(counters["transitions_rolled_back"], 1)
        self.assertEqual(counters["submitted"], counters["delivered"])
        rollbacks = [item for item in report["transitionOutcomes"] if item["rolledBack"]]
        self.assertEqual(len(rollbacks), 1)
        self.assertEqual(rollbacks[0]["reason"], "quiesce_timeout_exceeded")
        self.assertLessEqual(rollbacks[0]["latencyMs"], 500.0)

    def test_baseline_has_no_transitions(self) -> None:
        report = Simulation(self.config(), Mode.BASELINE).run()
        self.assertTrue(report["ok"], report["violations"])
        self.assertEqual(report["transitionOutcomes"], [])
        self.assertEqual(report["counters"]["delivered"], report["counters"]["submitted"])

    def test_same_seed_produces_same_fingerprint(self) -> None:
        first = Simulation(self.config(seed=99), Mode.SAFE).run()
        second = Simulation(self.config(seed=99), Mode.SAFE).run()
        self.assertEqual(first["fingerprint"], second["fingerprint"])

    def test_memory_categories_have_peaks_inside_caps(self) -> None:
        report = Simulation(self.config(), Mode.SAFE).run()
        memory = report["memory"]
        self.assertLessEqual(memory["totalBytes"], memory["totalLimitBytes"])
        self.assertEqual(memory["rejections"], 0)
        for category, usage in memory["categories"].items():
            if usage["countLimit"] is not None:
                self.assertLessEqual(usage["peakCount"], usage["countLimit"], category)
            if usage["byteLimit"] is not None:
                self.assertLessEqual(usage["peakBytes"], usage["byteLimit"], category)


if __name__ == "__main__":
    unittest.main()
