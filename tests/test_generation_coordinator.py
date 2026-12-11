import unittest

from virtio_ring_reset_validator.bounded import MemoryBudget
from virtio_ring_reset_validator.generation import GenerationCoordinator
from virtio_ring_reset_validator.models import MemoryLimits, TransitionKind
from virtio_ring_reset_validator.rings import queue_key


class GenerationCoordinatorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.limits = MemoryLimits(max_workers=8, max_generation_records=16)
        self.budget = MemoryBudget(self.limits)
        self.coordinator = GenerationCoordinator(self.budget, self.limits)
        self.key = queue_key("dev-a", "vq-0")
        self.runtime = self.coordinator.initialize_queue(
            self.key, "dev-a", "vq-0", queue_size=8, address=0x100000, now_ms=0.0
        )

    def test_worker_replacement_commits_one_active_owner_and_reclaims_old_worker(self) -> None:
        old_generation = self.runtime.generation.generation_id
        old_worker = self.runtime.worker.worker_id
        transaction = self.coordinator.begin_transition(
            "dev-a",
            ("vq-0",),
            TransitionKind.WORKER_REPLACE,
            sizes=None,
            now_ms=1.0,
            replace_worker=True,
            rebuild_rings=False,
        )
        self.assertEqual(self.budget.categories["worker"].count, 2)
        self.coordinator.commit(transaction, now_ms=2.0)

        runtime = self.coordinator.queues[self.key]
        self.assertEqual(runtime.generation.generation_id, old_generation + 1)
        self.assertNotEqual(runtime.worker.worker_id, old_worker)
        self.assertNotIn(old_worker, self.coordinator.workers)
        self.assertIn(runtime.worker.worker_id, self.coordinator.workers)
        self.assertEqual(self.budget.categories["worker"].count, 1)
        self.assertEqual(self.budget.categories["generation"].count, 1)
        self.coordinator.assert_single_active_generation()

    def test_failed_transaction_rolls_back_and_releases_candidate_resources(self) -> None:
        old_generation = self.runtime.generation.generation_id
        old_worker = self.runtime.worker.worker_id
        transaction = self.coordinator.begin_transition(
            "dev-a",
            ("vq-0",),
            TransitionKind.RESET_WITH_WORKER,
            sizes={"vq-0": 4},
            now_ms=1.0,
            replace_worker=True,
            rebuild_rings=True,
            failure_stage="quiesce_timeout",
        )
        self.coordinator.rollback(transaction)

        runtime = self.coordinator.queues[self.key]
        self.assertEqual(runtime.generation.generation_id, old_generation)
        self.assertEqual(runtime.worker.worker_id, old_worker)
        self.assertEqual(runtime.ring.layout.queue_size, 8)
        self.assertEqual(runtime.phase, "active")
        self.assertEqual(self.budget.categories["worker"].count, 1)
        self.assertEqual(self.budget.categories["generation"].count, 1)
        self.coordinator.assert_single_active_generation()

    def test_oversized_ring_is_rejected_before_transaction(self) -> None:
        with self.assertRaises(Exception):
            self.coordinator.begin_transition(
                "dev-a",
                ("vq-0",),
                TransitionKind.RESET,
                sizes={"vq-0": self.limits.max_queue_size + 1},
                now_ms=1.0,
                replace_worker=False,
                rebuild_rings=True,
            )
        self.assertEqual(self.coordinator.active_transactions, {})
        self.assertEqual(self.coordinator.queues[self.key].ring.layout.queue_size, 8)

    def test_repeated_replacements_do_not_leak_worker_or_generation_budget(self) -> None:
        for index in range(12):
            transaction = self.coordinator.begin_transition(
                "dev-a",
                ("vq-0",),
                TransitionKind.WORKER_REPLACE if index % 2 else TransitionKind.RESET_WITH_WORKER,
                sizes={"vq-0": 8 if index % 3 else 4},
                now_ms=float(index),
                replace_worker=True,
                rebuild_rings=bool(index % 3),
            )
            self.coordinator.commit(transaction, now_ms=float(index) + 0.2)
            self.coordinator.assert_single_active_generation()
        self.assertEqual(self.budget.categories["worker"].count, 1)
        self.assertEqual(self.budget.categories["generation"].count, 1)
        self.assertEqual(len(self.coordinator.workers), 1)


if __name__ == "__main__":
    unittest.main()
