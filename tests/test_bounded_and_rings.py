import unittest

from virtio_ring_reset_validator.bounded import MemoryBudget, MemoryLimitExceeded, percentile
from virtio_ring_reset_validator.models import (
    MemoryLimits,
    RingBacking,
    RingLayout,
    UsedElement,
    ring_structural_bytes,
)
from virtio_ring_reset_validator.rings import GuestDriver, queue_key


class MemoryBudgetTests(unittest.TestCase):
    def test_count_and_byte_limits_are_enforced(self) -> None:
        budget = MemoryBudget(MemoryLimits(max_total_bytes=4096))
        budget.reserve("test", count=1, size_bytes=100, count_limit=2, byte_limit=300)
        budget.reserve("test", count=1, size_bytes=100, count_limit=2, byte_limit=300)
        with self.assertRaises(MemoryLimitExceeded):
            budget.reserve("test", count=1, size_bytes=100, count_limit=2, byte_limit=300)
        budget.release("test", count=1, size_bytes=100)
        budget.reserve("test", count=1, size_bytes=100, count_limit=2, byte_limit=300)
        self.assertEqual(budget.categories["test"].peak_count, 2)

    def test_byte_limit_is_enforced_independently(self) -> None:
        budget = MemoryBudget(MemoryLimits(max_total_bytes=4096))
        budget.reserve("bytes", count=1, size_bytes=250, byte_limit=300)
        with self.assertRaises(MemoryLimitExceeded):
            budget.reserve("bytes", count=1, size_bytes=100, byte_limit=300)

    def test_percentile(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2.5)
        self.assertEqual(percentile([], 99), 0.0)


class RingTests(unittest.TestCase):
    def test_structural_size_matches_virtio_wire_layout(self) -> None:
        self.assertEqual(ring_structural_bytes(8), 16 * 8 + 4 + 2 * 8 + 4 + 8 * 8)
        self.assertEqual(ring_structural_bytes(8), 216)

    def test_ring_push_write_and_reset_reuse_address(self) -> None:
        layout = RingLayout(generation=0, address=0x100000, queue_size=8, layout_sequence=0)
        ring = RingBacking(address=0x100000, max_queue_size=16, layout=layout)
        slot = ring.push_available(3)
        self.assertEqual(slot, 0)
        self.assertEqual(ring.available[0], 3)
        self.assertEqual(ring.avail_idx, 1)

        used_slot = ring.write_used(UsedElement(id=3, length=512, generation=0))
        self.assertEqual(used_slot, 0)
        entries = ring.used_since(0)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0][1].id, 3)

        new_layout = RingLayout(generation=1, address=0x100000, queue_size=4, layout_sequence=1)
        ring.reset_layout(new_layout)
        self.assertEqual(ring.layout.queue_size, 4)
        self.assertEqual(ring.avail_idx, 0)
        self.assertEqual(ring.used_idx, 0)
        self.assertIsNone(ring.available[0])
        self.assertIsNone(ring.used[0])


class GuestRingTests(unittest.TestCase):
    def test_submit_consume_and_recycle_head(self) -> None:
        guest = GuestDriver()
        key = queue_key("dev-a", "vq-0")
        guest.ensure_queue(key, generation=0, queue_size=4)
        head = guest.submit(key, "req-1", generation=0, payload_bytes=1024, now_ms=1.0)
        self.assertEqual(head, 0)

        ring = RingBacking(
            address=0x100000,
            max_queue_size=4,
            layout=RingLayout(0, 0x100000, 4, 0),
        )
        ring.write_used(UsedElement(id=head, length=1024, generation=0))
        deliveries = guest.consume_used(key, ring, now_ms=2.0)
        self.assertEqual(len(deliveries), 1)
        self.assertFalse(deliveries[0].duplicate)
        state = guest.queues[key]
        self.assertEqual(state.outstanding, {})
        self.assertIn(head, state.free_heads)
        self.assertEqual(state.delivered, 1)

    def test_duplicate_used_entries_are_observed(self) -> None:
        guest = GuestDriver()
        key = queue_key("dev-a", "vq-0")
        guest.ensure_queue(key, generation=1, queue_size=2)
        guest.submit(key, "req-dup", generation=1, payload_bytes=64, now_ms=0.0)
        ring = RingBacking(
            address=0x100000,
            max_queue_size=2,
            layout=RingLayout(1, 0x100000, 2, 1),
        )
        ring.write_used(UsedElement(id=0, length=64, generation=1))
        ring.write_used(UsedElement(id=0, length=64, generation=1))
        deliveries = guest.consume_used(key, ring, now_ms=1.0)
        self.assertEqual(len(deliveries), 2)
        self.assertFalse(deliveries[0].duplicate)
        self.assertTrue(deliveries[1].duplicate)
        self.assertEqual(guest.queues[key].duplicate_completions, 1)


if __name__ == "__main__":
    unittest.main()
