"""Deliberately unsafe legacy behavior used as the validator negative control.

This module is a reference reproduction of the race described in the task.  It
is not the safe implementation.  Each drill keeps explicit oracle counters so
the acceptance campaign can prove that the vulnerable ordering really produces
duplicate completions, invisible descriptors and out-of-range indices.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from .models import RingBacking, RingLayout, UsedElement
from .rings import GuestDriver, queue_key


@dataclass
class LegacyIncident:
    seed: int
    duplicate_requests: int
    duplicate_completion_events: int
    lost_descriptors: int
    out_of_bounds_completions: int
    stale_notifications_consumed: int
    stale_used_writes: int
    unknown_guest_completions: int
    issues: list[dict[str, Any]] = field(default_factory=list)

    @property
    def passed_negative_control(self) -> bool:
        return (
            self.duplicate_requests > 0
            and self.duplicate_completion_events > self.duplicate_requests
            and self.lost_descriptors > 0
            and self.out_of_bounds_completions > 0
            and self.stale_notifications_consumed > 0
            and self.stale_used_writes > 0
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "tool": "virtio-ring-reset-validator",
            "mode": "legacy-negative-control",
            "seed": self.seed,
            "passedNegativeControl": self.passed_negative_control,
            "duplicateRequests": self.duplicate_requests,
            "duplicateCompletionEvents": self.duplicate_completion_events,
            "lostDescriptors": self.lost_descriptors,
            "outOfBoundsCompletions": self.out_of_bounds_completions,
            "staleNotificationsConsumed": self.stale_notifications_consumed,
            "staleUsedWrites": self.stale_used_writes,
            "unknownGuestCompletions": self.unknown_guest_completions,
            "issues": self.issues,
        }


class LegacyIncidentRunner:
    def __init__(self, seed: int = 7) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self.duplicate_requests = 0
        self.duplicate_completion_events = 0
        self.lost_descriptors = 0
        self.out_of_bounds_completions = 0
        self.stale_notifications_consumed = 0
        self.stale_used_writes = 0
        self.unknown_guest_completions = 0
        self.issues: list[dict[str, Any]] = []

    def issue(self, code: str, message: str, **details: Any) -> None:
        self.issues.append({"code": code, "message": message, "details": details})

    def _new_ring(self, old_size: int, new_size: int, address: int = 0x100000) -> tuple[RingBacking, GuestDriver, Any]:
        old_layout = RingLayout(
            generation=0, address=address, queue_size=old_size, layout_sequence=0
        )
        ring = RingBacking(address=address, max_queue_size=256, layout=old_layout)
        guest = GuestDriver()
        key = queue_key("dev-a", "vq-0")
        guest.ensure_queue(key, 0, old_size)
        new_layout = RingLayout(
            generation=1, address=address, queue_size=new_size, layout_sequence=1
        )
        ring.reset_layout(new_layout)
        guest.rebuild(key, 1, new_size)
        return ring, guest, key

    def _submit_new_requests(
        self, ring: RingBacking, guest: GuestDriver, key: Any, count: int
    ) -> list[int]:
        heads: list[int] = []
        for index in range(count):
            request_id = f"new-req-{self.seed}-{index}"
            head = guest.submit(key, request_id, 1, 4096, 100.0 + index)
            ring.descriptors[head] = None  # The oracle does not need descriptor payload.
            ring.push_available(head)
            heads.append(head)
        return heads

    def duplicate_drill(self) -> None:
        """Genuine new completions plus stale old completions/notifications."""
        ring, guest, key = self._new_ring(old_size=16, new_size=8)
        heads = self._submit_new_requests(ring, guest, key, 8)
        target_counts: dict[int, int] = {head: 0 for head in heads}

        # The new worker and the new used ring are active first.
        for head in heads:
            ring.write_used(UsedElement(id=head, length=4096, generation=1, worker_id="worker-new"))
            target_counts[head] += 1

        # Late completions from old requests with head IDs 0..7 land in the
        # reused used ring and match the new guest's outstanding descriptors.
        for head in range(8):
            ring.write_used(UsedElement(id=head, length=4096, generation=0, worker_id="worker-old"))
            target_counts[head] += 1
            self.stale_used_writes += 1

        # A late old-worker kick has a cached cursor at index 6.  After the ring
        # is reset and repopulated with eight entries, it steals heads 6 and 7.
        old_cursor = 6
        for cursor_index, head in ring.available_since(old_cursor):
            if head is None or head >= 8:
                continue
            self.stale_notifications_consumed += 1
            ring.write_used(UsedElement(id=head, length=4096, generation=0, worker_id="worker-old"))
            target_counts[head] += 1
            self.stale_used_writes += 1
            old_cursor = cursor_index + 1

        duplicated = {head: count for head, count in target_counts.items() if count > 1}
        self.duplicate_requests += len(duplicated)
        self.duplicate_completion_events += sum(count - 1 for count in duplicated.values())
        self.issue(
            "duplicate_completion",
            "Old completion and stale old-worker notification both target rebuilt descriptors",
            duplicated=duplicated,
            extraCompletionEvents=sum(count - 1 for count in duplicated.values()),
        )

    def lost_drill(self) -> None:
        """A stale cached cursor skips prefix entries and steals suffix entries."""
        ring, _guest, _key = self._new_ring(old_size=16, new_size=8)
        heads = self._submit_new_requests(ring, _guest, _key, 8)

        # The legacy queue state retained an old device cursor of 3.  Ring reset
        # restarted the guest's free-running index at zero.
        shared_cursor = 3
        consumed_by_old_worker: list[int] = []
        for cursor_index, head in ring.available_since(shared_cursor):
            if head is None:
                continue
            consumed_by_old_worker.append(head)
            self.stale_notifications_consumed += 1
            shared_cursor = cursor_index + 1

        # The replacement worker shares the corrupted queue cursor and therefore
        # sees avail_idx == cursor.  The old worker's completion context belongs
        # to the retired generation and never publishes to the new used ring.
        new_worker_visible_heads: set[int] = set()
        for head in heads:
            if head < shared_cursor and head not in consumed_by_old_worker:
                # Prefix indices 0..2 were skipped by the stale cursor arithmetic.
                continue
            if head in consumed_by_old_worker:
                # Stolen by the old generation; no valid new-generation completion.
                continue
            new_worker_visible_heads.add(head)

        lost = [head for head in heads if head not in new_worker_visible_heads]
        self.lost_descriptors += len(lost)
        self.issue(
            "descriptor_permanently_invisible",
            "Stale cursor and old-worker ownership hide rebuilt descriptors",
            lostHeads=lost,
            consumedByOldWorker=consumed_by_old_worker,
            sharedCursor=shared_cursor,
        )

    def bounds_drill(self) -> None:
        """Old descriptor IDs outside the smaller rebuilt queue are written used."""
        ring, guest, key = self._new_ring(old_size=16, new_size=8)
        self._submit_new_requests(ring, guest, key, 8)
        for old_head in (8, 15):
            ring.write_used(
                UsedElement(id=old_head, length=4096, generation=0, worker_id="worker-old")
            )
            self.out_of_bounds_completions += 1
            self.stale_used_writes += 1
            self.issue(
                "used_index_out_of_bounds",
                f"Old descriptor index {old_head} is outside new queue size 8",
                oldHead=old_head,
                newQueueSize=8,
            )

        deliveries = guest.consume_used(key, ring, 200.0)
        self.unknown_guest_completions += guest.queues[key].unknown_completions
        if deliveries:
            self.issue("unexpected_guest_delivery", "Bounds drill produced matched deliveries",
                       deliveries=len(deliveries))

    def run(self) -> LegacyIncident:
        self.duplicate_drill()
        self.lost_drill()
        self.bounds_drill()
        return LegacyIncident(
            seed=self.seed,
            duplicate_requests=self.duplicate_requests,
            duplicate_completion_events=self.duplicate_completion_events,
            lost_descriptors=self.lost_descriptors,
            out_of_bounds_completions=self.out_of_bounds_completions,
            stale_notifications_consumed=self.stale_notifications_consumed,
            stale_used_writes=self.stale_used_writes,
            unknown_guest_completions=self.unknown_guest_completions,
            issues=self.issues,
        )


def run_legacy_incident(seed: int = 7) -> LegacyIncident:
    return LegacyIncidentRunner(seed=seed).run()
