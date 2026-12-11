"""Guest ring state and descriptor ownership helpers."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .errors import GenerationFenced, ProtocolViolation
from .models import RingBacking, UsedElement

QueueKey = tuple[str, str]


def queue_key(device_id: str, queue_id: str) -> QueueKey:
    return device_id, queue_id


@dataclass
class GuestRequestView:
    request_id: str
    head: int
    generation: int
    submitted_at_ms: float
    payload_bytes: int
    delivery_count: int = 0
    delivered_at_ms: float | None = None


@dataclass
class GuestQueueState:
    queue_id: str
    queue_size: int
    generation: int
    used_cursor: int = 0
    free_heads: deque[int] = field(default_factory=deque)
    outstanding: dict[int, GuestRequestView] = field(default_factory=dict)
    delivered: int = 0
    duplicate_completions: int = 0
    unknown_completions: int = 0

    def __post_init__(self) -> None:
        if not self.free_heads:
            self.free_heads = deque(range(self.queue_size))

    def allocate_head(self) -> int:
        if not self.free_heads:
            raise ProtocolViolation(
                f"guest queue {self.queue_id} has no free descriptor head "
                f"(size={self.queue_size}, outstanding={len(self.outstanding)})"
            )
        return self.free_heads.popleft()


@dataclass(frozen=True)
class GuestDelivery:
    request_id: str
    queue_id: str
    head: int
    generation: int
    delivery_count: int
    delivered_at_ms: float
    duplicate: bool


class GuestDriver:
    """Models the guest driver's descriptor allocation and used-ring consumer."""

    def __init__(self) -> None:
        self.queues: dict[QueueKey, GuestQueueState] = {}

    def ensure_queue(self, key: QueueKey, generation: int, queue_size: int) -> GuestQueueState:
        state = self.queues.get(key)
        if state is None:
            state = GuestQueueState(
                queue_id=key[1], queue_size=queue_size, generation=generation
            )
            self.queues[key] = state
        return state

    def rebuild(self, key: QueueKey, generation: int, queue_size: int) -> GuestQueueState:
        state = GuestQueueState(
            queue_id=key[1], queue_size=queue_size, generation=generation
        )
        self.queues[key] = state
        return state

    def retag_generation(self, key: QueueKey, generation: int) -> GuestQueueState:
        """Advance the guest's logical generation without resetting ring progress."""

        state = self.queues.get(key)
        if state is None:
            raise ProtocolViolation(f"guest queue {key} was not initialized")
        state.generation = generation
        return state

    def submit(
        self,
        key: QueueKey,
        request_id: str,
        generation: int,
        payload_bytes: int,
        now_ms: float,
    ) -> int:
        state = self.queues.get(key)
        if state is None:
            raise ProtocolViolation(f"guest queue {key} was not initialized")
        if state.generation != generation:
            raise GenerationFenced(
                f"guest queue {key} generation {state.generation} != {generation}"
            )
        head = state.allocate_head()
        state.outstanding[head] = GuestRequestView(
            request_id=request_id,
            head=head,
            generation=generation,
            submitted_at_ms=now_ms,
            payload_bytes=payload_bytes,
        )
        return head

    def consume_used(
        self, key: QueueKey, ring: RingBacking, now_ms: float
    ) -> list[GuestDelivery]:
        state = self.queues.get(key)
        if state is None:
            raise ProtocolViolation(f"guest queue {key} was not initialized")

        observations: dict[int, GuestRequestView] = {}
        deliveries: list[GuestDelivery] = []
        entries = ring.used_since(state.used_cursor)
        for cursor_index, element in entries:
            if cursor_index + 1 > state.used_cursor:
                state.used_cursor = cursor_index + 1
            view = state.outstanding.get(element.id)
            if view is None:
                state.unknown_completions += 1
                continue
            view.delivery_count += 1
            if view.delivery_count == 1:
                view.delivered_at_ms = now_ms
                state.delivered += 1
            else:
                state.duplicate_completions += 1
            observations[element.id] = view
            deliveries.append(
                GuestDelivery(
                    request_id=view.request_id,
                    queue_id=key[1],
                    head=element.id,
                    generation=view.generation,
                    delivery_count=view.delivery_count,
                    delivered_at_ms=now_ms,
                    duplicate=view.delivery_count > 1,
                )
            )

        for head, view in observations.items():
            state.outstanding.pop(head, None)
            if head < state.queue_size:
                state.free_heads.append(head)
        state.used_cursor = ring.used_idx
        return deliveries

    def snapshot(self) -> dict[str, Any]:
        return {
            f"{device}/{queue}": {
                "generation": state.generation,
                "queueSize": state.queue_size,
                "usedCursor": state.used_cursor,
                "freeHeads": len(state.free_heads),
                "outstanding": len(state.outstanding),
                "delivered": state.delivered,
                "duplicateCompletions": state.duplicate_completions,
                "unknownCompletions": state.unknown_completions,
            }
            for (device, queue), state in sorted(self.queues.items())
        }


class DescriptorOwnership:
    """Head descriptor ownership transferred from guest to device."""

    def __init__(self) -> None:
        self.owner_by_head: dict[int, str] = {}

    def claim(self, head: int, request_id: str) -> None:
        existing = self.owner_by_head.get(head)
        if existing is not None:
            raise ProtocolViolation(
                f"descriptor head {head} already owned by {existing}; cannot claim {request_id}"
            )
        self.owner_by_head[head] = request_id

    def release(self, head: int) -> str | None:
        return self.owner_by_head.pop(head, None)

    def __len__(self) -> int:
        return len(self.owner_by_head)
