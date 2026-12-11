"""Immutable configuration and mutable domain records for the validator."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .errors import VirtioValidatorError


class VirtioGateError(VirtioValidatorError):
    """An acceptance gate or deterministic report could not be evaluated."""


VIRTQ_DESC_SIZE = 16
VIRTQ_AVAIL_HEADER_SIZE = 4
VIRTQ_AVAIL_ENTRY_SIZE = 2
VIRTQ_USED_HEADER_SIZE = 4
VIRTQ_USED_ELEM_SIZE = 8

RESET_DEADLINE_MS = 500.0
THROUGHPUT_RATIO_MIN = 0.85
P99_RATIO_MAX = 1.10
UNAFECTED_THROUGHPUT_RATIO_MIN = 0.99
UNAFECTED_P99_RATIO_MAX = 1.02


class Mode(str, Enum):
    SAFE = "safe"
    BASELINE = "baseline"
    LEGACY = "legacy"


class RequestStatus(str, Enum):
    QUEUED = "queued"
    OWNED = "owned"
    COMPLETED = "completed"
    DELIVERED = "delivered"
    ABORTED = "aborted"


class WorkerStateName(str, Enum):
    ACTIVE = "active"
    STAGED = "staged"
    QUIESCING = "quiescing"
    STOPPED = "stopped"


class TransitionKind(str, Enum):
    INITIAL = "initial"
    RESET = "reset"
    WORKER_REPLACE = "worker_replace"
    RESET_WITH_WORKER = "reset_with_worker"
    REBUILD = "rebuild"


@dataclass(frozen=True)
class MemoryLimits:
    """Fixed caps for every stateful container modeled by the campaign."""

    max_queue_size: int = 256
    max_queues_per_device: int = 8
    max_total_queues: int = 32
    max_inflight_requests: int = 4096
    max_pending_notifications: int = 1024
    max_pending_completions: int = 4096
    max_scheduled_events: int = 200_000
    max_workers: int = 8
    max_generation_records: int = 64
    max_trace_records: int = 200_000
    descriptor_record_bytes: int = 128
    notification_bytes: int = 160
    completion_bytes: int = 192
    worker_state_bytes: int = 4096
    generation_record_bytes: int = 256
    event_bytes: int = 128
    trace_record_bytes: int = 256
    max_total_bytes: int = 64 * 1024 * 1024

    def validate(self) -> None:
        if self.max_queue_size < 1 or self.max_queue_size > 4096:
            raise ValueError("max_queue_size must be in [1, 4096]")
        if self.max_queues_per_device < 1:
            raise ValueError("max_queues_per_device must be positive")
        if self.max_total_queues < self.max_queues_per_device:
            raise ValueError("max_total_queues must be >= max_queues_per_device")
        for name in (
            "max_inflight_requests",
            "max_pending_notifications",
            "max_pending_completions",
            "max_scheduled_events",
            "max_workers",
            "max_generation_records",
            "max_trace_records",
        ):
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be positive")
        if self.max_total_bytes < 4096:
            raise ValueError("max_total_bytes is too small")


def ring_structural_bytes(queue_size: int) -> int:
    """Wire-sized bytes for descriptor, available and used rings."""

    descriptor = VIRTQ_DESC_SIZE * queue_size
    available = VIRTQ_AVAIL_HEADER_SIZE + VIRTQ_AVAIL_ENTRY_SIZE * queue_size
    used = VIRTQ_USED_HEADER_SIZE + VIRTQ_USED_ELEM_SIZE * queue_size
    return descriptor + available + used


@dataclass(frozen=True)
class Descriptor:
    addr: int
    length: int
    flags: int = 0
    next: int = 0


@dataclass
class UsedElement:
    id: int
    length: int
    generation: int = 0
    worker_id: str = ""


@dataclass(frozen=True)
class RingLayout:
    generation: int
    address: int
    queue_size: int
    layout_sequence: int

    @property
    def structural_bytes(self) -> int:
        return ring_structural_bytes(self.queue_size)


@dataclass
class RingBacking:
    """Reused guest ring memory with a fixed maximum mapped capacity."""

    address: int
    max_queue_size: int
    layout: RingLayout
    descriptors: list[Descriptor | None] = field(default_factory=list)
    available: list[int | None] = field(default_factory=list)
    used: list[UsedElement | None] = field(default_factory=list)
    avail_idx: int = 0
    used_idx: int = 0
    generation_mutations: int = 0

    def __post_init__(self) -> None:
        if len(self.descriptors) != self.max_queue_size:
            self.descriptors = [None] * self.max_queue_size
        if len(self.available) != self.max_queue_size:
            self.available = [None] * self.max_queue_size
        if len(self.used) != self.max_queue_size:
            self.used = [None] * self.max_queue_size

    def reset_layout(self, layout: RingLayout) -> None:
        self.layout = layout
        self.descriptors = [None] * self.max_queue_size
        self.available = [None] * self.max_queue_size
        self.used = [None] * self.max_queue_size
        self.avail_idx = 0
        self.used_idx = 0
        self.generation_mutations += 1

    def push_available(self, head: int) -> int:
        slot = self.avail_idx % self.layout.queue_size
        self.available[slot] = head
        self.avail_idx += 1
        return slot

    def write_used(self, element: UsedElement) -> int:
        slot = self.used_idx % self.layout.queue_size
        self.used[slot] = element
        self.used_idx += 1
        return slot

    def used_since(self, cursor: int) -> list[tuple[int, UsedElement]]:
        result: list[tuple[int, UsedElement]] = []
        for index in range(cursor, self.used_idx):
            slot = index % self.layout.queue_size
            element = self.used[slot]
            if element is not None:
                result.append((index, element))
        return result

    def available_since(self, cursor: int) -> list[tuple[int, int | None]]:
        result: list[tuple[int, int | None]] = []
        for index in range(cursor, self.avail_idx):
            slot = index % self.layout.queue_size
            result.append((index, self.available[slot]))
        return result


@dataclass
class Generation:
    generation_id: int
    device_id: str
    queue_id: str
    kind: TransitionKind
    queue_size: int
    address: int
    worker_id: str
    created_at_ms: float
    layout_sequence: int
    staged: bool = False


@dataclass
class WorkerState:
    worker_id: str
    device_id: str
    generation_id: int
    queue_ids: tuple[str, ...]
    state: WorkerStateName = WorkerStateName.ACTIVE
    in_flight: int = 0
    created_at_ms: float = 0.0
    bytes_used: int = 0


@dataclass
class IoRequest:
    request_id: str
    device_id: str
    queue_id: str
    generation: int
    worker_id: str
    head: int
    payload_bytes: int
    submitted_at_ms: float
    service_ms: float
    sequence: int
    arrival_at_ms: float = 0.0
    status: RequestStatus = RequestStatus.QUEUED
    completion_count: int = 0
    delivery_count: int = 0
    device_completed_at_ms: float | None = None
    delivered_at_ms: float | None = None
    terminal_reason: str = ""


@dataclass
class NotificationEnvelope:
    notification_id: int
    device_id: str
    queue_id: str
    generation: int
    worker_id: str
    scheduled_at_ms: float
    source: str = "guest_kick"


@dataclass
class CompletionEvent:
    completion_id: int
    request_id: str
    device_id: str
    queue_id: str
    generation: int
    worker_id: str
    head: int
    length: int
    scheduled_at_ms: float


@dataclass(frozen=True)
class Violation:
    code: str
    message: str
    at_ms: float
    device_id: str = ""
    queue_id: str = ""
    generation: int | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "atMs": round(self.at_ms, 6),
            "deviceId": self.device_id,
            "queueId": self.queue_id,
            "generation": self.generation,
            "details": self.details,
        }


@dataclass
class TransitionOutcome:
    operation: str
    device_id: str
    started_at_ms: float
    finished_at_ms: float
    committed: bool
    old_generation: int | None
    new_generation: int | None
    old_worker_id: str | None
    new_worker_id: str | None
    queue_sizes: dict[str, int]
    latency_ms: float
    rolled_back: bool = False
    reason: str = ""
    drained_requests: int = 0
    stale_notifications_rejected: int = 0
    stale_completions_rejected: int = 0
    failure_stage: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "operation": self.operation,
            "deviceId": self.device_id,
            "startedAtMs": round(self.started_at_ms, 6),
            "finishedAtMs": round(self.finished_at_ms, 6),
            "committed": self.committed,
            "oldGeneration": self.old_generation,
            "newGeneration": self.new_generation,
            "oldWorkerId": self.old_worker_id,
            "newWorkerId": self.new_worker_id,
            "queueSizes": dict(self.queue_sizes),
            "latencyMs": round(self.latency_ms, 6),
            "rolledBack": self.rolled_back,
            "reason": self.reason,
            "drainedRequests": self.drained_requests,
            "staleNotificationsRejected": self.stale_notifications_rejected,
            "staleCompletionsRejected": self.stale_completions_rejected,
            "failureStage": self.failure_stage,
        }


@dataclass(frozen=True)
class WorkItem:
    sequence: int
    device_id: str
    queue_id: str
    submit_at_ms: float
    payload_bytes: int
    service_ms: float
    read: bool


@dataclass
class CampaignConfig:
    seed: int = 7
    io_count: int = 4096
    affected_queues: int = 4
    unaffected_queues: int = 2
    initial_queue_size: int = 32
    max_queue_size: int = 256
    arrival_interval_ms: float = 0.85
    service_min_ms: float = 0.65
    service_max_ms: float = 2.4
    kick_delay_ms: float = 0.08
    guest_poll_delay_ms: float = 0.06
    transition_count: int = 6
    transition_start_ms: float = 220.0
    transition_spacing_ms: float = 170.0
    stale_delay_ms: float = 18.0
    include_failed_switch: bool = True
    strict_deadline_ms: float = RESET_DEADLINE_MS
    memory_limits: MemoryLimits = field(default_factory=MemoryLimits)

    def validate(self) -> None:
        if self.io_count < 1:
            raise ValueError("io_count must be positive")
        if not 1 <= self.affected_queues <= self.memory_limits.max_queues_per_device:
            raise ValueError("affected_queues exceeds memory limit")
        if not 1 <= self.unaffected_queues <= self.memory_limits.max_queues_per_device:
            raise ValueError("unaffected_queues must be within [1, max_queues_per_device]")
        if self.initial_queue_size > self.memory_limits.max_queue_size:
            raise ValueError("initial_queue_size exceeds max_queue_size")
        if self.transition_count < 0:
            raise ValueError("transition_count must be non-negative")
        self.memory_limits.validate()
