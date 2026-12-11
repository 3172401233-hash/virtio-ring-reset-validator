"""Deterministic discrete-event reference model for safe ring generations."""

from __future__ import annotations

import heapq
import random
from dataclasses import asdict, dataclass, field
from typing import Any

from .bounded import MemoryBudget, percentile, ratio
from .generation import GenerationCoordinator, QueueRuntime
from .metrics import canonical_fingerprint, latency_summary
from .models import (
    CampaignConfig,
    CompletionEvent,
    IoRequest,
    Mode,
    NotificationEnvelope,
    RequestStatus,
    TransitionKind,
    TransitionOutcome,
    UsedElement,
    Violation,
)
from .rings import GuestDriver, QueueKey, queue_key

SimulationConfig = CampaignConfig


@dataclass
class TransitionPlan:
    index: int
    at_ms: float
    operation: TransitionKind
    new_size: int | None
    replace_worker: bool
    rebuild_rings: bool
    failure_stage: str = ""
    failure_latency_ms: float = 80.0
    stale: bool = True


@dataclass
class SimEvent:
    time_ms: float
    sequence: int
    kind: str
    data: dict[str, Any] = field(default_factory=dict)
    budget_category: str = "event"
    budget_bytes: int = 128

    def __lt__(self, other: "SimEvent") -> bool:
        if self.time_ms != other.time_ms:
            return self.time_ms < other.time_ms
        return self.sequence < other.sequence


class Simulation:
    def __init__(self, config: CampaignConfig, mode: Mode | str = Mode.SAFE) -> None:
        config.validate()
        self.config = config
        self.mode = Mode(mode)
        self.seed = config.seed
        self.rng = random.Random(self.seed)
        self.budget = MemoryBudget(config.memory_limits)
        self.coordinator = GenerationCoordinator(self.budget, config.memory_limits)
        self.guest = GuestDriver()
        self.heap: list[SimEvent] = []
        self.event_sequence = 0
        self.now_ms = 0.0
        self.requests: dict[str, IoRequest] = {}
        self.violations: list[Violation] = []
        self.trace: list[dict[str, Any]] = []
        self.trace_dropped = 0
        self.latencies_ms: list[float] = []
        self.transition_outcomes: list[TransitionOutcome] = []
        self.transition_plans: list[TransitionPlan] = []
        self.work_items: list[Any] = []
        self.counters: dict[str, int] = {
            "submitted": 0,
            "delivered": 0,
            "duplicate_completions": 0,
            "unknown_completions": 0,
            "stale_notifications_rejected": 0,
            "stale_completions_rejected": 0,
            "descriptor_bounds_violations": 0,
            "transitions_committed": 0,
            "transitions_rolled_back": 0,
            "trace_records": 0,
        }
        self._next_request_sequence = 0
        self._next_notification_id = 0
        self._next_completion_id = 0
        self._transition_contexts: dict[int, dict[str, Any]] = {}
        self._setup_devices()
        self.transition_plans = self._build_transition_plans()
        self.work_items = self._build_workload()

    def _setup_devices(self) -> None:
        affected_specs = [
            (
                f"vq-{index}",
                self.config.initial_queue_size,
                0x100000 + index * 0x10000,
            )
            for index in range(self.config.affected_queues)
        ]
        self.coordinator.initialize_device("dev-a", affected_specs, 0.0)
        for queue_id, queue_size, _address in affected_specs:
            key = queue_key("dev-a", queue_id)
            initial_generation = self.coordinator.queues[key].generation.generation_id
            self.guest.ensure_queue(key, initial_generation, queue_size)

        unaffected_size = min(16, self.config.memory_limits.max_queue_size)
        unaffected_specs = [
            (
                f"u-vq-{index}",
                unaffected_size,
                0x200000 + index * 0x10000,
            )
            for index in range(self.config.unaffected_queues)
        ]
        self.coordinator.initialize_device("dev-b", unaffected_specs, 0.0)
        for queue_id, queue_size, _address in unaffected_specs:
            key = queue_key("dev-b", queue_id)
            initial_generation = self.coordinator.queues[key].generation.generation_id
            self.guest.ensure_queue(key, initial_generation, queue_size)

    def _build_transition_plans(self) -> list[TransitionPlan]:
        plans: list[TransitionPlan] = []
        size_cycle = [16, 8, 64, 16, 32, 8, 128]
        operations = [
            TransitionKind.RESET,
            TransitionKind.WORKER_REPLACE,
            TransitionKind.RESET_WITH_WORKER,
        ]
        for index in range(self.config.transition_count):
            operation = operations[index % len(operations)]
            rebuild = operation in (TransitionKind.RESET, TransitionKind.RESET_WITH_WORKER)
            replace_worker = operation in (
                TransitionKind.WORKER_REPLACE,
                TransitionKind.RESET_WITH_WORKER,
            )
            failure_stage = ""
            if self.config.include_failed_switch and index == 2 and self.config.transition_count >= 3:
                failure_stage = "quiesce_timeout"
            plans.append(
                TransitionPlan(
                    index=index,
                    at_ms=self.config.transition_start_ms + index * self.config.transition_spacing_ms,
                    operation=operation,
                    new_size=size_cycle[index % len(size_cycle)] if rebuild else None,
                    replace_worker=replace_worker,
                    rebuild_rings=rebuild,
                    failure_stage=failure_stage,
                    stale=not bool(failure_stage),
                )
            )
        return plans

    def _build_workload(self) -> list[Any]:
        from .models import WorkItem

        items: list[WorkItem] = []
        cfg = self.config
        per_queue, remainder = divmod(cfg.io_count, cfg.affected_queues)
        for queue_index in range(cfg.affected_queues):
            queue_id = f"vq-{queue_index}"
            count = per_queue + (1 if queue_index < remainder else 0)
            previous_time = 0.0
            for item_index in range(count):
                candidate = 60.0 + item_index * cfg.arrival_interval_ms
                candidate += self.rng.uniform(0.0, cfg.arrival_interval_ms * 0.35)
                candidate = max(candidate, previous_time + 0.05)
                previous_time = candidate
                payload_choices = (512, 1024, 2048, 4096)
                items.append(
                    WorkItem(
                        sequence=0,
                        device_id="dev-a",
                        queue_id=queue_id,
                        submit_at_ms=round(candidate, 6),
                        payload_bytes=payload_choices[self.rng.randrange(len(payload_choices))],
                        service_ms=round(
                            self.rng.uniform(cfg.service_min_ms, cfg.service_max_ms), 6
                        ),
                        read=self.rng.random() < 0.72,
                    )
                )
        unaffected_count = max(256, cfg.io_count // 4)
        per_unaffected, rem_unaffected = divmod(unaffected_count, cfg.unaffected_queues)
        for queue_index in range(cfg.unaffected_queues):
            queue_id = f"u-vq-{queue_index}"
            count = per_unaffected + (1 if queue_index < rem_unaffected else 0)
            previous_time = 0.0
            for item_index in range(count):
                candidate = 80.0 + item_index * 0.31 + self.rng.uniform(0.0, 0.08)
                candidate = max(candidate, previous_time + 0.03)
                previous_time = candidate
                items.append(
                    WorkItem(
                        sequence=0,
                        device_id="dev-b",
                        queue_id=queue_id,
                        submit_at_ms=round(candidate, 6),
                        payload_bytes=(1024 if self.rng.random() < 0.8 else 4096),
                        service_ms=round(self.rng.uniform(0.55, 1.8), 6),
                        read=True,
                    )
                )
        items.sort(key=lambda item: (item.submit_at_ms, item.device_id, item.queue_id))
        for sequence, item in enumerate(items):
            object.__setattr__(item, "sequence", sequence)
        return items

    def add_event(
        self,
        time_ms: float,
        kind: str,
        data: dict[str, Any] | None = None,
        *,
        budget_category: str = "event",
        budget_bytes: int | None = None,
        count_limit: int | None = None,
        byte_limit: int | None = None,
    ) -> SimEvent:
        self.event_sequence += 1
        size = self.config.memory_limits.event_bytes if budget_bytes is None else budget_bytes
        limits = self.config.memory_limits
        if budget_category == "notification":
            count_limit = limits.max_pending_notifications
            byte_limit = limits.notification_bytes * limits.max_pending_notifications
            size = limits.notification_bytes
        elif budget_category == "completion":
            count_limit = limits.max_pending_completions
            byte_limit = limits.completion_bytes * limits.max_pending_completions
            size = limits.completion_bytes
        elif budget_category == "event":
            count_limit = limits.max_scheduled_events
            byte_limit = limits.event_bytes * limits.max_scheduled_events
            size = limits.event_bytes
        self.budget.reserve(
            budget_category,
            count=1,
            size_bytes=size,
            count_limit=count_limit,
            byte_limit=byte_limit,
        )
        event = SimEvent(
            time_ms=float(time_ms),
            sequence=self.event_sequence,
            kind=kind,
            data=data or {},
            budget_category=budget_category,
            budget_bytes=size,
        )
        heapq.heappush(self.heap, event)
        return event

    def schedule_delay(self, delay_ms: float, kind: str, data: dict[str, Any] | None = None, **kwargs: Any) -> SimEvent:
        return self.add_event(self.now_ms + delay_ms, kind, data, **kwargs)

    def record_trace(self, code: str, **details: Any) -> None:
        record = {"atMs": round(self.now_ms, 6), "code": code, **details}
        if len(self.trace) < self.config.memory_limits.max_trace_records:
            self.trace.append(record)
            self.counters["trace_records"] += 1
            try:
                self.budget.reserve(
                    "trace",
                    count=1,
                    size_bytes=self.config.memory_limits.trace_record_bytes,
                    count_limit=self.config.memory_limits.max_trace_records,
                    byte_limit=self.config.memory_limits.trace_record_bytes
                    * self.config.memory_limits.max_trace_records,
                )
            except Exception:
                self.trace_dropped += 1
        else:
            self.trace_dropped += 1

    def add_violation(
        self,
        code: str,
        message: str,
        *,
        device_id: str = "",
        queue_id: str = "",
        generation: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        violation = Violation(
            code=code,
            message=message,
            at_ms=self.now_ms,
            device_id=device_id,
            queue_id=queue_id,
            generation=generation,
            details=details or {},
        )
        self.violations.append(violation)
        self.record_trace(
            "violation",
            code=code,
            message=message,
            deviceId=device_id,
            queueId=queue_id,
            generation=generation,
        )

    def run(self) -> dict[str, Any]:
        for item in self.work_items:
            self.add_event(item.submit_at_ms, "submit", {"item": item})
        if self.mode != Mode.BASELINE:
            for plan in self.transition_plans:
                self.add_event(plan.at_ms, "transition", {"plan": plan})

        while self.heap:
            event = heapq.heappop(self.heap)
            self.now_ms = event.time_ms
            self.budget.release(event.budget_category, count=1, size_bytes=event.budget_bytes)
            self.dispatch(event)

        report = self.build_report()
        return report

    def dispatch(self, event: SimEvent) -> None:
        kind = event.kind
        data = event.data
        if kind == "submit":
            self.handle_submit(data["item"])
        elif kind == "kick":
            self.handle_notification(data["notification"])
        elif kind == "stale_notification":
            self.handle_notification(data["notification"], stale=True)
        elif kind == "completion":
            self.handle_completion(data["completion"])
        elif kind == "stale_completion":
            self.handle_completion(data["completion"], stale=True)
        elif kind == "guest_poll":
            self.handle_guest_poll(data["key"])
        elif kind == "transition":
            self.start_transition(data["plan"])
        elif kind == "drain_check":
            self.drain_check(data["transaction_id"], data["plan"])
        elif kind == "transition_failure":
            self.fail_transition(data["transaction_id"], data["plan"], data["reason"])
        else:
            raise RuntimeError(f"unknown event kind: {kind}")

    def handle_submit(self, item: Any) -> None:
        key = queue_key(item.device_id, item.queue_id)
        runtime = self.coordinator.queues[key]
        limits = self.config.memory_limits
        guest_state = self.guest.queues[key]
        if runtime.phase != "active":
            self.add_event(self.now_ms + 0.1, "submit", {"item": item})
            return
        if len(guest_state.free_heads) == 0:
            self.add_event(self.now_ms + 0.1, "submit", {"item": item})
            return
        request_id = f"req-{item.sequence:06d}"
        try:
            self.budget.reserve(
                "descriptor_ownership",
                count=1,
                size_bytes=limits.descriptor_record_bytes + item.payload_bytes,
                count_limit=limits.max_inflight_requests,
                byte_limit=(limits.descriptor_record_bytes + 4096) * limits.max_inflight_requests,
            )
        except Exception as exc:
            self.add_violation(
                "memory_limit",
                f"descriptor ownership reservation failed: {exc}",
                device_id=item.device_id,
                queue_id=item.queue_id,
                generation=runtime.generation.generation_id,
            )
            return
        head = self.guest.submit(
            key,
            request_id,
            runtime.generation.generation_id,
            item.payload_bytes,
            self.now_ms,
        )
        runtime.ring.descriptors[head] = self._descriptor_for(item, head)
        runtime.ring.push_available(head)
        request = IoRequest(
            request_id=request_id,
            device_id=item.device_id,
            queue_id=item.queue_id,
            generation=runtime.generation.generation_id,
            worker_id=runtime.worker.worker_id,
            head=head,
            payload_bytes=item.payload_bytes,
            submitted_at_ms=self.now_ms,
            service_ms=item.service_ms,
            sequence=item.sequence,
            arrival_at_ms=item.submit_at_ms,
        )
        self.requests[request_id] = request
        self.counters["submitted"] += 1
        self._next_notification_id += 1
        notification = NotificationEnvelope(
            notification_id=self._next_notification_id,
            device_id=item.device_id,
            queue_id=item.queue_id,
            generation=runtime.generation.generation_id,
            worker_id=runtime.worker.worker_id,
            scheduled_at_ms=self.now_ms + self.config.kick_delay_ms,
            source="guest_kick",
        )
        self.add_event(
            self.now_ms + self.config.kick_delay_ms,
            "kick",
            {"notification": notification},
            budget_category="notification",
        )

    @staticmethod
    def _descriptor_for(item: Any, head: int) -> Any:
        from .models import Descriptor

        return Descriptor(
            addr=0x300000 + item.sequence * 4096 + head * 16,
            length=item.payload_bytes,
            flags=1 if item.read else 2,
            next=0,
        )

    def handle_notification(self, notification: NotificationEnvelope, *, stale: bool = False) -> None:
        key = queue_key(notification.device_id, notification.queue_id)
        runtime = self.coordinator.queues.get(key)
        if runtime is None:
            self.add_violation("unknown_queue", "notification for unknown queue",
                               device_id=notification.device_id, queue_id=notification.queue_id)
            return
        if (
            notification.generation != runtime.generation.generation_id
            or notification.worker_id != runtime.worker.worker_id
        ):
            self.counters["stale_notifications_rejected"] += 1
            self.record_trace(
                "stale_notification_rejected",
                deviceId=notification.device_id,
                queueId=notification.queue_id,
                eventGeneration=notification.generation,
                activeGeneration=runtime.generation.generation_id,
                eventWorker=notification.worker_id,
                activeWorker=runtime.worker.worker_id,
                source=notification.source,
            )
            return
        self.poll_available(runtime)

    def poll_available(self, runtime: QueueRuntime) -> None:
        ring = runtime.ring
        for cursor_index, head in ring.available_since(runtime.avail_cursor):
            runtime.avail_cursor = cursor_index + 1
            if head is None:
                self.add_violation(
                    "avail_entry_missing",
                    f"available slot {cursor_index % ring.layout.queue_size} is empty",
                    device_id=runtime.generation.device_id,
                    queue_id=runtime.generation.queue_id,
                    generation=runtime.generation.generation_id,
                )
                continue
            if head < 0 or head >= ring.layout.queue_size:
                self.counters["descriptor_bounds_violations"] += 1
                self.add_violation(
                    "descriptor_index_out_of_bounds",
                    f"head {head} outside queue size {ring.layout.queue_size}",
                    device_id=runtime.generation.device_id,
                    queue_id=runtime.generation.queue_id,
                    generation=runtime.generation.generation_id,
                    details={"cursorIndex": cursor_index, "head": head},
                )
                continue
            guest_state = self.guest.queues.get(runtime.key)
            view = guest_state.outstanding.get(head) if guest_state else None
            if view is None:
                self.add_violation(
                    "avail_without_guest_request",
                    f"device consumed head {head} without a guest request",
                    device_id=runtime.generation.device_id,
                    queue_id=runtime.generation.queue_id,
                    generation=runtime.generation.generation_id,
                )
                continue
            request = self.requests.get(view.request_id)
            if request is None:
                self.add_violation("missing_request", f"request {view.request_id} is missing")
                continue
            try:
                runtime.ownership.claim(head, request.request_id)
            except Exception as exc:
                self.add_violation(
                    "descriptor_ownership_conflict",
                    str(exc),
                    device_id=request.device_id,
                    queue_id=request.queue_id,
                    generation=request.generation,
                )
                continue
            request.status = RequestStatus.OWNED
            runtime.worker.in_flight += 1
            self._next_completion_id += 1
            completion = CompletionEvent(
                completion_id=self._next_completion_id,
                request_id=request.request_id,
                device_id=request.device_id,
                queue_id=request.queue_id,
                generation=request.generation,
                worker_id=request.worker_id,
                head=request.head,
                length=request.payload_bytes,
                scheduled_at_ms=self.now_ms + request.service_ms,
            )
            self.add_event(
                completion.scheduled_at_ms,
                "completion",
                {"completion": completion},
                budget_category="completion",
            )

    def handle_completion(self, completion: CompletionEvent, *, stale: bool = False) -> None:
        key = queue_key(completion.device_id, completion.queue_id)
        runtime = self.coordinator.queues.get(key)
        request = self.requests.get(completion.request_id)
        if runtime is None or request is None:
            self.add_violation(
                "completion_without_state",
                f"completion {completion.completion_id} has no runtime/request",
                device_id=completion.device_id,
                queue_id=completion.queue_id,
            )
            return
        valid_generation = (
            completion.generation == runtime.generation.generation_id
            and completion.worker_id == runtime.worker.worker_id
            and request.generation == runtime.generation.generation_id
        )
        if not valid_generation:
            self.counters["stale_completions_rejected"] += 1
            self.record_trace(
                "stale_completion_rejected",
                requestId=request.request_id,
                eventGeneration=completion.generation,
                activeGeneration=runtime.generation.generation_id,
                eventWorker=completion.worker_id,
                activeWorker=runtime.worker.worker_id,
                stale=stale,
            )
            return
        if request.completion_count > 0 or request.status.value == "completed":
            self.counters["duplicate_completions"] += 1
            self.add_violation(
                "duplicate_completion",
                f"request {request.request_id} received a second valid completion",
                device_id=request.device_id,
                queue_id=request.queue_id,
                generation=request.generation,
                details={"completionId": completion.completion_id},
            )
        request.completion_count += 1
        request.status = RequestStatus.COMPLETED
        request.device_completed_at_ms = self.now_ms
        runtime.ring.write_used(
            UsedElement(
                id=request.head,
                length=request.payload_bytes,
                generation=request.generation,
                worker_id=request.worker_id,
            )
        )
        runtime.ownership.release(request.head)
        runtime.worker.in_flight = max(0, runtime.worker.in_flight - 1)
        self.add_event(
            self.now_ms + self.config.guest_poll_delay_ms,
            "guest_poll",
            {"key": key},
        )

    def handle_guest_poll(self, key: QueueKey) -> None:
        runtime = self.coordinator.queues[key]
        deliveries = self.guest.consume_used(key, runtime.ring, self.now_ms)
        for delivery in deliveries:
            request = self.requests.get(delivery.request_id)
            if request is None:
                continue
            request.delivery_count = delivery.delivery_count
            if delivery.duplicate:
                self.counters["duplicate_completions"] += 1
                self.add_violation(
                    "guest_duplicate_delivery",
                    f"guest observed {delivery.delivery_count} completions for {request.request_id}",
                    device_id=request.device_id,
                    queue_id=request.queue_id,
                    generation=request.generation,
                )
            if request.status != RequestStatus.DELIVERED:
                request.status = RequestStatus.DELIVERED
                request.delivered_at_ms = self.now_ms
                arrival = request.arrival_at_ms or request.submitted_at_ms
                self.latencies_ms.append(self.now_ms - arrival)
                self.counters["delivered"] += 1
                self.budget.release(
                    "descriptor_ownership",
                    count=1,
                    size_bytes=self.config.memory_limits.descriptor_record_bytes
                    + request.payload_bytes,
                )
        guest_state = self.guest.queues[key]
        if guest_state.unknown_completions:
            self.counters["unknown_completions"] += guest_state.unknown_completions
            self.add_violation(
                "guest_unknown_used",
                f"guest observed {guest_state.unknown_completions} used entries without outstanding requests",
                device_id=key[0],
                queue_id=key[1],
                generation=guest_state.generation,
                details={"count": guest_state.unknown_completions},
            )
            guest_state.unknown_completions = 0
        if guest_state.duplicate_completions:
            self.counters["duplicate_completions"] += guest_state.duplicate_completions
            self.add_violation(
                "guest_duplicate_used",
                f"guest matched duplicate used entries: {guest_state.duplicate_completions}",
                device_id=key[0],
                queue_id=key[1],
                generation=guest_state.generation,
            )
            guest_state.duplicate_completions = 0

    def start_transition(self, plan: TransitionPlan) -> None:
        device_id = "dev-a"
        queue_ids = tuple(queue_id for queue_id in [f"vq-{i}" for i in range(self.config.affected_queues)])
        sizes = {
            queue_id: plan.new_size if plan.new_size is not None else self.coordinator.queues[queue_key(device_id, queue_id)].ring.layout.queue_size
            for queue_id in queue_ids
        }
        old_snapshot: dict[str, dict[str, Any]] = {}
        old_request_ids: list[str] = []
        pending_old_requests = 0
        stale_request_id: str | None = None
        for queue_id in queue_ids:
            key = queue_key(device_id, queue_id)
            runtime = self.coordinator.queues[key]
            old_snapshot[queue_id] = {
                "generation": runtime.generation.generation_id,
                "workerId": runtime.worker.worker_id,
                "size": runtime.ring.layout.queue_size,
            }
            queue_requests = [
                request
                for request in self.requests.values()
                if request.device_id == device_id
                and request.queue_id == queue_id
                and request.generation == runtime.generation.generation_id
            ]
            old_request_ids.extend(request.request_id for request in queue_requests)
            pending_old_requests += sum(
                1 for request in queue_requests if request.status != RequestStatus.DELIVERED
            )
            if stale_request_id is None and queue_requests:
                stale_request_id = queue_requests[-1].request_id
        try:
            transaction = self.coordinator.begin_transition(
                device_id,
                queue_ids,
                plan.operation,
                sizes,
                self.now_ms,
                replace_worker=plan.replace_worker,
                rebuild_rings=plan.rebuild_rings,
                failure_stage=plan.failure_stage,
            )
        except Exception as exc:
            outcome = TransitionOutcome(
                operation=plan.operation.value,
                device_id=device_id,
                started_at_ms=self.now_ms,
                finished_at_ms=self.now_ms,
                committed=False,
                old_generation=old_snapshot[queue_ids[0]]["generation"],
                new_generation=None,
                old_worker_id=old_snapshot[queue_ids[0]]["workerId"],
                new_worker_id=None,
                queue_sizes=sizes,
                latency_ms=0.0,
                rolled_back=True,
                reason=f"staging_failure:{exc}",
                failure_stage="staging",
            )
            self.transition_outcomes.append(outcome)
            self.counters["transitions_rolled_back"] += 1
            self.record_trace("transition_rollback", outcome=outcome.to_dict())
            return

        for key in transaction.candidates:
            self.coordinator.queues[key].phase = "draining"
        self._transition_contexts[transaction.transaction_id] = {
            "plan": plan,
            "oldSnapshot": old_snapshot,
            "oldRequestIds": old_request_ids,
            "drainedRequestCount": pending_old_requests,
            "staleRequestId": stale_request_id,
            "startedAt": self.now_ms,
        }
        self.record_trace(
            "transition_begin",
            transactionId=transaction.transaction_id,
            operation=plan.operation.value,
            atMs=self.now_ms,
            sizes=sizes,
            replaceWorker=plan.replace_worker,
            rebuildRings=plan.rebuild_rings,
            failureStage=plan.failure_stage,
        )
        if plan.failure_stage == "quiesce_timeout":
            self.add_event(
                self.now_ms + plan.failure_latency_ms,
                "transition_failure",
                {"transaction_id": transaction.transaction_id, "plan": plan,
                 "reason": "quiesce_timeout_exceeded"},
            )
        else:
            self.add_event(self.now_ms + 0.25, "drain_check",
                           {"transaction_id": transaction.transaction_id, "plan": plan})

    def drain_check(self, transaction_id: int, plan: TransitionPlan) -> None:
        context = self._transition_contexts.get(transaction_id)
        transaction = self.coordinator.active_transactions.get(transaction_id)
        if context is None or transaction is None:
            return
        old_generations = {
            snapshot["generation"] for snapshot in context["oldSnapshot"].values()
        }
        pending = [
            request
            for request in self.requests.values()
            if request.generation in old_generations
            and request.status != RequestStatus.DELIVERED
        ]
        elapsed = self.now_ms - context["startedAt"]
        if not pending:
            self.commit_transition(transaction_id, plan)
            return
        if elapsed >= self.config.strict_deadline_ms:
            self.fail_transition(transaction_id, plan, "reset_deadline_exceeded")
            return
        self.add_event(self.now_ms + 0.25, "drain_check",
                       {"transaction_id": transaction_id, "plan": plan})

    def commit_transition(self, transaction_id: int, plan: TransitionPlan) -> None:
        context = self._transition_contexts.pop(transaction_id, None)
        transaction = self.coordinator.active_transactions.get(transaction_id)
        if context is None or transaction is None:
            return
        started_at = context["startedAt"]
        old_snapshot = context["oldSnapshot"]
        stale_request_id = context.get("staleRequestId")
        self.coordinator.commit(transaction, self.now_ms)
        if plan.rebuild_rings:
            for key, candidate in transaction.candidates.items():
                self.guest.rebuild(key, candidate.generation_id, candidate.queue_size)
        else:
            for key, candidate in transaction.candidates.items():
                self.guest.retag_generation(key, candidate.generation_id)

        stale_notifications = 0
        stale_completions = 0
        if plan.stale:
            for queue_id, snapshot in old_snapshot.items():
                key = queue_key(transaction.device_id, queue_id)
                notification = NotificationEnvelope(
                    notification_id=self._next_notification_id + 1,
                    device_id=transaction.device_id,
                    queue_id=queue_id,
                    generation=snapshot["generation"],
                    worker_id=snapshot["workerId"],
                    scheduled_at_ms=self.now_ms + self.config.stale_delay_ms,
                    source="late_old_worker_notification",
                )
                self._next_notification_id += 1
                self.add_event(
                    self.now_ms + self.config.stale_delay_ms,
                    "stale_notification",
                    {"notification": notification},
                    budget_category="notification",
                )
            if stale_request_id:
                request = self.requests.get(stale_request_id)
                if request is not None:
                    stale_completion = CompletionEvent(
                        completion_id=self._next_completion_id + 1,
                        request_id=request.request_id,
                        device_id=request.device_id,
                        queue_id=request.queue_id,
                        generation=old_snapshot[request.queue_id]["generation"],
                        worker_id=old_snapshot[request.queue_id]["workerId"],
                        head=request.head,
                        length=request.payload_bytes,
                        scheduled_at_ms=self.now_ms + self.config.stale_delay_ms + 2.0,
                    )
                    self._next_completion_id += 1
                    self.add_event(
                        stale_completion.scheduled_at_ms,
                        "stale_completion",
                        {"completion": stale_completion},
                        budget_category="completion",
                    )

        outcome = TransitionOutcome(
            operation=plan.operation.value,
            device_id=transaction.device_id,
            started_at_ms=started_at,
            finished_at_ms=self.now_ms,
            committed=True,
            old_generation=next(iter(old_snapshot.values()))["generation"],
            new_generation=next(iter(transaction.candidates.values())).generation_id,
            old_worker_id=next(iter(old_snapshot.values()))["workerId"],
            new_worker_id=next(iter(transaction.candidates.values())).worker_id,
            queue_sizes={
                queue_id: transaction.candidates[key].queue_size
                for queue_id, key in ((q, queue_key(transaction.device_id, q)) for q in old_snapshot)
            },
            latency_ms=round(self.now_ms - started_at, 6),
            drained_requests=context.get("drainedRequestCount", 0),
            stale_notifications_rejected=self.counters["stale_notifications_rejected"],
            stale_completions_rejected=self.counters["stale_completions_rejected"],
        )
        self.transition_outcomes.append(outcome)
        self.counters["transitions_committed"] += 1
        self.record_trace("transition_commit", outcome=outcome.to_dict())

    def fail_transition(self, transaction_id: int, plan: TransitionPlan, reason: str) -> None:
        context = self._transition_contexts.pop(transaction_id, None)
        transaction = self.coordinator.active_transactions.get(transaction_id)
        if transaction is None:
            return
        started_at = context["startedAt"] if context else self.now_ms
        old_snapshot = context["oldSnapshot"] if context else {}
        self.coordinator.rollback(transaction)
        outcome = TransitionOutcome(
            operation=plan.operation.value,
            device_id=transaction.device_id,
            started_at_ms=started_at,
            finished_at_ms=self.now_ms,
            committed=False,
            old_generation=next(iter(old_snapshot.values()), {}).get("generation"),
            new_generation=None,
            old_worker_id=next(iter(old_snapshot.values()), {}).get("workerId"),
            new_worker_id=None,
            queue_sizes={q: s["size"] for q, s in old_snapshot.items()},
            latency_ms=round(self.now_ms - started_at, 6),
            rolled_back=True,
            reason=reason,
            failure_stage=plan.failure_stage or "runtime",
        )
        self.transition_outcomes.append(outcome)
        self.counters["transitions_rolled_back"] += 1
        self.record_trace("transition_rollback", outcome=outcome.to_dict())

    def device_metrics(self, device_id: str) -> dict[str, Any]:
        requests = [request for request in self.requests.values() if request.device_id == device_id]
        delivered = [request for request in requests if request.status == RequestStatus.DELIVERED]
        latencies = [
            request.delivered_at_ms - (request.arrival_at_ms or request.submitted_at_ms)
            for request in delivered
            if request.delivered_at_ms is not None
        ]
        if delivered:
            first_submit = min(request.arrival_at_ms or request.submitted_at_ms for request in delivered)
            last_delivered = max(request.delivered_at_ms or 0.0 for request in delivered)
            span_ms = max(0.001, last_delivered - first_submit)
            throughput = len(delivered) / (span_ms / 1000.0)
        else:
            first_submit = 0.0
            last_delivered = 0.0
            span_ms = 0.0
            throughput = 0.0
        return {
            "deviceId": device_id,
            "submitted": len(requests),
            "delivered": len(delivered),
            "spanMs": round(span_ms, 6),
            "throughputOpsPerSecond": round(throughput, 6),
            "latency": latency_summary(latencies),
            "p99Ms": round(percentile(latencies, 99), 6),
            "p50Ms": round(percentile(latencies, 50), 6),
        }

    def audit(self) -> list[Violation]:
        try:
            self.coordinator.assert_single_active_generation()
        except Exception as exc:
            self.add_violation("generation_invariant", str(exc))
        for request in self.requests.values():
            if request.status != RequestStatus.DELIVERED:
                self.add_violation(
                    "request_not_delivered",
                    f"request {request.request_id} ended as {request.status.value}",
                    device_id=request.device_id,
                    queue_id=request.queue_id,
                    generation=request.generation,
                    details={"reason": request.terminal_reason},
                )
            if request.delivery_count != 1:
                self.add_violation(
                    "request_delivery_count",
                    f"request {request.request_id} delivery_count={request.delivery_count}",
                    device_id=request.device_id,
                    queue_id=request.queue_id,
                    generation=request.generation,
                )
        for key, runtime in self.coordinator.queues.items():
            ring = runtime.ring
            size = ring.layout.queue_size
            for slot, head in enumerate(ring.available[:size]):
                if head is not None and (head < 0 or head >= size):
                    self.add_violation(
                        "ring_available_bounds",
                        f"available slot {slot} contains invalid head {head}",
                        device_id=key[0], queue_id=key[1], generation=ring.layout.generation,
                    )
            for slot, element in enumerate(ring.used[:size]):
                if element is not None and (element.id < 0 or element.id >= size):
                    self.add_violation(
                        "ring_used_bounds",
                        f"used slot {slot} contains invalid id {element.id} for size {size}",
                        device_id=key[0], queue_id=key[1], generation=ring.layout.generation,
                    )
        return list(self.violations)

    def build_report(self) -> dict[str, Any]:
        violations = self.audit()
        affected = self.device_metrics("dev-a")
        unaffected = self.device_metrics("dev-b")
        reset_outcomes = [
            outcome for outcome in self.transition_outcomes
            if outcome.operation in (TransitionKind.RESET.value, TransitionKind.RESET_WITH_WORKER.value)
            and outcome.committed
        ]
        reset_latencies = [outcome.latency_ms for outcome in reset_outcomes]
        fingerprint_payload = {
            "mode": self.mode.value,
            "seed": self.seed,
            "ioCount": self.config.io_count,
            "affectedQueues": self.config.affected_queues,
            "queueSize": self.config.initial_queue_size,
            "transitionCount": self.config.transition_count,
            "counters": dict(sorted(self.counters.items())),
            "violationCodes": sorted(violation.code for violation in violations),
            "affected": affected,
            "unaffected": unaffected,
            "resetLatencies": [round(value, 6) for value in reset_latencies],
            "outcomes": [outcome.to_dict() for outcome in self.transition_outcomes],
            "memoryPeaks": {
                name: item.peak_count for name, item in self.budget.categories.items()
            },
            "guest": self.guest.snapshot(),
        }
        return {
            "tool": "virtio-ring-reset-validator",
            "mode": self.mode.value,
            "seed": self.seed,
            "config": asdict(self.config),
            "ok": not violations,
            "violations": [violation.to_dict() for violation in violations],
            "counters": dict(self.counters),
            "affectedDevice": affected,
            "unaffectedDevice": unaffected,
            "latency": latency_summary(self.latencies_ms),
            "resetLatency": latency_summary(reset_latencies),
            "resetDeadlineMs": self.config.strict_deadline_ms,
            "transitionOutcomes": [outcome.to_dict() for outcome in self.transition_outcomes],
            "memory": self.budget.snapshot(),
            "generationState": self.coordinator.assert_single_active_generation() if not violations else [],
            "guestState": self.guest.snapshot(),
            "trace": self.trace,
            "traceDropped": self.trace_dropped,
            "fingerprint": canonical_fingerprint(fingerprint_payload),
        }


def run_simulation(config: CampaignConfig | None = None, mode: Mode | str = Mode.SAFE) -> dict[str, Any]:
    simulation = Simulation(config or CampaignConfig(), mode=mode)
    return simulation.run()
