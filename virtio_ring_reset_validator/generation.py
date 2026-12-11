"""Atomic generation and worker-ownership coordination."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .bounded import MemoryBudget
from .errors import ProtocolViolation
from .models import (
    Generation,
    MemoryLimits,
    RingBacking,
    RingLayout,
    TransitionKind,
    WorkerState,
    WorkerStateName,
)
from .rings import DescriptorOwnership, QueueKey


@dataclass
class QueueRuntime:
    key: QueueKey
    ring: RingBacking
    generation: Generation
    worker: WorkerState
    ownership: DescriptorOwnership = field(default_factory=DescriptorOwnership)
    avail_cursor: int = 0
    phase: str = "active"


@dataclass
class TransitionTransaction:
    transaction_id: int
    device_id: str
    operation: TransitionKind
    started_at_ms: float
    candidates: dict[QueueKey, Generation]
    candidate_worker: WorkerState | None
    rebuild_rings: bool
    failure_stage: str = ""
    committed: bool = False
    rolled_back: bool = False


class GenerationCoordinator:
    def __init__(self, budget: MemoryBudget, limits: MemoryLimits) -> None:
        self.budget = budget
        self.limits = limits
        self.queues: dict[QueueKey, QueueRuntime] = {}
        self.workers: dict[str, WorkerState] = {}
        self.next_generation_id = 0
        self.next_layout_sequence = 0
        self.next_worker_sequence = 0
        self.next_transaction_id = 0
        self.active_transactions: dict[int, TransitionTransaction] = {}

    def _generation_id(self) -> int:
        value = self.next_generation_id
        self.next_generation_id += 1
        return value

    def _layout_sequence(self) -> int:
        value = self.next_layout_sequence
        self.next_layout_sequence += 1
        return value

    def initialize_queue(
        self,
        key: QueueKey,
        device_id: str,
        queue_id: str,
        queue_size: int,
        address: int,
        now_ms: float,
    ) -> QueueRuntime:
        generation_id = self._generation_id()
        layout_sequence = self._layout_sequence()
        layout = RingLayout(
            generation=generation_id,
            address=address,
            queue_size=queue_size,
            layout_sequence=layout_sequence,
        )
        ring = RingBacking(
            address=address,
            max_queue_size=self.limits.max_queue_size,
            layout=layout,
        )
        worker = self.create_worker(device_id, generation_id, (queue_id,), now_ms, active=True)
        generation = Generation(
            generation_id=generation_id,
            device_id=device_id,
            queue_id=queue_id,
            kind=TransitionKind.INITIAL,
            queue_size=queue_size,
            address=address,
            worker_id=worker.worker_id,
            created_at_ms=now_ms,
            layout_sequence=layout_sequence,
        )
        runtime = QueueRuntime(key=key, ring=ring, generation=generation, worker=worker)
        self.queues[key] = runtime
        self.budget.reserve(
            "ring_backing",
            count=1,
            size_bytes=ring.max_queue_size * 26 + 8,
            count_limit=self.limits.max_total_queues,
            byte_limit=16 * 1024 * 1024,
        )
        self.budget.reserve(
            "generation",
            count=1,
            size_bytes=self.limits.generation_record_bytes,
            count_limit=self.limits.max_generation_records,
            byte_limit=self.limits.generation_record_bytes * self.limits.max_generation_records,
        )
        return runtime

    def initialize_device(
        self,
        device_id: str,
        queue_specs: list[tuple[str, int, int]],
        now_ms: float,
    ) -> tuple[WorkerState, list[QueueRuntime]]:
        """Initialize all queues of one device behind a single vhost worker."""

        queue_ids = tuple(queue_id for queue_id, _size, _address in queue_specs)
        worker = self.create_worker(
            device_id,
            self.next_generation_id,
            queue_ids,
            now_ms,
            active=True,
        )
        runtimes: list[QueueRuntime] = []
        for queue_id, queue_size, address in queue_specs:
            key = (device_id, queue_id)
            generation_id = self._generation_id()
            layout_sequence = self._layout_sequence()
            layout = RingLayout(
                generation=generation_id,
                address=address,
                queue_size=queue_size,
                layout_sequence=layout_sequence,
            )
            ring = RingBacking(
                address=address,
                max_queue_size=self.limits.max_queue_size,
                layout=layout,
            )
            generation = Generation(
                generation_id=generation_id,
                device_id=device_id,
                queue_id=queue_id,
                kind=TransitionKind.INITIAL,
                queue_size=queue_size,
                address=address,
                worker_id=worker.worker_id,
                created_at_ms=now_ms,
                layout_sequence=layout_sequence,
            )
            runtime = QueueRuntime(
                key=key,
                ring=ring,
                generation=generation,
                worker=worker,
            )
            self.queues[key] = runtime
            self.budget.reserve(
                "ring_backing",
                count=1,
                size_bytes=ring.max_queue_size * 26 + 8,
                count_limit=self.limits.max_total_queues,
                byte_limit=16 * 1024 * 1024,
            )
            self.budget.reserve(
                "generation",
                count=1,
                size_bytes=self.limits.generation_record_bytes,
                count_limit=self.limits.max_generation_records,
                byte_limit=self.limits.generation_record_bytes
                * self.limits.max_generation_records,
            )
            runtimes.append(runtime)
        return worker, runtimes

    def create_worker(
        self,
        device_id: str,
        generation_id: int,
        queue_ids: tuple[str, ...],
        now_ms: float,
        *,
        active: bool,
    ) -> WorkerState:
        self.next_worker_sequence += 1
        worker_id = f"worker-{device_id}-{self.next_worker_sequence}"
        worker = WorkerState(
            worker_id=worker_id,
            device_id=device_id,
            generation_id=generation_id,
            queue_ids=queue_ids,
            state=WorkerStateName.ACTIVE if active else WorkerStateName.STAGED,
            created_at_ms=now_ms,
            bytes_used=self.limits.worker_state_bytes,
        )
        self.budget.reserve(
            "worker",
            count=1,
            size_bytes=self.limits.worker_state_bytes,
            count_limit=self.limits.max_workers,
            byte_limit=self.limits.worker_state_bytes * self.limits.max_workers,
        )
        self.workers[worker_id] = worker
        return worker

    def retire_worker(self, worker_id: str | None) -> None:
        if not worker_id or worker_id not in self.workers:
            return
        worker = self.workers.pop(worker_id)
        worker.state = WorkerStateName.STOPPED
        self.budget.release("worker", count=1, size_bytes=self.limits.worker_state_bytes)

    def begin_transition(
        self,
        device_id: str,
        queue_ids: tuple[str, ...],
        operation: TransitionKind,
        sizes: dict[str, int] | None,
        now_ms: float,
        *,
        replace_worker: bool,
        rebuild_rings: bool,
        failure_stage: str = "",
    ) -> TransitionTransaction:
        self.next_transaction_id += 1
        transaction_id = self.next_transaction_id
        candidates: dict[QueueKey, Generation] = {}
        candidate_worker: WorkerState | None = None

        old_generation_ids: list[int] = []
        for queue_id in queue_ids:
            key = (device_id, queue_id)
            runtime = self.queues[key]
            old_generation_ids.append(runtime.generation.generation_id)
            new_size = (sizes or {}).get(queue_id, runtime.ring.layout.queue_size)
            if new_size < 1 or new_size > self.limits.max_queue_size:
                raise MemoryLimitExceeded(
                    f"new queue size {new_size} for {key} exceeds max {self.limits.max_queue_size}"
                )
            generation_id = self._generation_id()
            layout_sequence = self._layout_sequence()
            worker_id = runtime.worker.worker_id
            if replace_worker:
                if candidate_worker is None:
                    candidate_worker = self.create_worker(
                        device_id,
                        generation_id,
                        queue_ids,
                        now_ms,
                        active=False,
                    )
                worker_id = candidate_worker.worker_id
            candidate = Generation(
                generation_id=generation_id,
                device_id=device_id,
                queue_id=queue_id,
                kind=operation,
                queue_size=new_size,
                address=runtime.ring.address,
                worker_id=worker_id,
                created_at_ms=now_ms,
                layout_sequence=layout_sequence,
                staged=True,
            )
            candidates[key] = candidate
            self.budget.reserve(
                "generation",
                count=1,
                size_bytes=self.limits.generation_record_bytes,
                count_limit=self.limits.max_generation_records + len(self.queues),
                byte_limit=self.limits.generation_record_bytes
                * (self.limits.max_generation_records + len(self.queues)),
            )

        transaction = TransitionTransaction(
            transaction_id=transaction_id,
            device_id=device_id,
            operation=operation,
            started_at_ms=now_ms,
            candidates=candidates,
            candidate_worker=candidate_worker,
            rebuild_rings=rebuild_rings,
            failure_stage=failure_stage,
        )
        self.active_transactions[transaction_id] = transaction
        return transaction

    def commit(self, transaction: TransitionTransaction, now_ms: float) -> None:
        old_workers: set[str] = set()
        for key, candidate in transaction.candidates.items():
            runtime = self.queues[key]
            old_generation = runtime.generation
            if runtime.worker.worker_id != candidate.worker_id:
                old_workers.add(runtime.worker.worker_id)

            if transaction.rebuild_rings:
                runtime.ring.reset_layout(
                    RingLayout(
                        generation=candidate.generation_id,
                        address=candidate.address,
                        queue_size=candidate.queue_size,
                        layout_sequence=candidate.layout_sequence,
                    )
                )
                runtime.avail_cursor = 0
                runtime.ownership = DescriptorOwnership()
            else:
                runtime.ring.layout = RingLayout(
                    generation=candidate.generation_id,
                    address=candidate.address,
                    queue_size=candidate.queue_size,
                    layout_sequence=candidate.layout_sequence,
                )

            runtime.generation = candidate
            candidate.staged = False
            runtime.phase = "active"
            if transaction.candidate_worker is not None:
                runtime.worker = transaction.candidate_worker
                transaction.candidate_worker.state = WorkerStateName.ACTIVE
            self.budget.release(
                "generation", count=1, size_bytes=self.limits.generation_record_bytes
            )

        for worker_id in old_workers:
            self.retire_worker(worker_id)

        transaction.committed = True
        self.active_transactions.pop(transaction.transaction_id, None)

    def rollback(self, transaction: TransitionTransaction) -> None:
        for _key in transaction.candidates:
            self.budget.release(
                "generation", count=1, size_bytes=self.limits.generation_record_bytes
            )
        if transaction.candidate_worker is not None:
            self.retire_worker(transaction.candidate_worker.worker_id)
        for runtime in self.queues.values():
            runtime.phase = "active"
        transaction.rolled_back = True
        self.active_transactions.pop(transaction.transaction_id, None)

    def current_generation(self, key: QueueKey) -> Generation:
        return self.queues[key].generation

    def assert_single_active_generation(self) -> list[dict[str, Any]]:
        report: list[dict[str, Any]] = []
        for key, runtime in sorted(self.queues.items()):
            current = runtime.generation
            worker = self.workers.get(runtime.worker.worker_id)
            if worker is None or worker.state != WorkerStateName.ACTIVE:
                raise ProtocolViolation(
                    f"queue {key} has inactive worker {runtime.worker.worker_id}"
                )
            if current.worker_id != runtime.worker.worker_id:
                raise ProtocolViolation(f"queue {key} generation/worker mismatch")
            if runtime.ring.layout.generation != current.generation_id:
                raise ProtocolViolation(f"queue {key} ring layout generation mismatch")
            report.append(
                {
                    "deviceId": key[0],
                    "queueId": key[1],
                    "generation": current.generation_id,
                    "workerId": current.worker_id,
                    "queueSize": current.queue_size,
                    "phase": runtime.phase,
                    "ownedDescriptors": len(runtime.ownership),
                }
            )
        return report
