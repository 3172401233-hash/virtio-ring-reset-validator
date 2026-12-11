# Virtio Ring Reset Generation Design

This document describes the reference safety model implemented by
`virtio_ring_reset_validator`. It is a deterministic discrete-event model and
regression oracle, not a replacement for a kernel or vhost implementation. The
same state-machine rules are intended to map directly to a production vhost
reset/worker-replacement path.

## 1. Failure model

The reproduced incident has four cooperating hazards:

1. A device reset or vhost worker replacement advances ownership while an old
   worker still has a late notification callback or queued event.
2. The guest reinitializes `avail` and `used` rings at the same physical/IOVA
   addresses. Address reuse does not imply that ring contents, indices or
   descriptor identities are the same generation.
3. A queue depth change makes old descriptor indices overlap valid new indices
   or fall outside the new ring.
4. Old completion events are still delivered through the shared used-ring
   writer and can match new guest descriptors.

The unsafe `legacy` drill reproduces these effects with fixed deterministic
counters: eight duplicated request views, ten excess completion observations,
eight invisible descriptors, two out-of-range used IDs, seven stale
notifications consumed and twelve stale used writes.

## 2. Core invariant

For every `(device_id, queue_id)`, exactly one queue generation is current at
any event-processing point:

```text
active_generation(q) = (
    monotonic_generation_id,
    ring_layout_generation,
    active_worker_id,
    ring_address,
    queue_size
)
```

A notification or completion may mutate ring cursors, descriptor ownership,
used indices or request state only when all of the following match the current
queue generation:

- event generation;
- worker identity/epoch;
- request generation;
- ring layout generation after a rebuild.

A stale event is counted and traced, but it must not:

- consume a new `avail` entry;
- advance the active device `avail` cursor;
- claim or release a new descriptor head;
- write a new `used` element;
- advance `used.idx`;
- release a new request or budget reservation.

## 3. Generation transition

The coordinator represents a transition as an explicit transaction.

### 3.1 Preparation

`GenerationCoordinator.begin_transition()` creates candidate generations for
all queues in one affected device transaction. For worker replacement it also
stages one new `WorkerState`. Preparation validates:

- positive queue size not exceeding `MemoryLimits.max_queue_size`;
- ring and worker count/byte budgets;
- one candidate worker for a device-wide replacement;
- no active transaction left unresolved.

The old generation remains current until commit. A staging failure raises
`MemoryLimitExceeded` or a validation error and leaves the old ring, worker and
generation untouched.

### 3.2 Fence and drain

After preparation, queue runtimes enter `draining`. New guest submissions are
retried with a bounded delay while the transition is active; descriptor-head
exhaustion uses the same backpressure path.

The engine schedules periodic `drain_check` events. A transition commits only
when every request belonging to the old generation has reached
`DELIVERED`; otherwise it retries until the modeled 500 ms deadline. The
failure campaign injects a `quiesce_timeout` and schedules
`transition_failure` after 80 ms.

This drain rule is deliberately strict for the reference campaign. A production
implementation may instead abort old requests with explicit terminal errors
under the reset contract, but it must still account for every old descriptor
and must not route old completions into the new ring.

### 3.3 Commit

`GenerationCoordinator.commit()` performs the equivalent of an atomic
publish under the vhost queue lock/RCU grace period:

- For reset/rebuild, `RingBacking.reset_layout()` clears descriptor, avail and
  used slots, resets free-running indices and installs the new size/layout at
  the reused address.
- Device `avail_cursor` and `DescriptorOwnership` are reset because the guest
  has rebuilt the ring.
- `GuestDriver.rebuild()` replaces the guest outstanding map and free-head
  allocator for the new generation.
- For worker replacement without ring rebuild, the ring indices and progress
  are preserved. The guest is retagged to the new queue generation while its
  outstanding map and free heads remain.
- The candidate worker becomes active and every replaced old worker is removed
  from the active registry and its memory reservation released.
- Generation budget reservations are released for each committed candidate.

The discrete event loop is single-threaded, so commit is atomic with respect to
event dispatch. In C this maps to holding the queue lock while publishing the
new epoch and using RCU/sequence synchronization for callback paths.

### 3.4 Rollback

`rollback()` discards candidate generations, releases staged worker and
generation budgets, retires the candidate worker if one was created, and sets
all runtimes back to `active`. The previous generation, ring layout, cursors
and worker remain the usable state. The acceptance failure drill asserts one
rollback, two prior commits, zero violations and delivery of all I/O.

## 4. Data-path rules

### 4.1 Guest submission

The guest allocates a head only from its current generation's free-head deque.
Each submission records:

- globally unique request ID and deterministic sequence;
- queue key and generation;
- worker ID expected at submission;
- descriptor head and chain payload size;
- original arrival time and simulated service time.

The descriptor and avail entry are written before the kick event is scheduled.
If no free head exists, the submit event is retried; this models driver
backpressure rather than an out-of-bounds descriptor allocation.

### 4.2 Notification and avail consumption

A kick is an envelope containing the generation and worker captured from the
active queue at submission. `handle_notification()` compares the envelope with
the current runtime before calling `poll_available()`.

The device cursor is a free-running index. Each avail slot is addressed by
`cursor % queue_size`; every head is checked against the current queue size.
A missing slot, out-of-range head or missing guest view produces a violation
and does not create a request.

After a valid head is found, `DescriptorOwnership.claim()` maps the head to a
unique request. A second claim of the same head is a protocol violation.

### 4.3 Completion and used ring

Each accepted request schedules exactly one completion event. The completion
handler revalidates generation and worker before writing a
`UsedElement(id=request.head, length=..., generation=..., worker_id=...)`.

The used ring slot is `used_idx % queue_size`; the element's `id` is still
validated against the queue size during audit. Writing releases descriptor
ownership and decrements worker in-flight state. A guest-poll event then drains
the used entries.

`GuestDriver.consume_used()` maps each used element to the outstanding guest
view for the current generation. Multiple entries with the same head in one
batch increment the same view's delivery count and are reported as duplicate
completions. Unknown used IDs increment `unknown_completions`.

### 4.4 Stale adversarial events

After every successful nominal transition, the campaign injects:

- a late notification carrying the previous generation and old worker ID;
- a late completion for a request from the previous generation.

Safe handling increments stale rejection counters and records a trace event.
The acceptance gates require both counters to be positive in every seed while
the violation list remains empty.

## 5. Memory bounds

`MemoryBudget` enforces both entry counts and explicit modeled bytes for each
category. The campaign uses these fixed caps:

| Category | Count cap | Byte cap | Modeled contents |
| --- | ---: | ---: | --- |
| `ring_backing` | 32 queues | 16 MiB | Descriptor/avail/used wire arrays at maximum queue depth |
| `descriptor_ownership` | 4096 requests | 17,301,504 B | Ownership record plus payload accounting |
| `notification` | 1024 envelopes | 163,840 B | Pending kick/late-notification events |
| `completion` | 4096 events | 786,432 B | Pending completion events |
| `event` | 200,000 heap events | 25,600,000 B | Discrete-event heap records |
| `worker` | 8 workers | 32,768 B | Worker contexts and queue mappings |
| `generation` | 70 reservation slots | 17,920 B | Current and staged generation records |
| `trace` | 200,000 records | 51,200,000 B | Bounded validator trace |
| Total | — | 64 MiB | Aggregate modeled accounting |

Ring wire size is calculated from the virtio layout:

```text
descriptor = 16 * queue_size
avail      = 4 + 2 * queue_size
used       = 4 + 8 * queue_size
total      = 8 + 26 * queue_size
```

The backing array is allocated for `max_queue_size=256` and reused across
smaller generations, matching reused guest ring memory. Current layout size
changes do not allocate unbounded replacement rings.

These are deterministic model bytes and fixed object records, not Python RSS.
They are nevertheless real enforced limits: exceeding a cap raises
`MemoryLimitExceeded`, which the transition transaction converts into rollback
or the submit path converts into backpressure.

## 6. Performance methodology

Each seed runs three relevant campaigns:

1. **Safe performance campaign**: 4,096 affected-device requests across four
   queues, 1,024 unaffected-device requests across two queues, six alternating
   reset/worker-replacement/combined transitions and stale injections.
2. **Baseline campaign**: the same seed, workload timestamps, service-time
   draw and queue topology, with no transitions.
3. **Failure drill**: three transitions with an injected quiesce timeout on the
   third transition to exercise rollback.

Latency is measured from the original workload arrival timestamp to guest used
delivery, so retry/backpressure and transition waiting are included. The report
computes linear-interpolated P50/P99/P999 and throughput as completed requests
divided by the arrival-to-last-delivery span.

The acceptance thresholds are the task contract:

- successful reset/generation completion: `<= 500 ms`;
- affected throughput ratio `safe / baseline >= 0.85`;
- affected P99 ratio `safe / baseline <= 1.10`;
- unaffected throughput ratio `>= 0.99` and P99 ratio `<= 1.02`;
- zero correctness violations;
- all memory peaks below caps;
- identical fingerprints for repeated runs.

The deliberately failed rollback uses an 80 ms modeled quiesce timeout and is
reported separately from normal SLO measurements. It still satisfies the
500 ms deadline and leaves the previous state available.

## 7. Mapping to a real vhost implementation

Recommended production changes are:

1. Add a monotonically increasing `u64 generation` to each `vhost_virtqueue`
   and a worker/epoch ID to the callback context.
2. Bind eventfd/kick callbacks to the worker object and queue generation at
   registration time. A late callback must read the current queue epoch under
   RCU/lock and drop itself if its epoch is retired.
3. Implement reset/replacement as a transaction:
   - validate new `num`, addresses, alignment and memory limits before mutation;
   - remove or mask kick handlers and synchronize worker/RCU;
   - drain owned descriptors or abort them with explicit error completion/reset
     accounting;
   - reset device-side avail/used cursors and ownership only after the guest
     ring setup handshake;
   - publish the new generation and worker pointer atomically;
   - release the old worker only after all callbacks and completion paths have
     passed their quiescent point.
4. Tag completion work with the request generation and worker epoch. The used
   ring write path must recheck the current queue generation and descriptor
   ownership before touching `used->idx` or `used->ring[]`.
5. Treat reused ring addresses as new memory generations. Do not infer
   continuity from identical addresses or numeric head indices.
6. Keep notification, completion, descriptor and worker tables bounded and
   apply backpressure when caps are reached. Count stale events as diagnostics,
   not as I/O progress.
7. Add host-side stress tests that inject delayed eventfd writes and completion
   callbacks across queue-depth changes, plus guest-side tests that verify no
   duplicate completions, no unknown used IDs and no missing requests.

## 8. Model boundaries

The validator does not execute QEMU, Linux KVM, vhost-user, real eventfd
primitives or physical virtio rings. Network and device service times are
deterministic discrete-event abstractions. Its value is a executable
specification and regression oracle for generation ownership, transactional
rollback, exactly-once completion accounting, bounded memory and SLO gates.
Production validation should additionally run the suggested kernel/vhost
stress and performance tests on representative hardware.
