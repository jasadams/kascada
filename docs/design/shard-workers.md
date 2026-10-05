# KAS-8 supervised shard workers

F2 builds on [F1 accounting](resource-accounting.md) and the
[runtime decision](runtime-io.md). Runtime readiness means that every configured
owner verified its executor driver and placement. Catalog recovery, partition
Serving, Kafka ingress and durable acknowledgements remain separate later gates.

## Ownership and lifecycle

Each owner has one named dedicated thread and a Compio local executor. A Send
factory crosses the thread boundary and creates its potentially non-Send future
on that owner; `ShardContext` uses Rc for local task state. Its opaque token binds
a particular runtime instance and owner. This is process-local fencing, not the
durable BrokerIncarnation, partition identity or Kafka leader epoch from KAS-5.
F3/L3 add those identities at their actual routing/catalog boundaries.

Startup verifies driver and optional affinity on every owner, then releases one
bounded lifecycle barrier. A failed partial startup releases and joins successful
siblings before returning. Configured native-to-polling restart retries the entire
cold startup after all previous owners/helpers are terminal. It never retries a
started operation or replaces an owner after readiness. Factory/task failure after
the readiness barrier closes admission and records foundation failure.

The supervisor owns all thread handles. Shutdown closes admission, wakes bounded
stop waiters, lets the owner root end cooperatively, drains every accepted local
task and joins helpers/owners. Local future polling and destruction panics become
failures without short-circuiting sibling drain. A deadline returns an error while
the supervisor retains its handles; Drop closes and joins. A stuck future/syscall
can therefore prevent Drop from returning. There is no safe detach/replacement or
false successful drain in that case; operational escalation is process failure.
An unrecoverable proactor panic marks the foundation Failed; Compio can cancel
executor tasks while unwinding. That is not a graceful drain receipt. F4 must keep
submitted-job obligations independent of waiter/task cancellation and qualify
actual I/O failure paths before a storage operation is supported.

## Bounds and placement

Validated worker options select driver, startup restart policy, CPU sharing and
optional per-owner affinity. Native with fail-on-startup is the default. CPU quota
discovery walks the visible cgroup v2 ancestry and keeps rational quota/period
values. The conservative policy permits at most the allowed CPU count and floored
visible bandwidth, with one worker permitted under fractional quota. Two owners
under one CPU require explicit sharing. Quotas apply to helpers too; this policy
does not reserve bandwidth or discover namespace-hidden ancestors. Placement and
quotas are startup snapshots and can change externally.

Each owner applies/readbacks affinity itself. Compio's affinity builder alone
cannot provide the required startup error because it can ignore invalid entries.
Idle executors park; stop notification uses registered runtime/task wakers rather
than a polling heartbeat. Stop waiter slots and tracked task handles have fixed
startup capacity. Admission uses local quota first, then global memory and task
counts, followed by a final readiness check before submission. That final check
linearizes acceptance; tasks accepted before close remain drain obligations.
The final gate is an atomic read; the supervisor mutex stays off task admission.
The foundation owns one set of memory/count pools and exposes those same instances
to owner contexts and later routing. F3 must reuse them instead of constructing
another set that multiplies the broker-wide ceilings.

Local task credit includes the future representation and the declared terminal
allowance. Finished handles retain credit until reaped. Root future representation
and factory representation must fit the terminal allowance before construction;
their fixed footprint and
preallocated control/handle tables belong to the runtime planning reserve. Heap
state/buffers inside application futures must use F1 leases. These are declared
accounting envelopes, not allocator/RSS proof. F3/F4 qualify actual supported
operation footprints, CPU work and I/O ownership; arbitrary ambient Compio spawning
or blocking calls bypassing the tracked API are not a supported broker path.

## Dependency correction

Pinned Compio driver 0.12.5 lacks a helper join interface and yields in an
owner-side loop when blocking dispatch is full. A focused vendored patch preserves
the exact version, prestarts a bounded helper pool, stores/joins every handle and
uses bounded nonblocking dispatch. For one helper, at most one job runs and one
queues. Full/closed dispatch completes its original owned operation with an error
without running the syscall or retrying it. Future F4 admission must account these
physical helper slots separately from outstanding application jobs.

Compio's convenience `spawn_blocking` wrapper discards the underlying operation
error and can surface a JoinError for refused work. F4 must use checked owned
submission rather than treating that wrapper as a fallible I/O adapter. Refusal
never authorizes an automatic retry of an operation with an uncertain outcome.

The supervisor retains a pool clone through explicit close/join. Calling join from
the pool's own helper is rejected; dropping its final owner on that helper is
prohibited and fails the process rather than detaching a live worker. Ordinary
helper job panics are recorded, accepted queued work drains and join reports error.
See [patch provenance and qualification](../evidence/kas-8/helper-patch.md).

Prestarted helpers were chosen over spawning during owner dispatch to keep thread
creation/rendezvous off the executor. This adds one idle file helper per owner.
CPU worker count is validated and capped to one; a CPU job executor is implemented
and qualified in F4, so F2 creates no unused CPU thread. The executor's own task
handles are kept locally and awaited because dropping a live Compio JoinHandle
cancels it. Unbounded control channels and automatic live-worker restart were
rejected because they lose resource bounds or permit overlapping authority.

## Evidence scope

Independent tests and container qualification must cover fixed local ownership,
stale tokens, partial startup, all-owner driver checks, panic/failure, bounded task
and stop admission, deadline retention, helper pressure/joining, idle and explicit
quota/affinity behavior. Actual I/O opcode/durability/cancellation qualification
remains F4 and storage slices; this slice is an execution foundation.
