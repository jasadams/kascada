# KAS-7 resource accounting

Implementation slice F1. Read with [the reviewed profile](mvp-design-review.md).
The owning partition and operation lifecycle remain later F2–F4 responsibilities;
these primitives introduce no protocol handler, runtime worker or append path.

## Invariants and boundaries

A quota has immutable byte/item maxima and nonblocking atomic counters. Linear
leases refund once, when the actual owner drops them. Ownership transfer moves
leases; immutable shared backing retains its allocation lease until the last
reference, while each reference has additional byte/item credit. Copies and
replacement growth reserve the complete new allocation while the old remains
live. Logical length does not release allocation capacity.

Fixed-size reservation plans preflight limits/aliasing, acquire in supplied order
and refund every acquired dimension if any reservation fails. Partition execution
quota precedes global execution/completion reservations. Before irreversible work,
reserve the entire declared seal/state/publication/reply/drain footprint; there
is no unbounded waiter queue or partial admission result. Schema/registry-derived
footprints are rechecked in L1/L2/L3, as required by KAS-6.

The counters are resource accounting, not mutable partition authority or a global
partition lock. Byte and count CAS operations and different quotas do not form an
atomic snapshot: transient reservations/conservative exhaustion under contention
are allowed. Quiescent counters must equal live leases. Relaxed atomics protect
arithmetic only; thread handoff/publication synchronization belongs to its owning
channel/runtime. No wakeup/fairness or throughput guarantee is claimed here.

Validated factories provide eight memory pools and 22 independent global count
quotas. Callers must include each applicable count in their operation's reservation
plan; byte credit alone does not authorize another connection, task or file handle.
Local limits remain enforced through the partition-first admission primitive and
later owner-specific plans. Configuration rejects overflow, impossible maximum
operations, overcommit and lowering the 48MiB runtime/256MiB kernel-cache allowances.
The interface is typed Rust configuration; no CLI or configuration-file parser is
implemented in this slice.

## Allocations and disk lifetime

Owned buffers have a fixed exact requested allocation layout and initialized
bytes. A small audited std allocator boundary permits reserving that layout before
allocation, handling null and zero-size outcomes explicitly and preserving the
exact deallocation layout. Only safe slices are exposed; sharing consumes mutable
ownership. Failed sharing returns the original buffer. The backing, Arc control
representation and reference handles are charged. Hidden allocator size classes,
RSS, stacks, libraries, rings and kernel/page-cache memory require the separate
measured qualification in F5/A4; logical pool totals do not prove physical RSS.

Every shared holder retires its Arc with `Arc::into_inner`. With no exposed Weak or
raw Arc handles, the final holder frees the control allocation before dropping the
backing and its credit. This ordering was checked against the
[pinned Rust 1.98.0 implementation](https://github.com/rust-lang/rust/blob/1.98.0/library/alloc/src/sync.rs#L1182).
Changing the toolchain reopens that layout/teardown review.

The fixed allocation boundary was chosen over growable Vec-backed buffers because
it reserves the actual requested capacity before allocation and avoids implicit
reallocation. Fixed reservation arrays avoid allocating another queue or plan
during admission. Atomics account shared capacity without introducing a mutex
around mutable partition state; actual state still belongs to one shard owner.

Disk reservations refund automatically only before storage admission. Transition
to retained credit before any submitted operation can create physical bytes.
Retained tokens never refund on Drop, timeout, logical deletion or a failed cleanup.
Only consuming explicit confirmed physical cleanup releases them. An abandoned
token strands capacity conservatively rather than making occupied storage free.
Future storage recovery charges validated existing inventory before new admission;
these in-memory primitives do not persist/rebuild that inventory.

Each disk reservation represents one new physical object and its declared byte
capacity. Existing-file append/growth requires an object-owner ledger in the later
storage slice before that writer is enabled. These primitives do not implement a
segment append path or reserve one object per event. Production configuration
protects 64 emergency object slots and limits ordinary objects to 448, under a
shared total of 512; the generic log-only fixture constructor has no such protected
split. Use `DiskBudgets::from_config` for production policy.

Ordinary categories, emergency publication/recovery reserve and unspendable fixture
headroom are distinct. Ordinary admission cannot take emergency capacity. Disk quota
is an admission ledger, not an assertion of actual free space or fsync durability;
metadata/delayed-allocation errors remain later storage failure cases.

## Evidence

Tests independently cover exact/count/byte/overflow boundaries, every rollback
position, aliases, concurrent live leases, thread moves, shared cancellation-holder
lifetimes, full-peak copies/growth, terminal-plan failure and retained disk cleanup.
They exercise primitives, not real kernel I/O, client compatibility or durable
recovery. Build/lock and review evidence live in [KAS-7 evidence](../evidence/kas-7/README.md).
