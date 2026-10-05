# KAS-16 preaccepted readonly append I/O

The canonical collecting slot preaccepts its exact immutable admission scope,
file identity/root, file lifetime, helper waiter, task/terminal controls and bounded
ready slot before admitting its first frame. It grows one retained-byte execution
lease before each complete frame/command/seal extent. `reserve_extent` stages a
donor with a mutable borrow; Drop refunds that never-attempted donor without
changing the current extent, and commit merges held credit without admission.
This composes with CPU/effect/disk staging before any membership mutation.
Binding a completed CPU image
checks the exact scope, start and reserved extent without new admission; refusal
returns both inputs unchanged. This permit supplies physical execution resources,
never producer effects, commit authority or a Kafka acknowledgement.

Preflight launches the fully charged parked task and allocates its bounded Ready
cell before collection. That task waits outside the physical FIFO until execute
moves the completed group and exact binding into its precharged cell and wakes it.
Execute allocates no task/control representation and acquires no new credit.
Dropping an unbound builder wakes cancellation; the never-attempted job retires
through the real tracked task lifetime. Ready publication does not manufacture a
successful receipt. Scope/root/file bindings are checked again after FIFO entry;
a retired binding returns the whole image with zero completed bytes and an explicit
Binding failure stage. This failure grants no physical disk refund.

An immutable write-only IoBuf retains the entire FramedGroup while visiting each
positioned piece and remaining suffix. The existing authoritative transfer cursor
is generalized for owned mutable read/write buffers and immutable write-only
buffers. Positive short writes advance only their completed prefix. Bounded raw
EINTR continuation and opaque never-dispatched helper retry remain identical;
actual fdatasync errors are terminal. The seal is the last piece and fdatasync
uses the same captured FileCore after all pieces complete. Terminal output retains
the exact group, completed prefix, identity and failing stage for owner fencing.

All IoAdapter sync/publication/reconciliation/append paths share one startup-owned
sync-capacity pool, with global and local SyncJobs credits preclaimed once. A ready
job acquires active occupancy only after entering the existing bounded FIFO physical
lane, then returns that occupancy on actual retirement. A collecting group owns no
active sync lane. Catalog and append jobs use the same pool/queue, avoiding a
private append reservation starving metadata sync. Budget snapshots show retained
capacity; separate sync_capacity/sync_active gauges show the scheduling boundary.

The existing adapter serializes complete physical jobs, so current peak active
occupancy is one, within the configured ceiling of two. This is an explicit F5
physical serialization limit, not parallel syscall or independent-media evidence.
The canonical driver separately enforces one in-flight group per partition.
Startup-capacity pressure refuses adapter construction before file mutation;
per-group ready-slot/helper/task/extent pressure refuses before collection mutation.
No fallible resource-handle clones occur at bind/execute. Existing bounded inline
SharedFd opcode aliases remain permitted inside charged syscall/future layouts.

Receipt cancellation detaches interest without cancelling accepted writes or sync.
Resources and immutable source views survive through actual task/descriptor joins.
The driver's exclusively owned receipt can use `poll_owned` without storing a
self-referential Wait future; it shares the same terminal polling helper as Wait,
rejects an active Wait and consumes each terminal outcome once.
This prerequisite does not activate a canonical append writer or establish durable
recovery, power-loss behaviour or client compatibility.
