# KAS-9: bounded transport and owner dispatch

This is the F3 transport/routing foundation, not a Kafka API implementation or a
storage durability claim. Kafka decoding and storage adapters remain subsequent
slices. The existing ownership, resource and completion contracts apply.

The connection owns frame admission, request ordinals and wire response order.
Its request credit is acquired before reading the length prefix; the validated
body length receives an ingress byte lease before allocation. Partial reads,
shared frame backing and completed replies waiting behind earlier requests retain
their leases. Socket descriptor credit precedes accept. Response storage is
reserved before dispatch, rather than after irreversible work.

A connection-wide dispatch barrier settles every destination of ordinal N by
queueing it or recording an explicit rejection before ordinal N+1 can dispatch.
This deliberately allows head-of-line delay during dispatch. It is smaller and
more easily audited than per-partition connection sequencers and waiter tables.
It does not serialize execution on independent partitions: owners launch accepted
operations independently, and completion order can differ from wire order.

Compact bindings carry stable cluster/topic/partition identity and separate
configuration, assignment and leader versions. The owning shard validates them
before admission. Runtime ownership tokens fence local process assignments; they
are not durable broker incarnations or distributed leadership authority. Future
catalog activation and replication must supply those separate boundaries.

Owner mailboxes are bounded transfer queues, not shared mutable partition state.
Only the destination owner holds the partition budget and prepares its operation.
Partition credits precede broker-wide execution credits. Full queues or budgets
produce explicit no-admission outcomes without retaining global execution credit
while waiting. No automatic retry is provided; only a proven no-admission result
can justify retry by a later caller.

Disconnect or deadline before acceptance can reject the operation without side
effects. After acceptance, loss of response interest cannot cancel commit work.
Tracked owner tasks retain operation, shared backing and terminal credits until
completion. Unknown outcomes remain distinct from no-admission. No-response
requests occupy ordered slots until all destinations terminate; an error closes
the connection instead of inventing a response.

Socket I/O futures and their stable buffers remain owned by the session across
caller cancellation. Timeout shuts down both socket directions and observes the
actual I/O terminal result before releasing memory. A cleanup task permit is
reserved before session I/O, so destruction can launch an already funded drain
obligation even after runtime admission closes. Task handles remain supervised;
cleanup does not detach an unreserved task. The same permit mechanism lets owner
routing reserve execution before creating an accepted operation.

Evidence must cover fragmented frames and deadlines, actual socket pressure,
canceled read/write/abort futures, ordinal dispatch and wire ordering, full
mailboxes, stale bindings, multi-owner fan-out, before/after-acceptance cancellation,
no-response errors, independent count/byte accounting and bounded waiter slots.
Fixtures exercise these foundations without advertising successful Kafka APIs.
Full runtime pressure qualification remains KAS-11, following the KAS-10 owned
I/O and CPU adapters.

## Review decisions

The routing aggregate owns its request ticket and one complete shared frame.
Destinations retain charged aggregate references and ranges. The ticket cannot
return to the connection for completion until every destination is terminal.
Cancellation invalidates response interest, while the ticket's independent credit
leaf keeps Requests and completion representation charged after slots close.
Duplicate destinations are rejected before dispatch; future codecs must construct
one operation per destination rather than creating ambiguous duplicate appends.

The aggregate has exactly one reusable, race-safe completion waiter. Registration,
outcome inspection and completion share a small control critical section, with
wakes outside it. Mailboxes and reply/result bookkeeping likewise use bounded
transfer/control mutexes. They never protect partition state or contain I/O,
awaits or handler callbacks. Sender contention yields explicit no-admission.
Receiver/control locking is not wait-free and carries no hard scheduling-latency
guarantee under thread descheduling; runtime pressure qualification remains F5.
A custom lock-free queue or spin/wake retry loop would add risk without changing
the partition ownership boundary and was rejected for this slice.

Dynamic quota counters own their backing allocation leases through the last
handle or operation lease. Retaining the allocation lease only in the inventory
would refund bytes early when accepted work outlived the inventory. Immutable
partition quota/count scopes likewise remain owned by accepted operations. Fixed
array/mailbox factories derive caps from the shard's authoritative configuration;
they cannot quietly create a second set of global budgets.

Socket shutdown bypasses the saturated polling file-helper queue. Socket close
uses the same immediate control path only without positive SO_LINGER; sessions
exclude that blocking option. See the [patch rationale](../evidence/kas-9/socket-control-patch.md).

Completed task handles retain their terminal representation and task credits until
`ShardContext::reap` or supervisor drain. A serving loop must reap completed tasks
before sustained new admission; `process_one` does not own the owner's full task
inventory. Forgetting that step produces explicit pressure refusal, not unbounded
queues. This raw foundation supplies these lifecycle primitives; it does not yet
supply a Kafka serving loop.
