# KAS-4 batching and durable acknowledgement research

Date: 2026-10-04 (Australia/Sydney). Design recommendations below are proposals,
not measured Kascada broker performance. Read with `docs/design/runtime-io.md`,
`mvp-operating-envelope.md`, `ownership-metadata.md` and the project contracts.
The KAS-3 runtime probe is not a reusable broker append or recovery implementation.

## Separate three batching decisions

1. A Kafka producer collects records into native Kafka batches. The broker accepts
   those batches, retaining compressed bytes where possible; it does not create
   one object or durable write transaction per individual event.
2. A partition owner may coalesce several accepted batches into bounded ordered
   file writes. This changes syscall/layout handling, not offsets or batch identity.
3. A group synchronization covers a known contiguous written prefix and releases
   several durable waiters. It need not mean one syscall for every record or even
   every Kafka batch. Synchronizing different partition files still requires their
   own validated barriers; one fsync is not a cross-file transaction.

Tiering later uploads sealed segments. Producer batching, local write grouping,
group synchronization and remote object sizing remain separate contracts.

## Existing client and evidence constraints

Arcstream source `event-producer/src/main.rs:704-715` leaves normal batching at
client defaults, sets `message.timeout.ms=5000`, and configures backfill with
1,000,000-byte batches, 100 ms linger, LZ4 and a large producer queue. The normal
path awaits delivery of each send. KAS-2's synthetic producer explicitly used
5 ms normal linger, the same 1 MB batch cap and five-second timeout. Source checkout
settings and exact deployed-image defaults must not be conflated; KAS-1 records
the pinned image/client evidence.

Linger is a maximum buffering delay, not mandatory waiting if the producer batch
fills. A serial await-per-message producer generally gives its own broker partition
no second message to group while the first waits for acknowledgement. Other
connections can still contribute concurrent batches. Broker group commit cannot
manufacture serial batching; adding a hold window adds directly to that client's
cycle time. Grouping and scheduling should be measured separately from native
producer record counts.

The corrected KAS-2 reference reports medians of trial percentiles:

| Workload/profile | Verified records/s median | Delivery p99 median, ms |
| --- | ---: | ---: |
| Stock serial | 155.8 | 20.06 |
| Durable serial | 41.1 | 216.07 |
| Stock bulk | 129,980.6 | 107.32 |
| Durable bulk | 21,932.8 | 719.78 |

These are local shared-host, RF=1, one-CPU/768 MiB observations with stated client
batching and durable settings. They do not predict Kascada sync latency. KAS-3's
128-record opaque-frame synchronized experiment is a different workload. Neither
experiment measured a Kascada Kafka group-commit scheduler.

The operating envelope proposes 135/s serial capacity and p99 <=500 ms plus <=2x
the matched durable reference. Both remain desired gates with explicit feasibility
questions: 135 serial sends/s requires mean cycle time below about 7.41 ms; the
durable reference's serial capacity and bulk p99 do not satisfy those desired
gates. A p99 ceiling cannot guarantee a serial average or every delivery deadline.
[Measured envelope](../../design/mvp-operating-envelope.md),
[runtime qualification](../../design/runtime-io.md).

## Suggested initial group-commit parameters

Start implementation qualification with the following bounded, configurable
parameters, keeping durability fixed while comparing 0 ms and 1 ms holds:

| Parameter | Initial proposal | Meaning and reason |
| --- | --- | --- |
| Maximum intentional hold | **1 ms**, with **0 ms** comparison | Small coalescing opportunity while leaving most of the desired serial cycle budget for producer linger, I/O and replies; not a measured optimum |
| Unsynchronized bytes trigger | **256 KiB** per partition | Flush when completed writes reach this amount; a valid larger native batch triggers immediately and is never split/rejected merely to fit this trigger |
| Unsynchronized batch trigger | **32 native batches** per partition | Bounds scheduler/waiter work independently of record counts inside compressed batches |
| Concurrent synchronization | **1 per partition**, **2 per owner** | Initial fairness/concurrency cap, not an optimal throughput claim; the qualified polling helper remains one worker per owner |
| Timer population | At most **1 armed group timer per active dirty partition** | No task/timer per event; catalog/partition count and dirty-set work remain bounded |

These triggers are not admission budgets. KAS-6 must size admitted frame/body,
pending append and completed-response count/byte limits separately. Full groups
must retain credit through I/O and response disposal; a threshold crossing cannot
allow another unlimited group behind it. A 1 MB native batch fits according to
the declared Kafka/configuration limit, not the 256 KiB flush threshold.

Arm the hold deadline once when the oldest unsynchronized accepted work starts
waiting; do not reset it on each append. If the timer fires while writes are
pending, make the oldest completed prefix sync-eligible and synchronize it as soon
as required writes complete. Bytes/count crossing, earliest waiter deadline,
segment roll, owner drain and shutdown also request a barrier. The 1 ms parameter
bounds intentional waiting only: quota throttling, executor delay and storage
latency can exceed it. Record timer lateness and oldest dirty age explicitly.

Schedule eligible partitions round-robin with bounded visits/work per poll. A hot
partition cannot monopolize all owner synchronization slots indefinitely. Once
eligible, a request to synchronize remains eligible despite new arriving work.
Independent files are separate groups; avoid an owner-wide barrier that blocks
unrelated partitions behind one slow file. A shared one-worker polling fallback
can still serialize physical filesystem jobs; qualification must report that
limitation rather than promise isolation from a hung syscall.

Native io_uring and explicit polling use the same owner/receipt contract. Do not
run synchronous fsync/fallocate on the owner or use an implicit unbounded helper
queue. Pin Compio 0.19.2 and report the actual selected driver, helper limit,
submission count and retained bytes; driver selection does not itself prove
resource bounds.

## Prefix receipts, failure and cancellation

Before submitting synchronization, establish a completed-write target and bind
the receipt to PartitionId, LocalOwnerToken, segment/file generation and the target
offset. Await required write completions before that target barrier. On success
advance only the covered contiguous durable prefix; concurrent later writes do
not justify advancing to the newest tail simply because fsync returned. Segment
creation/roll requires the containing-directory/identity publication barriers
specified by the storage design. Offset/producer/group state and visible commitment
must be covered consistently; a data-file sync cannot fabricate durable metadata.

One group can release many eligible successful waiters, retaining each request's
correlation and ordered response position. Requests with no response still require
bounded internal completion handling. Initial successful acknowledgement-bearing
Produce policies must use the declared stable-storage boundary; batching never
waives it. Replication quorum and stable-storage policies remain distinct when
replication is introduced.

A write/sync error does not advance the covered frontier or acknowledge affected
waiters successfully. Stop new mutation admission to the affected partition and
resolve/fence queued operations; uncertain physical prefixes are recovered under
KAS-4 rather than blindly truncated, retried or treated as healthy. Preserve
earlier successfully durable prefixes. Retry policy cannot infer that failed sync
means no bytes reached storage. Generic router retries only use proven no-admission
outcomes; Kafka producer state governs uncertain accepted retry semantics.

Client timeout/disconnect abandons response interest, not accepted work. Keep the
native submitted future or immutable offload job and its byte/count leases until
actual terminal completion. Free its reply slot after disposal, not its kernel-owned
buffer on timeout. Deadline handling must not start unbounded retries, cancel a
shared group because one waiter leaves, or leave a pending group with no supervisor.
Native and helper operations may outlive five seconds; quarantine admission and
report a failed bounded shutdown if a watchdog kills the process, rather than claim
the syscall was canceled. Recovery must handle that uncertain tail.

## Five-second timeout interpretation

The unchanged producer timeout includes its own queueing/batching, network,
broker work and retries. The broker does not know how much of those five seconds
has already elapsed. Kafka Produce TimeoutMs and local connection/operation
deadlines are related but distinct; do not grant every admitted operation five
additional seconds or promise successful delivery within that time under arbitrary
storage stalls. Expiring a client waiter never permits an early durable success.

At p99 500 ms there is nominal headroom relative to 5000 ms, not a guarantee of
remaining 4500 ms for every message. Track delivery failures/maxima, admission wait,
intentional group hold, timer lateness, append completion, sync completion and
ordered-response wait independently. Test serial and bulk with unchanged client
settings, slow readers, lost replies, sync errors and quota throttling. Compare
0/1 ms holds, thresholds and concurrency only with independent readback and
identical durability; retain failures rather than discarding them from claims.

## Redpanda source comparison

Pinned executable reference: Redpanda **v24.3.7**, source commit
`58938b05ee4c3016e917c0b008e2126c941be111`; local HEAD is currently
`3cfce474a872090e7c74d14181885f5838c54cf2`. Historical source was read with
`git show`, without changing HEAD or reference files.

The versioned Produce handler maps acks=-1 to quorum_ack, 1 to leader_ack and
0 to no_ack. This does not mean Kafka acks=all universally fsyncs each event.
Its disk_append explicitly disables per-write fsync for later batching.
Its flush_log captures dirty_offset before awaiting log flush, then checks
truncation/offset state before advancing the flushed frontier. This is concrete
support for grouping and conservative receipts, not a performance comparison.
[Produce ack mapping](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/v/kafka/server/handlers/produce.cc#L100),
[batched disk append](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/v/raft/consensus.cc#L2823),
[flush prefix](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/v/raft/consensus.cc#L2747).

For quorum acknowledgements, that source distinguishes force_flush or disabled
write caching from caching-enabled operation. KAS-2's durable profile explicitly
disabled unsafe fsync bypass and both default/topic write caching. Stock dev-container
enabled unsafe bypass and caching; it is not the matched stable-storage comparator.
No Redpanda universal/default sync-delay figure is inferred here.
[Quorum flush selection](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/v/raft/consensus.cc#L870),
[actual profiles](../../design/mvp-operating-envelope.md).
