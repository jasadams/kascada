# KAS-6 bounded-resource integration review

Date: 2026-10-04 (Australia/Sydney). These are proposed initial implementation
limits and qualification gates, not implemented accounting or measured broker
capacity. Root contracts remain KAS-3 execution, KAS-4 storage and KAS-5 authority.
No durability, client setting or ownership contract is weakened to fit a budget.

## Evidence and gate distinctions

The product fixture has one CPU quota and a 1 GiB broker cgroup cap. Repeat matched
comparison at 768 MiB, the KAS-2/KAS-3 qualified fixture size. A CPU quota is not an
exclusive core. KAS-3 established bounded opaque-frame ownership/drain on two owners
and actual Compio native/polling modes, not a Kafka broker RSS or production load.

Keep existing idle gates: after readiness, at least 30 seconds with mean CPU <=2%
of one core and sampled process RSS <=256 MiB. Idle partitions must not allocate
full batch buffers or run periodic sync timers. Report process RSS, cgroup anonymous,
file/kernel memory, memory events, CPU throttling and live credits separately.
Payload credit totals alone cannot prove the cgroup bound.

The proposed 135/s serial gate implies mean completion below 7.41 ms and exceeds
the measured durable Redpanda serial rate of 36-44/s. Proposed bulk p99 <=500 ms is
below that reference's 696-805 ms trial p99. Keep these as unresolved desired gates,
not estimates that a 1 ms group hold will meet them. Re-evaluate on a quiet matched
fixture with durable semantics intact. Preserve the matched relative-throughput
gate and actual application validation, not just a synthetic producer counter.

The full baseline application restart snapshot failed; a later diagnostic did not
establish stable recovery. This remains an application acceptance blocker requiring
preserved exceptions and diagnosis, not evidence of a broker fault or permission
to change unchanged Flink/producer/query settings.
[Operating envelope](../../design/mvp-operating-envelope.md),
[qualified runtime scope](../../design/runtime-io.md).

## Broker-wide memory proposal

All byte amounts below are MiB. Capacities are shared across the broker, not
allocated eagerly and not multiplied by partitions, owners or connections.

| Pool | Initial global cap | Objects included |
| --- | ---: | --- |
| Ingress/frame retention | 32 | Socket/body allocation, retained multi-partition request backing buffers, parser headers and queued validation input |
| Admitted native work | 64 | Owned batch/command bytes, storage framing/seals, pending/collecting/writing groups and required state/reply staging tied to accepted jobs |
| Validation/expanded scratch | 64 | Decompressed records, scratch, immutable CPU job inputs/results and checksum staging; original encoded backing remains charged elsewhere |
| Fetch and response retention | 48 | Read buffers, response assembly, completed out-of-order responses and slow-reader socket handoff buffers |
| Producer state | 32 | Committed/pending identity maps, five retry ranges, waiter references and ownership/hash-table overhead |
| Coordinator state | 32 | Groups/members/assignments, offsets/metadata/versions, generations/floors, timers and pending offset-command state |
| Catalog/SQL/control | 32 | Live immutable catalog revisions/deltas, pinned bindings, owned SQL command/results, SQL cache and control bookkeeping |
| Checkpoint/index work | 32 | Snapshot copies/staging/serialization, index rebuild buffers, read scratch and queued immutable jobs |
| Runtime/allocator planning reserve | 48 | Code/runtime/rings/stacks/helper bookkeeping and measured allocator slack; this is a planning estimate, not an admission-credit mechanism |
| Total planning envelope | **384** | 336 MiB controlled pools plus 48 MiB estimated baseline/slack |

The 384 MiB figure is not a promised RSS upper bound: allocator capacity, hidden
library copies, stacks, rings and mappings need qualification. Initially require
loaded process RSS <=512 MiB with no growing trend, alongside no OOM at 768 MiB.
This leaves conditional room for page cache/kernel charges, not a guarantee that
Linux uses a fixed cache amount. Test ten-minute sustained load and repeated drain
cycles. Record maxima and fail growth/limit violations even if payload counters fit.
Review this proposed additional RSS gate if exact implementation evidence shows
different overhead; never silently increase byte pools to hide a failed bound.

Where cgroup controls permit, qualify memory.high=640 MiB at memory.max=768 MiB,
and memory.high=896 MiB at memory.max=1 GiB. These are pressure experiments, not
portable default guarantees. Account direct reclaim latency and memory.events.
Do not permanently stop admission based solely on total cgroup memory.current:
clean reclaimable file cache can keep it high after all work drains. Application
leases, live allocation state and actual memory pressure need distinct signals.

## Counts, local shares and compatibility limits

| Dimension | Initial proposed limit / accounting rule |
| --- | --- |
| Connections | 128 globally; accepted sockets, partial-header/body tasks and blocked waiters counted |
| Requests | 256 globally; at most 4 unresolved requests per connection, including completed responses waiting for wire order |
| Encoded Kafka frame | 16 MiB maximum, within the 32 MiB global ingress pool; oversized header rejected before allocation |
| Live topics/partitions | 64 topics, 128 total partitions including protected coordinator buckets; idle owners allocate only bounded metadata |
| Admitted partition work | 32 operations / 4 MiB per partition, additionally subject to the global 64 MiB/count cap; legal larger operations require an explicit reviewed larger cap |
| Native batches | Initial maximum 1 MiB encoded batch; validate pinned clients' 1,000,000-byte batching and actual supported topic limits before advertising acceptance |
| Expanded batch | 16 MiB maximum expanded bytes; 4 validation jobs globally, at most 2 per owner; global 64 MiB scratch still governs all buffers |
| Record/CPU work | At most 65,536 records per batch, explicit aggregate header/string limits; yield/check cancellation at most every 64 KiB or 256 inspected records, whichever comes first |
| File/helper work | At most 16 outstanding jobs globally, at most 8 per owner; the existing one filesystem helper per owner remains explicit; CPU-worker count is separately explicit and bounded |
| Synchronization | 1 in flight per partition, at most 2 per owner; one bounded collecting group behind it, one accounted collection timer per dirty partition |
| Group trigger | KAS-4's 1 ms intentional hold, 256 KiB native bytes or 32 data/command frames; thresholds are not extra allocations or admission allowances |
| Response working buffer | 8 MiB per response, within global 48 MiB; requested Fetch MaxBytes may be larger without forcing that allocation; honor supported progress/oversized-batch exceptions |
| Cached file handles | 256 broker-wide; enforce a 512 total-open-FD qualification budget including sockets, rings, SQL, parents, temporary files and observers |
| Producers | 16,384 partition/producer entries globally, at most 4,096 per partition; bytes/retained-history overhead can exhaust 32 MiB before this count |
| Groups/members | 64 groups, 1,024 members globally, at most 64 per group; subscriptions/assignments have explicit byte limits within coordinator pool |
| Offsets | 65,536 entries globally; supplied metadata up to 4 KiB per entry where supported; 32 MiB coordinator cap can be reached well before entry count with large metadata |
| Internal command | 1 MiB encoded eligible vector including keys/UUIDs/headers; reject impossible atomic vectors before admission, never split a KAS-5 atomic eligible vector silently |
| Catalog views | At most 4 distinct live revisions, at most 4 MiB each; shared allocations charged once, pins counted separately; release full views before long I/O |
| SQL/control | One owned worker/connection, cache <=4 MiB, mmap disabled, at most 8 queued commands and 8 MiB total command/result bytes; reserve view-publication capacity before commit |
| Snapshot/index | At most 2 jobs globally with 32 MiB aggregate retained allocation; serialize/rebuild in bounded chunks, never duplicate an entire unbounded state map |

These are capacity ceilings, not a claim that all supported Kafka requests must
succeed at saturation. Validate every operation can fit its required complete
budget before enqueuing it; an acquire that can never succeed must fail immediately.
Do not reject ordinary clients merely because their advertised fetch ceiling exceeds
our working-buffer cap; define protocol-compliant capped aggregation separately.
Limits must be checked against KAS-1 real requests and pinned library defaults;
if a valid required request cannot fit, explicitly revise its limit before acceptance.

Per-partition quotas precede global execution credit. Connection request-frame
credit is different and precedes allocation of the whole Kafka frame. Retained
multi-partition backing storage counts until its last shared slice is released;
dispatching slices does not make the original frame free. A hot or slow owner can
pin a bounded shared frame, not create unlimited frames/reorder buffers.

Credit charge uses actual retained allocation capacity plus representation overhead,
not just logical payload length. Transferring an owned allocation moves its existing
lease; copying reserves new capacity before copy. Immutable Arc sharing charges one
allocation until the final reference, but every reference/waiter container has its
own overhead/count. Growing a Vec/hash table reserves its larger capacity first;
shrinking logical length does not release allocation credit. Cross-pool transfers
must not momentarily double-spend or leave a period with no owner.

Pool caps apply simultaneously with an aggregate charge. Avoid hold-and-wait
deadlocks: an admitted operation reserves its required framing, terminal bookkeeping,
state/publication staging and bounded reply obligation before becoming irreversible.
Dirty work keeps the resources needed to seal/synchronize/drain even under pressure.
Do not reserve global execution credits while waiting for partition capacity, or
allocate a fresh full snapshot while blocking on an unreserved publication slot.
Shutdown/error processing must retain enough control capacity to resolve jobs.

States/timers also need durable-storage limits. Retained producer/group generation
floors cannot be evicted merely to admit new identities. Until safe reclamation is
implemented, reaching the count/byte/disk cap explicitly rejects new work; it does
not trigger silent identity reuse or grow an unbounded tombstone collection.

## Disk proposal and isolated test budgets

Use a **1 GiB total fixture directory cap** initially, enforced by a runner ledger
and broker logical reservations, with test input bounded before launch. Suggested
sub-budgets: user/internal log bytes 512 MiB; catalog/journal 32 MiB; referenced
checkpoints 128 MiB; indexes 32 MiB; replacement/temporary files 64 MiB; emergency
publication/recovery reserve 128 MiB. Their 896 MiB total leaves 128 MiB for measured
filesystem overhead and conservative accounting. These are a bounded qualification
fixture, not a production one-day retention sizing claim.

Start with a **16 MiB segment soft roll**, only at a committed group boundary.
A legal larger closing group may exceed the soft trigger within separately reserved
space. Count headers/frame/seal overhead, burned reservations, sealed files pending
state publication, hot SQL journals, checkpoint replacements, temp/index files and
identity-scoped garbage. Logical removal is not released disk credit until actual
cleanup is confirmed. Report physical filesystem usage as well as encoded lengths;
compression/sparse files must not disguise reservation mistakes.

Refuse new durable admission when its worst-case encoded/framing/publication
reservation cannot fit remaining space and reserve. Free-space observation is a hint,
not an allocation guarantee; delayed allocation or another host user can still cause
write/sync failure. Independent per-filesystem free reserve and global directory quota
serve different purposes. Do not consume the final recovery reserve to finish a
benchmark. Checkpoint size/replacement allowance must be sufficient for the retained
state of every partition before retention is enabled.

For true ENOSPC/fault tests use an isolated capped 32 MiB filesystem or an injectable
storage backend, at most 24 MiB admitted test writes and explicit filesystem overhead.
A volatile tmpfs fixture can test errors/resources, not stable-storage durability.
Never fill the developer host; main durability tests use qualified persistent storage.
The 100,000 x 1 KiB bulk trial fits the larger fixture after accounting envelopes,
but repeat trials use fresh owned directories rather than accumulate them silently.

## Implementation slices and acceptance gates

1. **Allocation/identity foundation:** implement global/local credits, bounded
   routing/replies and static format/CRC independent fixtures. Prove oversized and
   impossible requests reject before allocation; include real multi-partition frames,
   stale tokens and per-destination/wire ordering. Passing this is no durability claim.
2. **One authoritative durable append:** implement KAS-4 frames/seals, completed-write
   prefix and sync receipts with producer state. Exercise short writes, sync failures,
   unknown outcomes, lost replies and process kills using an independent ACK ledger.
   Keep power-loss evidence distinct; native/poll modes must both reconcile credits.
3. **State/publication/recovery:** implement catalog lifecycle and producer/checkpoint/
   epoch recovery with bounded SQL jobs and snapshot staging. Inject every publication
   fault before enabling roll/retention. Prove no healthy empty fallback and no old-ID
   cleanup reaching replacement data; recovered frontiers remain authoritative.
4. **Coordinator/Fetch slices:** real assigned and managed clients, eligible-vector
   atomicity, generation floors, pending stable reads, backward offsets, byte aggregation,
   pending read leases and bounded group timers. Storage capacity exhaustion cannot
   bypass durable semantics or silently change client settings.
5. **Operating qualification:** idle >=30 s, sustained >=10 min, overload/drain, repeated
   restart with retained-size/partition counts, true bounded ENOSPC, slow readers and
   stalled I/O. At one CPU, both 768 MiB and 1 GiB caps, verify data independently and
   record RSS/cgroup/cache/throttle/timeouts/credit maxima. Preserve every failed run.
6. **Full unchanged pipeline and matched comparison:** three clean independently
   verified repetitions for throughput medians, matched durable Redpanda, actual client
   batch/configuration provenance, real restart/rebalance evidence. Resolve 135/s and
   500 ms desired-gate feasibility explicitly; successful finite lower-level slices do
   not erase the baseline application recovery blocker or count as full MVP acceptance.

Five seconds is the unchanged producer's end-to-end delivery timeout, not permission
to drop kernel-owned buffers or promise syscall cancellation. Expired clients terminate
with explicit outcomes while admitted jobs remain supervised and charged until actual
completion. A physically stuck job can keep its partition/helper unavailable beyond
that time; a watchdog kill is failed drain with recovery required. No performance gate
authorizes weaker synchronization, unbounded retries or a second append path.
