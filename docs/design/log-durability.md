# Native Kafka log, durable batching and recovery

Issue: [KAS-4](https://trakkt.app/issues/KAS-4). Status: independently reviewed design, completed 2026-10-04.
This is a storage contract and implementation test specification, not an implemented
broker or measured durability/latency claim. Full Kafka compatibility is future work.
Read [MVP compatibility](mvp-compatibility.md), [the operating envelope](mvp-operating-envelope.md),
[runtime/I/O](runtime-io.md) and [metadata/ownership](ownership-metadata.md) together.

## Invariants, ownership and failure model

The partition owner is the only authority that admits work, assigns offsets,
validates producer sequencing, appends, commits and publishes visibility. Storage
performs immutable owned I/O jobs and returns identity/token-bound results; listeners,
coordinators and future replicas cannot open another append path. Internal coordinator
commands use this same engine. No global partition lock, remote storage or speculative
consensus framework is introduced. Local handoff drains accepted jobs before moving
mutable ownership, including abandoned waiters and jobs already submitted to a helper.

A durable success protects the exact native batch and the producer/group state needed
to interpret it. A complete write, page-cache residency, index update or successful
socket write is insufficient. Previously acknowledged data may be removed only by
explicit retention or administrative deletion. An unacknowledged outcome is unknown,
not evidence that no append occurred; recovery can adopt a fully valid commit group
whose reply/synchronization completion was lost.

The initial durable policy assumes qualified local Linux filesystems and devices:
successful file synchronization persists the specified data and required length;
successful directory synchronization persists publication; later appends do not damage
a previously synchronized prefix. No lying device flush/cache, filesystem bug, disk
loss, arbitrary later bit rot, malicious alteration or live copied-root operation is
covered by a single-copy survival guarantee. Checksums detect many errors; they are
not repairs, cryptographic authenticity or proof that fsync completed. A detectable
corrupt committed prefix becomes offline, never silently truncated to appear healthy.
Qualify buffered append behavior on the exact kernel/filesystem/device stack before
claiming power-loss durability; partial-sector overwrite of a prior durable prefix
is a particular qualification case. If the stack cannot preserve that prefix, use a
reviewed aligned/immutable extent strategy before claiming the guarantee.

Process SIGKILL tests exercise recovery and lost callbacks, but leave the kernel cache
alive. VM hard-reset/storage fault tests and a persistence model are separate evidence.
Until those qualifications pass, publish process-crash evidence and the conditional
stable-storage contract separately. One node cannot survive loss of its only disk.

## Native batch contract

Support the KAS-1 Produce v7 magic-2, nontransactional none/LZ4 scope. A decoded
Produce partition contains exactly one record batch, as in the pinned Kafka path;
reject extra/trailing batches for that partition before admission. Group commit can
combine many separately admitted batches without changing their Kafka boundaries.
Transactional IDs, transactional/control batches, unsupported codecs/attribute bits
and unsupported timestamp modes are rejected honestly before append. Internal
coordinator records are ordinary nontransactional Kafka records in a protected topic,
not client-supplied Kafka control batches.

Validation uses overflow-checked lengths and separately bounded compressed/expanded
bytes, record count, headers, nesting and CPU work. Validate the entire batch and
record structure, magic, CRC32C, timestamps, offset deltas/count, producer ID/epoch/
sequence combinations and partition size/configuration limits. Original uncompressed
record offsets must be consecutive within this un-compacted scope; zero-record batches, nonzero client baseOffset
and invalid counts are rejected. Strict rejection of malformed inner deltas is the
published scope policy, rather than all legacy Kafka input-repair behavior. Do not trust CRC alone to validate a compressed
stream. Decompress/inspect with bounded immutable offload or cooperative work, then
retain the original compressed payload; do not recompress or convert records to a
per-event storage model. No partially validated batch enters the append queue. Frame/group checksumming,
snapshot serialization/SHA256 and committed coordinator-vector application also use
explicit bounded cooperative chunks or immutable offload. Local authoritative
publication remains atomic to readers: yielding while applying a vector cannot expose
a partial committed cache; reserve a bounded staging/delta before admission.
Undecodable request framing prevents dispatch; a decoded invalid partition gets its
own error and other valid partitions can proceed, per KAS-5.

Magic-2 integers are Kafka big endian. Its 61-byte fixed header precedes records:
baseOffset at 0, batchLength at 8, partitionLeaderEpoch at 12, magic at 16, CRC at 17,
attributes at 21, lastOffsetDelta at 23, baseTimestamp at 27, maxTimestamp at 35,
producerId at 43, producerEpoch at 51, baseSequence at 53, recordsCount at 57.
CRC32C covers byte 21 through batch end. Offset, length and leader epoch are outside
that CRC; the storage frame additionally protects every stored header byte.

The leader assigns baseOffset and partitionLeaderEpoch once. In supported CreateTime
mode, preserve record timestamps, keys/values/nulls/headers and compressed record bytes.
Validate/reconcile maxTimestamp as required by the pinned validator; changing a
CRC-covered header requires recomputing CRC32C over the retained payload. Do not
rewrite producer ID/epoch/sequence, deltas, compression or transactional attributes.
Future LogAppendTime must be an explicitly supported, tested slice: sample once,
change the declared header fields/CRC, replay assigned values on followers, and
preserve the compressed records. Fetch returns native batch bytes without the storage
envelope, including the containing batch when seeking inside it; clients skip offsets
before their requested position. No claim of reading Kafka/Redpanda disk directories.

## Offsets, byte positions and states

All offset frontiers are exclusive Kafka record offsets, not file positions.

| Symbol | Meaning |
| --- | --- |
| L | Durable logical log-start offset; retention may advance it |
| A | Next assigned/appended offset, including speculative admitted batches |
| D | Locally synchronized recoverable frontier known in this process |
| C / HW | Committed/readable high watermark; initial durable single node advances only after synchronization |
| LSO | Last stable offset; equals C in this supported nontransactional scope |

`L <= C <= D <= A`; initial durable local publication makes `C = D` at each completed
commit group. Native batches consume `lastOffsetDelta + 1` offsets. Partition-local
metadata frames consume no Kafka offsets. Internal coordinator batches consume offsets
in their own internal partition, never in a user partition. Fetch/ListOffsets/latest
use C, not A; no speculative data leaks via index, timestamp lookup or Fetch sessions.
A whole eligible group command vector is one internal record/batch, hence one atomic
recoverable command; a storage group can commit several such commands independently.

Committed offsets never decrease or get reassigned. Discarded, never-visible,
uncommitted tails may reuse speculative offsets after recovery/future reconciliation;
this does not authorize losing an acknowledged prefix. Record offsets and byte positions
are separately checked for overflow. Exhaustion fails explicitly, with no wrapping.
A retained empty partition retains its tail and producer/epoch state; retention never
resets the next offset to zero. Future replication may have D ahead of C; transactions
may have LSO below C. Those policies extend this append/commit path rather than add one.

States are validated → admitted/assigned → ordered written → seal written → synchronized
→ committed state applied → visible/reply eligible → terminal leases released. Keep
bounded speculative producer state separate from committed state until the group
commits. A sync callback cannot publish under the wrong partition/token/epoch. Future
leadership must revalidate commit authority after await, beyond admission-time checks.

## Storage v1 and authoritative publication

Choose a small Kascada storage envelope around unchanged native Kafka batches, with
**co-located group commit seals**. One segment synchronization covers many batches and
their seal. It avoids a second per-group synchronization of a separate authoritative
frontier file. It requires parsing/stripping frames during fetch, which is a deliberate
cost; vectored reads/copies and indexes must preserve the bounded buffer model.
Indexes are accelerators, never the durability authority.

All Kascada fixed integers are little endian; UUIDs are 16 raw bytes. Kafka payloads
retain their own encoding. Required flags/reserved bytes are zero in v1. Bounds are
checked before allocating or seeking. Unknown required format/record versions fail
closed. Freeze these v1 layouts in independent golden fixtures before implementation;
any incompatible change requires an explicit new version and reviewed migration.

Paths are storage-private, UUID/partition based, under the exclusive root lock. A
partition has `partition.state`, immutable checkpoints and generation-named segments;
filenames are hints validated against headers, never identity authority. No name-based
old-topic garbage collection. No O_APPEND reliance with overlapping writers: explicit
positions and a single ordered write chain per partition; short writes continue only
for the known remaining suffix, never blindly resubmit the entire append.

### Segment and frame layouts

The 160-byte segment header is, in order: magic[8] (`KASCLOG1`); version u16;
headerLength u16 (=160); flags u32; ClusterId, TopicId, originBrokerUuid and
originDirectoryId (four UUIDs); partitionIndex i32; creationLeaderEpoch i32;
segmentGeneration u64; baseOffset i64; predecessorGeneration u64 (zero for no
predecessor); predecessorCommittedOffset i64; reserved[36]; CRC32C u32 over bytes
0..155. This exactly totals 160 bytes. Origin witnesses match prepared storage receipts
and catalog on normal local startup; future authorized replica import must validate
source identity and deliberately establish destination witnesses, never accept a
foreign directory merely because its topic name matches. Segment generation is a
strictly increasing nonzero u64, reserved durably in partition.state before file creation;
failed reservations are burned, never recovered from the highest filename alone.

A 32-byte frame header is: magic[4] (`KFR1`), kind u16, version u16 (=1), payloadLength
u64, ordinal u64, CRC32C u32, reserved u32. Frame CRC covers header bytes 0..23 and
28..31 plus payload, including all broker-assigned Kafka fields. Ordinals increase
without gaps within the segment. No padding or preallocated zero tail in v1.

| Kind | Payload and effect |
| --- | --- |
| 1 NativeBatch | Exactly one validated native Kafka batch; assigns/consumes Kafka offsets |
| 2 PartitionCommand | Versioned EpochStart, ProducerExpire or ProducerActivity command; no user offsets; same commit/rollback boundary as batches |
| 3 CommitSeal | Fixed 72-byte payload below; commits all frames since the previous seal/header as one group |

CommitSeal payload: groupSequence u64, previousSealEndPosition u64 (160 for first),
firstFrameOrdinal u64, dataFrameCount u32, reserved u32, previousC i64, nextC i64,
sealEndPosition u64, leaderEpoch i32, reserved u32, rollingGroupCRC32C u32 over preceding data/command frame headers plus payloads
(excluding the seal itself),
reserved u32. It binds group ordering, byte boundaries, full preceding frame bytes,
offset interval and current epoch. groupSequence is partition-monotonic across rolls;
recovery recomputes the rolling CRC and validates every frame, count, offset and seal
chain, not just a plausible footer. At least one data/command frame per seal. An
EpochStart-only group can keep C unchanged. A group never straddles segments.

EpochStart v1 command payload: commandType u16 (=1), codecVersion u16 (=1),
leaderEpoch i32, startOffset i64, catalogRevision u64. ProducerExpire v1: type u16
(=2), version u16 (=1), producerId i64, expectedEpoch i16, reserved u16,
expectedLastOffset i64, expectedActivityRevision u64, expirationBrokerTimeMs i64.
ProducerActivity v1: type u16 (=3), version u16 (=1), producerId i64, epoch i16,
reserved u16, batchBaseOffset i64, batchLastOffset i64, activityRevision u64,
assignedBrokerTimeMs i64. Each newly appended idempotent NativeBatch is immediately
followed by exactly one matching ProducerActivity frame in the same group; replay
rejects missing/mismatched/extra companions. Revision advances monotonically per
producer incarnation. Duplicate-only replies do not refresh idle activity in this
policy, so they do not secretly require another durable write. Expiry applies only
after its seal commits, using the admitted version/eligibility decision. An admitted expiry closes
that identity's mutation admission until its terminal result; new work queues boundedly
or receives an explicit retriable outcome, never races an expiry that could erase it. Eligibility is decided before expiry
admission using assigned durable broker time and current committed activity/version.
Committed application/replay checks the encoded expected version/time deterministically;
it never re-evaluates transient queues, a new wall clock or changed idle-time
configuration to skip/apply the record. Activity revisions initialize at one for
new genuinely absent state and never wrap; exhaustion fails before admission.
No mutation can change that producer between admitted expiry and its commitment.
EpochStart is valid only for the authority-assigned epoch; batches thereafter carry
that epoch, not necessarily the segment's creation epoch.

### Partition state, checkpoints and indexes

Use one common snapshot header: magic[8] (type-specific), formatVersion u16,
headerLength u16 (=112), flags u32, ClusterId/TopicId/originBrokerUuid/originDirectoryId,
partitionIndex i32, reserved u32, revision u64, payloadLength u64, payloadCRC32C u32,
headerCRC32C u32 over the preceding 108 bytes. Total 112 bytes. Type-specific magic:
`KASCSTA1`, `KASCCKP1`, `KASCIDX1`. Canonical payload is a bounded, strictly ordered
field stream of `(fieldId u16, fieldFlags u16, byteLength u32, bytes)`; flags=1 means
required. Unique increasing field IDs; repeated collections use a counted fixed-width
or length-delimited array inside one field. Missing required/duplicate fields, unknown
required fields, trailing bytes or unsupported flags fail. Optional unknown fields
may be skipped within the declared limit. Signedness and widths below are normative;
strings/opaque vectors are u32 byte length plus exact bytes, with validated budgets.

partition.state required fields: 1 generationHighWater u64; 2 L i64; 3 activeGeneration
u64; 4 ordered segment array (count u32, entries generation u64/base i64/status u8 (1 Preparing, 2 Active, 3 Sealed),
reserved[7], terminalC i64/terminalSealEnd u64/terminalGroupSequence u64); 5 recovery
checkpoint reference (generation u64, C i64, groupSequence u64, bytePosition u64,
SHA256[32] over the complete immutable checkpoint file, header plus payload); 6 lifecycle operation UUID; 7 format/config revision u64; 8 pending roll (empty vector when none; otherwise
operation UUID, oldGeneration u64, newGeneration u64, successorBaseOffset i64,
predecessorC i64). Active segment
terminal fields use -1/zero until sealed. A fresh partition includes an identity-bound
empty checkpoint and segment; no absent-file healthy defaults for Active catalog state.
GenerationHighWater includes all burned reservations. The shared generation allocator reserves immutable checkpoint generations too;
checkpoint filenames and references use these burned, never-reused values. Segment
inventory and logical L
are authoritative, not reconstructed by sorting arbitrary files.

Checkpoint required fields: 1 L i64; 2 C i64; 3 source segment generation/groupSequence/
sealEndPosition (three u64); 4 epoch history (count u32, epoch i32/start i64 entries);
5 producer state array; 6 coordinator replay snapshot (empty byte vector for user logs);
7 last sampled durable broker time i64. Producer entries encode producerId i64,
epoch i16, reserved u16, nextSequence i32, lastBrokerTimeMs i64, activityRevision u64,
and count u32 of
retained dedupe entries (maximum five), each firstSequence i32/lastSequence i32/
baseOffset i64/lastOffset i64/maxTimestamp i64. Retain all five supported retry ranges,
not just the last range. Checkpoint has the exact committed state at its seal; no
speculative producer sequence, offsets or group generation is included.

Coordinator snapshot is versioned `codecVersion u16=1, reserved u16, commandOffset i64,
entryCount u32` followed by sorted unique entries `(keyLength u32,key,valueLength u32,
value)`. Coordinator command v1 is one native record: key contains version u16,
recordType u16 and exact UTF-8 GroupId; value contains version u16, commandType u16,
operation UUID, assignedBrokerTimeMs i64, entryCount u32 and length-delimited keyed
entries. Required command types are IssuedGeneration, CompletedAssignment, TerminalGroup,
OffsetCommitVector, OffsetExpiryVector and TopicIncarnationFence. Their values preserve
KAS-5 generation floors, group status/protocol/members/assignment/timers, topic UUID and
partition offset keys, metadata, entry version and operation ID. Length-delimited
entries use explicitly typed, versioned required fields with the same strict field-stream
rules, not ambiguous JSON/recomputed clock values. Exact field-ID registry/golden values
for each coordinator operation is a prerequisite of that implementation slice in KAS-6;
these logical records and atomicity/replay requirements cannot be weakened by that registry.
Unknown required commands are fatal to coordinator recovery. Separate group generations
from Kafka producer epochs and partition leader epochs. Coordinator receipt includes
internal PartitionId, command offset, seal groupSequence/C and operation ID. Lost receipt
replays by operation ID, not a fabricated successful offset commit.

Index required fields: 1 segmentGeneration u64; 2 covered C i64; 3 ordered sparse entries
(count u32, offset i64/position u64/batchLength u32/maxTimestamp i64). Check positions
against validated frames and constrain visibility by current C/L. Timestamp entries
are hints; ListOffsets scans appropriate committed batches/records to find the correct
requested timestamp rather than assume all record timestamps are sorted. Bad/missing
indexes are rebuilt in bounded work from validated authoritative segments, never used
to skip CRC or reset offsets. Index I/O has its own limited budget and no ack dependency.

Publish authoritative state/checkpoint changes by unique same-directory temporary
file → complete write → file fsync → rename to exact final name → containing-directory
fsync → owner publication/receipt. Synchronize newly created ancestor directories too.
Rename atomicity is distinct from durable directory publication. Never overwrite the
only useful checkpoint before publishing the state referencing its durable replacement.
After an uncertain rename/dir-sync result, stop affected mutation and recover the actual
canonical state; no fallback to an older manifest to manufacture a healthy partition.
Orphan temporaries/unreferenced reserved generations may be reclaimed only by bounded
identity-based recovery after validating canonical authority. Missing/corrupt referenced
checkpoints are fatal when needed to recover retained producer/coordinator state; cache
checkpoints not referenced by authority can be ignored/rebuilt.

## Append, synchronization and acknowledgement

One ordered partition write chain writes whole frames and seal, waits for all write
completions, then submits **fdatasync on that segment**. Successful fdatasync covers
file length as needed for retrieval. New segment header/name/parent publication has
already completed fsync/dir-sync before any acknowledged batch can depend on it.
No outstanding write races the seal's sync boundary in v1: close the group, synchronize,
then start writing the next group. Incoming requests can wait in bounded admission
queues while sync is in flight. Other partition owners can progress logically; native I/O can service independent
files concurrently, but polling mode's one bounded filesystem helper per shard can
delay other filesystem jobs behind a long sync. This is no physical I/O isolation
guarantee. A shard-level
scheduler initially allows at most two active sync jobs per owner, with one per
partition, and uses fair bounded round-robin visits per-partition service;
a shared disk does not magically become one cross-file atomic commit.

After synchronization succeeds, apply producer/command effects in frame order,
advance D/C, update committed indexes/cache, wake Fetch and make responses eligible.
Reserve cache/publication/reply capacity before admission so commitment does not
require unbounded allocation; if post-sync application cannot complete, take the
partition offline and recover committed state rather than undo the data.

| Request/result | Success boundary / failure behavior |
| --- | --- |
| acks=-1, RF=1 | Segment group synchronized, state applied, C published; a real local stable copy, not a pretend multi-node quorum |
| acks=1 | Same durable boundary in this initial policy; no weaker memory-only mode advertised |
| acks=0 | No successful Produce response; same admitted commit path and durability/visibility policy, but client has no durability confirmation; errors close connection per KAS-5 |
| Invalid acks, batch/config/sequence | Correct partition error before append; no invented success |
| Deadline before admission | Reject/no append and release leases; distinguish this from unknown admitted outcome |
| Deadline/disconnect after admission | Detach reply interest; finish admitted ordered work or fail/offline; no rollback from waiter cancellation |
| Seal sync succeeds, reply lost | Committed; duplicate retry may return original offsets; non-idempotent retry can duplicate |
| Write or sync fails | No success for affected new group; stop appends, preserve previous acknowledged prefix, resolve unknown new-group outcome by recovery |

A sync completion cannot be inferred from close, fflush, write completion or
sync_file_range. Do not acknowledge after a later group while an earlier group remains
uncertain. EINTR/short I/O retries are explicit bounded continuation of the same job;
non-retriable/uncertain storage errors never trigger transparent retry on another I/O
backend. io-uring and polling retain buffers/file handles/leases until actual completion.
Shutdown closes admission, commits/drains accepted jobs and waits for helpers before
releasing root lock; shutdown timeout reports failure rather than dropping jobs.

### Bounded batching and the five-second producer timeout

Initial policy defaults, to be measured/qualified rather than treated as a result:
maximum added batching delay **1 ms from oldest admitted unsynchronized batch**;
close group at **256 KiB native batch bytes or 32 batch/command frames**, whichever
comes first, or on explicit flush/barrier. A single legal larger batch is accepted
as one oversized group only within the separately configured maximum batch/request
and global/partition byte budgets; no splitting Kafka batches to meet a trigger.
No waiting for a minimum record count. Requests arriving during a sync join the next
bounded group; its existing deadline does not reset at sync completion. Once overdue,
freeze the already-ready bounded collecting set and write/seal/sync it immediately,
rather than start a new hold or sync only its first batch. Collection membership is
fixed before writing; include full companion commands and their byte/count charges.
Only one bounded collecting group can wait behind the in-flight group per partition.
At most one armed collection timer per dirty partition; timers are count-accounted.
Epoch/lifecycle barriers close prior groups and synchronize their
own required command groups. Idle partitions have no periodic sync/spin timer.

Serial send-and-wait often yields one batch per sync; group commit cannot create
concurrency the application does not offer. Its latency is client linger + network +
validation/admission/scheduling + up to 1 ms intentional broker delay + actual writes/
sync + response handling. Bulk concurrent batches can amortize one sync over many
batches/records. These triggers are not one write/fsync per event, a mandatory 256 KiB
allocation per partition, or one S3 object per send; no object store is on this path.

Existing Arcstream uses a five-second client delivery timeout, encompassing client
queues/retries/linger/network as well as broker time. Produce request timeout is a
separate deadline and is not automatically the remaining client delivery budget.
Bound broker queueing and reject/defer admission under pressure; do not assume adding
five-second server waits is safe. A device can stall longer than any budget: report
unavailable/timeout to clients and retain submitted jobs/credits until terminal I/O;
no promise to kill a kernel sync in five seconds. KAS-2's overload gate applies to
observable client termination, while a real stuck job can keep an affected partition
unavailable; KAS-6 must retain a stalled-I/O case rather than turn this into early success.

Measure actual group bytes/frames/records, queue/batching/write/sync times separately,
p50/p95/p99 ACK, active sync count, timeouts and admission rejections. KAS-2's stock
Redpanda baseline enabled write caching; compare the stable policy to its durable
profile, not infer per-event fsync from acks=all. Its durable serial/bulk median trial
p99 were 216/720 ms on the contended fixture; these are reference observations, not
Kascada forecasts. The 135/s serial gate needs about 7.4 ms mean application completion,
and is already an unresolved measured-envelope tradeoff; retain it for KAS-6 review,
not claim that the 1 ms batching choice meets it.

## Producer identity, sequencing and retained state

InitProducerId v3 with null transactional ID uses KAS-5's durable allocator/reserved
ranges; transactional IDs are unsupported. In the pinned null-transactional-ID
path, allocate a fresh producer ID and epoch zero even when v3 supplies previous
identity fields. Nontransactional Java clients can increase the same producer's epoch
locally without InitProducerId: validate it at the partition. Epoch 32767 does not
wrap; the client requests a new ID. Never let an allocator-side integer substitute
for partition sequence fencing. Topic recreation resets the namespace through a fresh TopicId,
not by reusing old producer checkpoints.

For each partition/producer retain committed epoch, next sequence, last broker activity
and five successful batch ranges with original offset/timestamp results. Pending
admission tracks the same values speculatively in order. Equal-epoch new data must
start at next sequence (modulo 2^31); lower epoch returns INVALID_PRODUCER_EPOCH; a legal higher epoch clears earlier dedupe ranges and starts with
sequence zero and fences subsequent old-epoch admission. Already admitted lower-epoch
batches keep their earlier order/commit contract. Validate overflow/wrapping using
Kafka sequence arithmetic, including a batch crossing 2^31-1, not unchecked Rust
integers or signed range comparisons. A genuinely absent/expired partition producer
may initialize at a nonnegative nonzero sequence, as in pinned Kafka/Redpanda; a
known higher epoch still requires zero. Missing/corrupt required state is not genuine
absence. A retried exact retained
range is a duplicate: return original result after that range is committed, with no
new append. A valid changed payload with the same retained sequence range still
returns the first receipt: Kafka idempotence is not content hashing. For CreateTime,
a first Produce response uses logAppendTime=-1; pinned duplicate responses can use
the cached batch maxTimestamp. Preserve original offsets and cached maxTimestamp,
not a promise of byte-identical initial and duplicate responses. A duplicate of a still-pending range waits within bounded waiter budgets
or gets an explicit retriable outcome; it cannot append twice or receive early success.
Overlapping/out-of-order nonmatching known-state ranges return
OUT_OF_ORDER_SEQUENCE_NUMBER; old retries outside retained
history are not guessed successful. Idempotence is sequence-based Kafka semantics,
not global payload-hash deduplication or guaranteed exactly-once business processing.

Commit state derives from the same native batches/seals as data; there is no separate
per-batch producer-state file synchronization. Recovery reconstructs precisely those
committed updates. Snapshots include all retained retry ranges; never restore advanced
sequence state for discarded unsealed batches. Keep bounded producer maps/pending ranges
and decline new work before exhausting memory; never evict live state solely to admit
another producer. Expiration is an explicit committed version-checked ProducerExpire
command with configured idle time and no pending requests. After intentional expiry
the genuinely absent-state initialization rule applies; old retries can duplicate
after authority expires, so idempotence is not unlimited historical deduplication.
KAS-6 pins the numeric expiration policy and covers real Java retries after expiration.
ProducerActivity records broker time/revision alongside each new batch; client
CreateTime is not a producer expiration clock. Recovery reschedules from durable
broker activity times; clock rollback cannot accelerate expiry.

## Roll, retention and restart algorithm

Roll only at a committed group boundary, based on bounded configurable size/age.
Close admission and sync the final group. Publish one durable state revision with
the old segment Sealed/terminal seal/C, activeGeneration=0 (nonserving), a reserved
new generation and a Preparing successor entry carrying exact baseOffset=C,
predecessor generation/C and a roll operation UUID. Its complete intent precedes
file creation; high-water alone is not a roll intent. Create/sync its identity-bound
empty header, fsync parent, then durably publish Preparing→Active inventory and
activeGeneration before reopening admission. Crashes resume the same recorded
Preparing successor or durably burn/abort it before another reservation. A recognized
nonserving roll intent may prepare its missing empty successor even when the catalog
topic is Active; this exception never repairs a missing inventory-Active segment. Never skip missing Active segment data. Epoch acquisition
commits the authority-assigned EpochStart at recovered C after its catalog update and
before serving; restart after that update completes/resumes the same barrier or advances
again under authority, never serves old storage under an invented epoch.

Retention initially deletes whole sealed user-log segments only. Create a checkpoint
of committed producer/epoch state at a known seal before deleting bytes required to
rebuild it; internal coordinator logs additionally require a complete recoverable
coordinator snapshot/terminal generation floors/offset tombstones before any prefix
reclamation. Until that slice exists, keep their logs and apply explicit capacity
backpressure, not unbounded silent growth. Freeze mutations briefly at a seal or take
a bounded immutable snapshot; publication catches up with current segment inventory,
never rolls back newer owner state. Persist checkpoint → publish state advancing L and
its exact recovery reference/exclusion inventory → drain read leases → unlink excluded
segments → fsync directory → bounded checkpoint/garbage cleanup. Deletion cannot precede
authoritative exclusion. Recovered read leases do not resurrect removed segments.
Producer snapshot can cover C beyond new L; restore it exactly then replay subsequent
commits; validate all retained segment bytes even if not needed for state replay.
In v1, pin the checkpoint's source segment in authoritative inventory until a newer
checkpoint anchored in a surviving segment is durable and referenced. Never require
a deleted source file to validate an anchor or silently accept its absence. L may
advance to C while that logically expired source segment remains physically pinned;
report this bounded extra retention and charge it to disk. Physical emptying of every
old segment waits for a newer surviving committed seal/epoch barrier.

Recovery under the root lock and KAS-5's catalog/lifecycle fencing:

1. Validate canonical partition.state and required checkpoint identity/version/hash;
   reconcile recorded inventory/reservations without importing orphan filenames.
   Validate segment headers and sealed terminal positions/C/sequence against state.
2. Starting at the retained recovery anchor, scan frames strictly in byte order with
   bounded buffers/yields. Verify envelope and native CRC, offsets, epochs, producer
   transitions, complete command schemas, frame ordinals and seal chains. No searching
   forward for another magic after damage. Validate all required sealed bytes.
3. Adopt only complete valid groups whose referenced data and state are present.
   A fully persisted valid seal after a lost reply can be adopted even when its sync
   completion was never observed. This is safe additional committed data, not proof of
   its prior acknowledgment. Rebuild committed state from the referenced checkpoint
   plus complete groups after its exact replay position, applying producer transitions
   only there. Older retained bytes remain structurally/checksum validated; they need
   not reconstruct pre-checkpoint producer states that have legitimately expired.
   Validate checkpoint/frontier correspondence and no gaps.
4. The active segment alone may end with an incomplete frame or valid frames lacking
   a complete seal. Under the qualified crash model those bytes were never acknowledged;
   truncate to the last validated seal end, synchronize truncation before further append.
   A complete frame with bad CRC, impossible length/identity/offset/sequence, damaged
   referenced seal or corruption in a sealed/required prefix makes the partition offline.
   Never automatically repair interior corruption or fall back past a corrupt complete
   last seal. An ambiguous tail outside the qualified crash model requires operator
   recovery, not a checksum-based guarantee that no acknowledgment was lost.
5. Restore C/A from the adopted complete prefix and L from authority, retain producer
   snapshots/dedupe histories and coordinator records, rebuild disposable indexes.
   Complete epoch/lifecycle/coordinator barriers per KAS-5 before publishing Serving.
   A valid persisted-but-unobserved group must be resynchronized before making its
   recovered prefix the new process's D/C and permitting further successful writes.

Sealed segments must match their declared terminal seal; no tolerated torn tail there.
A crash during roll may leave a durable old terminal state with a recorded but unpublished
new header; resume the exact pending generation or burn it by a durable state transition.
partition.state may list a pending reservation separately via its high-water/inventory
status; implementations must use explicit Preparing/Sealed/Active statuses, not infer
roll state from absent files. An Active missing segment or a missing reference required
for recovery is damage. Generation exhaustion fails. Checkpoint capture/update failure
can leave the old log healthy and unreclaimed; continue only when canonical publication
is certainly unchanged and retained disk bounds remain valid. Uncertain authority
publication fences mutation until recovery resolves it.

## Faults, resources and independent test oracles

Disk budget includes admitted encoded data, frame/seal overhead, dirty pages/in-flight
writes, segment inventory, indexes, checkpoints/temp replacements and retained tombstones.
Reserve space for completion/publication/recovery before new admission, rather than
wait for ENOSPC after consuming the last metadata bytes. Free-space sampling is a hint,
not a guarantee: concurrent users/delayed allocation can still fail writes or sync.
Bound per-partition pending count/bytes, per-shard/global I/O and helpers, sync queue,
expanded validation bytes, producer state/history, snapshots/index work, Fetch buffers
and response ordering. Numeric budgets in KAS-6 must fit KAS-2's deployment envelope;
a per-partition cap alone cannot bound aggregate memory/disk with arbitrary partitions.

| Injected fault | Required behavior |
| --- | --- |
| Short/interrupted write, partial batch or seal | No early success; strict complete-group recovery; only qualified unsealed tail truncation |
| Bit flip in native payload or assigned offset/epoch/header | Offline for complete corrupt frame; no hiding corruption by index rebuild/truncation |
| fdatasync EIO/ENOSPC/EDQUOT, delayed sync | No success for uncertain new group; prior committed prefix retained; owner unavailable/drains |
| Checkpoint temp write/fsync or state rename/dir-sync fails | Old authority retained when certain; uncertain publication offline/recovery; never delete required logs |
| Index lost/corrupt | Bounded rebuild from validated data, unchanged offsets/producers/visibility |
| Missing Active files or foreign TopicId/directory | Offline/actionable health; no empty recreation |
| Timeout/disconnect during write/sync | Leases/jobs survive, outcome unknown, retries use committed producer state |
| Local reassignment/deletion during in-flight append/read | Drain/fence before receipt and reuse, no stale callback or freed kernel buffer |
| Crash around roll/retention/epoch barrier | Same UUID/generation/canonical inventory; required state recovers, no acknowledged-prefix reuse |

Independent oracles must exist before the durable-log implementation is accepted:

- Java/librdkafka generate real none/LZ4 batch fixtures; independent decoders verify
  golden native bytes, CRC and allowed header mutations, including malformed lengths,
  compression bombs, CRC-valid malformed records and offsets inside batches.
- An external durable ledger records acknowledged application keys, values, headers,
  timestamps and offsets before killing the broker. After recovery, an independent
  client fetch verifies every acknowledged retained record and no unexpected duplicate
  for retained idempotent retry ranges. Ledger acknowledgment races are recorded as
  unknown outcomes, not silently counted as failed writes. Flink application duplicates
  and consumer checkpoint policy are distinct from broker duplicate appends.
- A reference state machine with independent parsers/models enumerates crashes before/
  after each data write, seal write, sync success, state apply, response, checkpoint
  publication, reservation, roll, retention unlink and epoch barrier. Persistence
  simulation drops/reorders only unsynchronized writes under the declared model and
  tests partial sectors that cannot damage a protected prefix. No simulated test is
  presented as real device power-loss evidence.
- Real process kills with durable ACKs, lost replies, five concurrent producer batches,
  epoch changes, pending duplicates, restart and retention preserve data plus all five
  dedupe ranges. Test expired state, signed sequence wrap, topic recreation and producer
  ID reservation crashes with pinned Java/librdkafka clients.
- Internal log recovery exercises complete/partial offset vectors, backward offsets,
  issued generation before assignment, terminal Empty floors, old-topic fences across
  every bucket and interrupted snapshot/prefix reclamation. Fetch never sees speculative
  user batches; RequireStable pending offsets remain KAS-5 coordinator semantics.
- Run on two shards and both explicit Compio backends with bounded pressure, slow sync,
  slow readers, quota/idle measurements and true ENOSPC in an isolated bounded filesystem.
  Hard-reset/VM persistence qualification states exact stack/settings; never fill the
  developer's disk or infer physical durability from SIGKILL.

## Choices, review and implementation handoff

Compared with a raw native-batch file plus separate durable commit journal, co-located
seals avoid an ordered second sync on the hot path and bind producer/command state to
one physical prefix. Compared with a per-batch authoritative snapshot/rename they
avoid catalog-sized rewrites and parent sync per send. Compared with CRC-only raw
recovery they protect broker header mutations and distinguish sealed commitment from
speculative append. Cost: custom storage parsing/framing and conditional tail handling;
wire/native batch compatibility is preserved, not Kafka disk compatibility.

KAS-6 must pin concrete numeric budgets/segment sizes, format field registries and golden
fixtures, library/toolchain/filesystem qualification, producer epoch/expiration error
matrix, coordinator snapshot completeness, upgrade policy and each acceptance test as
implementation prerequisites. No consensus choice or tiering implementation is needed.
Future replication extends seal commitment to an authenticated current leadership/quorum
policy with consistent epoch/producer state; only uncommitted tails can be reconciled.
Future tiering uploads immutable sealed segments with identity/generation manifests,
verified publication before eviction and no ordinary S3 latency in producer ACKs.

Independent native/producer, lifecycle/recovery and scheduling/resource reviews
rechecked the integrated revisions. No blocking findings remain.

| Review finding | Resolution |
| --- | --- |
| Roll high-water cannot reconstruct a missing successor | Persist exact Preparing successor/base/predecessor/operation before creation; distinguish missing Preparing from missing Active |
| Client timestamps cannot recover producer idle authority | Committed matching ProducerActivity companion with assigned broker time and activity revision |
| Expiry can diverge if replay consults transient pending work | Decide/gate before admission, replay the versioned committed decision, never recheck transient queues/changed config |
| Checkpoint generation/hash and source lifetime were ambiguous | Shared durable nonreuse allocator, whole-file SHA256, source segment pinned until replacement reference |
| Pre-checkpoint producer replay can apply history to a newer snapshot | Validate older retained bytes without replaying their producer transitions |
| Kafka producer behavior was underspecified | Fresh nontransactional PID/epoch0, local epoch increases, genuine absent nonzero initialization, modular sequences, exact five retry ranges and pinned response timestamp distinction |
| Overdue batching can accidentally sync only one queued batch | Freeze bounded ready group, one collecting group/timer behind in-flight group, 32-frame and 256 KiB triggers |
| Polling helper and CPU work can break progress/bounds | Explicit physical helper contention; two sync jobs/owner; bounded checksum/snapshot/application staging with atomic visible publication |

Pinned source research, layout/link checks and remaining implementation evidence are
recorded in [KAS-4 evidence](../evidence/kas-4/README.md).
No mock, contract or source comparison here is a passing broker/durability benchmark.
