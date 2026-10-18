# Required v1 state and coordinator registry

KAS-81 extension under implementation: key type5 TransactionState and command
types7 TransactionTransition/8 TransactionRetire use the exact typed field,
nullable/status, partition-order and replay registry in
[the independently reviewed KAS-81 design](kas-81-transaction-authority.md#proposed-frozen-registry).
Existing types1–4 and commands1–6 retain their bytes. Snapshot ceiling includes
64 additional concurrent transaction entries. Transaction live issuance requires
a private one-use command/source/pending-root grant under the existing canonical
boot/bucket seal; stored replay cannot issue live grants. This registry extension
does not advertise transaction APIs, authenticate native marker execution or
establish completed compatibility evidence. KAS-82/83 own production issuers.

Status: KAS-12 v1 registry frozen for codec qualification. This
closes the required fields in KAS-4/5; it does not implement a catalog,
coordinator, recovery engine, or Kafka API. The SQL physical schema remains L3.

The owning partition applies producer commands and checkpoints. An internal
partition's coordinator applies group/offset commands in committed journal order.
The catalog authority owns identities and lifecycle records, never group offsets.
Assigned identities, versions, broker times, and operation IDs are encoded;
replay must not regenerate them or consult a new clock. No JSON/bincode envelope
or untyped replacement-state blob is a supported state representation.

## Common encoding and bounds

All Kascada fixed integers are little-endian, including field lengths, command
headers, keys, and nested values. Kafka native batch/wire integers remain Kafka
big-endian. The coordinator bucket hash alone interprets its SHA256 prefix as
the documented big-endian number; that does not change stored integer encoding.
UUID is exactly 16 raw bytes, nonzero for identities and
operation IDs. A string is `length:u32, UTF8[length]`; a byte vector has the same
length prefix without UTF-8 validation. A nullable string/vector has a one-byte
presence tag (0=null, 1=present) followed by that encoding when present. Null,
empty, and absent-required-field are different. Nullable scalar uses the same
presence tag followed by its fixed-width value. Boolean is u8, only 0/1.

A field is `id:u16, flags:u16, byteLength:u32, bytes[byteLength]`. Flags are exactly
0 optional or 1 required; unknown bits fail. IDs are strictly increasing and
unique. Every field listed below is required, including an empty collection or
explicit null. Unknown required fields fail; bounded unknown optional fields may
be skipped. A nested typed record is `codecVersion:u16=1, reserved:u16=0` followed
by the same field stream. A collection is `count:u32` and counted entries; a
variable entry has `entryLength:u32` followed by a complete nested record. Known
fields require their exact declared width and consumption, including zero
reserved bytes and no trailing data. Unrecognized versions/statuses fail closed.

Decoders borrow slices; count/length checks precede iteration/allocation. Every
count must fit the remaining bytes as well as its logical cap. Total encoded
internal native batch, including Kafka framing, is <=1MiB. String ceilings are
32767 UTF-8 bytes for group/member/protocol identifiers (matching the supported
classic signed-length wire envelope); topic names are <=249 UTF-8 bytes and
still undergo protocol-specific validation. Offset metadata is nullable and
<=4096 bytes. Subscription/assignment/protocol metadata are genuinely opaque
client bytes, but individually and cumulatively bounded by the command and
coordinator-state budgets; opaque protocol bytes do not replace typed state.

Global caps remain 64 retained group identities/floors, 1024 members/pending IDs,
64 members/group, 65536 offsets, 4096 producers/partition, 16384 producers globally,
five retry ranges/producer, 4096 epoch entries/partition, 128 total partitions,
64 live topics, 1024 retained deleted/aborted identities, and 128 unfinished intents.
Snapshots must also fit the charged 32MiB aggregate checkpoint pool and their state pool;
the count ceiling is not permission to allocate count times maximum metadata.
Encoded input ceilings and allocation/CPU budgets are separate checks.
`BrokerConfig::limits.group_bytes` is the 256KiB log group-commit collection
trigger, not a coordinator metadata cap or a hard maximum committed group size:
one complete allowed 1MiB batch may cross it. Complete coordinator commands are
bounded by `internal_command_bytes` after subtracting Kafka overhead; their
retained group/member/protocol/assignment representation fits the 32MiB aggregate
coordinator pool. The default configuration explicitly sets
`limits.snapshot_staging_bytes=16MiB` and `limits.snapshot_jobs=2` within the
32MiB aggregate checkpoint pool. The 32MiB schema ceiling does not override that
configured admission limit. A validated configuration may change staging bytes
and job count together; admission uses those actual values, rather than deriving
a per-job limit by division. CPU validation uses its separate Validation pool and
ValidationJobs quotas; it does not replace future checkpoint publication admission.
Source resource configuration and actual staging plans must be reconciled before
writer activation.

## Existing fixed layouts (normative KAS-4)

The common 112-byte snapshot header is:

| Offset | Width | Field |
| --- | --- | --- |
| 0 | 8 | Magic KASCSTA1 / KASCCKP1 / KASCIDX1 |
| 8 | 2 | formatVersion=1 |
| 10 | 2 | headerLength=112 |
| 12 | 4 | flags=0 |
| 16 / 32 / 48 / 64 | 16 each | ClusterId / TopicId / originBrokerUuid / originDirectoryId |
| 80 | 4 | partitionIndex:i32 |
| 84 | 4 | reserved=0 |
| 88 | 8 | revision:u64 |
| 96 | 8 | payloadLength:u64 |
| 104 | 4 | payloadCRC32C |
| 108 | 4 | headerCRC32C over bytes 0..108 |

Partition command payloads are fixed, without an additional field-stream wrapper:

| Command | Offset:field (width) | Total |
| --- | --- | --- |
| EpochStart | 0:type=1(u16), 2:version=1(u16), 4:leaderEpoch(i32), 8:startOffset(i64), 16:catalogRevision(u64) | 24 |
| ProducerExpire | 0:type=2(u16), 2:version=1(u16), 4:producerId(i64), 12:expectedEpoch(i16), 14:reserved(u16), 16:expectedLastOffset(i64), 24:expectedActivityRevision(u64), 32:expirationBrokerTimeMs(i64) | 40 |
| ProducerActivity | 0:type=3(u16), 2:version=1(u16), 4:producerId(i64), 12:epoch(i16), 14:reserved(u16), 16:batchBaseOffset(i64), 24:batchLastOffset(i64), 32:activityRevision(u64), 40:assignedBrokerTimeMs(i64) | 48 |

ProducerActivity follows exactly its newly appended idempotent batch in the same
seal group. ProducerExpire carries an admitted expected state and assigned time;
it is not a timer's permission to re-evaluate expiry during replay. No epoch,
activity revision, generation, or allocator wraps.

Initial anchors: a segment's first frame ordinal is0 and seals also consume
ordinals; the first partition commit group sequence is1. Across a roll, frame
ordinal restarts at0 while partition group sequence continues monotonically.
Each segment's first previousSealEndPosition is160. A fresh empty checkpoint
references its real initial segment at groupSequence0/bytePosition160, with
L=C=0, no producers, and epochHistory empty until a committed EpochStart.
The initial header has predecessorGeneration0/predecessorC=baseOffset=0;
that C is an exclusive frontier, not a last-record offset sentinel.

## Partition state, checkpoints, index

These field IDs match the existing KAS-4 design exactly:

| Record | Required fields |
| --- | --- |
| PartitionState | 1 generationHighWater:u64; 2 L:i64; 3 activeGeneration:u64; 4 segmentInventory; 5 checkpointReference; 6 lifecycleOperation:UUID; 7 formatConfigRevision:u64; 8 pendingRoll |
| Checkpoint | 1 L:i64; 2 C:i64; 3 source `(segmentGeneration:u64, groupSequence:u64, sealEndPosition:u64)`; 4 epochHistory; 5 producerStates; 6 coordinatorSnapshot (zero bytes for a user partition); 7 lastSampledDurableBrokerTime:i64 |
| Index | 1 segmentGeneration:u64; 2 coveredC:i64; 3 sparseEntries |

Inventory is `count:u32` plus 48-byte entries: generation:u64 at0, base:i64 at8,
status:u8 at16 (1 Preparing,2 Active,3 Sealed), reserved[7] at17, terminalC:i64 at24,
terminalSealEnd:u64 at32, terminalGroupSequence:u64 at40. Checkpoint reference is
64 bytes: generation:u64, C:i64, groupSequence:u64, bytePosition:u64, whole-file
SHA256[32]. Pending roll is zero bytes or exactly48 bytes: operation UUID,
oldGeneration:u64, newGeneration:u64, successorBaseOffset:i64, predecessorC:i64.
Preparing intent is authoritative before a successor file; absent Active is never
repaired by this codec. Shared generation high-water includes checkpoints.

Epoch history is `count:u32` plus 12-byte `(epoch:i32,start:i64)` entries. It is
the canonical lookup projection: epochs and starts are strictly increasing.
Owner replay removes older projected entries with start >= a new EpochStart's
start, collapsing repeated empty epochs at one offset while retaining the L
anchor and later distinct starts. The codec rejects noncanonical repeated starts;
it does not silently drop them. Current authority epoch and committed EpochStart
journal remain separate. Sparse index
is `count:u32` plus28-byte `(offset:i64,position:u64,batchLength:u32,maxTimestamp:i64)`
entries. Index coverage never overrides C/L or a validated segment frame.

ProducerStates is `count:u32` plus entries containing a36-byte prefix:
producerId:i64 at0, epoch:i16 at8, reserved:u16 at10, nextSequence:i32 at12,
lastBrokerTimeMs:i64 at16, activityRevision:u64 at24, retryCount:u32 at32. Exactly
retryCount 32-byte entries follow: firstSequence:i32, lastSequence:i32,
baseOffset:i64,lastOffset:i64,maxTimestamp:i64. All five retained ranges survive;
cross-2^31 sequence ranges use Kafka modular arithmetic, not signed comparison.
Order producers by PID and retry ranges by committed recency, oldest first.
The maximum populated entry is196 bytes, excluding array count. No speculative
producer transition is representable in this checkpoint.

## Coordinator discriminated keys and outer records

Clarification to KAS-4's provisional “exact UTF-8 GroupId” key phrase: a bucket-wide
topic fence is not a group operation, and empty GroupId remains valid for offset
storage. Before v1 activation, use a type-discriminated key. This is not a migration
of an existing disk format.

Key prefix at0 `codecVersion:u16=1`, at2 `recordType:u16`. Suffix by record type:

| Type | Suffix / recovered key |
| --- | --- |
| 1 GroupGeneration | GroupId:string |
| 2 GroupState | GroupId:string |
| 3 Offset | GroupId:string, TopicId:UUID, partition:i32 |
| 4 TopicFence | TopicId:UUID |

Canonical key comparison is bytewise lexicographic over the complete encoded key,
including the little-endian type/length prefix. This is a defined byte order,
not numeric ordering of IDs/lengths and not lexicographic GroupId ordering.
Snapshots have unique sorted keys; offset vectors also reject duplicate keys.
No normalized GroupId or process-random hash enters these bytes. Bucket placement
uses persisted SHA256 mapping v1 and bucket count, never the current shard count.

Coordinator snapshot header: offset0 version:u16=1,2 reserved:u16=0,4 commandOffset:i64,
12 entryCount:u32 (total16 bytes), then `(keyLength:u32,key,valueLength:u32,value)`.
Values are the exact typed records below. The snapshot includes all generation
floors, groups, retained offsets and topic fences, including unloaded identities.

One coordinator command is one native Kafka record. Its key is GroupGeneration
for IssuedGeneration, GroupState for CompletedAssignment/TerminalGroup, GroupState
for offset vectors (whose entries carry complete Offset keys), or TopicFence for
the bucket fence. Its value header is offset0 version:u16=1,2 commandType:u16,
4 operation:UUID,20 assignedBrokerTimeMs:i64,28 entryCount:u32 (total32 bytes), then
`entryLength:u32, typedEntry` repeated. Each typed entry identifies its complete
snapshot key and values; command type determines the entry schema, not arbitrary
opaque bytes. Assigned command operation/time also flow into applied value state.

Command types: 1 IssuedGeneration,2 CompletedAssignment,3 TerminalGroup,
4 OffsetCommitVector,5 OffsetExpiryVector,6 TopicIncarnationFence. Types1/2/3/6
have exactly one entry. Types4/5 have1..65536 entries, subject to the tighter
complete1MiB native batch bound; never silently split an atomic eligible vector.

## Coordinator value field registries

GroupGeneration (snapshot value) fields: 1 issuedFloor:i32; 2 completedGeneration:i32;
3 completedStatus:u8 (1 Empty,2 Stable,3 Deleted); 4 recoveryRejoinTimeoutMs:i32;
5 operation:UUID; 6 assignedBrokerTimeMs:i64. Fresh missing-group floors are -1;
all subsequently issued generations are nonnegative and monotonically greater.
Completed status remains independently meaningful when issuedFloor is higher.

GroupState fields: 1 completedGeneration:i32; 2 status:u8 (1 Empty,2 Stable,3 Deleted);
3 managedHistory:u8 (0 standalone,1 managed); 4 protocolType:nullable string;
5 selectedProtocol:nullable string; 6 leaderMemberId:nullable string;
7 members:counted Member records; 8 emptySinceBrokerTimeMs:nullable i64;
9 stateRevision:u64; 10 operation:UUID; 11 assignedBrokerTimeMs:i64.
Empty/Deleted have no members/live leader; retained protocol history distinguishes
former managed consumer/custom groups from standalone offsets. Stable requires a
selected protocol/leader present in the nonempty member set. Runtime transitional
states are reconstructed from issued/completed floors, not forged Stable records.
No heartbeat deadline, monotonic Instant, pending Join/Sync waiter or connection
token is durable. Fresh deadlines derive from persisted negotiated settings.

Member fields: 1 memberId:string; 2 instanceId:nullable string (v1 must be null;
static membership unsupported); 3 sessionTimeoutMs:i32; 4 rebalanceTimeoutMs:i32;
5 supportedProtocols:counted Protocol records; 6 selectedSubscription:byte vector;
7 assignment:byte vector. Protocol fields: 1 name:string; 2 metadata:byte vector;
3 preferenceOrdinal:u32. Members sort uniquely by exact memberId. Protocol records
sort uniquely by exact name; their ordinals form a permutation0..count-1 and
preserve the client's preference order without quadratic duplicate checks.
The worker borrows a precharged bitset, clears it incrementally, checks each
ordinal's range/uniqueness and compares adjacent names. No invented protocol-count
cap is derived from the unrelated member limit; encoded input bounds count.
Conservative scratch is ceil(encodedInputLength/64) bytes because even a minimal
counted record occupies at least8 bytes. The bitmap stays charged with the job.
Store each member's selected subscription and
assignment; never reconstruct opaque values from topic UUID guesses. A protocol's
safe subscription parser is separately versioned/qualified, not inferred here.

OffsetValue fields: 1 status:u8 (1 Live,2 Expired); 2 nextReadOffset:nullable i64;
3 suppliedLeaderEpoch:nullable i32 (-1 unknown when present);
4 metadata:nullable byte vector; 5 entryVersion:u64;
6 commitBrokerTimeMs:nullable i64; 7 operation:UUID;
8 tombstoneBrokerTimeMs:nullable i64. Live requires offset/leaderEpoch/commitTime
present and tombstoneTime null. Expired requires those three values and metadata
null, with tombstoneTime present. Offset key already includes exact GroupId/TopicId/index.
Backward/signed client offsets follow supported Kafka validation, never a codec
assumption that offsets equal a user partition's current tail. Entry versions
monotonically advance per key across expiry and recreation; time is sampled once
for admitted commit. Retain the Expired version tombstone in the snapshot, so an
old expiry cannot erase a later recreated entry. Live and retained expired entries
share the 65536-key and coordinator byte ceilings. Safe tombstone reclamation
requires proof no old version reference/command can reappear; never reset its
version merely because the live value is gone. A durable TopicFence separately
protects permanently deleted TopicIds, allowing their masked offset keys to be
cleaned without recreating that incarnation.

TopicFenceValue fields: 1 deleteOperation:UUID; 2 catalogDeleteRevision:u64;
3 fenceEntryVersion:u64; 4 assignedBrokerTimeMs:i64; 5 cleanupComplete:bool;
6 sourceSegmentGeneration:u64; 7 sealGroupSequence:u64; 8 sealEndPosition:u64;
9 commandOffset:i64; 10 sealC:i64.
This retains a durable negative fact even after old offsets are absent. Its
removal requires the cross-authority safe-GC proof; budget pressure never evicts it.

## Command entry registries and replay preconditions

| Command | Required entry fields |
| --- | --- |
| IssuedGeneration | 1 GroupId:string; 2 expectedIssuedFloor:i32; 3 expectedCompletedGeneration:i32; 4 newIssuedFloor:i32; 5 recoveryRejoinTimeoutMs:i32 |
| CompletedAssignment | 1 GroupId:string; 2 issuedGeneration:i32; 3 complete GroupState nested record |
| TerminalGroup | 1 GroupId:string; 2 retainedIssuedFloor:i32; 3 complete Empty/Deleted GroupState nested record |
| OffsetCommitVector | 1 GroupId:string; 2 TopicId:UUID; 3 partition:i32; 4 expectedEntryVersion:u64 (0 genuinely absent); 5 complete OffsetValue nested record; 6 admittedGroupStateRevision:u64; 7 managedHistory:bool; 8 protocolType:nullable string |
| OffsetExpiryVector | 1 GroupId:string; 2 TopicId:UUID; 3 partition:i32; 4 expectedEntryVersion:u64; 5 expectedCommitBrokerTimeMs:i64; 6 admittedGroupStateRevision:u64; 7 expirationBrokerTimeMs:i64; 8 complete Expired OffsetValue nested record |
| TopicIncarnationFence | 1 TopicId:UUID; 2 catalogDeleteRevision:u64; 3 expectedFenceVersion:u64; 4 newFenceVersion:u64; 5 cleanupComplete:bool |

Expected versions are deterministic replay checks, not an invitation to skip a
committed record using a new clock/state. Expiry admission checks pending commits,
persisted managed history/protocol, Empty time or safely parsed subscriptions and
the offset version; the committed vector hides exactly its admitted live keys
and retains the encoded incremented version tombstones. Live commit and expiry
versions must equal expectedEntryVersion+1 with checked exhaustion.
Ordinary offsets admitted before a rebalance still apply journal order.
Assignment publication separately checks generation/authority. Offset commits
on a genuinely missing group establish the standalone Empty classification/floor
in the same atomic application; negative-generation commits never convert a
formerly managed group to standalone. Snapshot retains that classification.
Topic fences hide/reject the old UUID across all groups in a bucket and persist
before any terminal delete receipt; cleanup progress never removes the fence.
Operation ID/time are taken from the command header, never inconsistently
invented per entry. Group-level issued/status transitions preserve both floors.
Every recovered GroupState has its GroupGeneration partner, with matching completed
generation/status and issuedFloor >= completedGeneration. Issued-only recovery
uses the higher issuedFloor; TerminalGroup completes Empty/Deleted at the retained
issuedFloor so an abandoned generation is distinguishable from another unfinished
join. An initial issued/standalone-offset operation establishes both typed records
atomically if the group was genuinely absent. No snapshot uses missing partner
records as healthy defaults.

### Exact normalized application

The oracle applies each command atomically at its actual committed command
offset, with the source segment generation, seal sequence/end and seal C from
the validated commit envelope. Values with receipt coordinates derive them from
that envelope, not a later clock, filename guess, or coordinator allocation.
Snapshot `commandOffset` is the last applied command offset, initially -1.
Durable broker time is the nondecreasing sampled high-water: sampling after clock
rollback cannot make producer/offset idle authority younger than its committed
history. A checkpoint's durable broker time is at least each retained producer's
last broker time. A committed known producer entry has1..5 retained retry ranges;
an uninitialized allocated PID without a batch is absent from partition state.

| Command | Exact state effects and preconditions |
| --- | --- |
| IssuedGeneration | Check expected issued/completed floors against GroupGeneration (-1/-1 for genuinely missing). Require new issued floor greater than both and positive recovery timeout. Replace GroupGeneration with new issued floor, unchanged completed generation/status, supplied timeout, header operation/time. Existing GroupState is byte-for-byte unchanged, including revision/operation/time. If missing, create GroupState generation=-1, Empty, managedHistory=true, protocolType/selectedProtocol/leader=null, zero members, emptySince=header time, revision=1, header operation/time; create matching completed Empty floor=-1. Protocol is not guessed before negotiation. |
| CompletedAssignment | Require the supplied generation equal current issued floor and encoded Stable generation; it cannot regress the completed floor. Replace GroupState with full encoded Stable members/protocol/leader, managedHistory=true, emptySince=null, stateRevision=old+1, operation/time exactly header. Update completed generation/status in GroupGeneration to that generation/Stable, preserve issued floor and recovery timeout, update its operation/time from header. |
| TerminalGroup | Require retained issued floor equal current issued floor and encoded completed generation. Replace GroupState with full encoded Empty/Deleted, no members/leader/selected protocol, emptySince=header time, stateRevision=old+1, operation/time exactly header. managedHistory must remain true if previously true or any nonnegative generation has been issued; otherwise false. Retain known protocol history without inventing unknown protocol bytes. Update GroupGeneration completed generation to retained issued floor and completed status to encoded status, preserve issued floor/rejoin timeout, update operation/time. |
| OffsetCommitVector | Check the complete vector's expected key versions in assigned journal order. The admitted group-state revision/history are causal admission witnesses, not replay-time equality gates: an intervening completed group transition cannot invalidate the committed eligible vector. Every nested value is Live with version=expected+1, operation=header operation, commitTime=header time, tombstoneTime=null. Apply all eligible entries together; no existing GroupState/GroupGeneration field, revision, protocol/history or operation changes. If the group is still genuinely missing at application, all entries require admitted group revision0, managedHistory=false and protocolType=null; create GroupState generation=-1, Empty, unmanaged, all protocol/leader fields null, zero members, emptySince=header time, revision1, header operation/time, plus GroupGeneration floors=-1/-1, Empty, recovery timeout0, header operation/time. Multiple entries create that partner once. If a group partner now exists, preserve its current classification, even when the captured witness is older. A negative-generation commit never changes existing managed history. |
| OffsetExpiryVector | Check encoded expected Live key version and original commit time at its journal position. Replace all listed keys together with Expired values at version=expected+1, operation=header operation, tombstoneTime=header time, all live-only fields null; expirationBrokerTime also equals header time. Existing group partners remain unchanged. Eligibility was decided before admission from durable history/version and exclusions, not re-decided during replay. |
| TopicIncarnationFence | Check expected version for the TopicId fence (0 if absent); persist newVersion=expected+1, header operation/time, supplied delete revision/cleanup state and actual committed receipt coordinates. Hide/reject the old UUID for all groups in this bucket. Cleanup can subsequently discard masked old-UUID offset keys while retaining the fence; it never clears group generation floors/history. Required group rebalance is a separate ordinary issued/assignment/terminal transition, not fabricated by deleting opaque assignment bytes. |

Standalone fresh GroupGeneration timeout0 is valid only for -1/-1 floors with
its unmanaged Empty or Deleted partner. A fresh issued managed Empty can have unknown/null
protocol history; Stable always requires known protocol. If an existing standalone
Empty issues a generation, its old complete state remains unchanged while the
higher issued floor denotes the unfinished managed join. Its terminal/completed
replacement persists managed history. Every snapshot retains both records.
Header operation/time equality applies to **new/replaced** values; unchanged
partners correctly retain their earlier operation/time. For a nested GroupState,
its brokerTime matches header time; Empty/Deleted emptySince matches that time.
Counters/revisions are checked before admission and never wrap.

Offset commit/expiry vectors are strictly ordered by their complete encoded key
bytes (GroupId prefix, raw TopicId, then little-endian partition index bytes),
matching snapshot key ordering; duplicate keys fail. Numeric partition order is
not substituted for byte order: partition256 precedes partition1. The ingress
request-to-response mapping preserves client order separately from this journal
representation.

The owning coordinator serializes eligible-vector admission and establishes its
internal journal position before assigning each key's expected/new entry version.
Its bounded pending version projection includes earlier admitted mutations, so
two vectors cannot both promise the same next version. The group-state witness
records the state used for eligibility, not authority to overwrite a later group
transition. Normal commits apply even if the group changes while their storage
completes. Expiry's group-state witness likewise does not re-check eligibility
against a later assignment/protocol or wall clock; expected offset version/time
are its deterministic mutation preconditions, with pending commits excluded at
expiry admission. Topic-incarnation fencing closes/drains already-bound work
before its terminal fence is ordered, so no pre-fence command can publish after
the old UUID's fence. The independent oracle must cover both offset-then-rebalance
and an eligible offset's delayed terminal completion across group transition.

Unresolved internal outcomes pin exact segment/receipt evidence within the existing
intent-count and byte budgets until the catalog/caller resolves them. A snapshot's
per-value last operation is not a historical result index. Kafka client retries
carry no broker operation UUID and can create new internal operations; there is
no unlimited client-request deduplication claim. A still-unresolved operation may
not lose its proof during checkpoint/retention, and cannot be declared successful
from a later unrelated last-operation field. Topic fences retain their own exact
receipt coordinates for lifecycle recovery.

## Required logical catalog/inventory snapshot registry

This registry specifies typed logical records for fixtures/export/view closure;
it does not replace SQLite's transactions or declare an additional catalog WAL.
Each record uses the nested v1 field stream above. Physical SQL table/constraint
qualification remains a required L3 gate.

CatalogIdentity fields: 1 ClusterId:UUID; 2 BrokerUuid:UUID; 3 BrokerId:i32;
4 DirectoryId:UUID; 5 BrokerIncarnation:u64; 6 bootstrapStatus:u8 (1 Bootstrapping,
2 Complete); 7 schemaVersion:u32; 8 catalogRevision:u64; 9 producerIdHighWater:i64;
10 coordinatorMappingVersion:u32; 11 coordinatorBucketCount:u32;
12 internalTopicId:UUID; 13 producerIdleExpirationMs:i64;
14 offsetRetentionMs:i64; 15 lastSampledDurableBrokerTime:i64.
Also require the SQLite application ID at database-open validation; it is not a
Kafka identity. Producer allocator high-water advances before any ID escapes.
The fixed bucket layout includes every internal PartitionDefinition and cannot
silently change modulo when shard count changes.

TopicDefinition fields: 1 TopicId:UUID; 2 name:string; 3 configRevision:u64;
4 lifecycleStatus:u8 (1 Preparing,2 Active,3 Deleting,4 Deleted,5 Aborted);
5 lifecycleOperation:UUID; 6 lifecycleRevision:u64; 7 internal:bool;
8 complete TopicConfig; 9 counted PartitionDefinition records;
10 counted PreparedStorageReceipt records; 11 counted coordinator FenceReceipt
records; 12 cleanupProgress (counted CleanupEntry records); 13 assignedBrokerTimeMs:i64.
Name uniqueness covers Preparing/Active/Deleting; deleted/aborted identities remain
UUID-addressed, including released names. No partial partition set is Active.

TopicConfig fields: 1 cleanupPolicy:u8 (=1 delete); 2 compressionType:u8 (=1 producer);
3 timestampType:u8 (=1 CreateTime); 4 maxMessageBytes:u32; 5 retentionMs:i64;
6 retentionBytes:i64; 7 segmentBytes:u64; 8 segmentMs:i64;
9 explicitOverrideMask:u16 (bits0..7 match fields1..8; other bits zero).
The mask preserves configured/default sources for DescribeConfigs. Unsupported
enumerated settings fail; logical validation/default resolution belongs to authority,
not decoder invention. Retention sentinel -1 and zero remain distinguishable.

PartitionDefinition fields: 1 partitionIndex:i32; 2 leaderEpoch:i32;
3 replicationFactor:i16 (=1 in supported single-node state); 4 replicas:counted
BrokerId:i32 array (exactly one); 5 preparationOperation:UUID.
Cluster/Topic identity are inherited from the containing record, not a name.
Local shard number, LocalOwnerToken, socket address, and runtime task identity are
not durable partition identities. Distributed membership is a later schema slice.

PreparedStorageReceipt fields: 1 partitionIndex:i32; 2 preparationOperation:UUID;
3 formatConfigRevision:u64; 4 partitionStateRevision:u64; 5 partitionStateSHA256[32];
6 checkpointGeneration:u64; 7 checkpointSHA256[32]; 8 segmentGeneration:u64;
9 segmentHeaderSHA256[32]. This describes the exact identity-bound prepared empty
root after required real file/directory barriers, not a Boolean pretending to prove
sync. L2/L3 must compare these against actual files and assigned intent before Active.

FenceReceipt fields: 1 internalBucketIndex:i32; 2 deleteOperation:UUID;
3 internalTopicId:UUID; 4 commandOffset:i64; 5 sealGroupSequence:u64;
6 sealC:i64; 7 catalogDeleteRevision:u64; 8 segmentGeneration:u64;
9 sealEndPosition:u64. Every persisted bucket must be covered.
Partition-owner drain receipt is process-local evidence; a recovered Deleting
intent repeats owner drain against recovered identities instead of treating an
old LocalOwnerToken as durable authority. Deleted's atomic transaction follows all
required owner/coordinator terminal receipts, not an inferred empty cache.

CleanupEntry fields: 1 objectKind:u8 (1 partition root,2 catalog tombstone,
3 coordinator tombstone); 2 partitionOrBucketIndex:i32 (-1 for catalog identity);
3 status:u8 (1 Pending,2 Complete); 4 operation:UUID.
No client path/name is stored as GC authority. Exact UUID/inventory exclusion,
lease retirement, fsync publication and cross-reference proof govern removal.
The initial local-only registry has no remote-object kind or tiering claim.

## Gates and outstanding review decisions

Freeze numeric registries and complete golden fixtures before any v1 writer.
Independently reject missing fields, unknown required versions/types, duplicate
keys/IDs, malformed nullable markers, overflow/count bombs, invalid enums/reserved
bits, incomplete vectors, stale expected versions, floor regression and all five
retry-range truncation. Roundtrips alone are not the recovery oracle.

This proposal adds exact logical fields where KAS-4/5 deliberately deferred them.
It requires coordinated review of command/snapshot equivalence and catalog receipt
shape before implementation. Namespace/distributed fencing, static membership,
transactions, compaction, tiering and format migrations remain unsupported; no
extra fields silently imply those capabilities.
