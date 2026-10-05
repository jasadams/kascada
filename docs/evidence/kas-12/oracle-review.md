# Independent storage/state oracle

KAS-12 evidence, 2026-10-04. This is a test decoder and a finite conditional
persistence model. It is not an append engine, recovery implementation, client
compatibility result, filesystem power-loss test, or durability benchmark.

The oracle in [storage_oracle.py](../../../tools/storage_oracle.py) does not import
production Rust codecs, CRC code, or state replay code. The Python test oracle can allocate bounded
reference structures; it is not evidence for production memory-credit or CPU
quantum behavior. Fixture inputs in
[storage-v1](../../../tests/fixtures/storage-v1) are literal hex. For the initial fixed envelopes, the author
specified every field, width and ordering independently from the design before
production envelope code existed. Subsequent typed state/coordinator fixtures were
authored from the independently reviewed registry while Rust codecs were developed
in parallel; they were not copied from Rust encode output. [oracle-authoring.py](oracle-authoring.py)
preserves the one-time construction arithmetic and slow reflected Castagnoli
calculation; it requires a new scratch directory and is never run by tests.
These bytes were authored with explicit layouts and calculated checksums, rather
than copied from a production serializer. This is not a claim that the CRCs were
calculated by hand without a program. The external CRC check is the established
`123456789` check value `e3069283`; SHA-256 uses Python hashlib/OpenSSL 3.5.5 and
the literal `abc` known-answer vector. The same slow CRC reference is used by
fixture authoring and the Python decoder, so Rust's independent crc32c dependency
must cross-check the literal fixtures as an additional gate.

Storage scalar integers are little-endian; UUIDs are raw bytes. Kafka payload
integers retain their separate big-endian contract. Identities are respectively
16 repetitions of 01, 02, 03 and 04. Segment generation is 1, partition 0,
creation epoch 7, base/predecessor C 0 and no predecessor generation. The empty
checkpoint refers to segment 1 at sequence 0/position 160. Its own generation 2
belongs in the later PartitionState reference, not the checkpoint header's
revision field (the fixture revision is 1).

The first 24-byte EpochStart assigns epoch 7/start 0/catalog revision 9. Its
32-byte frame has ordinal 0 and kind 2. The 72-byte seal has sequence 1,
previous end 160, first ordinal 0, count 1, C 0→0, end 320 and epoch 7; the seal
frame has ordinal 1. The second group assigns epoch 8/revision 10, ordinals
2/3, sequence 2, previous end 320 and end 480. Seals count in ordinal numbering.
ProducerActivity separately encodes PID 11/epoch 2/offsets 0..3/activity 1/time
1000; ProducerExpire encodes its expected last offset 3/activity 1/time 2000.
Those standalone command fixtures do not establish valid paired native batches
or qualified producer-state replay.

The common snapshot header is 112 bytes; the empty-checkpoint payload is another
112 bytes, with all seven required TLV fields present, including empty epoch/
producer arrays and the zero-byte user coordinator snapshot. Header CRC protects
its payload CRC. The whole checkpoint SHA is recorded in oracle-results.json.
Header-only snapshot-header.hex is a fixture for the common header codec; the
Python full-snapshot decoder intentionally requires the referenced payload too.

CRC constants, as unsigned values:

| Fixture | Checksum offset | Value |
| --- | ---: | --- |
| segment-header | 156 | fe46b381 |
| epoch-frame | 24 | 8bc2a57f |
| seal-frame | 24 | 34bfe7e7 |
| commit-seal rolling group CRC | 64 | 250b6180 |
| snapshot-header payload CRC | 104 | 5e03ed22 |
| snapshot-header header CRC | 108 | 8f18694c |

Segment CRC covers bytes 0..155. Frame CRC covers bytes 0..23, 28..31, then
payload; the embedded CRC field is excluded. Rolling group CRC covers the
complete preceding frame(s), including their CRC fields, but excludes the seal.
Snapshot header CRC covers bytes 0..107. Snapshot payload CRC covers only payload.

Run from the repository root:

```sh
python3 tools/storage_oracle.py self-test
python3 tools/storage_oracle.py model-check
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/epoch-sealed-segment.hex --kind stream
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/empty-checkpoint.hex --kind snapshot
```

Twenty-three tests pass. They validate fixed widths/scalars/identities/reserved bytes,
literal CRC constants, 320 truncation positions across the first and second
groups, every single-bit byte mutation of complete segment/frame/seal/checkpoint
fixtures, impossible length rejection before payload checksumming, strict TLV
ordering/required flags and unknown optional fields. Native Kafka kind 1 is
explicitly unsupported. The initial-segment stream slice accepts only EpochStart commands and
requires group chains/ordinal/count/C/epoch/rolling CRC consistency. Complete
invalid headers (kind/version/reserved/kind-specific length) fail before
classifying an incomplete payload, and seal extents must fit their minimum
frame bytes without ordinal overflow. It cannot validate NativeBatch contents,
ProducerActivity pairing, catalog receipts, segment rolls or retention yet.
None of those missing checks may be inferred from envelope CRC success.

The finite model enumerates 383 append byte-cut/stage combinations and 21
file/rename/directory publication combinations. A complete persisted seal may be
adopted despite a lost callback, but that fact cannot prove a prior ACK. An ACK
requires successful synchronization and state application. The model additionally
samples zeroing each of 160 bytes in a second unacknowledged group behind an
already acknowledged prefix: 40 changed bytes fail closed; 120 already-zero
bytes leave the valid file unchanged. This is not exhaustive enumeration of all
possible byte subsets. A complete invalid group goes Offline instead of silently
truncating through a corrupt seal. Incomplete active tails may truncate to the
last valid seal; truncation synchronization/re-adoption synchronization are
requirements for the future engine, not syscalls performed by this oracle.

Declared assumptions are successful file synchronization persists written data
and required length, successful directory synchronization persists publication,
and subsequent append does not damage the synchronized prefix. Unknown syscall
outcomes permit persisted completion without a returned success. File contents
and name publication are independent; both barriers precede authority success.
The model excludes lying storage flushes, device loss, filesystem bugs, arbitrary
later bit rot and live copied roots. Actual buffered sector behavior, ENOSPC,
power loss, I/O error injection and L2 recovery require separate qualification.


## Typed state and normalized coordinator replay

The populated-checkpoint fixture contains PID11/epoch2/activityRevision5, next
sequence5, five retry ranges, broker high-water1000 and C7. Its oldest range
crosses Kafka's 2^31 sequence boundary: first2147483646/last0, offsets0..2;
subsequent single-record ranges carry sequences1..4/offsets3..6. Decoder checks
all five ranges, modular widths, recency/next sequence, PID order, epoch history,
count/length limits and producer time against the durable broker high-water.
Source generation9/sequence5/position2048 are standalone codec witness values;
there is no matching persisted native segment in this fixture and no recovery
claim. The fresh-partition-state payload separately pins segment1, generation
high-water2, checkpoint generation2 and the whole-file SHA of empty-checkpoint.
Pending roll is explicitly unsupported by that narrow state oracle.

Coordinator command/value schemas decode all required fields, nullable values,
UUIDs, statuses, nested GroupState/Member/Protocol/Offset/Fence records, and
canonical discriminated keys. A coordinator snapshot must retain both generation
and completed-state partners, their matching completed floors/status, all key
versions/tombstones and fences. There are no accepted opaque replacement-state
values. Only subscription/assignment/protocol metadata retain their declared
opaque client-byte meaning; their length framing is validated separately.

Protocols sort canonically by exact name and retain their client preference in
required preferenceOrdinal:u32. The oracle checks a complete ordinal permutation,
and a meaningful 65-protocol member case verifies that the 64-members/group cap
is not incorrectly reused as a protocol count cap. Protocol count/iteration is
bounded by the encoded input; per-snapshot group/offset/fence counts and aggregate
1024 members are checked before accepting state.

Eleven commands produce an independently authored exact snapshot with eight
records: issued-only fresh managed state; completed Stable state; an offset;
Empty; an older-admitted offset finishing after that transition; expiry version3;
recreation version4; issued floor1; terminal Deleted; a topic fence; and a two-key
standalone vector creating one exact unmanaged partner pair. Expected snapshots
after issued/completed and the final snapshot are literal bytes authored from
explicit state fields, not generated by the replay model. Command key literals
are separately supplied and validated against the typed command/entry identities.

The next standalone terminal command exercises Deleted with retained -1 floors
and zero rejoin timeout, checking exact normalization/snapshot closure. A separate
old missing-group revision0 witness arriving after a fresh Issued command preserves
the new managed partner; causal admission witnesses are not a second replay-time
membership decision. Stale key versions, stale expiry after recreation, missing
partner records, future witness revisions and second-entry failure are rejected;
the vector stages changes and publishes only after every entry passes. The atomic
failure fixture checks that the valid first entry leaves no state after the second
entry fails.

TopicFence state includes exact segment generation/seal sequence/end/command
offset/seal C taken from the supplied commit receipt. The oracle retains masked
offset keys; the durable fence is the authority for exclusion and safe future
cleanup. It does not claim to perform that GC or catalog lifecycle transaction.
The internal-checkpoint fixture embeds the typed final coordinator snapshot and
requires its commandOffset to equal C-1. Unresolved outcomes must retain their
actual journal/receipt evidence under the design budgets; per-value last operation
IDs are not an unlimited history or client deduplication index.

Additional commands:

```sh
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/populated-checkpoint.hex --kind snapshot
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/coordinator-final-snapshot.hex --kind coordinator_snapshot
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/coordinator-offset-expiry.hex --kind coordinator_command
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/internal-checkpoint.hex --kind snapshot
```

The replay model's supplied receipts and operation/state values are test inputs,
not real synchronized-log receipts. Missing append/recovery/catalog engines,
protocol eligibility decisions and actual power-loss behavior remain separate
gates; neither these modeled transitions nor passing codecs implement them.


The generation/publication submodel adds seven bounded states spanning an
unpublished candidate, durably reserved generation3, possibly persisted new
file, unknown authority publication, and completed publication. A durably
reserved generation is burned even when its file never becomes authoritative;
next allocation is above recovered high-water. An unpublished candidate with
no durable reservation and no escaped file is not asserted to have survived as
a burned reservation. Present orphan filenames cannot supersede canonical
inventory. This tiny submodel does not implement pending-roll resolution,
shared checkpoint-generation allocation or L2 filesystem reconciliation.

The EpochStart-only stream checks nondecreasing epoch numbers and positive
catalog revisions as structural chain conditions. It has no catalog authority
or installed-leadership witness, so it does not prove that an otherwise valid
EpochStart was authorized. That legitimacy check remains in the owner/recovery
contract. Standalone command/value parsing similarly does not perform live
protocol eligibility or installed-route/leadership checks.


Epoch history checkpoints use the reviewed KAS-6 canonical projection: the owner
removes older entries whose start is at or beyond a new epoch start, then appends
the new assigned epoch. Checkpoint epoch numbers and start offsets are both
strictly increasing; the decoder never silently repairs duplicate starts. A
separate projection test takes journal epochs7@0 and8@0 to [(8,0)]. The literal
projected-empty-epochs-checkpoint anchors that result to the matching two-group
EpochStart-only segment at generation1/sequence2/position480/C0. Its whole-file
hash is independently recorded. This does not authorize those epochs without the
catalog leadership witness already identified above.

The 65-protocol valid member is also preserved as member-65-protocols.hex.
Command parsing independently checks assigned operation/time equality, static
expected/new version arithmetic, command/entry kind and key linkage before
journal-state preconditions. The atomic second-entry historical failure has a
valid assigned version2/expected1 pair, so it exercises staged rollback rather
than merely failing structural/static validation before the first entry.


The journal model enforces logical aggregate identity/member ceilings across
successive commands as well as during snapshot decoding. A 65th group attempt
against 64 retained pairs is rejected without changing prior state. Its Python
reference allocations and full-map staging are not the production coordinator
resource plan: the model does not claim to qualify charged 32MiB representation,
work/scratch byte plans or CPU fairness. Those remain independently tested
production admission and later engine/recovery gates.


Final cross-slice closure: a checkpoint's first retained epoch start must be at
or before L, preserving the retained logical-start anchor. Checkpoint generations
cannot collide with segment inventory generations in the shared reserved
namespace. A Sealed inventory entry proves an actual positive committed group:
sequence>0 and end>=320. A bare empty header uses Preparing/Active sentinels,
not Sealed. An EpochStart-only committed segment may validly be Sealed at C0,
sequence1/end320. The oracle enforces these rules; malformed first epoch1 with
L0 is rejected without silently constructing a missing anchor.


The final independent review also checks both fence receipt coordinates against
the snapshot frontier: commandOffset<=snapshot.commandOffset and
sealC<=snapshot.commandOffset+1. A well-framed fence with original commandOffset9
but sealC12 inside snapshot commandOffset10 is rejected; an actual complete
committed-group snapshot cannot claim a fence from beyond its applied frontier.


Offset vectors use the frozen complete encoded-key byte order (including the
little-endian partition bytes), not just a duplicate-key check. Reversing the
two otherwise valid standalone entries is rejected before application. This
matches the registry's canonical form; internal canonical ordering does not
change the originating protocol response-position contract.
