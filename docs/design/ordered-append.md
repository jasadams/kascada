# KAS-16: ordered append architecture and resource plan

This is the L2.3 plan, below Serving. The [L2 plan](l2-implementation-plan.md),
[native log contract](log-durability.md), [ownership contract](ownership-metadata.md)
and [publication contract](storage-publication.md) remain normative. KAS-15's
final frozen qualification precedes source implementation. No listener, production
catalog, producer allocator, Kafka acknowledgement or Arcstream readiness follows
from an engine receipt.

## One consumed owner and one driver

Consume PreparedPartition into one owner-local AppendDriver and a bounded
AppendHandle. Precharge and spawn one tracked local driver task per partition.
The driver owns the PartitionOwner, canonical segment FileHandle/PhysicalDisk,
checkpoint/state pins, producer/epoch state, frontiers and both group slots.
The handle contains an immutable charged admission scope and bounded mailbox;
it cannot mutate partition state or open another append path. Rc<IoAdapter> is
immutable infrastructure, not Rc<RefCell<partition>>. There is no task per batch.

The concrete API direction is:

```rust,ignore
PreparedPartition::into_append_driver(self, epoch: EpochGrant,
    producers: KnownProducerAuthority, limits: AppendLimits)
    -> Result<(AppendHandle, AppendDriver), StartRefusal>;
AppendHandle::validate_native(&self, input: SharedBuffer, range: Range<usize>)
    -> Result<CpuReceipt, UnchangedInput>;
AppendHandle::submit(&self, batch: ValidatedNative, request: Binding,
    deadline: Instant) -> Result<AppendTicket, UnchangedBatch>;
AppendHandle::flush(&self) -> Result<BarrierTicket, Refusal>;
AppendHandle::read_committed(&self, request: ReadRange) -> Result<ReadTicket, Refusal>;
AppendDriver::run(self) -> /* owned tracked future */;
```

A submitted ticket proves bounded queue ownership, not assignment or commitment.
Only the driver accepts mutation admission: check deadline/binding/source scope,
preview producer transition, obtain the complete resource plan, then assign A,
producer projection and group membership. Refusal before that boundary returns
original ownership. Dropped tickets detach interest; accepted work drains or fences
Offline. Results retain reply/control credits until their actual consumers retire.
Shutdown stops submissions and drains already accepted groups and physical work.

ValidateNative retains the exact ingress backing/range and original routing claim
through CPU execution and proof retirement. Assignment/framing consumes that proof;
summary fields, CRC or a digest of unrelated bytes cannot substitute for it. A
foreign runtime, owner, root, assignment, configuration, epoch or source backing
refuses unchanged. Positive producer IDs enter only the checked known-producer
path; do not simply remove plan_assignment's current UnknownProducer guard.

## Durable authority and the epoch gate

EpochGrant is an opaque, non-forgeable authority capability with root/full identity,
operation/catalog revision, assigned leader epoch and current execution binding.
The initial epoch can be privately derived from PreparedPartition's opaque evidence
of its actual durable creation grant, when the requested epoch is exactly that
recorded creation epoch. Its use authorizes the initial EpochStart during Preparing;
it does not claim an Active catalog transaction or Serving.

A resumed owner with current epoch 9 and creation epoch 7 cannot derive authority 9
from volatile AuthorityInput or from its runtime binding. It requires an opaque
durably issued EpochGrant. Production issuance belongs to L3's committed metadata
boundary. A cfg(test)-only issuer may actually persist a bounded, versioned,
identity/root/revision/operation/epoch-bound qualification record with real rooted
file and directory barriers and strict reopen. No public claimed-durable boolean,
production qualification file, alternative catalog or dummy consensus framework.
Reopening retains immutable creation fields while separately validating current
assigned authority. Current runtime/assignment pins are execution witnesses, not
substitutes for persisted leader authority.

KnownProducerAuthority likewise comes from a future committed allocator/validated
state boundary. Qualification explicitly persists the chosen producer reservation
and identity/revision bindings before its use. A genuinely absent committed state
initializes through the existing reducer rules, including valid nonzero initial
sequence; a fixture does not invent precommitted retry history. Existing checkpoint
producer rows require validated committed-state provenance. Restrict initial
qualification to those genuinely authorized fixture IDs; do not advertise that
restriction as eventual Kafka unknown-producer behavior or fabricate InitProducerId.

The driver starts EpochPending. It writes EpochStart(authority epoch, start=C,
catalog revision) as its own command group, seals and fdatasyncs the segment, then
applies the already prepared epoch transition. Only then may native mutation
admission begin. EpochStart consumes no Kafka offsets. With a fresh g1 header at 160,
its 24-byte command plus 32-byte frame and 104-byte seal ends at 320, C stays 0,
first data ordinal 0/seal ordinal 1 and group sequence 1. Use the frozen L1 oracle.
Production phase remains Nonserving. Epoch changes close prior groups and require
new durable authority and their own committed barrier, never a mutable epoch flag.

## Membership, deadlines and complete companions

Keep exactly one in-flight group and one collecting group. In-flight includes
framing, ordered writes, synchronization and committed application. Freeze all
membership before its first write. At most 32 data/command frames are in a group;
the CommitSeal is additional. Native+matching ProducerActivity counts as two frames,
so a full idempotent group has at most 16 native batches. Count complete companions
before admitting the batch; never split the pair at the frame cap.

Close collection at 256 KiB of complete native batch bytes, 32 data/command frames,
oldest admitted batch + 1 ms, flush or a barrier. These are triggers, not required
allocation or minimum group size. Accept one legal oversized native batch intact
within topic/native/expanded/global budgets, with its complete companion/seal;
it becomes an exclusive oversized group. Overflow checks precede all allocation,
A assignment, ordinal advancement and file-position calculations.

The oldest deadline is set once. A collecting group waiting behind sync preserves
it; once overdue, freeze the whole already-ready bounded set and service it next,
without a new 1 ms hold or only taking its first batch. At most one count-accounted
collection timer per dirty partition; no timer on idle partitions. Bounded pending
duplicates attach to the existing admitted result, not a new append or activity
refresh. Committed duplicates use the committed five-range reducer history.

The existing 32 partition operation credits are aggregate across validation proofs,
producer effects, in-flight and collecting work. They are not 32 per slot or a
promise of 64 simultaneously admitted operations. Count the native scope operation
and companion effect according to their actual existing leases; do not create a
second local budget or waive either charge to fill both groups. Configured limits
may consequently make the collecting slot smaller while an in-flight group is full.

## Typed CPU framing without payload concatenation

Introduce a concrete owned FrameGroupInput, built only by the driver from checked
admission. It contains the immutable append scope, up to 32 frame descriptors,
owned ValidatedNative sources, exact offset/ordinal/epoch assignments, typed
PartitionCommand values, companion-to-effect indices, prior seal/frontier and a
precharged header output backing. Producer effects remain owner-local; the worker
receives immutable expected fields, not mutable producer entries.

A single group worker uses the existing typed source-bound CPU pathway. It assigns
native headers using the validated header logic, encodes zero-reserved frame and
command bytes, computes each frame CRC, rolling group CRC, exact co-located seal
and a whole-image SHA256 useful for receipt/readback binding. The image digest does
not replace checksums, structural validation, identity proof or actual fsync.
The opaque FramedGroup owns its exact sources, fixed header backing, piece table,
all proofs/credits and immutable group context. Neither it nor AssignedNative is a
commit receipt. Worker submission/completion verifies the same scope/source and
current execution binding, including the producer command/native companion match.

Preserve compressed bytes as readonly source views. Combine a native frame header
and assigned Kafka header into a 93-byte prefix, then refer to source[61..]. Combine
a ProducerActivity with its frame header into 80 bytes. A seal occupies 104 bytes.
There are at most 65 immutable positioned pieces (two per data frame plus one seal)
and at most 3080 header/seal backing bytes (32 * 93 + 104). Commands consume one combined
piece and can reduce these maxima. Original compressed native payloads are neither
concatenated into a second large buffer nor recompressed. This choice needs a narrow
owned readonly IoBuf/view adapter retaining the original SharedBuffer/range lease;
all view/control references are claimed before write, not cloned with new admission
inside the piece loop.

CPU turns have explicit 64 KiB byte and 128 fixed-cell bounds. Header/descriptor work
and every checksum/hash pass consume the budget; three algorithms visiting the
same slice do not count as one pass. Retain checked cursor state between turns.
Charge actual FrameGroupInput/output/worker/future/piece/terminal layouts by sizeof,
including discriminated arrays, alias controls and header allocation capacity.
Test full 32-frame and legal oversized images before writer activation. Extend the
independent native-frame/seal oracle first, and decode extracted none/LZ4 bytes
through the pinned real Java/librdkafka sources separately from the storage oracle.

## One preaccepted ordered IO chain and fair lanes

Add one concrete preaccepted append-parts permit: exact canonical FileIdentity,
root pin, explicit start/end, immutable pieces, reusable completion/helper waiter,
one write/sync execution lane and terminal representation. It serially writes the
known remaining piece/suffix, writes the seal last, waits for all writes and then
fdatasyncs that same segment. No next-group write overlaps this synchronization;
no ordinary admission occurs after its first write. Retain all accepted resources
through cancellation, Closing, driver errors and physical completion.

Reuse the authoritative transfer mechanism, extending it for readonly pieces rather
than creating a second append implementation. Add explicit same-job EINTR handling
for reviewed raw positioned-write opcodes only: unchanged prefix/offset on EINTR,
continue a positive short prefix and retry only the remaining suffix, never rewrite
previously completed bytes. Actual synchronization errors remain terminal; no
transparent fdatasync/fsync EINTR retry is permitted. The existing opaque never-dispatched
marker remains the only helper-admission retry proof; ResourceBusy strings/kinds,
EIO/ENOSPC/EDQUOT and uncertain errors do not authorize replay. Do not generalize
EINTR retry to rename/publication/custom callbacks. Qualification must distinguish
real short syscalls, controlled injected errors and actual signal-induced EINTR;
no injected opcode result is evidence of physical kernel interruption.

A shard scheduler owns at most two active sync lanes, one per partition, and visits
ready partitions fairly with bounded work per turn. Collection is not itself an
active sync. Precharge a bounded ready-queue slot and all per-group terminal/IO
representations before batch admission; an already accepted ready group waits for
its lane without fresh ordinary reservation after mutation. The lane can be lent
serially to one complete job. Do not reserve two active sync jobs for a partition's
in-flight and collecting slots, or create an unbounded queue of partially reserved
jobs. The existing dynamic IoAdapter API needs this narrow reusable-lane admission
boundary; exact typed plans must still verify owner/root/identity on acquisition.
Polling helpers can physically delay another partition behind a slow sync; fair
logical scheduling is not a promise of independent media or syscall completion.

## Disk, effects and publication

Every extent includes native bytes, 32 bytes per frame, full commands and 104-byte
seal. Reserve ordinary Segment growth only, without another object credit. The
initial g1 object remains one canonical PhysicalDisk. Seal overhead is reserved
once for each dirty group; batch additions merge exact deltas, not per-append
linked lease chains. Emergency recovery capacity remains unavailable to ordinary
append. Arithmetic and complete-plan impossibility are checked before assignment.

The current GrowthPermit borrows PhysicalDisk mutably; it cannot simply be held
for a collecting group behind an in-flight async job. Add a narrow noncloneable
owned pending-growth reservation bound to exact FileIdentity/budget/class and
expected ordered extent. It remains refundable while that group's write plan is
never attempted. Immediately before first write, validate/merge it into the one
physical ledger without new admission. Unknown/partial writes retain the complete
admitted extent. A logical rollback or truncate is not a disk refund; later KAS-17
physical truncation/reconciliation needs its own exact witnessed boundary.

Store up to 32 ordered typed frame/effect mappings and bounded receipt slots.
ProducerActivity is immediately adjacent to its NativeBatch; reducers bind producer
incarnation/version, modular sequence/range, offsets, timestamp, activity revision
and assigned broker time. Preview and reserve effects before acceptance. Precharge
an owned EpochStart effect before write: calling today's begin_committed_epoch
after synchronization would acquire new Epochs credit and violate complete-plan
publication. Epoch history also needs genuinely owned charged backing for the
driver; do not create a self-referential struct, leak a boxed slice or duplicate
borrowed-reducer semantics. Extract the existing checked transition logic into an
owned planning/publication seam while keeping its qualified rules shared.

After actual fdatasync, recheck current authority/binding/root and publish effects
in frame order, then D/C, committed range descriptors and eligible engine receipts.
No reader observes partially applied effects or A. Fixed group size bounds the
publication turn; larger future command vectors need a precharged staging delta
and atomic visible swap. If post-sync publication fails, fence Offline and recover
the durable group; do not undo data or allow a later group to skip it. Preserve
failed group images, effects, root/file/disk pins and terminal outcomes for exact
reconciliation. No waiter cancellation can remove an admitted speculative middle.

## Committed readback and smallest implementation sequence

Readback captures L/C plus a bounded committed seal/range descriptor, root/file
pins and checked byte bounds. It excludes every speculative tail and returns whole
native batches without storage envelopes, including a containing batch when its
first offset precedes the request. Use bounded reads/validation/copies or readonly
views; charge retained readback bytes/control until readers finish. No index can
authorize visibility. Initial descriptors are bounded to the retained segment/group
scope; reaching capacity refuses new admission until a reviewed snapshot/index
maintenance slice exists, rather than allocating unbounded history.

Implement in this order:

1. Freeze the independent native/companion/seal oracle and literal cases. Complete
   opaque initial/resumed EpochGrant and known-producer qualification provenance.
2. Implement FrameGroup typed worker/image and readonly source views; qualify source
   substitution, bindings, CRC/hash, 32-frame/oversized bounds and unchanged refusals.
3. Implement the single preaccepted piece/sync chain, reusable fair lane boundary,
   owned pending growth and precharged epoch effect/backing. Qualify each separately.
4. Add consumed-driver/mailbox lifecycle, EpochStart gate and one-group commitment;
   then collection/deadline preservation and one-in-flight+one-collecting scheduling.
5. Add bounded committed readback and exact producer duplicate/result attachment.
   Verify effects/frontiers/receipts against independent stored-image decoding.
6. Run real delayed write/sync, short/EINTR distinctions, cancellation/Closing,
   quota/headroom/true isolated ENOSPC, two-partition fairness and drain tests; actual
   process-kill/lost-result fixtures; both Compio backends and constrained matrices.

Production metadata issuance, complete recovery/roll/checkpoint maintenance and
Serving are separate later gates. Process crash evidence preserves kernel cache;
physical power-loss qualification remains conditional on the declared filesystem
and device stack. Performance figures require actual measurement; 1 ms collection
is not a producer acknowledgement latency promise.
