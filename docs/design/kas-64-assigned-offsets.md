# KAS-64: assigned consumer offsets

Initial design-only boundary: base `e5c4425c83498bb748fdcb8f24f348fb1759ddf8`.
That design was independently approved before implementation. The canonical paths
and exact API ranges are now implemented and qualified by both focused and
default-parallel backend matrices; current
results and historical failures live in the [acceptance map](../evidence/kas-64/README.md).
The original pre-implementation gate and later affected reviews remain historical
provenance, not a current prohibition on the authorized implementation.
The current live issue, comments and relations retain KAS-25 as completed prerequisite
and KAS-26/65/28 as downstream consumers. Signing and ticket elapsed limits are retired.

## Outcome, ownership and prerequisites

Explicitly assigned consumers discover a coordinator, asynchronously commit eligible
ordinary offsets through the canonical internal log, fetch committed offsets and
resume after a production catalog-backed restart. No JoinGroup prerequisite, managed
membership implementation, transaction API or user-topic deletion/recreation is added.

KAS-25/63 establish the canonical command/snapshot/replay/resource foundation, with
supplied-authority qualification limits preserved in their maps. This ticket must
exercise production bootstrap/catalog authority rather than relabel those fixtures.
Catalog schema already persists the fixed bucket count and mapping version 1;
`CatalogView::coordinator_mapping_version` returns the schema-constrained version.
Bootstrap already creates/recovers every internal partition with catalog receipts,
`KnownProducerAuthority`, canonical `AppendHandle` and the storage serving barrier.
There is no need for a new journal, database or provisioning subsystem.

Initial owned implementation paths (extend explicitly if discovery requires it):
`src/protocol/coordinator.rs` (new), `src/protocol/{mod,codec}.rs`,
`src/bootstrap/coordinator.rs` (new), `src/bootstrap/{mod,network,owner}.rs`,
`src/coordinator/owner.rs` for bounded immutable projection and admission seals;
`src/storage/append/driver.rs` for canonical semantic intent/admission integration;
`src/storage/append.rs` for crate-private intent/query facade exports;
`src/storage/append/driver/tests.rs` for mailbox fixture and seal/query tests;
`src/bootstrap/coordinator_tests.rs` and `src/bootstrap/coordinator_lane_tests.rs` (new), `src/protocol/coordinator_tests.rs` (new),
`src/replies.rs` plus `src/replies/coordinator_tests.rs` for cooperative reply initialization,
`src/bootstrap/produce_tests.rs` for existing pinned-Java helper visibility,
`src/bootstrap/{tests,metadata_tests}.rs` for immutable discovery fixture fields,
`tools/consume/AssignedOffsets.java` and `tools/consume/assigned_offsets_oracle.py` for actual sealed-disk readback;
`docs/evidence/kas-64/**`, this design and a narrow planning status link.
No catalog schema migration is planned. Exact test helper paths will be recorded
before implementation, following the existing SHA-pinned Java dependency tooling.

## Invariants and failure behavior

* SHA-256 over exact UTF-8 GroupId, first eight bytes unsigned big-endian modulo
  persisted bucket count, chooses an internal partition. Placement then chooses
  its current owner; changing shard count cannot change bucket identity. Empty
  group ID remains valid. Full GroupId is the state key; collisions share a bucket.
* Listeners parse, resolve immutable catalog topic incarnations, route and encode
  ordered responses. They own no mutable offset/group cache. Only the bucket's
  canonical shard owner decides eligibility and creates/adopts journal work.
* A mixed commit returns errors for invalid entries and atomically commits one
  sorted vector of all eligible unique keys. Every occurrence of a duplicate key
  gets INVALID_REQUEST; other entries remain eligible. Preserve input response
  order via a paid ordinal mapping; never silently split the eligible command.
* Success follows the exact canonical committed receipt. Timeout/lost connection
  removes response interest, not accepted operation custody. A storage unknown
  cannot be converted to success or definite failure. Readback uses committed
  state, never the speculative reducer projection.
* Negative generation is eligible for missing/completed Empty state with no
  unfinished issued generation before member-ID validation (including nonempty
  member IDs); the explicit unsupported static-instance exception still applies. Never turn managed/transitional
  state into standalone state. Static instance IDs are rejected explicitly with
  UNSUPPORTED_VERSION. Managed generation/member requests receive the declared
  precise membership/generation errors; they do not activate JoinGroup support.
* Only admitted eligible keys enter pending tracking. RequireStable returns
  UNSTABLE_OFFSET_COMMIT for those keys during ordinary writes; invalid/duplicate
  keys do not contaminate stable reads. Null fetch selection enumerates current
  stored live offsets; empty selection returns none; absent/expired/fenced/current
  incarnation mismatch returns offset -1, leader epoch -1, metadata empty string (Kafka missing sentinel). Stored null and empty metadata
  remain distinct and are tested separately.
* Backward offsets and supplied epochs are retained, not clamped to user-log tails.
  Metadata null and empty remain distinct. All request, vector, response, waiter,
  pending-key and CPU/copy representations are paid before allocation/admission.

## Concrete integration

Extend immutable discovery with catalog internal identity, mapping version and
bucket count and its existing stable routes. FindCoordinator checks group key type
and live route availability, returning the accepting listener's advertised host/port
and broker ID. Both shard owners belong to the same broker; discovery must not
invent a broker per shard. Unsupported transaction key type is refused explicitly.
Activate exactly FindCoordinator2/3, OffsetCommit8 and OffsetFetch7 only once their
complete canonical paths and tests exist. Flexible headers/body tags follow the
pinned schemas, including response header tags; unknown tags are bounded/skipped.

Use a small coordinator-specific owner operation, not a generic job framework.
Existing `Owner::serve` awaits `execute` to completion; awaiting durable append there
would prevent a concurrent fetch from observing pending ordinary keys. Instead,
preclaim one bounded accepted-commit lane per internal bucket. A commit request
uses the slot only until admission: ask the canonical actor to capture its exact
pending projection, perform group checks,
resolve eligible keys against the immutable current topic view, prepare paid
response/result custody, encode the entire command and submit it. Return an
immutable cross-shard completion handle; the canonical owner's loop retains and
polls the local append ticket while continuing control/read/drain progress.
The listener awaits that completion through the existing response ledger.

One outstanding protocol mutation per bucket is sufficient for this slice and
bounds all pending state. Additional commits receive retriable bounded admission
pressure (COORDINATOR_LOAD_IN_PROGRESS, retriable) rather than queueing unlimited work. The lane remains occupied through
CPU qualification and append completion. Group checks/entry-version derivation
and submission are serialized by this lane AND sealed by the canonical actor
against its exact pending root/version, admitted group revision and binding.
Encoding/CPU completion must return that seal; a changed projection rejects or
re-prepares before acceptance, never submits stale expected versions. A listener
pre-read is not admission authority. This requires a small typed coordinator-intent
request in the existing append driver, not a second append path. There is no other supported
coordinator mutation endpoint. Future managed operations must use the same owner
serialization boundary; they cannot mutate a listener projection. Checkpoint/rebase
changes representation, not group semantics. Read tickets pin canonical committed
roots; bounded group/offset iteration must expose no root mutation authority. Query-root pins and response backing stay charged through
serialization and are released on completion/drop. Fair polling rotates bucket lanes;
shutdown drains each accepted lane without starving independent read/control work.

Prepare command bytes with the existing typed codec/native command planner;
validate native bytes and qualify the coordinator command through existing paid
CPU jobs, then `AppendHandle::submit_coordinator` with exact binding/deadline.
Large sorting/encoding/projection enumeration must use cooperative bounded turns
or existing CPU work, never a whole 1MiB synchronous shard turn. Exact staging
peak includes raw frame, ordinal/key tables, typed command/native output, validation
scratch, pending-key backing, result cells and retained query roots. Admission
refuses before publication if the whole vector or response cannot fit configured
limits (oversize eligible command: INVALID_COMMIT_OFFSET_SIZE).

Assign operation identity from the production catalog boot incarnation, internal
bucket identity and a bucket-local checked sequence. Reserve/burn the sequence
before asynchronous preparation; catalog boot incarnation changes durably on every
restart, so a reset local sequence cannot reuse a prior operation. Cancellation
cannot reuse it and exhaustion
refuses. Never derive identity solely from correlation ID. Assign one nonnegative
broker timestamp using max(current wall time, recovered durable broker-time high
water) at the canonical owning actor, preserving existing expiry authority; wall
clock rollback must not invent accelerated expiry. Persist it in frozen typed fields.
Increment each key's entry version from its exact sealed canonical pending
offset version, with overflow refusal. Pending equals committed only when the
owner proves there is no earlier pending mutation for that key.
No new on-disk record type or second fold is needed. Original operation/time, topic
incarnation, metadata and supplied epoch must survive independent disk readback.

Before admission failure, refund all temporary custody and leave no pending keys.
After admission, owner retains completion/pending/result custody even if the listener
or client disappears, and releases it only on actual terminal append result.
Shutdown stops new admissions, drains accepted lanes through existing append stop
semantics, and resolves/abandons responses without prematurely refunding I/O state.
Unknown publication leaves the canonical actor's existing recovery/refusal authority
intact; this adapter does not retry a command automatically or infer failure from
lost response. RequireStable checks pending-key membership and captures committed
root on that same owner turn, giving a precise read linearization point.

Null selection pins one committed root throughout bounded internal iteration and
returns the entire fitting current-incarnation selection or a truthful bounded
error: OffsetFetch7 has no continuation and cannot silently truncate. Pending
ordinary keys are checked independently, including keys absent from the captured
committed root; RequireStable=false reads only committed state. Pending markers
are transient accepted-work custody, discarded on process restart; only qualified
replayed command/snapshot state becomes the recovered authority.

Concrete work scheduling: actor capture seals a paid intent; subsequent mutation
admissions for that bucket remain gated while a resumable cursor builds sorted
entry/ordinal backing and typed/native bytes in configured cooperative byte/cell
turns, then existing CPU native/coordinator validation runs. The actor verifies
seal+binding before canonical admission. Queries, drain and cancellation remain
pollable between turns. All cursor/output/scratch/pending/result backing is
reserved before building, and no source allocation/publication precedes completed
qualification. No unbounded sort or whole-input zero/copy is hidden on the shard.

Pinned Kafka eligibility accepts negative generation for Empty before member
validation; Kascada retains managed-history flags rather than overwriting them.
Otherwise preserve precise member-before-generation precedence and transitional
errors. The approved nonnull-static-ID refusal and duplicate-key INVALID_REQUEST
are explicit declared Kascada semantics, not a claim Kafka's map-collapse behavior
matches them. Metadata semantic size uses Java UTF16 code-unit length (null allowed)
separately from paid UTF8 bytes; per-entry oversize errors survive alongside storage
errors. An all-invalid vector performs no append. Storage errors map to coordinator
availability/ownership errors, never overwrite prior invalid-entry outcomes.

## Alternatives and unresolved implementation checks

Rejected: SQLite offsets, listener caches, direct file writes, hash modulo shard
count, per-entry journal writes, waiting for disk inside the only owner control
slot, and unbounded tasks/retries. A generic distributed coordinator transport or
managed membership engine is unnecessary for this outcome.

Before coding verify the exact catalog boot/time accessor and paid completion primitive;
if a small coordinator-only cell is required it stays bounded by the one-lane
contract. Verify Kafka's precise error precedence and member-bearing negative
requests against pinned source before encoding those branches. These are in-scope
implementation decisions, not permission to relax eligibility. A truly additional
foundational subsystem must be reported before expansion; none is established by
current discovery. Existing historical UNKNOWN failures remain UNKNOWN.

## Planned evidence and completion

All checks below are planned, not completed evidence; this phase ran only staged
whitespace and local-link validation. No implemented API or runtime pass is claimed.

1. Independent architecture/failure review of this staged design before production
   edits. Record any concrete corrections and exact owned-file extensions.
2. Codec/schema golden tests for all four advertised versions, malformed/tag/count
   bounds and exact response shape; independent SHA mapping vectors across shard
   count changes and actual two-bucket/two-owner/two-listener discovery.
3. Mixed eligibility, duplicate occurrences, atomic sorted vector/client order,
   unmanaged/managed/transitional refusal, backward values, metadata null/empty,
   missing/expired/current-topic values, null/empty fetch and RequireStable ordinary
   pending keys. Delayed write/sync, lost reply, pressure/refund and drain establish
   the actual canonical branch and exact receipt/readback boundary.
4. Pinned Java3.4 manual assignment and Flink-style asynchronous checkpoint commit
   calls, actual callback timing, fetch, production broker close/reopen and independent
   native/snapshot durable oracle comparison, both Native and Polling. No client
   configuration changes hide incompatibility and no mock substitutes for restart.
5. Fresh fmt, locked all-target check, project preflight Clippy, focused cases then
   both default-parallel `--no-fail-fast --all-targets` matrices with exact artifacts,
   source/runtime manifests, exits/counts and retained failure inventory before repair.
   Use the queued foreground build helper and assigned KAS64 target only. No quota,
   stack, cache cleanup or assertion/deadline weakening.
6. One current acceptance map, independent final exact-diff review, staged whitespace
   and handoff to the orchestrator. This worker stages only; no commit/push/PR/merge.

Pinned primary Kafka3.4.0 references:
[FindCoordinator request](https://raw.githubusercontent.com/apache/kafka/3.4.0/clients/src/main/resources/common/message/FindCoordinatorRequest.json),
[response](https://raw.githubusercontent.com/apache/kafka/3.4.0/clients/src/main/resources/common/message/FindCoordinatorResponse.json),
[OffsetCommit request](https://raw.githubusercontent.com/apache/kafka/3.4.0/clients/src/main/resources/common/message/OffsetCommitRequest.json),
[response](https://raw.githubusercontent.com/apache/kafka/3.4.0/clients/src/main/resources/common/message/OffsetCommitResponse.json),
[OffsetFetch request](https://raw.githubusercontent.com/apache/kafka/3.4.0/clients/src/main/resources/common/message/OffsetFetchRequest.json),
[response](https://raw.githubusercontent.com/apache/kafka/3.4.0/clients/src/main/resources/common/message/OffsetFetchResponse.json),
and [GroupCoordinator eligibility](https://raw.githubusercontent.com/apache/kafka/3.4.0/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala).
Local contracts: [ownership](ownership-metadata.md#group-coordinator-and-durable-consumer-offsets),
[codec registry](coordinator-codec-registry.md), [compatibility](mvp-compatibility.md),
[KAS-25 qualification](../evidence/kas-25/README.md),
[KAS-63 snapshots](../evidence/kas-63/README.md). Broader downstream transaction
work remains approved separately; this slice does not redefine MVP scope.


### Implementation refinement: canonical pending reads and metadata profile

The adapter does not maintain a pending-key cache. A canonical query request pins
committed and admitted-pending roots together in one actor turn. RequireStable
compares exact key versions/status across those roots, including absent committed
keys; an enqueued stale/refused proposal never becomes unstable. The one paid lane
retains only accepted operation/response custody. Restart restores only canonical
committed/replayed state, not transient adapter markers.

Independent review approved the existing narrower stored-metadata profile: retain
configured/frozen 4096 UTF8 bytes and Kafka semantic 4096 UTF16 code units as separate
per-entry checks. Either breach returns OFFSET_METADATA_TOO_LARGE for that entry;
other valid entries remain eligible. Only whole eligible command size refusal is
INVALID_COMMIT_OFFSET_SIZE; transient pool/count pressure remains retriable. This
is a declared supported profile, not an assertion that Kafka uses the same byte cap.

Flexible tagged structures use a cooperative cursor with bounded per-turn tag
work, preserving arbitrary schema-valid unknown tag counts within the charged
frame. Duplicate/unsorted IDs remain malformed. Empty-topic and partition
iteration yield even without metadata payload. Metadata validation walks at most
65536 UTF8 bytes per turn; dense-tag/empty-topic progress tests bind these paths.

The concrete lane stores one commit future and one query future per canonical
bootstrap Entry, both paid before boxing. Owner::serve polls one lane per executor
poll in rotating order; finite registration sweeps do not spin parked I/O. Closing
stops admission and drains these futures. A prepaid immutable completion cell and
terminal drop guard retain result custody after listener cancellation. The response
ledger reserves the exact commit response size before dispatch; readonly queries
prepare exact-sized ledger output after their paid captured-root serialization; owner staging and
ledger output are both paid during their overlap. Only the reviewed FindCoordinator2–3, OffsetCommit8 and OffsetFetch7 ranges are
advertised for qualification; completion still requires the current evidence map.

Review corrections: missing group with nonnegative generation returns22; supplied
leader epoch below-1 returns per-entry INVALID_REQUEST42 before typed qualification,
preserving valid siblings and the frozen codec. Kafka passes such negative epochs
through; this is an explicit narrower stored profile. Duplicate detection uses
exact wire topic name+partition even for unresolved names before separately sorting
eligible encoded UUID/little-endian partition keys. Owner lane polling precedes
ready control/data selection, and every owner work iteration yields, guaranteeing
finite service under sustained ingress.

Affected-review correction batch: stored metadata byte eligibility uses the minimum
of configured metadata bytes and the frozen codec field ceiling4096, independently
of Kafka's4096 UTF16-unit semantic ceiling. An8192 configured ceiling does not
widen the persisted format. Each offending entry gets12; valid siblings remain
atomic. Existing Empty groups still validate member identity for nonnegative
generation (unknown member25), distinct from truly missing groups22.

The owner-local select_work function is the actual production readiness selector;
a regression supplies always-ready control and data and proves jobs run first.
The independent late-lane test retains the32-empty-slot bound. Intent submission
consumes unaccepted proof custody on immediate refusal, returning only AppendError;
accepted requests retain proof custody in the canonical mailbox. A real two-owner
same-version cross-bucket test complements the whitebox/stale-root negatives.

The Java fixture prints flushed submitted and callback markers while normal poll
drives callbacks. The parent holds the actual canonical sync, observes submitted
and sync-entry, proves no callback during the hold, releases, then requires the
actual success callback and fetch. Production client defaults stay unchanged. The
disk oracle emits all observed commands/offsets before comparison and binds every
segment's cluster/topic/broker/directory/partition to production catalog authority.
Current default-client extra-command behavior remains unqualified until runtime.

Qualification activation boundary: advertise only FindCoordinator2–3, OffsetCommit8
and OffsetFetch7 after complete paths are present, under fresh affected review
before actual-client execution. This is qualification activation, not a completed
compatibility claim. A same-bucket same-version test encodes B's captured operation
with A's admissible time under unmodified opaque A seal; distinct captured IDs,
exact Invalid, unchanged A/C and paired roots isolate operation binding. The real
foreign-bucket proof/scope test remains separate.

Owned support extension: src/protocol/tests.rs updates the independent literal
ApiVersions response and exact registry assertion for the three newly activated
ranges. No other API range changes.

Frozen48-case inventory: both drivers20/24 pass; Java oracle, injected-sync-result
observation, oversized prefix fixture startup and old legacy ApiVersions lengths
failed identically. No production defect is established by these failures.
Owned fixture extensions before repair: tools/consume/observe_assigned_offsets.py,
src/bootstrap/coordinator_wire_tests.rs, and cfg(test) src/io/append_parts.rs sync
result observation. The latter proves an injected synchronization-result EIO,
not an actual kernel EIO. ApiVersions schema lengths are74/78 for v0/v1–2.

The transparent test TCP observer uses the existing independent bind/advertise
seam. It preserves every request/response byte, connection+correlation identity,
fixed connection/frame/byte/thread limits and finite joined cleanup including
half-close/failure. Independent wire decoding derives every successful commit
vector and post-restart fetch expectation before comparing canonical native
commands and final versions; no expected value is learned from stored offsets.
Explicit17/29 checkpoint metadata must occur together in one sealed command before
normal poll/close auto-commits. No client setting or production tracing changes.
Independent decoder support path: tools/consume/assigned_offsets_wire_oracle.py
owns only literal Kafka commit/fetch wire decoding and successful-request ledger;
the existing assigned_offsets_oracle.py retains native/catalog authority checks.

The unchanged canonical tuple comparator is named locally so a cfg(test) ordering
regression invokes the exact production comparator and cooperative sort, checking
independently encoded/decoded keys for partitions1 and256. No ordering behavior
changes. The final real fixture uses the existing2 user+2 internal partition baseline,
100 mixed0/3 entries and1024 duplicate occurrences under unchanged defaults; only2
eligible keys reach disk. The attempted16-user profile is preserved as failed
historical evidence, not a tested capability.

Affected-review followup: every successful wire/native vector operation must equal
the exact catalog incarnation independently read after that lifetime closes and
before the next restart, not merely lie below the final boot. Closed-lifetime
authority.json pins all stable identities plus mapping/count/incarnation. Legacy
ApiVersions now asserts the complete independently constructed74/78-byte response,
including all ten tuples and v1/2-only throttle, with no flexible tags. The observer
allows at most12 connections/24 forwarding threads: four second-lifetime clients
can each use separate bootstrap/coordinator/leader connections (Kafka3.4
AbstractCoordinator.java817–823 explicitly assigns a separate coordinator Node).
The frame/byte bounds and joined cleanup are unchanged.

Second frozen inventory: both drivers23/25 pass, with unknown-result shutdown
expectation and prefix startup still failing. Driver::run consumes terminal I/O,
fences/fails replies and returnsOk (driver.rs3619–3651); DrainReport.failure is a
supervisor/task/join domain, not a partition-offline flag. The corrected fixture
requires exact15 or actual closed transport (never treating timeout as close),
subsequent same-bucket refusal and no speculative fetch, unrelated bucket progress,
then clean supervisor drain with exact byte/count refunds. Unknown sync outcome
does not assert bytes can never be durable/replayable after reopen. No production
behavior change. Prefix resource analysis remains pending before another count.

The resource correction follows a source impossibility bound, not trial quota
increases: unopened_handle retains four Native items per FileHandle (SharedFd,
CloseJob box, CloseControl backing, FileCore backing); aliases charge0 items.
PreparedPartition retains three files plus its DirectoryHandle's FileHandle;
CanonicalCustody retains these descriptors through its PartitionCustody/inventory.
Thus18 partitions require at least288 handle items against the default256 Native
items before fixed overhead. This does not identify the exact throwing quota or
claim a FileJobs leak. Reusing the already exercised four-partition baseline keeps
physical costs unchanged while100 requested keys and1024 duplicate occurrences
still exercise topic interning, bounded ordering and exact mixed response order.
Both fixture cases assert all memory pools and count budgets return exactly zero.

Third frozen inventory: both drivers24/25 pass; the prefix fixture now reaches a
host response-read WouldBlock then SIGABRT. One unchanged-artifact Native diagnostic
with RUST_BACKTRACE=1 proves the FIRST100-entry mixed request stalls, before1024
expected duplicate refusals. No lost wake, CPU cause or production fix is assumed.
Owned diagnostic support is confined to cfg(test), env-gated constant phase markers
in src/bootstrap/coordinator.rs; KASCADA_KAS64_DIAGNOSTIC distinguishes diagnostic
execution from qualification. No per-entry logging or behavior/limit/deadline change.

Readiness correction proposed for independent review (before source edits): the
phase diagnostic stops between duplicate marking and canonical sorting completion.
Astra's finite-sort audit finds an independent concrete owner scheduling defect:
a child self-wake can be consumed by an empty-tail registration sweep, leaving the
child unpolled. This does not establish the exact timed diagnostic interleaving.
Owned correction paths are bootstrap/owner.rs and coordinator_lane_tests.rs;
bootstrap/coordinator.rs will only lose the diagnostic markers after approval.

Use one fixed, paid Arc-backed child Wake control per Owner, preclaimed during
Owner::new before publication. Its lease charges the control, Arc counters/alignment
and retained child-Waker representation; existing paid future/receipt storage owns
its Waker slots. Arc clones allocate nothing. The control contains an AtomicBool
child_dirty and a short Mutex<Option<Waker>> for the current executor parent.
The child Wake sets dirty with Release and forwards a cloned parent Waker outside
the lock. Synthetic bounded-sweep wakes invoke the parent directly and never mark
dirty. No per-poll/per-wake allocation, mutex across await, task migration, or
per-job ready queue is introduced. Waker aliases retain the paid control until
actual last alias drop, including cancelled jobs and late completion receipts.

Before polling jobs, update the parent registration (retire the replaced Waker
outside the mutex). At a NEW finite sweep, clear dirty with AcqRel swap BEFORE
polling any child. Every active lane is then polled once in that sweep; at most32
slots and one actual future per executor poll remain unchanged. At the end of a
sweep, Acquire-load dirty: if set, schedule another finite sweep; if clear, park.
Never clear dirty at sweep end. A wake after the load forwards a parent wake and
is observed at the next sweep start; a wake before the start-clear is covered by
that full sweep. A wake after its lane was scanned remains dirty for another
sweep. New accepted job installation marks dirty and wakes, without destroying
an unfinished sweep cursor. Several coalesced child wakes need only one further
full sweep. Parked I/O that emits no wake causes no further synthetic sweep after
registration, so there is no idle spin. Completion/removal leaves no indexed
readiness token; late wakes can cause one harmless bounded sweep and cannot poll
a replacement with stale authority. Graceful shutdown retains parent registration
while accepted lanes drain. After
those lanes terminate, and before Owner field destruction on any drop, detach the
parent, retiring it outside the mutex; surviving child aliases keep only paid
control,
not a live owner/task reference. No new generation or admission authority exists.

Regression evidence will drive actual select_work using a coalescing wake flag,
cleared BEFORE each permitted poll; never manually poll an unwoken selector.
Cover repeated self-yielding lane plus empty tail, multiple active lanes with
empty gaps and coalesced wakes before/after their slots, retained child-Waker
resumption, installation after a scanned slot, more than32 inactive slots, ready
control/data fairness, parked-I/O quiescence, detached late wake and exact credit
refund after final alias drop. Keep unchanged100-key/1024-duplicate stress and
all operation/fixture deadlines. Production source edits await this assessment.

The approved readiness direction is now implemented for affected code review.
The concrete Native charge is size_of<JobWake> + two usize Arc counters +
align_of<JobWake>, one item; Owner's existing size_of<Self> charge includes its
Arc/Waker fields. The control lease survives final owner destruction until the
last retained child alias drops. Initial dirty=true starts registration; clean
parked lanes do not restart scanning on unrelated ingress. Detach allows an
already-cloned in-flight parent wake but cannot acquire a new parent afterward.
The current selected inventory adds the coalesced-selector regression (26 cases
per driver); diagnostic markers are removed and historical diagnostics retained.
No runtime result is yet claimed for this correction.

Both first full default-parallel matrices abort without a terminal lib summary.
A single unchanged-artifact default-parallel nocapture diagnostic identifies the
existing two-listener pipelined transport test's stale ApiVersions3 compact count
assertion. The exact core thread proves abort during Broker/Foundation unwinding
through StopSignal and compio Remote::schedule AbortOnPanic. The in-scope fixture
correction in owned src/bootstrap/tests.rs derives compact count11 independently:
ten approved APIs plus the compact-array sentinel. Full framing, pipeline and
disconnect assertions remain; no production cleanup behavior is changed. The
existing transport case joins current27-case both-driver selection before fresh
final matrices. Original full-matrix lib counts remain UNKNOWN, not waived.

The transport oracle additionally constructs the entire82-byte payload from
independent literal ten-key/version tuples: correlation1, error0, compact count11,
empty per-entry tags, throttle0 and empty body tags, with header0. It does not
consult production APIS or observed output. The existing framed reader consumes
the declared payload length; full equality rejects truncation or extra fields.

Current completion evidence supersedes the dated pending qualification notes above:
27 selected cases per driver and both29-target default-parallel matrices pass
(815 pass,0 fail,4 ignored each), on the exact current reviewed source. Historical
failed inventories and diagnostics remain unchanged in the current acceptance map.

## CI49 age-roll investigation: controlled regression plan

Current CI49 fails the unchanged real Java recovery case at the age-roll wait.
The historical KAS-79 UNKNOWN is not a waiver. Two approved unchanged-artifact
observations do not reproduce it: exact Polling passes; default-parallel Polling
lib passes623/0/4. Both independently observe valid active1 then active3; context
also records one FileNotFoundError. This does not identify the CI failure cause.
Source inspection separately proves a reversible-capacity idle-liveness gap:
roll deadline is consumed, preflight pressure parks roll_admission_wait, budget
release has no wake, and only external work clears the park. That counterexample
must be distinguished from intentional coordinator no-anchor/counter-limit parking.

Owned extension BEFORE edits: src/storage/append/roll_trigger_tests.rs adds one
real-driver regression beside the unchanged external-work-resumption case;
src/storage/append/driver.rs gains only cfg(test) reached-boundary support in the
first phase. Existing design/evidence paths retain diagnostics. No production
retry correction is bundled with the initial regression.

Reuse the established two-content-source setup: real first automatic roll, actual
second committed native group, AutomaticOpen fixture gate, exact Checkpoint pool
exhaustion, and CachedFiles/frontier baseline. Add a one-shot test-only source
boundary reached ONLY after actual open_source reversible capacity refusal has
set the park. Installing that second gate while AutomaticOpen is paused proves
the refusal branch ran, rather than merely sleeping and assuming pressure. Gates
have finite observed-entry deadlines and release guards. The pool lease remains
held through this proof; checked refusal leaves exact committed A/D/C/source and
cached-file custody unchanged. Keep the original external Flush retry test intact.

Then release the refusal gate and exact pressure lease. Issue NO append, flush,
checkpoint, readback or query request until a finite idle-observation window ends.
Reading the local immutable frontier snapshot and sleeping does not wake the
actor. Stop only afterward, with bounded retirement polling: Stop precedes RollDue,
clears roll flags and closing excludes RollDue, so it cannot manufacture the roll.
Host-side independent format/CRC/header-chain inspection must find the actual third
source, exact sealed boundaries, unchanged checkpoint anchor, no pending_roll and
unchanged native content. The existing fixture requires all Pool/Count credits
zero after actual worker joins/descriptor closure. The old driver is expected to
fail the independent successor assertion after clean shutdown, not by hanging.

Selected first check after architecture approval: fresh fmt/locked all-target
check/project Clippy and artifact pins; ONE new regression on both drivers before
any repair. Preserve both red outcomes. Only after that evidence, independently
review a small existing-driver timer/admission correction with bounded retry CPU
and admission, reversible-prepublication custody/refunds, no extra append path,
no generic resource watcher, no busy loop, no speculative visibility, no retry
of unknown/fenced outcomes, and explicit preservation of permanent/no-anchor park
and owner Stop. CI49 causality remains UNKNOWN unless separately demonstrated.

Red-test refinement before edits: a cfg(test)-only fixed mailbox snapshot records
CommittedRoll only AFTER Core::apply_roll_publication succeeds; a read-only handle
getter neither enqueues work nor wakes the actor. Before installing the second
AutomaticOpen gate or submitting its content, require the first actual receipt
(old1,new3,C3, source1) within a finite window. This replaces the existing150ms
assumption as proof of current writer3. After the second committed source3 group,
AutomaticCapacityPark is reached only on exact AppendError::Pressure AFTER the
existing preflight park is set. No new production error taxonomy is introduced.
After credit release, poll only the fixed committed-roll snapshot/frontiers and
sleep until the finite idle window ends, then Stop/actual retirement. The decisive
host oracle still requires the third durable source and complete chain; the old
driver must fail that assertion after clean joins and all-pool/count refunds.
These two fixed cfg(test) witnesses add no queue, dynamic allocation or API traffic.

Actual-test review requires and now records a generation-specific cfg(test)
RollRetired-success witness, written only after retirement.poll returned success.
The first-stage finite wait requires BOTH the committed receipt and matching
retired generation BEFORE Flush/CachedFiles baseline/second source setup. Flush
is not used as evidence that metadata retirement completed. The extra scalar
and original fixed witness are included in the existing mailbox backing charge.

## Proposed existing-timer repair (architecture review before production edits)

The controlled red test now fails identically on both backends after clean joins
and full Pool/Count refunds; this proves the capacity/refund idle-progress defect,
not CI49 causality. Owned repair paths are driver.rs, roll_trigger_tests.rs and
its existing driver/tests.rs initializer support. Also own producer_retry_tests.rs
ONLY for failure diagnostics at the unchanged age-roll assertion. No new module,
resource watcher, append path, configuration or client/deadline change is proposed.

Reuse the existing roll_deadline and roll_due/roll_admission_wait state. With
roll_due=false the deadline remains the original content-age trigger. With a
pending roll and reversible prepublication capacity refusal, park and set checked
now+1second in the same field; refresh_timer already arms its minimum. Consuming
that deadline permits ONE retry. Another refusal must arm another full second;
there is no immediate retry loop, allocation or queued retry item. Deadline
arithmetic exhaustion parks rather than fabricating progress. This cadence is
maintenance admission policy, not a change to segment_ms or request deadlines.

Only Pressure, CPU Pressure, and exhausted ownership/I/O admission qualify. Closed
variants, Invalid, NotReady, operation/counter exhaustion, both user structural source ceilings (512 and the configured inventory capacity),
and coordinator no-surviving-anchor/no-progress cases park without a retry deadline.
The configured inventory capacity is physical_objects.min(512); a smaller ceiling
cannot self-refund while user retention is absent, so it is not transient pressure.
Explicit prepublication reply helpers cover automatic capture/CPU/plan refusals;
manual requests retain their exact response behavior. Accepted publication/lost
outcome/apply failures keep the existing fence/Offline path and NEVER schedule a
retry. That path cancels the retry deadline before draining accepted custody.
Successful roll and Stop already clear/disarm this same field. External work
cancels only a pending-roll retry deadline, preserving genuine content-age clocks.

A retry timer also re-enables the existing bounded source-retirement step for its
pending roll: successful open followed by capture refusal can leave a source pin
responsibility. If its close preparation itself has reversible pressure, repark
and rearm the same one-second deadline; otherwise pending sources would prevent
RollDue despite the retry. No accepted close is abandoned and no unknown outcome
is retried. This remains the same three scalar source responsibilities and one
existing timer; no generic resource notification/subsystem is introduced.

Preservation checks: keep the red regression assertions unchanged and require it
green on both backends; add sustained-pressure count evidence (fixed cfg(test)
scalar, no actor API reads) proving finite attempts at the declared cadence, no
publication/frontier change while pressure is held, then exact refund/idle roll.
Exercise Stop while held with no successor after refund, all credits/actual joins,
and retain the original external-work recovery case. Select existing epoch-only
and coordinator no-progress, prepublication capacity/cancellation and unknown-I/O
fencing cases plus the actual Java failed case. Collect each selected case on BOTH
backends before further repair, then final default-parallel all-target matrices.
The Java fixture's assertion still uses its existing WAIT and active>1 condition;
only its final failed-probe stdout/stderr/status, attempts/elapsed, exact path,
child PID/liveness and known1000ms config become visible on failure. Its normal
client settings and all commit/checkpoint/restart assertions remain intact.

Current qualification of this correction: independent actual-code review approved
`aa14dc95375bd0eb1975c52c43fb18759704b5e22a5ae5b33ced7730d067cb94`;
fmt, locked all-target check, project Clippy and fresh lib compilation exit0.
The combined original27 and preservation inventory has63 exact passes per backend;
final default-parallel matrices each have29 targets/818 passes/0 failures/4 ignored.
[The current evidence map](../evidence/kas-64/README.md) retains both controlled RED
failures and original CI49 UNKNOWN, and pins the replacement artifact and raw logs.
This establishes the independent idle-capacity correction, not a proven explanation
of the original nonreproduced CI interleaving.
