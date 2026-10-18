# KAS-81 durable transaction authority — implementation plan

Status: durable transaction authority implementation and current-source local
qualification complete; independent final review and hosted CI remain pending.
No transaction wire API, authentic marker execution or visibility support is claimed.
Base: `58200a3a7e8b2c60fab48cf6b2123dca0dcbeccd` (fetched default branch).
Worktree: `/home/jason/repos/kascada-wt-kas-81-durable-transaction-authority-20261018`.
Ticket: [KAS-81](https://trakkt.app/issues/KAS-81), approved child of
[KAS-80](https://trakkt.app/issues/KAS-80).

Read instructions: `AGENTS.md`, `CLAUDE.md`, `.claude/team.md`,
`.claude/build-test.md`, `.claude/agents/feature-implementation-engineer.md`,
`docs/backlog-fast.md`, `docs/CODING_STANDARDS.md`, goals/architecture/MVP,
`docs/planning.md`, `docs/evidence/l2/remaining-work-plan.json`, complete canonical
`/home/jason/repos/kyomi-private/skills/backlog-fast/SKILL.md`, live KAS-81 and
KAS-80 descriptions/comments/relations, and the merged KAS-80 contract/evidence.
Current user policy retires signing and automatic elapsed-time stop rules.

## Outcome, ownership and exclusions

Extend the existing sole canonical coordinator owner with typed transactional
identity, epoch, cycle, membership, decision and retained-terminal state. Its
pending projection, post-sync publication, snapshot/rebase, replay and funded
retirement remain one authority. Catalog PID allocation only burns IDs; it does
not create this mapping. Native batches and the existing internal partition are
the only journal. Future distribution may replicate these deterministic commands
and stable identities without changing the ownership/commit boundary.

KAS-82 owns actual transactional initialization/enrollment/Produce API issuance,
including fresh catalog allocator authority and PID/epoch validation. KAS-83 owns
native marker execution, authentic marker receipts and client EndTxn completion.
KAS-84 owns LSO/aborted visibility. Parent KAS-80 retains real-client/full workload
qualification. This child advertises no additional API and exposes no test issuer
in production. No compaction/admin foundation or KAS-65 group implementation is
included; the separate KAS-65 worktree is not a source dependency.

Owned implementation paths (only these may change without revising this plan):

- `src/codec/{coordinator,state}.rs`, `src/coordinator/{mod,reducer,owner,snapshot,tests}.rs`
- `src/resources.rs`, `src/config.rs` (finite transaction quotas and validation only)
- `tests/{resource_contract,runtime_contract}.rs` (new quota defaults and complete capture only)
- `src/runtime/notification_tests.rs` (reviewed test-only stop-registration custody gate; no runtime semantics)
- `src/bootstrap/{owner,produce_tests,mod,network,producer_retry_tests,producer_retry_relay}.rs` (reviewed cfg(test), exact-root bounded failure witness/control only)
- `src/routing.rs`, `src/runtime.rs`, `src/storage/owner.rs` (approved cfg(test) diagnostic source/binding access only)
- `src/cpu.rs`, `src/cpu/framing.rs` (namespace-aware existing bucket qualification only)
- `src/storage/append/{tests,coordinator_tests,coordinator_snapshot_tests,coordinator_recovery_tests}.rs`
- `src/storage/append.rs`, `src/storage/append/driver.rs` (existing sealed live admission only)
- `src/storage/source_replay/coordinator.rs` (only if integration requires a typed case)
- `tools/coordinator_transaction_oracle.py`, `tests/fixtures/storage-v1/transaction-*.hex`
- `docs/design/{kas-81-transaction-authority,coordinator-codec-registry}.md`,
  `docs/evidence/kas-81/**`

New code should be small extensions to the current owner/reducer; no parallel
transaction actor, journal, root structure or generic workflow framework. If a
necessary executable path lies outside this list, revise the plan and obtain
affected review before editing it. Root owns commit/push/PR/CI and integration.

## Identity and cycle semantics

Use key type5 `TransactionState`, suffix exact nonempty transactional-ID string,
under existing key codec v1. Keep existing group key types1–4 unchanged.
`KeyRef::group()` must never return a transaction ID. Add an explicit routing-ID
accessor so the existing persisted SHA256 mapping routes either namespace by its
exact string, while lookup/storage discriminants keep equal strings independent.
Sharing a bucket is permitted; sharing a row, slot or group quota is not.

The durable identity is transactional ID plus PID/epoch; internal cycle:u64
distinguishes consecutive transactions under that identity. First enrollment
advances cycle, clears the previous receipt and fixes a start/deadline. Additional
enrollment only extends that same cycle. All admitted commands capture exact
expected revision/PID/epoch/cycle against pending state, never a later query.

Wire EndTxn has no cycle number. A retry before the next enrollment can resolve
the same completed decision. Once enrollment starts another cycle under the same
PID/epoch, an old delayed EndTxn is indistinguishable from a request for that new
cycle. Resolve it according to the current cycle, as Kafka's state machine does;
do not claim arbitrary historical-request deduplication. A fresh initialization
fences prior PID/epoch authority. Identity-only recovery therefore requires no
superseding initialization/enrollment. KAS-82/83 must preserve this limitation in
API error/retry qualification.

Reference study (no code copied): Apache Kafka3.4
[TransactionMetadata](https://github.com/apache/kafka/blob/3.4/core/src/main/scala/kafka/coordinator/transaction/TransactionMetadata.scala)
and [TransactionCoordinator](https://github.com/apache/kafka/blob/3.4/core/src/main/scala/kafka/coordinator/transaction/TransactionCoordinator.scala).
Their initialized/ongoing/decision/complete separation informs the design; exact
wire-version error mapping and InitProducerId retry forms belong to KAS-82/83.

## Proposed frozen registry

Retain command/snapshot outer codec v1; allocate command type7
`TransactionTransition` and type8 `TransactionRetire`, each exactly one typed entry.
New nested records are v1;
unknown required fields/actions/statuses fail closed. Update the normative
registry and independently generated golden fixtures before writer activation.

TransactionTransition required fields: 1 transactionalId:string;
2 action:u8; 3 expectedRevision:u64 (0 only genuinely absent);
4 expectedProducerId:i64 (-1 only absent); 5 expectedEpoch:i16 (-1 only absent);
6 expectedCycle:u64; 7 nextState:TransactionState.

TransactionRetire required fields: 1 transactionalId:string;
2 expectedRevision:u64; 3 expectedProducerId:i64; 4 expectedEpoch:i16;
5 expectedCycle:u64; 6 expectedRetireAfter:i64. It has no replacement-state field:
its effect is removal of the exact current row after qualified durable retirement.

TransactionState required fields: 1 producerId:i64; 2 producerEpoch:i16;
3 previousProducerId:nullable i64; 4 previousEpoch:nullable i32;
5 revision:u64; 6 cycle:u64; 7 status:u8;
8 timeoutMs:i32; 9 startTime:nullable i64; 10 deadline:nullable i64;
11 retireAfter:nullable i64; 12 partitions:TransactionPartitions;
13 reason:u8; 14 operation:UUID; 15 brokerTime:i64; 16 retentionMs:i64.
Previous identity is a bounded initialization-retry witness, never a second live
producer. Epoch values stay in the nonnegative i16 range; previousEpoch uses the
existing nullable-i32 kind and must fit the same range. PID/cycle/revision/time
arithmetic is checked; no wrap or wall-clock sampling during replay.

Partition entries are typed records: 1 topicId:UUID; 2 partition:i32;
3 markerComplete:bool; 4 markerOffset:i64; 5 sourceGeneration:u64;
6 groupSequence:u64; 7 sealEnd:u64; 8 sealC:i64. Sort uniquely by raw UUID then
little-endian index bytes. Unfinished entries have offset=-1 and all source
coordinates0. Completed entries require nonzero source generation/group/seal
coordinates and 0<=markerOffset<sealC. These are durable completion evidence
fields, not permission for this child to invent marker I/O. The future KAS-83
issuer must derive them from authentic canonical partition receipts, scoped to
the immutable decision/cycle and exact enrolled UUID/index.

Status values: 1 Ready, 2 Ongoing, 3 CommitDecided, 4 AbortDecided,
5 CompleteCommit, 6 CompleteAbort. Reasons: 0 none, 1 client,
2 timeout, 3 fencing. The reducer checks action-specific field preservation,
not merely an arbitrary full-state replacement. Operation/time in every new
state equal its command header. A nondecreasing durable broker-time witness
governs deadline eligibility; replay consumes assigned values only.

The required nullable/status matrix is:

| Status | startTime/deadline | retireAfter | Partition evidence | Previous identity | Reason |
| --- | --- | --- | --- | --- | --- |
| Ready | Both null | Initialization header time + retentionMs | Empty | Both null or both valid | 0 |
| Ongoing | Both present | Null | Nonempty, all unfinished | Both null | 0 |
| CommitDecided | Both present, preserved | Null | Nonempty, partial or complete | Both null | 1 |
| AbortDecided | Both present, preserved | Null | Nonempty, partial or complete | Both null | 1,2 or3 |
| CompleteCommit | Both present, preserved | Completion header time + retentionMs | Empty, after qualified OLD-set completion scan | Both null | 1 |
| CompleteAbort | Both present, preserved | Completion header time + retentionMs | Empty, after qualified OLD-set completion scan | Both null | Preserved abort reason |

timeoutMs and retentionMs are positive bounded admitted settings; deadline is
checked startTime+timeoutMs. startTime is first-enrollment header time. Ready's
brokerTime is exactly the initialization time; queries/retries never refresh it.
Complete state's brokerTime is exactly completion time. These are the precise
durable idle/receipt-retirement witnesses; retirement must match the stored
retireAfter and require header time >= it. Checked addition overflow refuses.
Zero-partition EndTxn forms remain refused by this state slice until their exact
wire semantics are qualified in83; they cannot fabricate marker completion.

## Legal transitions and failure behavior

Actions1–6 are Initialize, Enroll, DecideCommit, DecideAbort, MarkerProgress,
Complete. Each increments revision exactly once. Retirement uses command8 and
removes the row rather than inventing a retained status. Exact read-only retries
query committed state; they do not append a fake mutation or advance revision.

- Initialize: absent -> Ready with allocated PID/epoch0/cycle0; Ready, completed
  -> Ready with fenced epoch or fresh PID on epoch exhaustion, retaining
  checked cycle floor. Clear old membership/receipt only after the prior decision
  completed. Ongoing/decided initialization cannot bypass abort/marker completion;
  it refuses for the later issuer to drive that work first. Record bounded prior
  PID/epoch witness for supported initialization retry, with a fresh-init form
  explicitly clearing inappropriate prior retry authority.
- Enroll: Ready or complete -> Ongoing at cycle+1; Ongoing -> Ongoing with identical
  cycle/start/deadline/identity and a strict membership superset. New members must
  be unresolved. Decided states refuse. Ongoing enrollment at/after its durable
  deadline refuses. Repeated existing membership is a
  read-only success only when it is the exact current identity/cycle.
- DecideCommit/DecideAbort: Ongoing -> matching decided state with identical
  identity/cycle/membership/start/deadline. Decision becomes immutable.
  FIRST commit decision requires assigned time STRICTLY BEFORE stored deadline;
  at equality or later it refuses, and only abort may be newly decided. Timeout
  abort requires assigned time >= stored deadline. An already ADMITTED commit
  remains valid while synchronization is held and may publish/finish after the
  deadline; this never changes its immutable result. The pending-root transition
  is the linearization point that excludes a competing timeout-abort command.
  Fencing abort does not expose
  a replacement identity before old completion. A completed abort or expired
  identity can never satisfy a commit retry. Opposite decision/stale identity
  refuses; a same-decision in-progress query remains pending, not client success.
- MarkerProgress: matching decided state only; identity/cycle/decision/membership
  remain fixed. One or more enrolled entries gain exact immutable receipt fields;
  existing completed receipts cannot change/regress. Full-vector comparison is
  bounded/offloaded or resumably stepped, not one large owner-side scan.
- Complete: matching decided -> matching complete only when every OLD enrolled
  entry has authentic completion evidence and the NEW partition array is empty.
  Scan the exact old set one entry per continuation before staging the whole
  transition. Preserve identity/cycle/decision for the bounded receipt interval;
  the durable terminal result releases finished enrollment atomically. This child
  tests state/replay legality with fixture-issued receipts;
  authentic marker issuance and client success are deliberately absent until83.
- Retire: Ready or complete -> absent after its exact assigned retention deadline;
  remove the current mapping, membership, prior retry witness and terminal receipt
  together in canonical journal order. Every expected identity/revision/cycle/time
  must match. Complete requires all authentic marker receipts before eligibility.
  Ongoing
  timeout first becomes AbortDecided; it cannot be deleted or reported complete.

The strict first-decision deadline policy above is an explicit supported-policy
choice, not a claim of exact Kafka timeout equivalence. Kafka3.4's Ongoing EndTxn
path races its separately scheduled abort under the pending-transition guard;
it does not itself impose this strict wall-deadline comparison. Here the sole
issuer samples/clamps durable broker time once while admitting the transition;
that assigned time and pending-root order are deterministic live/replay facts.
At/after deadline a first commit is refused even if the timeout continuation has
not run. KAS-82/83 must qualify truthful wire error mapping and unchanged-client
retry behavior for this narrower policy before activation. Tests must hold sync
across the deadline in both command orders, prove an admitted commit is never
retroactively expired, and prove an admitted timeout abort never becomes commit.

The quota is64 concurrently retained transaction IDs, not64 lifetime distinct
strings. Identity/member/source credit remains charged until final physical
release of old immutable roots, so pinned old views may cause earlier pressure.
After full retirement, absent-ID initialization always burns a fresh PID and starts
revision1/cycle0; PID nonreuse makes old epochs/cycles unambiguously stale even
when those local counters restart. EndTxn is lookup-only and never creates rows.

Allocator comparison: `catalog/sql.rs` `ReserveProducerIds` atomically persists
`producer_high` and its operation receipt before returning the range. A new
reservation therefore cannot reuse an old PID, including after process loss or
epoch exhaustion. However, retrying the same catalog operation deliberately
returns its historical range, and `bootstrap/owner.rs` currently reduces the
private `ProducerReservation` to a bare i64. The existing nonreuse proof alone
does not establish that a delayed/cached initialization cannot reinstall an old
PID after full mapping deletion. Late marker receipts likewise need the exact
cycle/revision check before any row removal can be safe.

Chosen contract: full deletion requires a private one-use issuer grant, never a
bare i64/high-water check. KAS-81's canonical admission surface must require this
unforgeable grant for absent-ID initialization/PID replacement; the grant binds
the exact initialization command operation/source, transactional ID, allocated
PID, expected pending-root identity/version, current boot, internal topic/bucket
and current owner scope. Only the KAS-82 sole issuer may mint it after completing
a genuinely fresh catalog reservation operation under serialized initialization.
There is no production grant constructor in81; fixture minting is cfg(test).
Before admission the owner rechecks the exact root/boot/bucket/source binding,
then consumes the grant once. Any retirement, recreation or intervening root
change invalidates an old grant; a historical allocator retry can resolve its
original still-live issuance only, never mint a new absent-ID grant. A lost race
burns the PID and restarts with a fresh operation, not a rebased old grant.
Epoch rollover follows the same fresh-PID rule. Existing-row epoch advancement
also binds exact old PID/epoch/revision/cycle to its serialized command.

An old marker grant/receipt binds the same exact decision/PID/epoch/cycle and
pending-root lineage; removal or recreation invalidates it even if the new local
revision/cycle numbers happen to match. KAS-83 must derive that grant from actual
canonical marker completion. No arbitrary caller can set marker-complete fields
on the live path. Recovery does not need transient grants: the authenticated
sealed journal and exact deterministic predecessor establish replay authority;
stored source qualification cannot be used as a new live issuance capability.
Crashes after catalog reservation but before mapping only burn IDs; after mapping
commit the journal restores it; after retirement commit the row remains absent.
Before retirement commit old committed state remains authoritative. Snapshot
replay and old pinned views never issue new grants. These constraints eliminate
the permanent-cardinality restriction without a second ledger. KAS-82/83 must
qualify actual issuer wiring before any transaction API activation.

Unknown write/sync/publication outcomes fence the owner and preserve committed
prefix/evidence. Before canonical membership, cancellation retires private work;
after membership it only drops reply interest. Stop drains admitted work through
existing tracked custody. No timer cancels an admitted decision or rolls pending
state back. Idle/timeout selection will use one bounded scan cursor, with no
per-transaction task/timer; deadline command construction/driver belongs to the
owning API/completion child, while deterministic expiry legality is implemented81.

## Authority, snapshots and bounds

Reuse `Owner::begin/admit/publish`, `AppendBinding`, `ValidatedNative`, exact source
range/operation, current shard token/boot/catalog internal role, pending-root
version, partition generation/group/frame/offset and actual committed seal.
Transaction key qualification checks the persisted bucket mapping with the same
source proof. No borrowed decoder result is an append capability. PID allocator
freshness is a separate KAS-82 issuer prerequisite; high-water alone is not proof
that an arbitrary caller owns an ID. Tests label supplied identity authority.

Add Transaction rows to the existing root and its bounded merge/lookup; group slots
and existing group/offset/fence behavior remain unchanged. Add independently
charged transaction identities and partition-membership representations. Proposed
global maxima64 concurrently retained transaction IDs and8192 retained membership
entries (128/ID),
with actual Coordinator byte quota allowed to refuse earlier. Add validated finite
config defaults and count budgets; do not increase the32MiB Coordinator pool or
36 retirement cells. Old roots and replacements keep all their credit until final
physical release; sharing identity leases does not refund old membership backing.

Each root source remains whole-capacity charged. Snapshot capture orders type5
after types1–4, includes every currently retained transaction state/receipt, and counts
the additional64 entries in its checked ceiling. Restore validates shape, enums,
member order, bounds and every identity/cycle/status relation before install.
Rebase preserves shared count-credit identity and retains source pins correctly;
snapshot staging/recovered roots may refuse under existing finite quotas.

Recovery applies only sealed native commands through the same reducer. No new
clock, allocator or guessed absent state is consulted. Pending decisions retain
all enrolled stable identities across crash. Retire is an explicit durable
transition, not restart-time omission. Existing snapshot/reclamation authority
continues to pin unresolved source/evidence and never evicts it for pressure.

Owner work retains current per-turn64 cells/192 reference edges/131072 bytes,
with explicit accounting for up to128 member comparisons/copies in resumable
steps. No whole membership scan is hidden inside one reducer call. Final Drop
continues to enqueue pre-funded backing into an existing retirement cell;
retirement turns account additional transaction/member/source reference edges.

## Evidence and completion gate

First independent review covers this exact staged plan; production edits wait.
Then implement registry/codec/reducer plus oracle fixtures, owner/quota/snapshot
integration, and canonical append/restart evidence, inspecting exact scope after
each boundary. Update one [evidence map](../evidence/kas-81/README.md).

Required focused evidence on BOTH native and polling drivers: independent typed
golden-codec/reducer oracle; live sealed command -> query -> snapshot -> replay
equivalence; same-string group/transaction separation and wrong bucket; stale
revision/PID/epoch/cycle/action/decision refusal and exhaustive legal edges;
deadline/clock rollback, epoch/cycle exhaustion, timeout/fencing before completion;
membership bounds/order/duplicates, terminal retirement and old-pin credit
lifetime; churn of more than64 lifetime IDs with no more than64 concurrent rows;
old initialization/marker grants after removal/recreation, historical allocator
retry rejection, fresh-PID epoch rollover and reservation/mapping/retirement crash
ordering; actual delayed write/sync, dropped reply interest before/after membership,
actual failures/unknown fencing; real process SIGKILL before/after seal, snapshot
replacement/reopen and unfinished-decision preservation. Fixture marker receipts
prove state semantics only, never real marker execution/client compatibility.

Run all build/test/Clippy through absolute worktree `scripts/dev-build` foreground,
home target `/home/jason/.cache/kascada-kas81-target-20261018` set INSIDE the queued
command. Check exact free bytes/reserve before compiler commands. Prepare pinned
Java inputs for ordinary all-target tests. After compile/lint success collect all
selected failures on both drivers before repairs; final relevant default-parallel
all-target matrix uses `--no-fail-fast`. Formatting, locked all-target check and
project preflight Clippy must exit0. Independent final written approval and root's
current-head CI remain mandatory. Process restart does not claim physical
power-loss durability, and compiler/fixture success does not claim Kafka APIs.

Alternatives rejected: separate transaction store/actor; allocating fake IDs;
untyped opaque state; group namespace reuse; arbitrary old-EndTxn deduplication;
early complete before native markers; erasing ongoing state on timeout; unlimited
receipts or unsafe authority reuse after row removal; permanent distinct-ID quotas
when fresh allocator authority suffices; synchronous membership scans; pool
inflation or unapproved compaction/GC foundations. No new deferral is created by
this plan:82–84 and parent80 already own their explicit approved outcomes.

## Source-review correction proposal — enrollment custody

Status: consequential correction independently approved at design fileSHA256
`2839dfa9fc9cfbf74583327dd66e19e8419088ce02c965812ec77dc948861f84`;
actual code/evidence still require affected review.
The first source review found a real saturation deadlock: reserving the whole
membership count for every replacement prevents decisions and snapshots at8192.
Simply sharing a count lease while treating copied key records as independent
canonical memberships would misrepresent ownership and is rejected.

Use one narrow immutable `Enrollment` control containing the exact stable
UUID/index backing Slice and the genuine count lease for that enrolled set.
TransactionRow holds an alias to it independently from its newly paid state/
marker-receipt backing. Decision, marker progress and live snapshot rebase alias
the SAME enrollment, preserving the original source pin and count until actual
last-alias release. They cannot mutate or replace its key authority. A canonical
transaction view exposes that stable membership separately from per-transition
receipt state; validation/queries must not silently substitute copied state keys
for this alias. Shape/reducer comparison still proves encoded keys correspond to
the admitted immutable set, one pair per continuation. Restored disk snapshots
construct the control once from their paid snapshot backing. No vector/tree,
second owner/store, new task or additional count allowance is required.

To avoid moving the saturation deadlock to a normal next cycle, propose that
Complete scans every OLD enrolled entry and requires its authentic marker
completion, then stores EMPTY membership in the new terminal state. Its durable
PID/epoch/cycle/immutable decision/operation/time/retireAfter remain the exact
current terminal receipt. The earlier source history and canonical Complete
transition establish completion; repeated current-identity EndTxn never needs
to execute markers again. Recovered canonical Complete snapshots likewise need
no pending marker scope. KAS-83 still owns authentic marker issuance and may not
publish Complete before all actual marker receipts have qualified.

This supersedes the prior Complete status matrix's nonempty retained
membership: CompleteCommit/CompleteAbort have an empty partition
array; their start/deadline/reason/receipt-retirement fields remain as specified.
The complete action's bounded OLD-array scan replaces new/old pair equality.
The atomic complete mutation drops enrollment from pending/current terminal state;
old query/candidate/source aliases retain exact paid memory/count until retirement.
Thus full8192 decisions/timeout/progress/rebase do not need extra membership
credit; completion releases current membership without a second phase. A normal
next cycle can fund a fresh set after bounded previous-version retirement.
An explicitly retained old query pin can still cause real quota pressure; refusal
before append until its physical release is the honest pin-lifetime contract,
not an unavoidable self-dependency on the current completed root. Tests must prove
both ordinary next-cycle success at the actual ceiling and held-pin refusal/refund.

Enrollment extension while Ongoing uses a separately funded replacement set;
preserving old immutable versions means a growing superset may legitimately
refuse on byte/count pressure before admission. The current cycle may still
decide/abort/finish using its original set at full quota, so extension refusal
cannot trap an accepted transaction. New source/state/receipt bytes always retain
whole-capacity credit; aliasing enrollment does not discount those bytes.
Snapshot rebase retains genuine enrollment aliases, with its additional paid
source/control/reference staging checked before allocation. Final retirement
must include the control's source/count reference graph in existing per-turn
allowances, and full-bound/last-alias tests must prove actual refunds.

Independent oracle changes required with this proposal: golden Complete and
terminal snapshot contain zero partition entries; a full old-array scan rejects
even one unfinished/changed marker; every allowed decision/progress/complete
preserves the immutable set until Complete; restart at Ongoing, decided and
partial progress retains the full set; restart at Complete restores only terminal
identity/result and never schedules markers. Snapshot-only validation accepts
terminal empty membership because the qualified committed capture is authority;
it cannot convert a decided snapshot to complete or qualify a fabricated live
Complete. Unknown native marker outcomes stay decided/pinned/fenced, not complete.
Source replay reconstructs each old-set check before applying its committed
Complete; publication/checkpoint loss keeps either the old decided prefix or the
fully published terminal result through existing canonical recovery rules.


## Reviewed diagnostic support after matrix04

The current failure remains unknown. A cfg(test) witness uses only the EXISTING
ProduceSyncFixture mutex/cell, matched to actual AdmissionScope root dev/inode,
topic55 and partition0/1. Four fixed slots retain first owner/terminal and first
actor error per partition. Each record holds scalar Copy authority/frontiers,
optional native errno, fixed pool/count snapshots sampled BEFORE typed error
formatting (independent, nonatomic observations) and at most768 bytes of typed
error text; no native proof, source backing, runtime token or payload is retained.
A complete record is bounded by4096 bytes; the whole four-slot sink by16384.
Both mailbox frontier reads and fixture capture use best-effort try_lock, with
the mailbox guard released before fixture capture. Contention/poison/unbound paths produce no
witness, never a replacement error or successful diagnosis. This limitation is
reported as unknown, not inferred success. Output is bounded16KiB TOTAL including headers and truncation receipt,
formatted only after a failed wire result on the host, before the original
unchanged assertion. Sink lifetime is exactly the existing fixture control.

Owner failure seams precede validation/admission/type/error mapping; canonical
append-owner reply captures native ticket rejection before bootstrap's mapping,
avoiding new handle/context retention in ProduceTerminal. Actor event I/O/CPU
failure and loop terminal seams capture before existing error discard/fence;
append completion errno/stage/bytes are captured before Core::publish collapses
them to Offline. Successful execution adds no yield, task, queue, journal or
retry, and return/error ownership/mapping remain unchanged. Exact source review
was obtained before execution. Build14 structural gates and exact natural-roll
cases pass; current Matrix05 native has an independent real-Java response89
failure. See the evidence map; no production correction or resolved56 is claimed.


The response89 witness extension follows the reviewed plan in
[response89-witness-plan.md](../evidence/kas-81/response89-witness-plan.md).
Coordinator approved the listed diagnostic seams and existing host command/ack
emission, with bounded capture before mapping and failure-only dump before owned
kill. No shard output, descriptor flag change, new task/queue, runtime retry,
relay alternative or changed assertion is authorized. Exact source review
remains mandatory before any campaign.
