# L2: Arcstream compatibility — storage work plan

Status: implementation in progress; historical evidence snapshot 2026-10-05,
approved execution scope reconciled by KAS-42 on 2026-10-08. KAS-14–KAS-17 are qualified;
KAS-43's unchanged live-writer matrix is qualified on both GNU backends and
merged in PR #14. KAS-18 now reconciles that source/evidence in its
[one current coverage map](../evidence/kas-18/README.md), merged in PR #15.
KAS-44–50 implement exact recovery and are merged; KAS-19 reconciles their evidence
below, while final constrained qualification remains unfinished,
and KAS-52/KAS-20 own runner composition/integrated qualification. Neither restart
nor Kafka Serving/Arcstream readiness follows from this live-writer evidence.
This plan implements the
reviewed KAS-4/5/6 contracts; it does not change their durability or MVP scope.
Prerequisites KAS-11 (F5) and KAS-12 (L1) are complete. Tracker mappings are in
[planning.md](../planning.md). Completion claims require the evidence below.

## L2 completion boundary

User clarification, 2026-10-05: **L2 means Arcstream compatibility.** It completes
when the existing Arcstream pipeline runs against Kascada in place of Redpanda,
with durable local storage and no tiering, under the unchanged application/client
contract in [mvp.md](../mvp.md). Full practical Kafka compatibility remains future
work. Storage qualification alone does not complete L2.

KAS-14–KAS-20 are the storage work package within L2. This document details that
package; it is not the complete L2 backlog. KAS-12 delivered codecs and bounded
CPU jobs. KAS-20 qualifies storage and hands it to the remaining L2 work; it does
not establish Arcstream compatibility or close the milestone.

Existing slice IDs L2.1–L2.7, L3–L5, C1–C5 and A1–A4 are retained as internal
planning references so dependency links and frozen evidence remain traceable.
Earlier evidence used “L2” for storage only; that historical usage is superseded
by this completion definition. These IDs do not move any required work beyond L2.

| Work package within L2 | Required outcome |
| --- | --- |
| Storage, KAS-14–KAS-20 | Canonical append/commit, checkpoints, rolling, strict recovery and independent storage qualification |
| Catalog/bootstrap and Kafka serving, existing L3–L5 slices | Durable catalog, honest supported produce/fetch APIs, bounded committed readback and safe disk-pressure refusal |
| Required client semantics, existing C1–C5 slices | Producer identities/idempotence, groups, durable offsets, general startup/local provisioning and pinned client integrations |
| Arcstream acceptance, existing A1–A4 slices | Unchanged isolated pipeline, verified backfill, restart/replay, bounded failures and measured baseline comparison |

The remaining work packages are tracked as KAS-21–KAS-31 with blocking relations;
see [the ticket map](../planning.md). They are existing MVP requirements, not new
scope after L2. Ticket population does not establish implementation or acceptance. KAS-13/A1 remains a required acceptance investigation. None of this
authorizes live cutover, application/client-setting changes, replication or tiering.

Legacy dependency notation: bare `L2` in the technical slice tables/bodies below
means the storage package KAS-14–KAS-20, not the full Arcstream milestone. For
example, L3's dependency on that legacy L2 package is a storage prerequisite;
it does not require Arcstream acceptance first. Keep those internal references
and historical evidence stable; use the completion definition above for status.

## Owner, authority and failure invariants

The partition's shard owns admission, assigned offsets, speculative/committed
state, ordered append, commitment and visibility. Existing routing, owned I/O,
CPU receipts, count/byte/disk leases and shutdown supervision remain canonical.
Protocol/coordinator callers cannot write files or publish C independently.
No global mutable partition lock, alternate append engine or arbitrary callback
crossing the owner boundary is permitted.

L2 owns the exclusive storage-root lease and its lifetime. It accepts immutable
identity/configuration/creation-intent/assigned-epoch witnesses from the metadata
authority; it does not allocate production identities or epochs. L3 will qualify
and persist the catalog, then invoke this engine below Serving for bootstrap,
lifecycle preparation/recovery and committed EpochStart barriers. Engine fixtures
may provide explicitly labelled witnesses for isolated roots. They are not a
production formatter, authority database or compatibility test.

The root lock outlives all accepted I/O, CPU work, file/read leases and actual
helper/owner joins. A drain timeout cannot release it while work remains live.
Foreign/missing Active files are errors, never healthy empty recreation. A local
lock does not fence a separately copied data directory or provide distributed
leadership.
L2 takes the local exclusive lock on the pinned directory inode, leaving no lock
file artifact. L3's new-root check permits only recognized bootstrap artifacts;
the held inode lock cannot cause a false nonempty-root rejection. This does not
authorize ignoring foreign data.

An opaque validated-batch capability retains the exact immutable source lease,
selected range, summary and admission limits/owner binding. Assignment consumes
that capability through owner admission; a separately copied NativeSummary plus
matching header/CRC cannot authorize append. Offset/epoch assignment preserves
compressed record bytes. Owner-local producer and epoch reducers are shared by
commit application and recovery, with typed deterministic effects and no opaque
replacement-state command.

Reserve the complete group plan before irreversible writes: native/frame/seal
bytes, companion commands, producer/epoch updates, file operations, timers,
completion/publication capacity and required disk/emergency reserves. Unknown
producer IDs and unsupported semantics reject honestly. L2 can qualify known
producer transitions using explicit seeded test authority and real native client
vectors; it does not expose InitProducerId or claim Kafka idempotence before C1.
Nonempty coordinator semantic replay/readiness belongs to C2; internal roots can
be prepared empty, and unknown/unavailable required replay fails closed.

The order is whole frames → matching seal → completed ordered writes → actual
segment fdatasync → deterministic committed state application → C/D publication
→ commit receipt. No later group bypasses an uncertain earlier one. Post-sync
application failure fences the partition Offline for recovery; it cannot undo
persisted data or emit success. Waiter cancellation after admission removes reply
interest, not accepted work or leases.

## Dependency-ordered tickets

### L2.1 — Storage-root lifetime, partition ownership and source-bound admission

Implement the exclusive root lease, identity-bound engine handles and the
metadata-authority input boundary. Route engine operations through existing
owners; define lifecycle/nonserving/Offline states. Add the source-bound native
capability, checked offset/epoch assignment and owner-local deterministic
producer/activity/expiry and epoch projection reducers, separating speculative
from committed effects. Reconfirm actual registry-derived bytes, counts and
allocation plans, including completion reserves, before path activation.

Acceptance: two-owner wrong-root/identity/token/epoch refusal; validated source
cannot be substituted; unknown PID/overflow/exhaustion rejected unchanged;
modular five-range producer transitions and repeated empty epoch projections;
bounded reducer work and no credit leaks; exclusive-open and timeout/join tests.
No append starts before L2.2's durable preparation. Prerequisites: KAS-11, KAS-12.

### L2.2 — Durable empty preparation and canonical authority publication

Implement complete charged typed encoders and the shared publication operation:
unique same-directory temporary → complete write → file fsync → rename →
directory fsync → owner publication/receipt, including newly created ancestors.
Use the canonical engine to prepare identity-bound empty segments/checkpoints and
partition.state under a supplied exact creation intent. Initial segment g1 and
checkpoint g2 share a burned allocator; C=L=0, sequence0/source position160,
with no invented EpochStart. Match receipts to exact identities, revisions,
operation IDs and hashes. Uncertain namespace outcomes fence mutation.
Before any generation-named file exists, the supplied creation grant must refer
to the exact durably recorded new-identity Preparing intent reserving initial
g1/g2; a volatile configuration/witness is insufficient. Full catalog transaction
proof belongs to L3. Isolated fixture authority persistence is separately labelled
and never installed as an alternative production authority store.

Acceptance: golden bytes match L1, wrong/missing identities fail; crash/lost
outcomes around each publication barrier; no receipt before namespace durability;
same recorded intent resumes without guessing from filenames or reusing burned
generations; real file/directory I/O and zero final leases. This is below Serving;
production catalog/bootstrap integration remains L3. Prerequisite: L2.1.
Publication acceptance tests must actually close/reopen and independently read
the durable identities, bytes and references; an in-process receipt alone is
insufficient evidence. Apply this check to later checkpoint/roll publication
gates too; this is test evidence, not an added full-file read on each live commit.
Extend the independent publication/authority oracle for each new required
preparation state before activating its writer; retain literal fixtures.

### L2.3 — Ordered native append, sealed groups and durable commitment

Implement one partition write chain using owned positioned I/O and explicit
short/EINTR continuations. Write complete native/command frames, ordinal chain,
rolling CRC and co-located seal; fdatasync only after all writes finish. Apply
admitted typed effects in order and publish C/receipts only afterward. Commands
must satisfy already-qualified reducers; no fabricated coordinator application.

Use the reviewed 1ms oldest-batch hold, 256KiB collection trigger and 32-frame
cap, with complete companion charges and intact legal oversized batches. Only
one in-flight group and one bounded collecting group per partition; preserve an
overdue collecting deadline across sync. At most two active sync jobs per shard,
one per partition, with bounded fair visits and no idle polling/timer churn.

Acceptance: independently decoded real Java/librdkafka none/LZ4 vectors survive
assigned headers; receipt blocked by delayed write/sync; failures/stalls/cancel
preserve prior prefix and retain jobs; full companion/count plans fit limits;
hot partition cannot starve another; no read/query exposes A rather than C.
Engine receipts express commitment; wire acks=0/1/-1 mapping belongs to L4.
Prerequisites: L2.1, L2.2.
Provide bounded owner readback of committed ranges, retaining file/read leases
and excluding speculative tails, for storage tests and later L4 reuse. Extend
independent framing/seal/reducer checks to real native frames and paired
ProducerActivity before their writer activation; the L1 Python oracle rejects
native frames and cannot qualify this unchanged. Decode extracted record payloads
through pinned Java separately from the envelope/frontier oracle.

### L2.4 — Exact committed checkpoints and replay anchors

Capture a bounded committed snapshot at a known seal and encode complete producer
retry/activity state, epoch lookup projection, inventory and source reference.
Use the same deterministic reducers for committed/replayed state. Publish immutable
checkpoint then canonical state with its exact whole-file hash. A concurrent
append/roll cannot publish stale inventory or roll back newer owner state.
Shared generation reservation must be durable before creating generation-named
files; retain the checkpoint's source segment until a durable replacement anchor.

Acceptance: exact independent producer snapshots including modular five-range
retries, activity/expiry and nonempty epochs; same-time empty epoch projection;
bounded incremental encoding/copy/CPU work and actual staging plans; old authority
remains usable only when publication is certainly unchanged; uncertain outcomes
fence mutation. No physical prefix retention/reclamation or coordinator snapshot
reclamation is activated here; those remain L5/C2. Prerequisite: L2.3.

### L2.5 — Segment inventory and durable live rolling

Scope reset after KAS-32, 2026-10-05: KAS-33–41 simplify the underlying
resource/lifetime machinery; KAS-42 reconciles documentation only. KAS-43 has
qualified this existing live path; KAS-18 reviews its final
[source-qualified coverage](../evidence/kas-18/README.md). Restart
Preparing reconciliation is allocated to L2.6/KAS-19 rather than making the live
writer depend on recovery that was scheduled after it. The acceptance is retained.

At a committed boundary, durably publish old Sealed plus nonserving active=0 and
the complete Preparing successor intent before creating its header. Include
generation, exact base/predecessor, operation UUID and reserved inventory/disk
capacity. Sync successor file/name, publish Active and only then reopen admission.
Group sequences continue across rolls; frame ordinals restart per segment.
High-water alone is not a roll intent. Preserve publication's retained checkpoint
anchors. Restart must resume the exact reserved generation or durably burn/abort
it under L2.6; crash images alone do not establish that recovery.
Extend independent pending-roll/publication fixtures before writer activation;
the existing oracle does not yet interpret pendingRoll.

Acceptance: crashes/lost namespace outcomes at every transition, generation
exhaustion/nonreuse and sealed terminal position/C/sequence verification.
Missing Active-file rejection and exact Preparing recovery remain required in
L2.6. Size/age triggers are bounded
and do not induce idle busy work. Automatic user-log deletion is excluded. Prerequisite: L2.4.

### L2.6 — Strict bounded recovery and safe restart handoff

KAS-19 is a bounded final recovery evidence-review worker. Its approved
replay, resynchronization, resume, tail, artifact accounting and handoff implementation is tracked
as KAS-44–KAS-50 in the [recovery execution plan](../planning-backlog-split-proposal.md).
Follow their prerequisites and the session boundary in AGENTS.md. KAS-19 reviews evidence for
exact interrupted Preparing recovery and missing Active-file rejection implemented
by those children and transferred from L2.5; these requirements are not waived.

Under the root lease and supplied authority witnesses, validate canonical state,
required checkpoint identity/hash/frontier and recorded inventory. Scan strictly
in byte order with bounded I/O/CPU work: native/frame CRC, producer companions,
commands, epoch transitions, ordinals, group rolling CRC and seals. Restore the
checkpoint exactly, replay subsequent complete groups through the same reducers,
and validate older retained required bytes without reconstructing legitimately
expired pre-checkpoint producer state.

Only an incomplete/unsealed active tail under the declared crash model may be
truncated; synchronize truncation before reuse. Complete CRC-invalid/impossible
frames, interior damage, damaged required seals/checkpoints or Sealed tails go
Offline. Never search forward for another magic or import orphan filenames as
authority. Adopt valid persisted-but-unobserved groups, then resynchronize their
prefix before publishing recovered D/C. Resolve exact roll intents and classify/
account bounded foreign/orphan work after validating authority. Physical movement
is optional if safe nonadoption, exact accounting and repeat-restart hold. No serving until the
future catalog/lifecycle/epoch/coordinator barriers complete.

Acceptance: independent state/frontier/readback agrees across complete/lost
outcomes, torn tails, CRC-valid malformed structures, required versions and
identity corruption. C never loses a receipted prefix; speculative tails do not
leak; restart performs no healthy empty fallback. Prerequisites: L2.4, L2.5.

Current bounded recovery evidence map — KAS-19 reconciliation, 2026-10-13:

Review base: `017d8807b0cc6626eb3ffe96f3ee29b4dc89316e` (fetched
`origin/main`). Owned files are this existing L2.6 map and its references in
`docs/planning.md`; no executable changes or duplicate integrated matrix.
Prerequisites KAS-17, KAS-18, KAS-32 and KAS-44–50 are completed in the tracker,
but status is not qualification. Review uses merged source, child design notes
and their Trakkt final review/check/merge records. Refusal means no qualified
result/writer; unknown physical outcomes require fresh named-state inspection,
retained accounting and actual retirement, never inferred abort or empty fallback.
Selected new checks are static diff, relative-link and source-reference checks;
child executable evidence is reused, not rerun. Completion is one independently
reviewed coverage verdict with explicit gaps, not completed broker recovery
qualification. Instructions: `AGENTS.md`, `CLAUDE.md`, `.claude/team.md`,
`.claude/build-test.md`, `docs/backlog-fast.md`, `docs/CODING_STANDARDS.md`,
`.claude/agents/feature-implementation-engineer.md`, goals/architecture/MVP and
the canonical backlog-fast skill.

Merged provenance (squash commit / PR / reviewed head):

| Child | Main commit | PR and reviewed head | Delivery evidence |
| --- | --- | --- | --- |
| KAS-44 | `50268b2` | [#16](https://github.com/jasadams/kascada/pull/16), `2daa17b` | Final independent approval and current-head CI passed |
| KAS-45 | `0b47480` | [#17](https://github.com/jasadams/kascada/pull/17), `806852f` | Final review/CI recorded; additional native publication timing failure remains below |
| KAS-46 | `a4661d6` | [#18](https://github.com/jasadams/kascada/pull/18), `8a6161a` | Final independent approval, focused checks and current-head CI passed |
| KAS-47 | `f0dd70f` | [#19](https://github.com/jasadams/kascada/pull/19), `bdf8099` | Final independent approval, focused checks and current-head CI passed |
| KAS-48 | `a43a760` | [#20](https://github.com/jasadams/kascada/pull/20), `0a82875` | Final independent approval; CI passed after unchanged-head retry |
| KAS-49 | `effa6d2` | [#21](https://github.com/jasadams/kascada/pull/21), `32fb689` | Final source approval and focused checks; Rust CI failed twice; explicitly user-directed merge |
| KAS-50 | `017d880` | [#22](https://github.com/jasadams/kascada/pull/22), `7351c85` | Final independent approval and current-head CI passed |

| Contract | Implementation / focused evidence | Remaining boundary |
| --- | --- | --- |
| Stable state, required CP and inventory reopen under root/authority | `storage::recovery`: original qualified state/CP, one canonical fresh custody import per named file, exact CP hash/source/C/L binding; required/missing/damaged source refusals | Production catalog and lifecycle barriers remain L3 |
| Exact checkpoint projection; retained history does not restore expired producer state | Existing fixed `ReplayWorkspace` loads qualified CP producer retries/epochs/L/time; original none/LZ4 and cropped none fixtures, CP oldest/later retained source, deleted prefix L3/L6 and expired producers | No automatic retention or new checkpoint publication |
| Required retained bytes and provisional oldest sequence | Sole `FramingScan` and structural `GroupReplay`; every Sealed terminal plus exact downstream CP qualifies retained continuity; CRC-valid required/native/command/ordinal damage and terminal/CP sequence disagreement refuse | No forward search, historical PID reconstruction or empty fallback |
| Complete post-CP Active group and unknown prior reply | Same reducer application after CP; repeated reopen adopts C12/producer seq10/revision4/retry4 and exact native readback; KAS-45's separate owned StableRecovery exposes recovered D=C only after all real source/State/CP/name/root/ancestor barriers and owner revalidation | KAS-50 supplies the separately granted canonical actor handoff below; replay/resync alone grants no write or Serving authority |
| Stable-prefix synchronization and failure custody (KAS-45) | Source barriers precede canonical retained close, preserving six-source/cache-five bound; none/LZ4 byte/state oracles, 13 injected root/file/name failures, four ancestor failures, held late drop/pressure and read-only body panic; existing shared-helper worker/waker/dispatch refusal/panic coverage | Strict read-only replay alone has no D/C qualification and refuses incomplete tails; Preparing remains separate KAS-46/47 composition; no physical power-loss claim |
| Resource/cancellation custody | Entry/result/backing precharged and fallibly allocated, Copy-only names; incremental KAS-68 retained-slot adoption and observed physical close bound six-source replay to five cache slots (two root descriptors + State/CP/one source); owned readback exposes no write aliases; pressure, partial allocation refusal, late refusal and cancellation wait for actual import/helper/FileJobs retirement | KAS-50 transfers the same custody into the canonical actor; integrated retirement/admission reliability remains unqualified |
| Absent Preparing successor (KAS-46) | Private strict pending replay qualifies State/CP/Sealed source chain and resynchronizes original files; shared bounded CPU roll encoder requires exact regenerated intent SHA; canonical remaining session publishes recorded generation/base/predecessor with terminal seal epoch, then guarded Active; returned pairs remain below actor authority | Focused none/LZ4, refusal/pressure/cancel/unknown and actual SIGKILL checks are recorded in [the absent-successor design](absent-roll-successor.md); KAS-47 and KAS-49 supply the separate existing-successor/artifact paths below; an exact conflicting operation temporary still refuses; no missing Active recreation |
| Existing Preparing successor (KAS-47) | Same strict pending replay imports the recorded successor inode/Log ledger; exact length and canonical regenerated header bytes qualify it, real file/name/ancestor barriers precede the one-stage ExistingHeader guarded Active publication; the original pair transfers linearly into the result | Focused complete-byte/frontier oracles, refusal/pressure/cancel/unknown and actual interrupted-process evidence are recorded in [the existing-successor design](existing-roll-successor.md); KAS-48–50 supply separate tail/artifact/handoff paths below; no filename authority or Serving claim |
| Qualified Active tail truncation (KAS-48) | Stable synchronization alone opts into the declared append-crash model; sole source framing/native/reducer checks qualify only short/valid unsealed Active EOF after exact CP, discard unapplied operands, and pass an opaque boundary to the existing funded rooted helper for exact-inode/length ftruncate and file/name barriers; observed shortened metadata updates only after witnessed completion | Both drivers: recovery 22/source 8/helper 12/custody 30/workspace 10/framing 6 and exact publication ledger2; none/LZ4 14 cut positions, unchanged corruption/required/Sealed refusals, repeated reopen/readback, truncate/sync failure, held drop/pressure and actual helper panic. Conservative pre-truncate charge persists; reopen imports actual extent. See [the tail design](active-tail-truncation.md) for commands, failure history and an unexplained initial native workspace pool-snapshot flake; no actor/Serving/power-loss claim |
| Nonauthoritative artifact reconciliation (KAS-49) | Qualified State/inventory/exact CP precede the sole bounded scanner; up to128 opaque regular singly-linked artifacts and known names fit645 total. Original custody imports exact inode/whole extent into Temporary physical ledger, witnesses close serially and retains every charge; source replay still gates every result. Five cached descriptors remain sufficient; canonical bounded reaping prevents completed helper/close-task accumulation | Focused foreign/orphan/interrupted images, three fresh-runtime reopens, exact bytes/object counters, 128/129 ceiling, nonregular/alias/non-UTF8 refusal, authority/source-corruption ordering, deterministic Native/FD/disk pressure and entered cancellation; actual SIGKILL after canonical helper Write/FileSync with two reopens. No deletion/movement, source adoption, fallback or Serving. See [artifact accounting](non-authoritative-artifacts.md) for commands and limits; source review approved; red integrated Rust CI remains unresolved |
| Canonical recovered actor (KAS-50) | Public adapter consumes independently granted owner/epoch/producer authority; exact State/CP/Active pairs and qualified Sealed objects enter the existing Core/Driver. None/LZ4 receipt, retry/readback, exact checkpoint producer/epoch bytes, same-actor checkpoint/roll and second fresh-runtime recovery; held real sync with pressure/dropped reply, excluded/cross-assignment authority, 128/129 paid history, retryable early history/public recovery and prelaunch projection pressure, and unknown checkpoint publication Offline checks | See [handoff design](recovered-actor-handoff.md). Canonical history retains its existing 128-group lifetime ceiling; no newer-epoch barrier, catalog/Serving, client compatibility or power-loss claim |
| Missing Active, unsupported required structures and no healthy fallback | `missing_required_and_complete_corrupt_sources_refuse_without_mutation` removes the named Active as well as State/CP/Sealed sources; CRC-repaired structural/required-field cases and source replay validator checks refuse. `recovery::run` requires format revision1 and exact named imports; missing Active cannot enter the absent Preparing-only path | Supported-version refusal is source/validator and focused-test evidence, not a migration or exhaustive cross-version integration claim; read-only/pending paths still refuse incomplete tails |

KAS-19 coverage verdict: the merged implementations and focused child evidence
cover every bounded recovery contract above through the canonical validators,
reducers, physical custody and existing Core/Driver. This is a coverage verdict
with unresolved integrated reliability evidence, not an unconditional recovery
qualification. Review traced `storage/recovery.rs::run` through exact snapshot/CP
projection, opaque accounting, SourceReplay, barrier/retained close and final owner
validation; `recovery/roll_resume.rs` through canonical CPU/session publication;
and `append.rs::Core::recover` plus `append/recovered_tests.rs` through the consumed
custody and first canonical append/checkpoint/roll. No alternate append path or
healthy empty fallback was found in these reviewed paths.

Focused check provenance remains in [strict replay](strict-nonserving-replay.md),
[Stable synchronization](recovered-stable-sync.md),
[absent successor](absent-roll-successor.md),
[existing successor](existing-roll-successor.md),
[tail truncation](active-tail-truncation.md),
[artifact accounting](non-authoritative-artifacts.md) and
[actor handoff](recovered-actor-handoff.md), together with the linked child PRs
and Trakkt review/handoff records. Counts are historical per source revision:
KAS-44 recovery11 each driver; KAS-45 recovery17 each; KAS-46 selected polling67;
KAS-47 selected polling76; KAS-48 recovery22/source8/helper12/custody30/workspace10/
framing6/publication-ledger2 each; KAS-49 recovery46/source8/inventory28/custody30
each and isolated artifact ceiling20 each; KAS-50 append47/recovery46 each before
its final pure pressure-mapper repair, then recovered handoff6/mapper1 each after.
Child fmt/check/Clippy exited0. These are reused records, not checks run by KAS-19
or proof all historical selections passed against this current base.

Unresolved evidence and handoff boundaries:

- KAS-49 PR #21 merged on explicit user instruction despite two failed current-head
  Rust CI attempts: long-history cancellation physical-items assertion, then
  Sealed replacement `Cpu(Pressure)`. A local broad held-sync admission failure
  was also unclassified. Focused repetitions and source approval do not explain
  these failures. The 2026-10-12 KAS-49 Trakkt comments preserve the proposed
  bounded causal investigation; no expansion was approved or implemented here.
  KAS-50's green polling CI does not establish that those intermittent causes
  were resolved. Integrated admission/retirement reliability remains unqualified.
- KAS-45's additional native publication opcode-unwind timeout has no established
  baseline attribution. KAS-48's native workspace pool-snapshot transient remains
  unexplained; its hosted notification failure was reproduced on clean baseline,
  with subsequent unchanged-head CI success. Retries do not supply causal evidence.
- Actual SIGKILL evidence exists for absent/existing Preparing publication and
  artifact Write/FileSync boundaries; tail corruption/cuts and helper errors/panics
  are injected or constructed real-file evidence. Successful synchronization uses
  actual syscalls. Process kill retains kernel page cache; none proves physical
  power-loss durability. KAS-52 composes the receipt-ledger runner and KAS-20 alone
  qualifies the integrated constrained matrix and records these limits.
- Handoff uses supplied owner/epoch/producer authority, not a durable catalog issuer.
  KAS-50 refuses a changed assigned epoch and preserves the 128-group lifetime
  writer-history bound (129th refuses before launch). Catalog incarnation,
  lifecycle, newer-epoch and coordinator barriers still gate Serving under KAS-21
  and downstream work; Kafka clients and Arcstream readiness remain unverified.

No implementation was deferred from KAS-19: this ticket owns reconciliation,
not fixes or a second qualification runner. Missing evidence stays missing;
completed child statuses do not waive it. KAS-19's final documentation review and
PR/CI delivery gates remain separate from this recorded coverage verdict.

### L2.7 — Integrated storage fault/resource qualification and L3 handoff

KAS-52 composes the runner after KAS-19; KAS-20 alone performs this integrated
qualification after KAS-52. KAS-19 reviews recovery child coverage without rerunning
this matrix. These evidence workers do not absorb implementation fixes.

Drive the real canonical engine in isolated roots on two owners. An independent
external ledger records only observed committed engine receipts, with operation
ID, assigned offset interval and record identities/content hashes. Preserve
ledger persistence and receipt/crash race limitations explicitly: missing ledger
entry is an unknown outcome, not proof of no commitment. After restart compare
all recorded receipts with independent retained readback and exact reducer state.

Exercise actual short/interrupted/error I/O, delayed completions, dropped waiters,
lost receipts, process kills and publication/roll/recovery faults. Include isolated
real ENOSPC, bounded disk/emergency reserve exhaustion, hot/cold partition fairness,
overload/stalled drain, and unchanged aggregate credits after actual joins. Run
native and polling with one CPU under 768MiB and 1GiB limits; retain source/build
hashes, limits/readbacks, failures, syscall ordering and reproduction commands.
Report measured group/queue/write/sync times separately, with no invented throughput
gate or summation of heterogeneous CpuStats byte units.
Distinguish real kernel ENOSPC and process kills from adapter-injected short,
EINTR/error results or deliberately held completion gates. A delayed callback is
not evidence of a physical kernel/device stall. Record which mechanism exercised
each failure case and its limits.

Obtain independent architecture/failure review and resolve applicable findings.
Completion labels syscall ordering/process-crash evidence and the conditional
stable-storage contract separately. Real power-loss/filesystem/device qualification
remains a separate gate before a physical survival claim. Handoff documents exact
KAS-53/54 authority/bootstrap inputs, KAS-56 receipt/visibility mapping and
KAS-23 disk refusal plus KAS-62/63 coordinator replay/internal lifecycle prerequisites. Prerequisite: L2.6.

## Alternatives and scope choices

Publishing empty roots/state before append avoids acknowledging files whose names
are not durably reachable. Using explicit authority inputs avoids the apparent
L2/L3 bootstrap cycle without a temporary catalog: L3 persists Bootstrapping,
calls L2 preparation/recovery, assigns epochs and commits their barriers, then
publishes Serving. Root lifetime and typed receipt boundaries remain reusable
for later distribution; no consensus placeholders or unused remote transport.

Serializing checkpoint qualification before roll keeps the first rolling path's
generation/inventory/anchor behavior tight. Automatic user-log deletion is
excluded from this MVP: retain history to configured disk bounds, report truthful
log-start and refuse safely at capacity. Reject unsupported cleanup/retention
options; no cleanup.policy=delete or seven-day user-log default. Persisted indexes
are optional acceleration if bounded scanning meets the limits. Required durable
producer activity/expiry and coordinator offset-expiry/internal replacement-anchor
lifecycle remain mandatory; pressure never deletes required history. Populated coordinator
interpretation stays in C2, where all mutation still uses this append path.

Every ticket includes independent review and evidence-linked completion. Narrow
supported scope rather than relax a contract. Fixtures are labelled; no fabricated
client success, permissive corruption recovery or Arcstream-specific code.
Early crash/resume tests exercise shared canonical preparation/publication/roll
phase reconcilers, later composed by L2.6; do not add temporary recovery/repair
paths. Full restart recovery is qualified only by L2.6/L2.7, not an earlier
single-phase test.
