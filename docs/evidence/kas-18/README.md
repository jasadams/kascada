# Segment inventory and crash-safe rolling — KAS-18

Current live-writer coverage, reconciled 2026-10-11 from fetched `origin/main`
`7cecc457f41cc3fb24dbb6fa4bfc43ef1dfac792`: KAS-17 and KAS-43 are Done.
[KAS-43 PR #14](https://github.com/jasadams/kascada/pull/14) merged at this base;
its final head `5070befe2713ed8c9c00a0ee2cb2ea9bd08b6e3a` received independent
written approval and both CI checks passed. The KAS-43 index's pending delivery
wording describes its pre-handoff snapshot; those gates are now satisfied for
KAS-43. This KAS-18 documentation reconciliation still requires its own independent
review, PR and current-head CI and does not mark KAS-18 Done.

Reuse is source-qualified, not inferred from ticket status: all **516** inputs in
[KAS-43's single manifest](../kas-43/manifest.json) match this checkout byte for
byte, including actor, CPU, physical publication, tests, oracles and embedded
fixtures. Its canonical source-map SHA-256 remains
`399ed95c237c9d25ed083562fa3485b87812ba7aae78d2ade6aab1fd094b7022`.
All 316 retained artifact hashes and 13 tracked log hashes also match.
The manifest preserves generated names separately from retained historical paths;
byte-identical historical storage is evidence of this run only through that index.
The qualified executable hash remains recorded there; source equivalence does not
claim a new compilation or new scenario execution on this documentation branch.

[The twelve recorded invocations](../kas-43/results.json) at executable source
`dc62083fb296c98df19bf5368b7a4c8f001ff001` all exit 0: 18 Rust entries per GNU
backend, **36 total, zero failures**. Checkpoint's nine include an inert child
entrypoint, not another crash case. The canceled native-trigger queue wait is
excluded; the subsequent native trigger run passed. No executable inputs changed,
so no affected live scenario requires rerun. The following is the one current
KAS-18 acceptance map; [KAS-43's index](../kas-43/README.md) provides run details.
Source links identify the named assertions below in the exact hashed files.

| Live-writer criterion | Source assertion and actual evidence | Scope/result |
| --- | --- | --- |
| Durable old-Sealed/nonserving Preparing intent precedes successor creation | [CPU roll encoder](../../../src/cpu/roll.rs) derives old terminal C/sequence/seal end, status 3 old row and status 1 successor, intent active=0, pending UUID/base/predecessor and burned H. [Actor publication plan](../../../src/storage/append/roll.rs) orders intent/header/final; [metadata chain `publish`](../../../src/storage/append/metadata_chain.rs) requires the qualified stage-zero capability before requesting stage 1. [SIGKILL assertions](../../../src/storage/append/roll_crash_tests.rs) check no successor exists at qualified intent, exact old/intent state equality and pending operation `5b` ×16, old/new 1/3, base/predecessor C 3. | Both codecs × three stages = six actual kills per backend; [polling log](../kas-43/crash-polling.log), [native log](../kas-43/crash-native.log), persisted images indexed by manifest. No resume claim. |
| Successor file/name barriers precede Active installation and successful receipt | [Physical publication](../../../src/io/publication.rs) completes write, file fsync, rename and directory fsync before its witness; metadata chain qualifies each stage serially. `apply_roll_publication` requires published/qualified prefix 3, exact hashes, identities and stage-zero proof before installing inventory/writer. [Driver `roll_io_done`](../../../src/storage/append/driver.rs) replies only after that installation. SIGKILL stage 1 checks durable header with intent still canonical; stage 2 checks observed receipt hashes against actual header/final state. | Crash logs above; [checkpoint tests](../../../src/storage/append/checkpoint/tests.rs) additionally hold final directory barrier and assert receipt pending, with both oracle flags in [polling](../kas-43/checkpoint-polling.log)/[native](../kas-43/checkpoint-native.log). Source ordering plus process images; no device power-loss guarantee. |
| Exact inventory, generation nonreuse, terminal C/sequence and retained checkpoint anchors | [Shared `reserve_generation`](../../../src/storage/append/checkpoint.rs) uses checked H+1/revision increments; CPU verifies exact H+1, nonzero/different operation and terminal/checkpoint relationships. [Three-roll assertions and independent Python oracle](../../../src/storage/append/roll_tests.rs) check generations 1→3→5→6 with checkpoints 4/7, revision/Active/H 11/6/7, sources 1/5, C 3/9, sequence 2/4 and exact checkpoint hashes. Complete source oracles validate Native bytes, headers, predecessor links and ordinal/seal chains; frontiers stay unchanged by roll. | None/LZ4, both backends; [polling](../kas-43/multiroll-polling.log), [native](../kas-43/multiroll-native.log), exact exports in manifest. Integer exhaustion has a checked refusal in source; this current matrix does not execute an actor at maximal H. Historical [CPU qualification](roll-cpu/) is prerequisite evidence, not a new current runtime exhaustion pass. |
| Bounded size/age triggers and dormant empty/control-only successors | [Trigger tests](../../../src/storage/append/roll_trigger_tests.rs) independently decode generated state/header/checkpoint; content triggers once, EpochStart-only and header-only successors do not keep rolling. Closed-source pressure parks until external work resumes. Actor capture refuses C≤base and bounds inventory to 512; driver retains one maintenance slot. | Five entries per backend, [polling](../kas-43/triggers-polling.log)/[native](../kas-43/triggers-native.log). No idle workload performance claim. |
| Attempted faults never fabricate success or reversible unchanged outcomes | [Fault assertions](../../../src/storage/append/roll_fault_tests.rs) inject Write/FileSync/Rename/DirectorySync at intent/header/final, require Offline, unchanged committed frontiers and subsequent mutation refusal, then independently decode retained source/checkpoint and successor presence. Driver retains failed attempted maintenance custody. | Two codecs × three stages × four faults = 24 adapter-injected cases per backend; [polling](../kas-43/fault-polling.log)/[native](../kas-43/fault-native.log). These are injected errors, not kernel ENOSPC or physical stalls. |
| Bounded retained-history descriptors and admission | [History assertions](../../../src/storage/append/roll_tests.rs), `repeated_roll_closes_history_beyond_cached_pin_allowance_and_checkpoints_old_source`, perform 16 rolls beyond twelve cached pins, exercise pressure/refund/held close, old-source reads and checkpoint, and independently compare disk/inventory/source bytes. Actor precharges slot, snapshot, source pins, staging, all three publication objects/destinations and task/outcome capacity before submission; uncertain work retains custody. | [Polling](../kas-43/bounded-history-polling.log)/[native](../kas-43/bounded-history-native.log): cache peak 9, FD peak 11 (bound 14), task/startup peak 43, retained Log 40,896 bytes. Exact 17-row inventory/16 Sealed, Active/H 18/19, revision 35, checkpoint 19 on source 17, C 48/sequence 17. |

Numeric Native-byte/item high-water, physical RSS and whole-engine/two-partition
concurrency fit are not emitted by this harness and remain unverified KAS-20
qualification. Native defaults remain 64 MiB/256 items; no quotas, fixtures or
assertions were changed. Generation exhaustion is source-reviewed as above, with
no claim of a new maximal-generation actor run. No new implementation deferrals.

Exact interrupted Preparing reconciliation, missing Active rejection and recovered
actor authority remain [KAS-44–50/KAS-19](../../planning-backlog-split-proposal.md);
[KAS-52/KAS-20](../../planning.md) own independent receipt-ledger composition and
integrated qualification. Preserve those acceptance gates. SIGKILL retains kernel
page cache; no restart recovery, power-loss, Kafka Serving, real-client broker
compatibility or Arcstream acceptance is established here.

## Historical prerequisites and earlier integration

The source-specific descriptions below retain original evidence and gaps. Their
old next-ticket/status statements are historical; the current live-writer map above
and the approved [execution plan](../../planning.md) control current scope.

The unified bounded namespace scanner has final independent source clearance:
namespace-inspection/source-review.md. Its87 IO and15 preparation tests pass
perGNU backend; those IO-only admissions do not establish whole-engine maximum
custody fit or resume authority. The strict framing, shared pure epoch transition
and fixed semantic group kernels are separately reviewed prerequisites. Their
evidence is in framing-scan/, epoch-replay/ and semantic-group/. The shared epoch
change also passes all39 canonical append entries perGNU backend with both
checkpoint oracle flags. Complete funded source/projection reading, checkpoint
prefix comparison, physical import, provenance, resynchronization and exact
Preparing resume remain unfinished.

The next ticket after actual KAS-18 completion is
[KAS-32: architectural review toward full Kafka replacement](https://trakkt.app/issues/KAS-32),
which blocks KAS-19. It assesses the complete design independently of Arcstream
acceptance and includes complexity and milestone-driven shortcuts. It has not
started and does not waive the remaining current acceptance gates.

The independent pending-roll/state/header oracle and complete source-chain
verifiers are integrated. The frozen literal/model suites pass19 roll relation,
14 complete source,9 checkpoint-on-Sealed-source and23 storage self-tests; the
existing62 oracle tests pass with one optional external skip. Source digest
assertions retain all19 original bytes/hashes; the integrated source manifest
lives with its fixtures. First source journals are actual qualified KAS-17
outputs; successor journals and large inventories are explicitly modeled wire
fixtures, not actor observations. See oracle-prerequisites/INTEGRATION.md and
integration.json for provenance, independent reviews and selective files.

Checkpoint's sole fixed3 physical publication runner and fixed2 displaced-state
retirement are extracted into owner-private append::metadata_chain. Typed domain
preparation, capture, reservation and installation remain checkpoint-owned. The
old physical loops are removed. Main polling regression passes all9 unchanged
checkpoint test entries with both independent oracle flags enabled, including
actual process-kill images. Native integrated regression also passes all9 unchanged checkpoint entries
with both oracle flags enabled.
See metadata-chain/root-review.md and the exact isolated handoff/qualification.

Canonical segment custody and the shared typed checkpoint/roll CPU kernel have
been selectively integrated after independent review. Startup retains a small
typed reversible phase until accepted actor activation; canonical custody keeps
exact generation-qualified writer and committed-source keys, sole file/ledger
pairs and historic headers from qualified preparation. The staged ownership
suite passed31 append checks on each GNU backend with checkpoint oracle flags;
this is isolated evidence pending the main checkpoint collector integration.

The staged Native-item admission failure is preserved and diagnosed in
custody-integration/: used256/requested1/limit256 in an unnecessary duplicate
RootLease pin. Deduplicating that pin preserves its actual AdmissionScope root
ownership and passes the unchanged fairness test; all9 append-parts checks pass
independently on both backends. No limits or failure expectations changed.

The roll CPU prerequisite passes seven independently reviewed tests on both GNU
backends, including actual off-owner511-to512 encoding against independently
generated bytes. Its synthetic maximum inventory does not establish511 real
journals or durable rolling. Review and integration scope are in roll-cpu/.

The canonical complete-inventory checkpoint collector is integrated onto the
same physical chain. Actual Roll uses typed intent/header/final images and qualified
physical barriers, then installs sole segment custody while retaining the committed
source anchor. Four automatic size/age and epoch-only dormancy tests pass on each
GNU backend with independent host decoding of actual files. See actual-roll/.

The first actual multi-roll test exposed an invalid scope guard: a validation-only
handle was incorrectly checked as an admitted operation. The corrected Core
ownership check retains accepted Closing/fencing rules; actual capture/CPU/physical
operations separately retain funded scopes. Independent review found no weakening.
The multi-roll test subsequently encountered preintent Native-item admission
pressure at used256/requested1/limit256; its original failures and actual GDB trace
are preserved. That intermediate failure is superseded by current-integrated/.

Exact Preparing reconciliation and final constrained
qualification remain unfinished. No missing feature is substituted with model
evidence or treated as complete.

The inactive read-only persisted-snapshot inspection prerequisite passes three
focused real-file tests on each GNU backend, with independent host CRC/shape/SHA
checks, actual damage, pressure/refunds and fencing. See snapshot-inspection/ for
logs, source hashes and independent review. It grants no resume, replay, resync,
canonical namespace selection or Serving authority; held-read cancellation and
additional metadata cases remain qualification gaps.

The fixed metadata-publication session passes 68 IO checks on each GNU backend
and is integrated into the sole checkpoint/roll metadata chain after independent
source review. Comparable actual preflight uses 92→76 Native items (16 fewer);
startup helper-tail custody adds nine Native items per shard. These subtotals do
not establish complete-engine fit. On that source the actual third roll refused
preintent at Native used256/requested1/limit256 in prospective close observation.

Current integration passes all nine checkpoint entries and four actual size/age
trigger entries on both GNU backends. An exposed metadata-task panic classification
race was corrected: a missing accepted metadata outcome reports Offline, while
preflight refusals remain reversible. Runtime supervisor diagnostics still report
the actual panic. See metadata-chain/session-primitive.md, session-review.md,
engine-session/ and helper-tail/. Reconciliation and final constrained
qualification remain incomplete; no Arcstream replacement readiness is claimed.

A subsequent independently reviewed sole FileCore close-control transfer and
source-pin identity-alias removal advance the unchanged real multiroll scenario
through all three rolls on both GNU backends. On that source it FAILED at final checkpoint
preflight (Native256/request1 at candidate identity1), before its full host oracle
runs. See close-control/ for actual failures/current checkpoint9 and trigger4
passes per backend. This supersedes the earlier third-roll refusal location,
not its preserved historical evidence; KAS-18 remains incomplete.

The independently reviewed close-terminal consolidation removes redundant
per-FileCore completion state and saves two more Native items per core. Actual
helper-panic tests exposed and corrected wake publication during active unwind.
The final source passes 76 IO tests per backend and the unchanged full multiroll
scenario through its final checkpoint and host oracle. Current integration also
passes checkpoint9 with both oracle flags, triggers4, roll faults24 and actual
SIGKILL6 per backend. See close-terminal/ and current-integrated/ for source hashes,
logs, persisted bytes and reviews. No limits were increased.

Review identified a missing linear live-custody recovery handoff: failed
maintenance stays private and the driver fences its owner. Snapshot validation
cannot establish current named-state/source authority. Those gaps are explicit in
roll-reconciliation.md; bounded manifest namespace inspection is the next read-only
prerequisite, followed by qualified source replay and reconciliation.

The shared allocation-free framing scanner passes six focused codec checks with
actual independently qualified multiroll bytes, CRC-correct broken seal links,
error/drop poisoning and a measured two-CRC payload work cap. See framing-scan/.
It is a read-only prerequisite; Native semantic/reducer validation, physical
import and resynchronization must still precede any recovered source authority.
