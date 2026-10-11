# Segment inventory and crash-safe rolling — KAS-18

Current live-writer acceptance: KAS-43's unchanged integrated scenarios passed
locally on both GNU backends on 2026-10-11 at source
`dc62083fb296c98df19bf5368b7a4c8f001ff001`. Independent final review and
PR/current-head CI remain delivery gates; this local result does not mark a ticket
Done. [The compact current index](../kas-43/README.md) and its single source/artifact
manifest supersede earlier live-writer runs while retaining their historical
provenance. No broker, quota, fixture or assertion changed.

| Live-writer criterion | Current KAS-43 evidence |
| --- | --- |
| Complete None/LZ4 inventory, shared generation nonreuse, exact header/state/checkpoint/source chains and frontiers | Actual three-roll/interleaved-checkpoint scenarios; final revision/Active/H 11/6/7 and exact checkpoints 4/7 on sources 1/5; independent complete Python source/inventory oracles |
| Size/age, content and EpochStart-only/header-only dormancy | Five unchanged trigger entries per backend, including closed-source pressure park/resume |
| No success before completion barrier or false unchanged attempted outcome | Nine checkpoint entries with both oracle flags; final-directory-barrier pending receipt, detach/Closing/panic/preflight; 24 attempted roll-stage fault cases per backend preserve frontiers and fence Offline |
| Actual durable transition images | Six actual roll SIGKILL cases per backend at qualified intent/header/observed final receipt, plus checkpoint process-kill images; exact persisted state/header/Native/checkpoint checks |
| Bounded retained-history descriptors and current resource peaks | Sixteen rolls beyond twelve cached pins; cache peak 9, FD peak 11, startup/task peak 43, retained Log bytes 40,896 on each backend; independent 17-row inventory and source-17 checkpoint at C 48 |

All twelve current invocations exit 0: 36 Rust entries, zero failures. Checkpoint's
nine include an inert child entrypoint, not an additional crash case. The unchanged
harness does not emit numeric Native-byte/item high-water or physical RSS; no
whole-engine/concurrency fit is inferred. Those measurements remain part of KAS-20
integrated qualification. Exact interrupted Preparing recovery, missing Active
rejection and recovered actor authority now belong to KAS-19 and its approved
children, preserving their acceptance rather than blocking this live-writer scope.
No restart, power-loss, Kafka Serving or Arcstream acceptance is claimed.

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
