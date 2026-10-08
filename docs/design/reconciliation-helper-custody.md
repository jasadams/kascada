# KAS-35: adapter-owned accepted helper custody

Status: decision for the KAS-36 fixed reconciliation and KAS-37 rooted publication
Open migrations; no production lifecycle change is delivered by this note. This
supersedes the KAS-18 WIP six-guard correction previously recorded here.
[KAS-33 resource policy](runtime-io.md#kas-33-separate-backing-alias-and-operation-accounting-2026-10-05)
and KAS-34 byte-only aliases are prerequisites. The
[architecture review](../reviews/architecture-2026-10-05.md) finding 4 motivates
one shared lifecycle extracted from these two operations, not a workflow framework.

## Invariants and owners

The IO adapter owns accepted physical work: immutable input, raw-descriptor pins,
root pins, admitted execution resources, terminal result and retirement. A public
receipt or semantic worker observes it; neither owns its continued execution.
The owning shard alone controls FIFO admission, local custody and result adoption.
Helpers execute filesystem bodies and publish immutable results; they never mutate
partition state. Local shard ownership is distinct from distributed leadership;
this decision grants no recovery, leadership or writer authority.

An accepted helper retains every descriptor/root and funding obligation through
actual body exit, including unwind. Terminal result availability, helper-body
retirement, descriptor close and pool/thread join are different boundaries. A
panic or lost interest cannot authorize cancellation, resync, removal, retry or a
successful acknowledgement. Unknown mutation remains unknown until separately
qualified recovery. Preserve the existing reconciliation body/result and rooted
Open verification, exclusive creation and file/directory barriers.

## Source-grounded lifetime map

The fixed reconciliation operation is at most three existing-file synchronizations
and three exact-orphan unlinks. Its `ReconciliationJob`/`ReconciliationBody` use raw
FDs; `Custody` retains root/directory handles, six file/SharedFd pins, ancestor
slots, verification FD credit and Job/Lane/SyncLane. The current private helper
receipt contains `ReconciliationCompletion`; success waits `poll_retired`.
Worker Drop latches terminal before destroying its inner future.

Rooted Open uses `OpenPublicationJob`/`OpenBody`: predecessor and parent raw FDs,
root, ancestor components and temporary name. `PublicationBindings` reserves the
exact file/directory cores and their closes. `OpenedPublication` returns owned
root/directory/file descriptors. The session `Owner` independently retains these
bindings and execution; `retire` attaches unconsumed successful Open descriptors
to those exact funded cores. Losing the worker after Open succeeds must preserve
that adoption/close path, not drop descriptors under released FD/root credit.

| Boundary | Reconciliation | Rooted Open | Shared custody rule |
| --- | --- | --- | --- |
| Prepared, not accepted | Fixed body, names, pins and result/close resources reserved | Body, predecessor/parent pins and exact prospective cores reserved | Refusal returns inputs/refunds partial claims; permit Drop mutates nothing. |
| Accepted, FIFO/capacity pending | Whole fixed program owned by adapter | Requested Open owned by adapter; later publication stages still require semantic approval | Preaccepted adapter task owns dispatch and retirement; observer loss cannot retract this job. |
| Dispatched/held body | Raw-FD pins and entered Lane/Sync/Job stay live | Same pins plus all prospective FD/close credits stay live | Helper owns body and one terminal/retirement token; owner custody retains resources independently. |
| Result stored, body not retired | Original completion/witness/name credits retained | Returned descriptors/root retained in result | Result presence alone releases nothing and permits no observer take. |
| Body retired | Deliver original completion or retain/drop it without authority | Adopt descriptors into exact cores before delivery or tracked close | Owner may consume once; unconsumed results drain without public interest. |
| Execution and shutdown retired | Release fixed Job/Lane/Sync/pins after helper retirement | Retain resources needed by native write/Finish/Close; never release the session bundle at Open alone | Close observers prove descriptor retirement; runtime drains tasks and actually joins helpers/owners before claiming shutdown/refund. |

## Minimum shared API and representation

Add an IO-private accepted-helper seam owned by `IoAdapter` (proposed names below).
Use a closed two-variant input/result enum and explicit typed adoption branches;
no user closures, generic callback dispatch, storage-owned controls or arbitrary
recovery programs. Existing filesystem bodies remain authoritative.

```rust
// Proposed signatures; not implemented APIs.
enum HelperInput { Reconciliation(ReconciliationBody), RootedOpen(OpenBody) }
enum HelperPayload {
    Reconciliation(ReconciliationCompletion),
    RootedOpen(Result<OpenedPublication, StageFailure>),
}
enum PhysicalTerminal { Returned(HelperPayload), FailedUnknown, NotDispatched }
enum ObservedValue {
    Reconciliation(ReconciliationCompletion),
    RootedOpen(Result<OpenAdopted, StageFailure>),
}
enum ObservedTerminal { Returned(ObservedValue), FailedUnknown, ObserverFailedUnknown }

IoAdapter::prepare_helper(input: HelperInput, pins: HelperPins,
                          execution: ExecutionCustodyRef)
    -> Result<PreparedHelper, HelperPrepareRefusal>;
PreparedHelper::accept(self) -> Result<HelperObservation, HelperAcceptRefusal>;
HelperObservation::poll_terminal(&mut self, cx: &mut Context<'_>)
    -> Poll<ObservedTerminal>; // physical outcome only after retirement/adoption
```

`HelperPins` is a closed operation-specific bundle: reconciliation's existing
pins/ancestor/verification reservations, or Open's parent/predecessor pins and
exact prospective bindings/close reservations. Refusals own the exact input,
pins and execution reference. Prepare reserves the full bundle and the bounded
tracked task before mutation. Accept validates the local assignment and installs
that task before acknowledging acceptance; launch refusal returns the intact
prepared job, with no FIFO insertion or dispatch. No process abort is needed.

One adapter-local `ExecutionCustody` owns the original admitted Job and Lane/Sync
slots. Reconciliation uses it once; publication retains its existing session-wide
bundle across Open, native write, Finish and close. `ExecutionCustodyRef` retains
that same allocation, not a second admission token or duplicated Job. The adapter
custodian holds the execution reference and pins until the helper retires; worker
unwind drops only its observing reference. Enter FIFO/Sync in custody before
helper dispatch. This must retain the current ordering/exclusion boundary even
when the observer disappears. No fallible reference admission after acceptance.

For each accepted helper use one small thread-safe terminal cell with one
monotonic helper token: optional typed terminal value, retired bit and private
adapter-task waker. The local tracked adapter task owns dispatch, pins, execution
reference, and result adoption/drain. The helper token owns a separately funded
cell reference; the cell has no reference back to the task or local custody. A
small mutex protects only this cross-thread completion cell, never partition
state. Public wakers stay in owner-local observation; no requester callback runs
from helper retirement. The raw `HelperPayload` has one authoritative slot;
there is no parallel private receipt plus second physical-result store. On
retirement the adapter moves it out once and adopts/maps it into an owner-local
observed result. `OpenAdopted` is only a status/binding identity, never raw
descriptors or an additional owning alias. The exact file/directory descriptors
move into the reserved cores; the returned root moves into the existing funded
publication work for transfer to Finish if that stage is approved. On stop, the
custodian releases that root only with the funded descriptor/close obligations.
No observer can race the custodian to claim those descriptors or the Finish pin.

Unbox in a separate call before entering the unchanged owned body. Catch body
unwind while RAII descriptors, paths and credits remain owned. Outside that catch,
publish `Returned` or `FailedUnknown`, dispose body obligations, then retire the
single helper token. The adapter consumes a result only after token retirement.
Open's returned descriptors are still live obligations: move them exactly once
into the preclaimed cores on the owner, retaining root/FD/close funding, whether
there is a surviving worker or only the custodian. Unobserved reconciliation
witness/name leases are disposed only after body retirement. Retired means no
body use can remain, not that a result-owned descriptor or helper-pool tail has
already been disposed. Per-operation retirement does not require a pool join;
the queue/dispatch wrapper can outlive the body under startup-held tail funding.

## Failure, funding and orderly shutdown

Supported body panic behavior is unwind, terminal unknown, then resume the original
panic to existing pool supervision. The pool records failure and the runtime
closes admission; it still drains accepted tasks and joins the pool and owners.
This is controlled runtime failure, not local retry or process abort. Abort builds,
double panics in destructors and foreign-thread misuse are outside this supported
unwind guarantee; they are not graceful shutdown evidence.

Requester Drop detaches observation. The owner-local observation has a failure
latch and public waker separate from the physical cell. Semantic-worker unwind
sets the latch before dropping its observing future and wakes the public waiter;
`poll_terminal` returns `ObserverFailedUnknown` (public TaskFailed/unknown) without
waiting for held physical work. This latch wins over an untaken observed result;
an already taken result cannot be revoked. It never overwrites the physical
terminal or drops its payload: the adapter still dispatches, adopts and drains,
and disposes any undeliverable observed result after physical retirement.
Publication may stop unrequested future stages, but cannot cancel accepted Open.

A pool capacity refusal returns the undispatched body for bounded waiting. Pool
closure before dispatch stores `NotDispatched` after disposing the unused body
and token, with no new mutation. Map it to reconciliation's empty witness arrays
and `ReconciliationFailure { action: Ancestors, namespace_may_have_changed: false,
error: helper unavailable }`; map Open to `StageFailure { stage: RootVerification,
mutation_attempted: false, error: helper unavailable }`. These are ordinary failed
observed results, not unknown physical failures. A latched observer failure still
wins delivery without changing this known physical outcome. Capacity waiting
reuses its preclaimed waiter and admitted job. Closing rejects new preparation;
preaccepted tasks run under `validate_assignment`/`TaskPermit`.

Panic handling covers the operation body and observer, not arbitrary corruption
of the custodian itself. The custodian is a narrow non-user-code state machine:
no external callbacks and no fallible admission on its retirement path. Migrations
must audit ownership through every poll/drop and transfer boundary; unexpected
custodian failure cannot be reported as successful retirement or shutdown. Held
work may delay drain indefinitely; a timeout retains supervision and obligations,
and a forced kill remains failed shutdown.

Preflight funds actual body/cell/custody/task backing layouts, bounded result
capacity, all handle bytes (KAS-34 zero alias items), paths/names, helper box,
capacity waiter, root/file/SharedFd pins, ancestor/verification FD reservations,
prospective cores and their preaccepted close tasks. Job/FileJobs, Operations,
FDs, CachedFiles and Sync occupancy keep their dedicated meanings from KAS-33.
Retain the whole operation bundle through its relevant physical boundary; neither
receipt Drop nor a result flag refunds it. Pool queue/box/completion tails remain
startup-funded by `runtime/helper_tail.rs` until actual pool join. No quota increase,
post-dispatch allocation/reset or new concurrency-fit claim follows from this
representation; KAS-36/37 must measure their exact changed layouts and refunds.

## Migration and acceptance evidence

KAS-36 removes reconciliation's dependency on publication `PhysicalRoot::prepare`:
no six guards with five immediately discarded, no publication result slots and no
unused `NativeGuard` loan. Its private helper receipt, worker/custodian terminal
coordination and frame controls become this single seam. Retain the current fixed
body/result, prefix/failure certainty, pins, FIFO exclusion and real exit boundary.
KAS-37 routes rooted publication Open through the same seam and removes Open's
slot/guard/result coordination from the session. Native/Finish retirement and
session stage approval remain explicit existing obligations: this decision does
not delete their guards or loan while those paths still use them. An unused loan
must not be required merely to run Open. Remove obsolete migrated machinery;
do not keep two accepted-helper implementations beside one another.

| Migration gate | Required failure/held-helper evidence |
| --- | --- |
| Pins and exclusion | Hold the real helper; drop requester and panic observing worker. Root lock, FD/file/ancestor credits and Job/Lane/Sync remain held; following FIFO work cannot bypass it. Release gate and verify exact refunds after real close/join. |
| Terminal and mutation certainty | Body panic before and after a mutation attempt yields terminal unknown, never success/resync/removal authority. Ordinary returned failures preserve the original prefix/action or StageFailure evidence. No permanently pending observer. |
| Open result custody | Hold helper after exclusive creation, lose worker, then finish. Exact returned descriptors attach to reserved cores and tracked close; root/FD funding survives actual descriptor retirement. Cover success stored before observer loss. |
| Acceptance and Closing | Partial prepare and launch refusal return exact inputs without mutation. Accepted jobs survive lost observers and run/drain in Closing under exhausted Native headroom, with no new task/reference admission. Pool closure before dispatch is definite no-new-mutation failure. |
| Final boundary | Check no duplicate result take or owner/control cycle; bounded pool occupancy/waiters, no leaked task/lease, helper outstanding zero and actual helper/owner joins. Qualify affected native and polling paths at migration boundaries. |

Source basis: `src/io/reconciliation.rs` (`Custody`, `run_reconciliation`,
`unbox_reconciliation`, `retire_reconciliation`), `src/io/publication.rs`
(`OpenBody`, `OpenedPublication`, `OpenPublicationJob::run`),
`src/io/publication/session.rs` (`Owner`, `Worker::drop`, `retire`),
`src/io/publication/session/physical.rs` (six slots/native loan), `src/runtime.rs`
(`TaskPermit::launch`, task drain and pool join), `src/runtime/helper_tail.rs` and
`vendor/compio-driver/src/asyncify.rs` (bounded dispatch and panic supervision).
These sources establish the constraints; current WIP abort-on-launch branches and
specialized controls do not implement this decision. Review and documentation
checks qualify KAS-35 only. KAS-36/37 own implementation and the gates above;
scanning/full inventory, fresh replay, exact Preparing resume, Serving, real-client
compatibility and power-loss durability remain outside this decision.

Alternatives rejected: storage-owned duplicated custody hides the physical boundary;
reusing six publication guards and an unused native loan charges unrelated work;
worker-owned pins fail on unwind; generic workflows expand this two-operation
seam; aborting on supported panic evades drain/join obligations. Keep native I/O
retirement distinct and broaden helper variants only through separately reviewed
operation migrations.

## KAS-36 implementation and focused evidence

KAS-36 migrates only the fixed reconciliation program. `io/helper_custody.rs`
owns typed immutable input/pins, one physical terminal slot/token, acceptance,
FIFO/Sync entry, bounded helper dispatch/capacity waiting, observer isolation,
physical retirement and drain. `reconciliation.rs` retains validation, pin
preparation, the canonical filesystem body and public result. The closed enums
have only the real reconciliation branch; KAS-37 adds rooted Open and its explicit
adoption branch without a dummy supported operation now. Publication's existing
six-slot control remains only for its unmigrated paths.

A single tracked adapter task contains a separately caught semantic observer.
This is a bounded implementation adjustment to the proposed two-task topology:
two independent launches cannot atomically return intact inputs if the second
launch refuses. A named, unpolled custody task returns its observer/control and
task permit on launch refusal; FIFO insertion happens after successful launch.
`ReconciliationPermit::execute` now returns receipt or the intact permit/error;
only its four reconciliation test calls and one storage call change. Storage
marks mutation started only after acceptance. Observer panic closes runtime
admission immediately through its existing funded supervisor identity, latches
public unknown before disposal and leaves accepted physical work running. The
tracked task returns its failure only after real retirement. An untaken public
success is revoked if requester wake panics; an already taken result is final.

The cell backing includes Arc header/alignment and inline result capacity (one
allocation item). Cell/token aliases charge bytes with zero items. Owner backing
and aliases use `LeasedArc`; task credit funds the named tracked frame. Two
simultaneously boxed async frames reserve their exact compiler sizes and two
allocation items before acceptance. The helper box, names/paths, original
Job/FileJobs, file/SharedFd/root pins, ancestor cores, verification FD credit and
capacity waiter remain individually funded. No native loan, discarded helper
guards, private helper receipt, second physical result store or retirement task
is retained. Startup helper-tail funding survives pool join; operation resources
survive actual helper retirement and funded descriptor close separately.

Focused tests in `io/reconciliation/tests.rs` use the real helpers, filesystem,
owners and joins: lost interest while held with ancestor/root/descriptor pins,
FIFO, admitted Job/Sync and exhausted Native bytes during actual Closing;
semantic panic both before dispatch and while held; body panic before and after
real unlink; requester-waker panic after stored success; intact launch refusal
and exact retry; host-side pool closure before dispatch yielding empty witnesses
and definite no-mutation failure. Every fixture checks helper outstanding/running/
queued zero after pool join and every resource pool/count zero after owner joins.
The existing fixed reconciliation tests retain durable-prefix/action certainty,
wrong-directory refusal and exact physical-close evidence. Backend/check command
results and compiler layout measurements are recorded with the ticket validation
report; no compatibility, restart/Serving or power-loss claim follows.

Closed-pool evidence has two distinct outcomes. A real separately preclosed and
joined pool is selected only by a `cfg(test)` dispatch fault hook: reconciliation
runs the actual `AsyncifyPool::dispatch` refusal path, returns empty witnesses and
no-new-mutation BrokenPipe/EPIPE failure without postaccept error-message
allocation, and its descriptors retire through the canonical main
pool before real main-pool/owner joins and zero-budget checks. Production always
selects the canonical pool. Forced premature closure of that entire main pool
with live descriptor obligations initially produced SIGABRT at the existing
`FileCore::drop` closed-pool branch (`io.rs:883`); that close subsystem limitation
remains unsupported and is not repaired or claimed as graceful shutdown here.
Normal Closing, observer/body panic and capacity-pressure fixtures use the actual
canonical pool and its normal drain-before-join ordering. Partial verification-FD
prepare refusal separately checks exact Native/Operations/FileJobs/FD refunds,
no dispatch/lane/mutation, retained original inputs and a successful exact retry.

Qualification on final behavioral source: `cargo check --locked --all-targets`
passed; GNU `reconciliation` selection passed 26 tests on each polling/native
backend. Both emitted the same debug-test layout in bytes: helper box 752, owner
value 2216 (plus `LeasedArc` backing/header/alignment charge), terminal backing
448, cell alias 32, helper-token alias 32, tracked custody frame 128, and two
simultaneous boxed frames 1872 combined. The test owner includes qualification
controls; production and test layouts are each computed before admission rather
than assuming these measurements are interchangeable. This is a layout/refund
qualification, not an increased quota or concurrency-fit claim. A justified
inline-result enum lint allowance and private future type alias preserve these
layouts and avoid an additional result box after dispatch. Final fmt/check/clippy
exit evidence is retained in the local ticket report.

## KAS-37 rooted Open implementation and focused evidence

KAS-37 migrates only rooted Open onto the shared typed helper dispatch, body
unwind and one-slot terminal/token. `OpenPublicationJob`, `OpenOutput`, its private
receipt and duplicate unbox/catch/resume boundary are removed. Session physical
control loses its three Open slots/guards; three Finish slots and its native loan
retain their existing behavior. `open_body` remains authoritative and unchanged:
root/no-follow checks, ancestor barriers, exclusive creation and returned
StageFailure evidence stay intact. Normal delivery and unobserved retirement now
use one exact-core descriptor-adoption function. No partition/distributed authority
or alternate append path is introduced.

Session Owner retains Open cells and pending inputs with the original bindings,
root/raw-FD pins, Job/Lane/Sync, waiter and funded close obligations. Input enters
owner custody before FIFO waiting; shared dispatch restores it before any capacity
await. On worker unwind the existing custodian resumes the original lane/input,
waits actual token retirement, adopts unconsumed returned descriptors exactly once
and only then releases execution. A consumed bit prevents a second physical take;
there is no second result store or new task. Moving the whole session/native/Finish
program into reconciliation's single-operation task was rejected as wider scope.

The two closed input/payload enums deliberately retain inline ownership with
narrow `large_enum_variant` allowances, matching the terminal's existing rationale.
On this x86_64 GNU compiler the input enum is 712 production/720 test bytes
(largest body 704/720, Open body 216/224); payload is 368 bytes in both builds
(reconciliation 368, Open result 72). Actual compiler layouts, header/alignment,
cell/token references, pending-owner storage and task frames are funded before
mutation. Boxing does not remove the owned payload's funding and adds a backing
item; boxing a returned result without preclaim would allocate after dispatch.
No quota increase or useful-concurrency claim follows. Debug-test preclaim ledgers:
standalone three plans 37 items/796352 bytes; session 35/542744; two sessions
70/1085488. Item counts and dedicated operation/FD/cache/job meanings are unchanged.

Final qualification: fmt check and all-target package check exit 0; publication
selection passes 62 library tests plus one matching integration test on each GNU
polling/strict native backend; reconciliation selection passes 26 on each. Real
held Open interest loss, worker/body panic, success stored before worker loss,
FIFO/capacity-pending loss and Closing under exhausted Native headroom verify
original terminal behavior, exact descriptor adoption/close, helper outstanding/
running/queued zero after join and all pool/count refunds. An early test-only
assertion incorrectly registered a requester waker in the private cell and timed
out (own harness terminated); its replacement reads retirement without registering
a waker. The first complete behavioral run passed 60/62, with only the two old
byte-ledger expectations failing; measured layout updates restored both. Initial
Clippy rejected the two deliberate enum layouts; final fmt check and package
preflight Clippy both exit 0 with the explained narrow allowances. Independent
review still assesses that layout choice. No deferrals. This does
not qualify Serving, real-client compatibility, restart or power-loss durability.
