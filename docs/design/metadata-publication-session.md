# Fixed metadata publication IO session — KAS-18

Status: implemented as the canonical fixed three-stage metadata IO primitive
and integrated into the single checkpoint/roll physical chain. Qualification is
in progress. Primitive68 IO tests pass both GNU backends; checkpoint9 and trigger4
integration cases pass both. Actual third-roll qualification still exposes
persistent pre-intent Native-item pressure; no whole-peak fit or KAS-18 completion
is claimed. Standalone APIs share the authoritative operation body.

## Fixed interface and authority

One owner-private session prepares exactly three immutable PublicationPlans:
guarded state intent, exclusive immutable checkpoint/header, guarded final state.
Direct preparation must reserve one shared Job/ready slot, independent tracked IO
task, execution resources and fixed handoff/results, rather than first constructing
three full standalone PublicationPermits. Preserve the public standalone primitive
for existing callers. Share the same execute_file transfer/sync/rename code;
there is no new serializer, append path or arbitrary callback.

Proposed private API: prepare_serial_publication(specs, first_predecessor) returns
an unstarted linear session plan. It exposes the three exact preclaimed file
identities and prospective intent predecessor/close observation for engine disk
binding. start consumes the preaccepted task and returns an owner-local requester.
request_next(index) permits only the next fixed stage; poll_stage(index,cx) takes
that stage's one terminal result. These operations allocate and admit nothing.
The requester exposes no raw descriptor or durability capability.

The common metadata_chain remains the sole semantic coordinator. It validates
accepted authority and retains the matching disk plan before requesting stage0.
Only its actual qualified result mints CheckpointBurned or RollPreparing. It checks
the matching closed domain, exact declaration/hashes and accepted authority before
requesting stages1/2. The IO worker cannot bypass that handoff by eagerly executing
all plans. Caller interest loss does not authorize a later stage or refund an
attempted object.

## Task, lane and control custody

The independent tracked IO worker owns all plans and physical resource obligations.
It parks without a physical lane between stages. For each requested stage, enqueue
its same reserved adapter slot anew in the authoritative FIFO, acquire the shared
sync loan after lane entry, run the original complete file operation, and release
both lane and loan before publishing the result. A parked session cannot monopolize
append IO or consume active-sync occupancy. Never share simultaneous stages.

The control has fixed3 stage states, monotonic
Unrequested→Requested→Running→Completed→Taken, one requester waker and one worker
waker, plus an immutable terminal/stop latch. Each result is taken once. No Receipt
or Completion is reset/reused. Older stage interests cannot clear newer state.
Requester Drop latches stop and wakes the parked worker; an already running file
operation continues to its real terminal boundary, and unrequested later plans
are retired. Worker failure wakes the requester with a typed terminal error.

Worker panic must not release raw-helper FD pins or FileJob/helper credits before
physical retirement. A terminal error latch alone is insufficient. The implementation
must establish an independently retained, precharged active-operation custody/drain
path, or prove that the existing authoritative operation/task guard provides it.
This is an activation blocker, not permission to nest IO directly in a fallible
semantic future. No generic user callback belongs on the worker. Actor/semantic
panic or cancellation must leave the independent worker able to finish current IO,
stop later stages and retire all resources through actual joins.

## Complete preflight and accounting

Before intent: fund exact worker/control/task frame and its supervisor representation,
all fixed slot/waker metadata, shared ready/FIFO/job capacity, shared helper box at
max concrete Open/Finish layout, verification FD, capacity waiter, all names, all
three unopened FileCores/close tasks/result identities and all distinct immutable
helper completions required by the chosen implementation. Preclaim the three
physical disk plans, prospective predecessor and terminal/output task. Capture the
sticky current-state close observer only after all other ordinary claims succeed.
Shared helper resources can be reused only after their previous physical stage
has completed. Do not reset helper receipts to manufacture savings.

A refusing preflight returns the exact buffers/predecessor and leaves canonical
files, owner and disk usage unchanged. During execution every attempted disk token
moves into conservative custody immediately before its stage request; failures
retain actual published/qualified prefixes and artifacts independently. State
refund still needs exact namespace displacement plus actual last-FD close.
Unrequested disk plans remain pending and can refund ordinary reservations.

Before implementation acceptance, record the complete resource inventory and
actual sizeof/control/alias counts, including active-operation panic retention.
Measure the whole third-roll peak with unchanged quotas; sharing fewer lifetime
reservations must reflect actual serial exclusivity, not moving charges to conceal
pressure. Add independent tests for parked FIFO fairness, actual Closing/full
post-admission pressure, semantic Drop/panic during real held helper/sync, each
stage fault and immutable terminal/waker retirement. Preserve all standalone IO
and metadata-chain tests, including actual process-crash images and scoped oracles.

## Proposed physical retirement mechanism, still awaiting review

Preaccept one separate owner-local custody-retirement task. Its fixed state owns
preclaimed aliases for the canonical directory, original state and all three
prospective candidate FileCores. The initially unopened candidate cores acquire
actual descriptors later; keeping those same cores alive pins their close
obligations without transferring owner-local FileHandle/Rc values to helper threads.
No root/actor reference cycle is permitted.

Preclaim one shared worker-safe execution control and six distinct helper guard
tokens, one for each Open/Finish job. A dispatch refusal returns the same token
with the never-dispatched job; retry cannot increment physical activity twice.
The actual dispatched job marks entry, and its token retires only after all its
other fields have retired, including on panic. Use the already qualified CPU
execution-retirement ordering and panic-safe, non-short-circuit wake pattern as
reference, rather than assuming result publication is physical retirement.
The separate task may release aliases only after session-owner terminal AND
actual helper activity zero. Its terminal/waker/error state is fixed and precharged.

FD aliases alone are insufficient. The retirement state must also retain the
canonical Job, ExecutionResources and, on worker unwind during physical activity,
the active Lane and SyncLane. A precharged owner-local Drop guard transfers those
owned guards into fixed retirement slots without allocating. Releasing the lane
on worker unwind before the helper finishes would permit the next FIFO operation
to overlap an unretired helper. After physical zero, the retirement task drops the
loan/lane, execution credits and aliases; only actual tracked joins refund its task
credits. Normal stage completion releases lanes before publishing the stage result.

Positioned transfer/sync driver operations already carry SharedFd references,
but their cancellation and kernel/helper completion lifetime must be audited in
the actual submitted-operation ownership path, then tested. Submit::Drop requests
cancellation; Proactor::cancel explicitly permits the underlying operation to
continue. Consequently helper activity zero alone cannot release lanes/credits
when a positioned operation remains submitted. Retirement also needs an exact
physical-operation witness or retained independently polled operation custody.
The descriptor's reference-count contract alone does not prove FileJob/helper
credit retention.
This mechanism is a proposal, not an implemented fix. Exact added task/frame,
alias/token/control charges and the net third-roll peak remain required before
activation; the existing three-task metadata path stays authoritative meanwhile.

## Positioned-op loan feasibility audit

A narrow private SourceFd wrapper can implement AsFd and own SharedFd plus an
execution-retirement token. ReadAt, WriteAt and Sync already own their generic S
inside the driver's RawOp carrier; no new IO protocol or opcode is required.
WriteAt::into_inner returns the unchanged owned buffer and drops S only after the
returned opcode is physically terminal. Cancellation preserves the RawOp key:
io_uring retains it through the actual CQE; polling blocking jobs return the
intact frozen key to the owner's completed queue after the syscall. The io_uring
driver shutdown closes the ring before dropping remaining in-flight keys.
This supports an opcode-disposal witness rather than future-drop or errno guesses.

Preclaim one native-reference loan, not one per cumulative short transfer.
The private wrapper consumes that loan before submitting an opcode. Its disposal
returns the original reference lease into a fixed slot; the next serial operation
may borrow only after the previous opcode is actually disposed. Positive-short,
raw-EINTR and typed never-dispatched helper refusal all retain the exact buffer,
offset and accepted job while handing the same returned loan to the next attempt.
The control stores returned leases, never an Arc pointing to itself. The separate
retirement task holds the strong control root and keeps the driver alive until
session terminal plus helper/native physical activity zero. No ordinary
LeasedArc::try_clone or resource claim is permitted in this path.

A concrete implementation must also prove reference-loan return ordering. Moving
a lease to the available slot inside Token::Drop before its strong Arc field is
dropped must not permit a new Arc reference to overlap the old uncharged reference.
Normal native-key disposal is on the owner thread, so a closed private nonreentrant
Drop/wake path can establish that the next owner turn occurs after full token
disposal. Polling blocking completion must still return its key to that owner,
including cancelled-interest cases. Disconnected completion queues/runtime teardown
cannot permit another borrow and must conservatively retain unresolved custody.
If those actual thread/lifecycle conditions are not provable in every accepted
branch, use an explicit two-phase return mechanism with its own precharged bounds.
Do not assume a generic cross-thread mutex slot establishes this ordering.

Required focused qualification includes actual dropped-submit while a polling
blocking syscall is held, io_uring submitted cancellation, marker refusal before
dispatch, short/EINTR serial loan reuse, worker panic during native sync, and owner
join/physical zero with exact loan/control/job/FD credits. Fault labels or scripted
short transfers alone do not qualify actual physical retirement.

## Architecture choice and exact Native-item ledger

The proposed native loan is owner-only. Borrow requires the exact owning thread,
a live nonterminal worker and an available preaccepted lease. The private SourceFd
and token are concrete types with no caller-supplied Drop or Wake callback. Their
only wake targets are the preaccepted worker/custodian poll wakers; the configured
Compio Local scheduler queues tasks and driver notification, never polls inline.
The semantic requester's poll_stage waker is distinct and cannot be installed as
an opcode-disposal callback. A custom worker Drop body first latches terminal and
transfers physical lane/resource custody, before its inner future fields can drop
and request cancellation. No legal borrow follows that terminal latch.

Healthy opcode disposal occurs on the owner thread, so a source token's complete
Drop, including old strong-reference disposal, finishes before the next executor
turn borrows its returned lease. Completed-queue disconnection/driver teardown
forbids subsequent borrowing and conservatively retains unresolved custody. These
are requirements to demonstrate with actual source/test evidence, not assumptions
about arbitrary Arc users. A private funded-Arc representation is necessary:
existing LeasedArc::try_clone always admits a new reference and cannot implement
the loan. Fund backing plus all maximum simultaneous references before intent;
move the native reference lease into/out of the fixed loan slot, never call
try_clone on execution. Do not expose Weak, raw pointers or that private Arc.

The following counts are exact Native items for depth-zero metadata publication
under the current source after helper-root and borrowed-scope dedup. LeasedArc
try_new reserves backing + first reference (two items); try_clone reserves one.
Existing immutable buffers, engine disk identities/predecessors/observers, outer
semantic task/output, scope/source pins and startup adapter capacity are unchanged
and excluded equally from both columns.

| IO reservation | Three standalone permits | Proposed fixed session |
| --- | ---: | ---: |
| Three unopened file roots/SharedFd/close boxes/tasks/controls/FileCores | 36 | 36 |
| Three path credits + three directory aliases + three helper-root aliases | 9 | 9 |
| Three namespace-publication identities | 3 | 3 |
| Six independent helper Completion backing/reference/output triples | 18 | 0 |
| Three operation tasks | 3 | 0 |
| Three outer operation Completion triples | 9 | 0 |
| Three helper-box credits | 3 | 0 |
| Independently tracked worker + custody task | 0 | 2 |
| Single helper box at maximum concrete layout | 0 | 1 |
| Owner-local fixed state backing + requester/worker/custodian references | 0 | 4 |
| Thread-safe fixed physical/helper-slot control backing + custodian reference | 0 | 2 |
| Six distinct helper output/last-field physical-guard references | 0 | 6 |
| One reusable owner-only native-op reference loan | 0 | 1 |
| **Total** | **81** | **64** |

The 17-item saving requires two concrete ownership choices. First, the shared
thread-safe control contains SIX distinct monotonic result slots, Open/Finish
for each fixed stage. This replaces six separate helper Completion allocations;
it does not reset a Receipt or reuse a completed slot. Each helper has its own
preclaimed output reference, which is also its last-field physical-retirement
guard, avoiding a redundant extra guard reference. Helper result consumption waits
for actual retirement of that helper, not merely result publication.

Second, all canonical FD pins stay singly owned in the funded owner-local custody
state. Moving the existing plans/guarded predecessors into that state makes the
original directory/predecessor/candidate FileHandles the retirement pins. The
worker borrows that custody during a stage; it moves a file artifact/result out
only after its actual helper/native obligations retire. Adding five aliases for
directory, original state and three candidates would consume five further items
and is unnecessary ownership duplication. No mutable handle may escape this
private state or be dropped by an unwinding worker frame before physical zero.

If all six old Completion allocations are preserved while adding the new guards,
the same session costs 82 items before extra FD aliases: sharing task names alone
would worsen the peak. Thus distinct immutable helper completion SLOTS in one
charged backing, and single physical-handle custody, are prerequisite design
changes, not optional unmeasured optimizations. Approval must explicitly accept
this closed-slot extraction while retaining the original execute_file syscall,
transfer continuation, root and predecessor validation logic as the sole path.

Non-Native changes: FileJobs/ready slots three→one; Operations for the operation
workers three→two, while the three close tasks remain unchanged; verification FDs
three→one; publication capacity waiters three→one. The six result slots retain
exact maximum OpenedPublication/StageFailure layouts and all root/descriptor
payloads. Fixed owner state, worker and custody frames, enlarged SourceFd opcodes,
thread-safe slot backing/guards and private Arc representation must all use exact
size_of/layout funding before intent. Helper-pool physical dispatch capacity and
startup SyncJobs remain unchanged; active synchronization stays at most one.
The existing caller-local IO byte quota must fund the actual complete session
layout, not divide it into fictitious independent jobs.

This is a source-derived proposed ledger, not a compiled-layout measurement or
passing third-roll result. Verify every actual admission during implementation,
then run the unchanged real multiroll test and exact resource/retirement fixtures.

## Peer-review implementation proof obligations

The current execute_file consumes/destructures its PublicationPlan, so merely
moving an unchanged call into the new worker would defeat single-owned custody.
Refactor handle ownership into the fixed custody state and borrow those exact
handles while retaining the same authoritative syscall/continuation body. Stop,
wake and terminal cells must be separate from any borrowed RefCell custody.
During unwind, a Drop guard cannot borrow custody still held by an inner RefMut.
Prefer retaining Job/resources/Lane/SyncLane in custody before every physical
await; otherwise demonstrate explicit transfer/drop order without borrow panic.

The current Open helper destructures its box into locals. Struct field order alone
therefore does not prove a new helper guard retires last. The concrete job must
explicitly retire every other field before its guard, or maintain an equivalent
lexical/drop order with independently tested panic unwinding. Publishing an Open
result is not the guard's physical retirement signal.

Polling's disconnected-completion branch requires exact treatment:
BlockingJob::complete calls FrozenKey::into_inner before sending Entry. If send
fails, Entry<ErasedKey> may drop on the helper thread; FrozenKey's wrong-thread
Drop leak guard does not protect that branch. Accepted session worker failure,
semantic panic and Closing must leave the receiver alive: runtime::worker keeps
the Runtime through the non-short-circuit tracked-task join loop, and the separately
tracked custody task cannot finish while a native token remains physically active.
This establishes the healthy receiver lifecycle if its implementation never exits
that drain early. Do not cite FrozenKey alone as the proof.

The private SourceFd/token additionally records the owner thread. Wrong-thread
or disconnected teardown disposal cannot return a reusable lease or invoke a
semantic/inline waker. Mark the control nonreusable/terminal and conservatively
forfeit unresolved reference credit using the existing nonleaking Lease forfeiture
mechanism; no new operation may borrow afterward. Actual already-terminal
operations may signal retirement only under the concrete lifetime proof. Abnormal
driver teardown is not permission to release FileCore/FIFO/Job custody early.
The unsynchronized SharedFd configuration makes this branch an explicit vendor
lifetime audit point; it cannot be handwaved as arbitrary cross-thread disposal.

## Compiled inactive primitive (2026-10-05)

The implemented entry point is `IoAdapter::prepare_publication_session` with an
already-qualified directory, exactly three complete `SessionFile` inputs, and
an exact installed `StatePredecessor`. It preclaims intent guarded replacement,
immutable no-replace publication, and final guarded replacement. The third
predecessor is preclaimed from the first candidate's exact FileCore. Prospective
identities and close observers are available before `start`; `request_next` and
`poll_stage` expose only physical `PublicationCompletion`, not domain authority.
The semantic owner supplies disk custody and qualifies each result before it
requests the next stage. There is no engine integration in this primitive slice.

The concrete implementation needs an additional funded owner reference for its
custom outer Worker Drop guard alongside its separately boxed inner future.
Therefore the compiled IO subtotal is **65 Native items**, versus 81 for the
same three standalone plans: a **16-item** reduction, correcting the proposal's
64/17 estimate. A same-fixture preflight comparison, including the same two
predecessors (10 items) and one prospective close observer (1 item), measures
**92 items / 794744 bytes** versus **76 items / 538312 bytes** on GNU x86-64 in
the test build. These figures exclude equally retained caller disk identities,
semantic CPU/output/task controls, original descriptor and runtime startup costs.
The parent's separate helper-tail startup reservation is not hidden in this
comparison. Whole-engine third-roll headroom remains an integration test result,
not a consequence asserted from the subtotal.

Actual inferred test-build layouts are Worker outer 48 bytes, inner 3080 bytes,
Custodian 88 bytes, PositionedSource 48 bytes, WriteAt ThinCell backing 216 bytes,
and Sync ThinCell backing 144 bytes. Worker admission funds outer and inner
simultaneously. The serial allocation credit covers the maximum Open/Finish box
or actual WriteAt/Sync ThinCell layout using the driver's concrete layout query.
Driver blocking-box/completion-envelope tail funding remains a separate runtime
startup obligation through helper join; native guard zero is not box-tail zero.

Both helper jobs unbox at a separate owned function boundary before running
body work. The Box is freed before the body begins; owned body fields retire
before the output guard's signal, including unwind. Guards have six distinct
funded references, never recycled helper aliases. Path credit is in retained
`PublicationBindings`, so helpers' moved CStrings remain charged if Worker
unwinds. Custodian consumes any unreceived successful Open result after actual
physical retirement and installs descriptors into their exact precharged
FileCores before releasing bindings. Those cores launch existing supervised close
work, keeping descriptor/root/close credit through actual close.

The shared native source has no user cancellation extension or exported weak-key
capability. Its private worker uses the plain tracked-task waker; runtime Submit
registers a CancelToken only when the poll Context has that extension. These
filesystem opcodes use no polling FD weak registry. Normal Key.take_result
unwraps the ThinCell allocation before returning the source; cancelled keys are
disposed on the owner driver path before that owner can run a newly scheduled
custodian/worker. All loan wakers only enqueue these private tracked tasks.
The parent's vendor completion handoff retains FrozenKey until owner receive,
including disconnected-send guard behavior; arbitrary driver teardown remains
outside successful physical-retirement evidence.

Actual GNU tests cover Closing with full Native quota after acceptance, immutable
stage/FIFO progression, preflight source/predecessor conservation, injected
post-write/sync/rename directory-sync failure, lost interest, and Worker unwind
with separately held Open and Finish helpers. The latter retain requester
interest, path/FD credits and FIFO until release. An additional actual submitted
Source-opcode cancellation test proves driver disposal/drain; its shared guard
may identify WriteAt or Sync, and does not identify a kernel CQE, a particular
blocking fallback or a kernel stall. An arbitrary semantic waker can synchronously
take a stage result, request the next stage and register its waker: all RefCell
and mutex borrows are released before callback invocation. No test constitutes
power-loss, engine recovery or domain authority evidence.

## Subsequent sole close-control custody correction

The separately reviewed `close-control-custody.md` removes one redundant control
reference from each existing/prospective FileCore. This reduces candidate plan
IO subtotals from81/65 to78/62 respectively, leaving the session comparison's
16item saving unchanged. Current same-fixture measurements including predecessors
and candidate observer are89/73items and794552/538120bytes. The earlier figures
remain historical pre-correction evidence. Actual third roll now progresses on
both backends, but the unchanged full scenario's final checkpoint still refuses
preflight. Consolidating any separate close completion is not part of this slice.
