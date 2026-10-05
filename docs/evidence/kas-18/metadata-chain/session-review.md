# Metadata publication session independent review — KAS-18

Status: frozen inactive primitive independently reviewed, 2026-10-05. No
remaining primitive implementation blocker was found under the closed owner,
waker and weak-key contract. Canonical metadata-chain integration may proceed
with its original stage qualification, scope, disk custody and failure rules.
Whole-engine quota fit, actual Roll integration and recovery remain unqualified.
The earlier proposal findings below are review history; the final frozen-source
assessment at the end records their resolutions and current evidence limits.

Reviewed proposal: docs/design/metadata-publication-session.md, SHA-256
2909c4655bad0af166f0df9facd6d40ed411ea5119c4a8b6f6c2872c7e4e92c9.
The proposal incorporates the direct-preflight, domain handoff, bounded state,
FIFO release, interest-drop and exact accounting constraints below. No session
implementation existed at this review.

The review reads AGENTS.md, goals.md, architecture.md, mvp.md, the existing
metadata_chain::publish, PublicationPermit::execute, execute_file, IoAdapter
Job/Prepared/start and runtime task admission. The reviewer owns no IO edits.

## Feasibility and required boundaries

One independently tracked IO worker can execute the three physical stages without
combining their semantic authority. The domain must retain its existing accepted
scope checks, exact stage-zero capability, file identity and physical-ledger
qualification between stages. The IO session cannot advance on its own merely
because stage zero completed. It must receive one explicit request for each stage
from the domain, after those checks.

Direct preflight is necessary. Constructing three existing PublicationPermits and
then converting them retains the exhausted peak: the third permit already fails
before conversion. Reserve one Job/task and fixed session state directly, then
prepare the three immutable physical plans and all helper completions, file cores,
root pins, close observations, disk destination ledgers, buffer/path custody and
maximum execution representation before the first mutation. Refusal before that
point must remain reversible. No quota increase, receipt reset or ordinary
post-intent admission supplies missing custody.

The worker may keep its reserved adapter slot and task while parked, but must
release the actual SyncLane and Lane after each execute_file completion. Publish
the stage result only after those guards are released. On the next request,
enqueue that same slot through the existing bounded FIFO lane mechanism. Retain
no busy lane across domain validation, checkpoints of authority or fixture pauses.
Distinct fixed stage request/result states must reject repeated, out-of-order or
post-terminal requests; one request and one result take per stage suffice. A
single requester and bounded waker state suffice; no unbounded queue is needed.

Dropping or panicking the semantic caller must latch stop and wake a parked worker.
An already dispatched execute_file continues to its terminal result and actual
helper/descriptor retirement. Stop prevents every unrequested successor stage and
releases untouched plans without fabricating completion or close witnesses. The
worker owns in-flight resources independently of caller interest. Its retirement
and terminal guard must wake semantic waiters on a worker failure. Physical
outcomes remain charged until exact namespace and actual-close proofs permit
retirement; an abandoned result must not refund unresolved physical objects.

Reuse of serial ExecutionResources is feasible only with its maximum helper/frame,
verification descriptor and capacity waiter preclaimed. Each previous stage must
finish before reuse. The new result slots and worker/session/task state must be
charged using their exact simultaneous representations, including fixed buffers
and payloads. Count saved task, completion and alias items from the implemented
layout; do not infer that the proposed savings resolve the measured peak.

## Borrowed owner identity matcher

The inspected matcher change is sound: PartitionOwner::validation_scope borrows
the live owner's AdmissionScope; EncodedCheckpoint and EncodedRoll still compare
the exact shared ScopeBacking pointer with AdmissionScope::same. The live owner
and independently owned CPU scope retain that backing, preventing pointer reuse.
No borrowed reference escapes to an asynchronous CPU or IO worker. Normal owner
validation and encoded accepted-scope validation still precede physical planning;
the physical chain retains its independently funded accepted scope. Removing the
pure matcher alias removes no operation authority or independent lifetime.

Inspected SHA-256 values:

- src/storage/owner.rs: 8f3768ba52bf753e90b03a844be8ed1ab9b7a980ab00322ac021956951a0bfd4
- src/storage/append/checkpoint.rs: 3a69715ef41cb1d65112e68440d1f2be363284adf02e4e3f30c6e328546efea8
- src/storage/append/roll.rs: 79c2f1209ee2e0926ef42cc73b7f4f6180ee7883bb78ef94660deadbc50f9e0d

## Unresolved worker-panic custody

The existing IoAdapter::start TerminalGuard marks a failed task and wakes its
waiter. It does not itself retain or drain execute_file. OpenPublicationJob and
FinishPublicationJob hold raw parent/destination/predecessor descriptor numbers;
execute_file's owner future retains the corresponding SharedFd and FileHandle
pins. Dropping that future on worker panic can release those pins while the
filesystem helper is still using the raw descriptor. The FileCore close task waits
for SharedFd holders, but a raw helper descriptor number is not such a holder.
A terminal error latch therefore does not establish physical retirement.

The proposal correctly states this activation blocker. Before activation, choose
and review a concrete precharged active-operation custody/drain guard, or a precise
existing lifetime proof that covers those helper descriptors, helper box/credits,
lane and sync loan through their actual retirement. Its drop path must work without
new ordinary admission. Independently tracking the worker resolves semantic caller
panic and dropped interest; it does not by itself resolve worker panic.

This is a required implementation finding, not an objection to sharing serial
capacity. The resource inventory must include the chosen retirement mechanism;
its credits cannot be omitted from the claimed savings.

## Required evidence

Review the concrete active-operation retirement mechanism and actual worker/
requester drop state transitions before implementation is considered reviewed. Then run existing physical
publication, checkpoint failure, Closing, outer/task panic and dropped-interest
qualification through the session, together with the exact multi-roll pressure
case and both automatic trigger backends. Add targeted stage-boundary and FIFO
release evidence where existing tests do not exercise the new handshake. Process
crash and power-loss claims remain separate from actor/session ownership evidence.

## Native reference-loan policy source audit

Follow-up proposal SHA-256:
e0a71099075682a817601676c026dd054f7953fda41410cd6accb8771f9c5209.
The proposed separate custody task plus helper/native physical retirement tokens
addresses the previous worker-panic direction, provided its actual ownership
transfer is implemented and reviewed. There is still no session implementation.

The proposed reusable native reference is feasible under a closed owner-only
entrypoint policy. The reference lease stays funded when moved into its fixed
return slot; no early refund occurs. Healthy vendor opcode disposal runs on the
owner before the next serial submit can obtain that lease. WriteAt::into_inner
returns its buffer after dropping the generic SourceFd field. Cancelled polling
operations return their frozen key through the owner completed queue; io_uring
retains its key through completion. Disconnected/teardown branches must be
terminal, prohibit further borrowing and keep unresolved custody conservatively.

The nonreentrance claim has a concrete runtime basis, rather than a generic Waker
assumption. compio-executor 0.1.4 Task::schedule delegates to Local::schedule,
which calls queue.make_hot and wakes the executor notifier; it does not poll the
task. The vendored Runtime constructs that notifier from driver.waker(). Polling
Notify updates its awake flag and notifies Poller; io_uring Notify updates its
awake flag and writes eventfd. Neither invokes an owner future inline.

This proof applies only to wakers captured inside the private tracked worker and
custodian futures. The native token must not wake an arbitrary requester-supplied
poll_stage(cx) waker, callback or generic user code. Keep semantic requester wake
state separate from native physical-retirement wake state. The worker's concrete
Drop body must latch terminal before dropping any inner submitted future, so
cancel/disposal during unwind cannot authorize another borrow. The legal borrow
entrypoint must be private to the live nonterminal serial worker and must execute
after the prior full SourceFd/token Drop returns. A returned lease is not itself
an additional permission to create another strong reference.

Existing LeasedArc does not implement this loan primitive: try_clone always
reserves another Native reference, and its ordinary Drop refunds the reference.
The implementation must therefore identify the narrow safe funded-reference
representation or scoped shared method it will use, including strong-reference
and lease disposal order. Do not call try_clone after intent or introduce an
unfunded Arc alias, raw pointer, Weak or self-cycle to sidestep this obligation.

Before implementation activation, provide the final net resource inventory,
including the custody task/frame, five core pins, six helper tokens, control roots,
returned native reference slot and actual simultaneous strong aliases. Record
exact byte and item charges and the measured third-roll peak with unchanged
quotas. The current proposal does not yet contain that final inventory.

Required tests must exercise real polling blocking completion after dropped
Submit, native submitted cancellation through actual completion, worker unwind
with active helper and native operations, FIFO guards retained until all physical
counts reach zero, and pressure after full preacceptance. Scripted EINTR/short
results can test bounded serial reuse, but cannot replace those physical witnesses.
Keep generic-waker injection outside the legal entrypoint contract, or use an
explicit two-phase return mechanism that remains safe under it.

## Final proposal and inactive implementation review

Proposal aaf3b829cb6744fd29b765735e39fc8329fd83b993aabe357957a87ed638ff28
chooses six distinct helper result slots in one physical control and singly-owned
FD/Job/resource custody. These choices are architecturally reasonable and address
the earlier accounting omission: sharing tasks while retaining six old Completion
allocations would increase the Native-item peak. The source-derived 81-to-64-item
ledger is plausible; it remains a proposal until all actual admissions and exact
simultaneous layouts are measured. Inactive implementation is authorized by the
coordinator; this reviewer remains read-only on implementation files.

The final proposal incorporates the concrete disconnected polling completion path:
BlockingJob::complete removes the FrozenKey guard before send; ignored SendError can
drop Entry<ErasedKey> on the helper thread. Healthy tracked custody must keep the
receiver and runtime alive through physical retirement. Wrong-thread disposal is
terminal/nonreusable, cannot install or invoke a semantic waker, and must retain
conservative unresolved credits. Neither FrozenKey's separate Drop guard nor
future cancellation alone establishes this exceptional branch's safety.

New implementation finding: a last-field helper guard can retire before its
Box<Job> allocation is deallocated. Across helper and owner threads, publishing
physical zero at that point permits reuse/refund of the single helper-box credit
while the old boxed allocation still exists. Explicitly retire all other fields
AND deallocate the boxed job body before signaling that guard's physical zero.
Field order by itself proves only payload destruction, not allocation disposal.
Six nonreused helper reference leases avoid the native loan's reusable-alias issue;
the shared helper-box credit still needs its own exact lifetime proof.

The existing execute_file ownership shape consumes FileHandles into its worker
future. The session implementation must borrow singly-owned custody handles while
preserving that same authoritative syscall body. Stop/wake/terminal cells must be
separate from borrowed RefCell custody; retain active lane, sync loan, Job and
execution resources in custody before each physical await, or demonstrate a
concrete unwind transfer that cannot borrow-panic. Worker terminal latching must
precede inner future field disposal. Review actual code and real held operations
before interpreting semantic tests or the resource ledger as physical evidence.

Implementation-review update: the initial physical-control draft's wrong-thread
NativeGuard Drop advertised native zero and returned the loan. The author corrected
it to terminal poison with native activity retained, reference-credit forfeiture,
no reusable loan and no wake. This resolves that draft source finding; actual
cancellation and teardown qualification remain required.

A real Rust GlobalAlloc probe confirms both helper allocation order cases:
/tmp/kas18-box-destructure-drop.rs prints guard retirement before Box deallocation;
/tmp/kas18-box-unbox-drop.rs, using a separate unbox(Box<Job>) -> (OwnedBody, Guard)
call before running the body, prints Box deallocation first. The proposed unbox
boundary is therefore feasible. Actual helper code must still ensure OwnedBody's
fields fully retire before the outer caller's guard, including panic unwinding.
These probes establish Rust ownership ordering, not filesystem retirement.

Current inactive helper implementation uses separate OpenPublicationJob::unbox
and FinishPublicationJob::unbox calls returning (owned body, output guard), then
executes open_body/finish_body. The Box cleanup completes before the body call;
owned body fields retire before the caller's guard on normal return and unwind.
This matches the actual allocation-order probe and resolves the helper-box source
finding structurally. It does not qualify held filesystem operations.

The enclosing native SourceFd must also establish safe SharedFd disposal: its
unsynchronized Rc cannot be dropped on a disconnected polling helper thread merely
because a later NativeGuard Drop poisons the physical control. Review actual
carrier field/destructor order and healthy runtime receiver lifetime. Requester
stop must let an accepted current stage perform its short-write/EINTR continuations;
marking the native loan terminal before current-stage completion would obstruct
that drain. These are tracked implementation obligations, not findings against
the currently isolated physical-control stub.

The 81-to-64 Native-item comparison is an IO subtotal, not the complete
metadata-chain peak. The author confirms the two necessary StatePredecessor
preclaims (including future burn-file and old-state pins) remain funded equally
before and after. The proposed saving avoids extra retirement FD aliases; it
does not remove these original semantic dependency pins. Qualification requires
the complete simultaneous byte/item inventory, including unchanged predecessors,
old-state observers and disk identities, and an actual third-roll peak measurement.

The coordinator is correcting vendor helper completion handoffs to retain
FrozenKey through send and unwrap only on owner receive, replacing the premature
helper-thread into_inner. This is the appropriate layer for the disconnected
SharedFd disposal gap: FrozenKey's ManuallyDrop inner is disposed only on its
owner, and off-owner failed-send retains conservative custody. Review every backend
and real failed-send/owner-retirement tests when the source is frozen.

Incremental vendor handoff source review finds all three backend BlockingJob
completion sends retain FrozenKey, all three owner receive paths unwrap to Entry,
and polling's owner-created cancellation uses Ready. The new shared tests invoke
each backend's real BlockingJob through AsyncifyPool and actual fsync. The disposal
probe remains live until owner receipt; failed-send cleanup reconstitutes only the
sole deliberately retained reference after the pool joins. This test-only unsafe
cleanup has a coherent ownership proof and is not a production recovery path.

CompletedEntry's changed enum layout is outside opcode_allocation_bytes<T>, which
measures only ThinCell<RawOp<Carrier<T>>>. Exact byte accounting must also cover
completed-channel record/block storage and the actual helper BlockingJob allocation
(or identify an existing funded fixed runtime bound). Unchanged Native-item counts
do not justify treating this representation change as zero byte delta. Final
source hashes and successful test logs remain pending at this review update.

Actual inactive worker/custodian draft finding: if a worker unwinds while an
Open helper is still running, the helper can subsequently store successful
OpenedPublication (real file and directory descriptors) in an unconsumed physical
result slot. poll_retired tests guard retirement, not whether those descriptor
results have been taken. The initial retire implementation then releases execution
resources and PublicationBindings while the physical control still owns these
descriptors until the semantic session's Owner reference is dropped. This can
return unopened candidate FD/handle credits before actual descriptor disposal.
The custodian must drain all remaining helper results after physical retirement
and before releasing execution/bindings credits. A real held-open-helper unwind
test must keep the semantic session alive to expose this ordering. Reported to
author and coordinator; resolution and qualification pending.

Second actual draft finding: execute_file_work destructures PublicationWork::_paths
into its cancellable future, while the funded ancestors/temporary CString buffers
move into the running Open helper, and rename/final-name buffers later move into
Finish. Worker unwind drops the future's path Lease while a helper may still own
those heap allocations. Retain path credits in independent custody before the
first helper await, or carry their funding through helper-owned bodies across
both stages; release them only after actual retirement. OwnedBuffer and RootLease
carry their own funding when moved into native/helper bodies; the separate _paths
credit does not currently follow its allocations. Reported to author and
coordinator; held-helper qualification is required.

Startup-tail proposal review: reserving fixed Native backing before readiness and
holding it through actual helper-pool join correctly covers BlockingJob wake
epilogues and queued completion records beyond opcode-token disposal. The helper
pool source has exactly helper_count workers and a channel capacity of helper_count,
so 2*helper_count bounds queued plus running boxed helper tails. VecDeque record
growth accounting needs a minimum-capacity floor as well as old/new allocation
overlap; 3*N alone underfunds legal N=1.

The original CompletedEntry mixed queue also includes owner-generated networking
Ready cancellation entries. Arbitrary registered/root futures can submit multiple
operations, so task count is not a physical native-operation bound. The coordinator
proposes a closed BlockingEntry {FrozenKey,result} with separate polling blocking
and existing Ready channels, and blocking-only channels on io_uring/IOCP. There
is no architectural objection: this gives the new startup tail a narrow canonical
file-job queue bound without claiming generic networking coverage. Both queues
must participate in has_completed/poll_completed and owner teardown; preserve FIFO
within each, and prove a canonical operation cannot yield entries in both.
Adapter Lane/Job FIFO remains the semantic file-operation ordering boundary.

The author implemented both unwind source corrections: _paths now belongs to
PublicationBindings retained by custody, and retire takes outstanding helper
results after physical retirement and installs successful Open descriptors into
the exact preclaimed FileCores before dropping bindings. This preserves the
tracked close path and descriptor credits, rather than silently dropping raw
returned descriptors after returning their candidate credits. These changes
resolve the reported custody gaps structurally; held-helper tests remain required.
The current prepare code still needs the exact RawOp backing reservation, separate
from inferred worker/custodian frames, retained through native retirement.

New semantic-waker finding: run_worker called
wake_owned(control.requester.borrow_mut().take()) directly. The temporary RefMut
remains live through the callback. A legal arbitrary requester waker can
synchronously consume the ready result, request the next stage, and poll it to
register its requester again, causing a RefCell borrow panic. Extract the waker
into a local statement and release the borrow before invoking any callback.
Physical-control callbacks already use that scoped extraction pattern; this
finding concerns the semantic requester boundary, not private native loan wakes.
Reported to author and coordinator.

## Frozen primitive assessment

The two unwind funding findings and semantic-waker reentrancy finding are resolved
in the frozen source. Independent source review confirms path credits and exact
FileCore custody survive helper completion after worker unwind; successful
unreceived Open results enter tracked close before descriptor credits return.
Job/resources/Lane/SyncLane remain independently owned until all physical guards
retire. Closed callsites exclude requester contexts and CancelToken/weak-key
extensions from reusable native-loan callbacks. Normal ThinCell unwrap and owner
cancellation disposal complete before queued private tasks can reuse credits.
Exact serial backing funds max(Open box, Finish box, WriteAt RawOp, Sync RawOp);
the separate startup tail covers helper/completion epilogues through actual join.

Observed logs /tmp/kascada-session-all-io-polling.log and native.log report 68/68
IO-library tests each. /tmp/kascada-session-eleven-polling.log and native.log
report 11/11 session tests each, including retained-requester Open/Finish unwind,
actual Closing with full Native pressure, FIFO parking, immutable stage requests,
preflight conservation and legal semantic-waker reentry. The actual Source-opcode
cancellation witness identifies WriteAt-or-Sync; it does not identify a kernel
CQE, a particular fallback or a held kernel stall. The runtime-contract held
actual fsync/helper test meaningfully checks startup-tail lifetime after runtime
exit and drain timeout through actual helper release/join.

The comparator measures equivalent three-plan IO admission with matching original
and future predecessor pins plus one prospective close observer: 92 items /
794744 bytes standalone versus 76 items / 538312 bytes session, on current GNU
x86-64 test layouts. This is a 16-item reduction (compiled IO subtotal 65). The
new fixed tail adds nine Native items per shard to the prior baseline. These
figures do not establish original-profile whole-engine peak fit.

Remaining integration gates: original typed scope/identity/disk qualification
precedes every request_next; all original fault and outcome semantics remain;
full-profile preintent refusal remains reversible and nonfatal; actual repeated
Roll/CP admission and bytes are qualified with the complete baseline. Arbitrary
provider submissions/networking queue bounds, power-loss and recovery are outside
this review's claims.

Frozen SHA-256 sources:

- `src/io.rs`: `0a8bddfdb29064452e15e5565ca8d89e977053d36b44090848d497aa5aca284b`
- `src/io/append_parts.rs`: `73a70f643479a6cdae25a0e90f3149b23449ed5302bcf477a248d001de7fe6dd`
- `src/io/publication.rs`: `fc25ac5e3ce20726c2416ce7329c271704f510f002b52a6ae040a2860eef6d0f`
- `src/io/publication/session.rs`: `a25ae6334c15075f99e1d24679674a0ff2e1fc14a14cbbbabd90ee163d1a0e78`
- `src/io/publication/session/physical.rs`: `0e26c09a3a248353ee24345274d12921b5af80308bbc39adc0e584d41902fe84`
- `src/io/publication/session/tests.rs`: `95229f98ef4c585fc224b5a25746e44aeee0f7c1fd9129477b2bf84d5cd93439`
- `vendor/compio-driver/src/key.rs`: `2edb4a058a49daaa60d7ea3e8c55e6a1b378eaff8d12adfb9bce327aa9d25224`

## Canonical integration and classification addendum

Reviewed the root-owned CP/Roll integration after primitive qualification. Both
prepare one fixed session with exactly the original three byte images and policies,
preclaim prospective stage-zero close observation and exact disk/file identities,
and keep sticky current-state observation as the final fallible claim.
metadata_chain starts only a parked worker, validates accepted scope and the
matching typed stage-zero capability before every request, retains each exact
bound disk obligation immediately before requesting its stage, and validates
full lengths, exact file identity, namespace displacement and publication witness
before qualifying/progressing. No serializer, authority mint or competing
publication path is introduced. Test-only fixture adapters preserve exact valid
work-field boundaries; checked invalid indices abandon wholly unstarted plans.

The missing accepted metadata-outcome branches in checkpoint_io_done and
roll_io_done now reply Offline before final fencing. The prior branch could seal
Io(TaskFailed) first and then enter Offline, making the metadata-task-panic ticket
depend on scheduler order. Unknown accepted durable prefix is fatal regardless of
that order; preflight refusal classification and runtime panic diagnostics remain
separate. This narrow correction preserves the original Offline ticket contract.

Source integration review finds no new authority/custody violation. This is
NOT total-profile admission clearance: actual repeated Roll still refuses
preintent Native admission at prospective close observation (used256/request1),
with no disk binding/source mutation performed. The new per-shard tail baseline
and complete retained inventory must fit the unchanged limits before successful
repeated-Roll qualification can be claimed. The coordinator reports CP9/9 each
GNU backend after classification correction; final trigger/integration evidence
is coordinator-owned and not inferred here.

Reviewed current source SHA-256:

- `src/storage/append/metadata_chain.rs`: `5b962b085aa061cf06ab5994097c647a0459fde003143a243fceb29c29fafa3f`
- `src/storage/append/roll.rs`: `8cf5a909a49e959e9cd330598595ecdfbafb08c0a24aeb221d9cf3845d4bc92c`
- `src/storage/append/checkpoint.rs`: `991b81e5484526b24bf85864460972a25a451ffbf67064510f879387f34c3e81`
- `src/storage/append/driver.rs`: `d369c3fe462eb68692846695fb5e3b9c2d04099c98a077ad25606d387964a16d`
- `src/io/publication/session.rs`: `a25ae6334c15075f99e1d24679674a0ff2e1fc14a14cbbbabd90ee163d1a0e78`
- `src/io/publication/session/tests.rs`: `95229f98ef4c585fc224b5a25746e44aeee0f7c1fd9129477b2bf84d5cd93439`

Test-only session adapter reruns report 11/11 each GNU backend in
/tmp/kascada-session-fixture-adapter-polling.log and native.log. This later test
adapter snapshot supersedes those two earlier primitive source hashes; production
primitive behavior remains unchanged.

## Subsequent custody dedup design/source reviews

The sole FileCore CloseControl proposal is independently clear: last strong Core
Drop ends all live getter access and can move the same funded canonical control
reference into the existing close future/CloseJob. Independent disk identities and
claimed observers retain their own funded references to the same backing; pointer
identity and actual close witness checks stay unchanged. Unopened cores still
emit no witness. Actual changed source and close/panic/join qualification are
pending at this design review; no quota or close-path expansion is authorized by
this verdict.

The root's SourcePin/CaptureContext identity alias dedup preserves exact authority.
The owned FileHandle pin persists through capture/outcome and retains immutable
CloseControl backing, preventing ABA. After exact SegmentKey lookup, the stored
FileHandle and pinned FileHandle each compare against the same borrowed canonical
disk FileIdentity. This is the previous transitive pointer relation without a
duplicate owned identity reference. Extent/status/source generation/inventory
and accepted scope checks remain; borrowed identity does not escape or cross
an await. Qualification of changed profiles remains pending.

## Implemented sole-control correction

Reviewed the exact io.rs diff against
/tmp/kascada-session-before-sole-close-control-io.rs. The implementation removes
only the duplicate close_observer_output reference, adds the private live
close_control getter, and moves that same canonical reference via Option::take
into the existing tracked close future/CloseJob at last Core Drop. All identity
matching and observer preflight remain exact pointer checks with independent
funded aliases. No new admission occurs while closing, no receipt resets, and
there is no additional close path or weak/raw identity. Unopened Core abandonment
continues to mint no witness. The implemented correction is source-clear.

Observed /tmp/kascada-session-sole-close-control-all-io-polling.log and native.log
report 68/68 each. The author additionally reports exact updated equivalent
preflight ledger 89 versus 73 items (unchanged 16-item session saving); each of
three candidate FileCores saves one item in both paths. This does not replace
whole-engine peak evidence. The coordinator reports third Roll now passes on
both GNU backends, but the full unchanged scenario still refuses final CP
preintent Native admission at candidate file_identity(1), used256/request1.
That failed qualification remains explicit; no total fit or recovery claim.
Potential CloseCompletion consolidation is a future design discussion only and
was not implemented or cleared by this review.

Current correction/source-pin SHA-256 snapshots:

- `src/io.rs`: `6872b481bbca4dd6a46c3a8d907f6d4c6d298b4e19f4cc47733d960888414703`
- `src/io/append_parts.rs`: `5939473a24ab78dad49d4fc90192d6e28aa98c954413e0c77a2b4fd5b57eda69`
- `src/io/publication.rs`: `852d4c5d94801c2c719d5ebed55d6abdd4a17e226af994bd59de699a5f7ef46f`
- `src/io/publication/session.rs`: `16ffc236365cd07201e49257ec0f2134812b11e4cffcd2f5ecb3a3d43517d0a5`
- `src/io/publication/session/physical.rs`: `0e26c09a3a248353ee24345274d12921b5af80308bbc39adc0e584d41902fe84`
- `src/io/publication/session/tests.rs`: `59450d2120b4b6c7a587b427993118c1400e66a100f6a3ddbfb216d720ded89e`
- `src/storage/append/checkpoint.rs`: `7a27af0902480f1715ce4466cfa13c59256a17b474a2393e485792ad65e28c9c`
- `src/storage/append/roll.rs`: `aeb039a98589f394a61fa8e8bdbef00c9181ae4f762ced46fb59d5b7ac1c06f2`

## Canonical close terminal and actual helper-panic review — 2026-10-05

The later CloseCompletion consolidation is now implemented and independently
source-clear at the hashes below. FileCore preclaims one private CloseControl
reference in place of the separate Completion backing and its two references.
Its last strong Drop moves the canonical control into the existing CloseJob and
the private reference into the same supervised close task. Identity and external
observer references remain independently funded. Two fixed waker slots read one
immutable terminal; external waiter Drop cannot erase the task waiter, and neither
waiter consumes or resets the outcome. Only actual close success mints a witness.
Failed(errno) and TaskFailed do not. No new ordinary admission occurs on Drop or
while Closing.

Reviewed the separate CloseJob unbox call boundary, owned CloseBody field order,
and outer terminal publication. Box deallocation precedes body work. Before raw
transfer, the body owns std::File ahead of FileCredits so unwind disposes the file
before refunding credits. The raw transfer is immediately followed by the single
Linux close call, without a callback or injected panic between them. After close,
the file field is empty. Body/credits retire before terminal publication, and both
wakers are extracted under the mutex and invoked separately outside it.

Actual helper-panic tests exposed Compio Remote.schedule's AbortOnPanic behavior
when a helper output guard woke the executor during active unwind. The correction
catches each canonical Close/Open/Finish owned helper body, lets owned fields
retire, then publishes/retire its existing terminal/output outside active unwind
before resuming the original panic to the helper pool supervisor. Session guards
retain the same monotonic slots; standalone failure moves the existing output into
TerminalGuard without a cloned reference. This neither suppresses the helper
failure nor creates a successful receipt. Open/Finish helper failure is returned
as PublicationCompletion StageFailure with TaskFailed's textual Other error and
mutation uncertainty, rather than an outer worker TaskFailed receipt.

Two qualification defects were resolved before this verdict: the external panic
waker is now counted and must run before observer repoll can replace it, and the
second sticky-failure reader is preclaimed before automatic failure Closing.
The six new close tests exercise dropped external interest, counted panicking
wake, both real helper-body panic positions, explicitly injected post-syscall
errno classification, and a host-initiated Closing while a rooted actual close
helper is held under full Native pressure. The two new Open/Finish helper-body
panic tests retain the Session, check failed publication/attempted mutation,
resume a separately preaccepted following publication, and check actual joins and
zero final pool/count credits. Injected errno is not a real failed-close syscall;
held gates are not kernel stalls. Earlier worker-panic tests alone did not prove
these helper-panic paths.

Observed `/tmp/kascada-close-terminal-final-io-polling.log` and
`/tmp/kascada-close-terminal-final-io-native.log`: 76/76 IO tests pass on each GNU
backend. Same-fixture preclaim assertions are now 83 Native items standalone and
67 session, still a 16-item difference; three candidate cores each save two items
on both sides. These subtotals do not establish whole-engine resource fit.
The coordinator reports the unchanged complete multiroll/checkpoint scenario
now passes on both backends; final source-frozen engine/fault evidence remains a
separate qualification responsibility. No fresh recovery, Serving, physical
power-loss or L2 Arcstream completion claim is made here.

Final reviewed SHA-256 snapshots:

- `src/io.rs`: `5d89a7e17671cf944e50db3f91f2c401cdc2aee230ac6b5b54c3b711a58a31ef`
- `src/io/close_tests.rs`: `5ffe464e1f4eb637e4cf6309f8b6ef9e1e5808265f52b31d384e537060588d94`
- `src/io/publication.rs`: `a59f65d4200919bc31d8350c0d409f470ba8294405ed04b5a319d9fc001c4288`
- `src/io/publication/session/tests.rs`: `3566a46a6797d42db107bd501e75c56f815549d4d53772f728b66a35065a043c`
- `docs/design/close-terminal.md`: `87c93ed5d474102d9247aea16cb56ba2f34ca01cdd7159da6379177be4cb1ed5`

## Root roll fault/crash qualification source review — 2026-10-05

Reviewed `roll-fault-qualification.md`, the cfgtest Driver/Roll fixture plumbing,
and the new `roll_fault_tests.rs`/`roll_crash_tests.rs` read-only. The fixtures feed
the same fixed IO session and metadata_chain; they do not add a writer, authority
grant, repair implementation or production callback. Their inferred actual actor
and task frames retain the cfgtest representation. No quota or existing expected
failure was relaxed.

The fault test's 24 stage/codec/error cases use actual exclusive temporary
creation before the selected injected Write/FileSync/Rename/DirectorySync error.
Offline therefore reflects attempted-artifact/uncertain publication custody, not
a mere reversible admission failure. Independent host decoding checks original
None/LZ4 native payloads, full sealed source, checkpoint source, exact pending
intent/inventory/revision and canonical successor presence. Final DirectorySync
failure legitimately leaves the final canonical image while emitting no success.
These are real prefixes plus injected EIO, not real kernel/device failures.

The crash child holds the owner before Roll while the host captures old state.
It then holds the qualified intent gate until the host captures the exact intent
and verifies that no successor exists. Stage0 never releases that gate. Stage1
releases it only after capture, then holds final-state FileSync before rename;
the successor header is complete while canonical state remains the intent.
Stage2 sends actual observed Roll receipt hashes and holds the actor afterward.
Readiness does not release the asserted barrier. The parent verifies actual
SIGKILL exit and independently checks old/intent/final relationships, original
native bytes, checkpoint source, exact header and observed final hashes. Gate
timeouts or unexpected advancement fail byte/state assertions rather than create
passing evidence. Synchronous reads/stdout remain on host fixture threads.

The coordinator reports all 24 fault cases and all six crash cases per GNU
backend pass. This is source-clear for that stated process-crash/image evidence;
this reviewer did not rerun these root-owned suites. It does not establish fresh
recovered actor state, exact Preparing reconciliation, ResumePreparing authority,
Serving, device stalls or physical power-loss durability. Those remain separate
required qualification.

Reviewed root SHA-256 snapshots:

- `src/storage/append/driver.rs`: `07f97f8a61e26241dcd15be22b6e1297c0ecb48dee0d6e7f94d89bf6dcb07963`
- `src/storage/append/roll.rs`: `2c28f6851b042ad03f7c2b270ba3f50c904d1207f558d7bed375bf8aa7b0ed14`
- `src/storage/append/roll_fault_tests.rs`: `c3ec8bc0032e9420f522580ccf2909db00449713843d8bb66e88e7f28efcd931`
- `src/storage/append/roll_crash_tests.rs`: `521050157293a260610132c055d736b5f4c4037ad4901f0a7f4339ede01cf2bc`
- `docs/design/roll-fault-qualification.md`: `09aa3ea5f20ac1ab74c36f5b258f188882906f716a13e37b06f656d803ca2c7d`
