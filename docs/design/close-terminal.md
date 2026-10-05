# Canonical close terminal

Status: implemented; scoped qualification and independent review in progress. This replaces the
FileCore's duplicate private Completion transport; no quota or close path changes.

CloseControl already owns the immutable actual-close terminal used by exact
physical-close witnesses. Give its fixed CloseState two distinct waker slots:
private supervised close-task waiter and external single CloseObservation.
External CloseWait polling/Drop affects only its observer slot. The internal
waiter is created and funded when unopened_handle preclaims the FileCore; it
cannot be created by a caller or steal the observer/witness result. Both read the
same sticky terminal, without consuming or resetting it. Only actual close(fd)
success can publish Closed and mint a successful witness. A real close errno
publishes Failed(errno); helper abandonment publishes TaskFailed, never Closed.

FileCore owns one canonical Option<LeasedArc<CloseControl>> and one preaccepted
private waiter reference. Its last-reference Drop transfers the canonical control
into the existing CloseJob, and the waiter into the existing tracked close future.
Remove the separate Completion backing, waiter and output aliases. This replaces
three old Completion Native items with one internal control reference, saving
**two Native items per FileCore**. Exact struct/control/CloseJob sizes charge the
changed fixed slots/representations before descriptor creation; all independent
identity, observer, root, descriptor, cached-file, helper-box, task and capacity
waiter obligations remain unchanged.

CloseJob unboxes at a separate owned function boundary, freeing its allocation
before an owned CloseBody begins. The body attempts Linux close exactly once
(including EINTR), then disposes its FileCredits before returning a CloseStatus.
The canonical completion guard sits in the calling frame; it publishes terminal
only after Box deallocation, actual close attempt, and body/credits retirement.
It extracts both wakers under a bounded mutex and invokes each outside the lock,
with independent catch_unwind, so an observer panic cannot prevent private task
retirement. Result publication is sticky; no receipt is reset.

If the helper body unwinds, the outer guard publishes TaskFailed after owned body
fields retire. No successful close witness is inferred from File Drop or unwind;
the private task returns a supervisory error and the existing helper-pool failure
hook also reports its actual panic. Dispatch refusal returns the same owned job
and uses the already accepted capacity waiter. Closed pool or impossible accepted
launch retains existing fatal invariant behavior. Closing launches/drains the same
preaccepted task and accepts both private/external terminal checks. Dropped
external interest cannot alter private task completion or descriptor retirement.

Required tests: existing full68 IO contracts each backend; observed CloseState
waker separation; externally panicking wake cannot short-circuit private waiter;
held real helper full-pressure/Closing retained descriptor/control until actual
close; real helper body panic yields TaskFailed without close witness and joins;
exact item/byte ledger; existing engine checkpoint panic/retirement and unchanged
complete multiroll. There is no production test fault, raw descriptor escape,
Weak/cycle, boolean refund grant or ordinary post-Drop admission.

Descriptor panic ordering: CloseBody owns std::File in its first field and
FileCredits in the next field. Before-transfer panic drops the File on the helper
before credits; no terminal success is inferred. File extraction and libc::close
form one nonpanicking sequence with no arbitrary callback/test panic between
them. An after-close panic sees file=None, so cannot repeat close; body credits
retire before the outer guard publishes TaskFailed.

Actual helper-panic qualification exposed an executor constraint: remote task
wakers abort when invoked during an already active unwind. Each canonical owned
Close/Open/Finish helper body is therefore caught at its unboxed owned boundary.
After its fields retire, the existing terminal/output guard retires outside active
unwind; the original panic is resumed to the helper pool's failure supervisor.
This does not suppress helper failure or create a successful publication witness.
The same immutable session slots and standalone TerminalGuard report unknown
failure, and the physical custodian retains all outstanding obligations.

The complete same-fixture preclaim ledger is now 83 Native items for three
standalone publications versus 67 for one session (necessary predecessor pins
and initial observer included equally). The IO-only subtotals are 72 and 56;
this consolidation saves two items per prospective FileCore on both paths.
Actual whole-engine resource fit is independently checked by the unchanged
multiroll/checkpoint scenario, rather than inferred from this subtotal.
