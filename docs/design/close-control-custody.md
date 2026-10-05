# Sole FileCore close-control custody

Status: implemented after independent design review. Exact source review and
whole-engine qualification remain required. No quota change or second close path.

A canonical FileCore currently retains both `close_control` and
`close_observer_output` references to the exact same immutable CloseControl
allocation. The latter exists solely to move a reference into the existing
CloseJob after the last FileCore reference drops. Both stay charged while the
file is live, although the two roles do not overlap: FileCore identity/observer
access ends before its last-reference Drop transfers ownership to CloseJob.

Replace those two fields with one `Option<LeasedArc<CloseControl>>`. An IO-private
borrowed getter requires the live Some reference; identity, matching and observer
preflight use it without changing their separate funded-reference admission.
Only FileCore Drop takes the Option after taking its installed descriptor and
existing preaccepted close task/output/waiter/credits. The exact existing tracked
close future and CloseJob then own that same control reference. No ordinary
admission occurs on Drop or while Closing. Unopened FileCore Drop launches no
close and normally drops its sole control; it mints no close witness.

FileCore cannot be observed after its last strong reference drops. Disk
FileIdentity and already claimed CloseObservation retain independent funded
references to this exact allocation; neither contains a FileCore reference that
could prevent close. CloseJob records its immutable terminal state only after
actual close(fd). All success/mismatch/failed-close proof checks retain exact
control pointer identity. The allocation credit remains in LeasedArc backing
through true last strong disposal. There is no raw pointer/Weak identity token,
new global counter, Arc cycle or reused observer claim.

This removes one redundant Native reference item for every live/preclaimed
FileCore, not one semantic operation, descriptor or close obligation. The
representation is charged using actual sizeof after field change. Three
candidate plans therefore each save one item in both the standalone and session
ledger; existing source/checkpoint/state/root FileCores reduce the real baseline
as well. Measure those savings and whole-engine peak after qualification; no
specific headroom is asserted from file-count estimates.

Required evidence: all existing IO identity/namespace/actual-close witness tests;
session Closing/fullNative, helper/native Worker panic and zero actual-join
budgets; checkpoint actor/task panic and metadata retirement; unchanged actual
multiroll. Preserve all receipt/control/cancellation/waiter/FD/root resources.

Actual GNU68 IO tests pass on each backend after the change, including precise
close identity/mismatch tests, held helper/native unwind, Closing/full Native and
zero budgets after actual joins. Same-fixture candidate plan ledger is now
89items/794552bytes standalone versus73items/538120bytes session; each loses
three redundant candidate aliases, and their16item comparison saving remains.
Whole-engine third roll progresses on both backends, but the complete unchanged
multiroll scenario still refuses its final checkpoint preflight; this is not a
claim of sufficient overall headroom.
