# KAS-18 fixed reconciliation helper custody correction

This corrects the existing fixed three-existing / three-orphan IO primitive; it
adds no variable recovery program, discovered-file authority or resync serializer.
Composing 215 ordinary permits is not an admission-fit claim or the next slice.

The current helper uses raw FD numbers while its worker alone owns their FileCore
and SharedFd pins. Worker unwind can release those pins before actual helper
completion. The helper also lacks a failure terminal on body panic and may leave
its private receipt waiting forever. Public interest loss ordinarily detaches a
receipt and does not cancel the independently tracked worker; that behavior stays.

Keep the sole ReconciliationJob filesystem body and result shape. Reuse the closed
session PhysicalRoot for retirement only: preclaim its exact existing backing and
six monotonic helper references, retain one guard and dispose the other five before
mutation. Do not add a Reconciliation variant to HelperResult or enlarge existing
publication slot results. Native operations are absent; the already-funded unused
native loan remains dormant. Narrow IO-private prepare/poll_retired/HelperGuard
visibility permits the existing sibling primitive to use this audited control.

A fixed owner-local charged custody contains all original root/directory handles,
file and SharedFd aliases, unopened ancestor/verification descriptor reservations,
Job, and entered Lane/SyncLane. Its separately accepted tracked retirement task is
preclaimed before execute. Execution enters the original FIFO, installs Lane/Sync
in custody before dispatch, and runs the sole helper. The existing private helper
Completion/Receipt carries its unchanged result. No caller waker reaches physical
control. The worker marks physical terminal after helper completion (or before its
inner future drops on unwind), and healthy result publication waits actual guard
retirement. The custodian waits the same predicate, then releases sync/lane/job and
pins. Execution and retirement run only their preaccepted tasks during Closing.
Unexecuted permit drop is reversible and opens/unlinks nothing.

Unbox the helper into owned body, original output, and guard in a separate call,
so actual Box deallocation precedes the filesystem body. Catch body unwind while
std::File/path/identity/credit fields remain owned, allowing all body fields to
retire inside the catch. On success publish the original result outside unwind;
on panic publish TaskFailed through the original TerminalGuard outside unwind.
Then drop the monotonic helper guard outside unwind, finally resume the original
panic for existing helper-pool supervision. No raw descriptor obligation escapes;
no injected panic is placed between raw ownership transfer and syscall.

Preflight pays actual custody backing/references, worker outer+boxed inner layouts,
retirement task layout, and existing helper completion, box/path/name/FD/close/FIFO
reservations. No post-dispatch allocation, reference admission, result reset or
quota increase. Necessary existing aliases remain funded through actual helper
retirement; helper-owned strings and their credits retire together. The control
has no owner/custodian cycle. Worker Drop latches physical terminal before dropping
its inner future, and wakes public completion through the existing terminal path.

Qualification must cover held actual helper plus worker panic, actual body panic,
ordinary detached interest, accepted Closing with full Native pressure, FIFO
blocking until physical release, retained descriptors/path/job credits and all
budgets zero after real joins. Prefix/failure certainty of existing/orphan actions
stays unchanged; helper panic is terminal unknown and never grants resync/removal.
This small fixed primitive does not establish fresh source qualification, exact
Preparing resume, a 645-file fit or Serving.
