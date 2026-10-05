# KAS-10 Compio additions

This extends the pinned MIT-licensed Compio-driver 0.12.5 path dependency.
[Original provenance and joined-helper changes](../kas-8/helper-patch.md) and
[the socket-control correction](../kas-9/socket-control-patch.md) remain historical
snapshots. No dependency version or manifest changes were needed for KAS-10.

`src/asyncify.rs` adds 256 fixed capacity-waiter slots per helper pool. Slots are
reserved before file open, reset before dispatch, and notified on worker dequeue,
completion, or admission closure. Notification generations prevent a missed wake
between refusal and waiter polling; exhaustion of the generation counter closes
notification rather than wrapping. Wakers are removed under the lock and invoked
outside it. Waiter drop releases its slot. Neither notification nor dispatch
creates a worker or expands the queue.

`src/fd.rs` exposes the conservative allocation size of `SharedFd<T>` so the
adapter charges its backing before opening a descriptor. Descriptor references
retire on the owner before the owned standard file transfers to a Send close job.

The adapter uses real checked OpenFile, ReadAt, WriteAt, Sync, and Rename opcodes.
Final close uses one checked Linux close on the existing helper. It preserves the
original owned close job after a proven dispatch refusal and parks for capacity;
it does not retry a submitted close, write, sync, or rename. This avoids the
upstream CloseFile refusal path dropping a ManuallyDrop descriptor without close.

The added public helper-capacity contracts exercise saturation, returned buffer
ownership, notifications before/after registration, slot reuse and closure.
KAS-10 verification records the current patched-file hashes. Windows and macOS
are not qualified by these Linux fixtures.
