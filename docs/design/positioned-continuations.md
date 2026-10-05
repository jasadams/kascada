# KAS-16 positioned continuation and accepted synchronization

The owner-local IO adapter owns one accepted positioned transfer. Native log
validation, extent reservations, partition authority and semantic commit remain
with the storage engine. This primitive does not grant Kafka acknowledgement,
writer activation or physical disk credit retirement.

Positive short reads/writes continue only the uncompleted suffix. The allocation,
exact file handle, prefix counter, explicit offset and preaccepted operation remain
owned by that same task. A read of zero completes EOF; a zero write is WriteZero.
Excess reported bytes are InvalidData. Other errors return the known earlier
prefix and original allocation; they do not authorize replay of the full range.

A raw EINTR from positioned pread/pwrite permits retry of the same suffix at the
same offset: these Linux/POSIX syscalls report positive progress when interrupted
after transferring bytes, rather than an EINTR error with hidden positive progress.
Only raw_os_error()==EINTR uses this rule. Interrupted kind/message without the
raw error is not proof. At most eight consecutive EINTR errors are retried for an
unchanged suffix; the ninth is terminal and retains the original error/prefix.
Positive progress resets that counter. This fixed limit avoids hiding an endless
signal storm behind an accepted operation. Every sixteen immediate opcode steps
cooperatively yields the owner, retaining all operation/buffer/descriptor credit;
it creates no new task or admission.

The driver's opaque HelperAdmissionRefused marker remains a separate proof that
an opcode was never dispatched. The preclaimed capacity waiter is reset before
submission; typed refusal parks before retry. It neither advances the prefix nor
spends the EINTR retry allowance. Closed helpers are terminal. A syscall error
with the same kind/message cannot impersonate this marker.

prepare_write_and_sync preaccepts one linear full-range write and subsequent
fsync/fdatasync. One FileJob, one SyncJob, task, completion, capacity waiter and
exact FileHandle reference exist before the first write. The synchronization
stage starts only when all bytes completed successfully and performs an actual
sync using that same serial lane and preclaimed waiter. No ordinary admission or
new file clone occurs after writing. The result returns the original allocation,
known completed byte count, exact failing stage and actual error. Actual sync
errors remain terminal, including EINTR; this transfer-specific policy does not
pretend a failed durability barrier succeeded. Dropped reply interest cannot
cancel either accepted stage or release the descriptor before physical completion.

This contiguous primitive is useful for already contiguous buffers. It does not
require the canonical group encoder to copy immutable native Kafka payloads into
one allocation. A future fixed immutable-piece plan must reuse the same positioned
loop and one accepted synchronization allowance, with all pieces and references
preclaimed before writing; that adaptation requires a reviewed concrete group type.

Qualification scripts inject raw errors before syscall submission and limit real
positive positioned syscalls. They verify suffix offsets, the interruption cap,
kind-only refusal, terminal prefix, no post-write admission, FD/job retention,
preflight refusal and write-before-sync ordering. Actual write/read/sync/reopen
checks complement them. Synthetic EINTR is not evidence of an actual OS signal,
kernel stall, disk error or power-loss durability.
