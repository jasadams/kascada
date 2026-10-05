# KAS-15 typed helper admission refusal addendum

Kascada vendors compio-driver 0.12.5 from the compio-rs project. Its original
MIT copyright and permission notice remain in `vendor/compio-driver/LICENSE`:
Copyright (c) 2023 Berrysoft. This local change extends the existing fixed helper
pool patch; it does not replace the driver or change platform syscall errors.

The exported opaque `compio::driver::HelperAdmissionRefused` implements Error,
Debug and Display. Its fields are private and there is no public constructor.
Only the crate-private pool constructor called by the three drivers' push_blocking
refusal branches issues it. Those branches receive the original BlockingJob from
AsyncifyPool::dispatch, so its blocking helper body has definitely not executed.
They complete the original frozen operation key with the typed error and retain
the existing driver completion/tag/input return machinery.

An open pool emits the marker as the source of an io::Error. A closed pool emits
BrokenPipe without that marker. ErrorKind, errno and display strings do not grant
retry permission. The marker proves this helper body never dispatched, not that
arbitrary custom opcode initialization/pre-submit code performed no work. Kascada's
Linux ReadAt, WriteAt and Sync paths are separately inspected: polling selects
blocking operation without executing the transfer/sync, and io_uring fallback
selects the helper before submitting that operation. No retry is introduced for
syscall errors, EINTR, EBUSY, unknown outcomes or already-dispatched helper jobs.

Capacity notifications retain reset-before-dispatch semantics. Observational
samplers and worker dequeue/completion signal after releasing their observation
locks. Dispatch additionally records state-lock contention in one fixed atomic
flag. A refuser marks contention using an AcqRel atomic exchange and makes one
bounded second try_lock: if the
holder already released before the mark, that second attempt acquires the lock;
otherwise a holder is responsible for the wake. Both sides use atomic
read-modify-write operations, so a marker ordered after a prior holder consumes
that holder's release before the second lock attempt. An acquired dispatch releases
both state/observation guards before consuming the contention flag and notifying.
This covers a sampler/worker wake consumed while the dispatch control lock was
still held. A stable full-queue refusal never notifies itself. Consequently waiting
on fixed capacity does not become an owner busy-loop which starves the task that
releases a held helper. Existing poisoned-control recovery follows the pool's
other lock accesses; it does not manufacture an operation completion.

Six new focused unit tests plus the five existing pool tests pass under the
standalone vendor manifest with polling and io-uring enabled. The two backend
cases run mandatory real Poll and IoUring Proactors. Actual driver completion
returns the original unrun closure and identical owned buffer pointer/bytes,
without calling it; executing the returned closure afterwards confirms ownership
was retained. Other cases cover stable-full pending, state-lock contender wake,
no self-wake by a refuser, typed-vs-string/kind/Interrupted distinctions, closed
pool behavior, sampler wake and actual draining/joining. A corresponding IOCP
runtime test is compiled only on Windows; IOCP source uses the same constructor,
but this Linux qualification makes no Windows runtime claim.

The first draft's unconditional dispatch-release notification was rejected by the
held-helper IO contract tests: a full queue could wake its own waiter repeatedly.
The final contention handoff above corrects that defect; the stable-full negative
is an explicit regression gate. The IO agent subsequently reran 33 polling and
33 native IO unit tests, eight IO contract tests, six root tests and eight disk
ledger tests successfully. The coordinator owns final whole-project constrained
qualification and independent review of this vendor change.

Standalone vendor lib/tests strict Clippy passes. Source freeze:

- asyncify.rs: `3341d83a64c41a831c2a99da44ff087786e2e54e016c773159ca5e3ff760bfd3`
- poll/mod.rs: `de5eb331ff721f719387b28a473ff5c79cef23d6825ee6c7f72390c493718abf`
- iour/mod.rs: `2cfae9516b082280fbf70cbd2cfc5a569ea8a8b8ed1d21881bc211feec9492fb`
- iocp/mod.rs: `c746b010dc5ba170b923c6b2ac3606624453bdbb177d967a82968616ee69d35e`
