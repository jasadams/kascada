# CPU execution retirement and consumed results

Status: KAS-17 qualification prerequisite, 2026-10-05. The first constrained
native run exposed real preparation admission failures under one CPU. GNU suites
passed, memory remained below40MiB and OOM events were zero. The failed artifacts
and unchanged-source audit are retained in KAS-17 evidence. The narrow ownership
correction is implemented and independently review-cleared. The final frozen GNU/static constrained matrix passed and is independently
evidence-reviewed in `qualification/frozen-supervised-readiness-final`. The first
retirement rerun (`qualification/frozen-retirement-final`) exposed a distinct
unused duplicate append-plan refusal and is preserved as failed evidence. The
reviewed duplicate correction is described in `duplicate-admission.md`; a fresh
`qualification/frozen-admission-final` matrix also failed: two constrained native
append fixtures refused a New group while a terminal Native validation job still
retained its real workspace. Its artifacts remain failed evidence. The stronger
receipt-readiness correction described below is independently review-cleared
and passed the final fresh full qualification matrix. The first readiness matrix
passed both GNU/client suites and was deliberately interrupted before static
qualification to repair a reviewer-identified terminal StopSignal poison seam.

## Distinct obligations

The CPU worker owns accepted input, scratch and job state until actual execution
retirement. Its result can be terminal before that retirement. An unconsumed
CpuCompletion keeps its execution/result quota; explicit into_value consumption
transfers the owned value and its own leases to the caller. A DrainWatcher owns
funded local-task and immutable completion-control references until it actually
retires, but those references do not themselves represent unfinished CPU work.

Before the correction, the execution reservation lived in shared Completion
metadata and released only when its final reference disappeared. An unscheduled
watcher could therefore retain a consumed, already-retired job's quota. Sequential
small preparation jobs exhausted the two-job shard limit despite earlier results
having been consumed. Increasing retries or limits would conceal
the wrong lifetime rather than repair it.

## Implemented ownership correction

Execution credit is retained until BOTH the result is consumed and every actual worker
input/scratch/job field has retired. The implementation records those two facts separately under the existing
completion-state mutex. Whichever occurs second may take the existing
execution reservation; no new resource admission is performed there.

The Job's original, preclaimed completion reference is an execution-retirement
guard declared last in the Job. Rust field destruction then records retirement
only after the preceding work, output scratch, native validators and other job
fields have actually dropped. A result-consumption guard wraps the original
CpuCompletion retention reference. Its drop records consumption after into_value
has moved the owned result, or after an abandoned completed result has dropped.
Dropping an unpolled receipt records ended result interest, but cannot release
execution credit before the actual Job retires. The wrappers introduce no
additional Arc reference or heap allocation. Reservations drop outside the
completion locks, whose order remains state then credits.

Watcher control/task leases and any owned returned source/output/scope leases
remain independent and live until their actual owners retire. Never refund work
merely because it published a terminal flag or its caller dropped interest.
Held unconsumed completions must continue to enforce the existing quota.

## Actual retirement before result readiness

The failed admission rerun and separate CPU1 MUSL diagnostic identify a second
ordering obligation. Publishing a terminal value is insufficient to return it:
the owner could immediately prepare another framing job while the old worker
still held its actual validation workspace. GDB located the New framing plan's
shared Validation item refusal. The four-item ceiling was occupied by two framing
headers and the Native execution/workspace items; a new execution reservation
would require a fifth item. This is distinct from watcher metadata retention.

The reviewed source now gates both CpuReceipt readiness and DrainWatcher
completion on terminal publication AND actual execution retirement. Normal worker
completion moves the same original funded completion reference out of Job,
destroys the actual Job, updates running occupancy, then marks retirement and
notifies outside both mutexes. Cooperative completion similarly takes and
destroys its owned Job before returning Ready. Terminal publication alone does
not notify the consumer. Last-field destruction remains the abnormal-drop
fallback; notification panics still report supervised CPU failure. No alias,
resource claim, queue retry or higher limit is introduced.

The shared CPU queue's bounded mutex refusal remains a distinct admission outcome.
Diagnose any such refusal separately; this correction does not convert it into
success, add a blocking shard lock or retry an accepted failure silently.

## Independent evidence and remaining gate

The unchanged frozen MUSL executable under one-CPU affinity refused the actual
execution reservation with shard count2/2 and global count2/4 while its CPU worker
was already waiting in the empty queue. No queue-lock refusal was implicated.
The exact original CPU source was reconstructed and verified against its frozen
SHA256. All333 original manifest sources were byte-verified and archived beside
the failed artifacts; an isolated tree added only the independent regression
module and test hook. Its actual-worker consumed-result test deterministically
failed with `Pressure`, preserving a reproducible red baseline.

Three actual-worker tests pass on both GNU drivers with the correction: consumed
results admit further work while funded observer controls remain alive; held
unconsumed results still exhaust quota and preserve refusal inputs; dropping an
unpolled receipt while execution is held retains source/count credit until actual
worker retirement, then releases quota independently of its retained observer.
Every fixture reaches zero memory/count usage after actual Foundation joins.
Independent review verified last-field destruction, consistent lock order and
returned-value ownership. Formatting and strict lib/tests Clippy pass.

See `docs/evidence/kas-17/cpu-execution-retirement-review.md` and the first failed
`qualification/frozen-final/cpu-retirement-red-proof.json`. Existing cancellation,
panic, stale-owner and saturated-resource contracts remain applicable. The final
fresh full matrix passed; all three archived matrix
failures and the red regressions remain failed
evidence rather than being relabelled green.

## Notification and supervised cleanup

Execution retirement invokes consumer and drain notifications separately outside
the completion and queue mutexes, catching each callback panic. A failed callback
closes supervision through the original funded owner token. Stop notification
also catches every bounded callback independently, visits all shards, recovers
poisoned stop locks and preserves any existing supervised failure. This makes the
retirement guard's abnormal-drop reporter safe against another wake panic during
unwind; it does not turn a failed callback into successful execution.

Actual terminal worker cleanup must likewise recover poisoned stop state, retire
remaining waiter callbacks outside the lock, and record actual completion even
when a callback destructor fails. These terminal obligations are part of the
supervised join boundary. Three actual Foundation tests pass on both GNU drivers: wake-panic continuation,
poisoned stop registration through the CPU fallback, and terminal poisoned-lock
cleanup with one panicking callback destructor followed by a second retirement.
All reach zero resources after actual joins. Terminal worker cleanup now recovers
the stop/state locks, takes callbacks under the stop lock, drops each outside it
with an independent catch, and always reports finished. Full frozen qualification
passed in `qualification/frozen-supervised-readiness-final`.
