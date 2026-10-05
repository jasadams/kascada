# Independent CPU execution-retirement review

The first constrained KAS-17 matrix failed three existing preparation tests with
`Cpu(Pressure)`. Its artifacts remain failed evidence; this review does not replace
that matrix or declare the milestone complete.

The independent diagnosis used the unchanged frozen static MUSL executable under
one-CPU affinity. At `CpuHandle::prepare_core`'s actual reservation refusal, GDB
observed shard-local execution count2 at its limit2, global validation count2/4
and job count2/4. Local usage was153666 bytes and validation usage153624 bytes.
The CPU worker was already asleep in its queue condition variable while the owner
attempted another preparation qualification job. Earlier conditional breakpoints
at the ceiling precheck and queue mutex refusal did not trigger for this failure.
This proves execution quota was retained after physical work retirement; it is
not evidence of OOM or an executing scratch buffer.

The reviewed correction uses the original funded completion reference in a Job
field declared last. Its private Drop guard records retirement only after actual
work, scratch, validators, proof and other preceding fields have dropped. The
completed result's original reference records consumption after the owned value
has moved or dropped. An abandoned receipt also records ended result interest.
Execution reservations release only when both facts hold. The consistent lock
order is completion state then execution credits; reservation destruction occurs
outside those locks. Never-accepted refusal still refunds its original execution
reservation directly. Observer/control references and tracked watcher tasks retain
their separate funding through actual retirement. No new alias, allocation,
admission, public durability assertion or queue behavior was introduced.

Three independent actual-worker tests passed GNU polling and GNU native:

- `consumed_actual_results_release_execution_quota_with_funded_observers_alive`
  retains two privately cloned, funded completion observer controls after actual
  checksum consumption and source retirement, then directly admits a third job.
- `unconsumed_actual_results_keep_execution_quota_after_worker_source_retirement`
  retains two actual completed results, observes real quota refusal with unchanged
  source address, then drops one result and directly admits the returned work.

- `dropped_unpolled_receipt_releases_quota_only_after_actual_execution_retires`
  drops an unpolled receipt while the actual worker is held, proves execution and
  source credits remain, then releases the worker and checks quota refunds despite
  a funded observer remaining alive.

Each checks the actual offload thread and known CRC32C value. The bounded source
retirement wait checks queue idle and the original ingress budget baseline rather
than treating a terminal flag as physical retirement. Actual Foundation joins
return every memory pool and count budget to zero. These are process-local
resource-lifetime tests, not storage durability or power-loss evidence.

Reviewed source hashes:

- `src/cpu.rs`: `e715ba49188cf86c5cde10496eae064a681085a3f02cc6a9a87383ee5bd094f2`
- `src/cpu/retirement_tests.rs`: `9ae07d05b537be67cc67d801fa4e0b98c37e2c53a7ce57126bd35c08eb3f65cb`

No source-scope blocker was found. Broader CPU cancellation/panic/held-result
contracts and the rebuilt constrained matrix remain required gates. The CPU queue
mutex's bounded admission refusal remains a separate, unchanged behavior.

The exact original CPU source was reconstructed and hash-verified against the
failed manifest (`5c78d5e9f935acdb09571c7d4c8765be46677d1d6acc13c563911a9b5d6dc2be`).
Every one of the original333 manifest files was independently verified before and
after archival in `qualification/frozen-final/sources.tar.gz`. An isolated tree
added only the test module hook and the first independent regression file; the
consumed-observer case deterministically failed with `Pressure` on that original
source. The JSON red-proof record and exact failure-output excerpt remain beside
the failed matrix. Main source was not reverted for this proof. The same case and
its two converse/drop tests pass against the reviewed correction.

## Follow-up: result publication before physical retirement

The next full admission-final matrix preserved two actual CPU1 native failures in
new-batch A-waits. Independent execution of the exact original static artifact
reproduced the held-sync deadline on its first CPU1 run; a diagnostic-only separate
MUSL rebuild replaced blind waits with equally strict actual-ticket assertions.
Its first run identified `Cpu(Pressure)` with the original Native proof returned
and A3/D=C0. No engine source or quota changed for this diagnosis.

GDB identified the actual new-group refusal in the shared Validation pool's item
reservation: prepare_core(empty_builder=true) through prepare_framing, group_at,
ensure_collecting and step_member. The pool has4 items. Existing and new framing
header buffers retain3120 bytes each; a terminal Native validation job may still
retain its execution item and LZ4 workspace item until actual Job destruction.
New framing execution attempts a fifth item because CpuReceipt exposes the result
before that destruction. The debugger observed the worker subsequently retire,
leaving the two header items/6240 bytes, with high-water4. A separate actual Native
validation byte refusal requested16844465 bytes while a previous equal job charge
still occupied the32-MiB shard byte budget. Debugger scheduling may retire fields
between the reservation failure and all-stop; current counters are labelled as
post-stop observations, not fabricated exact failure-time snapshots.

The stronger private receipt/drain-watcher gate must require actual execution
retirement as well as terminal result publication. Job destruction precedes its
retirement notification and wake; returned value leases and held-result quota
remain unchanged. Worker/cooperative paths must preserve existing custom-waker
panic/failure behavior, rather than hiding notification errors in a Drop guard.
The parent owns that consequential correction and its review/qualification.
Diagnostic sources and JSON are preserved beside the failed admission-final
matrix; this finding does not relabel that matrix successful.

### Terminal readiness after actual execution retirement

Reviewed the stronger correction at `src/cpu.rs` SHA256
`fadc7ac76865cfe3d9de9375898b7e529e969718fa4e6d10c7d0cee14d8debc4`.
Normal execution moves the original funded completion reference out of Job,
destroys all actual Job fields, decrements physical running occupancy, then marks
execution retired and wakes outside queue/state/credit mutexes. CpuReceipt and
DrainWatcher both require terminal and execution-retired. Cooperative completion
and Drop take and actually destroy their Job before terminal retirement
notification. The last-field guard retains an abnormal-drop fallback; worker and
cooperative notification-panic paths remain supervised failures. There is no new
alias, allocation, execution admission, higher quota or retry in this transition.
No source blocker found in this scoped review.

The independent fourth actual-worker test holds an LZ4 Native job after successful
terminal publication and before actual Job destruction. Receipt and DrainWatcher
must remain Pending, running and job count remain one, input remains funded, and
Validation retains at least16MiB. After release, readiness proves actual
retirement/running zero. Consuming the result releases the execution reservation;
four further actual checksums are directly submitted after consumption without
sleep, retirement polling or retry while the funded watcher control remains
alive. The fixture preserves the real supervised watcher's original waker around
its qualification-only direct Pending poll. An RAII gate releases on unwind.
All prior consumed-observer, held-unconsumed and unpolled-interest tests remain
unchanged.

All four tests passed on both GNU polling and native drivers, with zero memory and
count usage after actual Foundation joins. Frozen test SHA256:
`3ba14db1ec85f4c10f230b3e6143f37317b56ee3ebd4a87cfb4135be580197a5`.
This is primitive lifetime qualification; a fresh full constrained matrix is still
required, and the failed `frozen-admission-final` snapshot remains failed evidence.

### Nonthrowing supervisor notification and terminal cleanup

The CPU last-field fallback reporter uses the existing supervisor identity. Stop
notification now catches each wake outside the Stop and supervisor locks, visits
all remaining waiters/shards, preserves an existing failure and reports a new
notification failure without unwinding through CPU retirement. Independent review
identified terminal worker cleanup's poisoned-stop `.expect()` as a remaining join
hazard. The narrow correction takes each terminal waker under a recovered lock,
destroys it individually outside that lock with catch_unwind, continues remaining
slots, records callback-retirement failure and still sets the actual worker
finished flag under a recovered supervisor lock. It adds no allocation or alias.

Three actual Foundation tests pass on both GNU drivers: a panicking stop wake
still notifies subsequent and executor waiters; a deliberately poisoned stop
registration permits CPU fallback closure and actual joins; after host stop
notifications finish, poisoned terminal registrations include a panicking first
waker destructor and a second destructor that still runs. The latter registrations
record any unexpected wake separately, proving terminal destruction rather than
another request's notification. Every case proves zero memory/count usage after
actual joins. This qualification covers these stop-notification and terminal-cleanup
paths, not arbitrary poisoning of unrelated supervisor operations.

Frozen source SHA256: runtime
`6c55e323c026ac6c680829bf5fe4d9c8b6efb0bfa10a00f78a312925907d82e2`;
notification tests
`4f1908e5a75da22f339511b5c8730551240ad3749a10ec7e00439d25ac5d9783`.
Parent independently reviewed the narrow correction with no remaining blocker.
The stopped `frozen-readiness-final` attempt remains preserved; a fresh complete
supervised-readiness matrix remains the completion gate.
