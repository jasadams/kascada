# Independent architecture and failure review

Reviewer `compat_review` independently examined production observation changes,
the integrated fixture and the supplementary failure test. Reviewer
`iggy_adoption` examined production helper/accounting changes and independently
reviewed the container controls, fixed-slot oracle and semantic checks. Fixture
implementation and targeted failure work were owned by `fork_assessment`; root
integrated and ran the final qualification.

Final source signoff covers example SHA-256
`db20477f03d21d9ac735aa8bf8b6aac7afedb09b3e1673f81e1e855f273bd0b2`
and failure test
`8e5169d9507856d1279cb69c8425c2006735e867ae7305d35b0805f82348cafc`.
No applicable source blocker remained at final review.

Resolved findings:

- Helper metrics share fixed control synchronization with dispatch. Releasing a
  snapshot reader signals retained close waiters, preventing an idle helper
  dispatch refusal from creating a lost wake. Accepted handoffs and physical
  running jobs remain bounded and separately observed.
- Final helper high-water values come from the joined owner report, including
  descriptor retirement, rather than a snapshot taken before file close.
- Synchronous file-lane enqueue updates its real queue high-water value before
  executor polling; an independent regression checks that boundary.
- Runtime liveness ends before helper join; readiness, admission availability,
  failure, drain timeout and final join have distinct observations.
- Typed admission exhaustion produces explicit pressure; impossible plans and
  unexpected state/errors retain node-failure behavior.
- Idle parking races owner Stop, wire statuses reject unknown values, and the
  final shutdown request uses its own sequence and exact two-owner mask.
- Cancellation checks await bounded terminal conditions and still require two
  actual successful cancelled-leaf writes/syncs. Finished tracked watcher
  retirement is reaped before new CPU admission; accepted operations are not
  retried to conceal pressure.
- Fixed Scratch allocations retire via `Rc::into_inner` after all tracked
  consumers finish, so backing deallocation precedes allocation-credit refund.
- The supplementary test observes actual owner failure and closed admission
  before manual drain, then validates accepted peer file completions during
  Closing. A held helper preserves descriptor/task credit across a timeout;
  release leads to external readback and all credit dimensions returning to zero.

The supplementary test completes its CPU checksum before owner failure. Existing
CPU panic contracts independently cover CPU-worker failure; this test does not
claim active CPU execution across that failure. Held helpers and fixture delays
are artificial failure/lifetime controls, not forced stuck kernel calls.
Embedded client CPU/RSS and the known-written final ring oracle are explicit
limits. No Kafka, historical durable acknowledgement or power-loss claim follows.

Raw resource-series assessment will be recorded separately after the four full
runs. Source signoff alone does not satisfy idle, footprint or trend gates.

## Findings from the first full trials

The first four full trials were not accepted. Their collector emitted the
resource registry in the cgroup-limit field because a Python loop reused the
variable name. The narrow fix preserves the original cgroup observation, and
an independent regression executes the actual registry loop and report
expression. Both root and `compat_review` reviewed the fix; nine control/oracle
checks passed before the additional cancellation-event regression.

The native 768 MiB contract suite timed out in an existing routing test. A
bounded diagnostic reproduction captured `second peer send: NoAdmission(Busy)`.
The test had assumed mailbox handoff could not refuse on transfer-lock contention
and left the other owner waiting for an unsent message. The original timeout
itself did not expose that owner error; the diagnosis is supported by the
separate preserved reproduction. The corrected test retries only the original
unaccepted envelope with a deadline and observes Stop while awaiting receives.
Original ordering/cancellation/credit assertions remain. A deterministic full
queue test verifies refusal before admission and exactly-once preparation.
All ten routing checks passed 100 native and 20 polling MUSL host repetitions;
subsequent complete container suites passed in all four profiles.

Polling 768 MiB also completed only one of the two required cancellation writes.
The original exact leaf error was not captured; its aggregate refusals cannot
prove the cause. Both cancellation leaves could attempt nonblocking CPU queue
admission together even after prior work quiesced. The isolated cancellation
fixture now sequences owner one's CPU/file stages after owner zero's terminal
result, while both routing leaves have already been accepted and lost caller
interest. No operation is resubmitted. Ordinary load and pressure remain
concurrent. Per-owner error cells begin at a sentinel and must both publish zero;
the two-success gate remains. Final shutdown is independently selected and may
fail later CPU admission during Closing.

`compat_review` independently accepted final example SHA-256
`e3dce9be08d09e1e9da8c30c0abd3d7958e084819cc0c6ad86606b74a8a872c8`.
Production runtime and routing source did not change for these fixture fixes.
The [routing reproduction](development-failures/routing-refusal/README.md) and
original full profiles remain separate from final reruns; no failed output was
rewritten into a passing result.
