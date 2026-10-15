# KAS-75: poisoned CPU queue contention

Base: `98569bbc0f5e2f21a343f69497125519e0188547` (fetched `origin/main`).
Scope approved by Jason: CPU queue poison qualification and directly owning
supervision/retirement tests. Owned files: `src/cpu/dispatch.rs` and this map.
The existing CPU foundation is the only prerequisite. Instructions refreshed from
`AGENTS.md`, `CLAUDE.md`, `.claude/team.md`, `.claude/build-test.md`,
`docs/backlog-fast.md`, the implementation role, goals/architecture/MVP, coding
standards, planning/current remaining-work ledger and the canonical backlog skill.

Before coding, the implementation worker recorded this outcome and check plan
with the coordinator: contention preserves accepted custody and stays nonblocking;
registered dispatch waiters are notified after actual queue unlock; poison closes
admission and becomes a supervised terminal failure; actual worker/owner joins
retire every charged resource. Completion requires focused CPU checks, project
fmt/check/Clippy, Polling/Native library matrices and independent final review.
Refusal semantics and resource ceilings remain unchanged.

## Diagnosis and decision

`Mutex::try_lock` can return `WouldBlock` while another thread holds a poisoned
mutex. The original test poisoned the queue, then required immediate successful
nonblocking acquisition while the prestarted CPU worker could recover that same
mutex concurrently. Its failure did not demonstrate permanent Pending or a lost
supervisory error. On the unchanged base, both full library runs passed, yet 100
exact-test executions produced 46 passes and 54 failures at that assertion.

The production path already registers its bounded waiter before nonblocking
acquisition, and every recovered `QueueGuard` unlock notifies registered waiters.
Recovery sets failure/closed state and wakes the supervisor-owned CPU worker.
Retain that implementation. Replacing dispatch acquisition with a blocking lock,
bypassing its queue, increasing capacity or returning success would weaken the
contract. This repair changes qualification synchronization only; local partition
ownership and future distributed authority boundaries are unaffected.

The original supervisor test now uses its existing blocking recovery operation,
then still requires failure reporting, an unsuccessful supervised close/join and
zero memory/count usage. A separate deterministic regression holds a recovered
poisoned queue guard on another thread and manually polls the real funded
`DispatchWatcher` with an actual prepared job. It requires Pending while custody
remains owned, a registered wake after actual unlock, then a terminal
`WorkerPanicked` receipt. Actual Foundation supervision and joins must report
failure and release every memory/count charge. The manual first poll controls the
race independently of executor scheduling; it does not replace the dispatch
implementation or use a fabricated successful completion.

## Acceptance evidence

Pinned Kafka3.4 Java inputs prepared with `tools/produce/prepare_java.py`, which
verified the repository's shared SHA256 pins. Every Cargo test used
`--locked --no-fail-fast -p kascada --lib` through `scripts/dev-build`; backend
selected with `KASCADA_TEST_DRIVER`. No producer source or settings changed. The exact-test repetitions below reused
the already-built executable directly, as permitted by the build guidance.

| Source / check | Actual result |
| --- | --- |
| Unchanged base, Polling library | Exit0: 520 passed, 0 failed, 4 ignored |
| Unchanged base, Native library | Exit0: 520 passed, 0 failed, 4 ignored |
| Unchanged base, exact poison test repeated100 times | 46 exit0; 54 exit101, all immediate-acquisition assertion failures |
| Final source, `scripts/dev-build cargo fmt --all -- --check` | Exit0 |
| Final source, `scripts/dev-build cargo check --locked --all-targets -p kascada` | Exit0 |
| Final source, `scripts/preflight-clippy.sh -p kascada` | Exit0 |
| Final source, Polling `cpu::` | Exit0: 44 passed, 0 failed, 481 filtered |
| Final source, Native `cpu::` | Exit0: 44 passed, 0 failed, 481 filtered |
| Final source, both poison tests repeated100 times each per backend | 400 exit0; 0 failures |
| Final source, Polling library | Exit0: 521 passed, 0 failed, 4 ignored |
| Final source, first Native library inventory | Exit101: 520 passed, 1 failed, 4 ignored; publication opcode-observation test below |
| Final source, exact Native publication test rerun | Exit0: 1 passed, 524 filtered |
| Final source, justified full Native library rerun | Exit101: 520 passed, 1 failed, 4 ignored; same publication test |

The repeated tests used the current compiled library test executable
`target/debug/deps/kascada-07c43374dd3a3027`, SHA256
`73652a88ad6616fa66c081f8ace777b5e29b256684631c90fc30d59f0683b4ec`.
Each invocation selected the full exact test name below `cpu::dispatch::tests::`
with `--exact` and `--nocapture`, checking every process exit. The baseline
repetition used the same path compiled from the unchanged base, before editing;
that artifact was subsequently replaced by the final-source build.

The baseline failure was the assertion at `src/cpu/dispatch.rs:358`:
`poison is a terminal gate, never WouldBlock`. The intentional panic at line351
was caught successfully; the subsequent contention assertion was the failure.
Local full transcripts were retained under `/tmp/kas75-*.log`; the results above
are the acceptance map, without treating scheduling-dependent baseline passes
as evidence against the independently reproduced race.

The first final Native inventory failed only
`io::publication::session::tests::worker_unwind_after_actual_source_opcode_submission_drains_driver_disposal`:
`src/io/publication/session/tests.rs:515` reported `actual opcode not submitted`,
then the parent observed a disconnected fixture channel at line665. Its exact
Native rerun on the same final binary passed. No publication I/O source was
changed; the initial nonzero result remains failed evidence. The coordinator
independently reproduced this publication failure on the clean fetched base:
20 exact Native runs produced17 exit0 and3 exit101
(`/tmp/kas75-baseline-native-disposal-repeat.log`). It is an unrelated baseline
flakiness finding, with no fixing PR established by this task; it is not repaired
or waived here. One full Native rerun again failed only that test with the same
515/665 errors (520 passed, 1 failed, 4 ignored). Full Native acceptance therefore
remains red; the green focused Native CPU tests and400 poison repetitions do not
substitute for that missing integrated gate. No further reruns or unrelated
publication repair were attempted.

This evidence concerns CPU dispatch/supervision; it does not establish Kafka
producer, recovery milestone, Arcstream, physical power-loss or general product
qualification. The four ignored subprocess entrypoints are not standalone
acceptance scenarios and were not blanket-invoked. No deferrals.

## Recovery reconciliation — 2026-10-16

Jason approved delivering KAS-76, KAS-75 and KAS-24 through one PR with separate
commits. This recovery uses
`/home/jason/repos/kascada-wt-kas-75-cpu-recovery-20261016`, branch
`jason/kas-75-cpu-recovery-20261016`, freshly created from fetched base
`98569bbc0f5e2f21a343f69497125519e0188547`. The reviewed KAS-76 prerequisite is
included as `908d704523c48d4fba595099b857645d9e9312d5`, cherry-picked from the
reviewed `40b9421` change. The original KAS-75 worktree remains preserved.

Refreshed recovery guidance: `AGENTS.md`, `CLAUDE.md`, `.claude/team.md`,
`.claude/build-test.md`, `.claude/agents/feature-implementation-engineer.md`,
`docs/CODING_STANDARDS.md`, `docs/planning.md` and the current
`docs/evidence/l2/remaining-work-plan.json`. This recovery edits only this map;
its completion condition is staged evidence reconciliation plus scope and
whitespace checks, followed by independent final review. No Cargo or build queue
run is needed for this documentation-only change.

KAS-76 addresses the cause of the publication qualification failure recorded
above: its test-only latch retains the exact submitted native opcode at the
worker poll boundary, so the controller cannot miss a transient observation
window before requesting unwind. Its retained-opcode and resource-accounting
assertions remain explicit. KAS-75 does not modify that prerequisite or expand
CPU/producer behavior.

The carried `src/cpu/dispatch.rs` is byte-for-byte identical to the previously
reviewed KAS-75 source in the preserved worktree, SHA256
`46126723d6d6f39c5231433f5f68bcb633ef19457472c25df6dbf6266c261ce7`.
The original 400 passing CPU poison repetitions remain applicable evidence for
that unchanged source. Their executable hash and the preceding gate table
identify the original run, not a newly built combined artifact.

The two failed Native inventories above remain historical failures on the
pre-KAS-76 source; they are not relabelled green by including the fix. Final
combined Polling/Native all-target matrix results belong to KAS-24 and will be
recorded in `docs/evidence/kas-24.md` when produced. That map is not yet present
at this recovery boundary. No combined test or CI pass is claimed here.
Independent final review, the final combined gates and current-head PR CI remain
required before successful delivery.

## Combined integration receipt — 2026-10-16

The KAS-24 recovery worktree includes the reviewed KAS-76 and unchanged KAS-75
source as commits `3598069c3d7b7743e892905934064f975d28c3c5` and
`52dfb2e59620dc5ae866fbf410b573a9645d4517` over fetched base `98569bb`.
[KAS-24's current receipt](../kas-24.md) now records actual combined fmt,
locked all-target check and project Clippy exit0, and full polling/native
all-target matrices each exit0:716 passed across29 summaries,0 failed,4 annotated
subprocess entries ignored; each library524 passed/4 ignored. Both CPU poison
qualifications and the submitted-native-opcode unwind case passed in those
combined matrices. No CPU or publication source changed during that validation;
the prior400 CPU stress passes remain source-valid and were not rerun.
The pre-KAS-76 failed Native inventories above remain historical failed evidence.
Final combined review and current-head hosted CI are still required before
successful delivery; no merge or milestone completion is claimed.
