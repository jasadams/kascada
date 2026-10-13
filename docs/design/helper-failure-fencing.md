# KAS-70: helper failure fencing and retirement

Base: `5c93f7999fa2c5ac7b05a96386b51737ebafa3b0`. Instructions: `AGENTS.md`,
`CLAUDE.md`, `.claude/agents/feature-implementation-engineer.md`,
`.claude/team.md`, `.claude/build-test.md`, `docs/CODING_STANDARDS.md` and
`docs/goals.md`, `docs/architecture.md`, `docs/mvp.md`, `docs/planning.md`.

The IO adapter owns accepted physical work and the shard owns mutable state.
A helper-body panic is unknown completion: admission must be fenced before its
failed physical terminal is observable. The existing supervisor identity, retained
in the fully funded helper token, closes admission synchronously before terminal
retirement. Close, publication Finish and inventory catch boundaries likewise fence
before dropping terminal guards and waking observers; unused preclaimed guards
still dispose normally. The original panic still resumes into pool supervision.
Result-owned
descriptors retain their existing adoption and tracked-close obligations; accepted
work still drains and helpers actually join. This is process-local runtime fencing,
not durable partition authority or distributed leadership.

Owned files: `src/io/helper_custody.rs`, `src/runtime.rs`, `src/io.rs`,
`src/io/inventory.rs`, `src/io/publication.rs`,
`src/io/publication/session/physical.rs`, narrowly needed IO helper tests,
`src/storage/replay_workspace/tests.rs`,
`src/storage/recovery/tests.rs`, `src/storage/recovery/roll_resume/tests.rs`,
and this note. No bootstrap scope changes.

Fixed yields cannot establish retirement. Workspace pressure checks instead await
the fixed pool's observable outstanding-zero boundary with a finite timeout and
its preclaimed capacity waiter. Pool outstanding decrements only after `job.run`
returns/unwinds, including destruction of boxed inputs, completion aliases and
box leases. Owner-local acquisition tasks must physically join before the
pressure snapshot;
the wildcard fixture root/owner inputs have dropped, so no tracked task remains.
Recheck helper outstanding alongside owner tasks, because retiring root lifetime
may dispatch a final close.
Exact full-pool assertions remain unchanged. Sleeps and accounting tolerances were
rejected because neither establishes custody retirement.

Evidence map (current implementation and final validation):

| Contract | Evidence |
| --- | --- |
| Failed terminal follows admission fence | `actual_body_panics_before_and_after_unlink_are_terminal_unknown_without_witnesses` delays resumed outer unwind, observes running helper with pool failed=false, and checks admission refusal. Close, session Open/Finish and retained-inventory failure tests also check refusal. |
| Physical retirement precedes pressure snapshot | `accepted_workspace_group_and_apply_need_no_fresh_memory_admission` awaits zero helper outstanding, zero joined task entries and zero IO jobs under a 10-second timeout; both exact full-pool assertions pass. |
| Recovery barrier evidence stays exact | `every_required_barrier_error_refuses_recovered_d_c_without_mutating_bytes` prints actual result/error and full trace, retaining exact EIO and last barrier; native/polling pass. The historical CI cause remains unknown. |
| Drain and bounded ownership remain intact | Final polling default-parallel and native serial `cargo test --locked --all-targets -p kascada --no-fail-fast`: each 623 pass / 1 ignored in 28 targets, exit 0. Existing held-helper fixtures preserve internal concurrency and exact zero leases after actual joins. |
| Local gates / delivery | `scripts/dev-build cargo fmt --all -- --check`, `cargo check --locked --all-targets -p kascada` and `scripts/preflight-clippy.sh -p kascada` pass, exit 0. Independent review and hosted current-head CI remain coordinator-owned gates. |

Exact GNU x86-64 test ledger: standalone 37 items / 796520 bytes, session
35 items / 543072 bytes, two sessions 70 items / 1086144 bytes. OwnerToken
retention increases funded bytes, not dedicated operation or backing counts.
The test-only delayed-unwind gate contributes eight inline bytes per HelperToken;
production tokens retain only the funded supervisor identity.

No new Kafka capability, durable recovery or power-loss qualification is claimed.

Final native default-parallel inventory: 616 pass / 7 fail / 1 ignored, exit 101.
All seven failures occur at native runtime startup with ENOMEM, before contract
assertions (three reconciliation and four transfer tests). The host reports an
8192 KiB soft/hard memlock limit and enables io_uring. Ring resource pressure under
parallel startup is an inference; the allocator cause is not established. The
same complete native matrix passes with `--test-threads=1`; no runtime quotas,
failure semantics or test expectations were changed for this host limitation.

Standalone delayed-outer-unwind and workspace pressure tests pass individually
in both Native and Polling modes, four test invocations each exit 0.

Logs: `/tmp/kas70-all-polling.log`, `/tmp/kas70-all-native.log`,
`/tmp/kas70-all-native-serial.log`. Initial implementation validation found the
workspace snapshot crossing owner-task retirement, then an incorrect retained
root-task assumption; both were replaced by the complete observed zero-work
boundary. Exact byte-ledger expectations were updated for funded identities.

Hosted CI on `c34c656` (PR #28) failed one library test:
`remaining_plan_pressure_refuses_before_any_mutation` returned Ready before its
`after_replay` gate, before the test applied memory or disk pressure. Library
inventory: 432 pass / 1 fail / 1 ignored; original workspace and barrier tests
passed. The log did not record the early result, so its cause remains unknown.
The shared `reach` fixture now prints the actual result/error and gate state while
retaining the Pending requirement and all pressure/refusal/mutation assertions.
Diagnostic-only reproduction: default-parallel library and two-CPU/two-thread
library each 433 pass / 1 ignored, exit 0; 100 focused two-CPU invocations each
pass, exit 0. No retirement settling or production change is justified by this
evidence. Hosted rerun on the diagnostic revision remains necessary. Logs:
`/tmp/kas-70-ci-failed.log`, `/tmp/kas70-roll-diagnostic-lib.log`,
`/tmp/kas70-roll-diagnostic-two-cpu.log`, `/tmp/kas70-roll-diagnostic-stress.log`.

Diagnostic revision final checks: default-parallel polling all-target matrix
623 pass / 1 ignored in 28 targets, exit 0; native roll-resume module 18 pass,
exit 0 with serial test harness and unchanged internal concurrency. Formatting,
all-target package check and Clippy pass, exit 0. Logs:
`/tmp/kas70-roll-diagnostic-all-polling.log`,
`/tmp/kas70-roll-diagnostic-native.log`,
`/tmp/kas70-roll-diagnostic-check.log`, `/tmp/kas70-roll-diagnostic-clippy.log`.
