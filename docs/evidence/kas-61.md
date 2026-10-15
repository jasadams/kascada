# KAS-61 producer lifecycle evidence

Recovery base: `999b9dbebef97b630ca264f03d6a7340fbd7996e` (origin/main,
KAS-74/PR40 merged). Worktree:
`/home/jason/repos/kascada-wt-kas-61-lifecycle-recovery-20261015`.
Decision and scope: [producer lifecycle](../design/kas-61-producer-lifecycle.md).
Final review and delivery are coordinator-owned; this record is updated after
actual foreground checks, not an assertion that the MVP is complete.

## Acceptance map

| Contract | Evidence |
| --- | --- |
| Exact five ranges, epoch and broker activity survive checkpoint/roll/SIGKILL/restart | `producer_lifecycle_process_kill_checkpoint_roll_retry_and_committed_expiry`: native age roll, explicit actor checkpoint, independent Python snapshot oracle, SIGKILL/reap and production recovery; all five original offsets, epoch2 and activity revision5 preserved. Final initial reply is deliberately unread; retries do not append. |
| Durable expiry independent of user-log retention | Same parent, second child has declared100ms policy; checkpoint contains no producer after committed tombstone, retained data survives restart. Issued PID may initialize absent partition state again: expiry does not revoke global PID authority. |
| Consistent refusal | Same process scenario and existing wire/Java tests: retained stale epoch47, unissued PID59; absence after expiry follows reviewed KAS-60 initialization semantics. |
| Resource refusal / seal boundary / custody | `producer_lifecycle_expiry_pressure_and_real_sync_preserve_committed_custody`: memory pressure before expiry membership leaves state/pending unchanged; real fdatasync alone does not remove row before owner publication; exact key becomes stale only after terminal application. Existing append failure/drop matrix exercises common canonical failure custody. |
| Bounded scans and rollback | `expiry_scan_is_bounded_rollback_safe_and_excludes_pending_mutations`: eight physical cells/turn, backward time ineligible, pending activity and expiry mutually exclude, dropped accepted effect preserves committed state until fenced. |
| More than128 lifetime groups, table churn | `producer_lifecycle_270_committed_expiries_cross_descriptor_history_limit`:270 distinct issued IDs, each actual native append and synchronized canonical expiry; table returns to empty each cycle, C810/group541. KAS-74 supplies bounded descriptor eviction without a second store or history clearing. |
| Real unchanged client | Existing Kafka3.4 Java default five-lost-reply/reconnect/epoch test, plus retained KAS-74 real-wire245-group checkpoint/roll/SIGKILL test. Final integrated Java qualification remains KAS-24. |

## Validation

Java inputs: `python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`,
exit0; three checked-in SHA256 pins verified. Test environment includes the exact
returned `KASCADA_KAFKA_CLIENT_CLASSPATH`. Java idempotence, retries, ACK and
max-in-flight defaults are unchanged. New lifecycle subprocesses use literal Kafka
wire requests and pinned Java-generated batch bytes; Java itself drives the
separate unchanged real-client scenario.

First recovered matrix, all commands foreground and all selected outcomes
collected before repair. Local logs: `/tmp/kas61-recovered-<name>.log`.

| Name | Command after `scripts/dev-build` | Exit / observed result |
| --- | --- | --- |
| fmt | `cargo fmt --all -- --check` |0 |
| check | `cargo check --locked --all-targets -p kascada` |0 |
| clippy | `scripts/preflight-clippy.sh -p kascada` (owns its runner) |0 |
| append | `cargo test --locked -p kascada --no-fail-fast --lib storage::append -- --nocapture` |101:54 passed/1 failed, new270-cycle fixture Cpu(Pressure) |
| recovery | same test prefix, `--lib storage::recovery -- --nocapture` |0:51 passed |
| owned | same prefix, `--lib producer_owned -- --nocapture` |0:10 passed |
| checkpoint | same prefix, `--lib cpu::checkpoint -- --nocapture` |0:8 passed |
| producer | same prefix, `--lib bootstrap::tests::produce_tests::producer_retry_tests -- --nocapture` |0:5 passed/2 ignored exact children; parents explicitly invoke children, including both SIGKILL scenarios |
| reducer | same prefix, `--test storage_reducer -- --nocapture` |0:10 passed |

The new Core-only pressure fixture initially omitted the actor's bounded task
reaping and exhausted CPU admission. Repair adds existing bounded preparation
retirement between cycles; no production behavior, expectations or deadline was
weakened. It also uses270 distinct issued producer IDs to qualify table churn.

The preserved earlier attempt on f02f9a2 failed due the then-permanent global128
descriptor ceiling. That prerequisite became approved KAS-74 and is merged in this
recovery base. No historical success is inferred; the current pressure scenario
must pass on this source. No scope expansion or new deferral ticket was created.

## Failure-model limits

SIGKILL is actual process failure, and sync holds inject delays around actual IO;
neither proves physical power-loss behavior. The real-ENOSPC append scenario
reports NOT EXECUTED without isolated `KASCADA_APPEND_ENOSPC_ROOT`; its environment
guard is not disk-exhaustion evidence. User-log retention, global PID revocation,
replication, transactions and final KAS-24 pipeline qualification are outside scope.
Native results and final repaired checks are recorded below after actual exit.

## Final repaired source checks

All commands exited0 in foreground; no selected failure remains. Logs are
`/tmp/kas61-final-<backend>-<name>.log` with the same names/commands as above.
Final polling fmt, locked all-target kascada check and preflight-Clippy each exited0.
Final affected matrices:

| Backend | append | producer retry (real Java + process parents) | recovery | producer-owned | CPU checkpoint |
| --- | --- | --- | --- | --- | --- |
| polling |55 passed |5 passed/2 exact children ignored |51 passed |10 passed |8 passed |
| native |55 passed |5 passed/2 exact children ignored |51 passed |10 passed |8 passed |

Polling recovery/owned/checkpoint and reducer10 were unchanged by the fixture-only
repair and were not repeated. Both final append matrices include the repaired
270 distinct-ID/541-group scenario. Focused repair check
`KASCADA_TEST_DRIVER=polling scripts/dev-build cargo test --locked -p kascada
--no-fail-fast --lib producer_lifecycle -- --nocapture` exited0:3 passed/1 exact
child ignored (`/tmp/kas61-repaired-lifecycle.log`). Native means explicitly
selected native driver with fail-on-startup policy; no fallback is requested.
Both backends retain the isolated-ENOSPC limitation above. No physical power-loss
qualification or full unrelated pipeline acceptance is claimed. No deferrals.

## Independent scheduling review repair

Review found that the original idle-only scan guard could starve expiry under
continuous pipelined native writes: a collected successor always remained when
its predecessor retired. Repaired with a per-quantum drain barrier for queued
new native admission. Already accepted work drains unchanged, then one bounded
scan/at most one expiry uses the normal ordered path. Every quantum owes queued
native work an admission turn; no demand allows cooperative scan continuation.
A resource refusal parks the retained cursor until the periodic timer.

`producer_lifecycle_expiry_and_native_admission_progress_without_pipeline_idle`
holds real group3 sync with group4 already collected, lets expiry become due,
and queues eight new native requests before releasing the held sync. It asserts
PID0 expiry commits as group5 before first queued native group6; PID1 expiry
then commits as group7 before the second queued native group8. All queued native
writes finish, and retrying PID0 appends anew at33 rather than returning the
original receipt. This also rejects whole-table expiry draining before the next
native turn. Focused polling lifecycle check exited0:4 passed/1 exact child
ignored, `/tmp/kas61-fairness-first.log`.

Prior review-source results above remain historical. The final affected scheduler
matrix and source hash below supersede its append/retry/gate evidence. Unchanged
recovery, producer-owned, reducer and CPU-checkpoint matrices remain applicable.

Final scheduler matrix commands are identical to the earlier selected commands,
with `KASCADA_TEST_DRIVER=polling` or `native` and the pinned Java classpath.
Logs `/tmp/kas61-fairness-<backend>-<name>.log`: polling/native append56 passed,
producer5 passed/2 exact subprocess entries ignored; no failures. Native append
includes both alternating-quantum assertions on the final staged source. The
exact-source final polling repeat and gates use
`/tmp/kas61-fairness-exact-<name>.log` (recorded below after actual exit).
Final executable staged diff SHA256:
`b848dfa952906a74a828e3da200e27fa4153837ac66dced23a7e1794cb524608`.

Final exact-source polling repeat completed: fmt0, locked all-target kascada
check0, preflight-Clippy0, append0 with56 passed/zero failed. No required command
remains in flight. All selected final scheduler checks passed; the initial MAJOR
scheduling finding is repaired, pending independent final review. No deferrals.
