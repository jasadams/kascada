# KAS-24 unchanged Java producer qualification

Base: `98569bbc0f5e2f21a343f69497125519e0188547`, fetched origin/main.
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
docs/backlog-fast.md, docs/CODING_STANDARDS.md, goals/architecture/MVP/planning,
current remaining-work-plan.json and the canonical backlog-fast skill.

## Pre-code scope and completion condition

Prerequisites KAS-23/59/60/61 are Done; KAS-74 supplies bounded segment history.
Their reviewed maps/designs remain the authority for behavior. Owned files are
`src/bootstrap/producer_retry_tests.rs`, `src/bootstrap/producer_retry_relay.rs`
and this evidence map. No production behavior or Java properties change.

Add an integrated unchanged Kafka3.4 Java producer scenario: capture five actual
concurrent requests, suppress their real durable replies, pause the relay while
canonical checkpoint/age roll completes, independently inspect durable producer
state, SIGKILL/reap the broker, reopen through production recovery, and then let
Java reconnect/retry. Verify original bytes/ranges, exact Fetch contents, continued
send and actual stale-epoch exception. The Java properties remain only endpoint and serializers. Automatic Java
pending-retry and client-wrap qualification were added after independent review
as recorded below; short expiry remains a separately identified lifecycle fixture.

The partition owner retains sole sequence/activity/expiry and commit authority;
the catalog owns allocation. The test relay only delays/drops actual network
replies and has bounded frames/connections/traces/waits. No new broker authority,
write path or mutable cross-shard state is added. Refused stale epoch47, unknown
PID59, sequence45 and storage56 must preserve prior durable bytes. Intentionally
expired partition state follows KAS-61: an issued PID can initialize again;
expiry does not revoke global catalog authority.

Before edits run the producer baseline with pinned Java and --no-fail-fast.
Final checks: fmt, locked all-target kascada check, project Clippy; focused real
Java/retry/lifecycle/allocator, append/recovery/checkpoint/reducer matrices on
polling and native where available. Collect selected failures before repairs.
Completion requires actual passing results, independent final review, and the
coordinator's PR/current-head CI gate. Failure evidence is not a waived criterion.

## Review-driven qualification plan

Independent review required directly observed automatic Java pending retries and
client wrap instead of relying only on literal boundary fixtures. This remains
one bounded test-harness outcome. Additional owned path:
`tools/produce/RetryProducer.java`; idempotence/max-in-flight/ACK/retry properties
remain absent. Pending mode uses the existing actual sync hold and loss relay;
wrap mode initializes only idle pinned-client sequence state near INT_MAX after
actual producer-ID allocation, then exercises unmodified client builders,
sequence advancement, retry and wire output. No broker implementation change.

The first pending attempt forwarded all five originals concurrently while holding
sync and exposed real pressure89; the success-only relay panicked. The bounded
repair isolates one admitted original and its automatic duplicate, explicitly
losing the other four requests before broker admission. A separate existing
scenario retains five actually committed lost replies. The pending Java workload
sends partition0's six records before partition1's six, so the first request has
partition0 sequence0 and needs no request/batch rewriting.

## Acceptance map

| Contract | Current-source evidence and limits |
| --- | --- |
| Real InitProducerId3, issued authority, restart/no reuse | `producer_id_wire_real_java_fresh_ids_restart_and_issued_produce` uses pinned generated Java protocol code through sockets and exact stored batches on three boots. New integrated Java case allocates automatically and verifies a fresh post-SIGKILL allocation exceeds its real PID. |
| Allocation crashes/lost receipts/exhaustion | Catalog `producer_allocation_process_kill_before_commit_and_lost_reply_never_reuses_committed_id` kills actual allocator subprocesses before and after durable commit; `issued_authority_tracks_durable_lost_receipt_recovery_and_fencing` covers dropped receipt. Wire operation-budget exhaustion independently reads SQLite high-water/count and refuses startup. These are catalog/process and literal-wire tests, not automatic Java allocation fault tests. |
| Unchanged Java five requests, lost replies, reconnect and exact ranges | Existing `producer_retry_real_java_defaults_five_lost_replies_reconnect_and_epoch_fencing` observes five concurrent actual Produce7 requests before forwarding, suppresses five real broker replies, and verifies every lost batch is retried with identical bytes and original offsets. Twelve Java delivery futures require offsets0–5 on both owners; independent Fetch checks all native bytes and no duplicate batch. Only bootstrap/serializers are supplied; default acks=all is observed on wire. |
| Integrated Java retry through checkpoint/roll/actual process recovery | New `producer_retry_real_java_defaults_lost_replies_checkpoint_roll_sigkill_recovery` pauses the same relay after all five real durable replies, before closing the client socket. Actual age roll and canonical checkpoint complete; independent Python decoders inspect the state-referenced checkpoint, exact partition0 retry sequence/offset rows, epoch0 and activity revision. SIGKILL/reap requires signal9; production startup recovers the same directory/backend. Java then reconnects and retries every lost range, preserves exact native bytes on both owners, completes all12 sends and receives real InvalidProducerEpochException after owner fencing. Partition0 checkpoint has the actual Java ranges observed in those five requests; it does not assert five ranges per partition. |
| Automatic Java pending duplicate, no early ACK/HW | New `producer_retry_real_java_defaults_pending_duplicate_waits_for_actual_sync` captures five actual concurrent default requests; only the first partition0 sequence0 request reaches the held-sync broker. The other four are lost before admission. A real reconnect forwards the identical client-generated retry before sync release; no partition0 delivery ACK or Fetch HW/data is visible while held. After release all12 Java futures require exact offsets, the admitted original and retry share one receipt, and Fetch reconciles all native bytes. No pressure response is converted to success. |
| Automatic pinned Java wrap algorithm | New `producer_retry_real_java_defaults_client_sequence_wrap_and_lost_replies` seeds only fresh idle next-sequence state at INT_MAX-1 after actual catalog PID allocation, using the exact pinned client's TransactionManager under its monitor. Actual unchanged Java sender/builder/increment/retry algorithms emit sequences INT_MAX-1, INT_MAX,0,1,2,3 on both owners; lost replies retry identical bytes and original offsets, followed by real epoch fencing. This is a client-state initialization seam, not naturally sending2^31 records, a property override or patched wire bytes. |
| Additional protocol boundary checks | `producer_retry_pending_lost_interest_and_higher_epoch_wait_for_actual_commit` withholds actual segment sync, pipelines duplicate/epoch mutations, observes no early reply/HW0, loses original TCP interest and reconciles exact committed ranges. `producer_retry_five_original_ranges_changed_content_conflicts_wrap_and_restart` qualifies all five three-record receipts after restart, changed-content sequence duplicates, error45 conflicts, wrap across INT_MAX and epoch47/unknown59 with unchanged Fetch bytes. These independent literal native-batch fixtures supplement the directly observed Java pending/wrap cases without substituting for them. |
| Producer lifecycle, expiry and durable bounds | `producer_lifecycle_process_kill_checkpoint_roll_retry_and_committed_expiry` independently decodes actual retained-five-range/activity checkpoint and committed expiry state, SIGKILLs/reopens and verifies receipts/refusals/data. Issued expired state intentionally initializes again, while unissued authority returns59 and retained stale epoch47. Append lifecycle tests cover270 distinct issued IDs/expiries, real sync publication custody, bounded scan/rollback/pending exclusion and progress under native demand. These use literal Java-generated batch bytes, not automatic Java expiry behavior. |
| Bounded resources and truthful unsupported surface | Existing append/recovery/CPU checkpoint/reducer matrices run on current source, including refusal/drop/fence custody. Relay retains at most five faulted requests, frames≤1MiB,16 connections,32 trace rows, and a40s recovery pause; child processes and readers are killed/reaped/joined. Transactions/control batches remain refused; no production path or API advertisement changes. |

## Commands and results

Java dependencies prepared with `python3 tools/produce/prepare_java.py --output
/tmp/kascada-java3.4`, exit0. Three artifact SHA256 pins verified; actual runtime
OpenJDK25.0.3, Kafka3.4.0, LZ4Java1.8.0, SLF4J1.7.36. All commands run foreground
through exit, using this worktree's shared build queue and isolated target.

Initial fixture-revision executable diff SHA256 against the base (two Rust test files, before review-driven pending/wrap additions):
`711ead68f00ad285df99f06c2c28cf52c6c50c15888cbc9dd4d72ceef20fc5c2`.
Initial library artifact `target/debug/deps/kascada-07c43374dd3a3027`, SHA256
`73650b87568fe31721dcbf6e440c439a0715ded01d9fbc148deec8ce73230e35`.

Commands use `KASCADA_KAFKA_CLIENT_CLASSPATH` equal to the helper's exact pinned
classpath. Polling baseline before executable edits:
`scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib producer
-- --test-threads=1`, exit0,30 passed/3 annotated subprocess entries ignored.
Parents explicitly invoke their exact ignored children; they are not skipped
crash acceptance. Log `/tmp/kas24-baseline-producer.log`.

Initial fixture-revision `cargo check --locked --all-targets -p kascada` through
`scripts/dev-build`, exit0; `scripts/preflight-clippy.sh -p kascada`, exit0.
Logs `/tmp/kas24-check.log` and `/tmp/kas24-clippy.log`.

Polling expanded inventory: `KASCADA_TEST_DRIVER=polling scripts/dev-build cargo
test --locked --no-fail-fast -p kascada --lib --test storage_reducer --
--test-threads=1`, exit101:520 library tests passed/1 failed/4 ignored; independent
storage_reducer target10 passed. Both real Java retry cases, allocator subprocess
parents, lifecycle/segment SIGKILL parents and all append/recovery/checkpoint tests
passed. Sole failure: unrelated
`cpu::dispatch::tests::poisoned_queue_is_recovered_and_supervised_instead_of_permanent_pending`:
intentional queue poison at dispatch.rs351 followed by terminal-gate assertion
failure at358 (`poison is a terminal gate, never WouldBlock`). Collected the full
inventory before changes; no production or test expectation was altered.
Log `/tmp/kas24-polling-tests.log`.

Coordinator reproduced the exact isolated failure on clean fetched base
`98569bbc0f5e2f21a343f69497125519e0188547` at
`/tmp/kascada-kas24-baseline-20261015` with independent target:
`KASCADA_TEST_DRIVER=polling scripts/dev-build cargo test --locked --no-fail-fast
-p kascada --lib cpu::dispatch::tests::poisoned_queue_is_recovered_and_supervised_instead_of_permanent_pending
-- --exact --nocapture`, exit101,0 passed/1 failed/523 filtered. It remains an
unrelated baseline failure, not a passing suite or an in-scope repair.

Native expanded inventory: same command with `KASCADA_TEST_DRIVER=native`,
exit0:521 library tests passed/0 failed/4 ignored, storage_reducer10 passed.
Both actual Java scenarios and all selected child regressions passed; native
io_uring was exercised, not inferred from polling. Log `/tmp/kas24-native-tests.log`.
The unrelated queue-poison test passed in this run; its reproducible polling
baseline failure above remains visible.

Initial fixture-revision `scripts/dev-build cargo fmt --all -- --check`, exit0.
Log `/tmp/kas24-fmt.log`. Focused polling producer rerun on that initial executable
source: `scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib
producer -- --test-threads=1`, exit0,31 passed/3 annotated subprocess entries
ignored/491 filtered. Log `/tmp/kas24-polling-focused.log`. No selected producer
failure remains; the expanded polling library suite is still reported as failed.

## Final reviewed-fixture candidate and repair inventory

Review-driven additions own the existing Java fixture plus the two Rust test
files. Initial combined polling producer attempt aborted at wrap with SIGABRT
(exit101) and no uncaptured panic text; the cause of that initial abort was not
established. The exact wrap scenario then passed independently on polling and
native (one test each, exit0). To inventory independently after that abort, the
remaining producer tests ran with only wrap filtered out on both backends using
the freshly built current artifact and `--nocapture`. Both aborted at the new
pending scenario: real broker error89 encountered the relay's success-only
assertion, poisoned its mutex and ultimately timed out waiting for Java.
No production behavior or expected error was changed. All selected independent
outcomes were collected on that revision before the single bounded fixture repair
described in the review plan above. Logs:
`/tmp/kas24-round2-polling.log`, `/tmp/kas24-round2-{polling,native}-wrap.log`,
`/tmp/kas24-round2-{polling,native}-other-producer.log`.

Final source changes isolate the one admitted pending original; the separate
five-committed-reply case remains mandatory. Final executable diff SHA256 against
base (both Rust files and Java fixture):
`4590075143cd3da7425cf676777990103c36faa9f75568c79009cd3599a5991c`.
Final library artifact `target/debug/deps/kascada-07c43374dd3a3027`, SHA256
`91d0a2c15a6089363b05dc827c036ea2a4833a8aa6482e8d5d2428ac84bb0990`.

Final executable-source gates all exit0:

- `scripts/dev-build cargo fmt --all -- --check`.
- `scripts/dev-build cargo check --locked --all-targets -p kascada`.
- `scripts/preflight-clippy.sh -p kascada`.
- On each of polling and native: pinned Java classpath plus
  `scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib producer
  -- --nocapture --test-threads=1`, exit0,33 passed/3 annotated subprocess entries
  ignored/491 filtered. Both combined inventories include all four actual Java
  automatic cases, allocation failures, lifecycle SIGKILL and canonical producer
  regressions. Exact subprocess parents invoke their ignored child entries.

Logs: `/tmp/kas24-final-{fmt,check,clippy,polling,native}.log`.
No final affected producer scenario failed. The earlier expanded polling library
failure and its clean-base reproduction remain unresolved; focused producer
success and a native pass do not turn that failed polling inventory green.
No production subsystem changed, so unchanged append/recovery/checkpoint/reducer
coverage from the earlier expanded inventory is reused; the affected combined
client/producer boundary was rerun after the fixture changes.

## Limits and delivery

Network suppression is an injected transport fault; synchronization holds target
actual syscalls, and SIGKILL is actual process failure. None qualifies physical
power loss, replication, transactions, user-log retention or the full Arcstream
pipeline. Java automatic retry/recovery/fencing and pending duplicate under held sync
are directly observed. Java wrap runs the real client algorithm after the explicit
idle sequence initialization seam; short expiry remains a separately identified
storage/protocol fixture. No claim that Java naturally generated2^31 records. Automatic librdkafka variants remain KAS-28.
No new product scope or deferral ticket was created. Independent final review,
PR/current-head CI and baseline-failure routing remain coordinator-owned gates.

## Combined recovery receipt — 2026-10-16

This is the current local integration receipt. Earlier failures and repair
inventories above remain historical observations on their identified source;
they are not relabelled as passing runs. Jason approved KAS-76, KAS-75 and
KAS-24 delivery through one PR with separate commits, avoiding prerequisite
merge cycles. The independently reviewed qualification repairs are included
before this final combined validation.

Recovery worktree:
`/home/jason/repos/kascada-wt-kas-24-producer-recovery-20261016`, branch
`jason/kas-24-producer-recovery-20261016`, fetched default-branch base
`98569bbc0f5e2f21a343f69497125519e0188547`. Prerequisite commits:
KAS-76 `3598069c3d7b7743e892905934064f975d28c3c5` and KAS-75
`52dfb2e59620dc5ae866fbf410b573a9645d4517` (current HEAD).
The original worktree is preserved. Recovery instructions were refreshed from
AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md, the implementation
role, coding standards, goals/architecture/MVP/planning and current remaining-work
ledger; these guidance files are unchanged by the prerequisite commits.

Before running, the carried four-file staged diff SHA256 matched the approved
`0e9009fd27e369d20070bbe73ae35d66893a3e53b3601a40489867e835cbc1f9`.
The KAS-24 executable diff remains exactly
`4590075143cd3da7425cf676777990103c36faa9f75568c79009cd3599a5991c`.
No Java or Rust source was edited during this recovery. The only new edits are
this receipt and the brief combined-result note in the KAS-75 evidence map.
The complete combined `git diff 98569bb -- src tools` SHA256 is
`031a93efbe13a4633900040dad566a3b758604af03f32a8f3d9bb147e834efcb`.

Pinned dependencies were prepared again with
`python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`, exit0,
verifying the three shared artifact pins. Both test commands used the exact
returned classpath in `KASCADA_KAFKA_CLIENT_CLASSPATH`. Each command ran in the
foreground through actual exit using this worktree's shared build queue and
separate target directory. The complete selected inventory finished on unchanged
executable source before evidence edits; no repair or repeated stress loop was
needed in this recovery.

| Combined check | Actual result |
| --- | --- |
| `scripts/dev-build cargo fmt --all -- --check` | Exit0 |
| `scripts/dev-build cargo check --locked --all-targets -p kascada` | Exit0 |
| `scripts/preflight-clippy.sh -p kascada` | Exit0 |
| `KASCADA_TEST_DRIVER=polling scripts/dev-build cargo test --locked --no-fail-fast --all-targets -p kascada -- --test-threads=1` | Exit0; 29 target summaries,716 passed,0 failed,4 ignored; library524 passed/4 ignored |
| Same all-target command with `KASCADA_TEST_DRIVER=native` | Exit0; 29 target summaries,716 passed,0 failed,4 ignored; library524 passed/4 ignored |

Both complete matrices include all four actual Java automatic producer scenarios,
allocator crash/lost-receipt parents, actual lifecycle and history SIGKILL parents,
canonical storage/recovery/checkpoint/reducer targets, CPU poison qualifications
and the actual submitted-native-opcode unwind qualification. The four ignored
annotations identify the exact lifecycle, segment-history and two catalog crash
subprocess entries; their parents explicitly invoke them. They were not
blanket-run as standalone ignored tests. The previous 400 CPU repetitions and
60 native publication repetitions remain evidence for their unchanged reviewed
source and were not repeated without a new concern.

Logs: `/tmp/kas24-combined-20261016-{fmt,check,clippy,polling,native}.log`.
Current combined library artifact:
`target/debug/deps/kascada-07c43374dd3a3027`, SHA256
`f2979f243d011dc07a4b55e9a0e016122cc66c53336a2139304424c3f28b24ba`.
The CPU source SHA256 remains
`46126723d6d6f39c5231433f5f68bcb633ef19457472c25df6dbf6266c261ce7`;
KAS-76 session source and test SHA256 are respectively
`b7d0a36b801f9a975942d94c9541e0b4978a79aa442108e42c563d7853dfb9de` and
`0fe792896ccd4fb564ed2e92083d456273117cbe598918f133a6072973493dfb`.

No combined local gate remains failed or unverified. The earlier polling CPU and
native publication baseline findings have approved qualification repairs in this
combined source; this receipt establishes their full-matrix integration without
changing their historical failed results. All stated failure-model/product limits
above remain. No new deferrals. Fresh independent review of the complete combined
diff and current-head hosted CI remain required coordinator-owned delivery gates;
this local receipt does not claim PR delivery, merge or milestone completion.
