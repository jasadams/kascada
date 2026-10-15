# KAS-61 producer lifecycle

Recovery base: 999b9dbebef97b630ca264f03d6a7340fbd7996e (fetched origin/main).
Instructions: CLAUDE.md, AGENTS.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
canonical backlog-fast skill. Contracts: goals, architecture, MVP, planning,
log-durability, committed-checkpoints, KAS-59 and KAS-60. Ledger:
docs/evidence/l2/remaining-work-plan.json. Prerequisite KAS-60/PR39 is merged.

## Outcome, ownership and decisions

Owned paths: src/storage/producer_owned.rs and its tests;
src/storage/append.rs, src/storage/append/driver.rs, src/storage/append/tests.rs;
src/bootstrap/producer_retry_tests.rs plus test-only composition in
src/bootstrap/produce_tests.rs and src/bootstrap/tests.rs;
this note and docs/evidence/kas-61.md. Preserve exact five retry receipts,
epoch, durable activity time/revision through checkpoint, roll and restart, and
activate the existing deterministic ProducerExpire command in the canonical
actor. No metadata/schema or producer authority changes are required.

The partition actor alone samples broker time, scans its bounded producer table,
admits expiry, seals it and removes the committed row. Eligibility requires
committed state and no pending mutation; an admitted expiry blocks same-PID
mutation until its existing ordered effect commits. Removal occurs only after
real seal synchronization. Failures after membership fence with existing custody;
resource refusal before membership leaves state untouched. Scans process at most
eight slots per cooperative turn, use fixed cursor state, and share the actor's
existing timer. Periodic sweeps are independent of user-log retention. Each scan
quantum drains
already accepted predecessor/collecting/admission work while deferring queued
new Native requests. It scans at most eight cells and admits at most one expiry,
then owes queued Native work one admission turn before the next drain. The cursor
survives that turn; no whole-table sync barrier can starve native demand. If no
Native work is queued the sweep continues cooperatively. Resource refusal parks
the retained cursor on the periodic timer, avoiding immediate repeated claims.
Time uses nonnegative wall time clamped to the actor's monotonic assigned broker time;
rollback cannot increase elapsed idle time. No duplicate refreshes activity.

All command/frame/disk/I/O claims precede reducer expiry admission. The expiry
contains exact epoch, last offset, activity revision and assigned time; replay
never samples a clock or rechecks policy. Committed checkpoint capture excludes
removed rows, while canonical replay applies the same tombstone; earlier native
records cannot resurrect a row across a later checkpoint. Future replication can
commit this same deterministic command with the existing partition authority.

The existing reviewed contract allows an issued PID whose partition state has
intentionally expired to initialize again at any nonnegative sequence. It is not
an unissued PID: global unknown authority still refuses 59, and stale epochs of
retained state refuse 47. Expiry ends historical deduplication intentionally.
## Recovery plan and completed prerequisite

KAS-74/PR40 supplies bounded canonical descriptor retirement and streamed history
readback, removing the inherited global128-group blocker. Recover this preserved
slice on that fetched base, retain KAS-74 fixtures, then qualify more than128
producer allocation/expiry groups through the unchanged canonical paths. No
history-reclamation or storage-format work belongs to KAS-61.

The execution plan is to reconcile inherited tests, inspect lifecycle admission
and custody invariants, add the formerly blocked pressure regression, then run
the selected append, producer reducer/owned, recovery, checkpoint, real Java and
explicit SIGKILL parent scenarios with no-fail-fast. Collect every selected
failure before batch repair. Run formatting, all-target check and Clippy, then
obtain independent final architecture/failure review through the coordinator.

Automatic user-log retention is excluded by KAS-51; no reclamation is added.
Rejected alternatives: a second state store; dropping rows on scan/admission;
client CreateTime as idle clock; volatile tombstones; scanning all rows in one
poll; changing Kafka client defaults; treating expiry as global PID revocation.

## Checks and completion condition

Run formatting, locked all-target kascada check and project Clippy; focused
producer reducer/table, canonical append/checkpoint/roll/recovery and restart
checks with --no-fail-fast. Add independent lifecycle/failure assertions for
bounded scan steps, rollback, activity/expiry exclusion, pressure/drop custody,
real synchronized tombstone, checkpoint and restart retry receipts. Process
restart evidence is not physical power-loss evidence. KAS-24 retains final
unchanged-default Java integrated qualification; this slice must report exactly
which actual client/process cases ran. Completion requires those focused outcomes
and independent architecture/failure review, with any missing checks explicit.
