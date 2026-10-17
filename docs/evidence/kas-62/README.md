# KAS-62 integrated coordinator command acceptance

Base: `128664beaabe01d40a3816589f9876f726adfdca`, freshly fetched `origin/main`,
2026-10-18. [Original ticket](https://trakkt.app/issues/KAS-62); approved split:
KAS-77 foundation, KAS-78 charged owner/commit, KAS-79 genesis recovery. This is
the current integrated map; child maps retain their historical results and limits.

## Scope and completion condition

Recorded before edits: owned files are `docs/evidence/kas-62/{README.md,verify.py,inherited-evidence-audit.json}`
and the KAS-62 status link in `docs/planning.md`. Prerequisites are merged KAS-12,
KAS-23 and KAS-77–79. Read instructions: `AGENTS.md`, `CLAUDE.md`,
`.claude/agents/feature-implementation-engineer.md`, `.claude/{team,build-test}.md`,
`docs/{backlog-fast,CODING_STANDARDS,goals,architecture,mvp,planning}.md`, current
`docs/evidence/l2/remaining-work-{plan,tracker}.json`, child designs/maps and the
current full KAS-62 issue/comments. Current user policy retires the ticket's old
signature requirement; independent written review remains required.

Outcome: reconcile all four original criteria against actual source assertions,
independent oracle and unchanged final integrated artifacts. No production fixes,
new subsystem or acceptance waiver. Refusals must preserve committed state or keep
recovery offline; accepted unknown outcomes cannot become speculative success.
Missing evidence would block acceptance. Focused checks are source equality,
artifact/log inventory verification, documentation links and staged whitespace.
Completion means every original criterion has scoped evidence, unknowns remain
explicit, and independent final review plus delivery CI pass.

## Original acceptance map

| Original criterion | Decisive evidence and owner | Assessment / boundary |
| --- | --- | --- |
| Independently decoded atomic eligible offset vectors, generation floors, operation IDs and fences reproduce exact committed live state after restart | [KAS-77](../kas-77/README.md) frozen six-command reducer and independent envelope; [KAS-78](../kas-78/README.md) `coordinator_canonical_later_entry_refusal_is_atomic_and_fence_receipt_is_exact` checks a valid first / invalid later entry leaves version and append frontier zero; [KAS-79](../kas-79/README.md) actual SIGKILL/reopen test and independent disk oracle | Met for canonical internal genesis recovery. The oracle decodes 141 actual commands, native/frame/rolling CRCs and seal membership before applying independent `CoordinatorModel`; compares all 12 normalized live/recovered rows, including masked offsets and exact fence receipt coordinates. History exceeds 128 recent descriptors. |
| Wrong identity, duplicate/reordered/lost replies, impossible structures and unsupported required versions cannot publish speculative coordinator state | KAS-78 delayed-sync/lost-interest/pending-version/query test; duplicate/reordered actual completion and source/operation/frame substitution tests; failed/delayed write/sync and pre-membership cancellation. KAS-79 unsupported/malformed/impossible required history, wrong-bucket authority, CRC fault and unsealed-tail tests | Met in internal actor/recovery scenarios. Complete invalid history returns no Serving owner; valid incomplete tail is discarded. Duplicate/reordered completions are test mutations of actual private completion custody, not network proxy tests. Lost reply ends interest; it cannot undo committed membership. |
| Bound command bytes/reducer work/queues and preserve supplied authority versus production catalog distinctions | [Charged owner design](../../design/kas-78-coordinator-owner.md), maximal shared-prefix groups, largest admitted offsets, lifecycle/expiry/refund and query-pin saturation tests; [recovery design](../../design/kas-79-coordinator-recovery.md), 32-proof/cancellation/pressure/scope tests; catalog role-consumption and role-credit-pressure regressions | Met for bounded engine scope. Native command including envelope <=1 MiB; max 65,536 reductions; owner work <=64 operations/192 conservative reference edges/131,072 bytes per turn; mailbox 32 cells; root custody 36 cells. Recovery retains <=32 paid source proofs per sealed group and shares one accepted operation while charging every proof's bytes. Actual capacity may refuse earlier (41,984-offset fixture); logical maxima are not guaranteed simultaneously admissible. |
| SQLite remains catalog only; no alternate offsets/group event log, distributed coordinator transport or transactions | Static audit of [catalog schema](../../../src/catalog/sql.rs), [sole owner](../../../src/coordinator/owner.rs), [canonical append](../../../src/storage/append.rs), [source replay](../../../src/storage/source_replay.rs) and independent disk reader | Met. SQL tables are authority/topics/partitions/operations/prepared; retention configuration is catalog policy, not an offsets journal. Immutable owner roots derive from native canonical command batches and seals through the same reducer. No separate group journal or transaction/transport subsystem is introduced. |

The matrix references exact test identifiers in
[canonical tests](../../../src/storage/append/coordinator_tests.rs) and
[recovery tests](../../../src/storage/append/coordinator_recovery_tests.rs).
The independent [disk oracle](../../../tools/coordinator_recovery_oracle.py)
imports the Python model, not Rust codecs or a Rust-generated state expectation.
Its host-reframed 32-command group is separate evidence from the actual live
141-command process-crash scenario; it is not a live 32-frame commit claim.

## Provenance and selected verification

KAS-79 PR [#45](https://github.com/jasadams/kascada/pull/45) merged as this base.
Its reviewed head was `345284a21288c8af95ed1f5080db2c82937c5ee7`.
All 560 tracked source/test/tool/vendor/Cargo inputs are byte-identical between
that head and this base, with no current changes to those inputs. Consequently
the final KAS-79 integrated executable inventories qualify this documentation-only
acceptance boundary; no additional runtime scenario or broad rebuild is needed.

Inherited final source fingerprint:
`489e4be4851cac2d1b3006338848d94f4c6bffd32d5e041adc284a1a58aefc51`.
Library executable `/tmp/kascada-kas79-target/debug/deps/kascada-07c43374dd3a3027`,
SHA256 `25f08e2646a42df6ea2b67871e18d5a6780abdee2f2f6a59bf8d70352eb75719`.
The audit uses a separately documented hash encoding rather than assuming the
child source fingerprint's encoding; exact Git source equality binds reuse.

`python3 docs/evidence/kas-62/verify.py` exited 0. Its
[captured audit](inherited-evidence-audit.json) verifies all 29 executable hashes
in each inherited inventory against currently retained artifacts, every summary
against its checked-in log, and all exits/counts. It runs no test executables.
Both [Native](../kas-79/native-final-artifact-inventory.json) and
[Polling repeat](../kas-79/polling-repeat-artifact-inventory.json) record
756 passed, zero failed, four explicitly annotated child entrypoints ignored.
Active parent scenarios invoke the relevant subprocesses. These are verified
direct executable inventories, not successful Cargo invocations. Final child fmt,
locked all-target check and project Clippy exited 0, recorded in the
[final manifest](../kas-79/final-matrix.json). Relevant canonical, catalog,
codec/replay and resource tests occur in these final same-source inventories;
earlier child-only runs are supporting history, not substitutes.

## Limits, unknowns and downstream acceptance

The actual SIGKILL is signal 9 against a running canonical child after committed
commands, followed by a fresh owner/runtime over the same files. It uses supplied
durable fixture authority retaining its original boot scalar. It does **not** prove
catalog-backed coordinator restart, Kafka coordinator client compatibility or
physical power loss. Production catalog attestation/consumption and fixture role
issuance remain distinct. KAS-62 explicitly requires preserving that distinction;
it does not claim these later integration capabilities.

Injected short/interrupted writes and post-write EIO sync failures exercise real
canonical I/O hooks; private provenance substitutions and host-rebuilt valid-CRC
semantic faults are injected evidence. None is physical media-failure testing.

The original full Polling Cargo run exited 101: 755 passed, one failed, four ignored.
Its existing Java producer lost-reply scenario timed out waiting for actual age roll
before checkpoint/kill/recovery. Cause remains **UNKNOWN**, unreproduced; isolated
and complete unchanged Polling repeats passed. Native Cargo was refused before
Cargo by the shared disk guard. Later inventories and CI do not erase either
observation or establish a fixed cause. All coordinator acceptance scenarios passed
in both final complete executable inventories.

KAS-63 retains complete snapshots and durable replacement anchors; live coordinator
checkpoint/roll and non-genesis recovery remain refused until then. KAS-64 retains
coordinator protocol routing and real assigned-consumer commit/fetch/restart.
KAS-25 retains its final lifecycle qualification. No API advertisement, transaction,
physical-power-loss or complete MVP claim follows from this map. No new deferrals
or scope-expansion tickets are created. Within these explicit boundaries all four
original KAS-62 criteria have evidence; final independent review and delivery gates
remain the coordinator's responsibility.
