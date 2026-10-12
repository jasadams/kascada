# KAS-48: qualified Active tail truncation

Base `f0dd70f5c84fdeb4412331f860016fe87f46aeb0`. Guidance: `AGENTS.md`,
`CLAUDE.md`, `.claude/team.md`, `.claude/build-test.md`,
`.claude/agents/feature-implementation-engineer.md`, `docs/CODING_STANDARDS.md`,
and canonical `/home/jason/repos/kyomi-private/skills/backlog-fast/SKILL.md`.
KAS-45 supplies strict replay and real rooted shared-helper synchronization;
KAS-44 supplies checkpoint/source qualification and sole imported custody.

Owned files: `src/storage/source_replay.rs`, `src/codec/framing_scan.rs`,
`src/storage/replay_workspace.rs`, `src/storage/recovery.rs`,
`src/storage/reconciliation_custody.rs`, `src/io/reconciliation.rs`,
`src/io/helper_custody.rs`, related
existing tests, this note and the sole L2.6 map in `l2-implementation-plan.md`.

Only synchronized Stable recovery opts into the log-durability design's conditional
crash model: acknowledged complete seals/prefix bytes persist intact; interrupted
unacknowledged appends can leave a short final frame or valid unsealed frames.
Read-only replay and Preparing recovery remain strict. The sole source reader
validates all complete frames through existing framing/native/reducer checks;
only status Active, after matching the exact required checkpoint, can return a
private tail boundary. Short header/payload bytes never qualify a required seal.
Complete invalid frames, impossible headers/ordinals/lengths, CRC/semantic damage,
Sealed tails and missing required boundaries refuse without truncation. There is
no forward search or fallback past a complete corrupt seal.

The checkpoint workspace owns committed values. Only a Collecting group (which
has applied no state changes) can be discarded at qualified EOF; Applying/Failed
states cannot reset. Last qualified seal/header facts supply the retained offset;
complete persisted unknown-reply groups remain adopted and resynchronized.

Canonical reconciliation custody owns the sole descriptor and full disk charge.
Its fixed shared helper precharges the complete path/pin/task/completion program,
verifies root and exact name/inode/observed length, truncates with ftruncate off the
shard, then synchronizes file/name/root/ancestors before witnessing completion.
A returned result requires observed completion, exact shortened named metadata,
and current owner validation. Unknown/error/drop/panic produces no recovery result
and retains all pins/physical charge until actual retirement; retries re-inspect
real bytes. Charged reservation stays conservatively at the imported pre-truncate
extent (existing no-refund contract); successful logical shortening updates only
observed metadata. Fresh reopening imports the actual shortened extent. Adding a
new shrink/refund subsystem is unnecessary for safe reuse and is rejected here.

This preserves stable source identity and sole shard ownership for later distributed
leadership and KAS-50 actor transfer. No actor, Serving, append, Kafka/Arcstream or
power-loss capability is claimed. Ambiguous corruption outside the crash model
requires operator handling; checksum validity is not proof of acknowledgements.

Completion requires independent architecture/failure review, fmt, locked all-target
check and preflight Clippy for kascada, focused source/recovery/helper tests on both
Native and Polling, real none/LZ4 partial/unsealed tails, repeated reopen/readback,
complete and required-prefix corruption refusal, and injected truncate/sync failure,
pressure/cancellation custody. Evidence must label actual syscalls, fault injection
and process-crash scope separately. No scope expansion or unrelated repair.

The first inventory found shared publication-ledger regressions because adding
truncate operands to six reconciliation Actions enlarged the shared HelperJob.
The repair preserves Action/Body and the existing largest helper variant exactly.
`src/io/helper_custody.rs` dispatches a small truncation-only variant through the
same worker/control/completion. Only truncation precharges and fallibly allocates
one immutable ReconciliationBody cell, before execute; its extra backing remains
owned through physical helper retirement. Existing independent ledger assertions
remain unchanged. Expected helper panic evidence uses the existing IO harness
which requires the actual Foundation failure, rather than a success-only recovery
fixture. No quota inflation or new helper/custody engine is introduced.


## Local completion evidence

Final focused inventory passed 90/90 on each driver: recovery 22, source 8,
reconciliation helper 12, custody 30, workspace 10, framing 6 and the two independent
exact publication-session ledger tests. Polling recovery used
`scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib
storage::recovery::tests -- --test-threads=1` (exit 0). Remaining scenarios reused
that verified current executable directly, with each named filter and
`--test-threads=1`; `KASCADA_TEST_DRIVER=polling` and `native` selected backends,
and every process exited 0. Filters were `storage::source_replay`,
`io::reconciliation::tests`, `storage::reconciliation_custody::tests`,
`storage::replay_workspace::tests`, `codec::framing_scan::tests`,
`concrete_preflight_ledger_compares_same_three_physical_plans`,
`two_partition_preflights_keep_work_counts_independent_and_refund_exactly`, and
`storage::recovery::tests` for native. Artifact:
`target/debug/deps/kascada-527d4ad79d879b09`, SHA256
`4460924b0ee5e2622e176bb16a697ff09aecbe878a4768f8ff28b430ca6bb40d`.

`dev-build cargo fmt --all -- --check`, locked all-target `-p kascada` check and
`preflight-clippy.sh -p kascada` exited 0. All commands ran in foreground and
completed. Tests execute actual rooted truncate/sync syscalls on supplied-authority
real-file fixtures; 14 none/LZ4 cut positions and two fresh owner lifetimes verify
exact bytes/frontiers/producer retries, including retained unknown-reply complete
groups. Injected errors before truncate, after truncate/before file sync, at file
sync and at name sync return no recovery result; fresh reopen re-inspects actual
unknown outcomes. Held post-truncate cancellation/pressure retain full physical
credits and live pins until actual retirement. The separate IO expected-failure
harness observes a real helper-body panic after truncation, no completion witness,
Foundation failure and physical close/join. One-cell preflight pressure and changed
length refuse before mutation. Success tests distinguish the conservative original
byte charge from shortened observed bytes and exact fresh-reopen import.

Failure history: initial all-target check/Clippy exited 101 due to a removed
parent test import and unused mut. The next test-addition compile inventory
exited 101 for Vec/reference comparison, captured Fn Vec and unused ctx; these were
repaired before executable inventory. Initial runtime recovery was 21/22 on each
backend (exit101): the intended helper panic reached a success-only Foundation
harness. Moving that scenario to the existing expected-failure IO harness preserved
failure/custody assertions. Shared-helper enlargement failed both exact ledger tests
on both backends (exit101; +432 standalone bytes, +1440 two-session bytes); the
separately funded one-cell variant repaired the regression without weakening any
assertion. Other initial tests passed, except native workspace was 8/9 (exit101):
`accepted_workspace_group_and_apply_need_no_fresh_memory_admission` observed
Native pool 67107656 bytes/250 items against 67108864/256 expected. Its isolated
same-artifact rerun passed 1/1 and final inventory passed 10/10. Cause and baseline
attribution remain unestablished; a passing retry does not explain this transient
pool-snapshot failure. No unrelated implementation was changed to conceal it.

Independent final architecture/failure review and hosted current-head CI remain
coordinator delivery gates. No deferrals or new foundational subsystem; KAS-49/50
retain their already-approved boundaries. This does not prove actual process-crash
or physical power-loss durability, production catalog authority, Serving, Kafka
compatibility or Arcstream acceptance.
