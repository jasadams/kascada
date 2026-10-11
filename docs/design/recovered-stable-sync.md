# KAS-45: recovered Stable prefix synchronization

Base: `50268b296c459ee115b5123fc5c51bb14902f4b1`. Instructions: `AGENTS.md`,
`CLAUDE.md`, `.claude/agents/feature-implementation-engineer.md`,
`.claude/team.md`, `.claude/build-test.md`, `docs/backlog-fast.md`,
`docs/CODING_STANDARDS.md`, goals/architecture/MVP and the current L2 ledger.
Prerequisites KAS-44 (strict owned replay), KAS-36 (fixed reconciliation custody)
and KAS-37 (rooted helper custody) are Done.

The outcome is an owned NONSERVING `StableRecovery` with locally qualified
recovered D=C. KAS-44's read-only `NonservingReplay` remains available without
durability qualification. Both use the same strict replay kernel, checkpoint
projection, reducer and canonical physical custody. No actor, catalog, epoch,
coordinator, write or Serving capability is granted.

Owned files: `src/storage/recovery.rs`, its existing tests,
`src/storage/reconciliation_custody.rs` (private open-file barrier only),
`src/io/reconciliation.rs`, its existing tests, `src/io.rs` (test-only fixture
reexports), this note and the existing L2.6 recovery evidence map.

Every required source passes strict replay and exact named metadata checks before
its fixed reconciliation helper synchronizes the file, its canonical name and
the supplied root/ancestor chain. Complete persisted-but-unobserved Active groups
are included. Historical sources synchronize before the existing retained-object
close, preserving the five-slot cache bound independently of history length.
State and required checkpoint synchronize at the final boundary. Helpers verify
the rooted path reaches the supplied partition directory and that each exact
regular-file name names the pinned inode. Identity-matched publication witnesses,
post-helper named metadata and current owner validation are mandatory. Only after
all barriers and final authority validation does the owned result expose D=C.

The enclosing future and output backing are paid before allocation/polling. Each
fixed helper funds its whole syscall program, task/completion/helper cells,
descriptor/root pins, ancestor verification descriptors and path backing before
dispatch. There is at most one source descriptor and one fixed helper at a time;
work yields through existing bounded replay/import/close paths. A later admission
refusal can leave earlier sources synchronized, but cannot qualify any recovered
frontier. There is no partial durability result or unbounded batch of permits.

Dropped interest, body/observer/waker panic, admission pressure, IO error or
unobserved outcome returns no `StableRecovery`. Accepted helpers keep actual pins
and root exclusion until physical completion through KAS-36's shared custody;
outer cancellation routes imported physical ledgers through the existing bounded
retirement path. No failed completion or subset of witnesses grants success.
Corrupt/incomplete/pending-roll inputs remain strict refusals; no truncation,
Preparing reconciliation, orphan adoption or namespace mutation is added.

Rejected alternatives: syncing only the checkpoint misses later unknown-reply
groups; trusting successful reads confuses intact bytes with stable-storage
completion; reopening all retained history after replay either needs an extra
Active-adjacent slot or grows descriptors with history. A parallel append/recovery
engine or hand-built witness would bypass existing authority/custody. The chosen
local barrier result keeps stable identity and owner fencing explicit for later
distributed leadership and KAS-50 handoff without implementing either here.

Completion evidence uses real none/LZ4 files, independent native bytes/frontier/
producer expectations and unchanged-image comparisons. Injected EIO covers every
required source/State/CP file/name barrier, root and nested ancestor barriers;
held late barriers exercise drop/pressure; actual helper body panic and existing
worker/waker/dispatch failures verify custody and lack of witnesses. Barrier
traces record arrival before real syscalls, never fabricate successful completion.
Success runs execute actual filesystem synchronization; injected faults are
labelled separately. Fresh owner/root lifetimes reopening the owned fixtures establish
repeat-reopen behavior, not a process-crash, physical power-loss or real-client claim.
KAS-19 reviews remaining recovery contracts; KAS-20 owns integrated qualification.

Final focused checks: `scripts/dev-build cargo test --locked --no-fail-fast
-p kascada --lib storage::recovery::tests` passed 17/17 on polling and native
(`KASCADA_TEST_DRIVER=native`); the same command with
`io::reconciliation::tests` passed 10/10 on each backend, with
`storage::reconciliation_custody::tests` passed 30/30 on polling and with
`storage::source_replay::tests` passed 4/4 on polling. Every command exited 0.
Final queued fmt check, locked all-target `-p kascada` check and project preflight
Clippy `-p kascada` exited 0. All selected scenarios were inventoried on one
revision before repair; none failed. A self-review correction funded the result's
extra durable scalar and the complete selected matrix passed again afterward.
Independent architecture/failure review, PR and current-head CI remain separate
delivery gates; these local results do not claim them.

PR #17's first full polling CI inventory found two existing exact publication
ledger failures (375 passed, two failed). The inline test fixture had enlarged
the shared helper variant by 64 bytes: three standalone plans added 192 bytes,
one session added 320 and two sessions added 640. The repair shares the barrier
fixture and entry gate through the original single optional alias slot; fixture
backing is allocated by qualification setup, not broker preflight. All independent
byte/count/refund assertions remain unchanged. The repaired full polling library
inventory (`cargo test --locked --no-fail-fast -p kascada --lib --
--test-threads=1`, through dev-build) passed 377/377, exit 0. Production layouts
and synchronization semantics are unchanged by this test-only repair.

After repair, focused native recovery passed 17/17 and reconciliation 10/10,
each exit 0. An additional native publication-session inventory passed 18/19
(exit 101): the unchanged source-opcode unwind fixture timed out waiting to
observe a submitted opcode (`session/tests.rs:515`), then its controller
disconnected (`:664`). A focused native repetition failed identically. Its exact
publication ledger tests passed unchanged. No baseline attribution is established,
and this additional native timing failure remains reported rather than repaired
outside KAS-45's scope; full native publication-session qualification is unverified.
