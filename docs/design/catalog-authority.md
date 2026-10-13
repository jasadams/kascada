# KAS-53 bounded catalog authority

Base: a82b923c0915bfa12e265ae7ef60c19e7420bdf2 (fetched origin/main).
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
docs/backlog-fast.md, docs/CODING_STANDARDS.md and implementation role.
Prerequisites KAS-20 and KAS-42 are complete. Contracts: goals, architecture, MVP,
ownership-metadata, creation-authority, log-durability and MVP design review.

One dedicated SQL worker owns a bundled SQLite connection. The configured metadata
actor submits immutable commands; synchronous SQL never executes on a shard.
The worker retains the canonical RootLease, not an independent directory lock.
The worker resolves the canonical pathname from the held directory descriptor,
checks directory device/inode, opens SQLite NOFOLLOW, then checks database inode.
Main/journal files must be regular, single-link, on the root device. Namespace
identity is rechecked before commands and publication. Stock SQLite pathname VFS
is not fd-relative race immunity: the supported local root namespace must remain
stable; external rename/deletion/link replacement refuses/fences observed authority. Explicit fresh
format is separate from no-CREATE existing recovery; unknown authority fails closed.

Schema v1 owns identity, Bootstrapping state, durable boot/revision, coordinator
bucket layout, complete Preparing topic definitions, partition creation intents,
prepared receipts and producer allocation high-water. No deletion, Serving,
protocol activation, event/offset log or replicated-controller implementation.
Explicit IDs/operation IDs/time and expected revision/incarnation accompany changes.
An exact committed operation can be recovered; different contents under its ID,
stale revision or foreign identity cannot mutate authority. Assigned topic IDs and
initial generation reservations remain burned in retained committed intents.
SQLite transaction failure fences this session; recovery reads durable truth instead
of guessing whether a failed commit reached storage. Lost receipt interest does not
cancel accepted work or release the root.

Resource admission precedes SQL and includes command/result and publication bytes.
Configuration bounds queued commands, retained result/views, topics, partitions,
operations and lifecycle intents. SQLite uses DELETE/EXTRA readback, bounded cache,
no mmap, finite busy timeout and page limit reserving room for rollback journal.
Actual filesystems must honor SQLite fsync and directory sync; process-crash tests
are not physical power-loss qualification. Fresh format synchronizes root and its
ancestor chain after durable identity transaction. Future replication can apply the
same explicit deterministic commands; local SQL commit is not consensus.

The canonical CreationGrant receives only an opaque catalog commit/recovery receipt,
exact intent and current root/runtime binding. No alternative preparer or side log
is introduced. KAS-54 owns activation/storage bootstrap and Serving barriers.

Owned paths: src/catalog/, src/lib.rs module registration, Cargo.toml/Cargo.lock,
src/storage/creation.rs narrow issuer, focused catalog tests and this note plus
one docs/evidence/kas-53 map. Completion requires independent architecture/failure
review, actual SQLite settings/build evidence, real transactions/reopen/process kill,
wrong/stale identity, failure/lost-response, pressure and root-retirement cases;
format/check/Clippy and selected tests must exit zero. Broker/client/power-loss
qualification remains outside this standalone catalog claim.

Rejected: synchronous shard SQL, separate root locks, filename authority, volatile
success witnesses, a second creation writer and unbounded histories/views.

Actual resource policy: 4 MiB process-wide SQLite hard allocator limit is set once,
read back and conflicting configurations refused. All connections share this total;
each worker conservatively funds the cap. The bundled default allocator and positive
sqlite3_memory_used accounting are qualified; cache_size alone is not a heap bound.
A 512 KiB SQL thread stack, bounded command envelopes, complete result/publication
reservations and global catalog command/view permits are charged before dispatch.
The canonical shared PhysicalDisk ledger reserves the entire 32 MiB catalog budget
before SQL open: 16 MiB main-file allowance and 16 MiB rollback allowance. Main pages
are capped at 4080 x 4096, leaving 64 KiB safety. No refund is invented on close.
A tracked asynchronous supervisor joins the worker through the existing bounded
file-helper pool, holding root and disk reservations through actual join. The root
catalog claim is permanent for its lease lifetime: restarting needs a fresh runtime.

Views expose immutable getters/slices. Creation receipts are invalid while any
accepted mutation is pending and after boot/revision/owner/root changes or close.
Prepared receipts persist exact identity, operation, root, epochs and five hashes;
KAS-54 owns their canonical lifecycle/epoch activation integration, bootstrap and
Serving. This ticket issues Preparing authority only.

Two local Clippy allowances preserve bounded by-value ownership: Command's
large_enum_variant keeps fixed PreparedStorage evidence in the admitted envelope
(size_of envelope is charged); CreationGrant::from_catalog's result_large_err
returns the already charged opaque receipt on refusal without a new allocation.
They follow the existing owned-permit refusal pattern, not blanket lint suppression.

Prepared counts are observations only, never readiness authority. KAS-54 must
consume exact persisted receipts through the owning catalog checked transaction
when implementing lifecycle activation; no current API infers activation from counts.

Final review hardening reconciles retained issued producer intervals with the durable
high-water on every reopen. Any gap, overlap or lowered high-water fails closed.
MVP topic retention must remain retention_ms=-1 and retention_bytes=None; finite
retention is unsupported and refused before mutation and on persisted recovery.
Grant issuance validates the canonical owner scope (including route fencing),
not only owner token fields. Refusals preserve the charged committed receipt.

Integrated qualification uses the resource-isolated Rust test harness configuration
--test-threads=1, retaining assertions and internal concurrency/process crash work.
The unchanged default-parallel harness produced intermittent noncatalog failures;
their diagnosis remains unresolved and is a delivery evidence limitation. The
controlled passing matrix is not evidence of baseline cause for those failures.
