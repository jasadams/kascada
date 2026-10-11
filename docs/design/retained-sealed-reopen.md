# One retained Sealed file — KAS-39

Base: 2136a62ab085c9532b18b5db088db79ebd0a9b14. Instructions: AGENTS.md,
CLAUDE.md, .claude/team.md, .claude/build-test.md, implementation role,
docs/CODING_STANDARDS.md, goals/architecture/MVP and current planning/evidence map.
Prerequisites: KAS-36/38/67. Contract: segment-inventory-ownership.md § KAS-38;
qualified input: sealed-custody-handoff.md.

Owned files: reconciliation_custody.rs and its targeted tests, disk.rs,
io/directory.rs, io/publication.rs, io/close_tests.rs (test-only gate) and
this note and reconciliation-custody.md (affected contract wording only).
Completion: one exclusively
qualified generation-1 Sealed file closes/reopens under its original Nonserving
custody and sole physical ledger, with exact rooted reads and bounded retirement.
No active writer, cache policy, inventory migration, checkpoint/import redesign,
retention deletion, restart or Serving authorization is introduced.

The existing Entry/backing and preaccepted retirement own physical accounting.
Close moves the ledger into a retained slot in that same Entry; actual close is
observed through the original canonical adapter. Cancellation leaves Closing
resumable, never permits another descriptor. A closed interval retains old identity
and successful close witness. Reopen accepts one read-only rooted candidate,
checks exact metadata/name, qualified header and terminal source bytes, then
consumes the old witness to replace only the descriptor binding. No reservation
or refund touches physical bytes. Retained logical identity is original custody
nonce/key and qualified header; filenames grant no authority. Mutable state stays
on the owner shard; local descriptor incarnations remain distinct from logical
storage identities and future distributed leadership.

OpenPin contains no raw handle accessor or write operation. A borrow excludes
semantic close; canonical accepted read clones exclude close until actual helper
retirement even after receipt cancellation. Pressure before close leaves Open;
pre-entry future pressure leaves Closed. Entered reopen cancellation or failure
quarantines this one object, retains its ledger and routes candidate disposal to
canonical tracked close. This conservative sticky refusal avoids an independently
launched opener and extra lifecycle task. A canceled close can resume its stored
observer; dropped custody uses its already accepted retirement. Owner validation
never repairs fenced authority. Root lock/namespace exclusion protects cooperating
owners, not arbitrary external mutation; exact named checks detect observed damage.

Rejected: a shadow inode ledger, disk refund/re-admission, raw file access, resetting
FileIdentity, filename adoption, whole inventory migration, and a cache manager.
Required evidence: real same-inode bytes/charges/identity; replacement/missing/
hardlink/header/seal refusal; detached IO/Closing/cancellation and pressure;
actual FD/helper/task retirement; both adapter backends; locked check, fmt, Clippy.
This proves a storage seam only, not Kafka compatibility or restart qualification.

The disk/IO boundary accepts only a successful old close witness and a new exact
FileIdentity, checking old binding/root/class and absent growth/publication before
consuming the witness. This lower-level linear operation grants no verification
authority; private custody supplies identity only after rooted immutable-source
verification. An opaque storage verification token in disk was rejected because
it inverted the dependency direction. No raw ledger accessor is exposed.

## Current evidence — 2026-10-11

| Contract | Evidence |
| --- | --- |
| Same physical object, separate descriptor incarnation, one ledger | Three real close/reopen cycles read every independently supplied Java fixture byte, retain exact device/inode/length, replace only FileIdentity, preserve ordinary bytes/object and Log category counters; each successful close returns exactly one FD. |
| Exact rooted immutable-source refusal | Missing source, identical replacement inode, extra hardlink, changed header, changed terminal bytes, changed length and symlink each refuse, quarantine, expose no pin and retain original disk charge. |
| Pins and actual retirement | Semantic OpenPin uses a Rust owner borrow; a prepared read and detached real one-byte/EIO read each block close until actual retirement. The actual close helper is gated under Native pressure; canceled observation and dropped custody retain its FD and charge until release/actual retirement. |
| Cancellation, pressure, fencing | Unpolled close/reopen drop preserves transition state; entered reopen cancellation quarantines and waits for candidate FD retirement. Pin and close/open admission pressure refuse without another incarnation. Fenced authority refuses pins/close/reopen and is never reset. |
| Actual Closing and failure | A preaccepted close observer drains during real Foundation Closing under Native saturation, with no new pin/reopen admission. Actual close followed by injected EIO quarantines and produces supervised failure while retaining physical charge. Both fixtures require every memory pool and dedicated count to be exactly zero after final drain. Existing canonical close tests additionally inject helper panic before/after raw transfer and panicking waiter wake. |
| Final focused backends | All 29 custody tests (including eight retained tests) pass on native; all are also included in the full polling matrix. Canonical native close tests pass 6/6. Earlier unchanged-source native source-replay/read/rooted-publication regressions passed 8/8, 4/4 and 33/33. |
| Final gates | Each individual command exits 0: queued fmt check, locked all-target package check, canonical Clippy, full polling all-target package tests (356 library tests and every other target), native custody, native close. |

Final per-command statuses and full logs are retained outside the worktree at
`/tmp/kas39-final-checks-20261011/results.json` and its six sibling `.log` files.
Every process ran in the foreground to actual exit. Earlier test-only failures
were nonexistent accounting accessor/privacy compile errors (exit 101), then a
premature FD assertion after FileJobs reached zero (exit 101). The final evidence
waits for actual FD retirement with a ten-second deadline and preserves the exact
resource oracle; all repaired targeted and final checks pass. Queue delay from an
unrelated build is not a Kascada build-cost measurement.

No implementation deferrals or required local checks remain. Full native all-target
qualification, Kafka clients, Serving, later-generation lineage, restart authority,
physical power-loss durability, cache policy and whole inventory migration are
outside this one-file seam; no corresponding capability claim is made. Arbitrary
external mutation that preserves all observed binding bytes is outside the
cooperating-owner exclusion contract. The complete original source replay and
qualification establish immutable source semantics; reopen compares the exact
qualified header/terminal bytes rather than introducing another replay engine.

## Reusable lifecycle extraction — KAS-68

The authoritative descriptor/ledger lifecycle now lives in
[retained-object-lifecycle.md](retained-object-lifecycle.md)'s retained-object
primitive. KAS-39 keeps its private original qualification and delegates to that
primitive. The same original preaccepted Entry/backing retirement receives the
retained object on caller drop; other imported cells remain unmigrated. Qualified
source authority, generation-1 Nonserving scope and the behavioral assertions
above are unchanged. KAS-68's current check results are recorded in that note;
the historical KAS-39 logs above are not evidence for the extracted source.
