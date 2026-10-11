# Qualified single Sealed custody — KAS-67

KAS-39 prerequisite, preceding KAS-44 full recovery composition. Owned files:
source_replay.rs, reconciliation_custody.rs, their focused tests, and the narrow
FileHandle/LeasedArc uniqueness observation. No close/reopen or Serving path.

One owning qualification operation consumes the existing fresh Nonserving
ReconciliationCustody, including its exact owner/root, fixed backing and already
accepted retirement task. Before acceptance, validation/funding/alias refusal
returns the original custody unchanged. After acceptance no file accessor escapes;
canonical SourceReplay supplies the only framing/semantic verifier. Its successful
Sealed EOF facts retain exact incarnation, initial and terminal metadata, actual
160-byte header and terminal, compared against the qualified original named state
and its inventory row. The first trial supports generation 1 with an independently
initialized empty replay workspace; later-generation lineage refuses rather than
using checkpoint scalars as a replay seed. KAS-44 composes full lineage later.

The owner-local unique FileCore observation precedes any replay submission. Rust
borrows prevent moving custody with a live semantic source borrow. Accepted IO and
retained handles own FileCore references, including after receipt cancellation;
they prevent acceptance until actual retirement. Import custody exposes no mutable
ledger or writer/growth/publication path, and acceptance additionally checks exact
Log extent and no pending category publication. No new object/extent ledger exists.
The owning operation excludes subsequent aliases/writes; a detached EOF token
followed by a later uniqueness check was rejected because an intervening same-size
write could invalidate qualification without changing metadata.

All new control/future layouts require byte admission before work. Cancellation
makes the accepted operation sticky failed and retains custody; drop delivers the
same backing/owner/root to its original tracked retirement. Unknown accepted IO
keeps its descriptor/root pin until actual completion, independently of caller
interest. Success moves the complete existing custody into an opaque one-file
wrapper; it exposes no raw handle, new authority or whole-inventory migration.
The original retirement remains sole disposal owner. Logical identity/root/source
binding fits future distribution; volatile FileCore identity is never persisted.

Required evidence: real fixture bytes/state independently unchanged, exact identity
and category/object charges preserved, wrong named state/row/incarnation/generation
and Active/Preparing/unqualified refusal; alias and accepted-IO/cancellation/pressure
boundaries; focused existing replay/import regressions and locked check/fmt/Clippy.
Supported-backend evidence and any missing checks are recorded with final results.

The implementation also observes pending owned-growth lifetimes through the
existing incarnation CloseControl: one checked RAII count per existing claim,
including following claims, refunded reservation and merge refusal. Successful
merge retires that observation after installing extent/version; the count grants
no IO/disk authority and never changes ledger charging. The selected source and
state descriptors and the canonical directory must have unique owner-local
FileCore references before acceptance. Root-lock/namespace exclusion remains a
cooperating-owner contract, not protection against arbitrary external processes.
The existing helper now provides named-file metadata by reusing the canonical
no-follow name/inode verifier without reopening. State/name bindings are checked
inside private custody and again at the terminal boundary.

KAS-39 consumes SealedCustody as an owned opaque input and adds its close state
transition inside this custody module, where the existing backing and retirement
remain accessible. There is deliberately no raw-handle/ledger-parts accessor that
would reopen a stale-proof interval; importer and checkpoint formats need no
redesign. Only the selected file is qualified or eligible for that future close;
other imported cells keep exactly their original ownership and disposal paths.

## Current evidence — 2026-10-08

| Contract | Evidence |
| --- | --- |
| Exact file/ledger/backing identity and unchanged charges | `sealed_owning_qualification_preserves_exact_identity_bytes_and_charges`: real Java fixture, exact FileIdentity/backing pointer/header/metadata, category/object/extent counters; independent Python state/header oracle and host byte equality. |
| Actual named state/source and preaccept refusal | Actual Active/Preparing files and named-terminal mismatch; wrong custody key/state FileCore, retained handle/directory alias, fenced owner and allocation pressure preserve original custody. Same-length stale source/state writes and same-byte replacement inode produce no token. Root/owner binding remains enforced by original custody and canonical source/name validators. Successful qualification followed by owner fencing refuses at synchronous finish, retaining the original qualification, identity and charges. |
| Outstanding uses/obligations | Preaccepted and detached real reads block acceptance until actual retirement; pending/following growth claims block transfer. Guard tests cover failed reserve, failed merge, successful merge, following claims and drop. |
| Cancellation and bounded control admission | Unpolled drop and future-frame pressure remain reversible. Entered cancellation is sticky, cannot finish, preserves physical counters and drains actual FileJobs to zero. Fixed CPU turns are followed by a deadline-bounded actual-completion wait; helper latency is not inferred from executor turn count. |
| Unknown outcome precision | Existing scripted path performs an actual first-byte read then EIO; unknown failed-op progress and dropped interest retain canonical pins until actual completion. A lost/panicking metadata helper inside this new owning operation has **not** been injected. Existing canonical blocked-metadata/drop/Closing/fence/pressure/join regressions pass. |
| Focused matrix | On both `KASCADA_TEST_DRIVER=polling` and `native`: `storage::reconciliation_custody::tests` 21/21, `storage::source_replay` 8/8 (both codecs and repaired semantic damage), `disk::owned_growth_tests` 9/9 and `shared::tests` 3/3. All eight invocations exit 0. |
| Local gates | `cargo fmt --all -- --check`, `cargo check --locked --all-targets -p kascada`, `scripts/preflight-clippy.sh -p kascada` and `git diff --check` exit 0 through the worktree build queue. |

The final finite foreground batch and the review repair batch exited 0. The repair
batch reran all 21 custody tests on both backends and all local gates after adding
current owner/snapshot revalidation at finish. Earlier failures were one test-only
partial move (corrected) and two premature zero-FileJobs assertions after a fixed
128 executor turns; the final matrix retains the zero oracle and waits for actual
completion with a ten-second deadline. Queue delay from unrelated builds is not
Kascada build cost. This evidence proves the one-file prerequisite, not descriptor
eviction, arbitrary later-generation lineage, complete recovery or Serving.

PR CI exposed two exact-layout baselines and one premature inventory-retirement
assertion. The existing in-place CloseControl gains exactly eight bytes for the
AtomicU64 observation (independently checked against the original field layout):
three candidate controls add 24 bytes per publication preflight and 48 across two
partitions. Item/work counts and exact refunds stay unchanged. The inventory test
now waits up to ten seconds for actual helper retirement and the original exact
pool baseline instead of assuming 128 executor turns retire another thread; its
pressure and alias-bank assertions are unchanged. The CI repair foreground batch
exited 0: full polling `cargo test --locked --all-targets` (347 library tests plus
all other targets), native publication-session tests (19/19), native inventory
retirement regression (1/1), formatting, locked all-target check and clippy.

A second CI timeout exposed a contaminated initial inventory-test baseline, not
failure to refund the final inventory. Local diagnostic reproduction measured
349921 bytes/34 items after actual retirement against an initial 623801 bytes/46
items; helpers and FileJobs were both zero. Completed supervisor task frames had
not been joined when the baseline was captured. Startup now reaps until helpers
and FileJobs are zero and exactly the one prelaunched RootLifetime task remains
pending while the root is live. Both startup and final waits retain their original
ten-second bound; final pool equality remains exact, with owner/accounting states
included in timeout diagnostics. The final foreground batch passed three complete
polling all-target matrices, the native inventory regression, formatting, locked
all-target check and clippy. An earlier diagnostic matrix also exposed one
unrelated replay-workspace saturation assertion (67107656 bytes/250 items versus
67108864/256); no unrelated implementation was changed, and it did not recur in
the final three matrices.
