# KAS-47: exact existing Preparing successor

Base: `a4661d623eeeb2bf241b482ed3a88d653f6da8f6` (fetched origin/main).
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
canonical backlog-fast and the goals/architecture/MVP/durability/codec contracts.

Owned files: src/storage/recovery.rs, src/storage/recovery/roll_resume.rs and
its focused tests, src/storage/reconciliation_custody.rs (linear file take only),
this design and the existing KAS-19 map in docs/design/l2-implementation-plan.md.
Prerequisites: KAS-44/45/46 strict source replay, real barriers, exact intent CPU
reconstruction and remaining publication session.

The sole shard owner imports the inventory-named Preparing inode with its measured
physical Log lease. A filename supplies selection only. Full predecessor replay
and regenerated whole-intent equality remain mandatory. Exact file length160 and
all canonical CPU-produced header bytes must match, including identity, recorded
generation/base/predecessor and terminal seal epoch. Any conflict or
nonempty successor refuses without replacing or adopting it as Active.

Reuse the shared pending-roll pipeline and ExistingHeader one-stage session. Fund
the complete remaining publication and physical destination before mutation;
resynchronize the imported header file, canonical name and ancestors before
publishing Active. Transfer the same FileCore/PhysicalDisk pair linearly into the
result. Cancellation/unknown publication fences mutation and retains attempted
custody; no inferred abort, high-water rollback or alternate serializer exists.
This remains below Serving and local shard custody remains separate from future
catalog/distributed authority. Tail repair, artifact cleanup and actor handoff
remain KAS-48/49/50; integrated qualification remains KAS-20.

Reject duplicating the absent path, reopening an independently charged second
inode, accepting decoded fields while ignoring reserved/content bytes, or using
filename/high-water as authority. Completion requires real-file exact success,
refusal, preflight pressure, dropped-interest and unknown outcomes, actual
interrupted process images, independent inventory/frontier/complete-byte oracles,
selected Rust gates and independent final architecture/failure review. Process
kill is kernel-page-cache evidence, not physical power-loss or Kafka compatibility.

## Focused evidence

Final executable checks ran with Polling against the recorded base plus this diff.
Artifact: `target/debug/deps/kascada-527d4ad79d879b09`, SHA256
`3c688d0d9e3b4b42dfffa3e981e6cb96ee863a6a222e8fde3df9c53b279d9525`.

| Command | Exit / result |
| --- | --- |
| `scripts/dev-build cargo fmt --all -- --check` | 0 |
| `scripts/dev-build cargo check --locked --all-targets -p kascada` | 0 |
| `scripts/preflight-clippy.sh -p kascada` | 0 |
| `scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib storage::recovery -- --test-threads=1` | 0; 35 passed |
| Current artifact `cpu::roll::tests --test-threads=1` | 0; 7 passed |
| Current artifact `storage::preparation --test-threads=1` | 0; 15 passed |
| Current artifact `storage::append::roll --test-threads=1` | 0; 10 passed |
| Current artifact `io::publication::session::remaining_tests --test-threads=1` | 0; 9 passed |

The 76 selected test entries include four guarded subprocess entrypoint no-op
runs; those entries alone are not crash evidence. The recovery suite actually
kills seven processes: four unchanged absent-session boundaries, two new existing
final-state FileSync/Rename boundaries, and one new absent-header Rename boundary
followed by successful exact existing-header resume in a fresh process lifetime.
The latter proves the actual interrupted writer image resumes the same recorded
operation/generation/base/frontier, without allocating another generation.
Process kill retains page cache; no physical power-loss evidence is claimed.

None/LZ4 success uses independent complete State TLV/revision/inventory rewriting,
checks unchanged generation high-water/checkpoint and recovered producer/frontier,
and confirms the existing successor inode is preserved. Nine header/content
conflicts refuse unchanged, including codec-valid foreign identity/generation/
base/predecessor/epoch, nonempty/short content and corrupted bytes. Real header
File/Name syscall traces plus injected failures prove Active cannot publish when
those barriers fail. All ancestor barriers use the already-qualified canonical
reconciliation helper; the unchanged nested-ancestor recovery regression passes.
Two full preflight pressure modes leave both exact header and intent unchanged.

Dropping interest at an admitted final-state FileSync or Rename stage drains that
stage through actual retirement and fences the owner. It may persist Active;
independent complete Active bytes verify the unchanged burned generation,
checkpoint, inventory and frontier. This is an unknown outcome, never a returned
success or inferred abort. A post-rename directory-sync failure similarly leaves
possible Active with no success. Attempted old/new physical custody remains
charged; dropped-interest checks observe eight physical objects before shutdown.

Initial same-revision inventories were completed before batch repairs. Revision1:
fmt exit1; check/Clippy/recovery compile each exit101 on a test-only nonexistent
StorageIdentity field, preventing an executable artifact and blocking the four
binary regressions. Corrected the identity field and formatting. Revision2 artifact
SHA256 `1e3ddc0360a7e0195fd5439e60b3f8c41bcc0d6b173bbb4714d69c142812b780`:
fmt/check0; recovery31 passed/2 failed (copied absent-stage cancellation oracle
incorrectly expected intent after an admitted final stage; one conflict fixture
violated codec semantics before writing); Clippy101 (single-element test loop).
CPU7/preparation15/live-roll10/remaining9 independently passed on that same artifact.
Repairs use the correct documented admitted-stage drain contract with a complete
independent Active oracle, construct codec-valid conflicting base/predecessor
pairs, and remove the redundant loop. Added header barrier and actual interrupted
header-to-existing-resume evidence, then all selected checks above passed.
No unrelated failures, new deferrals or missing selected focused checks remain.
Production catalog/Serving, tails, artifacts, actor handoff and integrated
Native/Polling/constrained qualification remain KAS-48–50/KAS-20 boundaries.
