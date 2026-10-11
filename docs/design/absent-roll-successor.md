# KAS-46: exact absent Preparing successor

Base: `0b474802e3936e206d027e0420c02a92d4bc855d` (fetched origin/main).
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
canonical backlog-fast skill and goals/architecture/MVP/durability/L2 contracts.

Owned surface: src/storage/recovery.rs and its private roll-resume module/tests,
src/cpu/roll.rs, minimal reconciliation custody integration, this design and the
existing recovery evidence map in docs/design/l2-implementation-plan.md.
Prerequisites: KAS-44 strict snapshot/source/reducer replay; KAS-45 real stable
barriers and fixed remaining-session physical programs; live canonical roll CPU
encoder and publication session. No catalog, actor handoff or Serving activation.

The sole shard owner must qualify the named intent, exact checkpoint and every
required Sealed predecessor before it can prepare a successor. Only a final
inventory Preparing row may be absent; an inventory Active row always requires
its file. Generation/high-water, pending UUID, base and predecessor are copied
from the intent, never newly allocated. The qualified last predecessor seal supplies the successor
header epoch; current supplied authority must authorize at least that epoch. Full remaining header/Active publication resource admission precedes
mutation. Unknown publication outcomes retain the durable intent/high-water and
physical accounting; dropping interest stops subsequent stages while an admitted
stage drains. Recovery never claims that a missing reply proves no publication.

Reuse the live bounded CPU roll encoder by reconstructing its pre-intent inventory;
require its regenerated intent hash to equal the independently qualified named
snapshot before issuing the closed MissingHeader session. This preserves one
serializer and publication path. Reject a separate recovery serializer, direct
filesystem writes and an unconditional empty-file fallback. Strict replay remains
read-only; the new resume result remains below actor/Serving authority.

Focused checks: real-file none/LZ4 byte/state identity oracles, required-file and
intent refusal, disk/helper pressure before mutation, lost interest and publication
unknown outcomes, actual process boundaries. Run fmt, all-target kascada check,
preflight Clippy and focused recovery/preparation/roll regressions with no-fail-fast.
Completion requires exact header then Active state through canonical session,
reviewed failure custody and passing selected checks. KAS-47 existing successor,
KAS-48 tails, KAS-49 artifacts, KAS-50 handoff and KAS-20 integrated qualification
remain separate; no physical power-loss or Kafka compatibility claim.

The result owns the qualified intent replay and newly published successor/final
State FileCore/PhysicalDisk pairs. The displaced intent is retired only after the
actual namespace and last-FD-close witnesses. It deliberately keeps intent bytes
as provenance; this is not a StableRecovery or reconstructed actor. Errors and
cancellation after session start fence the owner and conservatively retain charged
attempted artifacts. Unstarted physical plans refund normally. Final Active may
be durable even when the caller receives an error; the next fresh process must
inspect named State rather than interpret that error as an abort.

Preparing admission requires the recorded triad, exact high-water/new generation,
checkpoint/source membership and replayed terminal C. The CPU reconstructs the
same entire intent and checks its independently qualified SHA before completion;
resume does not accept the reconstructed pre-intent hash or inventory digest as
authority. Those internal pre-intent declarations are unused for resume validation.
The sole persisted-intent hash binds all rows and every State field. The successor
epoch is the verified terminal seal epoch, even under newer supplied authority.

A pre-rename process kill may leave its exact operation temporary. This slice
refuses that conflict rather than overwriting/adopting/deleting it. KAS-49 owns
artifact classification/accounting; KAS-47 owns canonical existing successors.
These prerequisites remain explicit when repeat reconciliation is blocked by an
artifact. None of these outcomes lowers high-water or creates a missing Active.

## Final focused evidence

All executable checks below passed on the final executable source. The driver was
Polling; integrated Native/Polling/constrained qualification belongs to KAS-20.
The test executable is `target/debug/deps/kascada-527d4ad79d879b09`, SHA256
`e51014d1fd1abf5a9cd3b72a98a9c3982057cccb10b5b0cd5702f29b6f81590a`.
The fetched base is recorded above; the final staged diff identifies this source.

| Check | Exit / result |
| --- | --- |
| `scripts/dev-build cargo fmt --all -- --check` | 0 |
| `scripts/dev-build cargo check --locked --all-targets -p kascada` | 0 |
| `scripts/preflight-clippy.sh -p kascada` | 0 |
| `scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib storage::recovery -- --test-threads=1` | 0; 26 passed, 0 failed |
| Current executable `cpu::roll::tests --test-threads=1` | 0; 7 passed |
| Current executable `storage::preparation --test-threads=1` | 0; 15 passed |
| Current executable `storage::append::roll --test-threads=1` | 0; 10 passed |
| Current executable `io::publication::session::remaining_tests --test-threads=1` | 0; 9 passed |

The 67 selected tests include the subprocess entry points' guarded no-op runs;
those runs alone are not crash evidence. The new actual SIGKILL test kills four
separate processes at header/Active FileSync/Rename boundaries and inspects named
State, high-water and Preparing intent independently after each kill. It reopens
under a fresh root/authority lifetime, safely refusing remaining operation
artifacts/existing Preparing headers and qualifying persisted Active. Process kill
retains kernel page cache and is not physical power-loss evidence.

The absent-successor success test uses both real-file none/LZ4 fixtures, compares
complete Active State bytes against an independent TLV rewrite, decodes the exact
header identity/base/predecessor and verifies recovered producer retries/sequence.
A separate EpochStart fixture distinguishes predecessor header epoch7, terminal
seal epoch8 and current assignment9; the new header is epoch8. Assignment7 refuses
before publication. A codec-valid unknown optional field passes snapshot/projection
qualification but fails exact regenerated-intent hash equality before mutation.
Six required-file/triad/content conflicts preserve State bytes; two preflight
pressure modes leave the canonical header absent. Three interest-loss boundaries
drain admitted work, fence the owner, keep intent and charge only attempted
physical objects. Two injected post-rename sync failures return unknown outcomes;
final State can already be Active, so errors cannot be treated as an abort.

Initial validation found a debug-build stack overflow from propagating the large
inline composed resume future, then a stale hard-coded none-fixture broker time
when generalized to LZ4. Independent same-source regressions were inventoried
before repairs. The exact charged resume frame is now boxed before caller handoff,
matching the existing executor's bounded-pointer practice; no stack/resource limit
was increased. The fixture derives its new assigned time from its real preceding
activity command plus one, preserving the reducer's monotonic-time contract.
The initial isolated aborted fixture was removed after its process exited. Final
checks above supersede those failures; no unrelated fixes or missing required
focused checks remain. Production catalog, Serving/Kafka, existing successor,
artifacts, tails, actor handoff and integrated qualification remain the separately
approved KAS-47–50/KAS-20 boundaries.
