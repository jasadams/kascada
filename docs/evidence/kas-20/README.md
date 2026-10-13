# KAS-52 receipt runner / KAS-20 acceptance map

Current KAS-20 capability/acceptance map: [qualification.md](qualification.md).
The remainder preserves KAS-52 historical observations and repair evidence.

Base: c53a085eff397492c35686c9f14fb7c24304cd47. Instructions: AGENTS.md,
CLAUDE.md, .claude/{team,build-test}.md, implementation role, coding standards,
goals/architecture/MVP, canonical backlog-fast skill and current L2 ledger.

Plan before implementation: own src/storage/append/receipt_runner_tests.rs,
scripts/storage-receipt-runner.py, this map, test module registration and a
cfg(test) creation fixture shard selector. Use supplied qualification authority
and canonical prepare/validate/submit/roll/checkpoint/readback/recover only.
The subprocess host observes committed append events and fsyncs its separate
ledger outside broker roots. Missing observations remain unknown, even if flush
or replay establishes physical persistence. Kill only the runner's own child.
Independent host frame/source/reducer oracles compare the ledger with retained
bytes; a fresh process also compares canonical readback with those observations.

The two owner identities are shard 0 and shard 1 in distinct isolated roots;
these sequential cases do not establish concurrent fairness. Normal exit uses
Foundation Closing/drain and reconciled leases. Real SIGKILL after a receipt,
SIGKILL while write synchronization is gated, lost caller interest, injected
checkpoint publication failure and existing count pressure are explicit cases.
Codec inputs are pinned independently Java-decoded None/LZ4 fixtures. Authority, Serving and Kafka transport remain test-only supplied fixtures.
The separately approved engine correction is described below. SIGKILL proves
process-crash recovery, not physical power loss; injected failures are labelled.

Completion requires reproducible runner outputs with mechanism, child exits,
source/build hashes, persisted receipt ledger, retained readback and reducer
comparison; focused cases and fmt/check/clippy/tooling gates must pass. Failures
are preserved; engine changes require explicit bounded approval. KAS-20 still owns constrained
one-CPU/native/polling 768MiB/1GiB qualification, ENOSPC, concurrent hot/cold
fairness, overload/stalled drain and the full failure/resource matrix.

## Reproduction and observed outcome (2026-10-13)

Build once with `scripts/dev-build cargo test --locked -p kascada --lib --no-run`.
Use the emitted executable explicitly:

```sh
python3 scripts/storage-receipt-runner.py \
  --binary target/debug/deps/kascada-527d4ad79d879b09 \
  --output /tmp/kascada-receipts-new-polling --driver polling
```

Repeat with a new output directory and `--driver native`. The output path must
not exist. `--cases` selects named finite cases; `--timeout` bounds each owned
child. The runner reuses the built executable, records its SHA256, all Rust source
hashes, runner hash, Git base and exact command. Build provenance is the observed
foreground Cargo invocation plus these hashes; the runner does not independently
attest that an arbitrary supplied executable was compiled from those sources.

Each case persists `receipts.jsonl` only after host observation, separately from
`events.jsonl` and `exits.jsonl`. The external ledger records operation, exact
range, native content hash and committed image hash bound to source generation /
group sequence. A kill gate is distinct from an observed receipt and follows
parent ledger fsync. Unknown entries do not become receipts after flush/replay.
Reopen occurs in a fresh real process; it submits a fresh canonical batch,
publishes a checkpoint, reads all retained ranges and rolls. A second fresh
process only reopens and reads all ranges; it emits no new append receipt. Independently Java-decoded
source derivatives and existing Python frame/reducer oracles verify full retained
source chains and complete checkpoint projection. Eight observer negative tests
cover missing/corrupt hash/range/content/readback and duplicate operations; each
successful integrated case also refuses corrupted retained bytes and a modified
valid-CRC reducer checkpoint.

| Case | Mechanism / claim |
| --- | --- |
| clean | Canonical checkpoint before roll, Closing/drain/join, fresh process reopen |
| kill | Actual SIGKILL after the parent observed and fsynced the receipt |
| interrupted | Actual SIGKILL after all pieces were written, before gated fdatasync; not a mid-write kernel interruption |
| lost | Accepted ticket dropped, actual flush, missing ledger entry remains unknown |
| publication | Injected final-state directory-sync failure, terminal Offline, fresh reopen |
| pressure | FileJobs exhausted after accepted sync; custody survives until completion; not a constrained resource-envelope qualification |
| write-error | Existing injected EINTR, actual two-byte positioned write, injected EIO; no append receipt; real reopen truncates eligible partial tail |
| unsealed | Actual presync SIGKILL followed by independently validated terminal-seal removal in the stopped fixture, fsynced before recovery; explicitly injected fixture mutation, not an interrupted syscall claim |

Two owner identities are distinct shard tokens (0 and 1), exercised sequentially
in isolated roots. Each normal phase's `done` follows the existing Foundation
Closing/drain and zero count/byte lease checks. Physical disk refunds are not
claimed. Injected hooks and physical SIGKILL exits are separate evidence.

**Historical preapproval acceptance was incomplete.** After independent-review repairs, that full
inventory is polling 24/28 (exit 1), native 24/28 (exit 1). The four write-error
cases fail on both modes. All cases, original logs and observer events are retained
in [runner-evidence.json](runner-evidence.json). Earlier native readback Pressure
failures were a fixture admission assumption: `driver.rs:2223` explicitly rejects
preadmission until `read_source` / `source_retirement_wait` physically retire.
The harness now records each preadmission refusal and waits within a 32-attempt,
1ms bound; accepted or unknown IO and terminal errors are never retried, and bound
exhaustion fails. The repaired native run records two refusals (None owner1 kill
and publication, one each); polling records zero. Bounded roll preflight refusals
are polling10 / native11. No engine defect is claimed for readback Pressure.
The original pre-repair native inventory was not run; that ordering gap remains
recorded rather than filled with a later run.

Failure history: first check exit 101 (12 adapter references to unavailable
serde_json); repaired together without adding a dependency. Initial polling
inventory 0/24 (exit 1) exposed libtest-prefixed first owner event handling,
unsupported checkpoint-pressure assumption and immediate roll pressure. Second
complete inventories were 12/24 each (exit 1), identifying checkpoint ordering
and header-only successor checkpoint NotReady. The harness now checkpoints the
committed source before roll and after fresh post-restart content. A bounded
32-attempt / 1ms retry handles only demonstrated roll preflight `Pressure`;
each refusal is recorded, attempted-publication/unknown/Offline outcomes are
never retried, and bound exhaustion remains failure. Third inventories were
polling 24/24 (exit 0), native 23/24 (exit 1); the native failure was second
readback Pressure. Adding the approved existing short-write hook produced the
pre-review full inventories (polling24/28, native20/28; exit1 each). Error-stage labels were then added without behavior
changes; focused write-error diagnosis remained 0/4 on each mode (exit 1).

The checkpoint-pressure assumption was incorrect because the actor already
preaccepts metadata-chain resources. Exhausting the checkpoint pool at that point
did not establish the expected refusal. Reusing the existing FileJobs hold while
sync is already accepted tests custody without inventing a refusal contract.
The header-only Active successor cannot checkpoint until it has committed
content; that remains a declared supported-scope limit, not an engine fix here.

## Partial-write blocker and proposed bounded correction

Observed: injected attempts use offsets `[320,320,322]`; the 322-byte image ends
in the first two frame-header bytes `KF`. Canonical stable recovery shortens it
to 320 bytes. The independent [post-truncate projection](partial-write-projection.json)
reports C=0, epoch7, EpochStart `[7,0]`, sequence1 and no producers. Persisted
state is revision1, Active generation1, checkpoint2 at C0/position160/highwater2.
Supplied identities are cluster/topic/broker/directory 01/02/03/04 repeated UUIDs,
partition0, assignment/config/boot1 and epoch7. Durable qualification producer
range is 42..46. These are supplied test authority, not catalog bootstrap.

The focused logs show recovery/start/ready/native validation/enqueue succeeded;
the first fresh append ticket completes with `("restart append", Invalid)` at
`src/storage/append/receipt_runner_tests.rs:184`. At restored C0 the harness uses
the original pinned sequence2147483646 input, which the fresh canonical actor
already accepted with an empty producer table; a failed attempt does not advance
the input sequence. Eligible tail truncation itself passed. The failure is a
first-write-after-truncation handoff gap, not evidence that truncation refused.

Source inspection suggests the cause, without claiming a runtime variable trace:
`reconciliation_custody.rs:400` preserves conservative physical charge while
line466 updates only observed metadata. `disk.rs:613` anchors owned growth to
charged bytes (322); `append.rs:821` rejects a growth start different from the
retained seal boundary (320). No engine behavior was changed.

Proposed scope for approval: investigate and correct the canonical recovered
writer's logical append extent versus conservative physical charge after a
witnessed tail truncation. Owner boundaries are recovered custody, physical-disk
growth admission and the existing append actor. Dependencies are KAS-48's
witnessed truncation and KAS-49/50 recovered custody/actor handoff. Preserve full
charge until existing witnessed retirement, exact file identity/ownership,
preaccepted bounds and unknown/error custody; do not add a second append path,
unwitnessed refund or weakening of recovery checks. Acceptance: None/LZ4 on both
owners/backends, eligible short and unsealed tails recover and append/checkpoint/
roll through the canonical actor at the retained offset, all observed receipts
survive another real reopen, and targeted failure/drop/pressure tests prove no
premature refund or mutable shared ownership. This work is beyond KAS-52's
harness-only authorization. No expansion ticket or engine fix was created.

## Local gates and remaining boundary

Current executable revision: fmt check, locked all-target `-p kascada` check,
preflight Clippy and tooling workflow all exit 0. Focused append-parts tests pass
9/9; inert env-gated adapter passes 1/1; observer negative tests pass 8/8. The
workflow shell suites pass 144, 78, 52, 11 and 35 checks; Python suites pass 7,
5 and 8 tests. Builds/tests/lints were foreground and awaited. Final error-label
change reran check/Clippy/fmt and focused both-mode write-error diagnosis; broader
unchanged checks were not repeated. Full and diagnostic source/build hashes are
in the adjacent provenance files; their difference is the error labels.

Independent review required two harness repairs: bounded recorded preadmission
readback handling, and grouping owner fixture arguments into `FixtureOwner` to
remove a newly introduced Clippy suppression. Both were applied without engine
changes. Initial repair compilation/check/Clippy failed101 on usize/u64 fixture
comparison; both executable inventories were blocked on that unbuildable revision.
After collecting those results, checked conversion repaired the one type mismatch.
Current repaired fmt/check/Clippy and reusable build exit0; observer negative tests
8/8 exit0. Complete BOTH28-case inventories ran before any subsequent executable
edits. Their source/build manifest is [review-repair-provenance.json](review-repair-provenance.json).
The tooling gate remains the previously completed unchanged tooling suites; no
broader engine tests were repeated for these harness-only repairs.

KAS-52 remains incomplete pending approval and sound correction of the
post-truncation first-append blocker. KAS-20's
already approved constrained/ENOSPC/concurrent fairness and wider matrix remain
its scope. No production Serving, Kafka transport/client compatibility,
Arcstream, distributed leadership or physical power-loss acceptance is claimed.
Independent final review and hosted CI are not completed by this evidence.


## Approved recovered extent correction and final local evidence

Jason explicitly approved the bounded KAS-52 correction on 2026-10-13. The new
worktree preserves the prior history above and the original runner tree unchanged.
[Design and alternatives](../../design/recovered-append-extent.md) define the
boundary: canonical WriterState/frame context supplies the logical append start;
PhysicalDisk retains its exact identity/version/nonce lineage and full conservative
charge. Owned growth separately advances logical and charged anchors, checks both
ends for overflow and reserves the whole bounded group before IO. No charge is
refunded on witnessed truncate, and no logical position is duplicated in the
physical ledger. The canonical append call is the sole production integration.
Two new disk tests cover divergent chained extents, pressure/cancel/drop accounting
and charged-end overflow after divergence; existing identity/stale/uncertain-custody
checks remain unchanged.

The confirmed short-tail diagnostic was not producer-sequence misuse: successful
recovery already truncates322 to320 and restores C0; the old growth anchor used
charge322 against canonical seal-end320. With the approved correction, the initial
unchanged 28-case inventory passes28/28 on each driver (both exit0). The expanded
final inventory passes32/32 on each driver (both exit0). Every final case completes
fresh canonical append/checkpoint/roll and a separate verify-only process reopen,
then compares every observed receipt with independent retained-source and reducer
oracles. Short and unsealed tails restore C0 and accept the original input; prior
committed/unknown groups restore C3 and accept the independently decoded next
sequence. All phases retain their actual exits; twelve SIGKILL cases per driver
(kill/interrupted/unsealed across codecs/owners) have exit-9, and all surviving
children exit0. Unknown receipts remain absent from the observer ledger.

[Compact current evidence](recovered-extent-evidence.json) records the complete
initial/final case inventory, final receipt ledgers and child exits, source/binary/
runner provenance, artifact hashes, focused checks and gate exits. Raw isolated
artifacts are at `/tmp/kas52-extent-{initial,final}-{polling,native}`. The final
source revision's selected tests all exit0 with `--no-fail-fast`, in each driver:
14 disk,49 append,46 recovery,30 reconciliation-custody (139 per driver). Foreground
fmt-check, locked all-targets package check, preflight Clippy and tooling exit0.
Tooling has352 shell assertions (144+32+78+52+11+35) and20 Python tests (7+5+8).
The observer suite's eight negative controls and integrated source/checkpoint
corruption controls pass. Each original/final driver inventory recorded11 initial
roll preflight Pressure refusals; final restart rolls and both readback phases
recorded0. These bounded preadmission waits remain visible, not hidden engine fixes.

No new failure was observed in the approved revision. Earlier failures remain in
`runner-evidence.json` and the historical paragraphs above; native readback Pressure
was a fixture assumption, while the short-write append Invalid was corrected within
the explicit approval. Local evidence is ready for fresh independent review; this
is not hosted CI, a completed KAS-20 qualification, or a merge/Done claim. Constrained
resource/ENOSPC/fairness and real-client Serving/catalog authority remain outside
this runner's claims.
