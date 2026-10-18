# KAS-25 integrated coordinator qualification

## Recorded plan and boundary

Base `3663d03733069b38c58cd1e58b06ba50df84f605`; validation only.
Owned files: this current map, `verify.py`, `audit.json`, and the narrow
KAS-25 map/status link in `docs/planning.md`. Prerequisites: completed KAS-12,
KAS-23, KAS-62 and KAS-63; current full KAS-25 description/comments/relations
and repository instruction/design/remaining-work ledger were read. Current user
policy retires historical signature requirements and ticket elapsed limits.

The canonical shard owner remains the only append/commit/recovery authority.
Eligible vectors are atomic; pending state cannot become committed visibility.
Snapshots must contain complete floors, group/offset state and exact operation/
fence provenance. Required bytes remain paid until durable exact replacement
anchors, namespace retirement and actual same-instance close permit reclamation.
Dropped interest cannot cancel accepted durable custody. CPU/copy/I/O and all
count/byte/disk admission remain bounded. SQLite is catalog authority, not a
second coordinator journal. No implementation, child oracle/fixture, API or
transaction change belongs to this validation.

Selected checks are read-only source-assertion inspection, exact child-head/
merged-base tree equality, all 589 current source/vendor/runtime hashes, retained
binary HASH ONLY, both default-parallel 29-target captured outcomes and decisive
test names, archive/raw/presentation hashes, local links, Python syntax/audit and
staged whitespace. No Cargo run or retired-source executable invocation is
selected. Any missing required scenario remains a blocking evidence gap.

Supplied durable fixture authority differs from production catalog-backed
coordinator client restart. Injected faults, actual syscalls/process crashes and
physical power loss remain distinct. Historical Native SIGABRT and producer
age-roll causes remain UNKNOWN; original CI/reproduction failures remain visible.
Completion requires every original criterion mapped to decisive source assertions
and current same-source evidence, then independent final review and delivery CI.

Pre-edit candidate map (historical plan): atomic vectors/floors/fences and independent model ->
KAS-62 plus complete KAS-63 snapshot/reopen; required lifetime -> lost-interest,
publication, held-read, double-witness retirement and excluded-present SIGKILL;
refusal/bounds -> codec/recovery negatives and pressure/cancellation/retirement;
native/catalog/expiry -> canonical owner/replay and lifecycle tests. No concrete
missing runtime scenario was identified before the detailed audit; acceptance
was withheld until the checks below completed.

## Current acceptance result

The integrated coordinator engine criteria are met by the unchanged merged child
implementation and its captured real execution. This is evidence reconciliation,
not a new runtime run. [audit.json](audit.json) records the reproducible
[read-only audit](verify.py), including exact decisive source locations. Run it
with `python3 docs/evidence/kas-25/verify.py` from the repository
root; it prints JSON and does not execute the retained Rust artifact.

| Criterion | Decisive assertions and execution | Result and boundary |
| --- | --- | --- |
| Atomic committed state and independent replay | `coordinator_canonical_later_entry_refusal_is_atomic_and_fence_receipt_is_exact` checks whole-vector refusal and exact fence receipt; delayed-sync/lost-interest checks distinguish pending from committed query versions. Source/operation/frame substitution and reordered/duplicate completions refuse incorrect publication. `coordinator_complete_snapshot_capture_and_restore_match_independent_native_model` compares complete captured/restored state with independently decoded native history. | Both current backend matrices pass these named cases. Group state, generation floors, offsets, operation IDs and fences remain part of the comparison, including explicit normalized scalar representations. |
| Durable replacement and real restart | `coordinator_snapshot_later_commands_repeated_roll_and_real_reopen_match_model` checks 271 commands and 135 replacements against the independent model, pinned old roots, subsequent commands, real close/reopen and bounded final namespace. `coordinator_recovery_qualified_final_exclusion_reclaims_present_old_source_and_checkpoint` exercises an actual killed child and excluded-but-present artifacts. Held-read tests prove namespace retirement while the exact old source remains paid until its last alias closes. | Required bytes survive unknown publication; reclaim needs matching namespace retirement and actual physical-close witnesses. Source/anchor identity and first-surviving L are retained. Supplied fixture authority is the restart authority. |
| Refusal, bounded work and cancellation | Required-version, malformed, impossible and native-CRC recovery cases refuse Serving; missing required snapshot is precise `Source(Damage)` with no logical state or namespace cleanup. Maximum-group/offset tests assert bounded reducer/copy work. Snapshot tests cover capture/helper/descriptor/checkpoint-credit pressure and retry, twelve publication fault boundaries, unlink/directory-sync failures, lost reply, shutdown, and exact refunds. | Current full matrices pass these cases. Negative tests establish the intended fault hook/phase and durable facts rather than accepting any early error. CPU staging, zero remaining rebase budget and generic inventory/buffer/I/O regressions are included in the affected all-target matrices. |
| One canonical engine and lifecycle | Native command tests and snapshot/later-command recovery use the same owner, append/commit and recovery machinery. Charged lifecycle/expiry tests preserve generation floors and final-pin refunds. Nonempty rebase tests preserve original group slots and offset lookup independently of canonical encoding order. | SQLite remains catalog-only. Internal snapshot/source reclamation is qualified; deferred user deletion and downstream coordinator protocol/client APIs are not required evidence here. |

The authoritative source bodies are
[command tests](../../../src/storage/append/coordinator_tests.rs),
[restart tests](../../../src/storage/append/coordinator_recovery_tests.rs),
[snapshot fault/resource tests](../../../src/storage/append/coordinator_snapshot_tests.rs),
[recovery refusals](../../../src/storage/recovery/tests.rs), and the independent
[native oracle](../../../tools/coordinator_recovery_oracle.py),
[snapshot oracle](../../../tools/coordinator_snapshot_oracle.py) and
[lifecycle oracle](../../../tools/coordinator_lifecycle_oracle.py).

Both captured **default-parallel** runs completed with actual exit **0**, each
**29 targets, 792 passed, 0 failed, 4 ignored**:
[Native output](../kas-63/ci-repair-native-default-parallel.log),
[Polling output](../kas-63/ci-repair-polling-default-parallel.log), and their
[Native](../kas-63/ci-repair-native-outcome.json) /
[Polling](../kas-63/ci-repair-polling-outcome.json) terminal summaries.
The four subprocess entrypoints are exercised by parent tests; ignored does not
mean four unqualified independent scenarios. Current-head CI
[39088743691](https://github.com/jasadams/kascada/actions/runs/39088743691)
also passed at `40da64b1427d66186ccffe64b86c8b3003a59c29`.

## Provenance and historical limits

The qualified child tree and merged base are exactly equal. The audit verifies
all 589 source/vendor/runtime manifest hashes, including all 145 tracked vendored
inputs, against [current child provenance](../kas-63/ci-repair-provenance.json).
Whole-tree equality plus exclusion of changes outside this ticket's owned docs
also binds tracked runtime fixtures omitted from that selected manifest.
The retained binary hash is checked only; its compiled manifest directory was
retired, so it is not used to produce new runtime evidence.

Both existing raw-log archives are hash-verified, every archived member is
checked against its raw hash, and every presentation is reconstructed using only
trailing ASCII whitespace removal and surplus empty EOF-line removal. See the
[original manifest](../kas-63/original-log-bytes-manifest.json) and
[CI-repair manifest](../kas-63/ci-repair-rawlogs-manifest.json). Their original
failures and command outcomes remain intact; no logs are duplicated here.

The [KAS-62 map](../kas-62/README.md) and
[KAS-77](../kas-77/README.md), [KAS-78](../kas-78/README.md),
[KAS-79](../kas-79/README.md) evidence retain their historical meaning. KAS-62's
then-current non-genesis snapshot refusals and child-map pending delivery/qualification
wording are historical, superseded only by the merged child provenance and completed
[KAS-63 snapshot qualification](../kas-63/README.md). Its then-retained KAS-79
artifact audit is historical: that cache has since been retired, and its verifier
was not rerun here.

Historical Native full-run SIGABRT and the original Polling producer age-roll
failure remain UNKNOWN. Original PR47 CI and unchanged-artifact default-parallel
reproduction failures remain recorded. The correction changed only the existing
135-cycle fixture helper's finite completion **and fixture-drain** budget to 30s;
global WAIT, production operation/negative deadlines and CI parallelism stayed
unchanged. Current full parallel matrices and CI establish the corrected boundary,
without erasing those earlier failures.

Actual process kill is not physical power-loss evidence. The supplied durable
fixture authority, including the separately charged catalog creation intent, is
not a production catalog-backed coordinator client restart. KAS-64/KAS-26 client
and protocol qualification and downstream transaction work remain separate.
No missing required engine scenario or new runtime check was identified in this
reconciliation. Completion requires independent review of this staged map/audit;
this worker neither marks the ticket Done nor merges it.
