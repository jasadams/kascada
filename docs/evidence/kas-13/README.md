# KAS-13 reference restart diagnosis and gate feasibility

Status: Jason accepted the completed reference recovery evidence on 2026-10-09,
with the historical failure unreproduced and its cause unknown. This recorded
criterion disposition replaces requiring reconstruction of the historical cause.
The 135/s and 500 ms targets remain unchanged; PR review and CI are separate
delivery gates, and no tracker transition is claimed by this document.

## Scope recorded before execution

Owned files: the existing `tools/benchmark/pipeline_baseline.py` reference runner,
new artifacts beneath `docs/evidence/kas-2/`, this evidence map, and
`docs/design/mvp-operating-envelope.md`. No sibling checkout changes, application
fixes, Kafka client changes or broker implementation are authorized.

KAS-2 and KAS-6 are Done, but their measurements do not prove stable recovery.
The original `pipeline/run-3` failed its restart check; `recovery-diagnostic-1`
remains `diagnostic_unstable`, with original snapshots and exception metadata
preserved. The five pinned KAS-1 image IDs are locally available and the three
FlareDB table configuration hashes match. Initial host load was 0.56/1.42/2.58,
with 27 GiB available RAM; four unrelated Streamr containers remain untouched.
A shared host with light observed load is not exclusive resource isolation.

Refusal/unknown outcomes: never infer stable recovery from brief RUNNING,
restoration counters or retained records alone. Never infer original root cause
from NoResourceAvailableException without a reproduced chain. A missing original
exception cannot be reconstructed after cleanup. No power-loss claim follows
from orderly restart. The user retained the 135/s and 500 ms targets; reference results do not prove Kascada meets them.

Focused checks: pinned image/config provenance; bounded original-wiring diagnostic;
full job/task and exception chain; independent raw/unified/FlareDB readback;
three finite matched stock/durable verified trials with resource/load disclosure;
runner Python syntax and applicable focused regression checks; final diff review.
The original plan required a reproducible historical diagnosis. Jason's explicit
2026-10-09 acceptance instead accepts the completed new recovery evidence and
records the historical failure as unreproduced/cause unknown. The evidence-backed
gate recommendation and scoped all-job recovery/business evidence remain required;
limits below are preserved, including unverified outstanding open-session replay.

## Current acceptance/evidence map

| Required outcome | Evidence / disposition |
| --- | --- |
| Pinned isolated reference provenance | Five KAS-1 images available by full ID; three configuration hashes match [preflight](preflight.json). Six fresh matched named-volume fixtures retain exact commands, CPU/memory limits, filesystem, client hash and topic configuration. Shared host was lightly loaded, not exclusively reserved. |
| Preserve original failures/exceptions | Historical `pipeline/run-3` remains `failed_checks`; `recovery-diagnostic-1` remains `diagnostic_unstable`, including its original summary/late audit and exception-class metadata. No historical file was changed. Full original exception responses were not retained in those runs and cannot be reconstructed from hashes. |
| Accepted historical-failure disposition (2026-10-09) | **Accepted as unknown / unreproduced.** Neither the two diagnostics nor the final full fixture reproduced the historical recurring failure. Jason explicitly accepted the completed new recovery evidence with this disposition rather than requiring a reconstructed historical cause. New evidence does not establish the missing original cause. |
| Independent business output | The single final `kas13-replay-complete` fixture independently verified 14,523 backfill, 199 normal and 282 fresh post-restart IDs, 363 initial sessions and 128 fresh sessions in Kafka/FlareDB, with count and canonical lineage checks. Historical runs remain separate. |
| Stable all-three-job restart/replay | Final full fixture passed all 14 checks: final 169.25 seconds continuously sampled healthy within 180.99-second recovery observation, then 61 healthy post-restart timer samples with restored checkpoints and further checkpoint completion. Fresh events, profiles and session closure passed. Recovery of outstanding open-session state/timers remains unverified because initial sessions closed before restart. |
| Three matched finite verified stock/durable trials | Completed: all six processes exit 0, all normal delivery/readback checks clean, all early failed restart attempts retained, cleanup errors empty. Counts, durability and load are disclosed below. |
| Resolve proposed 135/s / 500 ms budgets | User decision: retain both targets unchanged. The durable reference serial feasibility gap remains explicit; no Kascada pass is claimed. |
| Fresh full-session fixture | **Completed final snapshot:** `pipeline/kas13-replay-complete` exited 0, summary `passed`, after 4,157.37 seconds including both genuine timer waits. The separately retained `kas13-full` interrupted attempt remains incomplete, exit 143. |

No application/client changes, broker implementation, unapproved expansion or new
tracker ticket was made. Jason accepted the criterion disposition above; the
scoped evidence and unverified limits remain explicit. No new deferred work
or approval to expand the scope follows from that acceptance.

## Bounded restart diagnosis and its limits

The original full baseline failed around its 45-second post-TaskManager snapshot.
The old recovery-only diagnostic briefly had six RUNNING tasks for 20 seconds,
then all three jobs were RESTARTING at a later observation 38.265 seconds after
that recorded stability endpoint. Its `NoResourceAvailableException` class is
preserved, but the original root stack/resource chain is missing. Resource
unavailability can be a consequence of TaskManager loss; a class alone does not
identify why the process/tasks became unavailable. No broker fault or application
fix is inferred.

The new `kas13-original` attempt used the original harness/wiring and emitted
`diagnostic_passed` after 31.218 seconds of recovery observation, exit 0 with
empty cleanup errors. Its exact executed snapshot matches the summary hash;
supplemental read-only REST observations cover 51.403 seconds. This short result
is not a resolution of the old late instability.

The separately archived `kas13-observed` attempt exercised an intermediate
runner refinement: 181.170 seconds of full-interval observation followed by
252 fresh post-restart IDs in raw/unified/FlareDB and 114 profile identities.
It exited 0 with empty cleanup errors, but skipped genuine session closure.
At its first observation all jobs were RESTARTING, no TaskManager/slots were
registered and the full root responses reported the expected
`FlinkExpectedException: The TaskExecutor is shutting down.` At +5.82 seconds,
job states said RUNNING while zero tasks ran and no slots were registered.
At +11.63 seconds the TaskManager had four slots, one available, and all six
tasks were RUNNING; subsequent sampled observations stayed healthy. See its
`restart-observations.jsonl`, full exception responses and JM/TM logs.
Increasing slots was therefore rejected as an unsupported remedy: these actual
jobs fit the unchanged four-slot fixture. Deployment resource settings, application
parallelism and client settings were not changed.

The separately retained `kas13-full` attempt was interrupted by the coordinator
before restart and remains incomplete, exit 143. The user then authorized the
missing fresh-session qualification without changing targets or timers. The
completed `kas13-replay-complete` run uses the final archived runner snapshot,
SHA-256 `0411fc59e36a91b9c65df455b71ee94ec5ee7090f07363016212244526f920e5`,
which matches the current runner. Earlier snapshots are not retrospectively
upgraded by this result.

## Completed final reference qualification

[Final summary](../kas-2/pipeline/kas13-replay-complete/summary.json) reports
`passed`; [process outcome](../kas-2/pipeline/kas13-replay-complete/process-outcome.json)
records exit 0 and independent zero-owned-resource cleanup checks. The complete
scenario lasted 4,157.37 seconds, with 1,860.70 seconds of genuine pre-restart
idle and 1,861.37 seconds of genuine post-restart idle. It independently verified
14,523 backfill IDs, 199 normal IDs and 282 fresh seed-43 IDs in raw/unified and
FlareDB. All 363 initial sessions closed with matching counts. After recovery,
128 fresh session summaries in Kafka and 128 in FlareDB matched independently
derived tenant/session counts totaling 282 events and unified canonical lineage;
missing sessions and duplicate records were zero. All 128 fresh profile identities
were present in Kafka and FlareDB, including 111 absent before restart. Earlier
raw and database event IDs were retained.

All six tasks were healthy in the final 169.25 seconds of the 180.99-second
recovery observation. The second timer period retained 61 complete job/task and
checkpoint observations; all three restored jobs remained healthy at those
samples and completed further checkpoints. Sampling does not prove absence of
subinterval transitions. Initial sessions had already closed before restart, so
outstanding open-session state/timer replay is not claimed.

The final fixture used the exact pinned images and stock resource wiring, with
no application/client/timer modifications. Host one-minute load ranged
0.136–5.460 across 388 resource samples on eight logical CPUs. This was a shared
host with unrelated containers, not exclusive CPU/disk isolation; bounded light
load at launch is not a quiet-host guarantee for the entire run. Full exception
responses and losslessly compressed diagnostic logs are retained. Final diagnostic
capture errors and cleanup errors are empty. The historical failure did not
recur, so its root cause stays unknown.

## Matched finite measurements completed

See [comparison.json](comparison.json), the six [process outcomes](../kas-2/kas13-matched/process-outcomes.json)
and per-profile manifests/results/resource samples under `../kas-2/kas13-matched/`.
Three fresh pairs ran strictly stock then durable, sequentially, with no pipeline
fixture or this worker's build running concurrently. All six processes exited 0.
Each pair independently verified 1,000 serial and 100,000 bulk 1 KiB records per
profile, plus a separate 100,000-record skew/restart readback. Every normal trial
had zero delivery/verification errors, missing, duplicate or corrupt records.
Every fixture retained an initial failed post-restart metadata/readback attempt
and the later successful bounded retry; those failures are not erased or included
in performance medians. All owned resources were cleaned up successfully.

| Profile/workload | Verified records/s median (range) | Median trial p99 ms (range) |
| --- | --- | --- |
| Stock serial | 166.35 (166.19–166.79) | 6.62 (6.57–7.36) |
| Durable serial | 127.56 (127.43–127.88) | 9.18 (9.13–9.20) |
| Stock bulk | 187,976 (186,303–194,237) | 112.35 (109.03–115.39) |
| Durable bulk | 182,172 (174,160–186,860) | 112.38 (111.21–113.13) |

These are finite closed-loop surrogate bursts, not maximum capacity, pooled
percentiles or the unchanged application's peak offered traffic. N=3 supports a
reported range, not a confidence guarantee. One-minute host load samples ranged
0.85–2.35 on eight logical CPUs. The shared host was lightly loaded compared with
the original baseline, but had no exclusive CPU, disk or thermal reservation.
Historical high-load failures/results remain valid observations of those runs;
the difference cannot be attributed to load alone by this uncontrolled comparison.

All profiles used the exact historical probe binary SHA-256
`fce0291428d2e36d6c16df2350979ac537cc3f28410696222f5bc16aaca1f020`.
Redpanda image ID, one CPU quota, 768 MiB cgroup cap, 512 MiB heap, three
partitions/one replica, client settings, counts, compression and bounded queues
matched across pairs. Durable fixtures explicitly used
`--unsafe-bypass-fsync=false`, `write_caching_default=false` and topic
`write.caching=false`; stock kept the dev-container caching/bypass settings.
Manifests retain commands, actual process argv, named-volume filesystem and
resource configuration. This is configured durability plus orderly restart
readback, not an actual syscall fault test or physical power-loss proof.

To reproduce the interleaving without overwriting retained evidence, copy
`../kas-2/kas13-matched/run-matched.py` into a new empty sibling directory at the
same depth beneath `docs/evidence/kas-2/`, then run it with `--client` pointing to
the recorded probe binary. The helper refuses existing process logs and every
underlying runner refuses nonempty output. Each profile uses the existing
`tools/benchmark/run_baseline.py --repeat 1`; recompute each profile summary with
`tools/benchmark/summarize_baseline.py PROFILE_DIRECTORY --output SUMMARY.json`.
Exact archived runner/sampler files and the process outcome commands are retained.

## Gate recommendation and recorded user decision

The 135/s proposed serial target is 5.84% above the quiet durable reference median
and all three durable trials missed it. A 500 ms p99 ceiling fits every new quiet
serial/bulk trial, whereas the historical loaded-host durable bulk trials missed
it. The unchanged relative ≤2× matched durable p99 requirement would be tighter
than 500 ms here (about 18.35 ms serial and 224.76 ms bulk using median trial p99).
These results establish reference feasibility under measured conditions, not a
forecast or pass for Kascada, and not a portable release guarantee.

The user retained 135/s and 500 ms unchanged for the resumed qualification.
Recommendation: keep these desired gates and the relative latency gate, with the
measured serial gap visible. Do not lower workload targets, disable synchronization
or change clients to produce a passing number. The source-derived 134.132/s peak
is a controller target, not proof of the pinned image's actual offered peak.
This decision settles target selection; it does not accept Kascada performance
or resolve the unknown historical failure. Jason separately accepted that
unknown/unreproduced historical disposition on 2026-10-09.

## Preserved interrupted fixture outcome

The earlier interrupted full fixture exited **143**, summary status `error`, with
`SystemExit: 143` after the coordinator-requested SIGTERM. It had independently
matched 14,523 backfill and 200 normal IDs in raw/unified/FlareDB, then spent
57.595 seconds in the genuine pre-restart session wait before interruption.
No full session/restart acceptance ran. Final diagnostic capture errors and
cleanup errors were both empty. That interrupted executed snapshot matches its retained
summary SHA-256 and predates the resumed runner; the earlier completed diagnostics retain their different exact
snapshots. [validation.json](validation.json) records these distinctions and
checks that key historical artifacts remain byte-for-byte equal to HEAD.

Completed exit-0 local checks: Python syntax, eleven focused benchmark unit tests,
`cargo fmt --all -- --check`, `cargo check --locked --all-targets -p kascada`,
`preflight-clippy.sh -p kascada`, diff whitespace, and the artifact contract check
of six profile configurations/independent readbacks/zero lag, snapshot hashes,
historical preservation and interrupted cleanup status. Rust commands ran through
the worktree's shared build queue. They do not prove Kascada Kafka serving or durability. The completed final
reference fixture supplies the scoped executed recovery/business evidence above.

The earlier decision request about target selection is superseded by the user's
instruction to keep 135/s and 500 ms unchanged. Historical root-cause evidence
remains missing; useful new qualification must not be mistaken for a reconstructed
diagnosis or a retroactive pass for either historical failing run.

## Authorized resumed qualification plan

The user authorized completion on the fetched main base while keeping the
135/s and 500 ms targets unchanged. Recovery patches are preserved outside the
worktree before rebase. Owned scope additionally includes focused runner tests.
The final scenario retains the pre-restart genuine 1,860-second idle period,
then observes recovery, sends fresh unchanged seed-43 input, and waits a second
genuine 1,860-second period. Its overall deadline is 5,400 seconds. Every sampled
observation must show all three jobs and all tasks RUNNING; restored checkpoint
counters and subsequent completed checkpoint growth must exist for each job.
Fresh session expectations derive independently from raw tenant/session counts
and unified canonical lineage, with complete Kafka and FlareDB matching. Sinks
are not assumed exactly-once: duplicates are disclosed, while every matching
record must have the expected count and valid lineage. The historical missing
root cause remains unknown even if this final scenario passes.

This resumed scenario validates fresh Sessionization output after checkpoint
restoration. Initial sessions close before restart; recovery of outstanding
open-session state or timers remains unverified and is not claimed.
