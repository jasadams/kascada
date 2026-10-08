# Arcstream pipeline baseline

This is a pinned Redpanda reference run, not a Kascada implementation test.
The harness uses the exact five KAS-1 image IDs and unchanged application code,
serializers, and Kafka client settings. Connection endpoints, disposable volumes,
readiness/provisioning and an isolated network are fixture configuration.
The local ignored Compose override and its credentials are never read.

Reproduce from the Kascada checkout with Podman, Python 3 and websockets 15.x:

```sh
python tools/benchmark/pipeline_baseline.py \
  --arcstream-root /home/jason/repos/arcstream \
  --output docs/evidence/kas-2/pipeline/new-run \
  --prefix kascada-kas2-pipeline-new-run \
  --normal-seconds 65 \
  --backfill-daily-events 10000 \
  --session-wait-seconds 1860
```

The output directory must be empty. All container images are locally available
full image IDs, `--pull=never`; the network is internal and has no external route.
Host HTTP/GraphQL ports bind only 127.0.0.1. Unique ownership labels restrict
cleanup to this invocation's containers, volumes and network, including engine
operations that time out after creation. The harness removes service data volumes
on both success and failure; do not use it for existing deployment state.

The run takes about 35 minutes because the **pinned image uses processing-time
session timers with a 30-minute delay**. The current source checkout uses
event-time timers, but does not identify the cached image's behavior. See
[pinned-session-timer-bytecode.txt](pinned-session-timer-bytecode.txt).
After the finite backfill and normal producer stop, the full baseline waits a
genuine 1,860 seconds with no producer running. It does not change a clock,
shorten timers, rewrite jobs or inject watermark records. Job state and checkpoint
counts are reported at most about 40 seconds apart during that wait.

The five topics have three partitions and one replica, explicitly provisioned
before sources start. Historical backfill precedes normal generation. Raw IDs
come from finite partition high-watermark snapshots; each phase's IDs must be
present in unified output and in queried FlareDB events. Producer counters alone
cannot satisfy verification. Kafka raw keys must equal tenant IDs and Kafka record
timestamps must match the producer's timezone-free **UTC** event time. Payloads
are parsed only in memory. Evidence retains counts, payload byte statistics,
ID digests, mismatch IDs, checkpoint metadata and resource samples. Sampled
profiles must have canonical-ID keys; all application session IDs must close and
their event counts must match raw input. GraphQL WebSocket subscriptions must
receive real event and profile messages.

After delivery/session checks the harness restarts the broker and FlareDB using
the same owned data volumes, restarts Query API and TaskManager, and verifies raw
ID retention, database ID retention and three RUNNING jobs. Shared Flink checkpoint
storage belongs to this run. This tests ordinary restarts, not power-loss safety.

Resource samples report Podman cgroup CPU/memory and available block/network I/O,
and process RSS in KiB plus lifetime CPU percentages. Cgroup memory and RSS are
different measures. This host has shared CPU load and no exclusive CPU or memory
resource guarantee. Producer wall time, delivery verification time and polling
intervals are reported separately; none is a saturation benchmark. The baseline
keeps Redpanda's stock dev-container settings: `unsafe-bypass-fsync=true`, topic
`write.caching=true`, `flush.ms=100`, `flush.bytes=262144`, acks all and one replica.
Acknowledgement or restart success does **not** establish a per-request stable
storage barrier. The root KAS-2 durable microbenchmark is a separate profile.

## Exploratory runs retained

- `run-1`: interrupted during startup after correcting rpk JSON-output syntax;
  cleanup completed. It is not a pipeline result.
- `run-2`: all 14,523 backfill and 203 normal event IDs independently reached raw
  logs, unified output and FlareDB; profile keys, WebSocket messages and restart
  retention passed. Session validation failed with zero session records because
  the pinned job's processing-time delay had not elapsed. Its attempted ISO and
  corrected event-time watermark fixtures are separately documented, excluded
  from application delivery and **not used by the full baseline**. This result
  remains `failed_checks`; it is not full pipeline acceptance.
- `run-3`: the full baseline waits for the actual processing-time timers with
  no diagnostic records. Consult its summary for completion status.

Run-3 preserves the exact executed harness in `harness-executed.py.gz` and its
startup hash. During that run the initial WebSocket helper's 1,200-second timeout
was identified as shorter than the genuine session wait. An additional existing
Query API WebSocket connection was opened for 2,400 seconds; its metadata is in
`subscriptions-full-timer.jsonl`. It changes application demand, not Kafka client
settings. The reproducible harness now sizes the helper lifetime to the session
wait plus normal phase and 600 seconds. A supplemental existing GraphQL request
(`{ tenants { id totalEvents uniqueUsers } }`, `x-backend: flaredb`) independently
validated the pinned Query API business route; its response contains aggregate
counts, not raw events. The current harness also performs this check directly.

The reproducer also enforces a default 2,340-second overall operation deadline
(`--max-wall-seconds`) and bounded per-operation timeouts; best-effort cleanup
continues after that deadline. The completed run's exact executed snapshot is
retained when small harness refinements occur during evidence collection.

## Completed full business evidence and restart limitation

`run-3/summary.json` retains **failed_checks**, not a full passing result.
Independent delivery and complete business output passed: 14,523 backfill and
222 normal IDs (14,745 total) were present in raw logs, unified output and actual
FlareDB queries. All 373 application session IDs closed with exact raw event
counts (256 backfill, 117 normal); all 294 tenant/canonical profile identities
were in profile output and the database, with matching Kafka keys. See
`run-3/post-timer-independent-business-check.json`. Its full-timer WebSocket
connection received both message types with zero protocol/application errors
and ended before the deliberate Query API restart. The original connection also
ended cleanly with 1,059 profile and 357 event messages, zero errors.

Startup took 46.315 seconds. Backfill producer phase took 2.889 seconds and
independent downstream verification 5.089 seconds for 6,362,699 payload bytes,
408–455 bytes/record. Normal producer phase (including engine start/stop) took
78.316 seconds, verification 7.817 seconds, 94,650 payload bytes, 416–436
bytes/record. These are fixture phase wall times, not producer acknowledgement
latency percentiles or saturated throughput. The genuine processing-time idle
was 2,029.978 seconds, including repeated observation overhead; the reproducer
now uses an absolute idle deadline to avoid accumulating that overhead.

Broker and FlareDB retained all raw/database IDs; every topic's before/after high
watermarks was unchanged. Checkpoint REST evidence proves actual restorations
(Identity Resolution 3, Profile Updater 3, Sessionization 4), with 37 completed
checkpoints each. **Stable TaskManager recovery was not established**: at the
final snapshot about 45 seconds after its restart, Profile Updater was
RESTARTING, while the other jobs reported RUNNING with tasks INITIALIZING. The
root cause was not collected before owned-resource cleanup. Restoration counters
and a transient RUNNING state do not establish sustained healthy recovery.
All owned containers, network and service-data volumes were removed with zero
cleanup errors. Resource measurements are retained in `resources.jsonl` and
`resource-rollup.json`; the executed harness is preserved with its matching hash.

A separate `--recovery-only` diagnostic skips session-window validation explicitly,
uses the same pinned image/client settings and real producer modes, then observes
recovery for at most 180 seconds and requires all tasks fully RUNNING for 20
consecutive seconds. It records checkpoint/restoration and safe exception-class
metadata. A successful diagnostic cannot change the failed full run or imply
session-window/full-MVP acceptance. The complete future harness retains its
session and downstream business gates. Candidate follow-up: diagnose pinned
Arcstream/Flink restart instability in a quiet full stack, preserving exception
metadata, source/image provenance and bounded recovery observations. Do not waive
Kascada's future restart/replay acceptance gate.

## Separate recovery diagnostic: transient success, then instability

`recovery-diagnostic-1/summary.json` is **diagnostic_unstable**. Its original
summary emitted `diagnostic_passed` after all six tasks were RUNNING for 20
consecutive seconds, reached about 53.379 seconds after TaskManager restart.
That original summary and the exact executed harness remain preserved with
SHA-256 provenance. A later read-only observation, while the same owned fixture
still existed, found all three jobs RESTARTING, each with zero running and one
failed task, 38.265 seconds after the recorded stability endpoint. See
`late-job-observation.json` and the summary's audit, which records both original
and late-observation hashes. The originally emitted exit status was zero; the
subsequent evidence invalidates its apparent recovery success.

This separate diagnostic independently matched 14,523 backfill and 194 normal
IDs through raw, unified and FlareDB event queries. Broker/database retention and
unchanged topic high watermarks passed; restoration counts were seven per job,
with four completed checkpoints per job. It intentionally skipped the 30-minute
session closure test and does not replace run-3's business-output evidence.
Recorded exception metadata includes `NoResourceAvailableException`; this is an
observed exception class, **not an established root cause**. Both executions
therefore leave stable recovery unresolved.

The current harness refreshes the complete job/task overview immediately before
computing its final result and requires that fresh state to be fully RUNNING.
The refinement was not executed retrospectively in either recorded fixture;
both executed snapshots remain intact. A bounded observation can establish only
health within its measured interval. No fresh post-restart application inputs
were sent, so retained IDs and checkpoint restores also do not establish fresh
business delivery after recovery. All diagnostic-owned resources were removed
with zero cleanup errors.

To reproduce only this clearly scoped diagnostic:

```sh
python3 tools/benchmark/pipeline_baseline.py \
  --arcstream-root /home/jason/repos/arcstream \
  --prefix kascada-kas2-pipeline-recovery-1 \
  --output docs/evidence/kas-2/pipeline/recovery-diagnostic-new \
  --recovery-only --normal-seconds 60 --max-wall-seconds 480
```

## KAS-13 bounded follow-up

[KAS-13's current evidence map](../../kas-13/README.md) records the follow-up
runs separately. Historical run-3 and recovery-diagnostic-1 remain failed and
unstable respectively. Their exact executed snapshots and original metadata
are preserved; later success cannot establish their missing root cause.

The updated runner observes the entire `--recovery-observation-seconds` interval
(default 180 seconds, bounded to 180–600), requires the final 120 seconds of
sampled job/task observations to be fully RUNNING, and refreshes state after
fresh post-restart producer traffic. All three named jobs and every task must
be running; a RUNNING job with initializing/scheduled tasks is insufficient.
It retains cluster slot counts, host load, full exception responses at unhealthy
observations, final exception responses and bounded JobManager/TaskManager logs.
The executed runner is archived automatically with its SHA-256 in the summary.
No application code, client settings, parallelism, slot count or timer changes
are made. A fresh seed adds independently distinguishable input identities;
raw/unified/FlareDB events, new profile identities in Kafka/FlareDB and retention
of earlier raw/database IDs must pass. The full run waits a genuine 1,860 seconds
both before restart and after fresh post-restart input, then independently checks
fresh tenant/session counts and canonical lineage in Kafka and FlareDB. During
the second wait all sampled job/tasks must remain RUNNING, and each restored job
must complete further checkpoints. Initial sessions close before restart, so this
scenario does not validate recovery of outstanding open-session state/timers.
Recovery-only mode omits both genuine timer waits and makes no session claim.

Use a new empty output directory and unique owned prefix for a full rerun:

```sh
python3 tools/benchmark/pipeline_baseline.py \
  --arcstream-root /home/jason/repos/arcstream \
  --prefix kascada-kas2-pipeline-kas13-full-new \
  --output docs/evidence/kas-2/pipeline/kas13-full-new \
  --normal-seconds 65 --session-wait-seconds 1860 \
  --recovery-observation-seconds 180 --max-wall-seconds 5400
```

This remains an orderly reference restart, with stock dev-container caching,
not Kascada qualification or a power-loss test. A bounded healthy observation
cannot promise indefinite stability or erase an earlier failure.

On 2026-10-09 Jason accepted the completed KAS-13 recovery evidence, recording
the historical failure as unreproduced/cause unknown rather than requiring its
root-cause reconstruction. See the current evidence map for the accepted
disposition, complete final fixture and unchanged limitations. Original
failed/unstable artifacts and exact executed snapshots remain preserved.
