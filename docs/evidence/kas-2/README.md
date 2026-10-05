# KAS-2 reference measurements

This directory records Redpanda reference measurements and unchanged Arcstream
pipeline verification. It contains no Kascada performance result. Read
[the operating envelope](../../design/mvp-operating-envelope.md) for acceptance
budgets and measurement boundaries.

## Reproduction

Prerequisites: Linux with cgroup v2, Podman, the locally pinned Redpanda image,
Python 3 and the built Rust probe. See
[the client build notes](../../../tools/benchmark/client/README.md).
From the repository root, use new empty output directories:

```sh
python3 tools/benchmark/run_baseline.py --profile stock --output /tmp/kas2-stock
python3 tools/benchmark/run_baseline.py --profile durable --output /tmp/kas2-durable --pressure
python3 tools/benchmark/summarize_baseline.py /tmp/kas2-stock --output /tmp/kas2-stock-summary.json
python3 tools/benchmark/summarize_baseline.py /tmp/kas2-durable --output /tmp/kas2-durable-summary.json
```

Run stock and durable sequentially. Each invocation uses an isolated network,
loopback host listeners, a unique ownership label and a fresh named disk-backed
volume. Cleanup removes only that invocation's owned resources. Input amounts,
client queues, commands and resource sampling are bounded. Existing user
containers and data remain untouched. The pressure scenario alters only the
owned broker's free-space threshold and CPU quota; it never fills the host disk.

The complete pipeline has separate [instructions and artifact provenance](pipeline/README.md).
Its unchanged processing-time session timeout requires about 35 minutes for
full verification. The ignored Compose override and its credentials are not read.
Exact image IDs and the earlier request baseline are in
[KAS-1's manifest](../kas-1/artifact-manifest.json).

## Selected results and retained diagnostics

`stock/` and `durable/` are the corrected sequential comparison. Both completed
with no cleanup errors. `stock-summary.json` and `durable-summary.json` contain
recomputed rates, trial percentiles and approximate production resource windows.
The unchanged pipeline's `run-3` independently verified all event/session/profile
business outputs but remains `failed_checks` because stable job recovery was not
observed at its final restart snapshot. It is not a full passing run.

`stock-capped-message-diagnostic/` and `durable-capped-message-diagnostic/`
retain the accidentally 66 KiB request-capped runs; their bulk configuration
does not match the requested 1 MB setting and their timings are excluded. The
durable diagnostic additionally stopped at an incorrect overall cluster-health
predicate before attempting disk-pressure Produce. `stock-exploratory-overlap/`
and `durable-interrupted/` retain the initial overlapping/interrupted captures.
These are never substituted into the accepted performance comparison.

## Evidence layout and meanings

- `host-manifest.json`: hardware, filesystem, initial free space/load and
  unrelated container names. Resource samples retain changing host load.
- `512m-startup.json`: strict 512 MiB cgroup startup failure for a 512 MiB heap.
- `microbench-broker.json`, `stock-process.json`, `idle-stock.jsonl`: initial
  exploratory configuration/idle samples, using writable container overlay.
  This broker and its network were removed. These are not the matched named-volume
  comparison or a durable ACK result.
- Per accepted standalone profile: `manifest.json` records actual arguments,
  resource limits and persistence configuration; `results.json` records exact
  client commands, timestamps and decoded results; `*-stdout.json` and
  `*-stderr.txt` retain results/errors; `resources.jsonl` retains cgroup/process
  counters; topic config snapshots, restart verification and cleanup results
  preserve scenario evidence.
- Summaries use producer start/end timestamps. Approximate CPU/I/O windows (0.5-second sampling delay plus collection overhead)
  bracket the trial with samples and disclose extra boundary time. Trial p50/
  p95/p99 values are retained; summaries' median trial percentiles are not
  pooled message percentiles. `memory.peak` is cumulative, not per-trial.
- `pipeline/run-1` and `pipeline/run-2`: retained failed explorations. Neither
  establishes a complete pipeline pass. `pipeline/run-3` contains complete unchanged
  processing-time business delivery evidence; its overall restart check failed.
  Independent business and checkpoint supplements retain the additional checks.
  The separately labelled recovery-only diagnostic tests recovery without claiming
  another full session/pipeline acceptance run.

Exploratory overlapping standalone trials and interrupted runs must be excluded
from the accepted comparison. Retained failures are diagnostic evidence, never
substituted for successful delivery or restart verification.

## What delivery and persistence evidence establish

The synthetic verifier reads every expected sequence from a dedicated topic,
checks hashes, keys, partition placement, duplicates and stable final watermarks,
and reports zero remaining snapshot lag on success. Production timing ends before
verification starts. Logical payload bytes/s does not mean compressed network or
physical disk bytes/s. The full pipeline verifies actual application IDs through
raw/unified logs and FlareDB, plus profiles, session counts and real Query API
subscriptions. Counters from the backfill application alone cannot prove delivery.

Stock dev-container bypasses fsync; only the explicitly durable profile is a
matched stable-write reference. An orderly restart tests retained data, not
power interruption, interrupted-write recovery or a second disk copy. Disk
threshold pressure tests admission, not real ENOSPC. Shared host load and short
bursts limit CPU/performance conclusions; the raw samples remain authoritative.
