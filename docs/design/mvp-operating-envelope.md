# MVP operating envelope

KAS-2 measures the pinned Redpanda/Arcstream reference and sets acceptance
criteria for the future Kascada broker. Kascada remains a library scaffold;
none of the targets below is an implemented capability. This envelope covers
one broker with local disk, one CPU quota and three-partition topics. Replication,
tiering and broad Kafka compatibility remain future work.

## Reference and measurement boundaries

The reference is Redpanda v24.3.7, image
`075dbe36397d3a1c0a8e52764f1b835f7d0a1c71767bb917d3bbb5f25ec7ab54`,
with the exact application images from [MVP compatibility](mvp-compatibility.md).
Hardware and filesystem details are in
[the host manifest](../evidence/kas-2/host-manifest.json): an i5-8259U,
four physical/eight logical CPUs, about 31 GiB RAM, and a Crucial P1 NVMe SSD.
Disposable named data volumes use the host Btrfs filesystem with zstd compression.
This is a shared developer machine with unrelated workloads. A CPU quota is not
an exclusive core. Results establish a local reference, not hardware-independent
capacity or dedicated-machine peak performance.

Both standalone profiles use one CPU quota, a 768 MiB cgroup memory limit and
512 MiB Redpanda heap. They run sequentially with fresh topics and data volumes.
The complete application pipeline runs separately with its stock broker settings;
its session-timer wait and later session/restart stages overlap some standalone
measurements. Resource
samples retain host load so this interference remains visible.

| Profile | Persistence before acks=all, RF=1 | Use |
| --- | --- | --- |
| Stock dev-container | `unsafe-bypass-fsync=true`, topic write caching enabled; no promised per-request stable-storage barrier | Current development deployment context |
| Durable reference | `unsafe-bypass-fsync=false`, cluster default and topic `write.caching=false` | Reference for Kascada durable acknowledgements |

In this version, dev-container explicitly sets fsync bypass. Turning off write
caching alone does not repair that bypass. The actual process arguments and
configuration are preserved for each run. Read the pinned
[mode implementation](https://github.com/redpanda-data/redpanda/blob/v24.3.7/src/go/rpk/pkg/cli/redpanda/start.go)
and [storage appender](https://github.com/redpanda-data/redpanda/blob/v24.3.7/src/v/storage/segment_appender.cc).
The durable reference assumes the filesystem/device honors synchronization.
An orderly process restart cannot establish power-loss safety or protection
against loss of the only disk. RF=1 provides no second copy.

The checked-in Compose value `--memory 512M` is a heap request, not total process
memory. A separately tested strict 512 MiB cgroup with that heap failed startup
with insufficient physical memory, without an OOM kill; see
[the startup result](../evidence/kas-2/512m-startup.json). The 768 MiB fixture is
an observed test configuration, not a supported production minimum.

## Workloads and independent verification

The standalone Rust probe uses rdkafka 0.39/librdkafka 2.12.1, acks all,
idempotence disabled and a five-second message timeout. It is a synthetic
surrogate, not the unchanged application producer. Each deterministic JSON
payload is exactly 1,024 bytes, with variable padding; compression ratios and
CPU costs differ from real Arcstream payloads.

- Serial trials await one delivery at a time: 1,000 records, no compression,
  5 ms linger, 1,000,000-byte batch cap. Run three repetitions.
- Uniform bulk trials admit up to 10,000 simultaneous records and 32 MiB of
  payload/key bytes: 100,000 records, LZ4, 100 ms linger and the same batch cap.
  Run three repetitions. Librdkafka overhead is additional to the admission cap.
- A skew trial forces 90% of selections to partition zero, then distributes the
  remainder across all three partitions; the resulting share is approximately
  93.3%, not exactly 90%.

Delivery callback latency starts when librdkafka accepts a message and ends when
the application observes its delivery result. It includes batching and scheduling,
not just network or disk latency. Rates divide independently verified records
and logical payload bytes by production time through the final delivery result.
A separate consumer then checks every sequence, payload hash, key and partition
against a finite high-watermark snapshot, including final watermark stability,
missing/duplicate/corrupt records and final lag. This avoids claiming success
from producer counters or dropped futures. These throughput trials have no
concurrent verifier; the full pipeline supplies the concurrent-consumer scenario.

CPU, RSS, cgroup memory, network and block-I/O counters use a 0.5-second
sampling delay; collection overhead increases the actual spacing. Production timestamps separate production from topic creation and
verification. Short bursts have too few samples for precise CPU attribution;
bracketing samples explicitly report boundary padding. Cgroup `memory.peak`
is lifetime cumulative, RSS and cgroup memory are different measures, and
block counters can account for multiple stacked devices. Keep the raw counters
with summaries rather than treating these as exact physical disk throughput.

## Measured standalone results

The table below retains the original KAS-2 shared-host measurements. The dated
[KAS-13 evidence map](../evidence/kas-13/README.md) records the newer matched
light-load comparison separately; no earlier failure or observation is erased.

Each row summarizes three completed, independently verified trials with the
corrected 1,000,000-byte request and batch limits. ACK columns are the median
of the three trial percentiles, not pooled message percentiles. All normal trials
delivered and verified their requested counts with zero missing, duplicate or
corrupt records and zero lag at the final stable snapshot.

| Profile / workload | Verified records/s median (range) | Logical MiB/s median | ACK p50 / p95 / p99, ms | Trial p99 range, ms |
| --- | --- | --- | --- | --- |
| Stock / serial | 155.8 (134.3–162.2) | 0.152 | 5.69 / 8.72 / 20.06 | 12.27–35.53 |
| Stock / bulk | 129,980.6 (93,934.0–137,917.3) | 126.934 | 43.43 / 64.55 / 107.32 | 103.48–141.92 |
| Durable / serial | 41.1 (36.1–44.0) | 0.040 | 10.83 / 102.14 / 216.07 | 172.00–219.80 |
| Durable / bulk | 21,932.8 (20,777.2–32,515.7) | 21.419 | 347.53 / 684.34 / 719.78 | 696.25–805.47 |

These finite closed-loop bursts measure producer throughput under the declared
settings, not maximum broker capacity. Host contention is substantial and changes
over time; samples include load averages above 40 on eight logical CPUs during
later measurements. CPU quota does not isolate scheduling or disk contention.
Do not attribute all stock/durable differences to fsync or treat these values as
portable capacity promises. Recheck matched profiles on a quiet host before
making a runtime or release-performance decision.

The 2026-10-08 KAS-13 follow-up completed three interleaved fresh stock/durable
pairs with the same pinned image and exact probe binary, client settings and
one-CPU/768 MiB resource limits. Sampled one-minute host load was 0.85–2.35 on
eight logical CPUs, without exclusive resource reservation. All normal serial
and bulk deliveries and independent verification passed, with zero missing,
duplicate or corrupt records. Every fixture preserved an early failed restart
readback and its later successful bounded retry; all six fixture processes
exited 0 with successful cleanup. Durable serial median was 127.56/s
(127.43–127.88), and median trial p99 was 9.18 ms. Durable bulk median was
182,172/s (174,160–186,860), with median trial p99 112.38 ms (111.21–113.13).
N=3 finite bursts do not establish maximum capacity or a portable guarantee.
The historical loaded-host bulk latency and newer light-load results cannot be
attributed to load alone by an uncontrolled cross-date comparison. See the
current evidence map and raw manifests/results for exact provenance and limits.

An earlier probe accidentally set `message.max.bytes` near 66 KiB, constraining
bulk batches despite requesting a 1 MB batch cap. Those internally matched runs
are retained in `stock-capped-message-diagnostic` and
`durable-capped-message-diagnostic`, excluded from this comparison. The corrected
configuration and actual ClientConfig have independent review and a regression
check. Both selected profiles use the same corrected binary hash.

Production-bracketing resource samples follow. They include approximately
0.3–1.3 seconds of boundary padding, sometimes including neighboring verifier
activity. CPU and I/O are approximate; no rate is inferred from these counters.
RSS maxima occur later after earlier datasets have populated caches. Charged
writes sum cgroup device accounting and may count stacked devices. Network
counters include loopback and all namespace traffic, including forwarded requests
and replies; loopback RX and TX can count the same traffic, and boundary padding
can include consumer readback. They are not exact Kafka wire or physical disk
bytes. Per-interface/raw device counters remain in the evidence.

| Profile / workload | CPU % of one core, approximate range | Max sampled RSS / cgroup memory, MiB | Charged writes/trial, MiB | Namespace RX/trial, MiB |
| --- | --- | --- | --- | --- |
| Stock / serial | 5.5–6.0 | 396.3 / 351.4 | 1.76–1.79 | 1.29–2.35 |
| Stock / bulk | 32.2–36.9 | 429.8 / 373.1 | 84.39–84.39 | 84.60–145.21 |
| Durable / serial | 2.7–2.7 | 405.8 / 313.9 | 4.95–4.98 | 1.30–2.22 |
| Durable / bulk | 9.3–10.4 | 436.9 / 344.4 | 84.23–84.29 | 91.01–103.98 |

Stock idle after the first five samples used 0.38% of one core, with 206.6 MiB maximum sampled RSS and 151.2 MiB cgroup memory, over 26.2 seconds of the 30-second capture. Sampled block-write delta was zero.

Durable idle after the first five samples used 0.23% of one core, with 213.1 MiB maximum sampled RSS and 129.9 MiB cgroup memory, over 22.9 seconds of the 30-second capture. Sampled block-write delta was zero.

RSS and cgroup values have different accounting scopes. These idle observations
do not by themselves pass the proposed future 30-second post-warmup gate.

Librdkafka statistics are enabled every 100 ms in both selected profiles. Serial
windows report one message and about 1,102 batch bytes, with HDR percentile
rounding. Corrected bulk windows reach 959 messages and about 845 kB (825 KiB)
batch bytes; partial windows are smaller. In stock bulk, window p50 estimates
range from 727 to 959 messages; durable partial windows extend lower. The 100 ms
linger is a maximum buffering delay, not a required delay when a batch fills.
These are bounded per-topic rolling HDR estimates across partitions, not exact
wire lengths or broker disk segments. Window percentiles cannot be combined
into a whole-run percentile; raw windows retain min/max/avg/p50/p95/p99.

| Profile | HTTP ready after orderly restart | All 100k skew records independently reverified | Retained early metadata failures |
| --- | --- | --- | --- |
| Stock | 2.16 s | 8.25 s including readback | 1 |
| Durable | 2.18 s | 16.98 s including readback | 2 |

Early metadata requests returned `UnknownTopicOrPartition`; every failed attempt
and successful bounded retry is retained. HTTP readiness and verified readability
are distinct. The latter timing includes a full 100k-record readback, not just the
instant when the first partition became readable. Data-directory sizes include
preallocation and internal logs; see the captured apparent/allocated sizes.

## Pressure and failure measurements

The durable fixture ran a continuous 100,000-record burst with its CPU quota
reduced to 0.01 cores, a 1,000-record admission window and the same 32 MiB byte
cap. Production lasted 85.03 seconds: 1,176 verified records/s, no failed
deliveries, p50/p95/p99 ACK latency 771/1,657/2,299 ms and maximum 3,217 ms,
within the unchanged five-second timeout. Readback under quota and an independent
replay after restoring one CPU both passed. This exercises closed-loop admission
and CPU throttling, not an open-loop arrival-rate or peak-capacity guarantee.

Production-bracketing samples used about 0.986% of one core, roughly 98.6% of
the deliberately reduced quota, with 774 throttled periods in that bracket. Maximum sampled RSS
was 503.5 MiB and cgroup memory 583.1 MiB, below the 768 MiB cap, with no OOM
kill. Approximate charged writes were 84.5 MiB and namespace RX 85.4 MiB during
the bracketed production window. The complete quota interval lasted 152.74
seconds including setup and verification; its 1,311 throttled periods must not
be presented as production-only counts. See raw counter deltas and timestamps.

For disk admission, a topic was created first, then only this broker's
`storage_min_free_bytes` was raised from 10 MiB to `2**60`, above its own free
space. The actual node metric `redpanda_storage_disk_free_space_alert` became 2
(degraded). After allowing cached health to propagate, one Produce failed after
about the five-second message timeout: zero delivered, one delivery error and
one missing expected record. No successful ACK was observed for that rejected
write. Restoring 10 MiB changed the metric to 0; a new write succeeded and
previously acknowledged skew data passed a full 100,000-record replay.

This tests low-space admission without filling the host disk, not actual ENOSPC,
partial writes or power loss. Cluster `Healthy: true` persisted throughout: in
this pinned version that overview does not include disk-space admission. Use the
[public disk metric](https://github.com/redpanda-data/redpanda/blob/v24.3.7/src/v/storage/probe.cc)
and [Produce admission check](https://github.com/redpanda-data/redpanda/blob/v24.3.7/src/v/kafka/server/handlers/produce.cc),
not overall cluster health. The earlier metric-selection failure is retained in
the capped diagnostic fixture and is not counted as a successful rejection test.

Lifetime cgroup memory peaks were 592.7 MiB stock and 593.8 MiB durable;
`memory.events` recorded zero OOM kills. These are whole-fixture peaks, not
per-trial peaks. Both selected standalone fixtures completed and removed their owned resources
with no cleanup errors. The complete standalone profile is not the full
application restart result described below.

## Unchanged application pipeline

The pinned application images ran with unchanged code, serializers and Kafka
client settings against fresh Redpanda state. This provides real application
delivery evidence, separate from the synthetic performance probe:

| Phase | Independently verified raw / unified / FlareDB event IDs | Raw payload bytes / size range | Producer wall time |
| --- | --- | --- | --- |
| Finite historical backfill | 14,523 / 14,523 / 14,523 | 6,362,699 bytes; 408–455 bytes/record | 2.89 seconds |
| Normal producer | 222 / 222 / 222 | 94,650 bytes; 416–436 bytes/record | 78.32 seconds including startup/stop; requested active interval 65 seconds |

These wall times include fixture/application work and are not producer ACK or
saturation benchmarks. The backfill application's reported count matched raw IDs
independently; its dropped delivery futures are not accepted as proof on their
own. Raw keys equal tenant IDs, record timestamps match UTC event time and unified
output preserves tenant/time values.

All 373 raw session IDs closed with exact event counts and appeared in FlareDB;
all 294 expected tenant/canonical profile identities appeared in the profile topic
and database with correct keys. Real Query API subscriptions delivered event and
profile messages without errors before deliberate Query API restart, and the
existing GraphQL business query returned the complete 14,745 event aggregate.
The pinned Flink image uses a **30-minute processing-time** session timer; its
bytecode differs from the current event-time source. The actual idle wait was
2,029 seconds including monitoring overhead. No clock changes, shortened timers
or diagnostic events were used.

Query group committed-offset lag was zero after both phases. After normal input,
Flink committed-offset snapshots showed lag 37 for identity resolution, 20 for
profile updates and zero for sessionization, while all event IDs had already
arrived downstream. Checkpoint/commit lag is not the same as unread event lag.
The standalone verifier separately reports exact zero finite-snapshot read lag.

**The full run is `failed_checks`, not a complete restart pass.** Broker readiness
returned in 5.12 seconds; raw and database IDs survived restart and all topic
high watermarks were retained. After TaskManager restart, independent checkpoint
restored counters were 3/3/4, with 37 completed checkpoints per job and zero failed
checkpoint counts. At the final 45-second observation, however, Profile Updater
was `RESTARTING` and the other jobs' tasks were `INITIALIZING`. Checkpoint
restoration and retained data do not prove stable job recovery. Cleanup removed
all owned resources without error before later stability could be observed.

See the [pipeline instructions](../evidence/kas-2/pipeline/README.md),
[run summary](../evidence/kas-2/pipeline/run-3/summary.json),
[independent business check](../evidence/kas-2/pipeline/run-3/post-timer-independent-business-check.json)
and [post-restart checkpoint evidence](../evidence/kas-2/pipeline/run-3/independent-post-restart-checkpoints.json).
A separate fresh recovery-only diagnostic preserved all event IDs and briefly
observed all six tasks RUNNING for 20 seconds at about 53 seconds after
TaskManager restart. A later observation found all three jobs RESTARTING again.
Its exception metadata includes `NoResourceAvailableException`; this is an
observed class, not an established cause of the original run's instability.
This diagnostic did not wait for session timers and cannot establish full-pipeline
acceptance. Those historical runs left stable recovery unresolved; separate runs
or brief snapshots cannot be stitched into a passing full run. The completed
KAS-13 fixture below supplies new scoped recovery evidence. See the diagnostic's
[summary and audit evidence](../evidence/kas-2/pipeline/README.md).

## Product acceptance budgets

These are proposed engineering gates for the MVP, grounded in the reference
fixture and desired workload. They must be exercised against a real broker;
they are not forecasts of Kascada performance. KAS-13 records feasibility and
concrete options; changing a product gate requires an explicit user decision
with evidence and review, never silent relaxation to close a ticket.

| Dimension | MVP gate |
| --- | --- |
| Deployment | One CPU quota, broker cgroup limit 1 GiB; additionally repeat matched performance comparison at the reference's 768 MiB cap |
| Idle | After readiness, at least 30 seconds: mean CPU ≤2% of one core, sampled process RSS ≤256 MiB |
| Memory under load | No OOM kill; bounded queues by both records and bytes; no growing memory trend during a minimum ten-minute sustained-load acceptance run |
| Normal serial capacity | At least 135 independently verified 1 KiB records/s in the serial surrogate, with zero delivery/verification errors; unchanged producer and downstream pipeline also pass |
| ACK latency | At the normal one-CPU budget, p99 ≤500 ms and ≤2× the matched durable Redpanda p99 for each corresponding workload; existing five-second client timeout remains unchanged |
| Bulk throughput | Median verified records/s and logical payload bytes/s ≥1.0× the matched durable Redpanda median across at least three completed exit-0, independently verified repetitions; zero delivery/verification errors across the acceptance run |
| Read lag | Zero remaining lag at the stable finite verification boundary; during sustained pipeline load, report lag over time and require it to drain to zero after input stops |
| Restart | Ready within 30 seconds for this bounded fixture; all previously acknowledged durable records independently readable, with no missing/corrupt records |
| Overload | Bounded admission and request lifetimes, explicit errors/timeouts, no OOM; after load stops, admitted work finishes or returns an explicit failure within the existing client timeout contract |
| Low free disk | Reject new durable writes before safety reserve exhaustion, acknowledge no failed write as successful, preserve readable accepted data, and recover admission after space is restored |

The 135/s serial gate comes from the current source's default 3.2 million events
per day: 37.037/s base, normalized raised-cosine peak `1/0.55`, maximum drift
`√3` and jitter `1.15`, yielding about 134.132/s. Tenant spikes reweight selection
rather than multiply the global target. These are controller targets from the
checkout, not observed offered traffic or a proven source mapping to the pinned
image. Serial capacity of 135/s implies mean completion below about 7.4 ms,
before other producer work; the ACK p99 gate alone does not guarantee it.

A failed acceptance trial remains a failed run even when excluded from performance
medians; rerunning cannot erase it. Restart comparisons record retained data size
and partition count alongside readiness time.

The 1 GiB product cap allows headroom beyond the tested 768 MiB fixture. The
idle caps provide modest headroom above the stock idle observation. Relative
throughput gates express the product's efficiency goal, rather than infer a
universal absolute rate from this shared host. Future comparisons should
interleave matched profiles on a quiet machine, disclose uncertainty and rerun
when hardware, payloads, durability or client versions change.

## Decisions still required

- The proposed 135/s serial gate exceeds all three newer light-load durable
  trials (127.43–127.88/s), requiring about 5.84% above their median. The 500 ms
  ceiling fits those new bulk trials but missed every historical loaded-host
  durable bulk trial. The user retained 135/s and 500 ms as deliberate
  desired gates during resumed KAS-13 qualification; the measured gap remains
  explicit. These are neither
  Kascada results nor portable release guarantees. Synchronization and unchanged
  client semantics take precedence; no budget adjustment is implemented.
- The final KAS-13 reference fixture passed scoped all-three-job recovery and
  fresh business output checks, including 128 fresh post-restart sessions in
  Kafka and FlareDB after the unchanged 30-minute timer. All jobs restored
  checkpoints, completed further checkpoints and stayed healthy at 61 timer
  observations. Historical run-3 remains failed and recovery-diagnostic-1
  remains unstable; neither historical failure was reproduced, and missing
  full root-cause responses cannot be reconstructed. Initial sessions closed
  before restart, leaving outstanding open-session/timer replay unverified.
  This does not establish Kascada compatibility or waive unchanged clients.
- The storage/durability design must establish synchronization and recovery
  ordering, including interrupted writes and lost replies. These reference
  restarts do not validate Kascada's future crash or power-loss contract.
- Runtime evaluation must demonstrate bounded cross-shard admission with two
  workers even though this reference uses one worker. Include producer and
  consumer buffers, decompression, metadata and shutdown work in memory budgets.
- Queue sizes, safe free-space reserve and retention/disk sizing require the
  storage design. The probe's 32 MiB client admission cap is a test parameter,
  not permission for each broker connection or partition to allocate that much.
- A true ENOSPC/fault-injection test needs an isolated bounded filesystem. The
  reference admission test changes the broker's own free-space threshold and
  does not fill the developer host's disk.
- This ticket's finite measurements cannot substitute for the ten-minute
  sustained-load and longer retention/recovery gates on the implemented broker.
  Session timer waiting is application semantics, not evidence of saturation.

The subsequent user instruction for resumed KAS-13 qualification retains the
135/s serial and 500 ms p99 targets unchanged. The measured durable serial
reference gap remains evidence to assess against those targets, without lowering
them or changing durability or client settings.

On 2026-10-09 Jason explicitly accepted the completed KAS-13 recovery evidence
with the historical failure unreproduced and cause unknown, replacing the
requirement to reconstruct that historical cause. The original failed/unstable
artifacts remain unchanged. This acceptance retains the scoped limits, including
unverified outstanding open-session state/timer replay, and does not establish
Kascada compatibility or performance.
