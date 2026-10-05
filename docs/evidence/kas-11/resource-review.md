# KAS-11 independent resource-series review

The four original series show a small, repeating Rust process footprint through more than ten minutes of real routed fixture load. They are **failed diagnostic attempts**, not completed KAS-11 acceptance: all four wrappers failed a harness cgroup-limit reporting bug, and `polling-768` also failed its ordinary cancellation completion gate. Corrected trials and review remain required. The originals have not been rewritten.

The complete recomputed figures, raw-file SHA-256 hashes, original source/artifact hashes, terminal counters and late owned-container observations are in [resource-review.json](resource-review.json). Inputs are each profile's original `stdout.txt` and `verification.json`.

| Original profile | Sampled load seconds | Idle CPU, one core | Maximum loaded Rust RSS, MiB | Post-warmup median RSS, MiB | Post-warmup RSS slope, bytes/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| native-768 | 604.787 | 0.00% | 2.105 | 2.090 | -1.760 |
| polling-768 | 604.816 | 0.00% | 2.059 | 2.047 | +1.674 |
| native-1024 | 604.797 | 0.00% | 2.152 | 2.145 | +0.256 |
| polling-1024 | 604.795 | 0.00% | 2.000 | 1.988 | -0.869 |

Each idle span exceeds 31 seconds. CPU is recomputed from the first and last live child samples as `100 × delta(utime + stime) / SC_CLK_TCK / delta(monotonic)`, using Linux's 100 ticks/s. `/proc/<child>/stat` covers the Rust thread group, excluding Python collector CPU. RSS is sampled child `VmRSS`; these are sampled maxima, not claims about every instantaneous allocation.

Post-warmup means the final two-thirds of loaded samples, excluding gaps and pressure. In **every** original profile, cycle 2 and cycle 3 RSS medians are exactly equal, and cycle 3's RSS maximum is no higher. Their repeating post-warmup minimum-to-maximum envelope is 64 KiB. Small positive least-squares slopes in two runs do not accompany an increasing cycle median or peak envelope. This supports a process-RSS plateau for this bounded workload without introducing an arbitrary allowed-growth tolerance. It does not establish bounds for future codec, log, catalog or broker workloads.

Cgroup memory is a different measurement:

| Original profile | Post-warmup cgroup memory start → end, MiB | Anonymous start → end, MiB | File cache start → end, MiB |
| --- | ---: | ---: | ---: |
| native-768 | 26.20 → 33.70 | 16.16 → 22.41 | 7.94 → 8.61 |
| polling-768 | 18.59 → 26.19 | 15.68 → 22.15 | 1.41 → 2.07 |
| native-1024 | 19.58 → 26.84 | 16.16 → 22.39 | 1.58 → 2.45 |
| polling-1024 | 18.42 → 28.57 | 15.67 → 22.12 | 1.01 → 4.42 |

Cgroup anonymous memory grows while Rust RSS remains in the same repeating envelope. The collector stores bounded dictionaries for every sample and therefore adds history throughout the run. At 02:49:59–02:50:00 UTC, an independently authorized read-only observation measured Python collector RSS at 26.27–26.67 MiB and its Rust child at 1.99–2.14 MiB in all four uniquely owned containers. This directly establishes substantial collector overhead late in the run. Attribution of the **whole historical** anonymous-memory increase to that collector is an inference: the original series did not continuously sample collector RSS or each process's `RssAnon`. Collector RSS also contains file-backed mappings and is not additive with cgroup `anon`.

Those late observations verified the exact container name and ownership label with `podman inspect` before `podman exec <verified-id> python3 -c <read-only-program>`. The program read `/proc/1/status`, PID 1's child list and child status, plus `/sys/fs/cgroup/{cpu.max,memory.max,memory.current,memory.stat}`; it did not alter the fixture or source. The transient observer itself consumes cgroup resources, so its cgroup snapshot can exceed adjacent unperturbed collector samples. A second attempt to read `RssAnon`/`RssFile` lost the race with normal cleanup; its failed commands are retained and provide no measurement.

All four original resource-only checks independently satisfy the sampled idle/loaded caps and duration; no OOM event delta was recorded and cleanup established absence. This does **not** turn their wrapper failures into passes. The reporting bug reused `limits` for the resource schema before emitting it as the actual cgroup limits; the corrected harness now uses `cgroup_limits`, with a preserved regression that executes both the real schema loop and emitted report. The separate `polling-768` failure has selected owner mask 3 and four cancellation terminals but only one completed cancellation, so it remains a genuine failed workload check pending the fixture correction and fresh trial.

The original polling series peak at 10 process threads and 24 FDs; native peaks at 13–14 threads and 22 FDs. Both modes observe exactly two explicit `compio-helper-0` workers, one CPU worker and two shard threads. Native also observes up to four `iou-wrk-*` kernel workers. The explicit one-helper-per-owner policy is therefore not a total process-thread ceiling.

Final qualification signoff is pending the four corrected full series and any remaining independent regression failures.
