# KAS-11 final independent resource review

**No resource blocker remains for the final finite F5 foundation fixture.** All four corrected `*-r2` trials pass the independently recomputed idle/load duration and sampled RSS gates, show no growing Rust RSS envelope after warmup, finish with zero resource credits and joined workers, and establish container absence. This signoff covers the two-owner private-protocol/scratch-I/O fixture only; it is not full broker footprint, Kafka compatibility, power-loss durability or comparative performance qualification.

Detailed independent calculations, input hashes, exact source/artifact references, phase/cgroup breakdowns, thread-name maxima, and paired process observations are preserved in [resource-review-final.json](resource-review-final.json). Original failed attempts remain untouched and separately reviewed in [resource-review.md](resource-review.md).

| Final profile | Independently sampled load, seconds | Idle CPU, one core | Loaded + pressure RSS maximum, MiB | Post-warmup RSS median, MiB | RSS slope, bytes/s | Peak process threads / FDs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| native-768-r2 | 603.038 | 0.00% | 2.246 | 2.125 | +0.408 | 14 / 22 |
| polling-768-r2 | 603.030 | 0.00% | 2.164 | 2.051 | +0.025 | 10 / 24 |
| native-1024-r2 | 603.036 | 0.00% | 2.188 | 2.102 | +0.111 | 12 / 22 |
| polling-1024-r2 | 603.040 | 0.00% | 2.082 | 2.000 | -0.495 | 10 / 24 |

Every idle span exceeds 31 seconds. CPU is independently recomputed from live Rust child `utime + stime` at 100 ticks/s divided by the samples' monotonic time span. The process thread-group counter excludes Python collector CPU. RSS is sampled Rust `VmRSS`, not an assertion about every instantaneous peak.

The final two-thirds of loaded samples are the post-warmup comparison. In all four profiles, cycle 2 and cycle 3 RSS medians are **exactly equal**, and cycle 3's maximum is no higher. The repeating envelope spans 60–64 KiB, with unchanged cycle-end RSS or a decrease. The three small positive OLS slopes do not coincide with rising medians or peak envelopes. This supports a plateau for the measured workload; no arbitrary growth allowance or slope threshold was introduced. Raw phase samples remain available for inspection.

Cgroup memory includes both processes, kernel memory and file cache. It therefore should not be read as Rust process RSS. Paired read-only observations around 143 and 584 seconds directly measured anonymous resident memory:

| Profile | Collector `RssAnon` increase, MiB | Rust `RssAnon` change, KiB | Cgroup `anon` increase, MiB |
| --- | ---: | ---: | ---: |
| native-768-r2 | +7.262 | -4 | +7.043 |
| polling-768-r2 | +7.051 | -4 | +7.195 |
| native-1024-r2 | +7.258 | 0 | +7.047 |
| polling-1024-r2 | +7.094 | 0 | +7.211 |

Collector file-backed RSS stays exactly unchanged at both endpoints; its anonymous growth explains the dominant increasing user-space footprint while Rust anonymous RSS is stable. This matches the bounded collector's retained per-sample dictionaries. The observer's own anonymous RSS was measured and changes by about -0.21 MiB. Cgroup `memory.stat` flush/accounting and multiple processes' mappings are not exactly additive; these paired observations isolate the dominant cause, not every byte over the full run. The full collector-RSS time series was not collected. The read-only observer also temporarily adds resources to the same cgroup, so cgroup maxima include that diagnostic perturbation. All program text, timestamps, verified unique names/labels and process/cgroup measurements are in the JSON review.

The native thread totals include `iou-wrk-*` kernel workers: the raw series observe up to four simultaneously in each native profile. Both modes observe exactly two explicit Compio helpers, one global CPU worker and two shard threads; remaining `foundation_qual` threads belong to the fixture supervisor/clients. One explicit helper per owner is not a total Linux process-thread ceiling.

Independent final checks also establish:

- Exact one-CPU quota and requested 768 MiB/1 GiB cgroup limits; no OOM event delta.
- Both actual owner drivers match the requested mode and their thread identities differ. Their final helper pools are closed, healthy and empty after real joins; lifecycle is Joined with no live runtimes or failure.
- All eight named memory pools and 22 count dimensions have the pinned configured caps, bounded high-water marks and zero final usage.
- Ordinary cancellation publishes successful results for both owners, separately from the exact shutdown sequence accepted by owner mask 3. Accepted and terminal operation totals agree.
- The oracle checks 1,024 written slots per profile. Independently regenerating every complete record from the final expected sequences and original command/target metadata reproduces all 16 recorded actual scratch-file SHA-256 hashes.
- All four wrapper exits are zero, collector errors are empty, source and binary hashes match before/after and the current frozen files, and owned-container removal/absence are verified. Every profile uses static artifact SHA-256 `1e2dc420581f8552d033fa032d0ede1a54de0e3d26dd0bd1c298146983c71648`.

The original reporting-variable bug and original polling-768 cancellation failure remain failed historical evidence. Corrected fresh runs supply this signoff; the originals were neither relabelled nor used as accepted trials.
