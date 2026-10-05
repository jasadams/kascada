# Kafka delivery and verification probe

This is a synthetic surrogate, not the unchanged Arcstream producer. It uses
rdkafka 0.39.0 and bundled librdkafka 2.12.1 with `acks=all`, idempotence disabled,
and the same 5-second message timeout. Serial mode permits one delivery at a time
and defaults to 5 ms linger. Bulk mode permits bounded concurrent deliveries and
defaults to 100 ms linger and 1,000,000-byte batches. Set `--compression lz4`
explicitly for the backfill-like profile.

Build with `cargo build --release --locked --manifest-path tools/benchmark/client/Cargo.toml`.
Requires a C/C++ toolchain, CMake and zlib development files. The upstream bundled
CMake configuration also includes curl headers even with CURL disabled; install
curl development headers, or supply official curl headers through `CFLAGS=-I...`.
No system librdkafka is linked.

Use a newly provisioned dedicated topic with exactly the requested partition
count, no transactions/compaction/retention eviction, and no other producers:

```sh
tools/benchmark/client/target/release/kascada-kafka-probe \
  --brokers localhost:19092 --topic probe-serial-001 --run-id serial-001 \
  --mode serial --records 2000 --partitions 3 --payload-bytes 1024

tools/benchmark/client/target/release/kascada-kafka-probe \
  --brokers localhost:19092 --topic probe-bulk-001 --run-id bulk-001 \
  --mode bulk --records 20000 --partitions 3 --payload-bytes 1024 \
  --compression lz4 --max-inflight 10000 --max-queue-bytes 67108864
```

The exact-size JSON has a run ID, sequence, tenant and event type, plus variable
hexadecimal padding. This is deterministic synthetic data; it does not reproduce
Arcstream's full schema, key partitioner, payload distribution or compression
ratio. Each record has a deterministic tenant key, and partitions are explicitly
selected. `--skew 0.9` forces approximately 90% to partition zero, then uniformly
distributes the remainder across all partitions (including zero).

All delivery futures are checked. Admission is bounded by both message count and
payload+key bytes. Librdkafka has corresponding queue limits; these limits do not
include every allocator/protocol overhead. The tool caps expected records at
1,000,000, frame payloads at 16 MiB and queue admission at 1 GiB.

After production timing ends, a separate manually assigned read-committed
consumer reads from the earliest offsets to captured high-watermark snapshots.
It regenerates expected payloads, compares SHA256 hashes, validates keys and
partitions, and checks every sequence for missing/duplicate/unexpected/corrupt
records. The verifier checks the actual partition count and requires final
watermark samples to match the initial earliest/end offsets; changes invalidate
the dedicated-topic scope. Payloads are not written to disk. A clean result requires all expected
records, no anomalies, successful deliveries and a complete snapshot read.
`--verify-only` rechecks an existing dedicated topic with the same run ID and
payload/partition parameters; it does not provide production timing.

Production also records up to 1,024 nonempty librdkafka statistics windows at a
100 ms interval. Per-topic batch-count and batch-byte min/max/avg/p50/p95/p99 are
rolling HDR estimates across partitions, not captured wire or stored log batches.
Window percentiles cannot be averaged into a global percentile. A short wait for
the final window happens after production timing; dropped windows are reported.
Statistics instrumentation changes the client binary, so compare profiles using
the same executable hash and exclude earlier uninstrumented trials.

JSON reports configuration/library versions, production start/end UNIX nanoseconds,
elapsed production time, accepted/
delivered/error counts, independently verified records/s and payload bytes/s,
delivery callback latency percentiles, observed payload sizes and partition
counts, plus per-partition read positions, snapshot/live ends and lag. Callback
latency starts at librdkafka admission and ends when the application observes
completion; it is not wire round-trip or broker synchronization latency. Reported
rates divide independently verified records/bytes by production elapsed, excluding
verification itself. Verification runs after production to avoid adding concurrent
consumer load to that measurement. Verification offset snapshots are taken per
partition, not atomically across the topic. It is not a power-loss durability test.

Exit status is 0 on a clean result, 2 on delivery/verification anomalies, and
nonzero with an error on invalid arguments or setup failures. Capture stderr
separately from JSON. Run `cargo test --locked --manifest-path
 tools/benchmark/client/Cargo.toml` for verifier corruption/duplicate checks.
