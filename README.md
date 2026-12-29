# Kascada

A single-node, Kafka-compatible message broker written in Rust. Existing Kafka
clients connect to it unchanged. It is built to be small and easy to read, and
to grow into a fuller Kafka replacement over time.

The first target is [Arcstream](https://github.com/jasadams/arcstream): its whole
pipeline (Flink jobs, Rust producers and consumers, FlareDB ingestion) runs on
Kascada in place of Redpanda. See [Running Arcstream on Kascada](#running-arcstream-on-kascada).

## Quick start

```sh
cargo run --release -- serve --data-dir ./data --listener 0.0.0.0:9092=localhost:9092
```

or with Docker:

```sh
docker build -t kascada .
docker run -p 9092:9092 -v kascada-data:/data kascada
```

Point any Kafka client at `localhost:9092`. The image's health check is
`kascada probe HOST:PORT`: see [Health check](#health-check).

## What it supports

| Area | Details |
| --- | --- |
| Produce | Record batches stored exactly as sent (any compression), acks 0/1/all, idempotent producers with duplicate detection |
| Fetch | Long polling (`fetch.min.bytes` / `fetch.wait.max.ms`), byte limits, read_committed |
| Offsets | Earliest, latest and timestamp lookups |
| Log directories | DescribeLogDirs: partition sizes, and a storage error while writes are failing |
| Topics | Auto-creation, CreateTopics, DeleteTopics; `retention.ms`, `retention.bytes`, `segment.bytes`, `segment.ms`, `max.message.bytes` |
| Consumer groups | JoinGroup, SyncGroup, Heartbeat, LeaveGroup, DescribeGroups, ListGroups |
| Committed offsets | OffsetCommit / OffsetFetch for group members and for consumers that assign partitions themselves (Flink) |

The exact API versions are in [`src/handlers/mod.rs`](src/handlers/mod.rs).

**Not supported yet.** Each fails clearly instead of pretending:

- Transactions: transactional producers are refused.
- Compaction: `cleanup.policy=compact` is refused.
- Replication and multiple brokers.
- TLS and SASL.
- Static group membership: the API versions that carry `group.instance.id` are not offered.
- Fetch sessions: clients fall back to full fetch requests.
- Config APIs such as DescribeConfigs and AlterConfigs.

## Durability

- With `--fsync true` (the default), every produce and offset commit is written
  and fsynced before it is acknowledged.
- On restart, a torn write at the end of a log is cut off.
- Deleting a topic removes its committed offsets. An offset belongs to the topic it
  was committed for, by topic ID, so a topic created again with the same name starts
  with none, even if the delete failed part way or the broker stopped during it.
  Offsets written by a version that did not record the ID are kept for the topic that
  has the name at the first start after the upgrade.
- If DeleteTopics cannot delete a topic, it answers `KAFKA_STORAGE_ERROR` for it.
- Consumer group membership lives in memory. After a restart, consumers rejoin
  automatically, and their committed offsets are kept.

## Health check

`kascada probe HOST:PORT` exits 0 when the broker answers and no write has failed.
Otherwise it exits 1 and prints the reason. The container image runs it as its health
check, so `docker inspect` shows the reason too:

```
Error: the broker cannot write; fix the cause, then restart it
raw-events-0: No space left on device (os error 28)
```

It covers everything the broker writes for clients:

| Reported as | What failed | Cleared by |
| --- | --- | --- |
| `<topic>-<partition>` | Producing to that partition. It refuses all writes until a restart. | Restart |
| `offsets.journal` | Committing offsets. All commits are refused until a restart. | Restart |
| `topics.json` | Creating or deleting a topic | Restart, or the next one that succeeds |
| `next-producer-id` | Starting an idempotent producer | Restart, or the next one that succeeds |

- After a full disk, free the space first, then restart the broker.
- A container turns unhealthy after 30 failed checks in a row, about 2.5 minutes. Docker
  does not restart it by itself, even with `restart: unless-stopped`, so something has to
  watch the health status and raise an alert.
- The probe reports writes that have failed. It does not warn before the disk is full.

## How it is built

```
src/
  main.rs        command line: serve, probe
  probe.rs       the health check client
  broker.rs      listeners, connections, shared state, background tasks
  handlers/      one function per Kafka request, wire types in and out
  log.rs         partition log: segment files, index, recovery, retention
  batch.rs       record batch header parsing and validation
  producer.rs    producer IDs and idempotent sequence checks
  topics.rs      topic registry (topics.json) and topic settings
  groups.rs      consumer group state machine
  offsets.rs     committed offsets journal
```

On disk, under `--data-dir`:

| Path | Contents |
| --- | --- |
| `<topic>-<partition>/<offset>.log` | Record batches. |
| `<topic>-<partition>/<offset>.index` | Offset index, written when a segment is sealed. |
| `<topic>-<partition>/<offset>.producers` | Producer state snapshot, written when a segment is sealed. |
| `topics.json` | The list of topics. |
| `offsets.journal` | Committed offsets. |
| `broker.json` | Cluster ID. |
| `next-producer-id` | The next producer ID to hand out. |

The broker is pure Rust, with no C libraries. The wire protocol uses the
[`kafka-protocol`](https://crates.io/crates/kafka-protocol) crate. Batches are stored
compressed and are only decompressed for timestamp lookups: gzip and snappy by that
crate, LZ4 by `lz4_flex` and zstd by `ruzstd`. Storage and I/O are plain `std::fs` on Tokio's blocking pool, and each
partition's log sits behind a mutex.

The architecture leaves room to grow into:

- **Multiple brokers.** Partition ownership is already explicit.
- **Higher write throughput.** Group commit of fsyncs, and per-core partition ownership.
- **Transactions and compaction.**

## Development

```sh
cargo test                     # unit tests and librdkafka client tests
cargo clippy --all-targets
cargo run --example groups -- localhost:9092   # list consumer groups
cargo run --example ends -- localhost:9092     # list partition offsets
```

The client tests build librdkafka (a C library, used only by the tests) from source the
first time, which needs `cmake`.

### Releasing

Pushing a tag `vX.Y.Z` publishes the container image to `ghcr.io/jasadams/kascada`, for
amd64 and arm64, tagged `X.Y.Z` and `sha-<commit>`. There is no `latest` tag. The tag must
match the version in `Cargo.toml`, and its commit must be on main with a passing CI run.

## Running Arcstream on Kascada

[`deploy/arcstream.compose.yml`](deploy/arcstream.compose.yml) swaps Redpanda for
Kascada in Arcstream's own compose file. The broker service keeps the name
`redpanda`, so no application changes:

```sh
cd ../arcstream/deploy
KASCADA_DIR=../../kascada docker compose -p arcstream-kascada \
  -f docker-compose.yml -f ../../kascada/deploy/arcstream.compose.yml up -d
```

The override also fixes two problems in Arcstream's deployment that show up with
any broker:

- **Flink checkpoint volume:** on a fresh volume it is owned by root, so the
  Flink jobs can't start.
- **FlareDB image:** it is published for amd64 only, so it needs a platform pin on
  ARM machines.
