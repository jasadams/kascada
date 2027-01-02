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
| Topics | Auto-creation, CreateTopics, DeleteTopics; `retention.ms`, `retention.bytes`, `segment.bytes`, `segment.ms`, `max.message.bytes`, and the settings of [compacted topics](#compacted-topics) |
| Compaction | `cleanup.policy` `compact`, `delete`, both, or empty. See [Compacted topics](#compacted-topics) |
| Transactions | Transactional producers (`transactional.id`): commit and abort across partitions, consumer offsets in the same transaction (`sendOffsetsToTransaction`), fencing and timeouts. See [Transactions](#transactions) |
| Looking inside transactions | ListTransactions, DescribeTransactions, DescribeProducers (`kafka-transactions.sh`) |
| Consumer groups | JoinGroup, SyncGroup, Heartbeat, LeaveGroup, DescribeGroups, ListGroups |
| Committed offsets | OffsetCommit / OffsetFetch for group members and for consumers that assign partitions themselves (Flink) |

The exact API versions are in [`src/handlers/mod.rs`](src/handlers/mod.rs).

**Not supported yet.** Each fails clearly instead of pretending:

- Kafka's second transaction protocol (KIP-890).
- Aborting another producer's transaction from outside (`kafka-transactions.sh abort`,
  which sends WriteTxnMarkers): it fails with `The node does not support WRITE_TXN_MARKERS`.
- Kafka Streams is out of scope.
- Replication and multiple brokers.
- TLS and SASL.
- Static group membership: the API versions that carry `group.instance.id` are not offered.
- Fetch sessions: clients fall back to full fetch requests.
- Config APIs such as DescribeConfigs and AlterConfigs.

## Durability

- With `--fsync true` (the default), every produce and offset commit is written
  and fsynced before it is acknowledged.
- Changes to transactions and commit or abort markers are fsynced before they are
  acknowledged, whatever `--fsync` says.
- On restart, a torn write at the end of a log is cut off.
- Deleting a topic removes its committed offsets. An offset belongs to the topic it
  was committed for, by topic ID, so a topic created again with the same name starts
  with none, even if the delete failed part way or the broker stopped during it.
  Offsets written by a version that did not record the ID are kept for the topic that
  has the name at the first start after the upgrade.
- If DeleteTopics cannot delete a topic, it answers `KAFKA_STORAGE_ERROR` for it.
- Consumer group membership lives in memory. After a restart, consumers rejoin
  automatically, and their committed offsets are kept.

## Transactions

An unchanged Kafka client uses transactions as on Apache Kafka. Readers with
`isolation.level=read_committed` (librdkafka's default) see every record of a committed
transaction and none of an aborted or open one, also after the client or the broker stops
part way. Kascada has Kafka's first transaction protocol, and a commit is answered once
the transaction can be read.

A program that reads, processes and writes can commit its position in the same transaction as
its output (`sendOffsetsToTransaction`), so that each input's result is there once, also after
either side crashes. A consumer that takes over waits while an offset is still waiting for its
transaction to end.

- **librdkafka and a restart of the broker:** librdkafka 2.16 forgets a broker it cannot reach
  and can then stall in `sendOffsetsToTransaction`. With one broker, set
  `metadata.recovery.strategy=none`.
- **librdkafka and a group with no committed offsets:** if the partitions are rebalanced
  while librdkafka 2.16 is still looking up where to start (`auto.offset.reset`), a late
  answer can move a partition that is being read. With `latest`, librdkafka's default,
  records are skipped; with `earliest` they are read again, and a program that copies them
  copies them twice, with transactions too. Commit a starting offset for every partition
  before such a program starts.

The details and the evidence are in [docs/client-problems.md](docs/client-problems.md).

| Setting | Environment variable | Default | Kafka's name |
| --- | --- | --- | --- |
| `--transaction-max-timeout-ms` | `KASCADA_TRANSACTION_MAX_TIMEOUT_MS` | 15 minutes | `transaction.max.timeout.ms` |
| `--transactional-id-expiration-ms` | `KASCADA_TRANSACTIONAL_ID_EXPIRATION_MS` | 7 days | `transactional.id.expiration.ms` |

- **Choose a transaction timeout that outlasts an outage.** The broker aborts a transaction
  open for longer than its producer's `transaction.timeout.ms`, and time keeps counting
  while the broker is down. A job that saves its work with a checkpoint needs a timeout
  longer than its longest checkpoint plus the longest outage it must survive.
- **Flink's default transaction timeout is 1 hour**, above the 15-minute maximum, so it is
  refused. Set `transaction.timeout.ms` in the job, or raise the maximum.
- A transactional ID unused for the expiry time, with nothing open, is forgotten. A job
  that commits a saved transaction after that can no longer learn whether it was committed.
- **Going back to 0.1.1 after using transactions is not supported**: it would show
  uncommitted and aborted data to committed readers.
- The broker refuses to start if a partition holds an open transaction that
  `transactions.journal` does not know, because the file was removed or damaged.

### Finding a stuck transaction

A committed reader stops at the first record of the oldest transaction still open in a
partition. To find it, with Kafka's own tool:

```sh
kafka-transactions.sh --bootstrap-server HOST:PORT \
  describe-producers --topic TOPIC --partition 0
```

A producer with a `CurrentTransactionStartOffset` other than -1 has a transaction open from
that offset; the lowest one holds the readers. Then find its transactional ID by its
producer ID, and see its state and partitions:

```sh
kafka-transactions.sh --bootstrap-server HOST:PORT list | grep PRODUCER_ID
kafka-transactions.sh --bootstrap-server HOST:PORT describe --transactional-id ID
```

- `Ongoing`: the producer has not ended it. It is aborted at its timeout. To end it sooner,
  start a producer with the same transactional ID, which aborts it.
- `PrepareCommit` or `PrepareAbort` that stays: a marker could not be written. `kascada probe`
  names the partition. Fix the cause and restart the broker.

While `transactions.journal` cannot be written, `list` and `describe` are refused like every
transaction request; `describe-producers` still answers.

`list --transactional-id-pattern` takes the part of Kafka's regular expression syntax that
Kascada can apply exactly as Kafka does. Anything else is refused as invalid: `\p{..}`,
`\b`, hex and octal escapes, nested or combined character classes (`[a&&b]`, `[[a]]`), and
repetition counts written as Kafka would read them as text (`a{ 2}`).

### Flink

For a job that runs for long, set the sink's transaction naming to `POOLING`
(`setTransactionNamingStrategy(TransactionNamingStrategy.POOLING)`). The default,
`INCREMENTING`, uses a new transactional ID for each checkpoint and writer, and each is kept
for 7 days: at one checkpoint every 10 seconds, about 60,000 for each writer. `POOLING`
reuses a few.

A commit takes this long once its records are stored, as the median of 200 commits on an
Intel i5-8259U with an NVMe disk and btrfs:

| Partitions in the transaction | Commit time |
| --- | --- |
| 1 | 7.8 ms |
| 12 | 31.7 ms |
| 50 | 115.3 ms |

The markers that end a transaction are written one after another, one for each partition,
so the time grows with the number of partitions.

## Compacted topics

A topic with `cleanup.policy=compact` keeps at least the latest record of every key, so a
reader that starts at the beginning gets the current state without the whole history.
Offsets never change, and gaps appear. A record with a key and no value deletes its key.
Clients use these topics as on Apache Kafka; Flink's `upsert-kafka` tables are one use.

| Topic setting | Default | What it does |
| --- | --- | --- |
| `cleanup.policy` | `delete` | `delete`, `compact`, both, or empty, which keeps everything |
| `min.cleanable.dirty.ratio` | 0.5 | A partition is compacted when more than this share of it has not been |
| `delete.retention.ms` | 1 day | How long a delete stays readable after compaction first reaches it |
| `min.compaction.lag.ms` | 0 | Nothing younger than this is compacted |
| `max.compaction.lag.ms` | unlimited | A partition with a record older than this is compacted whatever its share |

- **Settings are given when the topic is created** and cannot be changed afterwards. Flink's
  `upsert-kafka` does not create topics: create yours with `cleanup.policy=compact` first,
  because a topic that is created by writing to it deletes by age.
- **A record without a key is refused** with `INVALID_RECORD`, with its whole batch.
- **One background task looks every 15 seconds.** It does not touch the segment being written.
  `max.compaction.lag.ms` also seals that segment, at the next write after the time.
- **Retention** (`retention.ms`, `retention.bytes`) applies to `delete` and `compact,delete`.
- **Memory:** a pass uses up to 128 MB for its table of keys, only while it runs, and one
  pass runs at a time. On top of that it holds the batch it is working on, unpacked, which
  for a batch that compresses well is far larger than `max.message.bytes`, and the list of
  aborted transactions, which is small unless nearly everything was aborted.
- **Disk:** a pass needs room for a copy of one segment.
- **Not promised:** when older records of a key are gone. Only the latest is promised to stay.
  A delete is removed by a later pass, and a partition with nothing new is not compacted again,
  so in a topic that is written no more it stays.
- **Differences from Kafka:** topic settings Kascada does not know are refused, and because
  Kascada's segments are 128 MB by default and Kafka's 1 GB, it compacts sooner.
- A batch that cannot be read stops compaction of its partition, with an error in the log,
  until the broker is started again. Nothing is dropped.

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
| `transactions.journal` | Storing a change to a transaction. All transaction requests are refused until a restart. | Restart |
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
  id_pattern.rs  ListTransactions' pattern for transactional IDs
  log.rs         partition log: segment files, index, recovery, retention
  log/           compaction of a partition
  records.rs     the records inside a batch
  batch.rs       record batch header parsing and validation
  producer.rs    producer IDs and idempotent sequence checks
  topics.rs      topic registry (topics.json) and topic settings
  groups.rs      consumer group state machine
  offsets.rs     committed offsets journal
  transactions.rs  transaction coordinator
  journal.rs     the journal file that offsets and transactions are stored in
```

On disk, under `--data-dir`:

| Path | Contents |
| --- | --- |
| `<topic>-<partition>/<offset>.log` | Record batches. |
| `<topic>-<partition>/<offset>.index` | Offset index, written when a segment is sealed. |
| `<topic>-<partition>/<offset>.producers` | Producer state snapshot, written when a segment is sealed. |
| `<topic>-<partition>/compacted` | How far compaction got. |
| `<topic>-<partition>/<offset>.cleaned`, `.replaces` | A copy that compaction is putting in place. |
| `topics.json` | The list of topics. |
| `offsets.journal` | Committed offsets. |
| `transactions.journal` | Each transactional ID: its producer, and the state of its transaction. |
| `broker.json` | Cluster ID. |
| `next-producer-id` | The next producer ID to hand out. |

The broker is pure Rust, with no C libraries. The wire protocol uses the
[`kafka-protocol`](https://crates.io/crates/kafka-protocol) crate. Batches are stored
compressed and are only decompressed for timestamp lookups, and in compacted topics to
check for keys and to compact: gzip and snappy by that crate, LZ4 by `lz4_flex` and zstd by
`ruzstd`. Storage and I/O are plain `std::fs` on Tokio's blocking pool, and each
partition's log sits behind a mutex.

The architecture leaves room to grow into:

- **Multiple brokers.** Partition ownership is already explicit.
- **Higher write throughput.** Group commit of fsyncs, and per-core partition ownership.

## Development

```sh
cargo test                     # unit tests and librdkafka client tests
cargo clippy --all-targets
cargo run --example groups -- localhost:9092   # list consumer groups
cargo run --example ends -- localhost:9092     # list partition offsets
cargo run --release --example measure -- OLD_BINARY NEW_BINARY run 7 6000000 4 200  # compare two builds' speed (Linux)
ci/wire-tests-on-kafka.sh      # the transaction and compaction wire tests against Apache
                               # Kafka (needs Java)
ci/java-client-test.sh         # the Java client, Kafka's transaction tool and Flink against
                               # Kascada, with transactions and compacted topics, and a
                               # read-process-write program with kills (needs a JDK and Maven)
```

The client tests build librdkafka (a C library, used only by the tests) from source the
first time, which needs `cmake`.

`RUST_LOG=kascada=debug` logs what is asked and answered for groups, offsets and
transactions, and what is appended, never a record's key or value. A crash test that
fails keeps the logs of all its processes in `target/crash-logs/`.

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
