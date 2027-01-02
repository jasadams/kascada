# Design: Kafka-compatible transactions (KAS-95)

Status: approved by the owner on 2 January 2027, with the three choices below as recommended. All six
steps of the [build plan](#build-plan) are built.

A producer writes to several partitions and then commits or aborts all of it at once.
Readers that ask for committed data see every record of a committed transaction and none
of an aborted one, also after the client or the broker crashes. An unchanged Kafka client
must be able to use this on Kascada as it does on Apache Kafka.

Contents: [decisions](#decisions), [evidence](#what-clients-send),
[design](#design), [crashes](#after-a-crash), [limits](#limits), [build plan](#build-plan).

## Decisions

| # | Choice | Decision |
| --- | --- | --- |
| 1 | **Which transaction protocol.** Kafka 4 added a second version (KIP-890) in which every commit gives the producer a new epoch. | **The first version only.** Every client tested uses it when the broker does not offer the second. librdkafka 2.16 uses it even when the broker does. The second can be added later without changing stored data. |
| 2 | **Consumer offsets inside a transaction** (`sendOffsetsToTransaction`). Koral and Flink don't need it. Plain consume-process-produce programs do. | **Include it, as the last step.** Without it, a documented part of the producer's transaction API fails. Until then it is refused and not advertised. |
| 3 | **Requests for looking inside** (`ListTransactions`, `DescribeTransactions`, `DescribeProducers`). | **Include them.** Flink's `POOLING` mode sends two of the three, and they are how an operator finds a stuck transaction. |

## What clients send

Recorded on 2 January 2027 through a logging proxy, against Apache Kafka 4.4.0 set to the
first protocol (`transaction.version=1`). Each client committed, aborted and, except Flink,
committed consumer offsets. The Flink job also failed once between a checkpoint and its commit.

| Request | Java 4.4.0 | librdkafka 2.16.0 | Flink 2.3.1, connector 5.1.0 | Java 4.4.0 can use | Kascada will offer |
| --- | --- | --- | --- | --- | --- |
| FindCoordinator | 6 | 2 | 6 | 0-6 | 0-4 (today's) |
| InitProducerId | 5 | 4 | 5 | 0-6 | 0-4 (today's) |
| AddPartitionsToTxn | 3 | 0 | 3 | 0-5 | 0-3 |
| Produce | 11 | 10 | 11 | 3-13 | 3-9 (today's) |
| EndTxn | 4 | 1 | 4 | 0-5 | 0-3 |
| AddOffsetsToTxn | 4 | 0 | not sent | 0-4 | 0-3 |
| TxnOffsetCommit | 4 | 3 | not sent | 0-6 | 0-3 |
| ListTransactions | not sent | not sent | 2 (`POOLING`) | 0-2 | 0-2 |
| DescribeProducers | not sent | not sent | 0 (`POOLING`) | 0 | 0 |
| DescribeTransactions | not sent | not sent | not sent | 0 | 0 |
| Fetch | 18 | 16 | not sent | 4-18 | 4-12 (today's) |
| ListOffsets | 11 | 7 | not sent | 1-11 | 1-6 (today's) |

Clients choose the highest version both sides know, so the lower ranges are enough. That is
read from the version ranges; the client tests in step 4 prove it. `AddPartitionsToTxn` 4 and
5 are for brokers. Versions above these ranges add the error `TRANSACTION_ABORTABLE` and the
second protocol, neither of which is offered.

- **Flink commits after a crash as the ticket expected.** In both naming modes, a new connection
  sent `EndTxn` without an `InitProducerId` first.
- **Flink's default mode (`INCREMENTING`) uses a new transactional ID for every checkpoint.**
  See [Limits](#limits).
- **Flink's default transaction timeout is 1 hour**, above Kafka's 15-minute maximum. The
  broker refuses it, as Kafka does, so the job must set `transaction.timeout.ms` or the operator
  must raise the maximum.
- **Flink's `POOLING` mode also sends `DescribeCluster` and `DescribeTopicPartitions`**, which Kascada
  does not offer. Java's admin client can do without both; step 5 proves it with the real job.
- **librdkafka reads only committed data unless told otherwise.** FlareDB relies on this.

### Apache Kafka's answers

Asked directly at the versions above, with the first protocol. Kascada gives the same answers.

| Case | Answer |
| --- | --- |
| Commit from a new connection, with only the transactional ID, producer ID and epoch | OK |
| The same commit, or the same abort, again | OK |
| Abort after a commit; commit with nothing open | `INVALID_TXN_STATE` |
| Write to a partition not in the transaction, or after the transaction ended | `INVALID_TXN_STATE` |
| Resend of a stored batch while the transaction is open | OK, with the first offset |
| Transactional batch in a request without a transactional ID | `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` |
| `InitProducerId` while a transaction is open | The open one is aborted, and the epoch rises |
| The new producer then commits or aborts with nothing open | `INVALID_TXN_STATE` |
| Old epoch: commit, or add a partition | `PRODUCER_FENCED` |
| Old epoch: write | `INVALID_PRODUCER_EPOCH` |
| `InitProducerId` that names an old epoch | `PRODUCER_FENCED` |
| Commit after the transaction timed out | `PRODUCER_FENCED` |
| Commit with an unknown transactional ID, or the wrong producer ID | `INVALID_PRODUCER_ID_MAPPING` |
| Timeout above the maximum | `INVALID_TRANSACTION_TIMEOUT` |
| A topic in the transaction was deleted | The commit succeeds for the others |

Older request versions have no `PRODUCER_FENCED`. `InitProducerId` up to 3, and `AddPartitionsToTxn`,
`AddOffsetsToTxn` and `EndTxn` up to 1, get `INVALID_PRODUCER_EPOCH` instead. librdkafka uses those.

While a transaction is open, `ListOffsets` for the end gives a committed reader the last stable
offset, and a fetch gives it nothing past that offset. A marker takes one offset and 78 bytes.

## Design

Two parts, each the authority on one thing:

- **The coordinator** (new, `src/transactions.rs`) knows each transactional ID: who may use it,
  which partitions are in its transaction, and whether the decision is commit or abort.
- **Each partition log** (`src/log.rs`, `src/producer.rs`) knows which producers may write
  transactionally to it now, where their data starts, and what was aborted.

The write path asks only the partition, under the lock it already takes. It never asks the
coordinator.

### What is stored

**`transactions.journal`.** One JSON line for each change, synced before the answer, replayed
at start and rewritten when it grows: what `offsets.journal` does today. That code moves out
of `offsets.rs` into `src/journal.rs` and both use it. Each line is the whole record of one
transactional ID, or its removal, and the last line wins:

- transactional ID, producer ID and epoch
- the producer ID and epoch that the last `InitProducerId` named, if it named any (see
  [Starting](#starting-initproducerid-with-a-transactional-id))
- timeout, state, when the transaction started, when the record last changed
- the partitions in the transaction, each with its topic's ID, so that a topic created again
  under the same name is never mistaken for it
- consumer offsets waiting for the commit (step 6)

The states have Kafka's names:

| State | Next |
| --- | --- |
| `Empty` | `Ongoing`, when a partition or a consumer group is added |
| `Ongoing` | `PrepareCommit` or `PrepareAbort` |
| `PrepareCommit`, `PrepareAbort` | `CompleteCommit`, `CompleteAbort`, when every marker is written. Never anything else |
| `CompleteCommit`, `CompleteAbort` | `Ongoing`, or `Empty` after `InitProducerId` |

Two of Kafka's states are not needed. `PrepareEpochFence` covers the gap between raising the
epoch and deciding to abort, which here are one line. `Dead` covers the removal of an ID, which
[Locks](#locks) deals with.

**Partition logs.** Transactional batches are stored as sent. A commit or abort marker is a
control batch in Kafka's format. The `.producers` snapshot gains, for each producer, where its
open transaction starts, and for the partition, the list of aborted transactions that can still
be read. The reader of that file must accept the present layout too, because brokers running
0.1.1 have such files.

### Starting: `InitProducerId` with a transactional ID

1. A new ID gets a new producer ID and epoch 0. A known one keeps its producer ID and the epoch
   goes up by one.
2. If a transaction was open, one journal line raises the epoch and decides to abort. Abort
   markers with the new epoch are written, a second line records the ID as `Empty` at that epoch,
   and then the answer is sent. The markers lock the old producer out of those partitions.
3. If a decided transaction still misses markers, the answer is `CONCURRENT_TRANSACTIONS`, which
   clients retry.
4. A request may name the producer ID and epoch it had (version 3 and later). They must be the
   current ones, or the answer is `PRODUCER_FENCED`. One exception covers a lost answer: if they are
   what the last `InitProducerId` named, and nothing happened since, it gets the same answer again.
   A raise by a request that named nothing, or by a timeout, clears what is remembered. Otherwise an
   old producer could be given the epoch of the one that replaced it.
5. The highest epoch a client is given is 32,766. The last one, 32,767, is kept for locking a
   producer out. When an ID cannot go higher, any open transaction is first aborted and completed
   under the old producer ID. A second line then gives the ID a new producer ID with epoch 0. If the
   record is at 32,767, a request that rule 4 accepts gets the new producer ID, never 32,767. A
   client that starts every transaction with this request gets there in about 9 hours at one a
   second.

### Writing

1. `AddPartitionsToTxn` writes the journal line, then registers the producer ID and epoch with
   each partition, and then answers.
2. A transactional batch is accepted only if its producer is registered with that partition at
   that epoch. The check and the write happen under the partition's lock. The first batch sets
   where the transaction starts.
3. Writing a marker removes the registration, under the same lock.

So a late batch cannot land behind the marker and leave a transaction open for ever. Kafka had
that fault and fixed it with an extra check between brokers; one process needs only the lock.
Duplicate detection stays as it is: sequence numbers continue from one transaction to the
next, and start again at 0 when the epoch goes up. Markers carry no sequence number and must not
enter the list of recent batches.

### Ending: `EndTxn`, a timeout, or a new producer

1. Write the decision to the journal. From here it cannot change.
2. Write a marker to every partition in the transaction, and sync it whatever `--fsync` says. A
   topic deleted before or during this is skipped: a log closed by a delete is not a disk failure.
3. Write `Complete…` to the journal, then answer.

Kafka answers after step 1. Answering after step 3 is as correct and simpler: when a commit
returns, its data can already be read, and the next transaction never has to wait.

If a marker cannot be written, the disk has failed for that partition. The answer is
`CONCURRENT_TRANSACTIONS`, so the client tries again, and `kascada probe` already reports the
partition. A restart finishes the job.

If the journal cannot be written, it is unknown whether the decision was stored. Nothing changes
in memory, no marker is written, and every transaction request gets
`COORDINATOR_NOT_AVAILABLE` until a restart reads what is on disk. `kascada probe` reports it.

**Timeouts.** Every 10 seconds the broker aborts transactions open for longer than their timeout,
and raises the epoch. The late client gets `PRODUCER_FENCED`, so an expired transaction never
looks committed. IDs not used for 7 days, with nothing open, are forgotten.

| Setting | Default | Kafka's name |
| --- | --- | --- |
| `--transaction-max-timeout-ms` | 15 minutes | `transaction.max.timeout.ms` |
| `--transactional-id-expiration-ms` | 7 days | `transactional.id.expiration.ms` |

### Reading

- **The last stable offset** is the start of the oldest open transaction in the partition, or the
  high watermark when none is open.
- **Committed readers** get whole batches up to it, and the aborted transactions whose records
  could be in what they fetched. Their client drops those records.
- **`ListOffsets`** for a committed reader: the end is the last stable offset, and a time lookup
  that lands past it finds nothing.
- **Other readers** see everything, as today. The client skips markers.
- **Waiting fetches need no new signal.** The last stable offset only moves when something is
  appended. Today the produce handler announces the new high watermark, which wakes them. Writing a
  marker must announce it too.

A marker for a producer with no open transaction in the partition adds nothing to the aborted list.

Aborted transactions are kept in memory for each partition in the order they ended, each with
the last stable offset at that time, so that a fetch can stop looking early.

### Retention and deletion

- A segment is not deleted while it holds data at or after the last stable offset.
- An aborted transaction is forgotten when its marker has been deleted.
- A producer registered for a transaction is not expired from the partition's state, even if it has
  not written yet.
- Deleting a topic does not wait for transactions. They end without it.

### Locks

Each transactional ID has its own lock, held for a whole request. Order: transactional ID, then
journal or partition log. Nothing takes them the other way round. One slow commit does not hold
up other producers, except while both write the journal.

- **Rewriting the journal** needs every record but must not take their locks. The journal keeps its
  own map of the last line written for each ID, and a rewrite reads only that.
- **Forgetting an ID** writes its removal and takes it out of the map under its lock. A request that
  waited for that lock then checks that its record is still the one in the map, and looks it up again
  if not.

### Consumer offsets in a transaction (step 6)

`AddOffsetsToTxn` adds the group to the record, and opens the transaction if nothing else has.
`TxnOffsetCommit` is refused unless the transaction is open. It stores the offsets in the
transaction's record. The decision to commit makes them final: they are written to `offsets.journal`
after the markers and before `CompleteCommit`. An abort drops them. `OffsetFetch` with
`require_stable` answers `UNSTABLE_OFFSET_COMMIT` while offsets wait.

- **Who may commit** differs from `OffsetCommit`, as in Kafka. A request that names no member is
  accepted even if the group has members, because Java sends that. `REBALANCE_IN_PROGRESS` is never
  the answer, because clients treat it as fatal here: a member that was removed gets
  `UNKNOWN_MEMBER_ID`, and an old generation `ILLEGAL_GENERATION`.
- **A newer commit wins.** An offset is skipped if the stored one was accepted after the
  transaction's `TxnOffsetCommit` was. That also makes it safe to write them again after a crash.
  The clock cannot decide this, because it can be set back. Every offset commit therefore gets a
  stamp that always rises: the current time, or the last stamp plus one if that is higher. It is
  stored as today's `commit_timestamp`, and continues from the highest one in either journal at start.
- **If `offsets.journal` cannot be written,** the transaction stays in `PrepareCommit`, as for a marker
  that cannot be written, and a restart finishes it.

### Cost

- **Ordinary producers and readers:** one flag check for each batch written, and one comparison
  for each batch read. No lock and no sync is added.
- **Each transaction:** one sync for each `AddPartitionsToTxn`, one for the decision, one for each
  partition's marker, and one for completion. A transaction over 12 partitions, added in one
  request, takes 15, on top of those for its data. Markers are written one after another.
- **Measured** on 2 January 2027 with `examples/measure.rs`, on an Intel i5-8259U with an NVMe disk and
  btrfs, `--fsync true`, records of 100 bytes, 4 partitions and 4 clients at once. Each rate is the middle
  one of 7 rounds.

  | | Records sent a second | Broker's processor time for a million sent | For a million read |
  | --- | --- | --- | --- |
  | 0.1.1, no transactions | 2,130,000 | 0.17 s | 0.08 s |
  | With this change, no transactions | 2,260,000 | 0.17 s | 0.08 s |
  | 10,000 records in a transaction | 312,000 | 1.12 s | 0.08 s |
  | 1,000 records in a transaction | 28,000 | 8.92 s | 0.12 s |

  The rates without transactions went from 1.0 to 2.4 million between rounds, so their difference says
  nothing. A commit took 7 ms over 1 partition, 29 ms over 12 and 106 ms over 50, with one client. In both
  sizes the broker finished about 30 transactions a second, so what a transaction costs hardly depends on
  how many records it has. Apache Kafka was not measured.
- **With `--fsync false`,** the journal and the markers are still synced. Syncing a marker also syncs the
  data before it in the same file, and full files are always synced, so a committed transaction
  survives a power cut. Without this, the journal could say that a transaction is complete while its
  marker is lost, and its partition would stay blocked.

## After a crash

Before it accepts connections, the broker opens the partition logs and replays the journal. Each
open transaction is registered with its partitions again. Each decided one gets its markers again,
in every partition, and is completed. A second copy of a marker changes nothing for readers.

| The crash comes after | On disk | After the restart |
| --- | --- | --- |
| `InitProducerId` is stored, before the answer | New epoch | The client asks again and gets the same epoch if it named its old one, or the next |
| A partition is added | `Ongoing` | Still open. The client can write, commit or abort |
| Data is written | `Ongoing`, and data | Still open. Hidden from committed readers. A resent batch is recognised |
| The client dies for good | `Ongoing`, and data | Aborted at its timeout, or when its successor calls `InitProducerId` |
| The decision is stored | `Prepare…` | The same decision is finished. Repeating the commit gets OK |
| Some markers are written | `Prepare…`, some markers | The same |
| All markers, before completion is stored | `Prepare…`, all markers | The same, with a second copy of each marker |
| Consumer offsets are written, before completion is stored | `PrepareCommit`, all markers, offsets | The same. Writing the offsets again changes nothing |
| An ID that ran out of epochs is completed, before its new producer ID is stored | `CompleteAbort`, epoch 32,767 | The next `InitProducerId` gives it the new producer ID |
| Completion is stored, before the answer | `Complete…` | Repeating the commit gets OK |

Time keeps counting while the broker is down, as in Kafka. A transaction whose timeout passed
in the meantime is aborted at the first check. Jobs that save their work with a checkpoint must
set the timeout longer than the longest checkpoint plus the longest outage they want to survive.

If a partition holds an open transaction that the journal does not know, `transactions.journal` was
removed or damaged. The broker refuses to start and names the partition, because guessing either
outcome could publish or lose data.

## What Koral can rely on (KOR-111)

- After a restart, commit the saved transactions first, with the saved transactional ID, producer ID
  and epoch, and no `InitProducerId` before it. OK means committed, now or earlier.
- **Never use the same transactional ID, producer ID and epoch for two transactions.** `EndTxn`
  carries nothing else, so repeating an old commit would commit whatever that producer has open now.
  Call `InitProducerId` before every transaction, which raises the epoch.
- **Give each writer two transactional IDs and alternate them.** With one, the next
  `InitProducerId` raises the epoch, and a repeat of the saved commit then gets `PRODUCER_FENCED`,
  the same answer as for an expired transaction. With two, reusing one only after the other's
  checkpoint is saved **and** its own commit has returned OK, `PRODUCER_FENCED` always means that the
  output was lost. Reusing an ID before its commit returned OK would abort that output.
- An ID unused for 7 days is forgotten, and its saved commit then gets `INVALID_PRODUCER_ID_MAPPING`. It
  is no longer known whether it was committed. Set `--transactional-id-expiration-ms` above the longest
  outage a job must survive.
- Requests and versions: InitProducerId 4, AddPartitionsToTxn 3, Produce 9, EndTxn 3.

All of this also holds on Apache Kafka.

## Limits

- **Kafka Streams still cannot run.** It needs compacted topics, which Kascada refuses.
- **Flink's default naming mode leaves one record for each checkpoint and writer, for 7 days.** At
  one checkpoint every 10 seconds that is about 60,000 for each writer, kept in memory and rewritten
  with the journal. Kafka keeps them too. `POOLING` avoids it, and the README will say so.
- **Going back to 0.1.1** after using transactions is not supported: it would show uncommitted and
  aborted data to committed readers.
- **More brokers later:** each transactional ID would belong to one broker, markers would travel
  between brokers (`WriteTxnMarkers`), and registering a partition would become a request to its
  leader. The stored records would not change. Nothing is built for this now.

## Build plan

Six tickets, merged one at a time. Until step 4 transactional producers are refused, as today, and
nothing new is advertised.

| Step | What | Done when |
| --- | --- | --- |
| 1. Shared journal | Move the append, replay and rewrite code from `offsets.rs` to `journal.rs`. No change in behaviour. | The existing offset tests pass unchanged. |
| 2. Transactions in the partition log | Registration, start of open transactions, markers, last stable offset, aborted list, snapshot, retention. Fetch and ListOffsets respect the isolation level. | Log tests cover each rule, each also after reopening with and without a snapshot. A 0.1.1 data directory opens. Markers match Kafka's byte for byte, apart from offset, time and producer. |
| 3. Coordinator | The record, its states, timeouts, ID expiry and recovery. Not reachable by clients yet. | Tests stop at every line of the crash table, reopen, and find the outcome it gives. |
| 4. Switch on | The requests, versions, settings, probe and README. Transactional writes are accepted. | The client and comparison tests below pass. Speed of ordinary produce and fetch is unchanged, and the cost of a commit is measured for 1, 12 and 50 partitions. |
| 5. Looking inside, and Flink | `ListTransactions`, `DescribeTransactions`, `DescribeProducers`. | `kafka-transactions.sh` lists and describes an open transaction. The Flink job passes in both naming modes. |
| 6. Consumer offsets | `AddOffsetsToTxn`, `TxnOffsetCommit`, `require_stable`. | A consume-process-produce program in Java and librdkafka, killed repeatedly, ends with each input processed once. |

Koral can start against Apache Kafka at any time, and against Kascada after step 4.

### Tests

- **Same questions, two brokers.** One set of wire tests asks every case under "Apache Kafka's answers".
  `cargo test` runs it against Kascada. A CI job runs the same set against Apache Kafka 4.4.0, so the
  expected answers stay Kafka's and not ours. It asks at the lowest and highest version of each
  request, because the fencing errors differ.
- **Unchanged clients.** librdkafka in `cargo test`. Java and Flink in a CI job of their own.
- **Kills.** A producer copies numbered records to several partitions in transactions, while the broker
  and the producer are killed with SIGKILL at random moments and at each step of a commit. Committed
  readers must end with every record of every committed transaction once, in order, and nothing else.
- **Full disk.** Extend the existing Linux test: a marker or a journal line that cannot be written
  fails the probe, and a restart with space finishes the same decision.
