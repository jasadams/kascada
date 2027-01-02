# Design: compacted topics (KAS-102)

Status: built. Approved by the owner on 2 January 2027, with the three choices as recommended.

A compacted topic keeps at least the latest record of every key, instead of deleting by age or
size. A reader that starts at the beginning gets the current state without the whole history.
Change feeds and Flink's upsert tables use this. Kafka Streams is out of scope: Koral does that job.

**The rule for this work: any difference from Kafka that a client can see is removed, or the owner
decides on it.** What is said about Kafka below was seen on Apache Kafka 4.4.0 on 2 January 2027,
with the Java client, its log dump tool and its compiled classes, unless it says otherwise.

## Choices for the owner

1. **All of Kafka's policies:** `delete`, `compact`, both together, and the empty policy, which keeps
   everything for ever. Recommended: the empty one costs one line.
2. **At most 128 MB of memory, only while compacting,** and not adjustable. This is Kafka's default.
3. **Batches compressed with zstd are rewritten at the fastest level,** the only one our library has.
   Only batches that lose records are rewritten. On made-up JSON rows the result was 23% larger than
   the standard tool's default level. The other way is a C library, which Kascada has avoided.

## What a client sees

| Question | Kafka's answer, and ours |
| --- | --- |
| Policies | `compact`, `delete`, both in either order, spaces and repeats allowed, or empty. `none`, `Compact` and any unknown name: `INVALID_CONFIG` |
| `min.cleanable.dirty.ratio` | 0 to 1, default 0.5. Otherwise `INVALID_CONFIG` |
| `delete.retention.ms` | 0 or more, default 1 day |
| `min.compaction.lag.ms`, `max.compaction.lag.ms` | 0 or more, default 0; 1 or more, default unlimited. `INVALID_CONFIG` if the minimum is above the maximum |
| These settings on a topic that is not compacted | Accepted |
| A record without a key | The whole batch is refused with `INVALID_RECORD`, and the record is named in the answer: "Compacted topic cannot accept message without key in topic partition t-0". Also with `compact,delete`. An empty key is a key |
| The start and end of the log | Do not change. Offsets never change, and gaps appear |
| Reading from an offset that is gone | The next record that is left. No error |
| Looking up a time | The first record left at or after it |
| A delete (a record with a key and no value) | Removes the older records of its key. It stays readable for `delete.retention.ms` after the first compaction that reaches it, then goes |
| Aborted transactions | Their records are removed, also if the key has no other |
| An open transaction | Nothing from its first record on is compacted |

Two differences remain:

- **Settings Kascada does not know are refused,** as today. Kafka has more.
- **When old records go** differs, as it does between two Kafka brokers. Kafka promises only that the
  latest stays. Kascada's segments are 128 MB by default and Kafka's 1 GB, so it compacts sooner.

A topic's settings cannot be changed after it is created, because Kascada does not offer the request.
So a topic cannot become compacted while it holds records without keys.

## When a partition is compacted

One background task looks every 15 seconds, as Kafka does. It visits each partition that is due once, the one
with the largest share of uncompacted bytes first. A partition that fails does not stop the others. Retention
runs in the same task, between two partitions, so the two never meet and a long round does not hold it up. The
task stops between two batches when the broker shuts down.

- **What may be compacted:** sealed segments that lie wholly before the oldest open transaction and
  whose newest record is older than `min.compaction.lag.ms`. Never the segment being written, and not the
  last sealed one while the segment being written is empty: a reader could then never reach the end.
- **What is due:** a partition whose uncompacted share is above `min.cleanable.dirty.ratio`, or that
  has an uncompacted record older than `max.compaction.lag.ms`. Both look only at what may be compacted,
  or a partition would be due again and again with nothing to do. The share is the bytes not yet compacted,
  out of those and the compacted ones.
- **The maximum lag also seals the segment being written,** at the next write after that time. Kafka does
  it at the next write too: with no more writes, four records of one key were all still there after 7
  seconds with a limit of 2. One more write, and only the latest of them and the new record were left. The age
  is the time of the batch being written minus that of the segment's first one, as in Kafka. So a restart does
  not begin the wait again, and loading old records does not seal a segment at every write.
- **Retention** applies to `delete` and `compact,delete`. `compact` alone and the empty policy ignore it.
  A sealed segment with nothing left in it does not stop retention, but goes only together with the next one
  that retention deletes. Otherwise the start of the log would move although nothing had expired.

## How

1. **Find the latest.** Read the uncompacted segments and note the highest offset of each key. Records of
   aborted transactions do not count. Each key takes 24 bytes: a 128-bit hash and the offset. 128 MB
   holds about 5 million. If they do not fit, the pass ends after the last batch that did, and the next one
   goes on from there. Two keys with the same hash would lose a record, so 64 bits are too few. Two of the
   standard library's hashers with random seeds give 128 without a new library.
2. **Copy.** Go through the segments from the start of the log up to that offset. Drop a record if its key
   has a higher offset, or if its transaction was aborted. Neighbouring segments whose copies fit in
   `segment.bytes` together become one, or small files would pile up. If the pass ends inside a segment,
   everything after that offset is copied too. The partition's lock is not held.
3. **Swap.** Sync the copy, take the lock for a moment, and put it in place of the originals. A read that
   is under way goes on with the old file, which it has open.
4. **Remember** how far compaction got, in a small file in the partition's folder.

**If the topic is deleted during a pass,** the pass stops. A new topic can have the same name and so the same
folder. So every file the pass creates, renames or deletes there, in any step, is done under the lock, after
checking that the partition is still open.

**Rewriting a batch.** A batch that loses nothing is copied byte for byte. Otherwise the records left are
copied as they are, and the header gets a new length, count, newest time and checksum. The first and last
offset, producer and sequence numbers stay, as in Kafka. The codec stays. A batch with a delete in it is
also rewritten once, to store the time below.

**The time for a delete to go** is stored in the batch, in Kafka's own format: a flag, and the time in
place of the base timestamp, with the records' time differences adjusted. Clients read it correctly,
because a record's time is still base plus difference. Nothing else has to be stored, and a restart does
not start the wait again.

**A batch that cannot be read** (its checksum is wrong) stops compaction of that partition, with an error
in the log, until the broker is started again. It is never dropped.

## Safety

The step that could lose data is the swap, so its order is fixed. `.cleaned` is the copy. `.replaces` is a
small file that names the other originals, those to delete: all but the first, whose name the copy takes.

| Step, each one synced before the next | A crash after it leaves | At the next start |
| --- | --- | --- |
| 1. Write `.cleaned` | The originals, and all or part of a copy | `.cleaned` is deleted |
| Before the first swap of a partition: store how far earlier passes got, or 0 | The same | `.cleaned` is deleted |
| 2. Write `.replaces` | The originals, the copy and the list | `.replaces` is deleted, then `.cleaned` |
| 3. Remove the index of the first original | The same | The same, and the index is built again |
| 4. Rename `.cleaned` over the first original | The copy, the other originals and the list | The files in the list and their indexes are deleted, then `.replaces`. One that is gone already is no error |
| 5. Delete the other originals | The copy and the list | `.replaces` is deleted |
| 6. Delete `.replaces` | The copy | Its index is built |
| 7. Write the copy's index | The same, with an index | Nothing to do |
| 8. After the last swap of the pass, store how far it got | Finished | Nothing to do |

- `.replaces` without `.cleaned` means that the rename happened. So when a swap is undone, `.replaces` must go
  first: the other way round, a second crash would make the originals look replaced.
- A crash before step 8 only means that the next pass does some work again.
- Swaps go from the start of the log to the end. So a delete never goes before the older records of its key.

**If a step fails,** for example on a full disk, the error is logged and the pass ends. It must not go on to the
next swap: that could remove a delete while older records of its key are still in the part that failed.

- **Before the rename,** the swap is undone as at a start, and the originals stay in use. `.cleaned` is not touched until
  `.replaces` is gone and that is synced. If undoing fails, it is tried again before anything else is compacted in
  that partition.
- **From the rename on,** it only goes forward. The copy is in use, and the steps left are tried again before
  anything else is compacted in that partition. Otherwise a second `.cleaned` could stand next to the old
  `.replaces`, a crash would take the finished swap for an undone one, and an old value could come back.

A copy needs room for one segment.

**Nothing newer can be lost:** a record goes only when the same pass has read a later one of its key from a
sealed, synced segment, that record belongs to no aborted or open transaction, and it is kept itself.

## Transactions

- **Commit markers** stay as long as any record of their transaction does. Without its marker, a start
  would take the transaction for open. After that they go like deletes, after `delete.retention.ms`.
- **The list of aborted transactions** is trimmed today only when old segments are deleted. In a
  compacted topic that never happens, so it would grow for ever. An entry goes once compaction has passed
  its marker, because none of its records are left.

Two mistakes are possible here, and each needs its rule and its test:

1. **An aborted record shown to a committed reader.** A fetch reads the records without the partition's
   lock. If it asked for the aborted list afterwards, a swap and a trim could come between, and the fetch
   would hold aborted records and a list that does not name them. So it takes the list in the same hold of
   the lock as it takes the file, and the two are of one moment. Below the last stable offset every aborted
   transaction has its entry, and a read stays in one segment.
2. **A committed record hidden.** A client drops a producer's records from the start of an aborted
   transaction until it sees the abort marker. An entry that outlives its marker would hide what that
   producer committed later. The list is saved in a snapshot, which can be older than a compaction. So a
   start drops every entry whose marker lies before the stored progress, and an abort marker is removed
   only by a pass that started with the stored progress already past it.

A marker that carries the time to go is one byte or more longer before its type. The code that tells a commit
from an abort reads a fixed place today, so it must read the record properly.

## Producers without transactions

Duplicate detection after a restart uses the snapshot made when the segment being written was opened.
Compaction does not touch that segment or that snapshot, so it still works when a producer's last batch has been
compacted away. Kafka keeps an empty batch for this. Kascada does not need one, but it does need the
snapshot: in a compacted partition, older snapshots and the log itself no longer tell the whole story. So if
the snapshot named after the segment being written is missing, the broker refuses to start and names it, as
it does today for a damaged one. A partition counts as compacted once the file that stores how far
compaction got exists, which is before its first swap. This applies once the segment being written starts
above offset 0; before that there is no snapshot, and nothing has been compacted. A crash cannot cause it,
because the snapshot is written before its segment.

## What changes in today's code

- **Reading.** A fetch looks in one segment only. If nothing is left at or after the offset there, it
  would return nothing for ever, and the reader would be stuck. It must go on to the next segment that
  has something.
- **Producing.** For compacted topics only, each batch is unpacked to check for keys. Other topics pay
  nothing.
- **Opening.** Finish or undo a swap, and trim the aborted list, as above. Building an index again requires
  each batch to start where the last one ended, and would refuse a compacted segment. It must accept gaps, as
  long as offsets rise and stay below the next segment.
- **The time index** of a copied segment is made from what is left.

## One case left open

With `--fsync false`, a power cut can lose everything in the segment being written. If the last sealed segment
had just lost its last record to compaction, a reader that waits for the very end waits until the next write.
That mode already accepts losing data in a power cut.

## Tests

- **The same wire tests on Kascada and Apache Kafka:** every row of the first table, at the lowest and
  highest request version.
- **Clients:** Java and librdkafka read a compacted topic from the start, from gaps and by time, in every
  codec. Flink writes and reads an upsert table, and restarts from a checkpoint.
- **Kills:** the broker is killed at every step of the swap, and at random, while clients write, delete and
  use transactions. The check compares with a plain copy of everything acknowledged: the latest value of
  each key is there, no older value comes back after a newer one, no aborted record is seen, no committed
  one is missing. The check must be shown to notice each of these.
- **The two mistakes above,** each with the steps forced into the wrong order.
- **Unit tests:** too many keys for one pass, segments that become empty, merged segments, a damaged batch, a
  full disk, every step of the swap failing without a crash, a topic deleted and created again during a pass,
  a missing snapshot, and a reader going to the very end.
- The crash tests use the logging from KAS-103.

## Build plan

Each step could be merged alone, and `compact` was refused until the last one. All are done.

1. **Read across gaps:** fetch and time lookup go on to the next segment, and a start accepts gaps.
2. **Rewrite a batch** without some of its records, in every codec, compared with what Kafka writes.
3. **Compact a partition:** the pass, the swap, recovery, and the kills at each step.
4. **Transactions:** aborted records, markers, the aborted list and the two mistakes.
5. **Switch it on:** the settings, the refusal of records without a key, the background task, the client
   tests and the README.

## Not checked yet

- What Kafka Connect and schema registries ask for when they create compacted topics. Flink's
  `upsert-kafka` connector does not create topics, so it asks for nothing. A setting we refuse would show as a
  clear error.
- Nothing was run with librdkafka or Flink for the design; the tests of step 5 have since. That a topic
  with an empty key accepts it, and the reasons Kafka keeps empty batches, were read from its compiled
  classes and not tried.
- How long a pass takes. Kafka does not slow its own down by default, and neither does this design.
