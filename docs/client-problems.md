# Problems in Kafka clients

Faults we found in client libraries while testing Kascada. They can happen on any broker.

## librdkafka 2.16.0 can skip records, or read them again

Found in January 2027 (KAS-103), through the Rust client rdkafka 0.40.0. We know of no
version with a fix, and have not reported it to the librdkafka project.

**What goes wrong.** After a rebalance, a consumer can jump to another place in a partition
it is reading. Where to depends on `auto.offset.reset`:

- `latest` (librdkafka's default): it jumps to the end and **skips** the records in between.
- `earliest`: it jumps to the start and reads records again. A program that copies records
  copies them twice.

It happens like this:

1. A consumer gets a partition with no committed offset, and asks the broker where it starts
   (`ListOffsets`, for `auto.offset.reset`).
2. Before the answer comes, a rebalance takes the partition away and gives it back. By then
   another member has read part of it and committed its position. The consumer starts
   reading from there, correctly.
3. The answer to the first question comes. librdkafka sees that it is out of date, but sets
   its timer to ask again without checking that the partition is already being read
   (`rd_kafka_toppar_handle_Offset` calls `rd_kafka_toppar_offset_retry`, in
   `rdkafka_partition.c`).
4. The new answer moves the partition to its end or its start.

Transactions don't prevent it: the wrong position is committed like any other.

**Evidence.**

- Two tests in `tests/librdkafka.rs` make the first answer late, on an unchanged broker. The
  consumer should read offsets 10 to 19. With `latest` it reads 10 and then nothing. With
  `earliest` it starts again from 0 part way. The tests are ignored because they fail. Run
  them after updating rdkafka, and remove this section and the README's warning once they
  pass:

  ```sh
  cargo test --test librdkafka a_late_starting_offset -- --ignored
  ```

- With every `ListOffsets` answer one second late, the crash tests (`earliest`) copied
  records twice in 9 of 60 runs. After they were changed to commit a starting offset first: 0 of 60.

**Not proven.** The crash tests copied records twice a few times before they kept logs that
show the client's position. This fault explains those runs, but we can't show that it caused
each of them.

**How to avoid it.** Commit a starting offset for every partition before the program starts,
so that the client doesn't have to ask. It still asks when it has no usable offset: for
partitions added to a topic later, when the records at a committed offset have been deleted
(by retention, for example), and on brokers that delete the offsets of idle groups.

## librdkafka 2.16 can stall after the only broker restarts

librdkafka forgets a broker it can't reach. It can then wait for the group's coordinator
without asking anyone who it is, and `sendOffsetsToTransaction` never returns. With one
broker, set `metadata.recovery.strategy=none`.

To see whether an update fixes it, remove that setting in `src/group_kill_test.rs` and run
its tests: with librdkafka 2.16.0, most runs failed without it.

## rdkafka 0.40.0 waits up to 100 ms in `flush` and `commit_transaction`

`BaseProducer::flush` calls `poll` with 100 ms, and `poll` returns only when that time is up,
even if every record was delivered earlier. `commit_transaction` calls `flush` first. So with
records still on their way, each commit takes at least 100 ms, whatever the broker does.
Nothing is lost, but a program that commits often is slow, and a measurement shows the
client's wait instead of the broker's speed.

To avoid it, call `flush` with 1 ms until it succeeds, then commit.
`examples/measure.rs` does this.
