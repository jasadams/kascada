Batches before and after Apache Kafka 4.4.0 compacted them, so that the tests need no Kafka.
Each file is a partition's segment files, one after the other.

- `.produced`: the segment being written, before it was sealed.
- `.compacted`: after the log cleaner had run.
- `.compacted-again`: after two of the records were replaced and the cleaner ran again, so
  that batches which already had a time for deletes were rewritten.

`append-time` is a topic with `message.timestamp.type=LogAppendTime`.

To record them again, start a Kafka 4.4.0 broker (KRaft) with `log.cleaner.backoff.ms=200`
and run, from an empty output directory's parent:

```sh
java -cp "$KAFKA/libs/*" CompactionFixtures.java 127.0.0.1:PORT KAFKA_LOG_DIR OUT_DIR
```
