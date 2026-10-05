# KAS-4: native batches and idempotent producer state

Read-only reference research, 2026-10-04. This is design evidence, not implemented
compatibility or failure-test evidence. Scope: pinned Produce v7 / InitProducerId
v3, magic 2, CreateTime, none/LZ4, nontransactional producers. Native Kafka batches
remain canonical; validation may inspect records without converting persistence
to an application/event format. Kascada's stable-storage acknowledgement boundary
is stronger than an ordinary Kafka local append, and must be specified separately.

## Reference pins and reproducibility

References were read through `git show <tag>:<path>`; reference checkouts were not
changed. Kafka `3.4.0` resolves to
`2e1947d240607d53f071f61c875cfffc3fec47fe`; Redpanda `v24.3.7` resolves to
`58938b05ee4c3016e917c0b008e2126c941be111`. Line numbers below refer to those tags,
not current checkout HEAD. No reference code is copied into Kascada.

- [Kafka DefaultRecordBatch.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java): header/CRC documentation and fields, lines 52–129; validation 151–158; offset/sequence accessors 186–214; mutation 370–403; modular sequence arithmetic near 550–570; iterator checks 580–610.
- [Kafka ProduceRequest.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/common/requests/ProduceRequest.java): `validateRecords`, 226–247. [KafkaApis.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/server/KafkaApis.scala): server invokes this per partition at 584–588.
- [Kafka LogValidator.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/LogValidator.scala): batch validation 137–187; record validation 190–215; compressed in-place validation 385–465.
- [Kafka UnifiedLog.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/UnifiedLog.scala): duplicate response / append / state update 927–965; producer duplicate analysis 1053–1086; client base-offset/size/CRC validation 1123–1165; producer replay 1905–1920.
- [Kafka ProducerStateManager.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/ProducerStateManager.scala): bounded range history 62–152; epoch/sequence checks 202–246; snapshot fields/read/write 369–452; expiration/reload near 480 and 614 onward.
- [Kafka TransactionCoordinator.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/transaction/TransactionCoordinator.scala): nontransactional allocation 102–112. [InitProducerIdRequest.json](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/resources/common/message/InitProducerIdRequest.json): v3 PID/epoch fields and flexible encoding.
- [Kafka ProducerConfig.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java): idempotence requirements 237–317; defaults 418–423 and 471–475. [TransactionManager.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java): nontransactional local epoch bump / allocation 473–505.
- [Redpanda producer_state.cc](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/v/cluster/producer_state.cc): completed/in-flight exact range lookup 135–190 and higher-epoch reset 336–349; `producer_state.h:114` retains five finished requests. [rm_stm.cc](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/v/cluster/rm_stm.cc): unknown-producer exception 1133–1151; duplicate waits on original result 1155–1159.

## Native batch contract

Header offsets are bytes from batch start: baseOffset 0, batchLength 8,
partitionLeaderEpoch 12, magic 16, CRC 17, attributes 21, lastOffsetDelta 23,
baseTimestamp 27, maxTimestamp 35, producerId 43, producerEpoch 51,
baseSequence 53, recordsCount 57, records 61. Size is `12 + batchLength`.
CRC32C covers byte 21 through the batch end. Consequently changing baseOffset
and partitionLeaderEpoch preserves CRC and compressed record bytes; changing
attributes/maxTimestamp requires a fresh CRC. CreateTime validation must establish
the actual maximum timestamp; Kafka can correct its header. LogAppendTime is a
separate mutation/configuration contract and outside the selected scope.

Produce v7 permits exactly one nonempty magic-2 batch per topic-partition.
Validate checked length arithmetic, exact framing, minimum 61-byte header, magic,
codec, CRC, positive count and `lastOffsetDelta + 1 == count` for client data.
Kafka rejects nonzero client baseOffset, client control batches and negative
baseSequence when a producer ID is present. Unsupported transaction/control
semantics must fail before admission. Do not infer additional codec support from
Produce v7: its schema allows codecs beyond the chosen none/LZ4 support matrix.

A valid CRC does not establish valid varints, key/value/header bounds, record
counts, timestamp arithmetic or decompressed framing. Iterate to exhaustion with
bounded expanded bytes and CPU work. Kafka's iterator checks remaining bytes after
the declared last record; its validator checks record offsets and timestamps.
Kafka sometimes rewrites bad inner offsets for legacy compatibility; rejecting
malformed magic-2 inner offsets is a deliberate supported-scope policy to document,
not a claim of identical handling for every malformed Kafka input. Preserve valid
compressed record bytes and relative offsets/timestamps. Validation buffers, the
canonical batch, queued I/O and offloaded work must all retain count/byte credits;
backpressure is preferable to unbounded expansion or owner-thread parsing.

CRC excludes assigned baseOffset and leaderEpoch (and length/magic). Recovery must
validate these separately against segment identity, ordered offset ranges,
epoch-start information and the durable commit proof. Header CRC alone cannot
justify accepting an acknowledged prefix with corrupted excluded fields. Strict
client count/relative-offset rules also must not accidentally prohibit future
compacted stored batches containing gaps: input and recovery validation are
separate contracts, even while compaction remains unsupported.

## Producer contract recommendations

- State belongs to `(TopicUUID, partition, producerId)`, with a producer epoch,
  modular sequence frontier and at least five recent successful batch ranges with
  original first/last offsets and batch maxTimestamp. An exact same-epoch range
  retry returns its retained receipt; it is not content-hash identity. A different
  valid payload with the same range must not append another batch. Validate the
  batch before serving its duplicate receipt. Pinned Kafka puts cached maxTimestamp
  into a duplicate Produce response (UnifiedLog:935); a first CreateTime response
  normally has logAppendTime=-1, so do not promise identical whole response bytes.
- Java 3.4 defaults permit five in-flight requests per connection with idempotence.
  Five retry receipts do not bound all active producers/connections. Bound producer
  cardinality, pending requests, waiter count and bytes independently. Do not
  silently evict live durable sequence authority under memory pressure.
- Sequence values wrap modulo `2^31`; legitimate batches may cross that boundary.
  Comparisons such as `firstSequence <= lastSequence` are insufficient. For known
  same-epoch state, require the next modular sequence or an exact retained retry.
  A stale producer epoch yields `INVALID_PRODUCER_EPOCH`; a known higher epoch
  requires sequence zero. Older ranges outside the retained retry window must not
  be relabelled fresh writes while sequence authority remains known.
- An unknown partition producer can start at a nonzero sequence in pinned Kafka;
  Redpanda's `rm_stm` explicitly applies the same exception. This applies to truly
  absent/expired state, not a corrupt checkpoint or failed recovery. Separate
  legitimate absence from damaged durable authority; corruption cannot become an
  empty healthy producer table. State expiration/retention needs an explicit policy
  and tests; unlimited historical exactly-once replay is not promised.
- Null transactionalId InitProducerId returns a newly allocated durable PID with
  epoch zero even when v3 carries prior identity fields. Java's nontransactional
  recovery can increment the same PID's epoch locally without an allocator call;
  the partition engine must accept that higher epoch with valid sequence reset.
  At epoch 32767 the client allocates a new PID instead of wrapping. Epochs are
  partition-local fencing authority, not catalog allocation epochs or shard epochs.
- Reserve pending sequences/offsets at the owner, and make pending duplicates wait
  for the original stable result. They cannot return early success or consume new
  offsets. A failed/cancelled client connection does not cancel admitted storage
  work or authorize reuse. On append/sync failure resolve or fence pending suffixes
  before admitting successors; do not advance committed sequence state ahead of
  committed data. Sibling partitions have independent results, not a cross-topic
  Produce transaction.

Expiration must be decided and serialized at the producer owner before admitting
its durable command. Its expected state must include activity/version changes, not
only epoch and last offset if duplicate retries refresh activity. A local pending
queue cannot be an unrecorded apply predicate: recovery has no such queue and must
replay the same committed expiry decision. Persist broker activity time in a concrete
sealed command/envelope field; CreateTime records and checkpoint-only timestamps
cannot reconstruct the latest post-checkpoint activity.

A checkpoint must be versioned, checksummed and bound to topic identity and a
verified committed prefix. Persist full five-range receipts or replay enough
verified history to reconstruct them before serving clients. Kafka's snapshot
stores only the newest range; adopting its shape alone does not preserve five
retry receipts across restart. Checkpoint publication cannot outrun stable data,
and deleting old segments cannot delete the only proof needed for retained
producer authority. Batches and producer-state changes commit together; recovery
rebuilds from the chosen committed prefix rather than blindly trusting appended
but uncommitted bytes. Kascada's checkpoint format is its own design, not a promise
of Kafka/Redpanda data-directory interchangeability.

## Tricky acceptance tests

1. Compare stored/fetched compressed record bytes before/after offset and leader
   epoch assignment; independently recompute CRC and decode keys, nulls, headers
   and timestamp deltas. Correct a wrong maxTimestamp with a fresh CRC, or document
   an explicit rejection policy; never persist an invalid corrected header.
2. Recompute valid CRC on malformed record lengths, count/offset mismatch,
   trailing records, offset deltas, codec/frame damage and expansion bombs. Reject
   before offsets or durable producer state change. Invalid partitions must not
   prevent valid sibling partition handling when request framing is decodable.
3. Lose replies for five consecutive same-producer batches, crash at every
   data/sync/checkpoint boundary, then retry every range. Return original offsets
   with no duplicate log records. Retry an identical sequence range with changed
   valid payload; the first receipt wins. Test pending duplicate waiters and bounded
   waiter saturation separately.
4. Exercise modular wrap within a batch and between batches; delayed stale epoch,
   higher epoch sequence zero, higher epoch nonzero rejection, unknown nonzero
   acceptance, and a valid client-local epoch bump without InitProducerId.
5. Test old receipts outside the five-range window; corrupt/missing/ahead checkpoint;
   retained authority after segment deletion; explicit producer expiration and
   topic deletion/recreation. Compare legitimate absent state with lost state.
6. Fill pending buffers and producer table capacity while sync is slow/failing;
   disconnect/cancel clients, stop and recover. Verify no false success, no leaked
   credits, no owner starvation and no skipped committed sequence. Test actual
   Java 3.4 default idempotent producers with concurrent sends, not just hand-made
   sequence fixtures or a max-in-flight reduction.

Kafka's pinned `ProducerStateManagerTest.scala:109–152` supplies independent
wrap-around examples, including a batch crossing the signed-int boundary.
The above tests remain implementation obligations; this research did not execute
an implemented Kascada broker or establish its failure guarantees.
