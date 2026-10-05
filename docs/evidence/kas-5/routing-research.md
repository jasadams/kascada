# KAS-5 routing, ownership and request-lifetime research

Research date: 2026-10-03. These are recommended contracts, not implemented broker
capabilities. Read with `docs/architecture.md`, `docs/goals.md`, `docs/mvp.md` and
KAS-3's isolated runtime evidence. No consensus algorithm or remote routing
implementation is selected here.

## Primary reference scope

- Apache Kafka **4.1.0**, tag commit
  `13f70256db3c994c590e5d262a7cc50b9e973204`. Schema facts below do not imply
  Kascada supports all versions advertised by this release.
- Redpanda local reference HEAD
  `3cfce474a872090e7c74d14181885f5838c54cf2`. This checkout is not the pinned
  v24.3.7 benchmark artifact. Links below pin the inspected revision.
- KAS-3 probe demonstrates local ownership/admission/I/O lifetimes on opaque
  frames. It does not establish Kafka ordering, stable metadata, leader fencing,
  crash recovery or distributed authority.

## Keep four concepts distinct

| Concept | Minimal recommended contract | What must not be inferred |
| --- | --- | --- |
| Stable partition identity | Durable topic incarnation ID plus partition index, scoped to stable cluster identity | Topic name alone cannot distinguish deletion/recreation |
| Metadata revision | Version of authoritative durable metadata and its published snapshot; partition-scoped changes remain identifiable | An unrelated metadata revision must not fence an otherwise valid owner |
| Local owner lease | Partition identity, shard identity and generation scoped to the process incarnation; exactly one active mutable owner | Local shard movement is not distributed leadership or a Kafka leader change |
| Kafka leader epoch | Partition log/leadership-history epoch exposed by supported Kafka APIs and preserved with log history | Not the metadata revision, producer epoch, owner generation or broker incarnation |

Kafka Metadata distinguishes topic IDs, leader broker IDs and leader epochs;
Fetch has separate current leader, last-fetched and fetch-session epochs. Ordinary
Produce requests do not carry a partition leader epoch. Do not invent one or use
a producer's epoch to fence broker leadership.
[Metadata schema](https://github.com/apache/kafka/blob/13f70256db3c994c590e5d262a7cc50b9e973204/clients/src/main/resources/common/message/MetadataResponse.json),
[Fetch schema](https://github.com/apache/kafka/blob/13f70256db3c994c590e5d262a7cc50b9e973204/clients/src/main/resources/common/message/FetchRequest.json),
[Produce schema](https://github.com/apache/kafka/blob/13f70256db3c994c590e5d262a7cc50b9e973204/clients/src/main/resources/common/message/ProduceRequest.json).

Redpanda keeps local shard lookup separate from partition leadership. Its shard
table rejects older log revisions to protect deletion/recreation races; Produce
looks up the shard, then rechecks partition existence and leadership on that shard.
This supports the separation above, not copying its exact types or implementation.
[Shard table](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/cluster/shard_table.h),
[Produce owner lookup/revalidation](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/kafka/server/handlers/produce.cc#L363).

## Minimal local routing boundary

Resolve a protocol topic name/ID using one immutable metadata snapshot; create a
work item containing stable partition identity, expected owner generation,
operation parameters, immutable/owned native batch bytes, internal request identity
and a bounded completion destination. An observed metadata revision is diagnostic
context, not a substitute for the partition's identity and owner fence.

The destination owner validates partition incarnation, current owner generation
and lifecycle state before partition admission or allocation of offsets. Missing,
deleted, draining or stale targets return an explicit internal routing result.
A bounded refresh/re-dispatch is allowed only for a result proving the operation
was not accepted. Do not retry an operation with an ambiguous append outcome.
Map internal routing results to the error supported by the actual Kafka API/version;
do not expose internal shard IDs or generations as Kafka epochs.

Prefer fixed ownership initially. If ownership later moves: stop new old-owner
admission, drain accepted work including detached I/O and reply obligations,
checkpoint/transfer or recover state, then publish the new owner generation.
Old completions must stay associated with their original request and lease;
they cannot mutate the replacement owner's state. A local move alone does not
change the Kafka leader epoch. Do not implement speculative remote transports or
fake elections merely to express this boundary.

Future distributed writes additionally require commit-time leadership fencing.
Checking leadership before an awaited operation is insufficient when authority can
change during that await. The eventual commit mechanism must reject stale terms;
the router cannot create that guarantee. Supported client epoch checks must follow
Kafka API semantics: Redpanda's Fetch helper treats a lower client epoch as fenced,
a higher one as unknown, and a negative unspecified epoch as no epoch check.
[Epoch validation helper](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/kafka/server/handlers/details/leader_epoch.h).

## Multi-partition requests and pipelining

Nontransactional multi-partition Produce has per-partition results, not a request
transaction. An accepted partition may commit while another fails; never roll back
its successful result or silently reappend it because a sibling failed. Transactions
remain an explicitly unsupported feature until their commit/visibility protocol is
implemented. Partition order is owner-defined, with no cross-partition total order.
Keep result slots in request order for deterministic assembly, while distinguishing
that convenience from protocol fields keyed by topic/partition.
[Produce response schema](https://github.com/apache/kafka/blob/13f70256db3c994c590e5d262a7cc50b9e973204/clients/src/main/resources/common/message/ProduceResponse.json).

Preserve request dispatch order on each connection and wire response order,
including no-response requests occupying their sequencing position. Correlation
IDs alone are insufficient: Kafka NetworkClient removes the oldest in-flight
request before parsing the response against its header. Redpanda explicitly waits
for ordered dispatch, permits background completion and buffers completed responses
until their connection sequence can be sent. A supported `acks=0` request emits no
Produce response; errors must follow the supported API's connection behavior.
[Kafka NetworkClient receive path](https://github.com/apache/kafka/blob/13f70256db3c994c590e5d262a7cc50b9e973204/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L994),
[Redpanda dispatch/response sequencing](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/kafka/server/connection_context.cc#L1017).

Separate an enqueue/accepted stage from terminal completion. Later connection work
may overlap only after earlier operations' required sequencing is established;
do not accidentally reorder same-partition writes while awaiting admission.
Bound connection requests, response reorder buffers, retained frame bytes,
partition queues and outstanding I/O independently. A stalled first response can
retain later completions, so completed work still consumes reply/frame credit.
Connection/protocol frame admission and partition-body admission are different:
a Kafka request may already contain several partitions in one bounded frame.
Do not assume KAS-3's small per-frame partition header can be copied directly.

Fetch also needs deliberate aggregation: Kafka's schema says request partition
order matters to processing from version 3. Request-wide byte/min-byte/wait rules
must be enforced by the aggregator, not independently granted in full to each owner.
Respect documented oversized-first-batch exceptions rather than promising strict
byte limits the supported Kafka contract does not provide.
[Fetch schema](https://github.com/apache/kafka/blob/13f70256db3c994c590e5d262a7cc50b9e973204/clients/src/main/resources/common/message/FetchRequest.json).

## Request lifetime and authority

Before partition acceptance, a canceled waiting request may withdraw and release
its frame/admission leases once no queue or task retains it. After acceptance,
client disconnect or deadline means lost interest, not proven rollback. The owner
must resolve accepted append work, retain credits through physical I/O completion,
and dispose of its bounded reply obligation. A timeout can coexist with a committed
record; retry safety depends on implemented Kafka producer idempotence, not internal
request IDs or connection correlation IDs. Never promise exactly-once delivery from
request deduplication.

The authoritative partition owner assigns offsets and validates producer sequence
state. Offset reservation before acceptance must not become a second append path.
The owner establishes appended, durable and committed/visible frontiers; the router
reports its result without recomputing success from a write callback. For CreateTime
preserve validated producer timestamps; for LogAppendTime the append authority
chooses the timestamp once. Replication/replay receives assigned offsets, epochs and
timestamps rather than rerunning nondeterministic assignment. Kafka's log validator
assigns last offsets, partition leader epochs and append-time timestamps.
[Kafka log validator](https://github.com/apache/kafka/blob/13f70256db3c994c590e5d262a7cc50b9e973204/storage/src/main/java/org/apache/kafka/storage/internals/log/LogValidator.java#L265).

Stable cluster/broker/topic identity and eventual global producer-ID allocation
belong to authoritative durable metadata management, not arbitrary connection or
shard handlers. Per-partition producer epoch/sequence validation belongs with its
log commitment and recovery state. Defer an API honestly until both allocation and
retry semantics exist; a fabricated successful InitProducerId is not an attachpoint.

## Future attachpoints without selecting consensus

- Replica catch-up uses stable partition identity, committed prefix, leader-epoch
  history, deterministic batches and required producer/state checkpoints. Tail
  reconciliation must not reset acknowledged offsets or treat corruption as empty.
- Sealed tier segments retain topic incarnation and offset/epoch identity. Upload
  completion is not manifest publication; verify objects, fence authoritative
  manifest publication, then allow local eviction. Reads return through the same
  owner/admission path, with bounded remote/cache jobs.
- Single-node-to-cluster conversion preserves cluster/topic identities, offsets,
  metadata and producer/group state. Add replicas using an explicit snapshot/catch-up
  and authority transition; reject unsupported higher replication rather than
  pretending multiple local workers are replicas.

Redpanda's remote paths include partition revision and archiver term; its archiver
ties work to leadership/term and publishes metadata through its state machine.
These illustrate why remote objects and publication need identity/fencing, not a
requirement to adopt its Raft implementation or object layout.
[Remote object paths](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/cloud_storage/remote_path_provider.cc#L103),
[Archiver lifecycle/fencing](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/cluster/archival/ntp_archiver_service.cc#L1330).

Recommended acceptance tests for later implementation: stale owner generation,
deleted/recreated same-name topic, unrelated metadata update, mixed-success Produce,
same-partition pipelined dispatch, out-of-order owner completion with ordered wire
responses, timeout before/after acceptance, disconnect with I/O pending, and drain
under full request/response budgets. These tests must exercise one authoritative
append path and the eventual storage boundary; the runtime probe is not sufficient.
