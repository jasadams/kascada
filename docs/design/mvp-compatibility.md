# MVP compatibility

Issue: [KAS-1](https://trakkt.app/issues/KAS-1). Evidence collected 2026-10-03.
Status: independently reviewed baseline contract for the pinned local base-stack
artifacts. No Kascada Kafka implementation has been tested.

This contract defines only the compatibility required for the Arcstream MVP,
using the pinned clients and deployment profile below. Full practical Kafka
compatibility is a future consideration beyond the MVP, to be expanded and
validated in later stages. This baseline does not promise support for the wider
Kafka ecosystem or all Kafka APIs, versions, configurations and semantics.

## Approved MVP scope reconciliation — 2026-10-08

[KAS-42](https://trakkt.app/issues/KAS-42) records the user-approved audit;
[KAS-51](https://trakkt.app/issues/KAS-51) records exclusions. The finish line is
unchanged pinned Arcstream on one persistent broker. Replication, tiering,
transactions, security, compaction and general Kafka expansion remain post-MVP.
This supersedes broader implementation promises in earlier design snapshots;
the original capture artifacts and reviews remain historical evidence. In particular,
[ownership/metadata](ownership-metadata.md) retains the future deletion state machine,
CreateTopics reply and physical-quarantine wording; these are excluded MVP activation
requirements under this audit, while UUID/creation/restart authority is unchanged.
[Log durability](log-durability.md) retains format and internal lifecycle contracts;
its future user-retention implementation is outside this MVP.

Supported topic creation retains stable UUID identities and exact durable
creation/restart authority. Topic deletion/recreation and all-bucket deletion
acceptance are excluded. User logs retain local history up to configured disk
bounds with no automatic deletion. No cleanup.policy=delete or seven-day user-log
retention default is promised; reject unsupported cleanup/retention options,
including retention.ms/retention.bytes, rather than accepting or ignoring them.
Keep log-start truthful and refuse admission safely when disk/reserve bounds are
exhausted; never discard history to make capacity pressure pass.

Persisted indexes are optional acceleration when bounded scanning satisfies read
limits. Physical orphan movement is optional; nonadoption, exact accounting and
safe repeat-restart are required. Durable producer activity/expiry remains required,
including its separate seven-day idle policy; coordinator offset expiry and
internal source lifetime/replacement anchors remain required. These internal
lifecycles do not authorize automatic user-log deletion.

If actual unchanged client/deployment evidence contradicts an exclusion, record
and block it for scope resolution. Do not alter Arcstream settings or infer
additional API support from capture administration. This audit reruns no matrix
and claims no new broker compatibility.

## Baseline and provenance

Use [the artifact manifest](../evidence/kas-1/artifact-manifest.json),
[capture container configuration](../evidence/kas-1/capture-containers.json) and
[reproduction instructions](../evidence/kas-1/README.md). The manifest records
full image IDs/digests, source HEAD, working-tree status and SHA256 hashes of
relevant files. Run by image ID rather than mutable `latest` tags.

Arcstream HEAD is `365e6eb00162e671366b23175929b00e7e59c135`, with local
modifications. Current source is evidence about intended configuration; it is
not proof of the contents of cached images. Dependency strings were inspected
in the Rust executables; Flink job/connector bytecode and image JARs were inspected.
No source revision labels exist for the FlareDB image, so its exact build commit
remains unknown. The full executable image ID pins the tested artifact regardless.

The selected baseline is the checked-in base Compose stack. The local ignored
override adds an Iceberg/Pinot benchmark and contains credentials. Its contents
are excluded; only its hash is retained. Existing running evaluation containers
were not used or modified. This document does not inventory a remote/live
deployment or imply that these images match one.

The capture uses a fresh isolated Podman network and fresh broker/application
state. Five topics are provisioned with three partitions and replication factor
one. This explicit layout exercises multiple partitions; it is a capture fixture,
not a claim about production topic configuration. Redpanda v24.3.7 uses one worker,
512 MiB and dev-container mode. Topic configuration snapshots include
`write.caching=true`, `flush.ms=100` and `flush.bytes=262144`; `acks=all` here is
not evidence of a per-request stable-storage barrier.

## Clients and lifecycle

| Component | Pinned dependency evidence | Required behavior |
| --- | --- | --- |
| Event producer | Binary: rdkafka 0.36.2, rdkafka-sys 4.10.0+2.12.1 | Normal mode awaits delivery per send; backfill queues LZ4 batches. Tenant key and event timestamp survive. Producer defaults acks=all, idempotence=false; 5-second message timeout. |
| Identity Flink job | Image JARs: Flink 1.20.1, connector 3.3.0-1.20, Java Kafka 3.4.0 | Explicit source assignment on raw-events, group flink-identity-resolution; committed offsets with earliest fallback. Outputs unified-events and identity-merges. |
| Profile Flink job | Same inspected job JAR | Explicit assignment on unified-events, group flink-profile-updater; outputs profile-updates keyed by canonical identity. |
| Session Flink job | Same inspected job JAR | Explicit assignment on unified-events, group flink-sessionization; outputs session-events. |
| FlareDB 1.0.49 | Binary: rdkafka 0.39.0, librdkafka 2.12.1 | Metadata discovery and per-partition manual assignment; read-committed fetch. Ingests unified-events, profile-updates and session-events. |
| Query API | Binary: rdkafka 0.39.0, librdkafka 2.12.1 | Classic subscribed groups query-api-events and query-api-subscriptions; automatic commits plus asynchronous per-message commits; latest reset; read-committed fetch. |

Flink sources use `assign`, not Kafka subscription rebalancing. The connector
commits offsets asynchronously after completed checkpoints by default. Kafka
offsets and Flink checkpoint state are distinct recovery authorities; support
unmanaged-member offset commits rather than requiring a JoinGroup first.

The inspected Flink sinks do not set a delivery guarantee. Connector 3.3 defaults
to **DeliveryGuarantee.NONE**. Java Kafka 3.4 defaults to **idempotence enabled**,
acks=all and no transactional ID. Actual Produce headers contain nonnegative
producer IDs, epochs and nontransactional batches, and InitProducerId is observed.
Exactly-once Flink checkpoints do not make these sinks transactional or guarantee
checkpoint-flushed output. Preserve the current behavior; do not claim pipeline
exactly-once delivery or disable idempotence to make the broker pass.

FlareDB source inspection, both current rust-olap
`0c85161a2a54f18296f43b15a268179e41ef65cb` and historical candidate
`db76470230bfd1601776c65508579ec02b765686`, shows manual assignment, auto commit
disabled, earliest start or external checkpoint+1, and no Kafka offset commits.
Resume offsets live in FlareDB's table checkpoint files. Timestamp proximity does
not prove the historical candidate built the image. Captures corroborate manual
fetch behavior without group join/commit requests in the observed FlareDB phase.
Do not assume later Iceberg recovery features exist in this artifact.

Query consumers specify fetch wait 500 ms, minimum 1,024 bytes and initial
per-partition fetch limit 524,288 bytes. Their 4 MiB local queue setting is a
client buffer bound, not a broker response limit. Librdkafka's default
`isolation.level=read_committed` is confirmed by captured Fetch requests for the
Rust consumers; the Java/Flink source fetches are read-uncommitted.

Query consumer polling is conditional on active broadcast receivers. Open both
GraphQL subscriptions (`profileUpdates` and `liveEvents`) through `/graphql/ws`
before claiming that their fetch and commit paths were exercised. Startup-only
captures establish group demand but omit these active-consumer paths. The replay
harness opens actual subscriptions, without changing Kafka configuration.

## API/version matrix

These are versions actually requested from Redpanda by the pinned artifacts and
capture administration. They are evidence for the initial implementation scope,
not a declaration that Kascada supports them. Advertise only implemented versions
and semantics. Client release schema ranges are broader and are not MVP promises.

| API key/name | Observed versions | Contract |
| --- | --- | --- |
| 18 ApiVersions | 3 | Correct negotiation, flexible body/tag handling and API ranges; this response uses header v0. |
| 3 Metadata | 8 | Partition/leader discovery, topic errors and listener-correct advertised addresses; never expose the backing broker address. |
| 0 Produce | 7 | Native magic-2 batches, none/LZ4, partition errors/offsets, acks and timeout semantics; durable producer sequence/epoch rules for idempotent clients. |
| 1 Fetch | 11 | Offset/byte/min-bytes/wait limits, sessions, readable high watermark, last stable offset and aborted-transaction fields; read-committed visibility. |
| 2 ListOffsets | 4 | Earliest/latest and timestamp/reset behavior, with correct isolation and epoch fields. |
| 10 FindCoordinator | 2, 3 | Group coordinator discovery for subscribed consumers and assigned-source offset operations. |
| 9 OffsetFetch | 7 | Durable committed offsets and missing-offset semantics. |
| 8 OffsetCommit | 8 | Managed generation/member validation and explicitly assigned/unmanaged commits; asynchronous replies remain real commits. |
| 11 JoinGroup | 5 | Classic group membership, supported assignor negotiation, rebalance timeouts and generation authority. |
| 14 SyncGroup | 3 | Correct generation/member checks and assignment distribution. |
| 12 Heartbeat | 3 | Membership liveness and rebalance/expired-generation errors. |
| 22 InitProducerId | 3 | Real producer allocation/epoch lifecycle and fencing consistent with log commitment and recovery. |
| 19 CreateTopics | 6 | Capture administration only; excluded from required MVP API support. General startup/local CLI provisioning remains required. |
| 32 DescribeConfigs | 4 | Capture administration only; excluded from required MVP API support. Do not advertise this unimplemented API. |

LeaveGroup is a lifecycle requirement for classic groups even though abrupt
container stops do not prove a wire version. The pinned librdkafka 2.12.1
`rd_kafka_LeaveGroupRequest` selects versions 0–1; plan version 1 and verify a
graceful close with that library during group lifecycle acceptance. This is
source-derived, not an observed request. Java 3.4 can use OffsetForLeaderEpoch
when validating positions against advertised epochs; inspect the final trace
summary for observations after broker reconnect. Before excluding or advertising
that capability, add a targeted
epoch/leader-change test and choose tested versions. The broker must retain room
for this feature and cannot fabricate epochs or API support. These conditional
versions remain explicit implementation-planning follow-ups, rather than hidden
assumptions that every client operation has been captured.

Transactional producers, security/authentication, compaction, schema registry and
Pandaproxy are absent from the selected client configuration and captured Kafka
workloads. Defer their implementation for this MVP and publish those exclusions.
Read-committed fetch does not permit claiming transaction support: for a supported
nontransactional log, last stable offset equals high watermark, log-start offset
remains accurate, and aborted-transaction metadata is empty. Reject transactional
InitProducerId requests and transactional/control batches before admission while
those operations remain unsupported. Remote deployment overrides
would require a new baseline before extending this contract to them.

## Request admission and ownership contract

The connection owns bounded frame parsing, negotiated decoding and response
correlation. Enforce byte/count limits before allocating frames or decompressing;
compressed and expanded sizes require separate budgets. Validate framing, batch
length/CRC, tags and requested semantics before admission. Native compressed
records remain canonical; validation does not authorize per-event log conversion.

Route each partition operation by stable identity to its owning shard through
bounded queues. One request may cover multiple partitions and owners. Aggregate
partition results without a global partition lock; preserve ordering required by
the Kafka protocol and producer sequence rules. Correlation IDs do not remove
protocol response-order requirements. Preserve per-partition append order across
pipelined requests. No protocol handler writes files directly.

An admitted operation survives an abandoned response according to its commit
contract: timeout, lost reply or connection cancellation cannot undo a committed
append or establish that an unacknowledged write failed. Retries for idempotent
producers consult durable sequence state. Error responses distinguish retriable
availability/admission failures from invalid requests, stale ownership, fencing
and unsupported semantics. Return success only after the declared completion
boundary, including consumer offset/metadata operations.

Fetch wait/min-bytes, throttling and queue pressure must use bounded waiting with
deadlines and cancellation; do not accumulate one unbounded task per request.
The numerical limits and acknowledgement budgets are established by KAS-2;
runtime ownership by KAS-3; log commitment/recovery by KAS-4; identities,
coordinator authority and metadata lifecycle by KAS-5. This document supplies
client constraints rather than prematurely deciding those implementations.

Provision configured topics before starting Flink sources: producer auto-creation
alone does not resolve the discovery/startup race. General startup definitions or
a local CLI use the canonical catalog/creation/storage authority with durable
receipts; application names/layouts remain deployment inputs. CreateTopics6 and
DescribeConfigs4 are capture-admin evidence, not mandatory MVP operations. Reject
unsupported APIs/configuration honestly; never echo successful admin fixtures.

## Evidence and limitations

The diagnostic proxy forwards bytes unchanged and logs metadata only, including
hashed client IDs, API/version/correlation, lengths, selected batch headers and
Fetch isolation. It does not store event payloads, raw client IDs or topic/group
strings. Broker advertised metadata deliberately routes back through the proxy.
Frames/connections/pending requests are bounded; the harness has no performance
or Kafka-broker compatibility claim. Its synchronous logging and framing copies
make these captures unsuitable for performance benchmarking.

The fixtures cover startup/provisioning, normal ingestion, finite synthetic LZ4
backfill, all three running Flink jobs and completed checkpoints, FlareDB,
query group rebalancing, broker/proxy reconnects and consumer restarts. Additional
inventory API calls are distinguished from application requirements. Initial
failed startup and controlled disconnect errors remain visible in the evidence;
they are not silently counted as successful scenarios.

Capture evidence establishes request negotiation and lifecycle scope. It does
not prove Kascada correctness, Redpanda power-loss durability, independent
backfill delivery or end-to-end business acceptance. Those require later real
broker implementation and MVP evidence. Source/image provenance uncertainty and
conditional lifecycle versions are retained explicitly above. A new artifact,
override or delivery/security profile invalidates the corresponding baseline
assumptions and requires capture refresh.

The active replay records 26,325 requests and 16,409 decoded successful
partition-level OffsetCommit results (error code zero), with no decoded commit
errors. These counts include both application commit styles; they do not measure
unique input events. Both query subscriptions delivered messages with zero
GraphQL errors. All three Flink jobs were running and each completed checkpoints.
See [the summary](../evidence/kas-1/trace-summary.json) and replay observations.
The proxy emitted a normal stop, and fixture cleanup completed without errors.
Controlled restart/disconnect errors are retained and counted separately.

Component mapping is conservative: a socket opened before its container's address
observation, or a very short-lived backfill container, can remain unmapped. The
summary does not guess a role for those requests. Mapped query, FlareDB and Flink
requests establish their required paths; aggregate batch headers additionally
show the finite backfill's LZ4 format. This is client scope evidence, not a proof
of Kafka idempotence correctness or complete pipeline delivery.

## Independent review

Java/Flink, Rust/FlareDB and protocol-harness reviewers found no blocking design
issues. Follow-ups were incorporated: precise nontransactional read-committed
frontiers, provisioning order, truthful admin configuration semantics and
successful commit-response evidence. LeaveGroup version testing and Java epoch
validation remain explicit prerequisites for group/client lifecycle acceptance
in KAS-6's implementation breakdown.

## Primary references

- Arcstream: `deploy/docker-compose.yml`, `event-producer/src/main.rs:704,1086,1106`,
  `query-api/src/streaming/{consumer,event_consumer}.rs`, `flink/Dockerfile`,
  and the three Java job classes under `flink/identity-resolution/src/main/java`.
- FlareDB: rust-olap `src/ingestion/task.rs`, `checkpoint.rs` and
  `src/table_config_loader.rs`; artifact inspection takes precedence over an
  unverified source-to-image relationship.
- [Versioned librdkafka 2.12.1 defaults](https://github.com/confluentinc/librdkafka/blob/v2.12.1/CONFIGURATION.md).
- [Flink connector 3.3 sink defaults](https://github.com/apache/flink-connector-kafka/blob/v3.3.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/sink/KafkaSinkBuilder.java).
- [Flink connector source assignment](https://github.com/apache/flink-connector-kafka/blob/v3.3.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/reader/KafkaPartitionSplitReader.java).
- [Kafka 3.4 producer defaults](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java).
- [Kafka protocol schemas](https://github.com/apache/kafka/tree/3.4.0/clients/src/main/resources/common/message).
