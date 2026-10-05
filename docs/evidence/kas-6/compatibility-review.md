# KAS-6 compatibility research and implementation gates

Issue: [KAS-6](https://trakkt.app/issues/KAS-6). Source review, 2026-10-04.
This resolves protocol planning questions; it is not evidence that a Kascada broker
implements any API. No new client/runtime capture was executed for this review.
KAS-1's observations, KAS-4's storage commitments and KAS-5's authority/lifecycle
contracts remain authoritative inputs.

## Source pins

Kafka `3.4.0` = `2e1947d240607d53f071f61c875cfffc3fec47fe`; Redpanda `v24.3.7` =
`58938b05ee4c3016e917c0b008e2126c941be111`. References were read with `git show`,
without changing sibling checkouts. Kafka paths/line numbers below refer to this pin.
The local packaged librdkafka source is
`~/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/rdkafka-sys-4.10.0+2.12.1/librdkafka/src/rdkafka_request.c`,
SHA-256 `0b265bf870e735b4c288647924ce5352e8f1828c2965702cd40bfaf8b848d46b`.

Relevant primary sources:

- [Fetcher.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java), `validateOffsetsIfNeeded:498`, API eligibility/skipping `806–844`; [OffsetsForLeaderEpochRequest.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/common/requests/OffsetsForLeaderEpochRequest.java), consumer builder `57–65`; [OffsetsForLeaderEpochClient.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetsForLeaderEpochClient.java), request fields `prepareRequest` and response retry/error handling.
- [LeaderEpochFileCache.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/server/epoch/LeaderEpochFileCache.scala), lookup `188–225`, same-offset epoch collapse `96–99`, retention-start adjustment `245–263`; [Partition.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/cluster/Partition.scala), current-epoch fencing `399–410`, epoch lookup `1523–1543`.
- [FetchSession.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/server/FetchSession.scala), full/incremental/error paths `768–825`; [FetchMetadata.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/common/requests/FetchMetadata.java), sentinels/wrap `28–92`.
- Kafka `clients/src/main/resources/common/message/` pinned [schemas](https://github.com/apache/kafka/tree/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/resources/common/message): `LeaveGroup{Request,Response}.json`, `OffsetForLeaderEpoch{Request,Response}.json`, `Fetch{Request,Response}.json`, `CreateTopics{Request,Response}.json`, `DescribeConfigs{Request,Response}.json`.
- [GroupCoordinator.scala](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala), leave `645–709`; [LeaveGroupResponse.java](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/common/requests/LeaveGroupResponse.java), pre-v3 member error promotion `59–75`.
- [librdkafka v2.12.1 rd_kafka_LeaveGroupRequest](https://github.com/confluentinc/librdkafka/blob/v2.12.1/src/rdkafka_request.c), packaged lines `2148–2175` select versions 0–1, use a five-second best-effort request and no retries.
- Redpanda pinned `src/go/rpk/pkg/cli/topic/` [create.go](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/go/rpk/pkg/cli/topic/create.go): lines `69–88` build CreateTopics with five-second timeout; [describe.go](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/go/rpk/pkg/cli/topic/describe.go): `258–265` builds topic DescribeConfigs.

## Resolve the epoch API conservatively

**Implement OffsetForLeaderEpoch v3 before Java/Flink epoch/restart acceptance.**
It is source-required planning scope, not an observed KAS-1 version. Java 3.4 skips
position validation when the broker does not advertise a usable version >=3;
consumer request builders require >=3. A passing pipeline after omitting this API
would not prove the intended epoch validation path. Advertise v3 only once its
semantics are implemented; do not advertise v4 or manufacture epochs to cause a
client request or avoid it.

KAS-5 leadership acquisition and KAS-4 sealed EpochStart history supply actual
current authority and historical epoch boundaries. Lookups run at the partition
owner. Distinguish **currentLeaderEpoch**, which fences metadata, from **leaderEpoch**,
which asks about a past data epoch. Current request epoch -1 means unspecified;
lower current epoch returns FENCED_LEADER_EPOCH, higher returns UNKNOWN_LEADER_EPOCH.
Missing topic/partition, nonserving ownership and storage failure retain their
proper partition errors and response fields.

For requested data epochs, model the pinned cache algorithm: current/latest epoch
ends at the applicable log tail; an intermediate requested epoch returns the floor
known epoch and next greater epoch's start; a request older than retained history
returns the requested epoch and earliest retained epoch start; undefined or newer
than all known history returns undefined epoch/offset (-1/-1). Retention preserves
an anchor at L, and empty epoch intervals must remain meaningful. The pinned cache removes older entries whose startOffset is greater
than or equal to a new epoch start (`96–99`), so repeated empty epochs at the same
offset collapse in its query projection. Preserve durable authority EpochStart
records separately and pin a bounded equivalent query projection in golden tests;
do not equate every authority record with a query-cache entry. Use committed
KAS-4 history and C for the supported consumer view, without exposing speculative
A. Kafka's reference can query its log end, so this committed-view choice must be
explicit rather than presented as a universal Kafka requirement. Initial supported
replicaId should be -1 (consumer); pin honest errors/exclusions for debug/follower
requests before advertising, rather than simulate replication.

Test a real Java consumer reading under epoch e, broker restart/reacquisition to
e+1 with preserved batches, metadata refresh and position validation. Capture v3,
assert returned boundaries and resumed IDs, and test stale/future current epochs,
retained-start pruning and repeated empty epochs with independent fixtures. No
leader truncation/distributed failover is claimed by the single-node test.

## Lifecycle, fetch and administration

| Surface | Resolved contract / remaining verification |
| --- | --- |
| LeaveGroup v1 | Dynamic groupId/memberId request; response begins throttleTimeMs int32 then errorCode int16, without v3 member arrays. Unknown member is a real error promoted to the old top-level form. Remove known/pending members, cancel their liveness timer and trigger correct remaining-member rebalance/terminal Empty behavior through KAS-5. Graceful librdkafka close must be traced and group state checked independently: best-effort client close alone does not prove broker success. |
| Fetch v11 | Includes CurrentLeaderEpoch; LastFetchedEpoch and DivergingEpoch begin v12 and are excluded. PreferredReadReplica=-1 in the single-node profile. READ_COMMITTED and READ_UNCOMMITTED both expose only KAS-4 C; LSO=HW=C, accurate L, no aborted transactions. Encode empty/null aborted metadata according to the pinned response schema, not an invented transaction implementation. |
| Fetch sessions | Implement bounded full/incremental state, additions/updates/forgotten partitions, reset/close and response filtering. SessionId=0 means none; epoch0 starts/restarts, epoch-1 closes without recreation; next epoch wraps INT_MAX to1. Missing sessions return FETCH_SESSION_ID_NOT_FOUND, wrong epoch INVALID_FETCH_SESSION_EPOCH. Restart/eviction discards sessions, not data/groups. A session never grants a read lease forever or caches stale topic incarnation authority. |
| CreateTopics v6 | Flexible schema; validateOnly, default -1 counts, explicit assignments and nullable config values require deliberate policy. v6 has effective count/config response fields but **no returned TopicId** (v7 adds it). Success waits for KAS-5 Active/ready receipts; timeout after admission can be an unknown outcome. Validate-only cannot allocate/catalog-publish a topic or leave files/IDs as if it created one. |
| DescribeConfigs v4 | Flexible topic-resource response with effective value, readOnly, ConfigSource, sensitivity, type, optional documentation/synonyms; v4 does not use v0 IsDefault. Null ConfigurationKeys means all supported effective keys; an empty list means none. Describe actual behavior/default source, including the stable-write policy, not Redpanda config defaults copied from capture. |

The existing provisioning route is concrete: `tools/compatibility/capture_arcstream.py:103–106`
creates the five fixture topics at p=3/r=1 and describes configs before starting
named-topic Flink sources. General broker behavior cannot hard-code those names or
counts. Pinned rpk create uses validateOnly=false, empty explicit assignments and
empty config overrides in this command. Its inventory uses topic resources without
synonym/documentation flags. That is a minimum real-tool case, not permission to
silently ignore other request fields.

Recommended initial admin policy: configurable positive partition default,
replication default1, automatic RF1 placement and valid explicit single-broker
assignments; reject RF>1 as INVALID_REPLICATION_FACTOR, invalid assignments as
INVALID_REPLICA_ASSIGNMENT, malformed counts as INVALID_PARTITIONS, unknown or
unsupported topic configs as INVALID_CONFIG, existing Active names as
TOPIC_ALREADY_EXISTS. Pin legal name/duplicate entry handling and capacity errors
against independent versioned fixtures. Validate-only executes the same checks
without mutation. Freeze a small effective configuration table before this slice:
CreateTime, producer compression preserving none/LZ4, cleanup.policy=delete and
actual retention/batch/segment bounds; any accepted key must affect its owning
implementation. Compaction, LogAppendTime, tiering and security remain excluded.
Support requested documentation/synonyms for that table or return a documented
honest error; broad broker-resource administration is not inferred from topic v4.

## Dependency order and entry gates

1. Freeze exact API/schema/header/error fixtures and numerical resource budgets.
   Keep min/max ranges truthful: support each advertised intervening version.
   ApiVersions v3 response header v0 is a separate known schema exception.
2. Build bounded two-shard routing/owner/I/O lifetime foundation; implement catalog
   identities/lifecycle and native log seals/recovery together before durable Produce.
3. Add native none/LZ4 Produce, bounded group sync and committed Fetch/ListOffsets
   with real durable epoch history and metadata. Verify all three frontiers, record
   fidelity, retained-start lookup and failure recovery; then epoch API v3 and sessions.
4. Add durable allocator and five-range producer state/local epoch bumps. Lost
   replies, expiry, cancellation and crash tests precede Java default-idempotence
   acceptance. Do not reduce max-in-flight or rewrite application client settings.
5. Add coordinator bucket recovery, assigned commits/OffsetFetch first, then durable
   dynamic group generations/assignments and Join/Sync/Heartbeat/Leave lifecycle.
   Negative-generation commits, partial error vectors, RequireStable, topic fencing
   and backward offsets must survive recovery before full subscribed-client claims.
6. Finish general provisioning/config tooling, then unmodified Java/librdkafka tests,
   three Flink jobs, FlareDB and query workflows with both modes and independently
   verified business output. Startup provisioning is exercised before application
   launch. KAS-2's unresolved recovery instability must be diagnosed rather than
   carried into a passing Kascada acceptance claim.

Entry-blocking implementation details remain: concrete codec/golden registries,
configuration/error matrices, durable filesystem qualification, numeric bounded
budgets, coordinator snapshot completeness, supported epoch replicaId policy and
exact admin table/defaults. These are prerequisites of their slices, not evidence
that source research is blocked. Runtime verification still required: graceful
LeaveGroup v1 success, Java v3 epoch validation on actual restart, session eviction/
reset correctness, admin option/error interoperability and unchanged full-stack
recovery. FlareDB's pinned image/librdkafka2.12.1 path is known, but exact source
provenance remains unknown; use the actual pinned image in acceptance rather than
claiming its source/defaults were completely inspected.

## Integrated plan review

Read-only review of `docs/design/mvp-design-review.md` and `docs/planning.md`
resolved two initial scope ambiguities: L4 now completes bounded Fetch11 session/
reset/close/error semantics before advertisement, while C4 qualifies interoperability
and pressure; L3/L4 provisioning uses general startup definitions/local CLI through
the same catalog authority, without advertising CreateTopics6 before C4. The
integrated source-derived API requirements remain separate from runtime gates.
Seven-day retention/producer expiry, 32MiB segments and one-hour segment age are
proposed implementation defaults, not measured/reference performance claims. No
remaining blocker was found in this compatibility review; resource accounting and
other reviewers' storage/catalog scopes are separate. Epoch projection fixtures,
exact admin legal ranges/errors and real-client tests remain slice entry gates.
