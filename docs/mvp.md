# MVP: replace Redpanda in Arcstream

Status: agreed MVP definition, 2026-10-03. This is a requirements document;
Kascada currently has no implemented broker. No Arcstream deployment has been
changed or tested against Kascada.

## Finish line

L2 is the Arcstream compatibility milestone. Its completion requires this finish
line and the acceptance checks below. Storage-engine tickets KAS-14–KAS-20 are
prerequisites within L2; Kafka serving, required client semantics and end-to-end
qualification also belong to L2. Full practical Kafka compatibility remains a
future consideration beyond the pinned MVP scope.

Arcstream runs its existing event pipeline against one Kascada broker in place of
Redpanda, with local persistent storage. No S3/MinIO storage tiering is required
for the MVP. Thread-per-core ownership and the boundaries for future distribution
remain architectural requirements.

The MVP does not override the long-term design. A successful pipeline demonstration
achieved by application-specific special cases, weaker semantics or bypassing
partition ownership/commit boundaries is not acceptance. Prefer slower progress
through correct architectural slices. Follow [the agent rules](../AGENTS.md).

Application code, serializers and Kafka client settings remain unchanged. Broker
image/command, data volume, endpoints, service aliases, health checks and startup
dependencies may change. Disabling existing producer idempotence, replacing group
consumption with manual assignment or substituting a Kascada SDK does not satisfy
this contract.

Use an isolated deployment with fresh broker/application state for acceptance.
Changing the live Arcstream deployment or migrating existing Redpanda data is
separate work. Redpanda's volume is not a Kascada data directory, and its offsets
or Flink checkpoints must not be blindly reused against a different log.

## Inspected application baseline

Reference checkout: `/home/jason/repos/arcstream`, HEAD
`365e6eb00162e671366b23175929b00e7e59c135` at inspection. Working-tree files and
deployed images can differ from this revision; record the exact test artifacts.

| Component | Inspected integration | MVP implication |
| --- | --- | --- |
| Broker | `deploy/docker-compose.yml`: Redpanda v24.3.7, one worker, configured 512 MiB, internal `redpanda:9092`, external `localhost:19092`, persistent volume | Single-node reference deployment; support correct advertised addresses and an actionable readiness check |
| Event producer | `event-producer`: rdkafka 0.36; normal mode awaits each send; backfill queues records with LZ4, 1,000,000-byte batches and 100 ms linger | Both serial acknowledgement latency and compressed bulk ingestion matter; preserve tenant keys and event timestamps |
| Stream processing | Flink 1.20.1 with Kafka connector 3.3.0-1.20; image recipe adds Java Kafka client 3.4.0; identity resolution, sessionization and profile updater jobs | Metadata, partition discovery, source offsets and sink producer semantics must work with the real connector |
| Analytics | FlareDB image 1.0.49, loading the three configs under `deploy/config/flaredb-tables` | Ingest unified events, sessions and profiles using the existing integration |
| Query API | rdkafka 0.39 consumers and FlareDB queries | Subscriptions, consumer group coordination and committed offsets must work |

The checked-in main Compose file is the initial baseline, not proof of all runtime
configuration. [KAS-1's pinned local baseline](design/mvp-compatibility.md)
now records image contents, fresh topic configuration and real request traces.
Inspect deployment overrides and refresh that baseline before extending the
API/version matrix to a different deployment.
Legacy Pinot configurations are not part of this baseline unless activated.

Default topic flow:

- `raw-events` feeds identity resolution, producing `unified-events` and
  `identity-merges`.
- `unified-events` feeds sessionization and profile updates, producing
  `session-events` and `profile-updates`.
- FlareDB ingests unified events, sessions and profiles; query consumers subscribe
  to unified events and profile updates.

Flink group IDs are `flink-identity-resolution`, `flink-sessionization` and
`flink-profile-updater`, with committed offsets and earliest fallback. Query API
groups are `query-api-events` and `query-api-subscriptions`, with latest fallback.
Its automatic and per-message asynchronous commits must retain their semantics.
FlareDB's Kafka client library and offset/group policy are not visible in the
Arcstream repository. KAS-1 confirmed the pinned image's librdkafka 2.12.1
dependency and read-committed manual-assignment path; its resume checkpoints
are stored by FlareDB rather than Kafka group commits. Exact image source
provenance remains unknown and is recorded in the baseline contract.

## Required broker surface

Use request traces and client integration tests to fix exact API versions. The
expected surface includes:

- ApiVersions, Metadata, Produce, Fetch and ListOffsets.
- Topic discovery/provisioning and configuration operations used by the clients
  and deployment. Support auto-creation if the unchanged clients rely on it.
- FindCoordinator, durable OffsetCommit/OffsetFetch, and the classic group
  JoinGroup/SyncGroup/Heartbeat/LeaveGroup flow used by subscribed consumers.
- InitProducerId and correct producer sequence/epoch handling if required by the
  unchanged Java/Flink producer defaults. Allocating an ID without enforcing
  retry semantics is not sufficient.
- Correct partition routing, batching, compression, keys, timestamps, errors,
  timeouts, offset resets and durable local recovery.

Flink sources can assign partitions through their own split management rather
than Kafka group rebalancing. Do not infer their required APIs from the query
consumer, or infer that no group APIs are needed because one source uses assign.
Support commits from explicitly assigned consumers alongside managed groups,
including their generation/member validation rules. Fetch must honor byte limits,
wait/min-bytes settings and the correct readable high watermark.

Transactional APIs, compaction, security profiles, broad admin tooling and other
features can be deferred only when the inspected Arcstream deployment and traces
do not require them. No explicit transactional IDs were observed in the inspected
Flink sink builders; that does not establish every producer default or deployed
delivery guarantee. Consumer-group and offset correctness are MVP requirements.

## Acceptance evidence

1. **Startup:** the isolated stack becomes healthy with Kascada, discovers or
   provisions its topics and starts all existing applications without code or
   client-setting changes. Support internal and host access through metadata.
2. **Pipeline:** identifiable input events pass through identity resolution,
   sessionization and profile updates, appear in FlareDB, and are observable
   through existing query API workflows. Validate output identities and expected
   transformations, accounting for event-time windows and the existing delivery
   model rather than assuming exactly-once output.
3. **Both producer modes:** normal ingestion and a finite backfill complete with
   LZ4 batches and preserved keys/timestamps. Verify records downstream; local
   producer counters are not proof of delivery. The current backfill loop drops
   delivery futures, so acceptance requires an independent delivery check.
4. **Restart and replay:** restart Kascada with the same volume; acknowledged
   durable records remain readable. Restart consumers and Flink using their own
   committed offsets/checkpoints from this Kascada test run, and verify resumed
   processing and replay. Distinguish broker duplicates from existing application
   at-least-once behaviour.
5. **Failure and pressure:** lost replies, interrupted writes, consumer reconnects,
   group rebalances, disk pressure and sustained overload obey the documented
   durability/retry contract and keep memory within configured budgets.
6. **Performance and footprint:** compare normal-send acknowledgement latency,
   verified backfill throughput, consumer lag, idle/light-load CPU and RAM, and
   recovery time against the Redpanda baseline with the same data, hardware and
   declared durability settings. Establish numeric budgets before acceptance;
   no performance equivalence is claimed yet.

Initially validate runtime routing on two shards even if the comparison deployment
uses one worker. One broker must not conceal an architecture that shares mutable
partition state across worker threads.

## Deferred beyond this MVP

- Broker replication, elections and multi-broker administration.
- S3/MinIO tiering and remote historical reads.
- Features not used by the target Arcstream integration, with explicit gaps in
  the release support matrix.
- Live migration of existing Redpanda logs, offsets and application state.

These exclusions narrow implementation scope; they do not remove the long-term
Redpanda-level Kafka compatibility, tiering or distribution goals.
