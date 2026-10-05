# Kascada project goals

Status: initial project direction, 2026-10-03. These are goals and acceptance
criteria, not claims about the current scaffold. Implementation milestones are
ordered by dependencies, not delivery dates.

## Purpose

**Iggy's efficiency and throughput, with Redpanda's ease of use in smaller
deployments, using Kafka's client ecosystem.** This is the product ambition,
not a claim that the scaffold already matches either project.

Build an efficient, durable, Kafka-compatible streaming broker in Rust, from
scratch, with thread-per-core execution and native Kafka record batches.

The project is also a learning exercise: understand the runtime, storage,
replication and protocol decisions well enough to explain and test them. Reuse
well-understood libraries where appropriate; writing every dependency ourselves
is not a goal.

The long-term ambition is a credible Rust alternative to Redpanda. Reputation
must come from compatible behaviour, measured efficiency and reliable operation.

The destination is a simple drop-in replacement for Kafka to the same practical
extent as Redpanda: ordinary existing Kafka applications and supported tools work
without application rewrites, with a published compatibility range and explicit
exceptions. Redpanda's supported client-facing behaviours are the benchmark for
this goal; reproducing every Kafka internal API or broker setting is not.
Initial versions are single-node. Distribution is a future capability that the
architecture must accommodate from the start; multiple worker shards within one
process are not a distributed cluster.

## Priorities

Architectural integrity takes precedence over reaching the MVP quickly. The user
prefers slower progress through a clean, tight design that serves the larger
product. Narrow scope rather than weaken contracts; the Arcstream acceptance
scenario must not turn the broker into an application-specific implementation.
See [agent instructions](../AGENTS.md) for the concrete development rules.

Arcstream is one example workload and an acceptance milestone, not the complete
use case or product end state. Design choices must remain suitable for eventual
full Kafka replacement across other applications and workloads. Architectural
reviews must assess that destination and explicitly identify milestone-driven
shortcuts or missing foundations; passing Arcstream does not establish design
soundness or general Kafka compatibility.

Correctness and explicit durability guarantees are constraints on every feature.
Within those constraints, streaming efficiency is the highest product priority.
Ease of use in small deployments is the other defining product goal. Kafka
compatibility and tiered retention are core requirements. Start with a small
supported surface, preserving the architecture needed to extend it.

### 1. Efficient streaming from the start

- Use one dedicated worker thread and local executor per configured shard.
  Partition state has one owning shard; tasks do not migrate between workers.
- Keep Kafka batches native across networking, storage and future replication.
  Preserve compressed record data where possible, avoiding per-event conversion.
- Bound memory, queues and in-flight work, including byte budgets. Apply
  backpressure rather than accumulating unlimited work under overload.
- Support concurrent work on independent partitions and amortize I/O across
  batches without weakening ordering or acknowledgement guarantees.

Measure throughput in both records/s and payload bytes/s, producer acknowledgement
latency at p50/p95/p99, CPU use, resident memory, disk I/O and network traffic.
Include small batches, large batches, skewed partitions, slow consumers and
sustained overload. Include an application that waits for each send as well as
concurrent producers; headline bulk results do not describe every workload.

Use Iggy as the efficiency reference and Redpanda as both an operational and
performance reference. Compare under equivalent persistence, replication and
workload settings, not merely their fastest advertised configurations. Measure
idle and light-load CPU and memory as well as saturated throughput: high peak
throughput does not excuse a large minimum footprint.

### 2. Kafka compatibility as the native contract

- Unmodified clients communicate directly with the broker over the Kafka protocol.
- Eventually, applications switch bootstrap addresses and connection/deployment
  settings without rewriting producer or consumer code or adopting a Kascada SDK.
- Preserve record keys, values, nulls, headers, timestamps and partition ordering.
- Maintain a versioned API support matrix and fail unsupported operations clearly.
- Validate with librdkafka and Java clients, then the project's actual Flink
  integration. Supporting one client is not a general compatibility claim.
- Make producer retry semantics and durable consumer offsets explicit before
  claiming idempotence or reliable group consumption.

The eventual compatibility goal includes the behaviour that existing applications
and tools depend on, not just request decoding:

- Producer idempotence, fencing, ordering, retry and timeout behaviour.
- Consumer groups, rebalances, offset commits, seek and timestamp lookups.
- Transactions and read-committed isolation for workflows that use them.
- Retention, keyed compaction and tombstone behaviour.
- Topic administration and supported topic/client configuration semantics.
- TLS, SASL and authorization required by the supported deployment profiles.
- Client metadata, advertised addresses and, later, leadership changes.
- Existing Java/librdkafka clients, Kafka command-line tools, Kafka Connect and
  Flink workflows in a published compatibility test matrix.

These are staged requirements for eventual drop-in use, not initial release
features. Publish supported Kafka API versions, client versions, configurations
and remaining gaps for every release. Never silently weaken a requested guarantee
or return success for an unsupported operation. Do not quietly turn a requested
replication factor greater than one into a single-node topic.

Compatibility concerns client-visible behaviour; it does not promise Kafka's
internal consensus, broker interconnection or on-disk formats. Migration of
existing records and committed offsets needs a separate documented procedure;
pointing Kascada at a Kafka or Redpanda data directory is not the migration plan.

### 3. Durability that can be demonstrated

- Define what must happen before success for every supported acknowledgement and
  durability configuration. Distinguish memory, replication and stable storage.
- In the first durable single-node milestone, success waits for recoverable stable
  storage. In the eventual replicated durable mode, success requires the declared
  quorum of recoverable stable copies.
- Keep log data, offsets and future producer sequence state consistent through
  recovery. Prevent acknowledged records from disappearing within the declared
  failure model, configured retention and administrative deletion policy.
- Test interrupted writes, torn tails, retries after lost replies and corruption.
  Later test leader loss, replica restart and network partitions.

A process restart test alone does not prove power-loss durability. Document the
failure model and evidence supporting each guarantee.

### 4. Short local retention, long remote history

- Target approximately 24 hours of local data, configurable independently from
  overall retention, with older history in S3-compatible storage including MinIO.
- Upload sealed segments in bulk. Object count must track segment production,
  not event count or producer request count.
- Keep remote writes asynchronous to ordinary producer acknowledgements. The
  replicated local log protects recent data under its declared durability policy.
- Delete local copies only after remote data and the metadata needed to recover
  it are safely published. Keep Kafka offsets stable across movement between tiers.
- Let ordinary Kafka consumers seek and replay across both tiers. Bound the read
  cache and define behaviour when remote storage is unavailable.
- Apply remote retention deliberately, with safe coordination between readers,
  manifests and object deletion.

The local retention target is subject to upload progress and available disk.
During an object-store outage, backpressure or refusal of new writes is preferable
to deleting the only recoverable copy. Single-node tiering does not itself protect
recent, not-yet-uploaded data from loss of the broker disk.

### 5. Easy small deployments

- Target Linux first. One binary and a data directory should be enough to start a
  local single-node broker, without an external coordination service or database.
- Provide a short container example and a minimal configuration with useful
  defaults. Setup should not require understanding shards, NUMA or I/O tuning.
- Keep single-node mode useful on small machines and in resource-limited
  containers. Respect CPU quotas and memory limits; configure the worker count
  explicitly and offer tuning without requiring one worker for every host CPU.
- Avoid large mandatory preallocations and busy spinning at idle by default.
  Performance tuning must not be a prerequisite for ordinary use.
- Aim for one broker binary that can run single-node or replicated, with clear
  advertised addresses and bootstrap configuration. Later clustering must explain
  which guarantees require multiple independent replicas.
- Make MinIO/S3 configuration and separate local/overall retention straightforward.
  Expose upload lag, local disk pressure and historical read failures clearly.
- Provide actionable startup errors, health, metrics and graceful shutdown. Define
  a storage-format versioning policy before promising upgrades.

Measure cold start and time to the first durable produce/fetch on a clean machine,
the number of required setup steps, and idle/light-load CPU and memory under
explicit container limits. Repeat these checks as replication and tiering arrive.

### 6. Understandable development

- Keep important invariants beside the implementation and explain major choices
  in short design notes. Record reference revisions and attribute reused code.
- Keep consensus and I/O library choices open until evaluated. Thread-per-core is
  already decided; it is not a promise that a particular runtime will be fastest.

### 7. Single-node releases with a path to distribution

- Give protocol handling, routing, partition admission/commit, durable storage and
  metadata management clear boundaries. A protocol handler must not append to
  files directly or assume that every partition is local.
- Separate appending from commitment and visibility. Define when batches become
  readable and acknowledgeable; later replication must fit that path rather than
  introduce a second path with different guarantees.
- Use stable cluster, broker, topic and partition identities and versioned storage
  metadata. Topic deletion/recreation creates a new identity; names alone must
  not identify old remote segments or producer state. Keep local shard ownership
  separate from distributed leadership.
- Centralize authoritative metadata changes. Single-node mode persists them
  locally; later a replicated controller must own the same logical operations.
- Keep producer sequence state, group offsets and future transaction state within
  the declared recovery/commit boundaries, not in disposable listener memory.
- Design leader epochs, stale-owner fencing, tail reconciliation, replica catch-up
  and transfer of tier ownership before implementing replication. Specify how
  adding brokers to an existing single-node installation will preserve data.

Use a direct local implementation of these boundaries initially. Do not build
network replication or select a consensus algorithm merely to satisfy a design
diagram. Every initial release must identify its single-node failure limits.

## Milestones and evidence

**The MVP is Arcstream running on Kascada in place of Redpanda, on one broker,
with local persistent storage and no storage tiering.** A standalone produce/fetch
demo is an intermediate milestone, not the MVP. See [the MVP contract](mvp.md)
for the application scope and acceptance evidence. **L2 is this Arcstream
compatibility milestone.** All storage, Kafka serving, required client semantics
and whole-pipeline acceptance work below is within L2; no intermediate package
completes it. Full practical Kafka compatibility remains a future consideration.

| Milestone | Observable result | Required evidence |
| --- | --- | --- |
| 1. MVP contracts and design | Reviewed contracts and an evidence-backed implementation plan | Pinned Arcstream client/API scope; measured Redpanda baseline and operating budgets; evaluated runtime/I/O; log/recovery and metadata/ownership designs; independent review |
| 2. Execution foundation | Two shard workers route bounded requests to partition owners | Ownership, ordering, backpressure and shutdown checks with real I/O; no migrating partition tasks |
| L2 work package: durable partition engine | Canonical append, committed state, checkpoints, roll and recovery below Serving | Independent committed-engine receipt ledger/readback, source-bound admission, real sync/publication barriers and bounded fault/resource qualification; no Kafka or Arcstream-ready claim |
| L2 work package: durable Kafka produce/fetch | An unmodified librdkafka producer and Java consumer produce compressed batches and fetch them by offset | Explicit API/version scope; keys/headers/nulls and compressed record bytes survive documented header changes; durable acknowledged writes survive injected failures; two-shard operation; bounded overload; resource and throughput measurements; minimal setup |
| L2 work package: client semantics | Supported producers retry safely and consumers resume from committed offsets | Producer fencing and sequence state tests where required by unchanged clients; lost-reply retries; group joins/rebalances and offset recovery with actual client integrations |
| L2 completion: Arcstream replacement | Arcstream runs against a single Kascada broker instead of Redpanda, without tiered storage | Existing producer, all three Flink jobs, FlareDB ingestion and query consumers work; durable offsets/restart/replay and backfill checks pass; only deployment/connection changes; bounded resource use and baseline comparison |

These checkpoints match [the MVP project and tickets](planning.md).
The following stages remain post-MVP goals, outside that tracking project:

| Stage | Observable result | Required evidence |
| --- | --- | --- |
| Single-node tiering prototype | Consumers replay records after sealed local segments are evicted | MinIO integration, durable manifests, interrupted uploads, bounded cache and unchanged offsets; short test retention rather than a literal day-long test |
| Replicated tiered broker | Three replicas preserve the declared durable quorum and continue after one replica fails | Election/fencing/rejoin tests; acknowledged data and producer state survive failover; tier ownership and metadata remain consistent |
| Comparative evaluation | The implemented surface runs sustained representative workloads and is straightforward to deploy | Reproducible comparison with Iggy and Redpanda using equivalent replication, durability, batching and hardware; compare peak and light-load resource use and small-deployment setup; report gaps and regressions |
| Drop-in compatibility expansion | Existing Kafka applications and tooling work to the same practical extent as the declared Redpanda compatibility target | Versioned compatibility suite covering security, configuration, administration, compaction, transactional workflows and documented migration; remaining gaps are explicit |

The single-node tiering stage is a learning prototype after the MVP. Cluster-safe
tier ownership and publication belong to the replicated stage and are not
inferred from single-node tests.

No throughput or latency number is a committed target yet. Establish a reproducible
baseline and representative workloads before choosing numeric acceptance budgets.
Faster results obtained by weaker durability do not satisfy the efficiency goal.
Measurement starts at milestone 1; the post-MVP comparative evaluation broadens
the comparison to the replicated tiered broker rather than postponing performance
work until then.

## Immediate next design work

1. Choose and evaluate the local executor/I/O approach with two shards.
2. Trace Arcstream clients to specify the required Kafka API versions, request
   routing and batch admission contract. Intermediate milestones may use limited
   test configurations, but the MVP must preserve Arcstream's existing settings.
3. Specify the segment/index format, synchronization boundary and recovery rules.
4. Specify stable identities, authoritative metadata operations and the
   append/commit/visibility boundaries that future distribution will use.

Do not implement the full platform at once. Each milestone should produce a small,
reviewable broker capability with its own measured behaviour and stated limits.
