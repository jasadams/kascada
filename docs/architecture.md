# Initial architecture rules

Status: agreed direction from the initial design discussion. Concrete library and
format details remain to be evaluated. This document describes intended behaviour,
not implemented capabilities.

## Product and compatibility

Build a Rust-native Kafka broker from scratch. Kafka is the native client contract;
compatibility is not a translation gateway attached to another message engine.
Publish an explicit API/version support matrix as APIs are implemented. Reject
unsupported semantics honestly, including idempotence and transactions.
The long-term target is Redpanda-level practical drop-in client compatibility
within a declared version range, with explicit exceptions rather than universal
Kafka feature parity. Initial releases are single-node and publish their narrower
support matrix. Existing client code should eventually need only endpoint and
connection configuration changes. Never silently reduce replication or delivery
guarantees.

Kafka record batches are the native log unit. Preserve compressed record bytes
through append, future replication, persistence and fetch wherever possible.
Validation and broker-assigned fields may require inspecting or changing headers.
Wire compatibility does not require copying Kafka's entire directory layout.

## Execution and ownership

Use thread-per-core execution from the first implementation. Each shard runs on
one dedicated worker thread, with its own local async executor. Broker tasks do
not migrate between worker threads. CPU affinity is explicit configuration;
runtime worker count is explicit and respects available CPUs.

Each partition has exactly one owning shard within a broker. Its mutable log state
and future replication state belong to that shard. Local shard ownership is
distinct from distributed partition leadership. Partition reassignment is an
explicit lifecycle operation, not concurrent access from multiple owners.

Route requests to the owner through bounded queues. A connection can issue work
to several owners while preserving request correlation and required ordering.
No shared mutable partition structures or locks on the partition data path.
Cross-shard buffers have explicit ownership transfer or immutable sharing.

Bound queues, in-flight operations and buffer budgets in bytes as well as counts.
Apply backpressure before accepting more work. Do not block a shard executor on
filesystem calls, compression, or unbounded CPU work; choose appropriate async
I/O or bounded offload with results returned to the owning shard.

## Storage and acknowledgement

Use segmented append-only logs and indexes over Kafka record offsets. Offsets
remain monotonic across retention and restart; metadata tracks the earliest
available offset and the visible committed tail explicitly.

Document the conditions for every acknowledgement mode. Replication quorum and
stable storage are separate guarantees. The first durable single-node milestone
must wait for the required synchronization before acknowledging; later durability
policies must preserve their declared guarantees. Never imply Kafka itself
requires a disk synchronization for every `acks=all` response.

Recovery validates stored batches and establishes a consistent readable prefix.
Torn tails, corruption and missing data have explicit handling; corruption must
not silently become an empty healthy partition. Validate durability with process
crashes and, where claimed, power-loss modelling or testing.

Future Kafka producer identity, epochs and sequence state must commit consistently
with accepted batches and survive failover. Group offsets are durable state.
Native request deduplication alone is not Kafka producer idempotence.

## Tiered storage

Design for separate local and overall retention: approximately one day locally,
with longer history in S3-compatible object storage, including MinIO.
Upload sealed segments, not one object per event. Define stable segment identities,
remote manifests and upload state before implementing local eviction.

Evict local data only after verifying the remote object and publishing recoverable
metadata. Reads resolve offsets across local and remote segments transparently.
Remote retention and cache capacity are separate policies. Remote upload latency
must not enter the producer acknowledgement path unless explicitly required by
the chosen durability policy.

## Boundaries for future distribution

Single-node is the initial deployment mode, not an assumption baked into the
partition engine. Multiple shards are local workers, not replicas.

Separate protocol decoding, request routing, partition admission/commit, storage
and authoritative metadata management. Route by stable topic/partition identity;
handlers do not depend directly on local filesystem paths. The initial routing
implementation is local, with an explicit place for later remote ownership.

Distinguish the appended tail from the committed/visible tail and the durable
frontier. Kafka fetches and acknowledgements use the appropriate boundaries.
Leave room for an eventual last stable offset when transactions are supported.
Replicated operations must carry enough deterministic state to replay correctly;
assign identities, offsets and nondeterministic values at a defined authority.

Persist stable cluster, broker and topic identities and versioned partition
metadata. Topic deletion/recreation receives a new identity, isolating old remote
objects and producer state from the new topic. A shard owner and a partition leader
are different roles. Specify leadership epochs and fencing before introducing
failover. Metadata operations have one authoritative owner and a durable local
implementation initially;
future controller replication must preserve their logical contract.

Producer sequence state, consumer offsets and future transaction state must have
explicit recovery and commitment rules. New storage formats must accommodate
replica catch-up, tail reconciliation and state transfer. Tier manifests need
fenced publication and ownership transfer when leadership changes.

Single-node-to-cluster conversion is an eventual operational goal: specify how an
existing node gains replicas without resetting offsets or discarding metadata.
Select and implement the consensus mechanism later, after these invariants are
defined. Do not create pretend distributed behaviour in the initial broker.

## Validation and scope

Use unmodified Kafka clients, including librdkafka and Java clients. Test two-shard
routing early. Add failure tests for acknowledgements, retries, recovery and,
later, elections and tier eviction. Performance comparisons use equal hardware,
record sizes, batching, compression, replication and durability guarantees.

Start with a single-node log; replication, groups and tiering follow in deliberate
vertical slices. A tiering prototype may precede replication for learning.
Do not treat prototype compatibility or throughput as production readiness.

## Reviewed design decisions

- [KAS-1](design/mvp-compatibility.md) defines the pinned MVP client/API scope;
  full practical compatibility remains future work.
- [KAS-3](design/runtime-io.md) selects Compio with explicit native/polling startup
  modes, subject to the documented implementation/deployment qualifications.
- [KAS-5](design/ownership-metadata.md) defines identities, metadata/coordinator
  authority, lifecycle recovery and future distribution boundaries. It selects an
  embedded catalog for control state and the native log for coordinator state;
  these are design contracts, not implemented capabilities.

- [KAS-4](design/log-durability.md) defines native batch framing, co-located commit
  seals, durable acknowledgment policy, producer replay, checkpoints and recovery.
  These are reviewed design/test contracts, not implemented storage capabilities.

- [KAS-6](design/mvp-design-review.md) integrates the reviewed contracts, client
  scope, bounded configuration profile and prerequisite-gated implementation plan.
  Early execution work is ready; downstream compatibility/durability/replacement
  qualification remains required.

## Open decisions

- Consensus implementation and its integration with partition ownership.
- Implemented/verified API versions for the first client milestone.
- Storage/coordinator field registries, format migrations and implementation
  qualification against the reviewed durability contract.
- Future transaction implementation and isolation/replication commit policies.
- Object store library, remote manifest publication and cache policy.
- Project license.
- Kafka compatibility range and migration procedure for data and group offsets.
- Physical catalog schema/migration and the eventual replicated-controller and
  operational single-node-to-cluster conversion implementation.
