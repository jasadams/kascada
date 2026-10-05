# Kascada

A Rust-native Kafka broker. The name draws on the Spanish word *cascada*
(waterfall), with K for Kafka.

The goal: **Iggy's efficiency and throughput, with Redpanda's ease of use in small
deployments and compatibility with Kafka clients.**

Initial versions will run single-node. The long-term destination is a simple
drop-in Kafka replacement to the same practical extent as Redpanda, within a
published compatibility range. The engine is architected from the start for
future multi-broker operation.

Project tracking: [Kascada MVP in Trakkt](https://trakkt.app/projects/db617d47-f002-475e-91e9-fae57d3c8ffb)
in the [KAS team](https://trakkt.app/teams/kas/issues).

A from-scratch learning project aiming to build an efficient Kafka-compatible
broker in Rust. Kafka semantics and record batches define the native data model.
Thread-per-core ownership is an architectural constraint from the start.

## Current state

The production library contains pinned dependencies, validated configuration,
bounded memory/count/disk reservations, owned/shared buffers and supervised
dedicated Compio shard workers. Worker policy validates CPU quotas and affinity;
tracked local tasks and helpers drain and join explicitly. The raw transport
foundation adds bounded TCP frames, owner routing and ordered reply lifetimes;
accepted operations retain their resources through cancellation and cleanup.
Owned file adapters provide positioned reads/writes, synchronization and namespace
operations, with checked helper-side closing. A shared bounded CPU worker and
cooperative checksum/serialization tasks return immutable results to their owner.
These are execution primitives; file opcodes currently serialize per owner.
Fixed observations expose budget use/refusals, task and queue peaks, helper
activity and runtime liveness/admission/drain state. Runtime readiness remains
distinct from future broker readiness.

Reviewed v1 storage and coordinator codecs validate fixed envelopes, typed state
and native Kafka none/LZ4 batches through bounded worker jobs. Independent Java,
librdkafka and literal storage fixtures qualify their formats; a separate Python
oracle checks replay and conditional persistence states. See the
[KAS-12 evidence](docs/evidence/kas-12/README.md).

Reviewed designs cover MVP compatibility, the measured operating envelope,
runtime/I/O, identities, metadata, coordinators and native-log durability. There
is no implemented broker or Kafka listener yet. L2 now contains canonical empty
preparation and an ordered append actor with actual segment synchronization,
producer effects and committed whole-batch readback. KAS-16 append and KAS-17 exact committed checkpoints have passed their full
constrained qualification and independent review. Segment inventory/rolling is
next in KAS-18; restart recovery and Serving remain later gates. The links below separate implementation evidence from future
broker contracts.

- [Project goals and milestones](docs/goals.md)
- [MVP plan and tracked tickets](docs/planning.md)
- [Current milestone: durable partition engine (L2)](docs/design/l2-implementation-plan.md)
- [Arcstream MVP contract](docs/mvp.md)
- [MVP compatibility](docs/design/mvp-compatibility.md)
- [MVP operating envelope and Redpanda reference](docs/design/mvp-operating-envelope.md)
- [Runtime/I/O decision and experiment](docs/design/runtime-io.md)
- [Identities, metadata and coordinator ownership](docs/design/ownership-metadata.md)
- [Native log, durable batching and recovery](docs/design/log-durability.md)
- [Implemented v1 codecs and boundaries](docs/design/storage-codecs.md)
- [Typed storage/coordinator field registry](docs/design/coordinator-codec-registry.md)
- [Integrated review and implementation entry gate](docs/design/mvp-design-review.md)
- [Resource accounting and KAS-7 evidence](docs/design/resource-accounting.md)
- [Owned file and CPU adapters](docs/design/owned-adapters.md)
- [Supervised shard workers and KAS-8 evidence](docs/design/shard-workers.md)
- [Bounded transport/routing and KAS-9 design](docs/design/bounded-routing.md)
- [Integrated foundation qualification](docs/design/foundation-qualification.md)
- [Architecture rules](docs/architecture.md)
- [Local reference projects](docs/references.md)

## MVP

Run Arcstream against a single Kascada broker in place of Redpanda, with local
persistent storage and no tiering. Preserve application code and Kafka client
settings; adapt broker deployment, endpoints and health checks as necessary.
The existing producer, Flink jobs, FlareDB ingestion and query consumers define
the initial compatibility scope.

## First broker milestone

An unmodified Kafka client produces and fetches record batches from a single-node
persistent log. Acknowledged durable writes survive restart. Exercise two shards
early so partition routing is real, even before replication is implemented.
The execution foundation comes first; see the goals document for acceptance
criteria and the later tiering and replication milestones.

## Build

```sh
cargo test --locked --offline
cargo fmt --check
cargo clippy --locked --offline --all-targets -- -D warnings
```

Rust 1.98.0 and Compio 0.19.2 are pinned. Offline Cargo commands require the
toolchain and dependency cache to be provisioned first; see [build evidence](docs/evidence/kas-7/build.md).
