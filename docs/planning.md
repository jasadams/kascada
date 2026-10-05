# Kascada MVP plan

Tracking created 2026-10-03; scope clarified 2026-10-05. KAS-1, KAS-2, KAS-3,
KAS-4 and KAS-5 have completed, independently reviewed design/evaluation evidence.
KAS-6 has completed the integrated review and prerequisite-gated implementation plan.
Broker capabilities below are not yet implemented.

[Kascada MVP in Trakkt](https://trakkt.app/projects/db617d47-f002-475e-91e9-fae57d3c8ffb)
uses the [KAS team](https://trakkt.app/teams/kas/issues).

The finish line is the existing Arcstream pipeline running against one Kascada
broker with durable local storage, preserving application code and Kafka client
settings. Tiering, replication and live migration follow after the MVP. Read
[the MVP contract](mvp.md), [architecture rules](architecture.md) and
[agent instructions](../AGENTS.md) before working a ticket.

User review gate, updated 2026-10-05: implementation is stopped and
[KAS-32: full architectural review](https://trakkt.app/issues/KAS-32) is brought
forward because KAS-18 expanded across several compactions and consumed excessive
LLM allowance. KAS-18 remains open. The review assesses the current incomplete
snapshot, including unqualified reconciliation WIP, and does not waive acceptance.
One focused sub-agent pass must assess scope growth and propose work boundaries
that fit one session. No further implementation starts before the user's assessment.
KAS-32 is complete; KAS-18 no longer blocks starting the review.
Assess the integrated design for eventual full Kafka replacement: protocol and
semantic extensibility, ownership, durability, recovery and resource bounds,
distribution readiness, efficiency and complexity. Arcstream is explicitly outside
this architectural review's criteria; it remains a separate MVP acceptance fixture.
Inspect milestone-driven shortcuts and application-specific assumptions, including
foundations for replication, transactions, consumer coordination, retention,
tiering and sustained streaming across other workloads.
Record and resolve findings before moving on. The scope reset below reallocates
restart acceptance without waiving it; read-only prerequisites cannot stand in
for completed recovery.

The [focused architecture review](reviews/architecture-2026-10-05.md) recommends
refactoring I/O/resource lifecycles and resetting ticket boundaries before more
KAS-18 work, while preserving native logs and thread-per-core ownership.
The user authorized creating the simplification tickets below. Implementation
has started; KAS-33 and KAS-34 are complete. Follow the current tracker status
and dependency order rather than treating this planning snapshot as a claim of
whole-engine readiness.

## Simplification work after KAS-32

Each ticket has one outcome, owned surface, exclusions, focused evidence and a
definition of done. Split before coding if another foundational subsystem or a
multi-session effort is required. Decisions precede migrations; no generic
workflow framework, quota inflation or weakened durability is authorized.

| Ticket | Outcome | Prerequisites |
| --- | --- | --- |
| [KAS-33](https://trakkt.app/issues/KAS-33) | Resource-accounting decision and useful concurrency envelope | KAS-32 |
| [KAS-34](https://trakkt.app/issues/KAS-34) | Implement only the agreed alias-accounting policy | KAS-33 |
| [KAS-35](https://trakkt.app/issues/KAS-35) | Decide one submitted-helper lifetime/panic contract | KAS-33 |
| [KAS-36](https://trakkt.app/issues/KAS-36) | Shared custody for the fixed reconciliation helper | KAS-34, KAS-35 |
| [KAS-37](https://trakkt.app/issues/KAS-37) | Migrate only rooted publication Open to that custody | KAS-36 |
| [KAS-38](https://trakkt.app/issues/KAS-38) | Decide retained identity versus descriptor-pin lifetime | KAS-33, KAS-35 |
| [KAS-39](https://trakkt.app/issues/KAS-39) | Close/reopen one Sealed file without losing accounting | KAS-36, KAS-38 |
| [KAS-40](https://trakkt.app/issues/KAS-40) | Bound inventory FDs independently of retained history | KAS-34, KAS-39 |
| [KAS-41](https://trakkt.app/issues/KAS-41) | Simplify namespace scanning to one bounded helper job | KAS-37 |
| [KAS-42](https://trakkt.app/issues/KAS-42) | Separate experiment profiles from structural config validation | KAS-34 |
| [KAS-43](https://trakkt.app/issues/KAS-43) | Requalify the existing live-roll path on simplified source | KAS-37, KAS-40, KAS-41, KAS-42 |

KAS-18 now covers live rolling, inventory, triggers and durable transition images,
and remains open until KAS-43 passes. Exact interrupted Preparing recovery and
missing Active-file rejection move to KAS-19, retaining their acceptance.
KAS-19 is a tracking umbrella with approved agent-ready recovery children
KAS-44–KAS-50. See [the recovery execution plan](planning-backlog-split-proposal.md)
for their acceptance and dependencies. The earlier 66-ticket proposal is
superseded. Comprehensive constrained storage qualification stays in KAS-20
as an acceptance gate to refine after recovery exists; later work packages
are refined near implementation, with approval before creating new tickets. No restart, Serving or product
readiness follows from closing the narrower live-roll ticket.

## Milestones

| Milestone | Completion gate |
| --- | --- |
| 1. MVP contracts and design | Pinned client/API scope, measured operating budgets, evaluated runtime, reviewed storage/metadata contracts and implementation plan |
| 2. Execution foundation | Two shard workers, explicit partition ownership, bounded routing and real I/O; pressure and shutdown evidence |
| L2. Arcstream compatibility, in progress | Existing Arcstream pipeline works with Kascada in place of Redpanda, without tiering or application/client-setting changes; all required storage, Kafka/client and end-to-end acceptance gates pass |
| L2 work package: durable Kafka produce/fetch | Qualified catalog/bootstrap, real-client supported produce/fetch and indexes/retention; acknowledged durable writes recover within the declared failure model |
| L2 work package: client semantics | Required producer retry/idempotence, groups, durable offsets and actual client integrations work without changing client settings |
| L2 work package: end-to-end Arcstream acceptance | Isolated complete pipeline, verified backfill, restart/replay, failure/overload checks and measured baseline comparison |

**L2 is Arcstream compatibility**, as clarified by the user on 2026-10-05.
KAS-14–KAS-20 implement its storage prerequisites. Existing Kafka serving, client
semantics and Arcstream acceptance work packages are all inside L2's completion
boundary. The tracker retains their separate work-package milestones for progress
tracking; finishing one does not finish L2. Remaining package tickets are populated and linked as KAS-21–KAS-31 below. Historical slice IDs/evidence retain their original
labels for traceability and do not redefine the milestone.
The operating envelope records proposed numeric acceptance gates and unresolved
tradeoffs; these are not implemented capabilities or delivery promises.

## Milestone 1 tickets

| Ticket | Outcome | Blocking prerequisites |
| --- | --- | --- |
| [KAS-1](https://trakkt.app/issues/KAS-1) | MVP compatibility | None |
| [KAS-2](https://trakkt.app/issues/KAS-2) | Measure Redpanda baseline and define MVP operating envelope | KAS-1 |
| [KAS-3](https://trakkt.app/issues/KAS-3) | Evaluate thread-per-core executor and I/O backend | KAS-2 |
| [KAS-4](https://trakkt.app/issues/KAS-4) | Specify native Kafka log, durable batching and recovery | KAS-3, KAS-5 |
| [KAS-5](https://trakkt.app/issues/KAS-5) | Define identities, authoritative metadata and future-distribution boundaries | KAS-1 |
| [KAS-6](https://trakkt.app/issues/KAS-6) | Integrate reviewed designs and plan implementation milestones | KAS-1 through KAS-5 |

The dependency relations are recorded in Trakkt. Exploratory work can inform
related designs early, but dependent decisions cannot be finalized without their
prerequisites. After KAS-1, baseline measurement and ownership/metadata design
can progress independently. Independent review happens as consequential designs
emerge; KAS-6 consolidates the findings and checks the contracts together.

## Expected design evidence

KAS-1 produced [MVP compatibility](design/mvp-compatibility.md) and
[pinned capture evidence](evidence/kas-1/README.md). KAS-2 produced
[the operating envelope](design/mvp-operating-envelope.md) and
[measurement evidence](evidence/kas-2/README.md), including the documented
application recovery instability. KAS-3 produced [the runtime/I/O decision](design/runtime-io.md)
and [bounded two-shard evidence](evidence/kas-3/README.md), selecting Compio with
explicit native/polling startup modes and retaining Tokio as the measured alternative.
Measurement completion does not mean a full pipeline restart passed or Kascada is
implemented. KAS-5 produced [ownership and metadata contracts](design/ownership-metadata.md)
and [pinned research/review evidence](evidence/kas-5/README.md), selecting an embedded
control-plane catalog and native-log coordinator state with durable lifecycle
boundaries. KAS-4 produced [native log/durability contracts](design/log-durability.md)
and [storage research/review evidence](evidence/kas-4/README.md), including co-located
commit seals and full producer/coordinator recovery requirements. KAS-6 produced [the integrated review/entry gate](design/mvp-design-review.md),
[review evidence](evidence/kas-6/README.md) and the implementation slices below.
The design documents are:

- `docs/design/runtime-io.md`: alternatives, bounded two-shard experiment,
  measurements and executor/I/O decision.
- `docs/design/log-durability.md`: native batch formats, synchronization,
  acknowledgement/visibility boundaries and failure/recovery specification.
- `docs/design/ownership-metadata.md`: authoritative state, identities,
  lifecycle recovery and minimal future-distribution interfaces.
- `docs/design/mvp-design-review.md`: independent findings/resolutions and the
  implementation entry gate. KAS-6 also extends this plan with implementation
  slices grounded in those contracts.

Unresolved correctness or compatibility prerequisites block design approval.
Closing a ticket cannot waive the architectural contract or turn a prototype into
MVP acceptance evidence.

## Ready implementation tickets

| Slice | Tracker ticket | Milestone / prerequisites |
| --- | --- | --- |
| F1 | [KAS-7: build and resource budgets](https://trakkt.app/issues/KAS-7) | Execution foundation; KAS-6 |
| F2 | [KAS-8: supervised shard workers](https://trakkt.app/issues/KAS-8) | Execution foundation; KAS-7 |
| F3 | [KAS-9: bounded routing/replies](https://trakkt.app/issues/KAS-9) | Execution foundation; KAS-7, KAS-8 |
| F4 | [KAS-10: owned I/O/CPU adapters](https://trakkt.app/issues/KAS-10) | Execution foundation; KAS-7, KAS-8 |
| F5 | [KAS-11: foundation qualification](https://trakkt.app/issues/KAS-11) | Execution foundation; KAS-9, KAS-10 |
| L1 | [KAS-12: v1 codecs and oracles](https://trakkt.app/issues/KAS-12) | Durable Kafka produce/fetch; KAS-7 |
| A1 | [KAS-13: baseline recovery/feasibility](https://trakkt.app/issues/KAS-13) | L2 acceptance; KAS-2, KAS-6 |

KAS-7 is implemented and independently reviewed; see [F1 evidence](evidence/kas-7/README.md).
KAS-8 is also implemented and independently reviewed; see [F2 evidence](evidence/kas-8/README.md).
KAS-9 is implemented and independently reviewed; see [F3 evidence](evidence/kas-9/README.md).
KAS-10 is implemented and independently reviewed; see [F4 evidence](evidence/kas-10/README.md).
KAS-11 is implemented and independently reviewed; see [F5 evidence](evidence/kas-11/README.md).
KAS-12 codecs and independent oracles are implemented and reviewed; see
[L1 evidence](evidence/kas-12/README.md). The partition engine is the first
implementation work package within L2's Arcstream compatibility scope.
KAS-13 is a separate acceptance investigation and may run alongside broker work;
it does not change Arcstream application/client settings.

## Current milestone: L2. Arcstream compatibility

### Current work package: durable partition engine

The [reviewed L2 plan](design/l2-implementation-plan.md) defines ownership,
publication order, writer activation gates, failure behavior and exact acceptance.
[Independent planning review](evidence/l2/planning-review.md) was clear at its
historical design snapshot; KAS-32 later identified the simplification work above.
KAS-14 is complete: independently reviewed ownership primitives, reducers and
source-bound admission pass the constrained matrix and direct identity-boundary
checks. [Evidence](evidence/kas-14/README.md). KAS-15 preparation/publication is qualified;
KAS-16 ordered append is qualified. [Evidence](evidence/kas-16/README.md).
KAS-17 exact committed checkpoints are qualified. [Evidence](evidence/kas-17/README.md).
KAS-18 live inventory/rolling is in progress; KAS-19 recovery and KAS-20 integrated
qualification remain dependent.
Implementation follows the dependency order below.

| Slice | Ticket | Blocking prerequisites |
| --- | --- | --- |
| L2.1 | [KAS-14: Storage-root lifetime, partition ownership and source-bound admission](https://trakkt.app/issues/KAS-14) | KAS-11, KAS-12 |
| L2.2 | [KAS-15: Durable empty preparation and canonical authority publication](https://trakkt.app/issues/KAS-15) | KAS-14 |
| L2.3 | [KAS-16: Ordered native append, sealed groups and durable commitment](https://trakkt.app/issues/KAS-16) | KAS-14, KAS-15 |
| L2.4 | [KAS-17: Exact committed checkpoints and replay anchors](https://trakkt.app/issues/KAS-17) | KAS-16 |
| L2.5 | [KAS-18: Segment inventory and durable live rolling](https://trakkt.app/issues/KAS-18) | KAS-17, KAS-43 |
| L2.6 | [KAS-19: Strict recovery and restart handoff — tracking umbrella](https://trakkt.app/issues/KAS-19) | KAS-17, KAS-18, KAS-32 |
| L2.7 | [KAS-20: Integrated storage fault/resource qualification and L3 handoff](https://trakkt.app/issues/KAS-20) | KAS-19 |

The **storage work package** finishes at independently qualified engine commit
receipts. L2 finishes only at Arcstream compatibility and the MVP acceptance
contract. Engine fixtures do not qualify production catalog authority or Kafka
ACKs. Durable preparation and source-bound allocation/publication plans remain
prerequisites to mutation; no milestone rename weakens those contracts.

Remaining work within L2 includes the existing L3–L5 catalog/bootstrap, Kafka APIs,
indexes and retention slices; C1–C5 required producer/group/offset/admin semantics
and pinned integrations; and A2–A4 unchanged Arcstream replacement qualification.
KAS-13/A1 blocks final recovery/performance acceptance. KAS-20 is a storage handoff
within this milestone, not L2 completion. KAS-12 alone completed codecs.

Legacy dependency notation: bare `L2` in the technical slice tables/bodies below
means the storage package KAS-14–KAS-20, not the full Arcstream milestone. For
example, L3's dependency on that legacy L2 package is a storage prerequisite;
it does not require Arcstream acceptance first. Keep those internal references
and historical evidence stable; use the completion definition above for status.

## Remaining L2 tickets

These existing MVP work packages are now tracked within L2. They remain backlog,
not implemented capabilities. KAS-18 is active; follow qualified prerequisites
before activating dependent writers or client APIs. KAS-13 may proceed independently.

| Internal slice | Ticket | Blocking prerequisites |
| --- | --- | --- |
| L3 | [KAS-21: Durable catalog, lifecycle authority and broker bootstrap](https://trakkt.app/issues/KAS-21) | KAS-11, KAS-12, KAS-20 |
| L4 | [KAS-22: Kafka listener and durable produce/fetch vertical path](https://trakkt.app/issues/KAS-22) | KAS-20, KAS-21 |
| L5 | [KAS-23: Sealed indexes, retention and durable Kafka log qualification](https://trakkt.app/issues/KAS-23) | KAS-22 |
| C1 | [KAS-24: Durable producer IDs, epochs and idempotent retries](https://trakkt.app/issues/KAS-24) | KAS-23 |
| C2 | [KAS-25: Durable coordinator commands, snapshots and replay](https://trakkt.app/issues/KAS-25) | KAS-23, KAS-12 |
| C3 | [KAS-26: Classic consumer groups and durable committed offsets](https://trakkt.app/issues/KAS-26) | KAS-25 |
| C4 | [KAS-27: Kafka admin/configuration and Fetch interoperability](https://trakkt.app/issues/KAS-27) | KAS-22, KAS-24, KAS-26 |
| C5 | [KAS-28: Pinned Arcstream client compatibility suite](https://trakkt.app/issues/KAS-28) | KAS-24, KAS-26, KAS-27 |
| A2 | [KAS-29: Isolated unchanged Arcstream deployment and business output](https://trakkt.app/issues/KAS-29) | KAS-28 |
| A3 | [KAS-30: Arcstream backfill, restart and replay acceptance](https://trakkt.app/issues/KAS-30) | KAS-13, KAS-29 |
| A4 | [KAS-31: Arcstream failure, footprint and matched performance acceptance](https://trakkt.app/issues/KAS-31) | KAS-30 |

Exact descriptions and tracker identities are recorded in
[evidence/l2/remaining-work-plan.json](evidence/l2/remaining-work-plan.json) and
[evidence/l2/remaining-work-tracker.json](evidence/l2/remaining-work-tracker.json).

## Implementation slices

KAS-6 integrates the [entry gate](design/mvp-design-review.md). Slice IDs below
are stable planning IDs, not advertised capabilities. Tracker mappings are recorded
when tickets are created. Every implementation ticket inherits AGENTS and all
reviewed contracts, includes independent review and resolves applicable findings.
Exact prerequisites are hard gates; acceptance evidence cannot be replaced by mocks.

### Milestone 2: execution foundation

| Slice | Concrete outcome | Prerequisites | Acceptance evidence |
| --- | --- | --- | --- |
| F1 | Pin production toolchain/dependencies; validated configuration and aggregate count/byte/disk leases with publication reserves | KAS-6 | Lockfile reproducibility; profile arithmetic; invalid/overcommitted config rejected; transfer/copy/release accounting and exhaustion tests |
| F2 | Dedicated supervised Compio shard threads, explicit native/polling driver verification, local tasks and lifecycle | F1 | Two shards under quota; fixed ownership; idle/affinity/startup policy; failure/drain and no migrated mutable state |
| F3 | Bounded ingress/destination routing, compact identity bindings and ordered reply slots | F1, F2 | Whole-frame ingress charged before allocation; per-partition then global execution credits; ordered pipelines/acks0 slots, partial-frame/slow-reader/cancel pressure |
| F4 | Owned async read/write/sync/namespace and bounded CPU-work adapters | F1, F2 | Actual Compio opcodes/backend; short/error/stalled I/O leases; bounded helpers/submissions; directory barriers; cancellation/drain; no production append bypass |
| F5 | Integrated foundation qualification and health/pressure metrics | F3, F4 | Real I/O on two shards in both modes; one-CPU/768MiB and 1GiB profiles; idle/overload/drain, no unbounded memory; independent review |

The foundation provides runtime/ownership/resource boundaries, not a Kafka broker.
Real file fixtures exercise adapters; the runtime probe stays isolated. All broker
append access later belongs to the partition engine. F3 can test raw frame lifecycle
without fake successful Kafka handlers or advertising incomplete APIs.

### Milestones 3a/3b: durable partition engine and Kafka produce/fetch

| Slice | Concrete outcome | Prerequisites | Acceptance evidence |
| --- | --- | --- | --- |
| L1 | Freeze storage/command field registry, golden native/envelope codecs and independent persistence/state oracle | F1, KAS-4/5 | Independent CRC/header/layout/overflow/required-version fixtures; complete coordinator registry before relevant writer, malformed/LZ4 cases |
| L2 | Canonical partition owner with framed native append/seals, synchronized commitment, inventory/roll/checkpoint/recovery | F5, L1 | Fault boundaries, short writes/sync failures, incomplete-tail vs corruption, ledger prefix, no speculative Fetch authority; producer companions/state codec included |
| L3 | Qualified bounded SQLite catalog plus identity bootstrap/topic lifecycle, startup-config/CLI provisioning and listener-correct discovery | F5, L1, L2 | Schema/build/PRAGMA qualification; lost SQL outcomes; root lock; empty internal roots/checkpoints; interrupted create/roll/bootstrap; missing Active fails |
| L4 | Honest limited ApiVersions/Metadata/Produce7/Fetch11/ListOffsets4/OffsetForLeaderEpoch3 vertical path | L2, L3 | Actual Java/librdkafka non-idempotent none/LZ4 produce/read/seek/timestamps/epochs; acks table, listener discovery, limits/waits/errors, full/incremental session/reset/close semantics, both shards |
| L5 | Sealed-segment indexes/retention/recovery and durable-log milestone qualification | L4 | Independent ACK ledger through kill/fault/retention/roll; checkpoint source lifetime; true isolated ENOSPC; bounded reads/recovery; separate power-loss qualification |

L4 includes full bounded Fetch11 session semantics, not a deferred or ignored request
field. L3/L4 provision via startup definitions/local CLI through the catalog authority;
Kafka CreateTopics6 is advertised only after C4. Later producer/admin features must
be completed before promising their surface. The limited
non-idempotent test client is an intermediate fixture, never an Arcstream settings
change. L2 prepares producer-state codecs/recovery with the same log; it does not
fabricate InitProducerId or claim complete idempotence before C1. Unknown/nonnegative
producer cases outside the completed scope reject honestly. Empty internal buckets
are legitimate before coordinator commands exist, with no advertised coordinator API.

L2 append admission must bind native validation to the exact immutable source
lease and range. The L1 header-plan primitive assumes the same validated input;
header/CRC agreement is not a publication capability. See the
[L1 integration review](evidence/kas-12/integration-review.md) for activation gates.

### Milestone 4: Arcstream client compatibility

| Slice | Concrete outcome | Prerequisites | Acceptance evidence |
| --- | --- | --- | --- |
| C1 | Durable producer allocator, InitProducerId3, epoch/sequence admission and five-range retry/expiry | L5 | Java3.4 defaults and librdkafka, five in-flight/lost replies, local epoch bumps, modulo wrap, pending duplicate, retained snapshot and expired/unknown state |
| C2 | Versioned internal coordinator commands, complete snapshots/receipts and retained state replay | L5, L1 | Atomic eligible offset vectors; issued/terminal generation floors; operation-ID/fence replay; complete checkpoint and bounded internal log retention |
| C3 | Classic groups/offsets with fixed bucket ownership, lifecycle/rebalance/expiry and topic UUID fencing | C2 | Join5/Sync3/Heartbeat3/Leave1/FindCoordinator2-3/OffsetCommit8/OffsetFetch7 real clients; unmanaged commits, RequireStable, all-bucket delete/recreate and restart |
| C4 | Qualify Fetch11 session/limit interoperability and complete CreateTopics6/DescribeConfigs4 supported config/error surface | L4, C1, C3 | Negotiated options/errors, cache bounds/oversized-first-batch, validates-only no side effects, real admin/client epochs and supported config sources |
| C5 | Pinned application client integration suite and compatibility matrix | C1, C3, C4 | Unchanged Rust producer modes, actual Flink1.20.1 connector/Java3.4, FlareDB1.0.49 manual/read-committed resume, query subscriptions/graceful close/rebalances |

C4 qualifies L4's complete Fetch11 path and adds the Kafka provisioning/config route
used by the unchanged deployment harness. L3/L4's local catalog-authority CLI/startup
route cannot be described as earlier Kafka admin support. Each advertised version
implements its declared scope/errors; no silently ignored fields or canned success.
C2 runs all coordinator mutations through L2; a second SQL/group append path is forbidden.

### Milestone 5: Arcstream replacement

| Slice | Concrete outcome | Prerequisites | Acceptance evidence |
| --- | --- | --- | --- |
| A1 | Quiet Redpanda baseline performance feasibility and stable Arcstream recovery diagnosis | KAS-2, KAS-6; independent of broker work | Preserve original failed/unstable runs; exact manifests/exceptions; unchanged app/client settings; stable tasks and independent restart output; reviewed resolution of infeasible gates |
| A2 | Isolated Kascada deployment/health/provisioning with complete unchanged pipeline | C5 | Fresh broker/application state; only deployment/endpoints/health wiring changes; independent identifiable business output in FlareDB and active query subscriptions |
| A3 | Normal/LZ4 backfill and broker/consumer/Flink restart/replay acceptance | A1, A2 | External delivery/readback beyond dropped futures/counters; correct stored offsets plus external checkpoints; stable jobs, no missing durable records |
| A4 | Failure, ten-minute sustained-load, footprint and matched performance qualification | A3 | Disk reserve/ENOSPC/stalls/lost replies/slow readers; bounded queues/RSS/cgroup; three matched durable trials; all KAS-2 gates with failures retained and independent review |

A1's unresolved acceptance questions block A3/A4 completion, not F1 implementation.
Performance feasibility can change a proposed gate only through explicit evidence
and review; it cannot weaken synchronization or alter the pinned client settings.
MVP acceptance remains the unchanged full pipeline, not completion of the plan.
