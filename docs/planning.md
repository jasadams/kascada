# Kascada MVP plan

Tracking created 2026-10-03; scope clarified 2026-10-05 and reconciled by
[KAS-42](https://trakkt.app/issues/KAS-42) against the approved 2026-10-08 audit. KAS-1, KAS-2, KAS-3,
KAS-4 and KAS-5 have completed, independently reviewed design/evaluation evidence.
KAS-6 has completed the integrated review and prerequisite-gated implementation plan.
Design status is not implementation evidence. See each capability evidence map;
remaining work below is not a claim of supported Kafka behavior.

[Kascada MVP in Trakkt](https://trakkt.app/projects/db617d47-f002-475e-91e9-fae57d3c8ffb)
uses the [KAS team](https://trakkt.app/teams/kas/issues).

The finish line is the existing Arcstream pipeline running against one Kascada
broker with durable local storage, preserving application code and Kafka client
settings. Tiering, replication and live migration follow after the MVP. Read
[the MVP contract](mvp.md), [architecture rules](architecture.md) and
[agent instructions](../AGENTS.md) before working a ticket.

Historical review gate, 2026-10-05: KAS-18 scope growth paused implementation
pending KAS-32. That review completed and the user authorized the simplifications
below; the old pause does not block the approved 2026-10-08 execution queue.
Original review/failure evidence remains in the linked historical artifacts.
The review covers eventual full Kafka architecture; Arcstream remains the MVP
acceptance fixture. No milestone-driven shortcut or application special case is
permitted, and read-only prerequisites cannot establish recovered authority.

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
| [KAS-42](https://trakkt.app/issues/KAS-42) | Reconcile approved MVP support matrix and execution plan (documentation only) | KAS-34 |
| [KAS-43](https://trakkt.app/issues/KAS-43) | Requalify the existing live-roll path on simplified source | KAS-37, KAS-40, KAS-41 |

KAS-18 now covers live rolling, inventory, triggers and durable transition images,
and its final coverage review reuses completed KAS-43 evidence.
The [current KAS-18 map](evidence/kas-18/README.md) reconciles merged PR #14
and unchanged executable source; KAS-18 still requires its own reviewed PR/CI
handoff. Exact interrupted Preparing recovery and
missing Active-file rejection move to KAS-19, retaining their acceptance.
KAS-44–KAS-50 implement strict recovery. KAS-19 is now a concrete, bounded
recovery evidence-review worker after those children, retaining the full recovery
contract. [The execution plan](planning-backlog-split-proposal.md) records their
acceptance and dependencies. KAS-52 composes the independent receipt-ledger runner;
KAS-20 alone owns integrated constrained storage qualification. No restart,
Serving or product readiness follows from closing live-roll work.

The 2026-10-08 approved audit replaces the former coarse implementation packages
with KAS-53–66 children and bounded final evidence tasks. The earlier uncreated
66-ticket proposal remains withdrawn. KAS-42 does not block KAS-43; broad config
whitelist removal is excluded post-MVP in KAS-51. Independent written review,
pushed PR,
current-head green CI and In Review handoff remain required for every worker.

## Milestones

| Milestone | Completion gate |
| --- | --- |
| 1. MVP contracts and design | Pinned client/API scope, measured operating budgets, evaluated runtime, reviewed storage/metadata contracts and implementation plan |
| 2. Execution foundation | Two shard workers, explicit partition ownership, bounded routing and real I/O; pressure and shutdown evidence |
| L2. Arcstream compatibility, in progress | Existing Arcstream pipeline works with Kascada in place of Redpanda, without tiering or application/client-setting changes; all required storage, Kafka/client and end-to-end acceptance gates pass |
| L2 work package: durable Kafka produce/fetch | Qualified catalog/bootstrap, real-client supported produce/fetch and bounded committed readback; acknowledged durable writes recover within the declared failure model |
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
KAS-43 live-writer qualification is complete (merged PR #14); KAS-18 is the
bounded final [coverage review](evidence/kas-18/README.md), merged in PR #15.
KAS-44–50 are merged. The sole [KAS-19 recovery map](design/l2-implementation-plan.md#l26--strict-bounded-recovery-and-safe-restart-handoff)
reconciles focused evidence and canonical actor handoff; KAS-49 merged despite red
Rust CI by explicit user instruction, so integrated admission/retirement reliability
remains unqualified. KAS-19 documentation delivery and KAS-52/KAS-20 integrated
qualification remain separate gates.
Implementation follows the dependency order below.

| Slice | Ticket | Blocking prerequisites |
| --- | --- | --- |
| L2.1 | [KAS-14: Storage-root lifetime, partition ownership and source-bound admission](https://trakkt.app/issues/KAS-14) | KAS-11, KAS-12 |
| L2.2 | [KAS-15: Durable empty preparation and canonical authority publication](https://trakkt.app/issues/KAS-15) | KAS-14 |
| L2.3 | [KAS-16: Ordered native append, sealed groups and durable commitment](https://trakkt.app/issues/KAS-16) | KAS-14, KAS-15 |
| L2.4 | [KAS-17: Exact committed checkpoints and replay anchors](https://trakkt.app/issues/KAS-17) | KAS-16 |
| L2.5 | [KAS-18: Segment inventory and durable live rolling](https://trakkt.app/issues/KAS-18) | KAS-17, KAS-43 |
| L2.6 | [KAS-19: Strict recovery evidence and writer handoff](https://trakkt.app/issues/KAS-19) | KAS-17, KAS-18, KAS-32, KAS-44–50 |
| L2.7 | [KAS-20: Integrated storage fault/resource qualification and L3 handoff](https://trakkt.app/issues/KAS-20) | KAS-19, KAS-52 |

The **storage work package** finishes at independently qualified engine commit
receipts. L2 finishes only at Arcstream compatibility and the MVP acceptance
contract. Engine fixtures do not qualify production catalog authority or Kafka
ACKs. Durable preparation and source-bound allocation/publication plans remain
prerequisites to mutation; no milestone rename weakens those contracts.

Remaining work within L2 includes the existing L3–L5 catalog/bootstrap, Kafka APIs,
bounded readback and disk refusal slices; C1–C5 required producer/group/offset semantics
and pinned integrations; and A2–A4 unchanged Arcstream replacement qualification.
KAS-13/A1 blocks final recovery/performance acceptance. KAS-20 is a storage handoff
within this milestone, not L2 completion. KAS-12 alone completed codecs.

Legacy dependency notation: bare `L2` in the technical slice tables/bodies below
means the storage package KAS-14–KAS-20, not the full Arcstream milestone. For
example, L3's dependency on that legacy L2 package is a storage prerequisite;
it does not require Arcstream acceptance first. Keep those internal references
and historical evidence stable; use the completion definition above for status.

## Approved remaining execution map — 2026-10-08

Every row is a bounded agent-ready implementation or final evidence task, subject
to live tracker status and the listed prerequisites. A parent evidence worker
validates its completed children and cannot absorb missing implementation fixes.
Completed/cancelled dependencies do not block selection. KAS-13 remains an
independent reference restart/performance-feasibility investigation. The urgent
simplification queue retains precedence; recovery children are listed in the
[recovery execution plan](planning-backlog-split-proposal.md).

| Ticket | Observable outcome | Parent / role | Blocking prerequisites |
| --- | --- | --- | --- |
| [KAS-21](https://trakkt.app/issues/KAS-21) | Validate durable catalog and canonical broker bootstrap | Final evidence / integration | KAS-11, KAS-12, KAS-20, KAS-53, KAS-54 |
| [KAS-22](https://trakkt.app/issues/KAS-22) | Validate the pinned durable Kafka produce/fetch path | Final evidence / integration | KAS-20, KAS-21, KAS-55, KAS-56, KAS-57, KAS-58 |
| [KAS-23](https://trakkt.app/issues/KAS-23) | Qualify bounded Kafka readback, durability and disk-pressure refusal | Final evidence / integration | KAS-22 |
| [KAS-24](https://trakkt.app/issues/KAS-24) | Validate unchanged Java producer idempotence across restart | Final evidence / integration | KAS-23, KAS-59, KAS-60, KAS-61 |
| [KAS-25](https://trakkt.app/issues/KAS-25) | Validate durable coordinator replay and snapshot lifecycle | Final evidence / integration | KAS-12, KAS-23, KAS-62, KAS-63 |
| [KAS-26](https://trakkt.app/issues/KAS-26) | Validate subscribed groups and durable assigned/managed offsets | Final evidence / integration | KAS-25, KAS-64, KAS-65, KAS-66 |
| [KAS-27](https://trakkt.app/issues/KAS-27) | Qualify pinned Fetch interoperability and session bounds | Final evidence / integration | KAS-22, KAS-24, KAS-26 |
| [KAS-28](https://trakkt.app/issues/KAS-28) | Run the pinned Arcstream client compatibility matrix | Final evidence / integration | KAS-24, KAS-26, KAS-27, KAS-56, KAS-58, KAS-64 |
| [KAS-29](https://trakkt.app/issues/KAS-29) | Run isolated unchanged Arcstream through Kascada end to end | Final evidence / integration | KAS-28 |
| [KAS-30](https://trakkt.app/issues/KAS-30) | Qualify Arcstream backfill, restart and replay | Final evidence / integration | KAS-13, KAS-29 |
| [KAS-31](https://trakkt.app/issues/KAS-31) | Qualify Arcstream failure, footprint and matched performance | Final evidence / integration | KAS-30 |
| [KAS-52](https://trakkt.app/issues/KAS-52) | Compose the storage receipt-ledger and restart qualification runner | KAS-20 | KAS-19 |
| [KAS-53](https://trakkt.app/issues/KAS-53) | Persist bounded catalog identity and authority transactions | KAS-21 | KAS-20, KAS-42 |
| [KAS-54](https://trakkt.app/issues/KAS-54) | Bootstrap configured topics through canonical storage into Serving | KAS-21 | KAS-53 |
| [KAS-55](https://trakkt.app/issues/KAS-55) | Serve bounded Kafka framing, ApiVersions and listener-correct Metadata | KAS-22 | KAS-21 |
| [KAS-56](https://trakkt.app/issues/KAS-56) | Map Produce7 onto canonical durable partition commitment | KAS-22 | KAS-55 |
| [KAS-57](https://trakkt.app/issues/KAS-57) | Expose bounded committed reads, ListOffsets and leader-epoch lookup | KAS-22 | KAS-56 |
| [KAS-58](https://trakkt.app/issues/KAS-58) | Serve Fetch11 with bounded waits, sessions and committed visibility | KAS-22 | KAS-57 |
| [KAS-59](https://trakkt.app/issues/KAS-59) | Allocate durable producer IDs and serve InitProducerId3 | KAS-24 | KAS-23 |
| [KAS-60](https://trakkt.app/issues/KAS-60) | Integrate durable producer sequence and lost-reply retry handling | KAS-24 | KAS-59 |
| [KAS-61](https://trakkt.app/issues/KAS-61) | Recover and expire producer retry state through canonical checkpoints | KAS-24 | KAS-60 |
| [KAS-62](https://trakkt.app/issues/KAS-62) | Apply and replay coordinator commands through the canonical log | KAS-25 | KAS-12, KAS-23 |
| [KAS-63](https://trakkt.app/issues/KAS-63) | Snapshot and bound coordinator state with durable replacement anchors | KAS-25 | KAS-62 |
| [KAS-64](https://trakkt.app/issues/KAS-64) | Route coordinators and persist explicitly assigned consumer offsets | KAS-26 | KAS-25 |
| [KAS-65](https://trakkt.app/issues/KAS-65) | Implement durable classic JoinGroup and SyncGroup generations | KAS-26 | KAS-64 |
| [KAS-66](https://trakkt.app/issues/KAS-66) | Complete group liveness, managed commits and durable offset expiration | KAS-26 | KAS-65 |

KAS-62 current [integrated acceptance map](evidence/kas-62/README.md) reconciles merged
KAS-77–79 evidence; fixture authority and the historical unknown Polling timeout
remain explicit. KAS-63's current [snapshot acceptance map](evidence/kas-63/README.md)
records canonical capture/rebase, durable replacement and bounded internal
reclamation evidence. KAS-25's current [integrated qualification map](evidence/kas-25/README.md)
reconciles the unchanged merged command/snapshot implementation with both full
default-parallel backend matrices and real restart evidence. KAS-64
[assigned-offset qualification](evidence/kas-64/README.md) now records its production
catalog-backed coordinator/API implementation, real assigned-client restart and
both complete default-parallel backend matrices.
KAS-26 subscribed/managed-group integration remains downstream; transaction work retains
its separate approved scope.

The current machine-readable [remaining-work plan](evidence/l2/remaining-work-plan.json)
contains full approved issue descriptions and exact blocking relations, including
recovery and evidence tasks. [remaining-work-tracker.json](evidence/l2/remaining-work-tracker.json)
records the historical ticket-creation snapshot and is not the current queue.
Historical F1–F5/L1/L2.1–L2.7/L3–L5/C1–C5/A1–A4 slice names remain traceability
references; they do not override these approved tasks or redefine L2 completion.

## Approved implementation and final-client sequencing — 2026-10-14

Jason approved the independently reviewed allocation across existing tickets.
No implementation acceptance was waived and the dependency graph remains acyclic.
KAS-64 stays gated by KAS-25; downstream coordinator work is not absorbed here.

| Criterion owner | Required acceptance |
| --- | --- |
| [KAS-56](https://trakkt.app/issues/KAS-56) | Produce7 implementation, actual Java3.4 non-idempotent None/LZ4, exact native preservation/refusal/two-owner/acks/timeouts/lost replies, delayed validation/write/sync/namespace, resource retirement and Native/Polling observed-wire ACK ledger |
| [KAS-22](https://trakkt.app/issues/KAS-22) | Complete supported schema/errors/sessions, Java produce/fetch, write/sync/namespace delays, cancellation/order/HW/resources, seek/reconnect/epoch evidence |
| [KAS-23](https://trakkt.app/issues/KAS-23) | Full actual Java ACK/readback/failure/resource qualification consuming KAS-56's independent wire ledger |
| [KAS-24](https://trakkt.app/issues/KAS-24) | Unchanged default Java idempotence, five in-flight retries, duplicate/wrap/fencing, allocator and durable producer lifecycle |
| [KAS-58](https://trakkt.app/issues/KAS-58) | Every Fetch11 implementation semantic, byte/wait/min-bytes/session/visibility/error/resource/failure requirement |
| [KAS-27](https://trakkt.app/issues/KAS-27) | Full automatic pinned Java/librdkafka Fetch/session/offset/pressure/slow-reader/reconnect/exact-retirement matrix after coordinator readiness |
| [KAS-28](https://trakkt.app/issues/KAS-28) | Automatic pinned librdkafka Produce/producer variants transferred intact from KAS-56/KAS-22/KAS-24, plus full application matrix and reused KAS-27 Fetch evidence |

KAS-28 now explicitly names KAS-56/KAS-58/KAS-64 as inputs in addition to existing
KAS-24/KAS-26/KAS-27 dependencies. These inputs were already transitive. All
None/LZ4/preservation/routing/ACK/error/delay/lost-reply/refusal/retirement/restart
criteria remain mandatory. Requested compression alone, engine receipts or mock
counters are never real-client qualification. Advertise Fetch/FindCoordinator only
when genuine supported implementations exist; no feature inference override or
Arcstream code/serializer/client-setting change is authorized.

## Implementation slices

The original foundation slices below retain their completed evidence and activation
contracts. Current remaining work uses the approved execution map above.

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

## Supported scope and completion evidence

Use the current [MVP compatibility scope](design/mvp-compatibility.md#approved-mvp-scope-reconciliation--2026-10-08).
The unchanged pinned Arcstream pipeline must run on one persistent broker; no
tiering, replication, transactions, security, compaction or general Kafka expansion.
CreateTopics6/DescribeConfigs4 were capture administration and are excluded from
mandatory MVP APIs. General startup/local CLI provisioning before Flink remains
required through durable catalog/creation/storage authority. Stable UUIDs remain;
topic deletion/recreation and all-bucket deletion acceptance are excluded.

User logs retain local history until configured disk bounds; there is no automatic
deletion or cleanup.policy=delete/seven-day user retention default. Reject unsupported
cleanup/retention options, keep log-start truthful and refuse safely at bounded
disk/reserve exhaustion. Persisted indexes and physical orphan movement are optional
when bounded readback, nonadoption, charged artifacts and safe restart hold. Durable
producer activity/expiry and coordinator offset-expiry/internal replacement anchors
remain required, independently of user-log deletion scope.

KAS-19 reviews exact recovery/frontier/custody coverage; KAS-20 alone runs integrated
storage qualification using KAS-52. KAS-56 composes an independent observed Kafka
ACK ledger, consumed by KAS-23 for wire durability/pressure qualification. Engine
receipts alone do not prove Kafka ACK behavior. Retain Native/Polling one-CPU
768MiB/1GiB profiles, actual ENOSPC, process kills, lost outcomes, two-owner fairness,
actual drain/joins and explicit injected/physical power-loss evidence distinctions.

Append admission binds native validation to the exact immutable source lease and
range; header/CRC agreement alone is not a publication capability. Retain the
[L1 integration-review activation gates](evidence/kas-12/integration-review.md).
Non-idempotent fixtures remain intermediate checks, never changed Arcstream settings.
Empty internal buckets do not advertise unimplemented coordinator APIs.

Producer and coordinator children retain five-range retries, epoch/sequence fencing,
activity/expiry, complete snapshots, atomic offset vectors, generation floors,
assigned and managed commits, RequireStable, classic rebalances and graceful leave.
KAS-27 qualifies complete Fetch11 sessions/limits against real pinned clients.
KAS-28–31 then establish unchanged client integrations, independent pipeline output,
normal/finite LZ4 backfill, restart/replay, sustained pressure and matched durability
performance. KAS-13 must resolve reference recovery and gate feasibility through
reviewed evidence; no weakened synchronization or altered client settings.

Keep one current evidence map per capability and reuse valid unchanged-source
checks. New source/contract changes reopen affected evidence. Required final
integration gates cannot be replaced by mocks, ticket status or a passing demo.
If unchanged-client evidence contradicts an exclusion, record and block it; no
workaround or unapproved scope expansion. This documentation audit performs no
new broker qualification and does not mark any milestone complete.

## Approved recoverable transactions — 2026-10-18

[KAS-80](https://trakkt.app/issues/KAS-80) adds the approved transactional
Flink/Streamr compact-checkpoint recovery mode to the MVP. It retains exact
client-contract capture/design and full integrated crash/recovery/visibility/
resource qualification, including the original frozen65-record STR-146 workload.
The approved implementation order is [KAS-81](https://trakkt.app/issues/KAS-81)
(durable authority) → [KAS-82](https://trakkt.app/issues/KAS-82) (initialization/
preparation) → [KAS-83](https://trakkt.app/issues/KAS-83) (recoverable completion)
→ [KAS-84](https://trakkt.app/issues/KAS-84) (transactional visibility) → parent
final acceptance → KAS-28's expanded matrix. Parent capture/design is an evidence
prerequisite, without a circular parent tracker block.

The [current contract/evidence map](evidence/kas-80/README.md) preserves failed
attempts and the bounded reference capture. Reference success is not Kascada
transaction support, full Flink-job acceptance or full STR-146 qualification.
The four children do not include broad administration/compaction. The user separately
approved decision-only [KAS-85](https://trakkt.app/issues/KAS-85): its
[generic compact-only foundation design](design/kas-85-compact-topic-foundation.md)
records source-grounded invariants and bounded implementation proposals. KAS-85
blocks parent final compact-marker acceptance, not KAS-81/82. Production compaction
and all proposed implementation scopes still require separate approval; no such
tickets are created by this decision. Original parent acceptance remains unchanged.
