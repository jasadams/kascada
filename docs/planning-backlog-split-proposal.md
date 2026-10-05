# Pre-review backlog scope review

2026-10-05. Proposed splits awaiting user approval; no proposed child has been
created in Trakkt. Review covers the still-open pre-KAS-32 tickets: KAS-13 and
KAS-18–KAS-31. KAS-33–KAS-43 retain Urgent precedence. Existing acceptance and
dependencies remain binding; this proposal changes execution granularity only.

KAS-18 is the one existing ticket that can be agent-ready now: after KAS-43,
reconcile reviewed live-rolling evidence, update its existing evidence map and
status references, and close only if every live-writer criterion passes. No
additional implementation belongs in that closure ticket. It remains blocked by
KAS-43. All other reviewed tickets need splitting and remain non-agent-ready.

## Common execution contract for proposed children

Each row below proposes one ticket, with a named outcome, acceptance evidence,
owned surface and prerequisites. Codes are proposal references, not issue IDs.
On approval, retain existing parents as non-agent-ready tracking umbrellas and
create children in the same L2 milestone at High priority, below simplification
work. Parent completion requires all child acceptance and a reviewed coverage map
back to the original description. Preserve external parent-level blocking links;
add the child dependencies below, rather than granting premature downstream pickup.

Implementation children require focused contract tests, relevant Rust checks,
independent final review and a local commit. Validation children preserve failures,
label actual versus injected mechanisms, and propose separate fixes rather than
absorb implementation. No invented success/authority, alternative append paths,
unbounded work, quota inflation or weakening of durability/client settings.
Neither fixture receipts nor process crashes establish production Serving or
physical power-loss survival. A missing prerequisite or scope growth must be
reported for approval before creating another ticket or implementing expanded work.

New module names below identify responsibility boundaries, not mandated new
frameworks. Reuse the smallest canonical existing components; determine exact
files at pickup. Integration cases must test refusal, unknown outcomes and actual
retirement as relevant, not just the happy path. A row is a session target, not
permission to continue through repeated compactions.

## Reference acceptance, KAS-13

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| B1 Diagnose the pinned reference restart failure | Reproduce the preserved KAS-2 failure in an isolated fixture; record original exceptions and component restart/checkpoint chain, verify all-job stability and identifiable output, or report the unresolved blocker. No application fix hidden inside this investigation. An unresolved diagnosis does not satisfy the parent stable-recovery gate or unblock downstream acceptance. | Existing baseline/pipeline tooling and KAS-13 evidence | KAS-2, KAS-6 |
| B2 Qualify reference performance gate feasibility | Three matched verified stock/durable trials with host load, ACK latency, external delivery, failures and uncertainty; evidence-based recommendation on 135/s and 500ms p99 gates. Gate changes need explicit approval. | Existing benchmark runner/summarizer and KAS-13 evidence | B1 |

## Strict recovery, KAS-19

Existing private replay/custody primitives are prerequisites to composition, not
finished recovery. Keep every result nonserving until catalog/epoch/coordinator
barriers are independently qualified.

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| R1 Compose fresh-root strict replay | Close/reopen a Stable real multi-segment root under the root lease and supplied authority; validate named state, required checkpoint and inventory, return one owned nonserving replay result through existing readers/reducers. Independent exact frontier/state/readback; refuse missing Active/source, identity/checkpoint damage, CRC-valid malformed or unsupported required structures and complete/interior corruption. Check ordinal/rolling-seal chains and older retained required bytes without restoring legitimately expired pre-checkpoint producer state; no empty fallback. | storage reconciliation/source replay composition and focused tests | KAS-18, KAS-32 |
| R2 Resynchronize a recovered Stable prefix | Fund and complete required source/state/checkpoint/name/ancestor barriers before recovered D/C qualification; include persisted-but-unobserved groups. Held/drop/panic/error cases must not release custody or grant success. | Existing reconciliation I/O and storage qualification boundary | R1, KAS-36, KAS-37 |
| R3 Resume an intent with absent successor | Recover exact recorded Preparing generation/UUID/base/predecessor, reserve the full remaining plan, prepare header/name, then publish Active through the canonical session. Actual crash boundaries preserve high-water and intent; never recreate a missing inventory-Active file. | Storage roll reconciliation using existing preparation/session | R2 |
| R4 Reconcile an existing Preparing successor | Matching header resumes the same operation after barriers; conflicting identity/header/content and unexpected nonempty successor refuse without adoption. Actual interrupted-image tests and independent inventory/frontier oracle. No filename-based authority. | Same reconciliation branch and focused fixtures/oracles | R3 |
| R5 Synchronize eligible Active tail truncation | Only incomplete/unsealed Active tails under the declared crash model truncate to the last qualified seal, with sync before reuse. Sealed tails, complete invalid frames, required-seal damage and interior corruption stay Offline; repeat-restart/readback agrees. | Existing source reader and owned truncate/sync path | R2 |
| R6 Quarantine bounded orphan artifacts | Classify only after authoritative inventory validation; bound work/custody and preserve unknown outcomes. No orphan import or destructive cleanup; deletion requires a separately reviewed authority predicate. Never delete required sources; pressure, foreign identity and interrupted cleanup tests retain exact disk accounting. | Existing namespace/inventory reconciliation | R4, R5, KAS-40, KAS-41 |
| R7 Transfer recovered custody to the canonical actor | Consume one qualified owned recovery result into the existing actor; append/checkpoint/roll after reopen on the same writer, reject duplicated or wrong authority handoff. Compare first post-restart receipt and exact state/leases through actual drain. Remains below production Serving. | Existing actor recovery constructor/linear handoff | R4, R5, R6 |

## Storage qualification, KAS-20

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| Q1 Compose a persistent engine receipt/readback harness | Real two-owner engine fixture and external observed-receipt ledger with IDs/ranges/content hashes; compare retained readback and reducer state after restart. Explicit ledger/crash race limitations and unknown outcomes; demonstrate clean and lost-reply cases. | Existing storage fixtures/oracles plus one reusable qualification runner | KAS-19 |
| Q2 Qualify adapter/custody faults | Execute existing short/EINTR/error, held/delayed completion, dropped-interest and lost-receipt controls against Q1; verify every observed receipt and exact retirement/unknown outcomes. Preserve mechanisms, failures and source. Missing fault controls require an approved follow-up, not implementation hidden in qualification. | Q1 runner and KAS-20 evidence | Q1 |
| Q3 Qualify actual restart/disk faults | Execute actual kills at existing roll/checkpoint/recovery boundaries and isolated real ENOSPC/reserve exhaustion against Q1. Independent receipt/readback checks retain failure artifacts and distinguish actual process/disk evidence from injected controls. Missing controls or fixes need approved follow-ups. | Existing crash/disk runner and KAS-20 evidence | Q2 |
| Q4 Qualify constrained resources and publish storage handoff | Native/polling, one CPU, 768MiB/1GiB, hot/cold fairness, overload and stalled drain with actual joins/credits. Source/build/cgroup/RSS evidence and separate group/queue/write/sync timings; never sum heterogeneous CpuStats byte units. Reviewed authority/bootstrap, ACK/visibility and retention/coordinator handoff map. Physical power-loss remains separate. | Qualification runner, KAS-20 evidence and existing handoff design | Q3 |

## Whole-pipeline acceptance, KAS-29–KAS-31

These are isolated replacement tests, not changes to the Arcstream application
checkout or a production cutover. Required harness adjustments must remain bounded
deployment/evidence work. New application fixes require separately approved work.

| Parent / code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| KAS-29 / A1 Reproducible fresh isolated deployment | Pin images/config, broker endpoints/aliases/health and topic provisioning; reproducible fresh-volume launch/cleanup, internal/host discovery and all applications start. No reuse of Redpanda offsets/checkpoints. | Kascada-owned fixture manifests/runner and evidence | KAS-28 |
| KAS-29 / A2 Verify identifiable business output | Normal input traverses all three Flink jobs to unified events/sessions/profiles in FlareDB and active query subscriptions; independent identities/transformation checks with event-time/delivery model explicit. | Fixture output checker and KAS-29 evidence | A1 |
| KAS-30 / A3 Verify finite LZ4 backfill | Unchanged producer normal/backfill modes with preserved keys/timestamps; independently enumerate delivered downstream content beyond producer counters/dropped futures, retain missing/duplicate findings. | Existing producer invocation/output checker and evidence | KAS-29 |
| KAS-30 / A4 Qualify broker restart against observed records | Restart same-volume Kascada in the isolated complete pipeline; observed durable records and committed offsets read back exactly, with broker retry/unknown outcomes distinguished. | Fixture restart runner and evidence | A3, KAS-13 |
| KAS-30 / A5 Qualify consumer/Flink checkpoint replay | Restart application consumers/Flink from this run's actual offsets/checkpoints; stable three-job output and correct external FlareDB checkpoints/query resume. Distinguish application at-least-once replay from broker duplication. | Same runner with component restart scenarios and evidence | A4 |
| KAS-31 / A6 Qualify pipeline failures and pressure | Lost replies/reconnects/rebalances, interrupted writes, disk pressure, slow readers and overload obey retry/durability and bounded memory. Distinguish injected stalls from actual device evidence; preserve outputs/failures/actual drain. | Existing isolated failure controls/output checker and evidence | KAS-30 |
| KAS-31 / A7 Qualify sustained load and footprint | Ten-minute sustained workload and idle/light-load CPU/RAM, lag/queues/cgroup/RSS and actual joins under the KAS-2 envelope; independent output/ACK ledger. No synthetic throughput substitution. | Existing load runner/measurement summary and evidence | A6 |
| KAS-31 / A8 Qualify matched performance and final acceptance | Three matched declared-durability trials versus B2 reference: serial ACK latency, verified backfill, lag/recovery/footprint. Review every MVP gate, disclose unsupported full-Kafka/replication/tiering scope and unresolved failures. No automatic gate relaxation or live cutover. | Existing benchmark summary and final MVP acceptance map | A7, B2 |

## Catalog/bootstrap, KAS-21

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| C1 Decide catalog execution and authority handoff | Reviewed SQLite owner/offload/schema/PRAGMA/build assumptions, bounded budget, unknown transaction reconciliation and catalog/engine receipt handshake. No engine/catalog circular authority. | Existing metadata design note | KAS-11, KAS-12, KAS-20 |
| C2 Qualify one bounded SQLite catalog executor | Pinned actual build/schema/PRAGMAs, bounded requests, transaction crash/lost outcomes and actual shutdown under the exclusive root lifetime. No second log for groups/offsets. | Catalog executor, dependency/config wiring and focused tests | C1 |
| C3 Persist identity and lifecycle authority | Durable broker/topic UUID/config/epoch/operation records; reconcile ambiguous transactions by operation ID, refuse identity/config/epoch mismatches on restart. | Catalog schema/authority | C2 |
| C4 Create one topic through canonical receipts | Preparing precedes engine work, Active follows exact preparation/epoch receipts; interrupted creation resumes using qualified storage recovery, missing Active files stay Offline. | Catalog lifecycle and existing engine authority/preparation adapter | C3, KAS-19 |
| C5 Bootstrap broker/internal buckets | Fresh/restarted bootstrap preserves IDs, correctly handles legitimately empty internal roots/checkpoints, and owns startup/drain/joins. No Serving before required barriers. | Broker bootstrap/runtime wiring | C4 |
| C6 Provision locally and publish discovery | Startup definitions/local CLI use the same creation path; repeated provisioning is consistent, listener addresses/readiness reflect authoritative state. Does not advertise Kafka CreateTopics. | Binary/config and discovery projection | C5 |
| C7 Persist topic deletion/tombstone authority | Durable operation/UUID tombstone and nonserving lifecycle transition survive interrupted deletion; recreated topic receives a distinct identity. Preserve required files until qualified coordinator fences/retirement complete. No Kafka DeleteTopics advertisement or premature physical unlink. This is the prerequisite already implied by KAS-26 delete/recreate acceptance. | Catalog lifecycle authority and focused tests | C4 |

## Kafka serving, KAS-22

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| P1 Bound listener admission and negotiate APIs honestly | Frame-length admission before body allocation; bounded decode/replies, malformed/unsupported correlation/order/disconnect/slow-reader tests. Advertise only completed supported versions. | Listener/protocol adapter and existing transport/replies | KAS-20, KAS-21 |
| P2 Serve authoritative Metadata/discovery | Real clients discover two-shard ownership and listener-specific addresses; accurate unknown/offline topic/partition errors. | Metadata handler/catalog projection/routing | P1 |
| P3 Route Produce7 through canonical receipts | Actual None/LZ4 requests preserve keys/headers/nulls/compressed bytes; declared acks=0/1/-1, delayed sync, dropped/lost replies and unsupported producer semantics remain honest. No protocol file writes. | Produce handler and owner append adapter | P2 |
| P4 Read committed native batches without indexes | One bounded sequential read capability across qualified inventory, limited by C/HW with actual read leases. Scan oracle agrees, no speculative bytes; pressure/cancellation/close and segment boundaries preserve custody. Indexes are a later acceleration, avoiding a KAS-22/KAS-23 cycle. | Canonical storage committed reader using existing owned I/O | P2 |
| P5 Implement Fetch11 bytes/waits | Map P4 into full request field/error semantics, min-bytes/waits and oversized-first-batch; bounded read/reply leases and slow-reader/cancellation tests. Keep Fetch11 unadvertised until P6 also passes. | Fetch handler/read adapter | P4 |
| P6 Implement bounded Fetch11 sessions | Full/incremental sessions, IDs/epochs, forgotten partitions, reset/close/eviction/cache bounds with real clients. No missing options silently ignored. | Connection/session ownership and focused interoperability tests | P5 |
| P7 Implement ListOffsets4/OffsetForLeaderEpoch3 | Bounded offset/time/epoch lookup through authoritative P4 scan; real seek/timestamp/epoch cases and errors match independent native oracle. No speculative frontier. | Lookup handlers/reader and epoch projection | P4 |
| P8 Qualify the serving vertical path | Real pinned Java/librdkafka two-shard produce/read/seek with declared supported APIs; delayed write/sync/namespace and lost replies, overload/slow-reader ordering. Unsupported coordinator/admin/idempotence remain explicit. | Serving fixture/harness and evidence | P3, P6, P7 |

## Indexes and retention, KAS-23

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| I1 Build/validate disposable sealed indexes | Derive indexes from qualified sealed native batches; missing/stale/corrupt indexes rebuild or use canonical scan, never become commit authority. Independent index/scan fixtures. | Storage index reader/writer | KAS-22 |
| I2 Accelerate bounded committed seek/read | Offset/time seek agrees with P4/P7 independent scan, across retained segments with bounded hot/cold reads and no speculative visibility. | Canonical committed reader/index adapter | I1 |
| I3 Decide retention eligibility/replacement anchors | Reviewed deletion predicates for checkpoint/producer/coordinator sources, actual-close, namespace and disk obligations. Missing qualified anchors prohibit deletion; internal logs remain bounded by explicit capacity pressure. | Existing retention design and evidence map | I2 |
| I4 Retire eligible sealed user segments | Durable exclusion/L update precedes read-drain/unlink/directory sync; interrupted deletion/restart, source pins, reserves and attempted artifacts keep exact accounting. Do not reclaim internal sources before KAS-25 snapshots qualify. | Existing inventory/retirement/recovery paths | I3 |
| I5 Qualify indexed retained logs | Independent observed Kafka ACK ledger through actual kill/lost reply/roll/checkpoint/retention/recovery faults and real ENOSPC. Native/polling constrained profiles, fairness and actual final joins/leases; reuse Q1 rather than another ledger framework. | Extended qualification runner and evidence | I4 |

Retention eligibility deliberately does not depend backward on KAS-24/KAS-25.
Protect their required sources conservatively until their anchors are qualified;
later coordinator reclamation composes the same predicates.

## Producer authority, KAS-24

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| D1 Issue durable producer IDs through InitProducerId3 | Catalog allocator crash/unknown outcomes preserve real issued authority; exhaustion refuses, replies follow durable issuance. | Catalog allocator/protocol handler | KAS-23, KAS-21 |
| D2 Bind epoch/sequence admission to issued IDs | Existing producer reducer/table use real authority, stale/unknown IDs and epochs refuse without mutation; data and state share canonical commitment. | Producer admission/reducer/append adapter | D1 |
| D3 Preserve five retry ranges/pending duplicates | Five in-flight, modular wrap, lost replies and pending duplicates return original assigned ranges; conflicting/out-of-order batches refuse. Bound retained state through actual completion. | Existing producer table/reducer/produce replies | D2 |
| D4 Persist fencing/activity/expiry across restart | Epoch bumps and expiration survive checkpoint/replay; retry histories and terminal authority remain exact, bounded lifecycle retirement. | Existing producer lifecycle/checkpoint/recovery | D3 |
| D5 Qualify unchanged producer defaults | Real Java 3.4/librdkafka defaults, five in-flight/lost replies, stale epochs/wrap/expiry/allocator crashes, independent content/range readback. | Client fixture and evidence | D4 |

## Coordinator persistence, KAS-25

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| O1 Commit coordinator mutations through the native engine | Frozen required command versions, bounded owner/reducer, atomic eligible offset vectors and no speculative visibility; independent fixtures and actual commit/restart. | Existing coordinator codec plus owner/reducer/engine adapter | KAS-23, KAS-12, KAS-21 |
| O2 Replay generation/operation fences exactly | Issued/terminal floors and operation IDs handle duplicate/reordered/lost replies deterministically; invalid/required-version commands refuse. | Coordinator reducer/receipt integration | O1 |
| O3 Publish complete bounded snapshots | Exact independent snapshot/replay, durable replacement anchor and retained source lifetime, bounded copy/CPU/I/O; compose I3/I4 for eligible internal reclamation. | Coordinator snapshot/recovery and existing checkpoint/retention | O2 |
| O4 Qualify committed coordinator recovery | Actual engine crash/restart and command/snapshot faults preserve all-or-nothing offsets/fences; malformed required structures fail closed, actual joins refund credits. | Coordinator qualification fixture/evidence | O3 |

## Classic consumer groups, KAS-26

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| G1 Route fixed buckets and FindCoordinator2–3 | Deterministic group ownership/qualified lifecycle and accurate coordinator addresses/errors; bounded group creation. | Coordinator routing/discovery | KAS-25, KAS-21, KAS-22 |
| G2 Commit Join5 generations/membership | Bounded pending joins, repeated/lost requests and restart preserve issued generations/member fencing through coordinator commitment. | Group state machine/Join handler | G1 |
| G3 Commit Sync3 assignments/rebalances | Durable eligible assignments and rebalance/generation fencing, stale/lost/repeated sync/restart cases; no success before coordinator receipt. | Group state machine/Sync handler | G2 |
| G4 Heartbeat3/Leave1 and bounded expiry | Correct stale-member errors, timeout/leave-triggered rebalances and bounded timers/drain. | Group timers/lifecycle/handlers | G3 |
| G5 Durable OffsetCommit8/OffsetFetch7 | Managed and manual/unmanaged member/generation rules, atomic eligible vectors and RequireStable; restart exposes only qualified offsets. | Offset handlers/coordinator mutations | G3, KAS-25 |
| G6 Fence topic delete/recreate across buckets | New topic UUID cannot inherit old group/offset authority; durable all-bucket tombstones/barriers reconcile interrupted deletion before catalog recreation becomes active. Reuse C7, not an ad hoc delete path. | Catalog/coordinator lifecycle fencing | G4, G5, C7 |
| G7 Qualify real subscribed consumers | Join/rebalance/heartbeat/leave/commit/resume, lost replies/restarts, stale members and manual offsets with unchanged client settings and independent resume checks. | Consumer fixture/evidence | G6 |

## Admin/configuration interoperability, KAS-27

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| H1 CreateTopics6 validation without side effects | Exact supported config/error/version semantics; validation-only requests create no durable catalog/file artifacts. | Admin validator/handler | KAS-21, KAS-22 |
| H2 CreateTopics6 through canonical lifecycle | Distinct qualified UUIDs, retries/lost outcomes and actual completion/error fields use C4's same path. | Admin/catalog adapter | H1 |
| H3 DescribeConfigs4 with exact sources/errors | Return real durable configuration and supported source fields; reject unsupported options/versions honestly. | Config handler/catalog projection | KAS-21, KAS-22 |
| H4 Qualify Fetch/admin under pressure | Actual Java/librdkafka admin/consumer field/epoch/error matrix, session churn/eviction/close, oversized-first-batch and two-shard cache bounds. Qualify existing P5/P6, do not defer Fetch implementation here. | Existing client harness and evidence | H2, H3, KAS-24, KAS-26 |

## Pinned client compatibility, KAS-28

| Code / proposed ticket | Outcome and acceptance | Owned surface | Prerequisites |
| --- | --- | --- | --- |
| T1 Pin reproducible client fixtures | Exact images/builds/config/topics/request contracts and FlareDB source-provenance limits; repeatable fresh isolated runs and one coverage map. | Kascada-owned manifests/client harness/evidence | KAS-24, KAS-26, KAS-27 |
| T2 Qualify Rust serial/LZ4 producer modes | Unchanged settings, identifiable external delivery/readback, compression/routing/retry and supported-error evidence. Producer counters are insufficient. | Producer fixture/evidence | T1 |
| T3 Qualify actual Flink source/sink compatibility | Pinned 1.20.1 connector/Java 3.4 behavior, partition discovery, producer retries, group restart/rebalance and offsets/checkpoints; keep application business-output acceptance in A2. | Flink fixture/evidence | T1 |
| T4 Qualify FlareDB manual/read-committed resume | Actual 1.0.49 independent readback and external checkpoint resume, explicit source-provenance limits. | FlareDB fixture/evidence | T1 |
| T5 Qualify query subscriptions/commits/close | Unchanged consumers subscribe/rebalance/restart with durable offset resume and graceful close; consolidate supported API/error coverage with T2–T4 results. | Query fixture/evidence and coverage map | T2, T3, T4 |

## Approval and application

The proposal contains 66 execution children across 14 existing umbrellas, plus
the bounded existing KAS-18 closure. On approval, create the rows as children,
attach `agent-ready`, record exact scopes and dependencies, and retain the original
parents as non-agent-ready acceptance umbrellas. Child readiness means scoped for
execution once prerequisites are Done, not currently runnable or already qualified.
Do not create them until the user approves the proposal. Existing umbrella
requirements remain the coverage authority if an omission is found.
