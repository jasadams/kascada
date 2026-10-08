# Integrated MVP design review and implementation entry gate

Issue: [KAS-6](https://trakkt.app/issues/KAS-6). Historical integrated review completed 2026-10-04.
MVP scope reconciled by [KAS-42](https://trakkt.app/issues/KAS-42), 2026-10-08;
use the approved scope in [MVP compatibility](mvp-compatibility.md#approved-mvp-scope-reconciliation--2026-10-08).
This approves a dependency-ordered plan, not implemented Kafka compatibility,
physical durability, benchmark targets or completion of the Arcstream MVP.

## Contract precedence and integrated decision

[Goals](../goals.md), [MVP](../mvp.md) and [AGENTS](../../AGENTS.md) remain binding.
Use [KAS-1 compatibility](mvp-compatibility.md), [KAS-2 envelope](mvp-operating-envelope.md),
[KAS-3 runtime](runtime-io.md), [KAS-4 durability](log-durability.md) and
[KAS-5 ownership](ownership-metadata.md) as one contract. A later implementation
must resolve inconsistencies through review rather than choose whichever paragraph
makes a test easier. Source-derived requirements and measured reference evidence
are distinct from tests of a future implementation.

The initial shape is one binary, one local data root, explicit shard count and one
owner per partition. Compio local runtimes use explicit native/polling modes;
SQLite is a bounded catalog worker, not the event/offset log. Native Kafka batches
plus storage framing/seals define one append/commit/visibility path. Producer and
internal group/offset authority recover from that same path. Future replication
extends commit authorization; tiering publishes immutable sealed segments. Neither
feature, a dummy quorum nor unused transport is added for the MVP.

## Cross-component boundary checklist

| Boundary | Integrated rule / prerequisite |
| --- | --- |
| Connection → decoding | Kafka frame length admission before body allocation; a header cannot identify every destination. Bounded ingress is separate from later partition execution credits |
| Decoding → routing | Validate negotiated schemas/batch structure, bind compact TopicId/config/route and release full catalog view; unknown APIs/semantics fail honestly |
| Routing → owner | Per-destination order, bounded count/bytes, owner/token/incarnation recheck; only proven no-admission outcomes can be router-retried |
| Owner → append | Validate epoch/sequence and reserve all native/expanded/I/O/state/reply resources before assigning offsets; no listener filesystem access |
| Append → commitment | Complete frames, matching ProducerActivity for idempotent batches → co-located seal → ordered fdatasync → deterministic state application → C/HW → response eligibility |
| Cancellation | Before admission: no append. After admission: interest can disappear, job/credits remain through terminal completion; no socket-dependent authority |
| Catalog → files | Durable UUID/lifecycle intent precedes preparation; exact storage receipts precede Active; existing Active missing files stay offline |
| Roll/internal lifecycle → recovery | Exact Preparing successor and immutable checkpoint reference precede creation/reclamation; source anchor pinned; no filename-derived healthy fallback; no automatic user-log deletion |
| Groups → internal log | Eligible offset vector and generation/assignment/fence operations are committed versioned commands; complete snapshot preserves terminal generation floors |
| Startup → Serving | Root lock/catalog/boot incarnation → recover roots/logs/coordinators → resolve lifecycle and authority epoch barriers → serving views/listener discovery |
| Fetch → response | L/C/LSO and request-wide limits; committed batch/index lookup only; read buffers survive submitted I/O after waiter cancellation |
| Future distribution | Local owner token is not remote fencing; post-await leadership/quorum authorization; deterministic offsets/time/commands; only uncommitted tails reconcile |

No discovered architectural contradiction permits an alternate append engine,
SQL event storage, offset reset, unbounded queue or fabricated API success.

## Implementation entry gate

Execution-foundation work may begin against the reviewed contracts. Completion
of this review does not authorize claiming all downstream slices ready or supported.
Every prerequisite below is a hard dependency of its relevant production path:

| Gate | Current evidence / required next result |
| --- | --- |
| Architecture and failure boundaries | Independently reviewed KAS-1/3/4/5 contracts; integration review below |
| Runtime choice | Compio 0.19.2, Rust 1.98.0 recorded in KAS-3; production build must pin both native/polling features, lockfile, helper limits and actual driver report |
| Count/byte/disk admission policy | Numeric initial budget profile below; implement accounting and pressure checks before network/storage path activation |
| Client scope | Pinned API matrix plus explicit source-derived lifecycle/epoch scope below; real client verification required before advertisement |
| Catalog activation | Physical schema v1, bundled SQLite/build pin, owned worker, effective DELETE/EXTRA readback, format/recovery fault checks before catalog-backed Serving |
| Storage v1 writing | Independent golden layouts/decoder/state oracle and coordinator record registry before production writer; no placeholder required fields |
| Durable acknowledgments | Real write/seal/sync/recovery tests and external acknowledged-record ledger before supported durable Produce |
| Idempotence / groups | Real pinned-client lost-reply/epoch/rebalance/offset/restart tests before these APIs are advertised |
| Arcstream acceptance | Unchanged integrations, complete independently verified output and stable application recovery; existing baseline restart blocker unresolved |
| Performance release claim | Quiet matched durable comparison and retained failure runs; 135/s serial and 500ms p99 gates require explicit feasibility resolution, not early-sync bypass |
| Power-loss claim | Separate qualified kernel/filesystem/device persistence evidence; SIGKILL and models alone cannot prove it |

The gate intentionally distinguishes a decision from its implementation proof. A
known acceptance blocker has an owner/task below and cannot be waived by closing
this design ticket. If a dependency cannot meet its contract, pause that supported
slice and correct/review the architecture, never implement a placeholder path.

## Required API, lifecycle and configuration scope

Implement the exact KAS-1 matrix, advertising only completed semantics. Include
source-derived LeaveGroup v1 graceful close and OffsetForLeaderEpoch v3 for the
pinned Java position-validation path with real authority-assigned epochs/history.
Choosing the latter avoids excluding a client path just because the initial trace
did not exercise it. Epoch lookup still requires exact response/error behavior and
client restart/position validation tests before advertisement. Metadata/Fetch epochs
must be truthful; no -1/dummy-epoch workaround to suppress client requests.
Consumer replicaId=-1 is the supported epoch-query profile; follower/debug semantics
are explicitly excluded and error-tested. Current epoch -1 means unspecified; stale
current epoch returns FENCED_LEADER_EPOCH, future UNKNOWN_LEADER_EPOCH. Historical
queries use the pinned floor/next-start algorithm and retained L anchor, with
undefined/newer history returning -1/-1. Latest epoch ends at C for this committed
consumer view, explicitly narrower than the reference log-end lookup. Empty intervals
and pruning have independent fixtures; no transaction/divergence authority is invented.
The lookup projection removes older entries with start >= the new epoch's start,
collapsing repeated empty epochs at one offset as pinned Kafka does. Authority's
current epoch stays durable; the projection retains the L anchor and later distinct
starts, with bounded history/snapshot bytes rather than one permanent entry per reboot.

KAS-53/54 implement bounded durable catalog/creation authority and general startup
topic definitions or a local CLI through the same canonical storage engine.
Provision configured topics before Flink sources; application names/layouts are
deployment inputs. Creation/restart keeps UUID identity and exact durable receipts.
No supported topic deletion/recreation workflow or all-bucket deletion acceptance
is required. CreateTopics6/DescribeConfigs4 were capture-admin calls only and are
excluded from mandatory MVP support; KAS-27 qualifies Fetch interoperability.
Startup/local provisioning must never imply Kafka admin advertisement.

User logs retain history locally until configured disk/reserve bounds, with no
automatic deletion. The earlier cleanup.policy=delete and retention.ms=604800000 /
retention.bytes defaults are superseded. Reject unsupported cleanup/retention
requests/options, including retention.ms and retention.bytes, before mutation.
Keep truthful log-start and bounded disk-pressure refusal, preserving prior durable
state. Compression.type=producer, message.timestamp.type=CreateTime, native batch
limits and bounded segment roll settings must describe actual implemented behavior;
reject compaction, broker recompression, LogAppendTime, tiering and unsupported
Redpanda-only write-caching options instead of accepting/ignoring them. Flush policy
cannot silently weaken acks=1/all or copy the reference caching defaults.

Persisted indexes are optional acceleration if bounded committed scanning meets
limits. Physical orphan movement is optional if safe nonadoption, charged artifacts
and restart hold. Required producer activity/expiry and coordinator offset-expiry /
internal replacement-anchor lifecycle are separate from excluded user-log deletion.
The broader config whitelist-removal experiment is post-MVP, not KAS-42 work or a
KAS-43 prerequisite. Existing resource safety/profile qualification stays binding.

Nontransactional InitProducerId v3 allocates fresh durable PID/epoch0; a local producer
epoch bump is validated by its partition. Five-range retries, absent-state initialization
and expiry are KAS-4 rules. Default producer idle expiration is seven days, based on
assigned broker activity (not client timestamps), with committed versioned expiry,
clock-rollback tests and explicit lack of unlimited historical deduplication.
Offset retention remains KAS-5's separate seven-day policy. Dynamic classic groups
support the pinned consumer protocols with honest static-membership rejection.
L4 completes Fetch11 including bounded full/incremental sessions and their error/
reset/close semantics before advertisement; C4 adds integration/pressure qualification.
Fetch11 uses bounded sessions, request-wide limits/waits and LSO=HW with empty aborted
transactions in the supported nontransactional scope. Fetch11 has CurrentLeaderEpoch, but no
LastFetchedEpoch/DivergingEpoch (v12+), and PreferredReadReplica=-1. Session ID0
means none, epoch0 starts/restarts, epoch-1 closes without recreation; next epoch
wraps INT_MAX to1. Missing/wrong-epoch sessions return FETCH_SESSION_ID_NOT_FOUND/
INVALID_FETCH_SESSION_EPOCH; restart/eviction discards caches, not authority.
OffsetFetch7 RequireStable,
assigned negative-generation commits, missing sentinel, backwards offsets and
managed generation errors remain mandatory. FlareDB's external resume checkpoints
and Flink's checkpoint coordinator are not broker consumer offsets.

## Initial bounded configuration profile

These are implementation maxima/defaults for the one-CPU/small-deployment profile,
not measured optima. KAS-2 supplies 1GiB product/768MiB matched cgroup, <=256MiB idle
RSS, <=2% idle CPU and workload gates. Internal limits derive conservatively from
that envelope, explicit accounting and required 1MiB native batches. Pressure
qualification must prove actual RSS/cgroup use; metadata object counts alone cannot.
Large limits are ceilings, not eager allocations. Changes require checked aggregate
budget arithmetic and evidence, never isolated per-partition multipliers.

The broker-wide controlled pools are: ingress/frame retention 32MiB; admitted native
work 64MiB; expanded validation 64MiB; Fetch/responses 48MiB; producer state 32MiB;
coordinator state 32MiB; catalog/SQL/control 32MiB; checkpoint/index work 32MiB.
Their sum is **336MiB**, plus a **48MiB planning reserve** for runtime/stacks/allocator
slack. The 384MiB planning envelope is not proven RSS: qualify **loaded RSS <=512MiB**
and no growing trend/no OOM at 768MiB, while retaining the existing idle gates.
Kernel/page-cache charges and hidden library copies are measured separately.

| Resource | Initial count/byte ceiling |
| --- | --- |
| Workers/helpers | Default one shard, two-shard qualification; profile permits up to two owners, one file helper each and one bounded CPU worker globally |
| Connections/requests | 128 connections, 256 unresolved requests globally, four per connection including ordered completed replies |
| Frames/batches/expansion | 16MiB encoded frame; 1MiB native batch; 16MiB expanded batch; four validation jobs globally, two/owner, all scratch/copies still charged |
| Partition execution | 128 total partitions including internal buckets, 64 topics; 32 operations/4MiB per partition, 256 operations globally and 64MiB aggregate native pool |
| I/O/sync | 16 outstanding file jobs globally, eight/owner; one in-flight group/partition, two sync jobs/owner, one collecting group/timer per dirty partition |
| CPU/records | 65,536 records/batch; cooperative work budget at most 64KiB or 256 inspected records between yields, plus explicit bounded string/header work |
| Responses/handles | 8MiB response working buffer within 48MiB global; 256 cached file handles, 512 total FD qualification ceiling including sockets/rings/parents |
| Producers | 16,384 partition-producer entries globally, 4,096/partition, five retry ranges; actual capacity overhead also bound by 32MiB pool |
| Groups/offsets | 64 group identities including retained terminal floors, 1,024 members/pending IDs globally/64 per group; 65,536 offset entries; offset metadata <=4KiB, all in shared 32MiB coordinator pool |
| Fetch/session waits | 128 cached sessions globally, 128 partition bindings/session, 256 pending Fetch waits globally; session metadata charged within Fetch pool, monotonic 60s idle eviction |
| Retained catalog intents | 128 unfinished creation/bootstrap lifecycle intents globally; actual bytes bounded by catalog pool/view and disk. Historical 1,024 deletion/tombstone ceiling is not supported deletion/recreation scope |
| Epoch/inventory state | 65,536 epoch-projection entries globally/4,096 per partition; owner inventory/projection charged to checkpoint/index pool; no silent required-history eviction |
| Internal commands | Complete encoded native command batch <=1MiB; subtract Kafka record/batch and command overhead before accepting eligible vector, never silently split it |
| Catalog/SQL | Four live catalog revisions <=4MiB each; one worker/connection, SQL cache <=4MiB/mmap disabled, eight queued commands <=8MiB combined command/result bytes |
| Snapshots/indexes | Two jobs globally; 32MiB combined staging/retained allocations, streamed/chunked serialization; no unbounded whole-state copying |

Every allocation has one pool owner; charge actual retained capacity and representation
overhead, not only logical length. Transfers move leases; copies reserve another lease;
shared allocations stay charged until their final reference. References/tasks/timers
also consume counts/overhead. A hot partition cannot multiply its ceiling across peers.
Reserve commit/seal/state/terminal reply/drain capacity before irreversible admission.
Do not acquire global execution credits while waiting for partition quota or hold
an unbounded list of waiters for an impossible acquire. Ingress is a distinct pool
because Kafka's header does not yet provide all destinations. Partial dispatch and
reply aggregation keep multi-partition frame backing charged until its last consumer.

F1 validates declared worst-case envelopes and reservation mechanics. L1/L2/L3
reconfirm actual registry/schema-derived command, publication, checkpoint and read
staging sizes before activation; F1 completion alone cannot prove those encodings
fit. Oversized-first-batch Fetch progress must fit the finalized reserved bounds; limit exhaustion is explicit pressure,
not rejection based merely on the client's requested Fetch ceiling. Metadata resource
exhaustion never triggers silent producer/group state eviction. Current profile maxima
are ceilings, not a claim all combinations or all defaults saturate simultaneously.
Larger configs/shard counts require checked aggregate validation and qualification.

Use a **1GiB qualification directory cap**: 512MiB logs, 32MiB catalog/journal,
128MiB referenced checkpoints, 32MiB indexes, 64MiB temp/replacements, 128MiB emergency
publication/recovery reserve. These 896MiB leave 128MiB for filesystem/accounting
headroom. Default **16MiB soft roll** at group boundaries; physical headers/seals,
pinned expired source segments, garbage and replacement copies all consume disk.
Each repeated performance fixture is fresh and ledger-bounded. This is test sizing,
not a universal production/24h retention limit: deployment must configure validated
volume/cap/reserve appropriate to its retained bytes and checkpoint needs.
True ENOSPC uses an isolated 32MiB filesystem with <=24MiB test input; volatile tmpfs
can prove error handling, not durability. Free-space sampling is a hint, not a promise.
Do not free disk credit on logical deletion before physical cleanup confirmation.
Optional memory.high pressure trials and full sizing rationale are in the independent
[resource review](../evidence/kas-6/resource-review.md).

## Schema, versioning and bootstrap prerequisites

Pin production Rust 1.98.0 and Compio 0.19.2 with a checked lockfile; qualify Linux
musl and each driver mode as KAS-3 requires. A version change reopens relevant evidence.
Catalog binding candidate: exact rusqlite 0.40.2 with bundled SQLite, owned by the
single catalog worker. Its official [release](https://github.com/rusqlite/rusqlite/releases/tag/v0.40.2)
and [bundled-feature documentation](https://docs.rs/crate/rusqlite/0.40.2) were checked;
the catalog ticket must record actual SQLite runtime/source/build flags, dependency
checksums/license attribution, PRAGMA readback and crash qualification before activation.
No dependency was installed into the production scaffold by this plan.

Physical catalog schema v1 and storage/coordinator wire registry are explicit first
production-path prerequisites. Catalog uses required identity/application/schema IDs,
foreign-key constraints/uniqueness, revision/operation-identified transactions, complete
topic partition sets, intent/receipt/tombstone state, fixed coordinator layout and
allocator high-water. Registry/golden fixtures define every required command/state
field from KAS-4/5; arbitrary JSON or opaque replacement commands are not a shortcut.
Read-only unsupported schema/required-version startup fails before Serving; initially
there is no in-place cross-version upgrade promise. Migration/export/import must be
reviewed before the first format-changing release. Existing Kafka/Redpanda directories
are never opened as Kascada data. Project publication/license choice remains open;
internal publish=false work can proceed, release must resolve it and dependency notices.

Resolve the bootstrap dependency by building catalog and partition engine below the
Serving boundary: persist Bootstrapping identities and full coordinator layout, prepare
identity-bound empty native logs/checkpoints using the canonical storage engine,
recover coordinator state, finish lifecycle/epoch barriers, then BootstrapComplete/
serving views. Foundation tests may use real isolated I/O fixtures, but the KAS-3
runtime probe and arbitrary file messages are not a second production append path.

## Evidence gates and work breakdown

[Implementation slices](../planning.md#implementation-slices) are dependency ordered.
Small integration checkpoints are encouraged, but support advertisement follows the
completed slice rather than a facade that returns canned success. Tests include
independent golden/state oracles, actual Java/librdkafka clients and two-shard real I/O.
Each consequential slice obtains review, fixes findings and records limitations.

Run matched baseline feasibility and Arcstream recovery diagnosis independently of
broker implementation. Preserve the exact existing failed/unstable evidence; capture
original task exceptions/resources/restart chain on an isolated quiet Redpanda fixture
without changing application code/client settings. A successful subsequent run must
show all required jobs stable and independently verified restart/replay. Evidence may
identify necessary deployment sizing/startup wiring, but cannot silently relax the
application or broker contract. These tasks block replacement acceptance, not early
execution/runtime implementation.

The main proof sequence is: bounded ownership/routing → catalogs/codecs/native storage
→ real non-idempotent Produce/Fetch → real producer authority → internal coordinator
commands/groups/offsets → unchanged integrations → complete pipeline/recovery/failure/
matched performance. An early non-idempotent client test is scoped intermediate
verification; it never changes Arcstream's idempotent Java defaults for MVP acceptance.

## Historical integrated reviewers, findings and resolutions

Reviewers: compat_review (client scope/protocol), fork_assessment (catalog/storage/
recovery), iggy_adoption (resources/scheduling). Each reviewed prior consequential
decisions and rechecked the original 2026-10-04 plan. No blocking findings remained
at that snapshot; this is not final review evidence for KAS-42.

| Integrated finding | Resolution |
| --- | --- |
| Fetch11 was advertised before session semantics | Move full bounded session/error/reset/close behavior into L4; C4 qualifies interoperability/pressure |
| Early provisioning route was vague | Startup definitions/local CLI use catalog authority before applications; the historical CreateTopics6-before-acceptance requirement is superseded by KAS-42 capture-admin exclusion |
| ProducerActivity wording conflated all batches | Companion is required for idempotent batches; limited non-idempotent L4 scope remains honest |
| Full memory shape cannot be proven from byte counters | 336MiB global leased pools plus 48MiB planning reserve; separate loaded RSS/cgroup/cache/kernel growth qualification and limits |
| F1 cannot calculate final absent schema/registry encodings | F1 proves envelopes/reservation mechanics; L1/L2/L3 reconfirm actual encodings before path activation |
| Missing epoch API can hide client validation | Require real OffsetForLeaderEpoch3, committed consumer view and pinned same-offset epoch projection; runtime test before advertisement |
| Failed baseline/performance ambition could disappear in plan | KAS-13/A1 blocks replacement qualification; failed evidence retained, reviewed feasibility/recovery resolution required |

Final research, tracker mapping, review results and document verification are recorded in [KAS-6 evidence](../evidence/kas-6/README.md).
No incomplete client, recovery or release qualification is described as a passing test.
