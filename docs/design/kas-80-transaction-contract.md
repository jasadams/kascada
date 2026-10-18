# KAS-80 recoverable transaction contract

Base `cd143142f5b65ce704dfd275266d3181e2df4f35`. This is the approved reference
capture/design phase. No Kascada transaction implementation or compatibility
claim follows. [KAS-80](https://trakkt.app/issues/KAS-80) retains full integrated
acceptance. The user approved its four implementation children and the separate
KAS-65/66 membership allocation on2026-10-18; no approval remains pending for those.

## Observed reference contract

[Capture-04](../evidence/kas-80/README.md) terminated0: Java multi-partition
commit/abort with both isolation readbacks, Flink connector producer-class
prepare/fresh-JVM identity-only commit/readback, and preserved STR-146 binary
preparation→actual worker SIGKILL→fresh-worker completion→fresh suffix. This is
not a full Flink runtime job or the frozen65-record STR-146 workload. Independent
semantic review of the complete raw evidence is the remaining phase gate.

Pinned reference Redpanda24.3.7 image075dbe36397d3a1c0a8e52764f1b835f7d0a1c71767bb917d3bbb5f25ec7ab54;
Flink1.20 imagecbb65caa37ba6b2107812d32802c87e1bc66029c277812e88bdc7b0b62300fac,
connector3.3.0-1.20/JavaKafka3.4.0 and Java17 compiled fixtures. STR immutable
sourcec81dbede3399e6ca859aedc6a2285bbba894c08b, preserved executable
fcc0760eba30741c700b8d5c8c845640e37e4f6e7b21eb497e532c55764e8d5f,
1267 compiled-source receipts, patched librdkafka2.3.0 native linkage. This differs
from query librdkafka2.12.1. Exact artifacts/source/licenses are in the evidence map.
No sibling checkout or application settings were changed.

| Actual client | Transaction requests observed | Other observed forms |
|---|---|---|
| Java3.4 and connector producer class | FindCoordinator3, InitProducerId3, AddPartitionsToTxn3, Produce7, EndTxn3 | Metadata8, ApiVersions3; readback Fetch11/ListOffsets4 |
| Patched librdkafka2.3 | FindCoordinator2, InitProducerId3, AddPartitionsToTxn0, Produce7, EndTxn1 | Metadata8, Fetch11, ListOffsets4, OffsetCommit7, DescribeConfigs1, ApiVersions3 |

Fixture rpk provisioning/readback also emits CreateTopics6 and nontransactional
produce/read requests; these are not attributed to the application. Raw headers,
client IDs, connection/correlation pairs and command phases distinguish them.
Observed absence of offsets-in-transaction requests does not authorize fabricated
support; keep those APIs refused unless a later required-client trace establishes
need. Advertising version ranges also requires correct intervening versions,
not just the two observed endpoints. Error/refusal semantics need independent
reference/source qualification during the owning implementation task.

STR requires a preexisting exactly-one-partition generic recovery topic whose
DescribeConfigs1 returns cleanup.policy=compact only. It asks all config names
(null list), include_synonyms=true. Metadata/Fetch/ListOffsets support manual
read_committed scanning to captured high watermark/EOF. Marker payload/generation
are opaque broker bytes, never broker business rules. Missing/newer/tombstoned or
aborted/expired/fenced identities fail closed in the target client.

## Logical authority and state registry

One existing coordinator bucket owner is authoritative for transactional ID→PID/
epoch, current transaction cycle, enrolled stable topic/partition identities,
decision and marker progress. Native coordinator commands/snapshot/replay are the
sole durable registry. Existing catalog producer-ID allocation may supply IDs;
allocation alone cannot acknowledge a transactional identity. No SQLite side
transaction store, global partition lock, generic workflow service or second append
path is allowed. Local shard ownership remains distinct from future leadership.

| Logical state | Durable content/boundary | Required failure behavior |
|---|---|---|
| Initialized / Ready | Transactional ID, allocated PID, epoch, authority/fencing scope and timeout | Reply only after mapping commits; abandoned allocated IDs may be lost but never reused |
| Ongoing | Current internal cycle, enrolled partition identities and expiry authority | Enrollment commits before supported transactional append; no guessed membership |
| Prepared at client | Partition payload/marker batches durable through canonical append; coordinator membership recoverable | No new Prepare API is invented; client checkpoint preparation is not a broker commit decision |
| Commit/Abort decided | One immutable durable decision for the exact current identity/cycle | No contradictory decision; timeout/lost interest does not cancel admitted work |
| Publishing markers | Per-partition native control-marker completion/progress | Restart resumes a bounded subset of unfinished publications; no payload replay or duplicate authority |
| CompleteCommit / CompleteAbort | Terminal decision and required idempotent receipt identity | Exact current completed-commit retry succeeds; aborted/expired/fenced identity never becomes successful commit |
| Retired/fenced | Durable supersession/floor or equivalent nonreuse proof | GC/expiry cannot revive old identity; bound receipts and retirement work |

These are logical transition requirements, not an implemented codec or speculative
framework. KAS-81 must pin exact versioned command/snapshot fields, registry IDs,
legal transitions, ownership/byte/count admission and replay invariants in its
independently reviewed implementation design before code. KAS-83 owns actual
marker execution, and KAS-84 owns visibility. No placeholder supported path is
activated by an earlier child.

Captured EndTxn forms identify transactionalId/PID/epoch, not an independent
transaction-cycle number. An internal cycle separates successive transactions.
Identity-only recovery requires that selected authority has not been superseded;
repeat-after-lost-reply qualification covers the same completed transaction before
later reuse, and must not imply arbitrary delayed old requests can identify a
previous cycle after a new transaction starts. Later-cycle/old-request ambiguity
and fencing behavior need explicit implementation review against Kafka semantics.

## Partition and visibility boundaries

Protocol handlers route to canonical ownership/admission/commit. Enrolled
transactional Produce preserves native Kafka batch bytes, PID/epoch/sequence,
keys/timestamps/ordering and declared durable completion. No direct handler file
writes or client payload journal are substitutes. Required transaction state must
survive recovery together with partition producer state.

A committed coordinator decision is distinct from each partition's native marker
publication. Persist enough immutable scope/progress to reconcile partial
publication, unknown I/O, cancellation and restart. Unknown outcomes fence the
owning authority; never retry speculatively and send fabricated success. Future
distribution can replicate these explicit identities/decisions without migrating
partition state or introducing pretend consensus now.

Per-partition LSO remains below HW while an unresolved transaction blocks stable
visibility. Fetch isolation, aborted metadata, control records, waits/sessions and
read_uncommitted must follow supported Kafka semantics after restart as well as
live execution. Do not promise a global simultaneous cross-partition visibility
instant merely because one transaction spans partitions.

## Bounds and owned evidence

Existing resource budgets fund exact retained identities/epochs/cycles, partition
membership, reply/receipt custody, timers, commands, marker continuations and
visibility metadata. Define finite count+byte+CPU/I/O/task bounds and overload
refusal before acceptance. One bounded owner continuation services deadlines and
recovery; no per-record/per-transaction unbounded task or retry loop. Submitted
work survives requester loss and drains/joins on Stop. Any newly required
foundational subsystem returns as a concrete scope proposal before expansion.

Capture infrastructure separately enforces32 active connections/96 pump tasks,
32 pending requests/connection,4096 lifetime connections,2MiB frames,4096 frames,
64MiB charged raw/index/forwarding,840s work+60s cleanup,7 containers/10 finite
named tmpfs volumes/1 network/zero host ports. Per-mount limits remain broker2GiB/
8192inodes, STRcase256MiB/4096, each tmp64MiB/4096 and shared metadata1MiB/128.
Nonwire collector384MiB plus independent cleanup8MiB; metadata files4MiB. Receipt
control/audit caps may refuse earlier; never drop evidence. Actual mountinfo and
statvfs proved rootless tmpfs capability. Cleanup matches exact labels/IDs, uses
immediate force for owned containers and preserves a network if container cleanup
is incomplete. No privileged/global mounts or foreign cleanup.

## Approved implementation and remaining gaps

KAS-80 capture/design → [KAS-81](https://trakkt.app/issues/KAS-81) authority →
[KAS-82](https://trakkt.app/issues/KAS-82) initialization/preparation →
[KAS-83](https://trakkt.app/issues/KAS-83) completion →
[KAS-84](https://trakkt.app/issues/KAS-84) visibility → parent final acceptance.
The parent retains full Java/Flink-job/STR-146 frozen65-record unpaced two-output
workload, every client/broker crash window, duplicate/fenced/expired/error case,
resource/failure qualification and KAS-28/KAS-30 integration. Current success is
only a four-record reference contract capture; sampled RSS is not a measured peak.
Reference tmpfs/dev-container mode is not broker power-loss/durability evidence.

Concrete gaps include transactional state/APIs/markers/visibility, actual native
client OffsetCommit7 versus Kascada's current OffsetCommit8, and generic compact
recovery-topic provisioning/configuration/compaction. A wire-version codec within
an approved capability needs its normal scoped review; compaction is a missing
foundation, not permission to accept-and-ignore compact or create an application
special case. Record its exact proposed scope/dependencies/acceptance on KAS-80
for separate approval before creating/implementing additional children. None was
created by this phase. No broad admin/security/replication/tiering expansion.

Prior attempts and reviewer findings remain preserved in the evidence archives;
see the single current map rather than historical prelaunch prose. Alternatives
rejected: fake compact policy, memory-only decisions, payload replay journal,
secondary append/store, global broker lock and broad rerun-as-proof claims.
