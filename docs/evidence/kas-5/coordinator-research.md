# KAS-5 classic coordinator and offset research

Read-only reference study, 2026-10-03; no coordinator implementation or new
compatibility claim. Scope follows [KAS-1](../../design/mvp-compatibility.md) and
[KAS-5](https://trakkt.app/issues/KAS-5). Kafka 3.4.0 is the pinned Java client
reference; Redpanda v24.3.7 is the pinned baseline broker.

## Pinned sources

Sibling checkouts were inspected with `git show`, without changing their HEADs:

- Apache Kafka tag `3.4.0`, commit
  `2e1947d240607d53f071f61c875cfffc3fec47fe`.
- Redpanda tag `v24.3.7`, commit
  `58938b05ee4c3016e917c0b008e2126c941be111`.

Kafka reference paths below are relative to that commit. Hyperlinks use its
immutable revision. These are semantic references, not permission to reuse code
or copy Kafka's internal log/storage/locking design.

## Wire scope

| Pinned request | Required distinctions |
| --- | --- |
| OffsetCommit 8 | Flexible encoding; generation/member and nullable instance identity; topic **name** and partition; signed offset, leader epoch and nullable metadata. Retention time is absent. |
| OffsetFetch 7 | Flexible encoding; one group; null topics means all stored offsets, empty topics means none; `RequireStable` is present. Response has both group-level and partition-level errors. |
| FindCoordinator 2/3 | One key and key type, not the v4 batched format; v3 is flexible, v2 is not. Return a reachable endpoint appropriate to the requesting listener. Group and transaction coordinator types are distinct. |
| JoinGroup 5 | Nonflexible; session/rebalance timeouts, protocol list and nullable instance identity. Dynamic membership includes the member-ID-required handshake introduced in v4. |
| SyncGroup 3 / Heartbeat 3 | Nonflexible; generation/member/nullable instance identity. Sync3 does **not** carry the protocol name/type added in v5. |
| LeaveGroup 1 | Nonflexible; one member ID, not the v3 member list/static-instance format. KAS-1 derives this version from librdkafka source; graceful-close validation remains required. |

Primary schemas: [`clients/src/main/resources/common/message`](https://github.com/apache/kafka/tree/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/resources/common/message),
the respective request **and response** JSON files. Do not infer header/tag
handling from a neighboring API's version number. Non-null instance identity is
not ignorable: implement static membership/fencing or document and explicitly
reject unsupported requests; the baseline's null fields do not prove support.

## Assigned commits and managed members

Java's assigned consumer sends generation `-1`, empty member ID and null instance
ID; this differs from a subscribed consumer awaiting rebalance. See
[`ConsumerCoordinator.java:1301–1333`](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1301).

Kafka's reference validation permits negative-generation commits for an absent
or Empty group. It does **not** bypass membership checks for active groups. An
unknown member produces `UNKNOWN_MEMBER_ID`; a known member with the wrong
generation produces `ILLEGAL_GENERATION`. Valid managed members may commit in
Stable **and PreparingRebalance**; CompletingRebalance returns
`REBALANCE_IN_PROGRESS`. Static instance mismatch can fence the old member.
Redpanda's pinned `src/v/kafka/server/group.cc:2415–2448` agrees on these branches.
See [Kafka validation](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L977)
and [Redpanda validation](https://github.com/redpanda-data/redpanda/blob/58938b05ee4c3016e917c0b008e2126c941be111/src/v/kafka/server/group.cc#L2415).

Recommendation: one owning coordinator per stable group identity, with a bounded
mailbox and explicit admission/commit order. Assigned consumers can persist
offsets without JoinGroup; clients sharing their group ID with an active managed
group cannot silently evade its fence. Do not invent an Arcstream-specific path.
The broker negotiates a common group protocol and distributes the leader's opaque
assignments; it does not replace the client's assignor with a hard-coded partition
mapping. Pending member-ID handshakes and join/sync waiters need their own caps.

## Durable state and recovery

Kafka's [group-value schema](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/resources/common/message/GroupMetadataValue.json)
records generation, protocol/leader, members, instance identity, subscriptions,
timeouts and assignments. Its [offset-value schema](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/resources/common/message/OffsetCommitValue.json)
records offset, leader epoch, metadata and commit time. Neither heartbeat arrival
history nor connection/callback handles belong in these records.

Successful leader Sync waits for stored group state; a late storage completion
must still match the current generation/state before publishing assignments.
Recovery decodes committed groups as Stable/Empty, installs offsets before
exposing the group, and schedules fresh heartbeat expirations for loaded members.
See [Sync publication](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L576),
[recovery decoding](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L1191)
and [`onGroupLoaded`](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1163).

Recommendations for the single-node contract:

- Persist offset/group mutations as versioned internal records in native Kafka
  batches on fixed coordinator partitions, using KAS-4's ordinary engine and
  commit boundary. A versioned deterministic group-to-bucket mapping belongs to
  durable bootstrap metadata; changing bucket count must not silently remap
  recovery authority. SQLite catalog/control work is separate from the group
  mutation path. Successful replies wait for durable completion.
- Recover authoritative committed state before serving OffsetFetch or Sync.
  Reconstruct bounded timers/waiters; never restore sockets or assume an old
  heartbeat proves current liveness. Loading is distinct from Empty.
- Distinguish durable assignment from an in-progress join generation. Kafka
  advances a generation before publishing Join results and stores assignment
  later. Define how Kascada prevents stale generation/member authority from
  being accidentally reused after a crash; do not call every Join reply an
  already-persisted assignment. A durable issued-generation watermark is a
  possible policy, requiring storage/design review rather than a schema claim.
- Connection loss abandons a reply, not accepted work. Completion callbacks carry
  coordinator authority checks; assignment publication additionally checks its
  generation/state. An offset commit validly admitted before a rebalance is not
  retroactively discarded merely because the generation changes before storage
  completes. Apply committed mutations in journal order; future coordinator
  movement fences old owners without introducing shared mutable group state.

## Offset ordering, partial results and stable reads

`KafkaApis.scala:414–543` filters absent partitions/authorization failures before
coordinator storage. `GroupMetadataManager.scala:344–485` filters oversized
metadata, batches the eligible vector into one group-owned log partition, and
publishes committed cache entries after append completion. Thus ordinary
OffsetCommit has **per-partition results**, not request-wide all-or-nothing
success. Recommendations: validate each entry; atomically journal the eligible
vector and publish it on completion; return explicit errors for excluded entries.
This is not a transaction over application data partitions. See
[request filtering](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/server/KafkaApis.scala#L414)
and [eligible-vector storage](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L344).

Use journal order to resolve racing commits and late callbacks; committed offsets
are not required to increase. Preserve intentional backward seeks/commits and
leader-epoch/metadata values. The reference does not validate committed offsets
against current application-log bounds or turn committed leader epoch into a
live producer/partition fencing check.

Missing offsets return offset `-1`, unknown epoch and empty metadata with no
partition error; absence is not `UNKNOWN_MEMBER_ID`. For OffsetFetch7 with
RequireStable, **pending ordinary commits too** can produce
`UNSTABLE_OFFSET_COMMIT`; lack of transactions does not justify ignoring the flag.
See [`getOffsets`](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L493)
and [`hasPendingOffsetCommitsForTopicPartition`](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupMetadata.scala#L740).

## Topic recreation boundary

The pinned offset APIs and Kafka's
[offset-key schema](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/resources/common/message/OffsetCommitKey.json)
identify topics by name, not UUID. Kascada should bind stored/admitted offsets to
its resolved immutable topic incarnation and partition identity, and make old
offsets unavailable after deletion. Capture identity at admission; an old queued
commit/callback must not mutate a replacement topic. Tombstones and cleanup must
survive recovery and precede safe same-name reuse according to the metadata
contract; background file deletion must not delete the new incarnation.

Protocol limitation: an old client request first arriving **after** recreation
contains no topic UUID. Internal identity cannot establish which incarnation
that client intended. Do not promise universal fencing of such name-only
requests. Stop/reset old clients and fresh application state when recreating
topics; a stronger operational barrier needs explicit design and acceptance.
Old group subscription/assignment blobs can also contain names and need rebalance
handling, not silent conversion into evidence of a new-topic assignment.

Suggested delete ordering, to be integrated with the catalog lifecycle contract:

1. Durably publish a Deleting intent for the old topic ID, with a bounded set of
   affected data owners and **fixed coordinator buckets**. Fence new admission for
   that incarnation before allowing any new topic with the same name.
2. Issue ordered barrier/cleanup operations to those owners. Coordinator barriers
   drain previously admitted offset mutations for the old ID, then durably record
   offset tombstones or equivalent old-incarnation exclusion. Drain data append
   authorities separately; neither a handler nor catalog worker writes log files.
3. Persist completion of the logical deletion before successful delete/safe name
   reuse. Recovery resumes incomplete intents idempotently. Until cleanup ends,
   the durable catalog fence masks old offsets; it must never expose a name-based
   fallback that inherits them. Physical file cleanup can follow asynchronously,
   always addressed by old ID. Paginate large offset cleanup with bounded work and
   durable progress rather than enumerating every group in one unbounded task.

This is a proposed lifecycle protocol, not Kafka wire-request atomicity or a
cross-shard database transaction. Define barrier ordering against outstanding
storage completions, stale callback fencing and metadata publication explicitly;
an ephemeral broadcast alone is not a recoverable delete barrier.

## Offset retention and expiry

OffsetCommit8 supplies no caller retention timeout. Kafka's reference distinguishes
managed Empty groups (retention since entering Empty), stable consumer groups
(eligible unsubscribed topics since last commit), and standalone assigned groups
(since last commit). Pending ordinary commits are excluded from expiry. Transitional
group states are not treated as stable subscription snapshots. See
[`removeExpiredOffsets`](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/coordinator/group/GroupMetadata.scala#L760).

Kascada must choose and publish the retention duration/disabled policy, persist
commit and relevant group-state timestamps, and journal expiry tombstones. A timer
only schedules work: the owner rechecks eligibility and commit version before
durable deletion, so a newer or backward commit is not erased by stale expiry work.
Data-log retention and committed-offset retention are separate; never clamp a
stored offset to log start/high watermark. OffsetFetch can return an existing
out-of-range offset; consumer reset behavior follows a subsequent fetch error.

## Errors and acceptance pitfalls

Keep distinct coordinator-loading (14), unavailable (15), wrong coordinator (16),
illegal generation (22), inconsistent protocol (23), invalid group (24), unknown
member (25), rebalance (27), member-ID-required (79), fenced instance (82) and
unstable offset (88). Metadata-too-large (12), invalid commit size (28) and
unknown topic/partition (3) are separate partition failures. Primary registry:
[`Errors.java`](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java).
Heartbeat has a reference special case returning success while coordinator
loading; avoid blindly applying one error table to every API. FindCoordinator's
transaction key must not return a fabricated supported transaction coordinator.
Empty group IDs are allowed for Kafka's offset-storage APIs but invalid for
managed Join/Sync/Heartbeat; API-specific validation is required.

Required focused tests before implementation acceptance: assigned commit while
Empty versus active group; unknown member versus wrong generation; valid commit
during Preparing versus CompletingRebalance; v5 dynamic rejoin handshake;
assignment storage failure/stale callback; broker restart with committed offsets
and members; null/all versus empty OffsetFetch; RequireStable during ordinary
pending commits; mixed valid/invalid partition commits; backward offset commit;
lost reply then retry; delete/recreate racing queued commits and recovery; graceful
Leave1. Bound retained members, assignments, metadata bytes, timers and pending
responses. Static membership, retention duration/expiry policy, duplicate request entries,
generation-wrap behavior and name-only late-request limits need explicit decisions
rather than accidental behavior inferred from the Arcstream capture.
