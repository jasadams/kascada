# Identities, authoritative metadata and ownership

Issue: [KAS-5](https://trakkt.app/issues/KAS-5). Status: independently reviewed design,
completed 2026-10-04 (Australia/Sydney).
This specifies the single-node contracts and their extension points. It implements
no broker, coordinator, database, replication or tiering. Read alongside
[MVP compatibility](mvp-compatibility.md), [runtime/I/O](runtime-io.md) and the
[KAS-4 log/durability design](log-durability.md). Full Kafka compatibility remains future work.

## Invariants and responsibilities

Stable identity survives restart; a name or shard number does not identify data.
Every partition has one mutable owner. Every metadata mutation has one authority.
Every group has one coordinator. Durable success follows the component's commit
boundary; a cache update or completed write alone is insufficient.

| Component | Owns | Does not own |
| --- | --- | --- |
| Connection/protocol task | Bounded frames, decoding, correlation and ordered responses | Files, offsets, producer identity allocation, durable groups |
| Router | Immutable catalog/route views and bounded dispatch | Partition state or authoritative metadata |
| Metadata authority | Cluster identities, topic lifecycle/configuration, placement, producer-ID allocation and catalog revisions | Partition append/sequence state, group membership or each offset commit |
| Partition owner | Admission, offset assignment, append/commit/visibility, producer sequence state and storage lifecycle | Topic-name authority or other owners' mutable state |
| Group coordinator | One group's membership/generation/assignments, deadlines and durable offset commands | User-partition append offsets or controller authority |
| Storage | Owned asynchronous I/O, validated recovery and committed state receipts | Protocol decisions or name-based routing |

Use Compio local actors on dedicated shard threads. The initial metadata actor is
on one configured shard; it is not a global partition lock. Control-plane I/O
uses one bounded worker with an owned connection. Partition and coordinator data
continue independently while the actor awaits that worker. Cross-shard messages
transfer owned buffers or immutable views; callbacks cannot mutate another owner.

## Stable identities and distinct versions

| Value | Contract / authority |
| --- | --- |
| ClusterId | Nonzero 128-bit random identity allocated once at explicit format; durable before use; also the Kafka cluster-id representation |
| BrokerUuid / BrokerId | Stable storage-node UUID and unique nonnegative Kafka numeric node ID; recorded together, not derived from address or shard count |
| DirectoryId | Stable UUID of this formatted storage root; witnesses in partition headers detect a wrong/foreign volume |
| TopicId | Fresh nonzero 128-bit UUID per creation, including reuse of a deleted name; collision checked against active and retained deleted identities |
| PartitionId | `(ClusterId, TopicId, partition_index)`; index is the Kafka nonnegative number and never repurposed within a topic incarnation |
| Segment identity | PartitionId plus a never-reused segment generation; exact offset/epoch/header encoding belongs to KAS-4 |
| ProducerId / producer epoch | Kafka integer identity/epoch; allocator is cluster authority, per-partition sequence enforcement belongs to the partition owner |
| GroupId | Kafka group string within ClusterId; coordinator bucket mapping is persisted independently of worker count |
| CatalogRevision | Monotonic durable metadata revision; not a Kafka offset, leader epoch or process ownership token |
| BrokerIncarnation | Durable boot counter advanced before this broker serves; prevents internal tokens from surviving a prior process incarnation |
| LocalOwnerToken | BrokerIncarnation plus a local monotonically increasing assignment generation; rebuilt on startup, changed for local reassignment |
| KafkaLeaderEpoch | Durable per-partition leadership generation; changed when leadership is acquired, not when a local shard changes |
| Schema/record version | Separate metadata schema and internal record codec versions; unknown required versions fail closed |

Counters never wrap or silently reset. Allocator exhaustion is an explicit error.
IDs and counters are not reused by reclaiming a failed operation. Broker numeric
IDs cannot be independently reused during future membership changes; replicated
registration will fence conflicting UUID/incarnations. A directory copy is a
backup, not permission to start a second broker with the same identity.

Topic names form a unique catalog index over Preparing/Active/Deleting states.
Partition paths are a storage-private function of stable IDs, never a router API
or a client-supplied name. Partition headers bind their identity and format version
to the catalog. Storage verifies those bindings before giving an owner a handle.

## Local authoritative catalog

Choose an **embedded SQLite catalog**, initially in rollback-journal DELETE mode
with `synchronous=EXTRA`, for low-rate control-plane transactions. One binary and
one local data directory remain sufficient; there is no external database service.
An owned worker performs SQLite calls and checks the effective configuration.
The actor submits bounded immutable commands and publishes their committed result.
No listener or partition task runs synchronous SQL or opens its own write connection.
Existing roots open the existing database without CREATE and validate the application
and schema identifiers and mandatory identity row. On every connection open, set
DELETE/EXTRA, then query back `journal_mode=delete` and `synchronous=3`; synchronous
is a connection setting, not a persisted identity. Bound SQLite cache/page growth, command/result bytes
and busy timeout; no unbounded retry or SQL query is placed on a shard executor.

The logical durable records are cluster/broker/directory identity; boot counter;
bootstrap state, schema version and revision; topic name/UUID/config version/state; complete
partition definitions and Kafka leader epochs; lifecycle intent IDs and prepared
storage receipts; tombstones/cleanup progress; internal coordinator bucket layout;
and producer allocator high-watermark. Local shard numbers and connection caches
are reconstructed, not durable identities. Physical SQL schema, bundled library
version, migration machinery and resource defaults are implementation decisions
to pin and qualify in KAS-6; the atomic logical transactions below are mandatory.

Each command carries assigned nondeterministic values, its operation ID, expected
revision and affected identities. The single authority checks preconditions and
commits all catalog effects in one database transaction. The worker does not
invent IDs/timestamps during application. A `CommittedCatalogDelta(revision)`
is returned only after durable transaction success. Then the actor publishes an
immutable catalog view. Reads use a complete view at one revision; local route
caches may lag and are hints, never authority. There is at most one catalog writer.
Account live catalog views/deltas in bytes and counts before admitting mutation.
Resolve compact identity/config/route bindings, then release the whole-view pin
before long data I/O; slow responses cannot retain unlimited old catalog versions.
Reserve publication capacity before a durable mutation and bound cache update
fan-out. If publication cannot finish after commit, recover/pause availability
rather than undoing the catalog or allocating unbounded snapshot/retry history.

SQLite does not transact with partition files. Ordered durable lifecycle intents
and storage receipts bridge that boundary; there is no claim of a distributed
transaction across files/database. Journal recovery uses SQLite itself, retaining
its database and hot journal together. Never hand-delete a journal, load an older
backup to appear healthy, or create an empty catalog over an existing data tree.
Database error/corruption makes the authority unavailable; uncertain commits are
resolved by recovery and operation ID, not blindly retried as a new operation.
Timeout/disconnect abandons response interest, never the SQL worker's owned job.
Affected identity/configuration bindings remain unavailable until that uncertainty
is resolved; admitted work drains under its existing contract. New admin/routing
publication cannot guess whether the catalog mutation committed.

The catalog is not the event log or the group-offset hot path. Native Kafka batches
remain canonical in user and internal coordinator partition logs. Producer IDs
may be reserved in durable ranges: advance high-watermark before returning any
ID, retain gaps after a crash, and never recycle unused reservations. The initial
implementation may allocate individually; it must not allocate in listener memory.
Producer epoch/sequence rules and recovery are finalized by KAS-4, not replaced by
a catalog counter pretending to implement idempotence.

The choice avoids a new custom metadata WAL/recovery engine. A checksummed atomic
catalog snapshot is a smaller dependency alternative but needs its own durable
publication, lost-result and migration handling; it remains viable if SQLite
qualification fails. WAL mode with FULL is another SQLite option, but concurrent
database readers are unnecessary because actors consume immutable views; rollback
mode avoids checkpoint management. SQL is a local durable apply mechanism, not
the future metadata-controller protocol. Source support and alternatives are in
[the lifecycle research](../evidence/kas-5/lifecycle-research.md) and
[SQLite durability notes](../evidence/kas-5/README.md).

## Bootstrap and recovery order

1. Hold an exclusive nonblocking lock on a stable lock-file inode for the lifetime
   of the process. Never unlink/replace that file while running. This is a storage
   root exclusion lock, not a shared partition data-path lock. Initially support
   qualified local Linux filesystems, not a network-mounted shared broker volume.
2. Format only an explicitly new empty root. Persist identities, initial catalog,
   internal coordinator layout and required containing-directory publication before
   any partition preparation. The first catalog transaction stores an identity-bound
   Bootstrapping state and complete internal topic/bucket definitions; synchronize
   catalog publication before creating partition files. A healthy committed
   Bootstrapping record resumes those exact identities. A crash leaving only an
   unrecognized/empty database or missing mandatory identity requires operator
   recovery; startup does not create another database/ClusterId over it. Commit
   BootstrapComplete after internal storage preparation/recovery and before serving.
   Failure before the first transaction never received a successful readiness reply.
3. Recover/validate the catalog and schema before discovering user partitions.
   Unknown required versions, incompatible configured cluster/broker identities
   or missing authority fail startup. Endpoint changes do not change identity.
4. Advance BrokerIncarnation durably. Read unfinished lifecycle intents and install
   nonserving Preparing/Deleting fences; do not finalize them yet. Match
   every partition's header to catalog identity. Unknown files are quarantined,
   not imported by name. Active missing/corrupt files produce an offline partition
   and failed readiness/health; never recreate an empty healthy partition.
5. Recover each owner through KAS-4, retaining committed frontiers and producer
   state. Reacquiring leadership on a broker restart advances KafkaLeaderEpoch
   durably; storage records its start at the recovered tail before serving under
   that epoch. KAS-4 defines epoch history/truncation recovery. No epoch is fabricated
   in a response or inferred from shard ID. Local reassignment does not advance it.
   For recognized Bootstrapping/Preparing records, storage may prepare missing
   empty roots only under the recorded creation identity/intent. In particular,
   prepare/recover internal coordinator roots before trying to replay their logs.
   This exception never applies to missing Active storage.
6. Recover coordinator internal logs and their groups/offsets internally, without
   claiming FindCoordinator availability. Now reconcile unfinished lifecycle
   intents using recovered partition/coordinator fence/drain and storage receipts;
   complete required boot/epoch barriers. Only then install serving route views
   and fresh LocalOwnerTokens. Serve only successfully recovered partitions/coordinator buckets. Basic process
   liveness, catalog availability and full serving readiness are separate statuses.

Only the metadata authority assigns catalog IDs, versions and leader epochs.
The partition owner assigns record offsets after destination/admission validation.
CreateTime preserves supported client record timestamps; any later supported
LogAppendTime samples broker time once at the leader and records it in the committed
operation. Unsupported timestamp/configuration modes are rejected, not ignored.
Future followers replay assigned values instead of sampling clocks or allocating
offsets/identities independently.

## Topic lifecycle and crash recovery

Atomicity is **per topic**, including its complete partition set, not across a
multi-topic Kafka admin request. Preparing/Deleting are internal unavailability
states, never partially successful topic definitions. Validation-only creates
validate without allocating IDs, persisting intents or creating files. RF greater
than one or unsupported configuration is rejected while only single-node mode
exists. Provision topics before the unchanged Flink jobs as specified by KAS-1.
No DeleteTopics wire version is advertised merely because this design defines deletion.

| Transition | Required order / recovery |
| --- | --- |
| Absent → Preparing | Validate limits/name/config/RF; assign UUID/intent and complete partition definitions; durably reserve name and persist intent before any files |
| Preparing → prepared files | Owners/storage prepare the identity-bound empty log roots; required file/parent sync and validated receipts for every partition; no route to user operations |
| Preparing → Active | Commit all matching receipts and Active/name binding in one catalog transaction; activate the prepared owners and obtain ready receipts; publish the complete serving view, then successful CreateTopics response |
| Preparing → aborted | If preparation cannot finish, durably record terminal aborted UUID and release name; fence/discard prepared handles, then bounded identity-based cleanup |
| Active → Deleting | Persist delete intent, publish unavailable topic, signal old owners/coordinators to close admission for that TopicId and drain already admitted work |
| Deleting → Deleted | Obtain terminal fence/drain receipts for partition owners and coordinator offset operations bound to this TopicId; commit tombstone and remove live name binding; publish/reply success |
| Deleted → new Preparing | Assign fresh UUID; new log/producer/offset namespace; old tombstone/garbage remain attached to old UUID and cannot touch the replacement |
| Deleted/aborted → cleanup complete | Bounded idempotent local cleanup by exact UUID after handles/leases drain; record progress; never discover garbage by matching the current topic name |

Preparation and deletion can outlive the client's timeout. Internal operation IDs
identify durable intents; Kafka correlation IDs do not supply admin idempotency.
A lost create response can leave an Active topic; the client's repeated create
receives actual already-existing semantics, not another creation. Recovery resumes
Preparing from receipts or durably aborts; Active is never rolled back merely
because response publication was lost. Deleting resumes fencing/cleanup; once
deletion intent is durable it is not silently restored to Active after a crash.

Catalog Active plus missing files is damage, not a create retry. Prepared files
without Active are hidden until recovery resolves their exact intent. A delete
crash before terminal tombstone keeps the name unavailable; after tombstone it
can be reused even if physical cleanup remains. During deletion, previously
acknowledged data may be removed by the explicit administrative policy; it cannot
become data for the next incarnation. Partition snapshots/producer checkpoints
and future remote manifests are all scoped by TopicId. Tombstone reclamation
requires proof that no reader, internal reference, cleanup job or remote object
can reintroduce the deleted identity; absent that proof retain the tombstone and
account its disk/memory use. Exhausting that budget refuses new operations.

Name-only protocol limitation: Produce v7 and OffsetCommit v8 first arriving after
recreation contain no topic UUID. They bind once to the current name's identity;
the broker cannot infer that an external client meant the former incarnation.
Already-resolved work carries its old UUID and is fenced. Stored producer sequence
state and group offsets are never inherited. A fresh ambiguous name-only request
is not an excuse to reuse old state, nor a promise that every stale external
producer/assigned consumer is detectable. Metadata refresh/rejoin and application
coordination around deletion remain necessary. This is documented Kafka-wire scope,
not a broker extension that changes the unchanged clients.

## Routing, admission and request lifetime

### Listeners and advertised discovery

Listener names are configured operational identities (for example internal and
external), not shard IDs or cluster IDs. Bind addresses and advertised endpoints
are separate. Before serving, validate unique listener names, usable ports and
the configured advertised host for each supported listener. Endpoints can change
on restart without reformatting data. Single-node format defaults BrokerId to a
documented stable value; a configured ID conflicting with the stored ID fails.

Bootstrap addresses are only discovery seeds. Metadata returns stable broker IDs,
the topic's actual leader/epoch/replica set and each broker's advertised endpoint
for the listener accepting that request. FindCoordinator returns the coordinator
broker's corresponding listener endpoint. Neither returns an internal shard or
backing bind wildcard as a client address. Missing/unready advertised registration
is an availability error, not a fabricated reachable endpoint. The local broker
registers its current listener set/incarnation through authority before publication;
in a future cluster every advertised broker must provide the same named listener.

Metadata reads one complete immutable revision; it may show an offline leader
for damaged/unrecovered partitions, but cannot claim that unavailable partitions
are serving. Health/readiness separates process liveness, catalog recovery,
partition serving and coordinator loading. Test both container-internal and host
access with unchanged clients; client reachability is not proven by socket bind.

### Ordered bounded operation dispatch

The minimal logical calls below describe boundaries, not new trait frameworks or
implemented wire handlers. No handler accepts a filesystem path.

```text
catalog.resolve(name, listener) -> TopicId, config_version, partition routes, revision
router.dispatch(PartitionId, LocalOwnerToken, operation, deadline, owned_budget) -> result
owner.admit(binding, operation) -> rejected | admitted_completion
metadata.apply(expected_revision, command_with_assigned_values) -> durable delta
storage.prepare(PartitionId, format_version, intent) -> durable receipt
owner.fence_and_drain(PartitionId, owner_token, reason) -> terminal receipt
coordinator.handle(GroupId, bound_offset_command, deadline, budget) -> result
```

At the destination, validate the stable identity, topic lifecycle/config version,
current owner token and required Kafka leader epoch before accepting work or
assigning offsets. An unrelated CatalogRevision change does not fence every
partition. Stale route caches are invalidated/retried only before acceptance or
when rejection explicitly proves no admission. Retrying an uncertain accepted
append is governed by Kafka producer state, not a generic routing retry loop.

Local reassignment closes old admission, drains accepted I/O/replies, transfers a
validated recovered state/handle after old ownership is terminal, installs a new
token and publishes the route. There is never concurrent mutable access. Restart
can rebuild shard placement with a different worker count after recovery; IDs,
offsets, coordinator buckets and leader history remain unchanged by that mapping.

One Kafka frame can contain several partitions and owners. Acquire bounded ingress
frame/validation capacity before whole-frame allocation; KAS-3's tiny routing
header is not the Kafka parser. Expanded validation, retained request frames,
partition operations, response assembly and response-order buffers have distinct
count/byte charges. Do not copy each batch into an uncharged buffer. Reserve per
partition before global partition-work credits, so hot work cannot consume all
global execution credits. Frame limits also bound connections monopolizing ingress.

Connection request ordinals preserve dispatch order to each partition: all earlier
operations for that destination are queued or explicitly rejected before later
ones pass them. Execution/completion on independent partitions can overlap under
bounded capacity. The owner serializes ordering/producer sequence decisions.
Responses are emitted in request order on the connection, skipping operations
such as acks=0 that have no response. Correlation IDs alone do not authorize wire
reordering. No total order exists across connections or unrelated partitions.
A successful acks=0 Produce consumes its sequence position without a response;
a Produce error in that mode closes the connection rather than sending a response
or hiding the error while continuing. Already admitted work still drains.

Nontransactional Produce is not atomic across its partitions. Return each actual
partition result; a failed partition cannot undo another committed append.
Undecodable request framing fails before dispatch. In a decodable request, invalid
record/CRC/batch validation is a partition-specific rejection; valid sibling
partitions may proceed. Reject unsupported transactional work before its admission.
OffsetCommit has its separate eligible-vector contract below. All fan-out, waiters,
aggregation slots, retries and deferred replies are bounded, with finite deadlines.

Before admission a timeout/disconnect can remove work without side effects.
After admission, abandoned response interest does not undo commitment: owner/I/O
retains budgets until terminal completion. Timeout can mean an unknown outcome.
The response buffer can be discarded once interest ends; the admitted operation
and its owned kernel/offload buffers cannot be dropped as proof of cancellation.
Fetch wait/response interest can be canceled with bounded wait slots, but submitted
native/offload reads retain buffers, credits and read leases to terminal I/O
completion. Deletion waits for those reads and releases their leases after actual
completion; it cannot drop a kernel-owned buffer as cancellation. Slow-reader
and partial-frame deadlines remain required implementation tests from KAS-3.
Fetch aggregation enforces request-wide max/min bytes, partition ordering and wait
deadline across owners, including Kafka's documented oversized-first-batch progress
exceptions. It cannot grant the full request byte limit independently to every
partition. Fetch sessions live in bounded protocol/session state; they never own
durable partition/group state and stale sessions recover with the actual API errors.

Internal results distinguish no-admission/unavailable route, invalid input,
unsupported semantics, stale ownership/leadership, producer/group fencing,
storage failure and unknown completion. Versioned protocol handlers map these to
actual Kafka errors and top-level/per-partition structures. No fabricated successes
or generic error that conceals whether an append may have committed. Readable
high watermark, durable frontier, epoch history and nontransactional LSO=HW are
partition authority, not catalog counters; exact advancement is KAS-4's contract.

## Group coordinator and durable consumer offsets

Persist a fixed internal coordinator bucket count and mapping version at format.
GroupId hashes through that versioned mapping to an internal partition, then local
placement assigns its shard. Changing shard count does not remap durable offsets.
Mapping v1 uses the first eight SHA-256 bytes of the exact UTF-8 GroupId, interpreted
as an unsigned big-endian integer modulo the persisted bucket count. Full GroupId
remains the state key; hash collisions only share a bucket. No normalization or
process-random hash is allowed. Default count is one for a small new installation;
format may select another bounded count, and two-bucket tests must exercise
coordinator routing before implementation acceptance.
Clients use FindCoordinator; they do not choose internal buckets. Resizing buckets
is a later explicit migration, not modulo today's worker count.

Coordinator state uses **the same native partition log/commit path** as user logs,
with versioned internal record values for group metadata, offset updates and
tombstones. It does not live in a listener or in the low-rate catalog database.
The internal topic has a stable TopicId, is protected from user deletion/recreation,
and consumes the same configured byte/count/disk budgets. This design does not
claim Kafka's physical __consumer_offsets format is required. KAS-4 defines the
internal record encoding/replay/checkpoint/compaction contract before implementation.

| Group state | Authority / durability |
| --- | --- |
| Generation, protocol type/selected protocol, leader/member IDs, negotiated subscriptions/assignments, session/rebalance settings | Coordinator; committed group records recover completed membership/assignment generations |
| Offset entry `(GroupId, TopicId, partition)` | Coordinator; committed value includes next-read offset, supplied leader epoch and bounded metadata; later accepted commits may move backward |
| Pending join/sync requests, response waiters and heartbeat/session deadlines | Bounded coordinator-local runtime state; not a listener authority or persisted wall-clock timer |
| Coordinator route/token | Internal bucket owner; fresh local incarnation on restart; future leadership fencing is separate from Kafka group generation |

Classic lifecycle is Empty → PreparingRebalance → CompletingRebalance → Stable,
with explicit Dead/deletion and failure paths. Choose compatible assignor/protocol
intersection; the classic group leader supplies assignment, not a fabricated
server assignment. The coordinator serializes generation/member checks. A SyncGroup
success distributing a new assignment follows its durable group record commitment.
In-progress joins/syncs can be lost on a crash and must retry/rejoin; persisted
stable assignments/generation are recovered. Recreate fresh session deadlines
from recovered members' negotiated timeouts; do not replay expired monotonic timer
values. Serve recovered groups only after their internal partition is recovered.
Timeout/LeaveGroup/rebalance behavior and static-member validation follow the pinned
classic schemas; unsupported protocols are rejected rather than treated as Empty.

Before returning Join results for a newly issued generation, commit an issued-
generation watermark through the internal log. This is distinct from later
committed assignments. Recovery never reuses a generation that an old client has
seen. If the watermark exceeds the latest committed Stable/Empty group record,
recover into rebalance/rejoin with no restored live authority for that unfinished
generation; retain committed offsets and the watermark, then issue a higher
generation. Otherwise recover completed members/assignment with fresh timers.
Do not mark an unfinished generation Stable or let its Sync publish old assignments.
The issued record includes a bounded recovery-rejoin timeout. If nobody rejoins
within that deadline, commit Empty with the retained generation floor; assigned
commits do not remain blocked indefinitely by an abandoned join. A terminal
group tombstone/cleanup record carries an explicit completed Empty/Deleted status
and retained generation floor, distinguishable from an unfinished issued generation
even after compaction. It restores no live members and does not resurrect a rebalance.
Retain that floor across cleanup; the next Join issues a higher generation.
Signed generation exhaustion fails explicitly; it never wraps to revive old authority.

The MVP supports dynamic classic membership; non-null static instance IDs are
explicitly rejected with UNSUPPORTED_VERSION in the relevant responses and matrix,
not ignored. Empty group IDs remain valid for supported offset-storage operations,
but invalid for Join/Sync/Heartbeat. JoinGroup v5 includes the real dynamic
MEMBER_ID_REQUIRED handshake and bounded pending member IDs. Static membership
can follow as a deliberate fenced lifecycle slice. Assignment storage callbacks
must still match coordinator ownership, generation and state before publication.

Offset commits from manually assigned consumers remain supported without JoinGroup:
negative generation with no member is eligible for an Empty/missing group, not a
bypass into an active managed group. Managed commits validate member/static-member
identity and exact generation. Valid members may commit in Stable or
PreparingRebalance; CompletingRebalance returns REBALANCE_IN_PROGRESS. Empty-member
commits into an active group return UNKNOWN_MEMBER_ID; known member with wrong
generation returns ILLEGAL_GENERATION. Full pinned error precedence and membership
checks are recorded in [coordinator research](../evidence/kas-5/coordinator-research.md).
No user-partition assignment check is invented as a restriction on ordinary commits.

Resolve each eligible topic name once to its incarnation. Validate partition and
metadata-size limits; report invalid entries separately. Commit the eligible vector
for one group as one recoverable coordinator command before success for those
entries; an invalid entry does not prevent valid entries from committing. A request
can return mixed per-partition results; it is not globally all-or-nothing. On a
storage error none of that eligible vector is acknowledged successful; an unknown
outcome remains possible after a lost reply. Runtime offset cache is updated only
from committed commands. OffsetFetch returns committed values for the current
TopicId, or Kafka's missing offset sentinel (-1), not fabricated zero. Client-supplied
offsets are not assumed monotonic or constrained to the current log tail; log-start
retention and external Flink/FlareDB checkpoints are separate authorities.
An offset commit valid when admitted is not invalidated retroactively by a
rebalance while its I/O completes. Apply committed offset commands in journal
order, including late completions; a stale assignment callback has different
publication rules. RequireStable in OffsetFetch v7 checks pending ordinary commits
as well as transactions: affected pending keys return UNSTABLE_OFFSET_COMMIT
rather than exposing a result as stable. Null topic selection fetches all stored
current-incarnation offsets; an empty list fetches none. Duplicate OffsetCommit
keys are rejected for those keys with INVALID_REQUEST while other eligible keys
remain eligible; they are not silently collapsed into nondeterministic last-wins.
The eligible vector must fit the configured bounded internal command/batch size;
return INVALID_COMMIT_OFFSET_SIZE before admission if it cannot be committed
atomically within that bound. Only admitted eligible keys enter pending-offset
tracking; invalid/duplicate entries cannot make stable reads spuriously unstable.

Topic deletion sends an incarnation fence to **every** coordinator bucket in the
persisted layout, including unloaded groups/offsets absent from caches; recovery
uses their durable internal log/state rather than only an in-memory group index.
They reject/drain pre-bound offset commands for that TopicId and hide its committed
offset entries, with durable cleanup tombstones through their own commit path.
Deletion's terminal receipt establishes those operations can no longer publish
under the old binding. Catalog tombstone and coordinator tombstones are not one
cross-log transaction; recovery repeats idempotent fencing/cleanup by UUID before
serving a recreated name. Stale generation/assignment state triggers the actual
classic rebalance/refresh behavior; it cannot repopulate new-topic offsets by
carrying old internal keys. New name-only commits after recreation remain subject
to the wire limitation described above.
Deletion initiates rebalance for managed consumer groups whose decoded supported
subscriptions/assignments reference the removed name. If an opaque supported
protocol cannot identify affected subscriptions, conservatively rebalance its
managed groups; do not infer topic UUIDs from opaque name-only assignment bytes.
Already-bound offset keys are fenced by UUID; client refresh/rejoin resolves new
name bindings and does not make all ambiguous external late requests detectable.

Use an explicit seven-day default offset retention, independent of user-log
retention, with validated broker configuration recorded by authority. Commit time
is sampled once by the owning coordinator into the durable command; replay does
not resample it. Entry versions are durable; managed groups also persist their Empty transition
time. Empty managed groups expire from entering Empty, standalone assigned groups
from last commit, and stable consumer groups expire only unsubscribed entries
from last commit. Pending commits and transitional group states are excluded.
Classification follows persisted protocol/group history; a negative-generation
commit into an Empty former managed group does not turn it into a standalone group.
If a supported custom protocol cannot safely reveal subscriptions, retain its
active offsets rather than guessing. A timer schedules bounded paginated scans;
the owner rechecks eligibility/version and commits tombstones before removal so
stale expiry cannot erase a newer or backward commit. Recovery reschedules from
stored broker times; clock rollback cannot accelerate expiry. Group-size limits,
cache and expiry work are bounded. Recovered offsets survive loss of
all listener tasks. Heartbeats do not require a durable write for every request;
they update bounded runtime liveness, while successful durable offset/assignment
responses wait for their own commitment. KAS-6 must include both unchanged Flink
negative-generation commits and managed Query API rebalance/restart tests.

## Minimal future distribution and tiering attachment points

Single-node leadership is real local authority, not a fake quorum. The same
partition engine has admission → ordered append → commit → visibility/reply.
Later replicas extend that commit policy with declared quorum/stable-copy rules;
they do not introduce a separate protocol-to-file path. Follower application
replays assigned offsets, producer IDs/epochs, timestamps and metadata commands.

The metadata authority's deterministic commands, expected revisions and committed
views become replicated-controller operations when consensus is selected. Its
local SQL apply state can remain a materialization or be replaced while preserving
the logical contract. A SQL transaction or BrokerIncarnation is not consensus or a
distributed controller term. No unused consensus trait, remote transport, election
algorithm or dummy remote route is added now.

Leadership acquisition must fence an old writer before serving a higher durable
Kafka epoch. Owner tokens only fence local tasks; they cannot fence another broker.
Future commit authorization must validate current leadership after awaited work
as part of the commit policy; an admission-time route check cannot protect against
authority loss during I/O. Local handoff instead keeps old ownership until all
accepted work is terminal, so a stale completion cannot mutate a new owner.
Replica catch-up transfers identity/version-bound state and epoch history,
verifies batches/checkpoints, reconciles divergent **uncommitted** tails under
KAS-4's rules and never discards an acknowledged committed prefix to appear ready.
Producer state and internal coordinator logs travel with their partition recovery
state. Group generations and coordinator leadership remain separate authorities.

Sealed segment IDs and future object keys contain cluster/topic/partition identity
and immutable segment generation. Tier publication requires a current fenced
partition-leadership authority, a versioned manifest and verified objects; local
eviction follows recoverable manifest commitment. Transfer upload/manifest ownership
through drain/fencing, and isolate old topic UUIDs from recreation. Physical remote
cleanup cannot delete new objects by topic-name prefix. No S3 upload path is added
to producer acknowledgements by this design.

To add replicas to an existing installation: preserve ClusterId, existing BrokerId
and TopicIds; durably register distinct new broker identities; bootstrap the new
controller from a validated catalog/revision snapshot under an explicit authority
handoff; copy/check existing partition and coordinator logs with offset/producer
state; catch up and establish durable replica membership before advertising RF>1
or a stronger commit policy. Fence the former local-only writer at handoff. Never
reformat, renumber offsets, clone broker identity or import Redpanda's directory.
The conversion must be tested for interrupted transfer, loss of the original node,
stale writers and resumed clients; this is an eventual procedure, not an implemented
online-conversion promise.

## Required validation and KAS-4/KAS-6 handoff

This ticket's evidence is source research, contract review and explicit recovery
case analysis. No model or mock run is called a crash/compatibility test.

| Implementation case | Required observable result |
| --- | --- |
| Crash after create intent / partial preparation / activation / lost success reply | Absent-or-complete visibility, same recorded UUID/intent, no acknowledged Active data reset |
| Delete interrupted before/after owner drain, coordinator cleanup or terminal tombstone; immediate name reuse | Old UUID remains fenced; fresh UUID/state; bounded old cleanup cannot touch replacement |
| Missing catalog, hot SQL journal, missing Active files, foreign identity, corrupt required record/version | Recover via documented authority or fail/offline explicitly; never healthy empty fallback |
| Two processes on the same root; changed shard count | Exclusive same-root lock; no simultaneous local owners or state remapping by worker count |
| Copied root used as another live broker | Unsupported operational practice; a local inode lock cannot detect a different-directory clone. Future controller registration/leadership fencing must reject conflicting identities; no registry is invented now |
| Pipelined multi-partition requests with one slow/erroring owner and slow reader | Per-destination order, independent outcomes, ordered wire responses and bounded frame/reply/task memory |
| Disconnect/timeout before and after admission; local reassignment with I/O pending | Explicit no-admission versus unknown committed outcome; charged buffers drain; exactly one mutable owner |
| Managed group join/sync/rebalance/leave/restart with lost replies | Real generation/member errors, durable completed assignments/offsets, bounded timers and recovered coordinator authority |
| Crash after issued generation before Sync; no rejoin; compacted terminal group record | No generation reuse or false Stable assignment; bounded Empty transition and a distinguishable retained generation floor |
| Assigned negative-generation commit versus active group; backward commit; invalid entries mixed with valid | Pinned validation/errors, eligible vector commits durably, current-incarnation OffsetFetch and missing sentinel |
| Topic recreation with old offsets/producer checkpoints and already-resolved delayed requests | No inherited state or segment identity; old UUID rejected; name-only external ambiguity remains documented |
| Later replica/manifest authority handoff | Stable identities/frontiers, epoch fencing, state transfer and safe old-object cleanup before stronger guarantees |

KAS-4 must settle native/internal batch formats, epoch-start records, sync ordering,
producer epoch/sequence recovery, log frontiers, internal group command replay and
durable receipts, segment identity/recovery and checkpoints. These are storage
design prerequisites, not implemented placeholders. KAS-6 must allocate numeric
count/byte/disk budgets for catalog commands/views, memberships, offsets, retained
tombstones, pending joins/fetches and reply ordering; bind schema/library/toolchain
versions; specify tested admin/config/error versions; and plan the cases above.
Unsupported features remain outside the advertised surface until those slices
are implemented and independently verified with real clients and injected failures.

## Independent review

Lifecycle, coordinator and routing reviewers independently examined the integrated
contract and re-reviewed revisions. No blocking findings remain. This is design
approval; all implementation qualifications in the preceding table still apply.

| Finding | Resolution |
| --- | --- |
| Finalizing deletion before coordinator recovery is impossible | Startup installs nonserving intent fences first, recovers/prepares roots and coordinator logs, then resolves lifecycle receipts before serving |
| Partial format could be mistaken for lost authority | Durable Bootstrapping identity/layout precedes partition preparation; recognized state resumes; unrecognized/empty database requires operator recovery |
| SQLite settings are not all persisted connection state | Set DELETE/EXTRA and query effective values on each owned connection; retain hot journals, fail closed on missing authority and resolve uncertain commits |
| SQL cannot atomically publish separate files | Durable lifecycle intents, exact identity-bound storage receipts and parent-sync obligations bridge the boundary |
| A local root lock cannot detect a different-directory clone | Same-root exclusion is a local guarantee; copied live roots are unsupported, with real future registration/leadership fencing required |
| Malformed framing could conflate per-partition Produce errors | Undecodable frames fail dispatch; validly decoded invalid batches get partition errors and valid siblings may proceed |
| acks=0 and Fetch cancellation could lose semantics/lifetimes | No response for successful acks=0, connection close on error; submitted read buffers/credits survive abandoned response interest until terminal I/O |
| Issued group generations could be reused or permanently stuck after crash | Durable issued floor, bounded recovery-rejoin deadline, distinguishable terminal Empty/Deleted floor and no wrap; completed assignment publication remains separately fenced |
| Deletion could miss offsets absent from runtime caches | All persisted coordinator buckets participate, including recovered uncached state, with durable old-incarnation exclusion and bounded cleanup |
| Offset callbacks/expiry/stable reads need distinct rules | Admitted commits apply journal order across rebalances; assignments revalidate generation; eligible-only pending keys honor RequireStable; expiry rechecks persisted group history and entry version |
| Old names/assignment blobs do not prove topic incarnation | UUID-scoped logs/state and internal request fencing, explicit name-only external ambiguity, rebalance/refresh without a universal stale-client claim |
| Old catalog versions could accumulate behind slow requests | Count/byte-account views/deltas, reserve publication capacity, release whole-view pins after compact binding resolution and bound fan-out |

Source research and pinned revisions are in [KAS-5 evidence](../evidence/kas-5/README.md).
Only documentation changed; no coordinator, SQL implementation, consensus transport
or second append engine was added. Document-link/whitespace verification passes;
no mock tests are presented as real broker or failure-model evidence.
