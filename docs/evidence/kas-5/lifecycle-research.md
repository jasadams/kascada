# KAS-5 lifecycle and identity research

Design evidence, 2026-10-03; no implementation or storage-format compatibility
claim. This note proposes lifecycle contracts for the initial single-node broker.
KAS-4 must supply the actual log/producer-state recovery format and durable
partition preparation proof. Kafka and Redpanda reference checkouts were read
only; no code was copied.

## Reference observations

Reference revisions differ from the v24.3.7 executable measured in KAS-2:

- Kafka checkout `bec089ce82688e6eec8ec57a8fb04f0aae058bc3`:
  [MetaProperties](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/server-common/src/main/java/org/apache/kafka/metadata/properties/MetaProperties.java)
  stores version, cluster ID, numeric node ID and optional directory UUID.
  [MetaPropertiesEnsemble](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/server-common/src/main/java/org/apache/kafka/metadata/properties/MetaPropertiesEnsemble.java)
  verifies identity consistency and rejects duplicate directory UUIDs.
  [LogManager](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/storage/src/main/java/org/apache/kafka/storage/internals/log/LogManager.java)
  locks log directories and documents the danger of old replicas surviving topic
  recreation. A name/path alone is insufficient evidence of current identity.
- Kafka's
  [ReplicationControlManager](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java)
  records topic UUIDs; replay rejects a second topic with the same name unless
  removal intervened. RemoveTopicRecord addresses the UUID, not just the name.
  The current
  [OffsetMetadataManager](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java)
  rejects mismatched topic identities when fetching offsets and limits deletion
  tombstones to the deleted topic identity or legacy identity-less offsets.
  These current-source capabilities are not claims about pinned older client APIs.
- Redpanda checkout `3cfce474a872090e7c74d14181885f5838c54cf2`:
  [members_manager](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/cluster/members_manager.cc)
  distinguishes node UUID and numeric node ID;
  [topic_table](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/cluster/topic_table.cc)
  associates topic lifecycle/remote deletion markers with initial revisions;
  [controller_backend](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/cluster/controller_backend.cc)
  uses authoritative topic revision snapshots to identify obsolete local files.
  Reconciliation follows authority, not arbitrary directories discovered on disk.

## Recommended identity model

Persist a cluster UUID, broker UUID, numeric Kafka broker ID, data-directory UUID,
metadata schema version and monotonically increasing committed catalog revision.
Cluster UUID is stable across restarts and future replica additions. Broker UUID
identifies one storage-bearing broker incarnation; the numeric ID is its Kafka
routing address identity, not a UUID replacement. Initially one broker may have
ID 0. A configured ID/cluster mismatch on restart is an error, not permission to
rewrite identity. Advertised endpoints can change independently through validated
configuration. Shard IDs are local placement, never persisted as broker identity.

A topic creation receives a new random UUID. Stable partition identity is
`(cluster UUID, topic UUID, partition index)`; another partition UUID adds no
necessary invariant initially. Topic name is a replaceable lookup alias. Storage
paths, producer sequence state, committed group offsets and future remote object
keys use the topic UUID. Logical command IDs and resulting UUIDs are chosen at
the metadata authority once, before durable commit; future replication replays
them rather than independently allocating identities.

A fresh nonempty data directory cannot be interpreted as an unformatted broker.
Use an explicit bootstrap operation under the data-directory lock; persist a
bootstrap intent before preparing identity/catalog files. Restart may resume only
a recognized bootstrap intent with matching identities. Losing the authoritative
identity/catalog does not generate a replacement UUID or authorize directory
scanning to rebuild authority. Copying a broker directory preserves its identity;
it is not a supported way to create a second live broker.

## Minimal durable catalog choice

After evaluating the integrated catalog/identity allocator responsibilities,
recommend embedded SQLite for **control-plane catalog only**, with one connection
owned by one bounded persistent worker and one metadata authority actor. Publish
immutable in-memory catalog views after successful durable transactions; protocol
and partition hot paths do not query SQL. Catalog transactions include bootstrap
identity, current aliases, topic UUID/state/configuration, partition set, logical
operation IDs, deletion tombstones and producer-ID allocator reservations.

The simpler atomic snapshot remains a reasonable low-churn alternative, but
SQLite supplies tested multi-row transaction/recovery machinery without designing
a custom metadata WAL, JSON canonical checksum codec or checkpoint protocol.
Do not put high-rate group offsets, producer sequences or Kafka data in this
catalog: their owner-specific durable commit/recovery contracts belong to the
shared KAS-4 engine and coordinator design. Bound catalog size, worker jobs and
pending lifecycle operations; a serialized SQL writer is not a global partition
lock when it is absent from the partition data path.

For the initial local-filesystem profile, select rollback `journal_mode=DELETE`
and `synchronous=EXTRA` and query back the actual values (`delete`, `3`) on opening
the connection. SQLite documents EXTRA's directory synchronization when deleting
the commit journal; unknown PRAGMAs can be ignored, and a failed mode change can
return the old mode. Settings must therefore be verified, not merely issued.
See [synchronous](https://sqlite.org/pragma.html#pragma_synchronous) and
[journal_mode](https://sqlite.org/pragma.html#pragma_journal_mode).

Keep application/schema version, mandatory identities and monotonic catalog
revision as validated data; exact SQL schema/codec/library pinning are subsequent
implementation choices. On existing storage, open an existing database without
implicit creation. Missing schema/identity or incompatible version fails closed.
Bootstrap must remain explicit and distinguish an interrupted initialization from
a lost existing database. A durable producer-ID range reservation may be burned
after a crash but must never be issued twice; exhaustion fails rather than wraps.
Commit outcome uncertainty, client timeout or disconnect cannot discard a running
SQL job or assume rollback. Stop mutation/publication on uncertain storage errors
and recover before continuing. Bound busy waits, cache/database growth and worker
admission; transaction/schema/GC work must not block the shard executor.

Alternatives:

| Choice | Tradeoff |
| --- | --- |
| One atomic catalog snapshot | Simplest low-churn catalog candidate; whole-image write, checksum/version and filesystem publication/recovery still need implementation |
| Embedded SQLite (recommended) | Existing transaction/recovery machinery; still needs external-file lifecycle intents, bounded offload, schema/version validation and verified synchronization |
| Custom append journal plus snapshots | Efficient high-rate metadata and potential future replicated operation log, but introduces torn-record replay, compaction/checkpoint and commit-frontier machinery before needed |
| Separate mutable per-topic JSON files | Easy inspection, but no atomic authoritative name/UUID/partition/tombstone update; requires an additional transaction authority, so not recommended |

SQLite is the recommended local catalog implementation, not an external service
requirement. Its [atomic-commit](https://sqlite.org/atomiccommit.html) and
[WAL](https://sqlite.org/wal.html) documentation explains its own transactions;
these do not make a SQLite transaction atomic with separately appended Kafka files.
Future controller replication attaches to logical lifecycle commands and committed
revisions, not local SQL statements or database pages. Do not implement pretend
consensus to preserve that boundary.

## Filesystem publication and startup

SQLite owns its database and rollback journal: do not manually rename the open
database, discard a hot journal or use the following alternative snapshot recipe
as its transaction mechanism. SQLite commit handles its own database files;
external partition preparation/GC still requires file/directory barriers.

For the atomic snapshot alternative on supported local Linux filesystems, write a same-directory temporary snapshot,
synchronize its complete contents, atomically rename it over the authoritative
catalog, then synchronize the containing directory. File `fsync` alone does not
persist the directory entry; rename atomicity alone is not a crash-durability
barrier. Directory creation/removal and cross-directory moves require appropriate
parent-directory synchronization. Preserve old published state until the new
publication is fully complete. These are filesystem obligations from
[fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html) and
[rename(2)](https://man7.org/linux/man-pages/man2/rename.2.html), assuming the
filesystem/device honors synchronization.

For either catalog implementation, a synchronization error yields an uncertain outcome. Stop metadata mutations and
withhold success; recover the authoritative image before continuing. If the new
image is visible after an uncertain rename/directory-sync boundary, recovery must
validate/re-establish its durability before serving it. Never silently fall back
to an older snapshot and resurrect a deleted topic. Likewise a missing/corrupt
catalog is fail-closed, not automatically repaired from a stale backup. Temporary
images do not become committed merely because they have a larger revision.

Acquire and retain a nonblocking exclusive lock on a fixed lock-file inode before
bootstrap, identity reads or recovery. Keep that lock file stable while processes
may contend: unlink/recreate could let two processes lock different inodes.
[flock(2)](https://man7.org/linux/man-pages/man2/flock.2.html) is advisory, scoped
to open file descriptions, and releases when the last relevant descriptor closes;
it is not distributed fencing. Local filesystems with reliable locks/sync are
the initial scope. Reject unsupported shared/network-filesystem assumptions.

Startup lets SQLite recover its own journal first, then validates the committed
logical catalog and all referenced partition identity
markers, recovers owners through KAS-4 and completes recognized lifecycle work
before publishing readiness. Directory traversal cannot make orphan data active.

## Concrete lifecycle transitions

### Create: absent → preparing → active

1. Authority validates name/configuration and reserves a new UUID/operation ID;
   durable `preparing` catalog state reserves the alias but is not client-visible.
   Repeating that internal operation ID cannot allocate a second incarnation.
2. Owners prepare empty partition storage with identity/version markers and
   synchronize required files/directories through the storage interface. They
   return a durable preparation receipt bound to the exact topic/partition IDs.
   The metadata actor never appends log files itself.
3. After all receipts and owner readiness, commit the atomic `active` catalog
   transition, publish routes/metadata at that revision, then return success.
   Partial preparation is never advertised as a complete topic. A crash after
   commit but before the reply is an uncertain client outcome, not failed create.

Recovery of `preparing` resumes the same identities or commits an explicit abort;
cleanup of prepared files follows that abort. Recovery of `active` validates and
opens the committed identities. A missing required active partition/marker is
corruption/unavailability, not authorization to replace it with an empty log.

### Delete: active → deleting → deleted tombstone → GC complete

1. Commit `deleting` for the exact UUID and a lifecycle/fencing revision. Stop
   new admission for that incarnation and remove it from normal discovery.
   Previously captured routes carry UUID and revision and cannot bind to a new
   incarnation of the same name.
2. Fence every owner and drain previously admitted operations and completion
   buffers under a defined deadline. Started durable work may finish; queued
   work may receive an explicit deletion error. No old owner can append after
   it reports fenced/drained. A stuck I/O operation leaves deletion incomplete;
   a timeout must not fabricate a fence acknowledgement or release its lease.
3. Commit a terminal deletion tombstone containing the old UUID and cleanup
   obligations, remove the alias, publish the revision and return delete success.
   Logical deletion can complete before physical GC, provided those obligations
   survive restart and prohibit reopening old state.
4. Bounded GC unlinks only resources belonging to that UUID after owner/file/read
   references drain, synchronizes affected directories and durably marks progress.
   Future remote deletion additionally needs identity-qualified manifests and
   publication/reader fencing. GC of old topic A must never follow the current
   name alias into recreated topic B.

Retain tombstones until referenced files, producer/offset records, asynchronous
commands and future replica/tier obligations are known complete. Age alone is
not a safety proof. After all known obligations are retired, completed tombstones may be compacted
out of the bounded catalog. Unknown files still remain quarantined rather than
adopted: safety must not depend on an unlimited permanent retired-UUID list.

### Recreate

Permit name reuse after terminal logical deletion, not while `deleting` still
owns the alias. Recreate follows the complete create path with a fresh UUID,
empty partition state and fresh offsets. Old files may remain queued for GC in
UUID-qualified paths. New producer sequence state must not load old snapshots;
group offsets from the old UUID must not be fetched for the new UUID. Groups
need not be deleted wholesale: retire assignments/offset keys for the removed
identity and coordinate the required rebalance/generation change.

## Limits of wire-level fencing

The pinned Produce v7 and OffsetCommit v8 address topic names, not incarnation
UUIDs. A request already resolved before deletion can be fenced by its captured
UUID/revision. A newly decoded name-only request after recreation may be
indistinguishable from valid work for the new topic. Generation `-1` explicitly
assigned offset commits especially cannot be fenced by a nonexistent managed
group generation. Producer IDs can also remain valid for other topics.

Therefore guarantee **no inherited state and no stale internal operation applied
to a new incarnation**, not universal rejection of every old external client.
Resolve a name once per operation, attach the UUID to durable offset/producer
state, check owner/generation fencing at commit and document metadata-refresh/
reinitialization expectations. Do not silently strengthen legacy Kafka APIs with
application-specific rules or claim they transmit identities they do not carry.

## Recovery decisions and necessary evidence

| Recovered condition | Required action |
| --- | --- |
| Valid active catalog entry and matching durable storage | Recover KAS-4 prefix/state; open only when ready |
| Active entry with missing/mismatched identity or corrupt required storage | Fail partition/readiness explicitly; preserve evidence, never create empty replacement |
| Preparing entry with some prepared files | Resume same IDs or commit explicit abort, then bounded cleanup |
| Deleting entry | Keep fenced; resume drain/reconciliation before terminal deletion |
| Deleted UUID with remaining local files | Keep invisible; resume identity-scoped GC |
| Unreferenced files without recognized pending operation/tombstone | Quarantine/report; do not adopt or delete merely because a name looks familiar |
| SQLite hot journal / interrupted SQL transaction | Let SQLite recover; never discard it as an arbitrary orphan |
| Alternative snapshot temporary image | Ignore as uncommitted; remove only under exclusive lock with no recovery obligation |
| Missing/corrupt authority, identity conflict or unsupported version | Fail closed and require documented repair/restore; do not regenerate authority |

Required implementation tests include second-process lock exclusion; crashes at
each prepare/publication/delete/GC boundary; directory-sync failures and uncertain
responses; interrupted multi-partition creates; delete with admitted writes and
outstanding I/O; same-name recreation with old producer snapshots, late internal
offset commits and lingering file handles; missing active files; unknown orphans;
unsupported versions; and cleanup after crash without resurrecting old state.
These are prerequisites, not tests already executed by this research note.
