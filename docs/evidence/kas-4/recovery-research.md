# KAS-4: durable frontier and recovery research

Status: source research and design recommendation, 2026-10-04. No storage engine,
physical format, crash test or power-loss guarantee is implemented by this note.
Read with [ownership/metadata](../../design/ownership-metadata.md), whose identities,
bootstrap, coordinator recovery and lifecycle receipts are binding prerequisites.

## Recommendation

Use a small versioned storage envelope around unchanged native Kafka batches,
with a checksummed **group commit footer in the same segment**. Bound a group by
bytes, batch count and a maximum waiting interval; a single request can trigger a
group immediately. One owner serializes each partition's append/commit transitions.
Initially allow one synchronization group in flight per partition. Concurrent
partitions remain independent; sharing a bounded file worker does not make their
transactions atomic together.

The footer records the exact preceding group extent, segment identity, monotonic
group generation, previous committed boundary and next Kafka offset, and protects
the assigned batch headers as well as compressed bytes. Internal epoch-start and
checkpoint-reference operations use the same ordered commit path but do not
consume user Kafka offsets. Encoding constants and physical alignment require
implementation qualification; this is a logical contract, not a settled byte layout.

Await completion of every write in the captured group; append its footer; synchronize
the segment; then advance local durable/visible frontiers and complete eligible
responses. The sync is not issued ahead of incomplete writes. A valid footer found
after a crash can survive despite a lost sync result or lost response: recovery may
retain such a complete valid group. It must not conclude that the client received
success. This is an unknown outcome and drives ordinary retry/deduplication rules.

For the initial single-node durable policy, readable/acknowledgeable data is bounded
by the committed local durable prefix. Keep append end, local durable end, policy
commit end, visible high watermark and log start conceptually separate, using
next-offset/exclusive boundary notation consistently. They can coincide initially;
future replica commitment is a different authority, not a synonym for local sync.
A replicated policy must never treat a surviving local footer as proof of quorum
commitment. Transactional last-stable-offset remains a separate future frontier.

## Primary references inspected

Reference checkouts were read only. These modern development revisions are not
the Redpanda 24.3.7 binary tested for KAS-1/KAS-2, and their behavior is not a
Kascada compatibility claim. No reference code was copied.

* Kafka HEAD `bec089ce82688e6eec8ec57a8fb04f0aae058bc3`:
  [LogSegment.java](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java),
  `recover` (482–527), `flush` (628 onward): CRC-validate batches, rebuild indexes,
  producer/epoch state, and truncate the remainder on a caught invalid batch.
  [LogLoader.java](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/storage/src/main/java/org/apache/kafka/storage/internals/log/LogLoader.java),
  `recoverLog` (445 onward), can delete later unflushed segments after truncation.
  That behavior illustrates recovery machinery, not permission to erase Kascada's
  acknowledged prefix when corruption is detected.
* Kafka [LocalLog.java](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/storage/src/main/java/org/apache/kafka/storage/internals/log/LocalLog.java),
  `flush` (261–276), synchronizes new segment directory publication;
  [LogManager.java](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/storage/src/main/java/org/apache/kafka/storage/internals/log/LogManager.java),
  `checkpointRecoveryOffsetsInDir` (1043 onward), persists recovery points through
  its checkpoint writer. A periodic recovery checkpoint is not itself per-response
  proof of single-node stable storage.
* Kafka [DefaultRecordBatch.java](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/clients/src/main/java/org/apache/kafka/common/record/internal/DefaultRecordBatch.java),
  `computeChecksum` (409–410), starts Kafka CRC coverage at attributes. Base offset
  and partition leader epoch are outside that CRC; `setLastOffset` and
  `setPartitionLeaderEpoch` update them directly. Protect these assigned fields in
  Kascada storage framing without recompressing the records.
* Kafka [ProducerStateManager.java](https://github.com/apache/kafka/blob/bec089ce82688e6eec8ec57a8fb04f0aae058bc3/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateManager.java),
  `loadFromSnapshot` (294 onward), `readSnapshot` and `writeSnapshot` (623 onward):
  versioned CRC-protected producer snapshots, optional forced writes, and fallback
  after corrupt snapshots. Kascada may fallback only if retained logs/another valid
  checkpoint still reconstruct every required state; log retention changes that
  safety condition.
* Redpanda HEAD `3cfce474a872090e7c74d14181885f5838c54cf2`:
  [segment.cc](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/storage/segment.cc),
  `do_flush` (361–375), advances tracked offsets after appender flush;
  [segment_appender.cc](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/storage/segment_appender.cc),
  `flush`/`hard_flush` (776–839), coordinates outstanding writes and filesystem
  flushes; [log_replayer.cc](https://github.com/redpanda-data/redpanda/blob/3cfce474a872090e7c74d14181885f5838c54cf2/src/v/storage/log_replayer.cc),
  `checksumming_consumer`/`recover_in_thread`, rebuilds indexes and returns a
  validated prefix. Storage offset names in this implementation must not be
  mistaken for client-level Raft/quorum commitment.

## Why co-locate the footer?

| Choice | Cost and recovery consequences |
| --- | --- |
| Native batches, scan all valid bytes, no footer | Very small format, but cannot distinguish completed commit groups from speculative append or atomically bind non-batch recovery commands; still needs a coherent policy for unknown valid tails |
| Same-segment group footer | One ordered file synchronization per bounded group after file publication; recoverable atomic group boundary without a second hot durable authority; recommended |
| Separate authoritative commit journal/checkpoint | Data must synchronize before publishing the frontier, then the frontier must synchronize before success; a marker beyond available data is fatal, and missing/older marker fallback needs explicit rules |
| SQLite per append/sequence | Creates a cross-file transaction problem and a control-plane bottleneck; contradicts the catalog-only SQL boundary; reject |

A separate frontier file can be sound, but a checksummed two-slot update is not
magically atomic and falling back to an older valid slot after arbitrary corruption
can lose acknowledged data. If chosen instead, specify crash ordering, generations,
identity checks, incomplete-update recognition, preservation of prior publication
and garbage collection explicitly. Do not add it just to avoid scanning a bounded
active segment: rebuildable sparse indexes/checkpoints can accelerate scans.

## Filesystem barriers and the failure model

On qualified local Linux storage, `fdatasync` covers data and metadata needed to
retrieve it, including size changes. File synchronization does not publish the
containing directory entry; new files require a directory sync. A returned
write is not a durable completion, and synchronization can report deferred EIO
or ENOSPC. Propagate these failures and pause affected partition mutation rather
than acknowledge or blindly reuse an uncertain tail.
[Linux fsync/fdatasync manual](https://man7.org/linux/man-pages/man2/fsync.2.html).

Create/roll ordering: prepare identity-bound segment header and empty durable
structure; sync file and required directory ancestry; durably publish the segment
membership/creation receipt before acknowledging data that depends on it. Segment
discovery by filename is not an authoritative inventory: a missing acknowledged
last segment must be detectable. Existing catalog lifecycle receipts and an ordered
storage membership/roll record must define this chain. A durable predecessor seal
can name an intended successor; recovery may finish an explicitly empty prepared
successor, never recreate a missing segment containing acknowledged data.

For checkpoint replacement, write a distinct temporary file in the same directory,
sync its content, rename to an immutable generation-qualified final name, sync the
directory, then publish its authoritative reference through the ordered segment
commit path. Rename's atomic visibility is not by itself power-loss durability.
Do not replace/delete the current sole required checkpoint first.
[Linux rename manual](https://man7.org/linux/man-pages/man2/rename.2.html).

The guarantee assumes successful barriers remain effective, the filesystem/device
honors them, and later writes do not damage previously synchronized bytes. Sector
atomicity, append alignment, shared-page/sector rewriting and controller write
caches need qualification; do not infer safe power-loss behavior from process-kill
tests. SQLite's documented storage assumptions also illustrate why these assumptions
must be explicit, without making its rollback journal the partition log design.
[SQLite atomic commit assumptions](https://www.sqlite.org/atomiccommit.html).

## Recovery: incomplete suffix versus corruption

Recover under the root exclusion lock and catalog identity/fences. Scan bounded
frames forward, validating length before allocation, envelope/header protection,
Kafka CRC/structure, offsets/epochs, group chain and footer extent. Do not search
for a later magic number to skip damaged data. Rebuild indexes from authoritative
bytes; a missing/corrupt derived index is not permission to change the log prefix.

| Evidence | Required result |
| --- | --- |
| Valid complete group/footer with valid preceding bytes | Retain it; rebuild state through its exact boundary, including unknown-outcome records |
| Incomplete physical suffix in the one unsealed active segment, after the last valid footer, consistent with an interrupted append under the qualified crash model | Discard only that uncommitted suffix; synchronize truncation before reusing the append position |
| Complete frame/footer with bad checksum, invalid identity/order, or a footer referencing unreadable bytes | Explicit corruption/offline; no automatic fallback that silently shortens acknowledged history |
| Invalid/missing sealed segment, gap in required membership chain, or missing required checkpoint with unavailable replay history | Offline/failed readiness; never create empty replacement or import an orphan by name |
| Unknown file not named by any durable intent/membership | Quarantine; bounded operator-visible cleanup, no inferred authority |

An incomplete suffix is not universal proof that no success was ever returned:
arbitrary later media corruption can damage the last acknowledged footer to look
like a torn write. No single local CRC/marker scheme can solve that ambiguity.
Automatic tail repair is limited to the declared crash model; detected damage to
required data fails closed, and disk loss/post-sync corruption is not promised
recoverable on one copy. Evidence must distinguish interrupted unsynchronized
writes from injected corruption of synchronized groups. Do not classify all CRC
errors at EOF as harmless torn tails.

## Producer state, checkpoints and retention

Derive committed producer epoch/sequence, recent duplicate-batch metadata and
assigned offsets from the same committed native batches. Keep speculative admitted
state separate from committed state; a later request cannot bypass an unresolved
earlier sequence. No independent per-message state sync is needed when replay
reconstructs all relevant state. Checkpoints bind partition/segment identity,
codec version, exact replay-next offset/group generation and all state required
by the advertised retry window. Snapshot only committed state, not pending future
results. Supported retention/expiry and producer-history bounds must be explicit.

Before deleting history needed for reconstruction: freeze a bounded committed
state view; publish the complete checkpoint durably; commit its exact reference
and the new log-start/retention intent in surviving ordered storage; then retire
old segments after reader/owner leases drain. Retention must preserve the only
copy of producer fencing/duplicate state, epoch history, recovery inventory and
next-offset authority. Old indexes are disposable; these states are not. The
checkpoint and surviving log jointly define recovery, not the earliest remaining
filename. Kafka offsets never restart at zero after prefix deletion.

For internal coordinator partitions, a producer-only checkpoint is insufficient:
retained group generation floors, terminal states and offsets must remain
reconstructable through the same engine's versioned checkpoint/compaction contract.
Until a sound internal-log compaction/checkpoint exists, retain required records
within a declared disk bound and backpressure at the limit. A finite experiment
is not permission for unbounded production history or for dropping coordinator
authority. Tiering later adds validated remote publication as a prerequisite to
local eviction; it does not change ordinary acknowledgement to an S3 object write.

## Required implementation evidence

Inject failures at each append/footer/sync/publication/reply boundary, including
short writes and failed synchronization; independently read acknowledged batches,
assigned offsets and producer retry state after recovery. Test complete CRC
corruption in an earlier committed group and the last committed group separately
from a physically incomplete uncommitted suffix. Test missing active/sealed files,
wrong UUID, corrupt derived index, valid unknown-outcome group, interrupted roll,
snapshot publication and retention before/after authoritative reference. Prove
all I/O jobs, group waiters, snapshot views, recovery allocations and file/reader
leases obey count/byte/disk bounds and drain before ownership transfer/shutdown.
Power-cut/emulated storage fault qualification is separate from process restart.
