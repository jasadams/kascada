# KAS-6 storage, catalog and runtime integration review

Reviewed 2026-10-04 against the completed KAS-1–KAS-5 design/evaluation documents.
This is an implementation-readiness review, not implementation, compatibility,
performance or power-loss acceptance evidence.

## Conclusion

No unresolved contradiction was found between the revised
[log contract](../../design/log-durability.md),
[ownership/catalog contract](../../design/ownership-metadata.md) and
[runtime decision](../../design/runtime-io.md). Their boundaries support clean
implementation slices. Plan approval must retain the concrete prerequisite gates
below; a dependency-ordered ticket list alone does not qualify a database schema,
byte format, complete broker resource envelope or device persistence behavior.

The control-plane catalog commits identity/lifecycle/allocator authority; the
partition engine commits native batches and producer/coordinator state. SQL does
not atomically transact with log files. Durable Preparing/delete/roll intents,
identity-bound receipts and recovered coordinator barriers bridge those authorities.
Embedded SQL introduces no external deployment service and no SQL event hot path.

The reference evidence is appropriately narrower than the proposed product:
KAS-1 pins actual clients/APIs; KAS-2 supplies contended baseline observations and
proposed budgets, with full application restart still failed; KAS-3 qualifies a
bounded experiment and explicit drivers; KAS-4/5 specify contracts. None supplies
an implemented Kascada broker or waives later acceptance.

## Prerequisites to make concrete

| Before | Required prerequisite and acceptance evidence |
| --- | --- |
| Execution foundation | Pin Compio 0.19.2, Linux toolchain and lockfile; compile both io-uring and polling; verify actual driver on every shard before admission; bound helper submissions, CPU work, waiters and owned buffers. Qualify actual read/write/sync/metadata operations under normal and adjusted syscall policy, not only ring creation. |
| Catalog activation | Pin embedded SQLite binding/library version and physical schema. Explicit keys/checks encode stable identity, numeric IDs, lifecycle operations, expected revisions and mandatory schema/application markers. Set DELETE/EXTRA then query delete/3 on every connection. Bound cache, command/result sizes, busy timeout, worker queue and catalog publication views. |
| First v1 disk writer | Freeze exact frame/header/snapshot/command field registries and numeric limits in independent golden fixtures, including reserved bytes, counter initialization/exhaustion, UUIDs, integer endian/sign, SHA coverage and CRC coverage. An implementation cannot invent a different codec under the same required version. |
| Durable create/bootstrap | Qualify same-root exclusion, explicit empty-root format, committed Bootstrapping identity/internal definitions before files, directory publication, recognized partial preparation and missing-Active fail-closed behavior. Empty/unrecognized catalog remains operator recovery, not automatic reformat. |
| First advertised durable Produce/Fetch | Real owner path performs validation → admission → append/seal → sync → committed application → visibility. Derive offsets/state from the exact durable prefix; independently verify real native none/LZ4 batches and allowed assigned header changes. No success or advertised API before its full selected semantics work. |
| Idempotent producers | Pin InitProducerId/epoch/sequence/error cases and five-range retry fixtures with Java/librdkafka. Implement ProducerActivity/Expire codec and deterministic replay, expiry fencing, committed/speculative separation, pending duplicates and allocator crash behavior. Checkpoints retain full supported retry state. |
| Managed groups/offset APIs | Pin complete coordinator command/snapshot registries and atomic eligible-vector replay. Test generation floors, assigned negative-generation commits, late valid commits, topic UUID fences and recovery before discovery availability. An in-memory group coordinator is not a staging implementation of a supported durable API. |
| Retention/deletion | Publish a complete checkpoint and canonical reference/exclusion before unlink; retain its pinned source anchor; drain reader/owner/coordinator leases. Verify interrupted roll/checkpoint/delete/recreate without resetting offsets or inheriting old UUID state. |

Physical catalog schema/migration policy can be implemented in the catalog slice,
but must be reviewed before that slice writes durable authority. Similarly,
coordinator field registries can precede their implementation branch; they cannot
remain a TODO on an advertised recovery path. Numeric admission/space budgets
must exist before allocation paths, not be reverse-engineered from a demo's RSS.

## Sensible implementation order

1. Establish pinned workspace dependencies, deterministic codecs/independent golden
   oracles, configuration validation and aggregate count/byte/disk budgets. Build
   real shard supervision/admission/drain with explicit Compio modes; do not import
   the diagnostic probe's synthetic protocol, gates or global tracing mutexes.
2. In parallel where useful, qualify the catalog's owned bounded worker and physical
   schema, and the storage codec/I/O/barrier adapters. Both branches have explicit
   failure/uncertainty tests and join at identity-bound bootstrap/storage receipts.
3. Integrate authoritative identity bootstrap, partition preparation, canonical
   state/inventory, initial immutable checkpoints and internal coordinator buckets.
   Startup remains nonserving until required recovery/epoch barriers are complete.
4. Implement the smallest honest real Kafka vertical slice through those same
   owners: supported non-idempotent Produce and Fetch/native log recovery, with
   listener-correct metadata and truthful ApiVersions. Limited client/API coverage
   is a published intermediate milestone, not unchanged Arcstream acceptance.
5. Extend the existing path with durable producer allocation/sequence handling,
   then complete durable coordinator/group/offset semantics and required fetch
   sessions/admin APIs. Their handlers cannot create a second append path. Implement
   lifecycle/retention only when its full recovery state and fencing are available.
6. Run pinned unchanged application lifecycle, failure/load/recovery qualification
   and matched performance comparison. Record failures; extend scope only after
   the corresponding gates pass. Tiering/replication remain later stages.

Within steps, prerequisites may move earlier for code reuse or testing. Narrowing
the advertised feature set is acceptable; weakening the contract is not. Initial
empty snapshots/buckets are legitimate when no supported operations have yet
created state, but fabricated successful group/allocator/recovery APIs are not.

## Integration cases that must not disappear between tickets

* Kafka ingress has no synthetic partition ID in its tiny header. Reserve bounded
  connection/frame capacity before whole-frame allocation; only after decoding
  destinations reserve per-partition before global execution credits. Charge
  retained shared frames, validation expansion, copies and replies separately.
  Preserve pipelined per-destination dispatch and ordered responses, including
  acks=0 positions, slow readers and partial-frame deadlines.
* Catalog publication reserves bounded capacity before commit. An uncertain SQL
  or canonical-state publication fences affected mutation until recovery resolves
  operation IDs/actual authority. Timeout cannot abandon worker-owned SQL or file
  jobs; root lock/owner transfer waits for terminal jobs and leases.
* Boot order is catalog/identities/intents → prepare/recover exact storage/internal
  roots → replay coordinator logs → finalize lifecycle/epoch barriers → Serving.
  The metadata actor cannot finish delete using invented coordinator receipts or
  recreate missing inventory-Active files. Roll Preparing is an exact durable
  storage intent distinct from catalog Active corruption.
* Checkpoint and segment generations share burned allocation high-water, but their
  immutable identities and source-anchor roles differ. Referenced checkpoints hash
  the whole file. Retained bytes before the anchor are validated structurally,
  not replayed against newer producer state. Keep the source pinned until its
  durable replacement exists, even if logical L reaches C.
* Native/group CRC, snapshot SHA/serialization, decompression and coordinator-vector
  application are bounded CPU work. Yielding must not expose partial authoritative
  publication; stage a bounded delta or immutable view, then publish atomically.

## Readiness versus later proof

Architecture readiness permits implementing the reviewed single-owner path and
qualification harnesses. It does not establish that 135 serial records/s, 500 ms
p99, ten-minute bounded load, stable full Arcstream restart, or the complete broker
memory envelope are achievable. The operating envelope explicitly treats those
as proposed gates; revisit infeasible gates with evidence and independent review,
never skip stable-storage barriers or change pinned application settings.

Process-kill recovery proves less than power-loss survival. Interrupted append
tests follow the declared protected-prefix persistence model; complete CRC damage
is fail-closed, not universally a harmless torn tail. Qualify actual filesystems,
devices, namespace sync and subsequent partial-sector writes before an unconditional
stable-storage claim. One-copy disk loss/bit-rot repair, hostile stalled I/O shutdown,
general Kafka ecosystem compatibility, transaction support, tiering and consensus
are not provided by these completed planning tickets.

KAS-6 should approve concrete dependencies and proof gates, with unresolved product
performance/application-recovery questions retained as named acceptance blockers.
It must not describe planning completion as release readiness.
