# KAS-12: v1 storage codec implementation boundary

This slice freezes the reviewed KAS-4 envelopes and closes the typed field
registries in [coordinator-codec-registry.md](coordinator-codec-registry.md).
It does not activate a writer, recovery engine, coordinator or Kafka handler.
Partition ownership, admitted state, journal order and durable publication remain
the responsibility of the subsequent storage owner. A decoded checksum is not an
acknowledgement or proof that a file reached stable storage.

Fixed envelopes use little-endian integers and raw nonzero identity UUIDs.
Native Kafka batches retain Kafka's big-endian layout and compressed bytes.
Typed readers borrow input; writers use caller-owned, already charged buffers.
Declared lengths and counts are checked before iteration or allocation. Unknown
required versions/fields and nonzero reserved bytes fail closed. Unknown optional
fields can be skipped within the envelope's existing byte budget.

Initial segment generation is1; the initial checkpoint consumes generation2,
leaving generation high-water2. This is a shared never-reused allocator, not two
independent counters. The empty checkpoint references the real initial segment,
group sequence0 and byte position160, with L=C=0 and empty epoch/producer state.
The first frame ordinal is0; seals consume ordinals. Ordinals restart per segment;
partition group sequence begins at1 and continues across rolls. Every segment's
first previous-seal position is160. Epoch history starts only with a committed
EpochStart. These anchors avoid invented records or fabricated visibility.

Checkpoint epoch history is the **lookup projection**, following the reviewed
KAS-6 rule in [mvp-design-review.md](mvp-design-review.md): remove older entries
whose start is at or beyond a new epoch's start, retain the L anchor and later
distinct starts. Repeated empty EpochStart groups at the same C are valid in the
journal; the checkpoint projection keeps the latest such epoch. The authority's
current epoch remains independently durable. The codec rejects noncanonical
repeated starts rather than silently rewriting input or discarding history.

Large CRC, SHA256, decompression, record validation and state scans execute in
bounded steps on immutable inputs. The existing globally bounded CPU worker owns
accepted work and scratch; results return through its supervised receipt and are
checked against the owner token before application. No mutable partition callback
crosses that boundary. One step processes at most 64 KiB and 256 records/items under
the default profile; allocation is charged before queue admission. Cancellation
cannot release retained input/scratch before accepted work becomes terminal.

Header planning is a trusted-caller primitive: its opaque summary and immutable
source must come from the same validation. Header equality and CRC rechecking
detect accidental substitution; they do not authenticate a different payload.
Before L2 activates append, the owner must retain the exact validated source
lease and range in an opaque publication capability, or validate the candidate
again. A copied summary alone never authorizes an append or durable ACK.

Use established checksum/hash implementations: RustCrypto sha2=0.11.0,
crc32c=0.6.8 and xxhash-rust=0.8.18, pinned in Cargo.lock. Incremental hashing avoids
a hidden full-payload scan on a shard. The snapshot authority digest selects the complete file, including its header;
the general digest primitive hashes exactly the selected input range.
its authority still requires matching identity, typed schema and the catalog
reference. CRC32C detects corruption and does not authenticate data. Independent
test decoding uses Python's separate bitwise Castagnoli implementation and
hashlib; production does not use the test oracle.

The registry separates generation floors from completed group state and keeps
bounded expired-offset version tombstones. Bucket-wide topic fences have typed
TopicId keys, avoiding collision with valid empty GroupIds. Outstanding uncertain
operations pin their exact journal/receipt evidence within existing intent and
byte limits until resolved. A last-operation UUID is not an unlimited historical
result index. Ordinary Kafka retries do not carry those internal UUIDs.

The 256 KiB group-commit limit is a collection trigger; a complete admitted larger
batch flushes intact. It is not a coordinator metadata ceiling. Internal commands
fit the 1 MiB native batch ceiling including Kafka overhead. Snapshot work shares the 32 MiB Checkpoint pool. The default profile explicitly
sets two staging jobs and a 16 MiB staging limit per job; these are configurable,
subject to aggregate validation. Hash/typed-validation admission uses the configured
staging limit, separately from the 16 MiB native expansion limit, and includes
actual retained input, scratch, validator stack and terminal charges. A configured
20 MiB staging limit with one job permits the 17 MiB hash regression fixture.
Actual charged plans and registry-derived worst cases must be reconciled again
before activating each writer.

Independent literal fixtures precede the corresponding writer qualification.
Java and librdkafka generate native none/LZ4 batches independently of our codec.
CRC-valid malformed structures, truncations, modular sequence wrap, reserved
fields, exact command/snapshot replay and conditional persistence crash states
are separate acceptance checks. The persistence model states its successful-sync
assumptions explicitly; it is not filesystem or physical power-loss evidence.
