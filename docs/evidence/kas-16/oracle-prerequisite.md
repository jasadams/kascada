# KAS-16 independent native journal oracle prerequisite

This prerequisite supplies byte and reducer expectations before the Rust append
writer activates. It does not establish successful sync, process/power-loss
recovery, catalog authority, Kafka ACKs or broker compatibility.

Reviewed implementation:

- `tools/storage_oracle.py`: `3de709ad4f57741e1a3eb2b74980fba899032ca1dbe07236b4a1192e81b0697d`
- `tools/test_native_storage_oracle.py`: `895cbe344ff5f677275b7f11a12b22285bfdf1c9e20f9ef2ad1894bb196bbcae`

The existing envelope-only frame/stream and twenty-three literal tests retain
their original scope. Native decoding is an explicit separate entry point;
neither a native CRC nor the old stream decoder supplies record qualification.

## Source and literal provenance

Inputs are existing actual Java Kafka 3.4.0 and librdkafka 2.12.1 none/LZ4 client
vectors. The pinned Kafka source is commit
`2e1947d240607d53f071f61c875cfffc3fec47fe`; librdkafka comes from the cached
rdkafka-sys 4.10.0+2.12.1 reference source. Generation commands, independent
serializer hashes and artifact versions are recorded in
`tools/codec-fixtures/vectors/generation-provenance.json`, SHA256
`bfda0d62cded19c0355270e8e75a30143fc98110834bfc0d8f1552af181b15a4`.

Separate Java Decode.java evidence records original body interpretation in
`tools/codec-fixtures/vectors/java-decoder-evidence.json`, SHA256
`54b1b03481263214f9222658c3183724cab0d49f467b85a27975b8833a90383a`.
The Python oracle binds the exact source SHA, independent decoded count/header/
actual maximum timestamp, and preserved body bytes. It does not decode records,
validate Kafka varints or decompress LZ4 itself. These reference JSON files are
test evidence, not authenticated authority or durable receipts.

Two new literal journals independently wrap those pre-existing Java batches in
the normative storage envelopes. They precede the KAS-16 Rust append writer:

| Literal | Binary bytes | Binary SHA256 |
| --- | ---: | --- |
| `native-activity-java-none.hex` | 2592 | `8120575498046f9bcf722853da85c914187ddc391b43fabadde5aa09df1ae81d` |
| `native-activity-java-lz4.hex` | 577 | `172b2dee9bd8649d311e186a5e782cedd17cdc47472f16cb835a6a0237d0daa3` |

Both contain EpochStart ordinal0, NativeBatch ordinal1, ProducerActivity ordinal2
and CommitSeal ordinal3. They assign leader epoch7, offsets0..2, PID42/epoch2,
sequences2147483646..0 across modulo2^31, activity revision1, broker time100,
and committed C3. The bodies and nonassignment fields remain exact client bytes.
`tests/fixtures/storage-v1/native-activity-provenance.json` records fixed scalar
construction, source hashes and expected anchors. Synthetic envelope construction
is not a claim that a reference broker produced Kascada frames.

## Checks and bounds

Native headers have exactly one magic2 batch, signed big-endian lengths/scalars,
CRC32C, supported nontransactional CreateTime none/LZ4 attributes, canonical
count/last-offset delta and producer sentinel/identity triples. Stored offsets and
leader epoch must be assigned and the exclusive frontier representable. Assignment
permits only base offset, leader epoch, maximum timestamp and dependent CRC;
all other fields and native body bytes are compared exactly with the source.

Fresh-segment replay checks frame ordinals/CRC, epoch/frontier assignment,
immediate matching activity, missing/extra/mismatched companions, seal sequence/
positions/count/frontiers/epoch and rolling CRC. Only a complete valid seal
publishes staged producer, epoch, time and C updates. Incomplete/unsealed tails
retain the prior committed prefix. A complete malformed record or invalid seal
fails closed rather than becoming a guessed incomplete tail.

The independent producer model preserves exactly the newest five retry ranges
with modular2^31 sequences; exact retained sequence duplicates return original
offset/timestamp receipts without refreshing activity, even for valid changed
payloads. A duplicate cannot appear as another native journal append. Lower epochs,
incorrect higher-epoch initialization, offset/time regressions and revision
exhaustion refuse. Known epoch advancement increments the existing PID activity
revision; genuinely absent or expired state starts at1. Expiry checks the encoded
expected epoch/last offset/revision and broker-time watermark. Full fixed-five
input state validation precedes duplicate lookup.

Explicit oracle ceilings are 32 MiB journal input, 1 MiB native frame/source,
65,536 records per native batch, 4096 frames per group, 4096 reference entries,
4096 retained producers and 4096 projected epoch entries. Bounds precede native
CRC/body scans. CLI reference JSON is bounded to32 MiB and source components are
checked before loading. Python allocation and full scans are finite test-oracle
work, not the bounded cooperative Rust CPU/owner execution contract.

## Verification and remaining gates

Independently reran the CLI against both literal journals with the pinned source
directory and separate Java evidence:

```sh
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/native-activity-java-none.hex --kind native_stream --native-evidence tools/codec-fixtures/vectors/java-decoder-evidence.json --native-source-dir tools/codec-fixtures/vectors
python3 tools/storage_oracle.py decode tests/fixtures/storage-v1/native-activity-java-lz4.hex --kind native_stream --native-evidence tools/codec-fixtures/vectors/java-decoder-evidence.json --native-source-dir tools/codec-fixtures/vectors
```

Both returned one sealed group, C3, epoch7, next sequence1, revision1, time100,
and no tail truncation. Tests passed: eighteen native oracle tests, twenty-three
existing storage tests, and twenty-five publication oracle tests; py_compile
passed. Coverage includes every byte truncation of the LZ4 journal, prior sealed
prefix retention, repaired-CRC malformed headers/bodies/activity/seals, genuine
nonidempotent librdkafka batches, five-range eviction/wrap, duplicate exclusion,
atomic reducer refusal and versioned expiry.

The actual new Rust writer outputs still require separate Java record decoding
and preserved-record comparison. This prerequisite does not replace that gate.
After the initial barrier, EpochStart must strictly advance the epoch even at
unchanged C; projection pruning cannot make an equal-epoch repeat legal. The
negative same-C and same-group regressions passed.

Rolled segments/prior checkpoint resume, coordinator-native classification,
multiple producer histories from additional independently generated source
vectors, actual write/fsync fault qualification, process/power-loss tests and
client acknowledgements remain later integration work. The oracle prerequisite changes no Rust source.
