# Independent native Kafka fixtures (KAS-12)

These tools exercise native batch serialization and decoding only. They do not
establish a working Kascada broker, producer retry semantics, log recovery or
stable-storage acknowledgements. No Arcstream application/client settings or
reference checkout is changed.

`Generate.java` uses Kafka **3.4.0** `MemoryRecords.builder` to generate none/LZ4
magic-2 batches with null/empty keys and values, duplicate/null/empty headers,
out-of-order timestamps and PID42/epoch2 sequences crossing `2^31`. Its initial
vectors were generated before Kascada's native header-plan writer. Kafka's pinned
source is commit `2e1947d240607d53f071f61c875cfffc3fec47fe` (dereferenced tag3.4.0).

`generate.c` calls the actual **librdkafka 2.12.1** producer from cached
`rdkafka-sys 4.10.0+2.12.1`, matching Arcstream's pinned Cargo.lock. `capture.py`
is a finite synthetic loopback fixture peer: at most four connections and 32
requests, bounded1MiB frames and exactly one produced batch. It negotiates
Produce7 and captures bytes emitted by the unmodified client serializer. Its
Metadata/API replies and ACKs are synthetic; advertised capability entries for
Fetch/FindCoordinator allow librdkafka to select magic2/LZ4, and are not implemented
broker APIs. There is no persistent log. Do not use this peer for compatibility
or durability acceptance. The explicit fixture configuration is not a change to
Arcstream. Early negotiation without Fetch/FindCoordinator entries selected
legacy magic0/uncompressed serialization; those bytes correctly failed native
validation, so the fixture negotiation was corrected rather than relaxing magic2.

`Decode.java` independently uses Kafka3.4.0 to verify CRC and decode both original
client vectors and Rust header-plan outputs. `java-decoder-evidence.json` compares
all record keys, value lengths/SHA256/nulls, headers, timestamps and sequences;
only offsets and the assigned leader epoch change. The malformed LZ4 tail has a
valid native CRC and exactly the same expanded records; Kafka's LZ4 safe decoder
rejects it while the permissive lz4_flex decoder accepts it. The production codec
checks the [LZ4 v1.10 block termination rules](https://github.com/lz4/lz4/blob/v1.10.0/doc/lz4_Block_format.md#end-of-block-conditions),
including five final literals and the last match starting twelve bytes before the
end (with the specified small literal-only exception).

`Size.java` supplies independent exact one-record batch lengths across ZigZag
varint width changes. A four-byte key and1,048,500-byte value produce exactly a
1MiB batch; one more value byte exceeds the supported native limit.
`Boundaries.java` supplies real Java batches at native1MiB, expanded16MiB and
65,536-record limits, and each limit plus one. Its reference decoder confirms
counts, exact expanded record lengths and the zero payloads. These default test
fixtures are deliberately about3.3MiB together, avoiding an optional test gate.

Reproduce offline (source must be outside the owned build directory):

```sh
python3 tools/codec-fixtures/generate.py \
  --rdkafka-source /home/jason/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/rdkafka-sys-4.10.0+2.12.1/librdkafka \
  --build /tmp/kascada-kas12-rdkafka-build
cargo test --offline --test native_codec
```

Maven jars default to `$HOME/.m2/repository` and are version-pinned. Full commands,
artifact/source hashes, reference outputs and tool versions are recorded in
`vectors/generation-provenance.json`; `vectors/boundaries/reference.json` records
boundary hashes and independently decoded sizes. The reference static library
build disables irrelevant SSL/SASL/CURL/zlib/Zstd features and keeps built-in LZ4.
An upstream CMake configuration emits `#define WITH_OAUTHBEARER_OIDC 0` while the source uses
`#ifdef`; the generator undefines only that zero-valued macro in the generated
build-directory config to avoid an unavailable CURL header. All reference batch
serializer sources are checked unchanged before and after. This workaround is
not part of the production broker or its dependencies.

To produce assigned-batch artifacts for the independent decoder:

```sh
KASCADA_NATIVE_MUTATIONS_DIR=/tmp/kascada-kas12-native-assigned \
  cargo test --offline --test native_codec
python3 tools/codec-fixtures/verify_assigned.py /tmp/kascada-kas12-native-assigned
```

The codec retains the original compressed bytes. Validation has caller-funded
workspace and fixed scalar state; input remains immutable. Each step charges
bytes plus a conservative32-byte parser-transition allowance, with three passes
charged for literal copy/block hash/content hash, two for match copy/content hash,
and two CRC passes for header planning. Minimum step quantum is64bytes.
Producer input permits maxTimestamp reconciliation; stored batches require its
canonical actual value, nonnegative assigned offset/epoch and representable
exclusive offset frontier. Only un-compacted, nontransactional CreateTime
none/LZ4 batches are supported. Compaction gaps, transactional/control batches,
legacy magic0/1, dependent/dictionary/skippable LZ4 frames and other codecs remain
unsupported. No invented UTF8 filter or nonnegative timestamp restriction is
applied to native records; signed arithmetic is checked for overflow.
