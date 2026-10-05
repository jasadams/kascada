# KAS-12: v1 codecs and independent oracles

L1 implements the reviewed storage formats and bounded codec execution. It does
not implement a broker, partition append owner, recovery engine or coordinator.
The [format boundary](../../design/storage-codecs.md) and
[typed registry](../../design/coordinator-codec-registry.md) describe the frozen
v1 formats and the admission checks required before each later writer activates.

## Implemented scope

- Fixed 160-byte segment, 32-byte frame, 72-byte seal and 112-byte snapshot
  envelopes; typed identity binding, checked generations/offsets, reserved fields,
  incremental frame CRC and selected-range SHA256/CRC32C.
- EpochStart, ProducerActivity and ProducerExpire; typed partition state,
  checkpoint/index/inventory records, five modular retry ranges and epoch lookup
  projections. Coordinator schemas include all six commands, complete snapshots,
  issued/completed generation floors, UUID-bound offsets and topic fences.
- Native magic-2 none/LZ4 validation and assigned-header planning. Compressed
  payload bytes remain unchanged. Unsupported attributes, compression formats,
  legacy batches and CRC-valid malformed records fail closed.
- Closed immutable CPU jobs use the existing bounded worker/receipt path.
  State scans require offload; scratch and actual validator stack are charged
  before admission. Default steps allow at most 64 KiB and 256 records/items;
  digest work accounts for both hash passes. Native decompression scratch remains
  retained through cancellation until the actual terminal result. Resource
  checks verify every memory pool and count returns to zero after joining.

Logical catalog records are registered, but SQLite schema/build/transaction
qualification and catalog authority belong to L3. Schema limits do not override
configured staging or aggregate allocation limits. Default staging is 16 MiB
per job, two jobs within the 32 MiB Checkpoint pool; the larger hash regression
uses an explicitly validated 20 MiB staging limit with one job. Each later writer
must reconfirm its encoded size, actual retained plan and publication reserves.

## Independent evidence

[Native fixture tooling](../../../tools/codec-fixtures/README.md) records pinned
Java Kafka 3.4.0 and librdkafka 2.12.1 generation provenance, boundary batches and
six Java decodes of assigned/reconciled headers. Tests include signed timestamps,
null/empty bytes, modular sequences, none/LZ4, exact and over-limit byte/count
boundaries, optional LZ4 checksums and malformed CRC-valid payloads. The fixture
capture peer supplies synthetic replies solely to capture a real client
serializer; it proves neither broker compatibility nor durable acknowledgements.

The [Python oracle review](oracle-review.md) explains 45 literal fixtures,
independent decoding, exact coordinator replay and declared persistence
assumptions. Twenty-three oracle tests pass. The model examines 383 append crash
states, 21 publication states, seven generation-publication states and 160
nonprefix samples after a prior acknowledged prefix. This is a finite conditional
model, not physical power-loss or filesystem qualification. Native payload
decoding is deliberately outside this Python oracle; Java/native checks cover it.

## Verification

[verification.json](verification.json) binds recursive source/fixture hashes to
18 static MUSL test artifacts and retained command results. GNU tests pass 164
checks, including one compile-fail doctest. Strict all-target Clippy and format
checks pass. The MUSL doctest passes separately.

All four resource-limited runs pass 163 static checks each:

| Driver | Memory limit | CPU quota | Evidence |
| --- | --- | --- | --- |
| Native io_uring | 768 MiB | One CPU | [result](native-768/verification.json) |
| Polling | 768 MiB | One CPU | [result](polling-768/verification.json) |
| Native io_uring | 1 GiB | One CPU | [result](native-1024/verification.json) |
| Polling | 1 GiB | One CPU | [result](polling-1024/verification.json) |

Each run reads back `cpu.max` and `memory.max`, uses a pinned offline container
image, checks unchanged artifacts and verifies removal of its owned container.
The reused foundation harness retains its KAS-11 label/scope text; these KAS-12
outputs exercise the newly built codecs plus foundation regressions. They are
finite contract checks, not a repeat of the earlier ten-minute qualification,
a throughput benchmark or a broker durability claim.

Reproduce with the provisioned Rust/dependency cache:

```sh
cargo test --locked --offline
cargo clippy --locked --offline --all-targets -- -D warnings
cargo fmt --all --check
python3 tools/storage_oracle.py self-test
python3 tools/storage_oracle.py model-check
cargo test --locked --offline --target x86_64-unknown-linux-musl --no-run --message-format=json
cargo test --locked --offline --target x86_64-unknown-linux-musl --doc
```

For each resource profile, pass the newly emitted test executable paths to
`tools/qualify_foundation_contracts.py --driver native|polling --memory-mib
768|1024 --output NEW_DIRECTORY --artifact PATH ...`. All artifacts must be in
one directory. Exact executed container arguments are retained in each result.

## Review and corrections

Independent reviews covered native formats, typed schema/replay, failure models
and worker integration. See [oracle review](oracle-review.md) and
[integration review](integration-review.md). Findings were resolved before final
qualification: small-quantum LZ4 progress, normative LZ4 tail checks, generation
and snapshot frontier closure, coordinator canonical ordering and bounded work,
manual-view preflight checks and snapshot ceiling enforcement.

An early large-hash test failed with `InvalidInput` because it requested 17 MiB
under the default 16 MiB staging configuration. The test now explicitly configures
a valid larger staging plan; admission continues to respect the real profile.
No storage or compatibility guarantee was weakened to pass a fixture.

L2 still needs the canonical append/seal owner, synchronized commitment,
inventory/roll/checkpoint publication, recovery and independent ACK-ledger fault
qualification. These codecs confer no Fetch visibility or durable ACK authority.
