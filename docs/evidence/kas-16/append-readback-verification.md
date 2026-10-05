# KAS-16 actual append and committed readback verification

Independent qualification of canonical core/actor disk output and core committed
readback on GNU polling and native drivers. This is below Kafka Serving and
Arcstream acceptance. No production core, actor or readback source was edited by
the reviewer. The verifier gained only `--scope cpu|core|actor`, retaining its CPU
default while labelling disk-output reports accurately.

## Actual execution and exports

Both tests passed separately with each driver, each test processing the pinned
Java none and LZ4 batches:

```sh
KASCADA_APPEND_EVIDENCE_DIR=docs/evidence/kas-16/actual-disk/core-polling cargo test --lib storage::append::tests::canonical_epoch_gate_and_native_activity_publish_after_real_sync -- --exact
KASCADA_TEST_DRIVER=native KASCADA_APPEND_EVIDENCE_DIR=docs/evidence/kas-16/actual-disk/core-native cargo test --lib storage::append::tests::canonical_epoch_gate_and_native_activity_publish_after_real_sync -- --exact
KASCADA_ACTOR_EVIDENCE_DIR=docs/evidence/kas-16/actual-disk/actor-polling cargo test --lib storage::append::tests::actor_receipts_bind_actual_canonical_sync_and_committed_retry -- --exact
KASCADA_TEST_DRIVER=native KASCADA_ACTOR_EVIDENCE_DIR=docs/evidence/kas-16/actual-disk/actor-native cargo test --lib storage::append::tests::actor_receipts_bind_actual_canonical_sync_and_committed_retry -- --exact
```

The exported `.framed.log` files were independently read from the actual canonical
segment after owner/helper joins. They contain the 160-byte segment header, a
sealed epoch-start group ending at 320, then a sealed NativeBatch/ProducerActivity
group ending at 2696 bytes for none and 681 bytes for LZ4. The exported native batch
is independently checked against its location in that full journal; it is not
accepted merely because the test labelled it as belonging to the journal.

The core test captures an empty L=0/C=0 read plan while A=3 and executes it after
publication, proving the captured view remains empty. After commit, actual
same-canonical-file readback at offsets 0, 1 and 2 returns the complete native batch
covering offsets 0..2; offset 3 returns no batch. It rejects offset 1 while C=0.
Returned views have L=0/C=3, epoch7 and group sequence2. It checks assigned header
fields and original compressed body, and confirms producer revision/time do not
change for the committed retry.

The actor test checks its accepted receipt against actual canonical fdatasync and
publication: offsets0..2, C=D=A=3, epoch7, sequence2, seal end equal to actual file
length and receipt SHA256 equal to actual appended group bytes. The committed
retry returns the identical receipt; flush creates no extra group.

Both fixtures assert every memory Pool and Count budget is zero after actual
Foundation joins. Persistent physical-disk credits intentionally remain
conservatively charged while their budget lives; host fixture cleanup is not a
namespace-and-close witness refund. These runs do not assert physical counter zero.

## Independent native/journal verification

The following command ran successfully for each of `core-polling`, `core-native`,
`actor-polling`, `actor-native`, selecting its corresponding core/actor scope:

```sh
python3 tools/verify_framed_native.py docs/evidence/kas-16/actual-disk/core-polling --scope core --output docs/evidence/kas-16/actual-disk/core-polling/oracle.json
```

All eight actual full journals passed the independent storage oracle: header
identity/epoch/generation, native assignment fields and CRC, source body
preservation, adjacent ProducerActivity, envelope CRCs, group sequence/frontier
ordering, seal SHA256 and rolling CRC. Each has C=3, epoch7, two complete sealed
groups and no truncation or malformed tail. Reconstructed PID42 has producer epoch2,
next sequence1, revision1 and retry range 2147483646..0 for offsets0..2.

Pinned Kafka3.4.0 Java decoding validates actual extracted batches and compares
records and metadata against the original pinned Java serializer output, including
LZ4 decompression. The verifier independently requires exact bytes after native
header offset61 and assigned base offset0/leader epoch7. Python does not decode
Kafka records. The report records hashes of Kafka3.4.0, lz4-java1.8.0,
slf4j-api1.7.36 and Decode.java, and checks their hashes remain unchanged during
verification.

Distinct reports and artifacts:

- [core polling](actual-disk/core-polling/oracle.json)
- [core native](actual-disk/core-native/oracle.json)
- [actor polling](actual-disk/actor-polling/oracle.json)
- [actor native](actual-disk/actor-native/oracle.json)

All native none outputs have SHA256
`e309dec7ca7f5e9c2e7053e27fc168f77c79b9cdf93f864f85f62fc4e4ffbe9c`;
all native LZ4 outputs have
`706f4a025e3b8578c6e9262005de7ff0543e801990d0223e59caa6a61fae96fd`.
Core journals match across drivers. Actor journal hashes differ because their
broker times are sampled during each actual run; every individual report validates
its own native/activity time pairing and seal digest.

## Review bounds and limits

Readback selection captures L/C/sequence/history length and examines at most128
history cells per call. Plans bind the exact captured FileIdentity and preclaim
response allocation, LZ4 workspace, native validator representation, read permit,
orchestration task and terminal output. Execution requires exact known native byte
count and expected assigned header. Stored NativeValidator checks CRC/records in
at most65536 bytes/128 records per step, yielding and rechecking accepted authority
between steps; no fresh CPU job is admitted. Whole-journal digest qualification is
separate from this native readback check.

Source hashes reviewed at this checkpoint:

- append core: `73889700b64d4adf05dc6e46fd171fdb41d7f805536f9fa8700f80df58b5c381`
- readback: `6ef9fa5e058244abb510388127dde97cec9694a7c072af1cb6cf8c067d1f18a8`
- actor: `3edfe50f239c5b068eea713fbb4b985aeb5c7cd1713011dfe295f85d6a7f15cb`
- verifier: `20137fd2c75a1f2f4b3ea0ede5510775348d15f29f7b9000203e731577b3f217`

Actor fault fixtures and further readback negative tests were still being added
concurrently. An initial transient actor match compile refusal was retried after
its owner completed the Readback match arm; all four qualification runs above then
passed. This is evidence for these exact positive paths, not the final constrained
failure matrix, process/power-loss recovery, Kafka Fetch wire behavior, distributed
ownership or Arcstream compatibility.
