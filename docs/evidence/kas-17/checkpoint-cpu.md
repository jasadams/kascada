# KAS-17 committed capture and checkpoint CPU prerequisite

This records primitive qualification, not completed checkpoint publication,
restart recovery, Kafka compatibility, or Arcstream use. The canonical actor's
barrier and filesystem publication need their own evidence.

## Ownership and funding

Producer and epoch capture have two stages. `preclaim_committed_capture` funds
layout and an immutable control alias while allowing existing work to finish.
`begin_committed_capture` checks the exact source control and activates a linear
mutation guard without another admission. Producer mutations, expiry/removal,
and epoch commits/prunes refuse while the guard exists. Guard completion and
abort release the guard; source authority stays with its owner.

The caller must drain speculative work before activating both guards at one
committed barrier. The producer cursor copies `ProducerEntry::committed()` and
skips projected-only installed entries. It scans the actual hash-slot capacity,
including empty and tombstone slots, rather than using the number of live rows
as a scan bound. Source copying has conservative composite cell accounting:
one producer slot costs sixteen source/entry/state/retry/output visits, so a
128-cell quantum visits at most eight slots. An epoch copy costs source and
destination visits, so a 128-cell quantum copies at most 64 rows. Byte limits
also account for their fixed-width representations. An 8192-slot table therefore
requires at least 1024 full producer capture turns.

`CheckpointStaging` funds its box/representation, two exact producer arrays, and
an exact epoch array before allocation. Each typed array uses the existing
precharged `try_fixed_slots` allocation path. A zero requested ceiling retains
one backing cell but starts empty. `CaptureRows` exposes an immutable slice and
checked bounded pushes; it exposes no mutable `Vec` or growth operation. The
actor retains its separately admitted `SnapshotJobs` ticket through the CPU and
publication chain; the CPU primitive does not take a second such ticket.

After capture, `into_input` validates the exact immutable admission scope and
metadata, and allocates the three exact output buffers and validator workspace
before CPU dispatch or generation burn. Refusal returns the original staging
and scope. Full Checkpoint-pool pressure preserves source addresses, row count,
and pool usage; releasing that pressure allows the same staging to proceed.

## Encoding and bounds

The worker reuses the existing storage codec scalar/array cell emitter. Its
fixed continuation lets each turn reborrow immutable owned rows and the exact
output slice, avoiding a self-referential job or a second encoder. Retry lengths
are accumulated during bounded source capture and independently checked in a
bounded CPU row pass. A bottom-up merge sort orders producer IDs with equally
funded scratch. Each selection conservatively counts four cell visits and four
row widths; every sorting turn stays within 128 cells and 64 KiB.

Cell encoding, payload CRC32C, whole-file SHA256, and fixed header emission run
in separately bounded worker steps. The three shape validations use the existing
borrowed `ShapeValidator` on the CPU worker stack, retaining its state across
bounded validator quanta and yielding between them, as the existing
`run_document` path does. They do not reparse an ever-growing prefix. Test probes
record the actual validator maxima and check 128 items and 64 KiB per quantum.

The output order is burn state, checkpoint, final state. Checkpoint encoding and
its whole-file hash precede final-state encoding so the final reference embeds
the exact checkpoint hash. All three complete images receive payload and header
CRCs, whole-file hashes, and complete CPU shape validation. The opaque
`EncodedCheckpoint` can only be constructed by the worker and retains the
original scope and metadata echoes until the owner consumes its outputs.
State metadata keeps the original creation/catalog lifecycle operation, distinct
from the request's checkpoint operation identifier. The current state input
contains one Active inventory entry; general multi-segment inventories are a
future owner integration consideration, not an implicit new supported mode.

With an empty coordinator section the checkpoint file length is
`224 + 12 * epochs + 36 * producers + 32 * retries`, with no padding. The literal
used here has two epochs, one producer, and all five retry ranges, hence 444
bytes. Burn and final state images each have one inventory entry and are exactly
340 bytes.

## Actual checks

On GNU Linux, both `KASCADA_TEST_DRIVER=polling` and `native` passed:

- `cargo test --lib cpu::checkpoint::tests -- --test-threads=1`: five tests,
  including actual tracked CPU offload, exact hashes, full pool pressure/refusal,
  malformed retry total, 129-row bounded merge-sort/validation, and committed
  owned capture of expired producer and empty/same-C epoch histories.
- `cargo test --lib committed_capture -- --test-threads=1`: three tests,
  including committed versus speculative state, exact source/foreign refusal,
  full 8192-slot scanning, mutation freeze and guard abort/finish.

The owner fixtures assert every memory-pool charge and resource-count item is
zero after actual Foundation drain and joins. The CPU fixture asserts execution
on a different thread and `cooperative == false`.

`cargo test --test storage_encode -- --test-threads=1` also passed all five
existing independent golden tests, including coordinator bytes, multiple
inventory entries, pending roll and all five wrap retries.

The independently authored Python fixture
`tests/fixtures/kas-17/checkpoint-five-modular.hex` is 444 bytes with whole-file
SHA256 `0953152bb9a85cff0c36b44d7d6da0e29098f338ce417503fbe13267b7827b9c`.
The actual CPU checkpoint output matches it byte for byte. Its modular first
retry runs from sequence 2147483646 through zero; all five ranges and both epoch
entries are preserved. This is codec/CPU evidence; the fixture does not establish
that any canonical journal actually produced those historical rows.

The isolated owned capture test additionally byte-compares all four independent
empty-history, initial-epoch, same-C epoch replacement, and expired-producer
literals. It commits five modular retry effects followed by an expiry before
removing the producer row. These are owned reducer/CPU models, not fabricated
actor TTL, EpochGrant, source-journal or durability authority. Both backends
passed the expanded five-test CPU module.

The expanded owned fixture yields after every unfinished and terminal source
initialization/capture chunk, and after epoch setup before producer-table
initialization. It asserts at most eight producer slot visits and 64 epoch
copies per 128-cell capture step; phase boundaries do not concatenate scanned
work into a single owner poll. Final exact test passes both GNU backends;
`cargo fmt --check` and strict all-targets Clippy pass.
