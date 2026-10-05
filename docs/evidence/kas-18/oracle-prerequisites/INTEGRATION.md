# Isolated KAS-18 pending-roll oracle staging

Main repository source/tools/fixtures were not edited. Integrate only after the
KAS-17 source freeze is released and its qualification is accepted.

## Intended files

- Replace `tools/storage_oracle.py` with the staged version (one authoritative
  partition-state decoder extended, no separate weaker pending parser).
- Add `tools/roll_oracle.py` and `tools/roll_oracle_tests.py`.
- Add `tests/fixtures/kas-18/` (eleven frozen hex files, two expectations and their
  hash manifest). Preserve the existing KAS-17 fixtures and evidence.
- Existing staged publication tools and all old tests are unchanged
  copies for compatibility checks. The later full-source extension also narrowly
  changes checkpoint_oracle.py as described below. Do NOT copy all staging directories wholesale.
- `make_literals.py` is an offline fixture provenance sketch, not an engine tool
  or a test-time generator. Tests read the frozen emitted literals directly.

Original tool/design SHA256 values are in `provenance.sha256`. The original state
and checkpoint inputs are literal KAS-17 old-state/old-checkpoint files. First old
source header/terminal were extracted from the actual, separately qualified KAS-17
none.segment.log export; no roll engine was run. Intent/Active/header images were
constructed with stdlib fixed wire offsets and the independent Castagnoli oracle,
without Rust codec imports. The second terminal seal is a synthetic literal
structural expectation (including a declared rolling CRC), NOT an observed
committed group or a verified journal. This distinction must remain in evidence.

## Decoder invariants

Stable active-state results retain their existing dictionary shape. Pending
48-byte tuples require a nonzero UUID, checked generation/frontier values,
activeGeneration0, no Active entries, exactly one final Preparing successor and
its exact immediately preceding Sealed entry. Terminal C/base adjacency and
strict terminal group-sequence advancement are enforced across retained segments;
checkpoint C/sequence cannot exceed the pending predecessor's terminal frontier.
No filename participates in decoding or generation selection. Active state must
have no Preparing entry and must select its last inventory member. The decoder
retains the512-entry normative ceiling rather than a two-segment special case.

The roll image oracle checks exact permitted old→intent→Active deltas; H+1 and
state revision chains with checked u64 exhaustion; shared checkpoint-generation
exclusion; unchanged lifecycle operation/config/L/complete checkpoint reference;
checkpoint identity/hash/frontier/source bounds; old header's exact retained
predecessor; complete160-byte successor header; terminal C/end/group sequence and
ordinal binding; creationEpoch <= terminalEpoch <= successorEpoch; and exact
recorded Preparing operation/generation/base reconciliation. Corrected CRCs never
waive identity, tuple, inventory, revision or predecessor checks. Header-only
successors cannot roll again using a previous source's seal. H alone and a matching
candidate filename/header cannot authorize resume without a recorded pending tuple.
CLI reads are bounded before decoding; header/seal inputs use160/104-byte bounds.

## Qualified test scope

- 19 new roll tests pass (literal positives, first/second shapes, exact Preparing
 resume, same-C command-only shape, maximum inventory, repaired-CRC negatives,
 epoch advancement/nonregression, missing intent/high-water refusal, malformed
 hex and oversized host input).
- 23 original storage self-tests pass.
- 60 original checkpoint/publication/native oracle tests pass unchanged.
- First and second CLI verification outputs are staged as JSON.

Commands (from any working directory):

```
python3 /tmp/kascada-kas18-oracle/tools/roll_oracle_tests.py
python3 /tmp/kascada-kas18-oracle/tools/storage_oracle.py self-test
python3 -m unittest discover -s /tmp/kascada-kas18-oracle/tools -p 'test_*oracle.py' -v
```

This is decoder/publication relationship evidence, not producer acknowledgments,
fsync/order, ownership issuance, restart-to-actor handoff, power-loss qualification
or multi-segment journal replay. The oracle reads a source header and terminal seal
frame; it cannot prove that seal's rolling CRC refers to all required bytes of the
old source. Actual writer qualification MUST separately bind complete old sealed
source bytes using independent journal/native reduction. Do not treat expected
JSON or this returned dictionary as a durable roll capability. Production serving
and full replay remain outside this prerequisite.

## Full-source extension (isolated, subsequent prerequisite)

Also integrate `tools/roll_source_tests.py` and the selective
`tests/fixtures/kas-18/sources/` directory. `make_source_literals.py` is an offline
provenance generator, not an engine or a test-time dependency. Tests consume
frozen bytes and captured independent decoder evidence; no Java installation is
needed for ordinary Python test execution. The generator actually invoked pinned
Kafka Java 3.4.0 for both new sequence16 none/LZ4 originals. Existing six originals
and evidence come from the qualified KAS17 checkpoint-actor export.

`native_segment_chain(journals, NativeReferences)` reuses the authoritative
`native_stream` implementation: only private state obtained by fully replaying a
prior complete source can seed its successor. Fresh-only `native_stream` remains
fresh-only. The chain retains producer retry rows, broker time, epoch projection
and global group sequence; each successor resets physical ordinal/end to0/160
and binds predecessor generation/C, identity, partition and nonregressing epoch.
The host input ceiling is512 journals and32MiB aggregate. All required sources
must contain at least one complete sealed group with no unsealed/incomplete tail.

`roll_publication_sources(...)` is the stronger full-source gate. It requires
one actual journal per exact old-state retained inventory entry, checks every
Sealed terminal C/position/global sequence, extracts the old Active terminal
seal from fully replayed bytes and then delegates the existing image relation
checks. Exact NativeReferences source membership, paired Activity reducer,
frame CRC, group rolling CRC, ordinal and sequence continuity remain mandatory.
Raw separately supplied terminal seals cannot establish this result.

Fourteen additional tests pass, including repaired CRCs around wrong rolling CRC,
modified native body, wrong Activity revision, predecessor, base and global
sequence, skipped EpochStart and a different valid retained source; missing/duplicate/extra/incomplete sources and wrong expected terminal.
`full-source-verification.json` records both codecs' independent complete replay
and the first/second none roll relation outputs. Hashes are in
`source-literal-sha256.json` and refreshed `staged-sha256.json`.

Evidence distinction: each codec's g1 journal is actual KAS17 actor output; its
successor g3 journal is a **constructed wire/model fixture**, independently
replaying exact Java-qualified source bytes, not an observed KAS18 roll commit.
The prior `second-old-seal.hex` has a synthetic declared rolling CRC and does not
match the complete constructed g3 fixture. Existing shape tests retain their
honest limited claim. Complete replay establishes byte/model consistency; it
still cannot establish acknowledgments, syscall order, fsync, physical durability,
production authority, power loss or KAS19 restart-to-actor recovery. Future actual
roll writer qualification must export its own complete journals and invoke this
stronger gate, not substitute these constructed fixtures.

Additional command:

```
python3 /tmp/kascada-kas18-oracle/tools/roll_source_tests.py
```


The full-source extension additionally integrates the staged
`tools/checkpoint_oracle.py` (see `checkpoint-oracle.patch`). Its existing fresh
`verify_source` and new `verify_source_chain` share exactly the same checkpoint
projection checker. The chain verifier selects the unique checkpoint source,
replays its precise position from verified predecessor state, requires an actual
complete seal/C/global sequence, and compares every producer/retry row, epoch and
broker time (coordinator snapshots remain unsupported). Full-roll qualification
always invokes it. A repaired checkpoint time and repaired hashes/CRCs in all
three state images are rejected. A constructed g3 checkpoint positively inherits
the g1 producer/epoch/time state; nonseal position and wrong activity are rejected.

Input32MiB is **not a resident-memory byte budget**. Decoded Python objects and
fixed5 retry rows amplify bytes. Complete-chain outputs additionally cap each
source at4096 sealed groups and the sum of retained group, epoch, producer and
retry entries at131072 cells. One in-progress source plus its staged/committed
producer/epoch copies may coexist with retained results; individual tables keep
the existing4096-entry ceilings. The host-only verifier does not claim broker
allocator accounting, exact Python resident bytes or cooperative owner scheduling.
NativeReferences continues to support at most32 distinct qualified source images;
a512-source inventory does not waive that independent qualification limit.

## Retained Sealed checkpoint source after roll

Integrate new `tools/roll_checkpoint_tests.py` and selective frozen
`tests/fixtures/kas-18/retained-checkpoint/` inputs. The isolated offline
`make_retained_checkpoint_literals.py` constructs model checkpoint/publication
bytes; it is not an actual actor commit or a test-time generator.

`checkpoint_publication(..., journals=ordered_sources, references=NativeReferences)`
now admits the exact captured source in retained inventory as Active or Sealed.
Sealed requires exact terminal C/sequence/end upper bounds AND concrete complete
source verification. It cannot pass with only expectation JSON or shape bytes.
The optional strong source inputs validate every exact inventory source, both old
and new checkpoint source prefixes and full reducer projections. Stable states
must have no pendingRoll, and original birth lifecycle/config/old CP reference,
shared generation burn, revision and exact permitted final deltas stay enforced.

`native_inventory_chain` shares the single authoritative native replay loop and
allows only the final Active source to be exactly160 bytes, carrying inherited
producer/epoch/time without fabricating a seal. `native_segment_chain` retains
its stricter complete nonempty-source rule. One linear inventory replay avoids
replaying every prefix for each inventory member. The existing checkpoint CLI's
single fresh `--journal` option is unchanged; full retained-chain qualification
currently uses the explicit function API above (as these tests do), not that
single-source CLI shortcut.

Nine new tests pass: none/LZ4 modeled CP after actual g1 bytes + header-only g3,
missing/foreign/repaired predecessor/source+hash selection refusal, wrong new and
old checkpoint broker time, exact sealed terminal bounds, immutable birth
operation and pendingRoll refusal. The captured source remains Sealed g1/C18,
not the header-only Active g3. No actual roll/CP writer success is claimed.
