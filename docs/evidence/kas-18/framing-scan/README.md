# Strict source framing prerequisite — KAS-18/KAS-19

The allocation-free codec passes six focused tests on the source/fixture hashes
in `manifest.json`; command/output are preserved in `tests.log`. This is a CPU-only
framing primitive, with no activated broker recovery path or durable authority.

Actual independently qualified multiroll journals cover both None/LZ4 and four
generations: ordinal/physical reset, continuing global sequence/C, and header-only
successor. Byte quanta include tiny budgets and an oversized caller budget.
CRC-repaired corrupt seal fields first pass isolated CommitSeal decoding, then
fail exact source continuity/rolling checks. Other checks exercise corrupt data,
wrong ordinal/physical position, wrong predecessor assumptions, unsealed complete
frames, dropped unfinished work and sticky pressure-error invalidation. A labelled
synthetic 131073-byte envelope proves that both CRCs share the 64 KiB payload-work
cap; it supplies no valid-Native or durable-log claim. Overflow is rejected before
payload hashing.

The caller charges immutable buffers and scanner storage; future CPU/reader
integration must provide those actual admissions. Predecessor anchors are input
assumptions. Native CRC/records/offsets, command companions, producer reducers,
checkpoint projection, exact physical custody/import and resynchronization are
separate gates before any SourceChain or ResumePreparing capability. No trim,
magic search, disk mutation, recovered actor or Serving is supplied here.

Independent review required sticky step-error invalidation and pre-hash overflow
checks, both resolved. It also strengthened seal tests so isolated semantic
validation cannot mask missing chain equalities. Final integrated strict all-target Clippy and format checks pass on the frozen
namespace source; logs and source hashes are recorded in the manifest. Failed
intermediate checks on that in-progress file remain historical. The test fixture
paths now reference exact copied journals under tools/storage-fixtures/framing-scan;
this packaging change preserves the assertions and original fixture bytes.

The existing Native summary now exposes Stored-only base/leader position from its
validated header; Producer summaries return none. This avoids another header
parser in future semantic replay. All twelve existing Native codec tests pass,
including real Java/librdkafka None/LZ4 stored projections. Native CRC excludes
these fields, so the accessor grants no framing/source authority. Command/source
hashes and the output are recorded in the manifest and `native-codec.log`.

Independent source review is recorded in
`../metadata-chain/framing-namespace-prerequisites-review.md`.
