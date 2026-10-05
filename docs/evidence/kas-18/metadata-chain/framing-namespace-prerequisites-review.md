# Framing and namespace prerequisites: independent review

Reviewed 2026-10-05, read-only source/design except this note. These are
prerequisites for exact Preparing reconciliation, not completed reconciliation,
semantic recovery, mutation authority or L2 Arcstream compatibility.

## Structural framing source verdict

`src/codec/framing_scan.rs` is source-clear for allocation-free structural
framing. It reuses SegmentHeader, FrameHeader, FrameChecksum and CommitSeal rather
than introducing another parser. A FrameScan immutably borrows one complete
payload and exclusively borrows the scanner; parsed header/checksum state is
copied. Fixed begin hashing is at most 60 bytes. A payload step accounts for both
frame CRC and full encoded data-frame rolling CRC, at most 64 KiB total. Seal frames
are excluded from rolling CRC. Checked cursor/ordinal arithmetic precedes payload
work. Exact ordinal, previous seal end, first ordinal, data-frame count, previous C,
global sequence, physical seal end, rolling CRC and nondecreasing seal epoch are
required before advancing the last framing boundary. Rolled segments reset byte
cursor/ordinal to 160/0 and inherit sequence/C from the supplied predecessor.

The initial implementation allowed step Pressure to be followed by successful
finish, reviving a supposedly poisoned scanner. A sticky per-borrow broken flag
now rejects that revival. Dropped unfinished work and begin/step/finish errors
poison the scanner. Checked physical-end/ordinal overflow was also moved before
CRC work. Observational end_at length comparison does not mutate the scanner;
the design now explicitly distinguishes it from those terminal errors.

The repaired-seal test was strengthened because first EpochStart seal mutations
could fail isolated CommitSeal shape validation before reaching the intended
chain equalities. Current tests mutate the larger actual Native+Activity group,
require isolated CommitSeal::decode success for every repaired mutation, then
require scanner rejection. Six tests cover independently qualified actual four-
segment None/LZ4 journals across byte quanta, repaired seal links, data CRC and
position/ordinal errors, unsealed/drop/Pressure poisoning, wrong predecessor,
and a 131073-byte synthetic envelope proving the two-CRC 64 KiB quantum in five
steps plus overflow refusal. The synthetic envelope explicitly claims no native
record semantics.

Observed `/tmp/kas18-framing-scan-tests.log`: six pass. This reviewer inspected
the tests/source and log, and did not rerun them. Final all-target Clippy/fmt is
pending the concurrently edited namespace source; the earlier five-test snapshot
had those checks, which does not qualify the current combined tree.

FramingAnchor is a supplied assumption, not durable source authority. The kernel
does not validate Native CRC/records/assigned offsets, command/companion semantics,
producer/reducer state, required EpochStart transitions, namespace membership or
physical-ledger import. It grants neither adoption nor truncation of incomplete
tails. Future CPU/IO integration must retain charged immutable input, account for
begin work as well as payload quanta, and compose the existing native validators
and reducers before any SourceChain proof or ResumePreparing capability.

## Namespace design verdict and implementation gates

`manifest-namespace-inspection.md` is design-clear for a read-only prerequisite.
The same program supports six legacy names with original-index remapping and a
strictly sorted manifest table up to 645 names. Packed copied names/offsets,
81-byte presence mask and 2240-byte scratch are precharged. Preserve unread scratch
offsets; each nonterminal successful helper must consume exactly eight entries,
including dots, or reach EOF/error. At-most-eight alone does not prove the
ceil((N+2)/8)+1 helper-turn bound, at most 82. Distinct preclaimed monotonic guards
avoid returning a reference loan before helper-thread Arc disposal completes.
Unknown/duplicate/overbound entries fail closed; required-name interpretation is
still the caller's obligation.

A managed private cursor FileCore and its observer must be preclaimed before
open, using the existing private exact-control observer mechanism for unopened
candidates. Public FileHandle::observe_close refuses an unopened core; admission
must not be deferred until after the helper opens it. An independent custodian
retains directory/cursor/Job/lane/scratch/name funding through actual helper
retirement, installs unconsumed first-open results into that exact core, and uses
the existing accepted tracked close. Public success waits for actual cursor close.
No owner-thread std::File cancellation disposal, new close path, Receipt reset,
Weak/cycle or uncharged reference loan is authorized.

Exact layouts/references/task/control/verification/close/box custody and actual
six/645-entry tests remain implementation gates: partial getdents buffers,
invalid/duplicate/foreign names, preflight conservation, lost interest and helper/
worker panic before first-open consumption, Closing/full pressure and actual
close before successful mask publication. Maximum guard count is not a whole-
profile fit claim. This verdict does not qualify the implementation in progress.

## Reconciliation authority remains blocked

Current snapshot inspection proves copied bytes/shape/hash and source binding,
not current canonical partition.state pathname or inode immutability/exclusion.
SourcePin proves exact live inventory key/FileCore/ledger binding and extent, not
fresh framing/native/reducer replay. Existing reconciliation/resync witnesses
prove physical barriers and exact names, not semantic permission.

Current Driver exit fences its owner and retains failed maintenance privately
until Core teardown. No supported linear transfer of canonical inventory/current
and retained checkpoint/state pairs, attempted Roll artifacts or retained-name
history exists. PhysicalDisk Drop forfeits attempted charges; reopening/importing
the same inode while old custody survives would duplicate its physical ledger.
A live route needs an explicit frozen-custody handoff after actual accepted work
retirement plus a reviewed current-authority transition, never a phase reset or
caller boolean. A fresh process needs semantic source-chain validation and exact
physical import. Neither route is implemented. Retained checkpoint names absent
from partition.state also require provenance; discovering a filename cannot
manufacture it. The reconciliation design now states these gaps explicitly.

Reviewed SHA-256 snapshots:

- `src/codec/framing_scan.rs`: `6192ab10523aa5f211dade1c10ce9dec2e0ca67e2aa087807bdf5b2de1694e69`
- `src/codec/framing_scan/tests.rs`: `1cbbf32361cb38b0983a5341f03472feeb5e203a5a4f7804afb36dca27c504e8`
- `docs/design/source-framing-scan.md`: `00e2172b486abe73b4873aa317f1a5be07b1c51a1f9a9c5ebbd93cf76d903b46`
- `docs/design/manifest-namespace-inspection.md`: `2b3f01648d7916ae48c53ebd5f5e6facf6bef8b16a052eac4ef70620f68cadae`
- `docs/design/roll-reconciliation.md`: `ef026686c00fa45927b673d79a1ae403aee6716b225639d14113c883b1875615`

## Final prerequisite packaging and namespace follow-up

The final namespace implementation review is recorded separately in
[namespace source review](../namespace-inspection/source-review.md). It clears the
frozen read-only primitive's source custody and bounded retirement, not an engine
caller, full custody fit, Preparing resume or recovery.

Framing production source remains the same `6192ab10` snapshot above. The test
fixture include paths now use `tools/storage-fixtures/framing-scan`, with no
assertion change. An independent comparison of all eight copies with their
qualified original actor journals verified exact byte equality and all recorded
SHA-256 values in `provenance.json`. The repackaged tests hash is
`0241fad3f301dd4e0ed1d0bebef383725eccc19ca4dfee02c541bb4acab9fb7f`;
the retained `/tmp/kas18-framing-scan-tests.log` reports all six passing.

The routine `NativeSummary::stored_position` getter reads the already copied
header only in Stored mode, returning no position in Producer mode. Existing
Stored-mode construction validates nonnegative base/epoch and checked offset
extent. It performs no allocation or CRC, and correctly documents that the native
CRC does not authenticate these position fields; source/framing continuity must
still bind them. Reviewed `src/codec/native.rs` hash:
`2a49cd2e6c4a3e8ac29419b16bccd3705f02ee08eb198f093c0b801a3ceb9ab7`.
This getter does not supply mutation or replay authority.
