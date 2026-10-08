# Canonical segment custody and writer cursor — KAS-18

Status: proposed integration seam, 2026-10-05; KAS-17 qualification is complete; concrete implementation is in progress. Complements segment-roll.md and inventory-capture.md. No segment
roll, recovery or Kafka Serving capability is claimed here.

## One inventory owns all segment objects

The owner-local Core needs a charged dense SegmentInventory of up to the smaller
of512 codec rows and configured physical-object capacity. Actual IO/disk/FD
admission may refuse far earlier. Preclaim exact backing before consuming initial
PreparedPartition custody; ordinary startup refusal returns the original prepared
files and authority. The current implementation couples each row’s canonical metadata, exact
FileHandle and sole PhysicalDisk ledger. The KAS-38 decision below separates
retained custody from descriptor lifetime; that separation is not implemented. Retained rows are never removed in KAS-18. Count capacity
before any roll intent; no implicit Vec reallocation or extra initial-segment
ownership beside this inventory.

PreparedPartition currently bundles segment/checkpoint/state in three arrays.
Introduce a narrow internal custody transfer that separates immutable original
preparation evidence, owner, pinned directory and representation lease from those
three existing StoredFile objects (file plus physical ledger). Core retains the
custody record, one inventory and named current checkpoint/state objects. Do not
leave the initial Active file in a special fourth ownership slot while later
segments live elsewhere. Never clone a physical ledger to satisfy an interface.
A proven initial unattempted startup refusal may reconstruct PreparedPartition
with its exact original segment/checkpoint/state objects; any changed manifest,
writer, committed history or attempted append disallows that restoration.

Dense entries provide stable generation-qualified keys {index,generation}; check
both on every O(1) access. The Active writer retains such a key. Committed history
also records its source key, so asynchronous reads pin the matching generation's
FileCore (under KAS-38, the current descriptor incarnation of that retained row). Inventory order is canonical generation order, not a sort performed
by checkpoint encoding. Future retention must preserve keys/pins or explicitly
replace this dense representation; KAS-18 does not reclaim or recycle a slot.

## Writer versus committed anchor

WriterCursor owns active generation/key, current byte position and next frame
ordinal. Existing public owner frontiers continue to expose L/A/D/C, global group
sequence and last committed source position, extended with the committed source
generation. Group contexts use writer position/ordinal and partition-monotonic
sequence/C. IO growth and identity resolve the writer's exact inventory row.

After an actual synchronized group, commit updates the writer position/ordinal
and committed generation/position/sequence together. A roll instead changes only
writer key/position/ordinal to successor/160/0. It preserves current C, group
sequence, producer/epoch reducers, broker time and the last committed anchor.
A header is not a commit seal. Checkpoint capture resolves that anchor's exact row,
which may remain Sealed while the current Active successor is header-only.
No current-file shortcut is valid for old committed readback.

## Structural authority and immutable capture

Keep scalar Manifest small: revision/checkpoint revision, high-water, active
key/generation, structural version, exact checkpoint reference, row count/ordered
row digest, hash, lifecycle operation and config. Inventory metadata has one
canonical owner. Exclusive maintenance excludes checkpoint, roll and future
structural retention through actual publication retirement. Appends may alter
writer/committed frontiers during checkpoint IO, but never inventory rows.

Checkpoint preclaims immutable CPU rows and capture controls before drain.
Capture visits bounded source/destination pairs and checks the same structural
version/count/digest each phase. Source pin and scalar reservation stay bound
through final accepted install. Cached ordered-row digest is initialized from
qualified original state bytes and updated only by applying an opaque typed CPU
structural result after actual publication; never hash Rust padding or maintain a
second serializer. Whole state encoding uses the existing authoritative codec.

Rolling preclaims a successor row, derived immutable state images, all IO/disk,
namespace/close/task/terminal resources before intent. Final install moves the
new actual header FileCore/ledger into the reserved row, seals its predecessor
with the supplied actual terminal anchor, changes writer and manifest, and only
then resumes admission. Attempted-chain failure leaves Offline custody and all
physical obligations retained. No initial preparation grant, filename, caller
boolean or high-water value substitutes for exact persisted Preparing authority.

## Required validation

Independent review must inspect custody transfer/restoration and sole physical
ledger ownership, stable read keys, exact source/active distinction, bounded
inventory capture, source header/seal binding, preintent resource pressure, all
attempted-stage failures, Closing/detach and actual-close retirement. Actual
multi-segment readback, checkpoint-on-Sealed-source and two-roll tests are required
before claiming rolling. Full bounded replay and restart-to-owner handoff remain
KAS-19. This note is an integration proposal, not permission to weaken prerequisites.

## Typed startup custody handoff

The startup Core retains its original PreparedPartition while an empty funded
InventoryPermit and all actor/initial EpochStart IO plans are preclaimed. No
descriptor escapes the reversible InitialInventory guard. After all preflight,
attachment moves exact file/ledger pairs without admission or allocation into
an unpolled Driver<InitialInventory>. That phase exposes no IO view. Launch
refusal drops unexecuted initial plans, then reconstructs the original prepared
files. First actual actor poll consumes it into Driver<CanonicalCustody> before
any IO execution or mutable ledger/projection apply. Private typed phases avoid
a mutation placeholder or an unproven conversion of live custody back to fresh
preparation.

The current immutable checkpoint source is a separate scalar SourcePosition in
Manifest. CheckpointReference.generation names the checkpoint object; it cannot
identify its segment. Initialize the source only from qualified preparation
evidence and replace it only with the captured source of actual checkpoint
installation. Roll CPU preflight binds that source to the retained inventory;
it does not infer source identity from the Active writer or a filename.


## Retained object and bounded descriptor pins — KAS-38

Decision, 2026-10-08: keep one owner-local retained-file control and one linear
PhysicalDisk ledger per retained inode, independently of whether a descriptor is
open. A FileCore becomes one **descriptor incarnation** of that object: at most
one may be open or closing at a time, and all concurrent readers share it. This
supersedes the permanent FileCore/PhysicalDisk pairing in earlier design wording
only for migrated Sealed objects. KAS-39/KAS-40 implement and qualify the seam;
this decision implements no close/reopen path or capacity improvement.

The distinction is required by current code: StoredFile unconditionally owns a
FileHandle; PhysicalDisk binds FileIdentity, which compares CloseControl pointer
identity. FileIdentity survives close but identifies that descriptor incarnation,
not a filesystem inode and not a future reopen. Reusing it as a new handle's
close identity would make removal witnesses unsound. Closing must release only
actual descriptor resources; retained extent/category/object credits stay charged.

Ownership sketch (all mutable state remains on the owning shard):

```text
SegmentInventory[SegmentKey {inventory, index, generation}]
  metadata + exact qualified header/terminal source evidence
  RetainedFile {root/owner binding, exact component, observed dev/ino/nlink/length,
                stable retained control, sole PhysicalDisk, descriptor state}
    Closed | Opening | Open {FileHandle, incarnation, bounded pins}
           | Closing {incarnation, accepted close observation} | Quarantined
OpenPin -> current incarnation's FileCore; accepted IO -> its own funded pin
```

The retained control has a non-recycled owner-local identity; SegmentKey remains
the inventory lookup key. Neither is persisted as authority. Full storage identity
(cluster/topic/partition/generation), pinned root/directory and existing qualified
state/header/source evidence supply the logical binding for restart and future
distribution. Device/inode identify the local filesystem object only. Keep one
ledger, never an identity-keyed shadow ledger or a second inventory of objects.

Invariants and refusal boundaries:

- Only an immutable, fully qualified Sealed row may migrate or close. Active and
  Preparing writer files, current checkpoint/state and publication temporaries
  remain on their existing custody paths. No pending growth/publication claim or
  writer command may cross this seam. Closing a descriptor never seals a writer,
  changes C/L, grants append authority, removes a namespace entry or refunds disk.
- Before first close, capture exact rooted regular-file metadata, qualified
  header/terminal evidence and the incarnation's single close observer. Exclusive
  owner custody must exclude unlink, rename, hard links and writes to this retained
  name/inode throughout the closed interval. Root locking protects cooperating
  broker owners; it is not protection against arbitrary external filesystem
  mutation. If that exclusion cannot be established, refuse descriptor eviction.
- Reopen uses only the pinned directory and exact single-component name, no-create,
  no-follow, read-only regular-file access. Before exposing a pin, verify current
  accepted owner/root, SegmentKey/generation/status and retained control; fstat
  must match dev/ino, nlink=1 and exact sealed length. Verify exact header bytes and
  the qualified terminal seal/source binding with the existing codecs and bounded
  IO/CPU work. Bind the opened descriptor to the same name under namespace
  exclusion; an earlier pathname stat is insufficient. Never adopt a replacement
  on a filename/generation match. Missing file, changed inode/length/link/header/
  seal or lost exclusion quarantines the row and fences dependent use as damage.
  Dev/ino alone cannot detect inode reuse after external unlink; custody continuity
  is a prerequisite, not a filesystem generation guarantee. A fresh process must
  requalify/import under recovery authority, never reuse a volatile retained ID.
- Pin/open/close controls, root references, FD/cache/native/task/terminal resources
  and bounded waiter capacity are funded before their relevant operation. Pressure
  refuses without opening another incarnation or growing a queue. Serialize one
  opening/closing transition per row; reject or backpressure competitors with a
  fixed admitted bound. Do not add an LRU, cache policy or retry loop here.
- A checkpoint's source key and captured evidence are retained-object references,
  not permanent FD pins. Source validation/readback acquires an OpenPin for every
  accepted operation (or the bounded validation session); hold it through the last
  actual source use. Checkpoint capture still excludes structural mutation and
  preserves its source reservation through install. A close refuses while any
  admitted source borrow or submitted IO can still use the incarnation. Submitted
  IO already retains FileHandle clones; cancellation cannot revoke their lifetime
  or manufacture zero pins. Track semantic borrows as well as IO pins.

Concrete first migration API (proposed internal types, not callable today):

```text
adopt_sealed(key, StoredFile, qualified_binding)
    -> RetainedFile | Refused { original StoredFile, reason }
try_pin(key, funded_open_plan) -> OpenPin | Refused(reason)
try_close(key, funded_close_observer) -> CloseOperation | Refused(reason)
```

`adopt_sealed` moves the exact existing file/ledger into the same inventory row
without new disk admission; validate its old FileIdentity, sealed status, root,
metadata and absence of writer/growth/publication obligations before mutation.
Any pre-transition refusal returns original custody unchanged. Trial one Sealed
file under exclusive Nonserving custody first; do not migrate a live writer or
claim serving handoff. `try_pin` on Open clones only its funded canonical handle;
on Closed it accepts one rooted verification/open operation and exposes no pin
until verification completes. The adapter must supply read-only open and exact
metadata/name verification; current `open_at` alone is not this contract.

`try_close` requires zero semantic borrows and all accepted IO retired, captures
the exact observation before dropping the last inventory handle, and retains the
old incarnation identity through its actual terminal. No reopen until successful
actual-close evidence is consumed by this transition. An error, lost observation,
stale owner or unknown helper outcome leaves Quarantined custody with its entire
ledger; never retry raw close against a potentially reused FD or infer success
from handle drop. Accepted opening/closing owns its precharged completion and
candidate descriptor even if caller interest is dropped: complete verification/
installation or tracked disposal before releasing descriptor credits. A candidate
that fails verification closes through the adapter without touching disk credit;
unknown disposal remains supervised and blocks further reopen.

Descriptor replacement requires a typed linear disk/IO binding operation, not
assignment to `PhysicalDisk.file_identity()`: retire the old binding only with
its successful close witness, retain stable object/accounting custody, then bind
the verified new incarnation exactly once without releasing/re-reserving bytes.
Keep the old terminal consumed and forbid its use for later removal. Namespace
publication/retirement and growth witnesses remain incarnation-specific. Future
removal must prove namespace retirement and last-incarnation close for this
retained object, with no open/closing candidate or accepted use; close alone
never satisfies `confirm_removed`. No removal API is added by this decision.

Minimum contract wording changes: AGENTS.md currently mandates sole ownership,
bounded resources and honest evidence, without requiring a permanent descriptor;
no exception or weakening is needed there. In this note the row/read-pin wording
above now distinguishes current implementation from the decision. When KAS-39/
KAS-40 migrate a caller, update the permanent-pair wording in
roll-reconciliation.md, fresh-source-replay.md, reconciliation-custody.md,
source-replay-reader.md and inventory-capture.md to say one retained control/ledger
and at most one live descriptor incarnation for migrated objects. Preserve their
fresh-process, authority, source-proof and namespace requirements; their existing
pair APIs remain accurate for unmigrated callers. Source comments and the disk/IO
binding API change belong with that implementation, not this documentation slice.

Required implementation evidence is one real Sealed file closed/reopened with
unchanged bytes/category/object charges, FD credit released only at actual close,
old witness rejection after replacement, bounded pin/pressure refusal, held
checkpoint/read/IO uses preventing close, cancellation at each transition and
missing/swapped/symlink/hard-link/header/seal mismatch rejection on both IO
backends. Also verify unknown close blocks reopen and fresh recovery requalifies
identity. Existing code inspection is evidence for the need and ownership seam,
not for any of those unimplemented behaviors. This decision claims neither full
645-file admission nor retention, tiering, cache eviction or live writer handoff.
Alternatives rejected: permanent descriptors preserve current coupling but cannot
release FD pressure; independent reopen plus a new ledger duplicates accounting;
reusing CloseControl across incarnations conflates close/removal witnesses.
