# Canonical segment custody and writer cursor — KAS-18

Status: proposed integration seam, 2026-10-05; KAS-17 qualification is complete; concrete implementation is in progress. Complements segment-roll.md and inventory-capture.md. No segment
roll, recovery or Kafka Serving capability is claimed here.

## One inventory owns all segment objects

The owner-local Core needs a charged dense SegmentInventory of up to the smaller
of512 codec rows and configured physical-object capacity. Actual IO/disk/FD
admission may refuse far earlier. Preclaim exact backing before consuming initial
PreparedPartition custody; ordinary startup refusal returns the original prepared
files and authority. A row owns canonical metadata, its exact FileHandle and sole
PhysicalDisk ledger. Retained rows are never removed in KAS-18. Count capacity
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
FileCore. Inventory order is canonical generation order, not a sort performed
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
