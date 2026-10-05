# Complete inventory capture and typed roll encoding — KAS-18

Status: implementation in progress, 2026-10-05. Reviewed complete-inventory
checkpoint and typed roll CPU primitives are integrated; canonical collector
adaptation is underway. No actual roll writer is claimed. KAS-17 qualification
records and their archived source inputs remain unchanged.
This complements [segment rolling](segment-roll.md) and the authoritative
[durability contract](log-durability.md).

## Scalar authority and funded rows

Replace the one-entry `StateMetadata.inventory` with a separately owned
`CaptureRows<InventoryEntry>`. Keep `StateMetadata`, `Manifest` and reservation
echoes small scalar records. Do not enlarge their inline arrays to 512 entries or
carry segment handles and physical ledgers into the CPU job.

The canonical owner separately owns the charged `SegmentInventory`. Each live
slot retains its metadata, canonical file identity/handle and sole physical
ledger. The CPU receives only copied metadata rows. Source generation and active
writer generation remain separate: a checkpoint may still reference a retained
Sealed predecessor while the Active successor contains only its header.

Proposed minimal interfaces, with final names subject to integration:

```text
CaptureCapacity { producers, epochs, inventory }
CheckpointStaging::prepare(ctx, CaptureCapacity) -> funded staging
CheckpointStaging::inventory_mut() -> bounded CaptureRows<InventoryEntry>

InventoryCapturePermit::begin(owner_inventory, expected_version)
    -> InventoryCaptureCursor or unchanged permit
InventoryCaptureCursor::step(destination, byte_budget, cell_budget)
    -> { done, rows_copied, bytes, cells }
InventoryCaptureCursor::finish() -> InventoryCaptureSummary

InventoryCaptureSummary { structural_version, count, expected_ordered_rows_sha256 }
StateMetadata { existing scalar fields, inventory_summary }
EncodedCheckpoint::inventory_binding() -> InventoryBinding
InventoryBinding { structural_version, count, ordered_rows_sha256 }
```

Capture permits and control aliases are funded before the checkpoint flush.
Activation occurs only at the existing common maintenance barrier after accepted
groups and collection have drained, with no admission cursor. Copying visits at
most 64 source/destination pairs per 128-cell turn; both accesses count. Charge
actual memory widths for the byte bound, and yield between terminal steps and the
next phase. Capacity checks precede pushes; no mutable Vec or reallocating API
escapes. Source lookup or filtering must also count every visited slot rather
than just emitted rows. Prefer the canonical dense ordered inventory, so capture
does not require sorting or a second index.

Preserve every canonical row in its existing order. Sorting CPU rows would mask
an invalid owner representation. The effective capture ceiling is the smaller
of the normative 512 rows and validated configured physical-object capacity;
increasing object capacity does not silently raise this codec ceiling. The
ceiling is a structural maximum, not a promise that 512 handles and ledgers fit
the current FD/disk/memory budgets. CP, state, temporary files and retained
retirement obligations consume those shared budgets too. The complete roll plan
can therefore refuse earlier, before intent, even when its inventory count fits.

The immutable row allocation is precharged through the existing exact
`try_fixed_slots` helper, including its retained representation. Add its lease
to CPU retained-charge accounting and actual task retirement. Use the existing
Checkpoint pool and keep the separately funded SnapshotJobs lease through the
entire maintenance chain. Do not introduce another unaccounted snapshot count.

## Binding and publication

Copy guards prevent mutation during capture. The maintenance authority must also
exclude roll, retention and every structural inventory transition until the
checkpoint burn/final-state chain applies or fails. Releasing the copy guard
after obtaining independent rows is safe only because that maintenance exclusion
continues. KAS-18 rolling already drains and excludes Native admission; it need
not invent a concurrent structural update protocol.

The canonical inventory control retains its expected ordered-row digest alongside
the structural version and count. Initialize that digest through bounded CPU
validation of the authoritative initial/reconciled state; update it only when a
matching opaque structural-publication result is applied. The owner never rescans
all rows to compute an expected hash at the checkpoint barrier. The capture
summary carries this expected binding, so same-count substituted rows cannot pass
merely because the caller supplied the right version number.

The CPU validates the full immutable inventory and hashes its canonical encoded
row sequence, including an unambiguous count. This is a volatile equality
binding, not durable creation authority. Its encoding uses the same inventory
cell emitter as the state encoder, with bounded SHA updates; do not hash Rust
padding or hand-write a second row serializer. An alternative exact output
inventory-byte-range digest is acceptable if it identifies count/order and uses
the authoritative encoded field bytes.

The opaque CPU result echoes scope/root/identity, the small scalar metadata,
structural version, exact row count and ordered inventory binding. Root matches
its reservation before accepting outputs. No caller can fabricate CPU completion
or substitute another inventory through an `into_parts` method. If structural
version changes before any durable mutation, return the intact captured input and
refuse/restart under a newly funded capture; never silently rebind it. An observed
change after durable burn is a fenced invariant failure, not permission to publish
an old inventory over newer state.

Checkpoint encoding continues through shared `enc::PartitionState` with a
borrowed slice of the owned rows. The authoritative Planner computes length from
the checked count without an owner scan. With no pending roll, complete state
length is `292 + 48 * count` bytes, including its 112-byte header: 340 bytes for
one row and 24,868 for 512. PendingRoll adds 48 bytes. Exact buffers have no padding.
Whole-image CRC/SHA and ShapeValidator checks remain bounded CPU work. Both burn
and final state preserve all inventory rows, lifecycle operation and config;
only the declared checkpoint-generation/revision/reference deltas may differ.

Checkpoint maintenance rejects a nonempty pending roll under the exclusive
maintenance policy. It must not serialize `None` and erase a real pending tuple.
The typed roll plan below carries that tuple explicitly.

## Small shared CPU image kernel

Rolling needs three exact immutable outputs in order: intent state, the existing
160-byte SegmentHeader, and final Active state. Introduce a typed `RollInput` and
opaque `EncodedRoll`; do not route it through fabricated checkpoint metadata or
add another serializer. Its small metadata binds the storage identity, previous
state revision/hash, L, checkpoint reference, high-water reservation, lifecycle
operation/config, structural version, current epoch and complete PendingRoll.
The roll request operation remains distinct from the catalog lifecycle operation.

Factor the existing checkpoint image stages into a private CPU snapshot kernel:
shared encoder continuation, bounded payload CRC, SnapshotHeader construction,
whole-file SHA and borrowed ShapeValidator execution. Typed checkpoint and roll
plans select their image inputs and transitions. Keep producer sorting and
checkpoint source/retry checks in the checkpoint plan. Avoid a general closure
framework, boxed per-image futures, callbacks borrowing actor authority or a
second cell encoder. The borrowed validator may stay on the CPU worker stack
across its own recorded bounded quanta, as the qualified checkpoint worker does.

Roll captures the immutable prior metadata rows and preclaims one exact derived
working array of `old_count + 1` rows. It refuses at 512 before intent. Bounded
CPU copying builds the intent inventory by sealing the exact old Active row and
adding one Preparing successor; cross-check last-seal C, sequence and byte end
against the committed source evidence supplied by the owner. The intent has
activeGeneration zero and the exact pending tuple. Preserve the checkpoint source
pin even when it names an older Sealed row.

After the immutable intent bytes are encoded and independently Shape-validated,
the CPU can reuse that derived working array for the final inventory by changing
only the reserved successor to Active. Original captured rows remain untouched
for refusal/source-binding checks; intent output bytes never change. Final state
clears pendingRoll and selects the successor. Both inventories pass the existing
whole-array validator, including uniqueness, ordering, status and terminal checks.
The header uses existing SegmentHeader::encode/decode_for and exact tuple/epoch
checks; its fixed 160-byte work fits a separate bounded quantum. All three outputs
and complete-file hashes finish before any IO intent mutation.

Intent length is `292 + 48*(old_count+1) + 48`; final length is
`292 + 48*(old_count+1)`. No producer/epoch arrays are needed for rolling. The CPU
preflight owns scope, original rows, derived row backing, all three exact output
buffers, validation workspace and tracked task resources. IO/disk/control plans
must also finish preflight before intent; CPU completion grants no durable authority.
Only the actual guarded intent publication can authorize successor creation.

## Prerequisites and tests

Independent pending-roll literals and oracle refusal cases must precede CPU/owner
activation. Reuse the shared validators; CPU checks do not replace the independent
oracle. Minimum consequential coverage:

- Ordered inventories of 1, 2, 129 and 512 rows match independent complete state
  literals/digests. 513 refuses before allocation or mutation; configured smaller
  limits and actual resource pressure return unchanged staging and source.
- Capture spans multiple turns, counts source plus destination cells, preserves
  allocation addresses and committed source generation, and excludes structural
  mutation. Stale version/foreign scope and same-count different rows refuse.
- Duplicate generations, illegal ordering/status/terminal fields, missing Active,
  missing checkpoint source and incorrect pending-roll triads are rejected even
  with repaired checksums. No row is silently filtered or sorted into validity.
- Roll intent/header/final bytes match independent fixtures, preserving every
  unrelated row and checkpoint SHA. Wrong predecessor, base, epoch, operation,
  revision and high-water reservation fail before IO.
- Full-pool pressure at each preflight stage preserves immutable source rows and
  existing owner authority. Derived-array construction, CRC, SHA and validation
  retain the 64-KiB/128-cell work bounds across terminal phase boundaries.
- Actual tracked task Closing/detach and joins return all CPU/backing credits.
  Durable mutation, SIGKILL and reconciliation are separately qualified by the
  canonical roll owner and publication chain; this primitive does not claim them.

Independent canonical-inventory assessment agrees with this separation of scalar
manifest, charged owner inventory, immutable CPU capture and maintenance exclusion.
Implementation remains pending the KAS-17 freeze release and concrete owner APIs.
