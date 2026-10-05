# Independent borrowed State projection review

Reviewed production `src/storage/reconciliation_state.rs` at
`eed0ee7d82b914ce4e8b876a51001616c1dd124b8480bf87dc9c2bbc1ef4b7f0`
and three-test source at
`257e84e05b1ec0be1461bdede8ece7ba7661e4bbf1b1e094bfdedd77bce2f773`.
No source-specific blocker found for this read-only prerequisite.

The sole full SnapshotInspection CPU shape validator remains authoritative for
validated image shape. This cursor only reuses the typed TLV decoder to extract
eight mandatory fields. Strict field order, required flags, optional-field
consumption, actual TLV EOF, sticky error and incomplete finish refusal prevent
partial views. Each field/terminal probe consumes a conservative16-cell budget,
with a128-cell turn cap. Inventory is borrowed from immutable qualified bytes;
callers must separately bound iteration and cannot infer namespace provenance
or source authority from these rows.

Original QualifiedSnapshot and owner borrows survive through the view. Accepted
scope checks run at prepare, every step, finish and view access. Exact FileCore
identity checks preserve original-pair binding; they do not prove a current
pathname. Actual cursor/view and typed temporary operands are precharged from
Checkpoint memory, and the lease survives cursor-to-view transfer until the last
view/borrow use. No second inventory validator, copied table, producer seed,
mutable owner escape or resume grant was introduced.

Independent focused reruns passed three tests on each GNU backend:
`/tmp/kas18-state-projection-independent-polling.log` and
`/tmp/kas18-state-projection-independent-native.log`. Actual recorded Stable and
Preparing images pass original SnapshotInspection first; literal scalar and
inventory values, revision/hash assertions and original identity are checked.
Pressure preserves exact pool use, incomplete/low-budget failure is sticky,
cursor fencing rejects finish, and an actual separately imported checkpoint
image tests wrong kind, foreign identity and Ready-view fencing. Cursor/view
retirement restores the exact Checkpoint baseline.

The final reruns also include a derived Stable image with an unknown optional
field9. Canonical snapshot header encoding repairs real envelope checksums; the
same full shape validator runs first. Projection consumes one additional charged
turn before EOF and returns the same literal known facts. This fixture proves
optional-field compatibility, without claiming the derived image was a recorded
broker publication. This note does not qualify a named current state, complete
source chain, independent origin or
catalog, canonical resynchronization, ResumePreparing or full recovery fit.
