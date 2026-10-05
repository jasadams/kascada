# Borrowed reconciliation state projection — KAS-18

This is a read-only composition operand, not recovery or mutation authority.
SnapshotInspection remains the sole full snapshot/shape validator: its existing
CPU validator checks all inventory rows and pending-roll relationships before
this projection starts. Do not introduce another inventory validator or seed
producer state from this image.

Borrow the original qualified State snapshot and its accepted partition owner.
Decode its eight required fields with the existing typed iterator/decoder. Charge
16 cells per field or terminal probe, capped at128 cells per step, including
optional unknown fields. The caller yields between steps. No allocation or full
inventory copy occurs: the resulting view retains the original snapshot borrow
and an ArrayRef into its immutable, already-validated bytes. Serial inventory
iteration consumes one fixed48-byte row at a time; callers must bound their turns.

Precharge the cursor, output and simultaneous typed conversion/iteration operands
from Checkpoint memory before decoding. Retain that charge through the last view
and iterator use. Failed cursors remain failed; incomplete fields are inaccessible.
Recheck accepted scope at prepare, each step and finish. The view can be checked
against the original FileCore; that check does not establish current pathname
binding, exclusion, independent catalog authority or source replay.

Use this view to derive manifest names, import selections and checkpoint reference
comparisons. Current named-state binding, complete source replay, durable origin
and catalog authority, physical resynchronization and a linear ResumePreparing
remain separate required gates. The view cannot construct any of those proofs.

Qualification uses actual recorded state images through SnapshotInspection,
literal expected scalar/inventory values, partial-step visibility, wrong kind,
fencing and exact preflight-pressure accounting. Production activation follows
the combined recovery qualification, not these isolated checks.
