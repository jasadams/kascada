# Fresh file-custody importer — KAS-18

Implemented private prerequisite; independent source review clear for its recorded scope. No source/snapshot/resume or Serving authority.
The caller must establish a fresh process, current exclusive Nonserving assignment
and root. The initial selected name is the literal partition.state; its class
is Checkpoint. After inspecting that exact imported pair, the caller supplies
a bounded sorted remaining table of names/accounting classes.
Names/classes are comparison/accounting operands, not import provenance. Never
invoke this importer on files still held by a live canonical actor.

Preparation consumes the fresh PartitionOwner; every preparation refusal returns
that exact owner and performs no open. ReconciliationCustody keeps it private,
exposing only readonly owner/directory/pair borrows. No actor/writer conversion
is available; a future qualified handoff must consume this custody linearly.

One ReconciliationCustody owns paid fixed cells (<=645), a pinned rooted directory,
accepted owner scope and a preaccepted bounded retirement task. Each cell stores
an inline <=255-byte component, its accounting class, actual metadata and either
an opened unresolved FileHandle or one sole StoredFile pair. The full configured fixed capacity (<=645) is paid before the first open,
although initially only canonical state occupies slot0. Its exact key/pair is
borrowed by SnapshotInspection. A single set_remaining_selection requires that
State snapshot to match the current owner, exact state0 FileCore and original
imported FileMetadata (length/nlink/device/inode); it fills unused
paid cells in <=16-cell turns, rejects partition.state and seals selection; it
allocates nothing. No complete-accounting fact exists before selection seals
and all its slots are imported. This avoids opening/charging state externally
and then reopening it to build an inventory. The table is copied
in <=16-cell turns after retirement is accepted; dropping a partial initializer
transfers its paid backing to that task. Retirement pops <=8 cells per turn,
dropping the actual Vec allocation before its lease. Independent existing FileCore
close tasks retain real descriptor/root/close obligations until actual close.
Disk ledgers for existing files forfeit conservatively on custody disposal; close
alone never mints removal or refunds bytes.

KAS-39 consumes the KAS-67 opaque qualification for one immutable Sealed source
only. Its existing cell can then retain the same sole PhysicalDisk independently
of a descriptor, with a read-only exact rooted reopen and private bounded OpenPin.
The owner, backing and original retirement remain unchanged; all other cells keep
the StoredFile pairing above. See [the one-file seam](retained-sealed-reopen.md).

Import visits the selected table sequentially. Each name is opened exactly once
with the existing rooted no-create regular-file API; the returned handle is put
in its cell before metadata admission. Actual helper FileMetadata supplies length,
nlink, device and inode. Require nlink1, and compare observed inode pairs against
prior cells in <=16-cell turns. Duplicate inode or inconsistent/missing file is
sticky failure. The helper remains authoritative for regular-file checking.

After metadata, reserve the exact observed extent/object in its supplied disk
category, bind the precharged FileIdentity and retain immediately into the sole
StoredFile. Opaque index keys contain a custody nonce; aliases borrow this pair
rather than reopening it or copying a PhysicalDisk. There is no mutable pair or
ledger escape, no writer field and no conversion to initial PreparedPartition.

Cancellation, pressure or damage makes the importer Failed and retains all prior
pairs plus any opened unresolved handle/metadata. No further import retry or
complete-accounting fact is emitted. An unresolved file is explicitly not a
charged ledger; ordinary writes stay disabled. Refusal before all selected files
are accounted cannot silently admit a partial inventory. Import/drop itself does
not issue ordinary write permission. Completing the table means accounting only,
not that snapshot/source/provenance or namespace resynchronization has succeeded.

Read-only imports may obtain subsequent bounded IO/disk credits before any storage
mutation; no cleanup/publication is implemented. Existing IO tasks own their
accepted operations through interest loss. The caller retains custody while
snapshot/source validation borrows it. Constructor/import futures expose actual
size-backed memory charges; the caller's tracked task/execution funding is separate.
Whole645-file admission is not promised: real Native/FD/object ceilings may refuse.
No quota increase, speculative fit claim or ledger refund from descriptor close.

Preparation only allocates an empty fixed Vec and initializes the single state
cell before launching its fully preclaimed retirement task. Fallible launch has
no FD/ledger or bulk initialized cells; refusal returns the exact healthy owner.
Backing co-owns allocation/lease even on that bounded rollback. Partial selection
initialization occurs only after the task is accepted. Each import/selection
future is an exact sizeof-backed PaidRun: its work field retires before its lease.
Pre-poll memory refusal leaves custody unchanged; entered operations use sticky
Failed quarantine until full successful completion. Existing-file disposal keeps
retained disk counters charged while releasing transient identity/backing refs.

The closed importer profile requires cooperative_bytes>=65536 and
cooperative_records>=128, matching the reader pipeline. Smaller accepted config
profiles return the exact owner before funding/tasks/opens. Fixed work bounds
therefore do not silently override a smaller configured quantum.
