# Independent fresh accounting custody source review

Reviewed production `src/storage/reconciliation_custody.rs` SHA256
`af192e35b581d4bb3c65e9909513857376cd94f5563b83b98c1546416f2b5063`
and tests `2f31563e48c9b1c140359ab93802011bbb6eecac18df5329f99898882b846a54`.
Verdict: source clear for the private fresh-process selected-file accounting
prerequisite. This is not whole-manifest qualification, fresh recovery, resume or
Serving authority, and it does not authorize importing a live actor's inodes.

Preparation consumes the sole fresh Nonserving owner; refusal returns that exact
owner and performs no open. The importer exposes immutable owner/directory/pair
borrows and nonce/index keys, with no mutable owner, ledger or actor handoff.
Capacity1..645 and rooted directory assumptions are checked before opening. One
canonical partition.state cell is initialized; the accepted retirement task
exists before any open or selection-copy yield. Failed preparation can synchronously
dispose this single unopened cell without a large resource-alias loop.

Backing owns its actual fixed Vec before its lease. Custody Drop moves backing,
owner, directory and accepted scope into the private retirement control instead
of synchronously dropping all entries. Retirement pops at most8 cells per turn;
the allocation and its credit travel together until disposal. Descriptor close
remains delegated to existing independently funded canonical FileCore close jobs.
Actual inferred PaidRun layout is charged before polling; work is declared before
its credit, so cancellation disposes its full inner future first. The narrow
structural pin projection cannot move or replace that future. Retirement task,
shared control/reference, scope and directory aliases use existing funded APIs.

State imports once through rooted no-create regular-file IO and actual metadata.
The returned handle is stored before subsequent metadata/disk admission. A
separate qualified State snapshot must validate the same accepted owner, match
this exact state FileIdentity, and have metadata equal to the recorded import
observation before remaining selection can begin. Selection uses the same paid
backing, rejects state duplication and invalid/nonascending names, and copies at
most16 entries per turn without allocation. No complete selected-accounting fact
exists until selection seals and all selected entries import successfully.
Selections/classes remain caller operands; this gate does not itself prove that
the caller selected every file described by the state or namespace.

Each import verifies accepted ownership before ledger binding, requires actual
nlink1, and compares inode/device against earlier observations at most16 rows
per turn. Only the exact observed extent is claimed, then immediately bound to
the same canonical FileIdentity and retained with its FileHandle. Pressure,
damage or cancellation after entry latches failure, preserving prior pairs and
any unresolved opened handle/metadata. Unresolved handles are explicitly not
charged disk ledgers and cannot make accounted true. Existing disk disposal
forfeits conservatively: closing alone is not physical removal or a disk refund.

One source finding was corrected before clearance. Configuration permits
cooperative budgets as small as1, while the initial importer unconditionally
used16-copy/probe and8-retirement turns. The corrected preparation rejects
profiles below64KiB/128cells before allocation, task creation or open, returning
the healthy original owner. The new test covers each small dimension separately
and requires unchanged Checkpoint usage and zero imported disk charge.

Independently reran nine focused tests each GNU backend; both passed9/9:

```
KASCADA_TEST_DRIVER=polling cargo test --lib storage::reconciliation_custody:: -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib storage::reconciliation_custody:: -- --test-threads=1
```

Complete independent stdout/stderr are
`/tmp/kas18-custody-independent-polling.log` and
`/tmp/kas18-custody-independent-native.log`. Author qualification/logs are adjacent.
Tests use a fresh host copy of recorded actual state and simple files expressly
for accounting, not semantic journal/checkpoint truth. They check independent
host metadata, exact extent/object charges, identical borrowed pair/foreign key,
retained physical usage after close, prepare refusal/owner reuse, disk pressure
after open retaining unresolved custody, malformed selection/missing file,
symlink/directory/hardlink refusal, entered-open cancellation and final actual
Foundation joins. Partial maximum selection stops at16 copied cells before its
first yield; full645-cell selection copies under remaining Checkpoint pressure
without opening the other644 files. It does not prove645 simultaneous imports
fit Native/FD/disk budgets.

The duplicate-inode scan is source reviewed; hardlink tests reject nlink2 rather
than isolating that scan's duplicate branch. Cancellation tests enter accepted
open and observe eventual task/FD/memory joins, without a held syscall witness.
Importer-specific Closing, helper/owner panic and held-operation cancellation
remain qualification gaps. Byte/namespace immutability and fresh exclusive
assignment are caller premises; metadata/identity binding does not establish
them. Full source/snapshot selection, named-current state and ancestor/all-file
resync, linear Preparing resume and remaining publication are still required.
No KAS-18 completion, L2 compatibility or KAS-32 architectural-audit claim follows.
