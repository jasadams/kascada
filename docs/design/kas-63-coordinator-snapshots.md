# KAS-63 coordinator snapshots and replacement lifecycle

Status: implemented for canonical qualification; focused Native/Polling evidence
passes. Final affected matrices and independent staged-diff review pending; see
[current acceptance map](../evidence/kas-63/README.md).
Ticket: https://trakkt.app/issues/KAS-63. Base:
`8e21f81374f0dfefbc8840559b5e2ff8d2f89194` (fetched main, PR46).
Read current ticket, comments and relations; KAS-62 is complete and KAS-25 remains
downstream. Instructions: AGENTS.md, CLAUDE.md, feature implementation role,
.claude/{team,build-test}.md, docs/{backlog-fast,CODING_STANDARDS,goals,architecture,mvp,planning}.md,
current remaining-work plan/tracker and canonical backlog-fast skill. Signing is
retired and there is no automatic elapsed-time stop.

## Outcome, ownership and prerequisite evidence

Produce complete coordinator snapshots at an exact committed canonical seal,
restore the sole charged owner from that snapshot before later-command replay,
and safely replace internal source history without losing offsets, generation
floors, expiry tombstones or exact fence receipts. No protocol/client capability
is added. KAS-62's [integrated map](../evidence/kas-62/README.md) supplies the
reviewed live/genesis-recovery baseline; its original Polling age-roll timeout
remains UNKNOWN, not fixed by this work.

The append actor remains the sole authority. CPU jobs encode/validate paid bytes;
they cannot publish a checkpoint or grant deletion authority. Partition state,
checkpoint reference and canonical source seal determine the recovery boundary.
Local shard ownership is separate from future distributed leadership.

Reviewed owned implementation files (extensions are recorded below):
`src/buffer.rs` (paid bounded byte initialization),
`src/io.rs` (two-phase close-observer admission),
`src/storage/internal_reclaim.rs` (private checkpoint-child disposal lane),
`src/storage/append/driver.rs` (gated atomic install and bounded lane dispatch),
`src/storage/reconciliation_custody.rs` (qualified internal recovery disposal),
`src/storage/snapshot_inspection.rs` (bounded recovery input initialization),
`src/coordinator/{owner,snapshot}.rs`, `src/coordinator/mod.rs`,
`src/cpu/checkpoint.rs`, `src/codec/storage_encode.rs`,
`src/storage/append/{checkpoint,roll}.rs`, `src/storage/replay_workspace.rs`,
`src/storage/replay_checkpoint.rs`, `src/storage/source_replay{.rs,/coordinator.rs}`,
`src/storage/recovery.rs`; narrow internal lifecycle additions in
`src/storage/{segment_inventory,retained_object}.rs` and existing canonical
publication/namespace accounting only if required by the reviewed design.
Tests: corresponding checkpoint/recovery/lifecycle test modules, independent
Python coordinator/storage oracle and frozen snapshot fixtures. Documentation:
this note and one `docs/evidence/kas-63/README.md`. No user-log retention change.

## Historical starting surface and consequential gaps

The frozen v1 codec already defines a 16-byte snapshot header (commandOffset and
entryCount), unique bytewise-encoded-key ordering and typed values. Generation
and GroupState partners are mandatory; offsets include expired tombstones; fences
include original source generation/sequence/end/commandOffset/sealC. Existing
SnapshotScan/ShapeValidator and Python coordinator model validate those semantics.
They do not capture or restore the actual charged owner.

`cpu/checkpoint.rs` currently encodes coordinator as `&[]`.
`replay_workspace.rs` and `replay_checkpoint.rs` accept only an empty coordinator
field. `append/checkpoint.rs` and `append/roll.rs` refuse coordinator owners;
`recovery.rs` admits only a genesis coordinator checkpoint. These guards remain
until complete restoration and publication are qualified together.

The owner stores immutable row roots ordered by stable group slot, not frozen
snapshot key order. Some initial group values are scalar representations rather
than borrowed typed bytes. Fence receipts resolve canonical coordinates after
sync. A byte dump of rows or iteration over only public lookup APIs is incomplete.

Canonical checkpoint capture already drains accepted work, pins the precise source,
captures rows cooperatively, runs bounded CPU encoding, burns generation intent,
publishes immutable checkpoint then final state, and preserves actual displaced
file/close custody. However it retains up to 128 old checkpoints and copies the
entire source inventory. Existing retained-object machinery proves physical close
and supports reopen; it has no implemented authoritative-prefix exclusion/unlink
operation. Simply enabling snapshots cannot bound repeated lifecycle history.

## Proposed capture and restore

1. Preclaim a snapshot job, exact representation/cursor/output/sort credit and a
   pin to the committed root at the drained seal. Capture all groups (both typed
   partner rows), offsets including masked/expired entries, and fences including
   resolved receipts. Never sample a new clock, operation or generation value.
2. Produce canonical encoded keys and exact typed values using bounded cursors.
   Sort paid descriptors on CPU by complete encoded key; use bounded merge steps,
   not a shard-local unbounded sort. Serialize initial scalar group states exactly.
   Enforce the existing 16 MiB snapshot staging ceiling across the whole checkpoint
   and simultaneous temporary representations; pressure may safely refuse earlier.
3. Carry coordinator bytes through the existing typed CheckpointStaging/CPU image
   and exact publication context. commandOffset must equal captured C-1, with
   complete source position in the outer checkpoint and original fence coordinates
   inside each fence value. Publication must still match inventory/root boundary;
   cancellation or lost results preserve accepted custody and cannot grant success.
4. Recovery validates the complete snapshot on the bounded CPU path, then builds
   one fresh paid owner root incrementally from its typed records. Rebuild stable
   group slots/count leases/member accounting and fence receipt provenance;
   validate persisted group-to-bucket mapping and all partner/linkage constraints.
   Expose neither an incomplete root nor Serving. Install pending=committed only
   after all entries qualify; replay commands strictly after the exact seal using
   the existing reducer. Older retained bytes still receive structural validation.
5. After durable publication, a paid snapshot-backed root may replace the live
   committed representation only if it still matches that exact root/frontier;
   keep old query pins valid and retire old command-backed roots cooperatively.
   This bounds memory retention of historical command frames without changing
   logical state or pretending that snapshot durability itself expires offsets.

## Required replacement and reclamation boundary

The lifecycle must use the existing canonical state authority, not an extra journal.
At a seal in a surviving source, capture the complete snapshot and preplan a state
revision that advances internal L and excludes only a sealed prefix wholly covered
by that snapshot. Keep the checkpoint's own anchor source in inventory. Final state
publication must bind exact checkpoint hash/C/source and the surviving inventory.
Do not exclude the active source, an anchor source, or bytes still required by an
unresolved publication/recovery intent. Repeated checkpoints must also retire old
checkpoint objects safely rather than eventually exhausting the 128-file vector.

Preclaim the close observer and disposal custody before durable authoritative
exclusion; only successful durable exclusion authorizes namespace removal. Retain
the live canonical FileHandle while verifying the exact named inode/root binding,
calling `IoAdapter::prepare_orphan_unlink`, and completing unlink plus directory
sync. Retain the resulting NamespaceRetirement. Then drain/drop actual read/capture
aliases and canonical handles, await the actual PhysicalCloseWitness, and refund
only through `PhysicalDisk::confirm_removed` with both witnesses for that same
descriptor incarnation. Namespace removal alone does not release object/byte charge.
The existing executable sequence is `src/io/publication/tests.rs` around line979;
it also proves that a witness pair for one object cannot refund another object.
A dropped handle, checksum, receipt-shaped scalar or returned snapshot bytes is
never sufficient. Retain paid physical/namespace custody across cancellation,
unknown publication, failed close/unlink/fsync and shutdown; fail closed rather
than refunding absent proof. Crash recovery must reconcile excluded-but-present
objects without importing them as required inventory or double-refunding charge.

The missing internal exclusion/disposal integration is required and authorized
within KAS-63. Existing low-level unlink/directory-sync, close-observer and matching
namespace/physical-accounting primitives support it; this is not a requirement to
build general user-log retention or a new disposal framework. Keep the integration
internal-only and preserve all completion criteria. Raise scope only if a concrete
additional foundational prerequisite is discovered, not merely because this owner
integration does not yet exist.

## Bounds, refusal and evidence plan

Preserve existing 64-group/65536-offset/1024-fence/1024-member aggregate ceilings,
36 root custody cells, 32 mailbox cells and paid per-proof replay admission.
Capture/restore must reserve before allocation and yield within the existing
owner 64-cell/192-edge/131072-byte turn budget; byte copies use <=65536-byte steps.
CPU sorting/shape/CRC/SHA work uses bounded existing workers and exact output limits.
Disposal handles a bounded object set per turn; no hidden history scan or destructor
walk, new background retry loop, stack-size increase or quota expansion.

Refuse wrong identity/bucket, required unknown version, malformed/duplicate/out-of-order
keys, missing partners, impossible floor/state, invalid source references and excess
capacity before publishing/restoring authority. Partial restoration drops through
funded bounded retirement. Unknown accepted outcomes fence mutation and retain
custody until canonical recovery resolves them. Offset expiry preserves original
commit time/version/tombstones; clocks never accelerate expiry during restoration.

After architecture approval and implementation, qualify:

- Independent frozen snapshot bytes and Python normalized model against actual
  live capture and real close/reopen; every group/offset/floor/operation/member/fence
  field, masked/expired offsets, initial and terminal groups, encoded partition order.
- Snapshot plus later commands, multiple rolls/replacements beyond historical
  cache limits, exact surviving source/anchor correspondence and no genesis need.
- Actual canonical delay/failure/lost/reordered result/cancel tests at snapshot,
  intent/final-state, close, unlink and directory-sync boundaries on Native/Polling;
  restart at each durable boundary. Supplied-authority and catalog-backed evidence
  are labelled distinctly; no real-client or physical-power-loss claim.
- Held query/read/capture pins, max-shaped state/pressure, partial restoration,
  retirement/refund and namespace/disk conservation, repeated lifecycle boundedness.
- Foreground queued fmt, locked all-target check `-p kascada`, project Clippy,
  focused tests then final affected integrated matrix on both drivers. Use fresh
  `/tmp/kascada-kas63-target` only inside queued commands. Poll every process to exit.

Completion requires complete restored state, durable exclusion before reclamation,
actual close/namespace evidence, measured bounds, independent final architecture/
failure review and green delivery checks. A snapshot codec or a passing happy-path
restart alone is not completion. No checks have run at this discovery boundary.

Rejected alternatives: empty coordinator checkpoint payload, removing refusals
before restoration, SQLite state journal, replaying discarded genesis from an
unbounded hidden cache, source deletion on snapshot CPU success, hard-coded groups,
generic snapshot framework, and deferring lifecycle correctness after activation.

## Implementation choices recorded during integration

Snapshot ordering uses at most64 group slots with one encoded-length/ID comparison
per cooperative turn (<=65534 input bytes). Offsets already sort within each stable
slot, so walking their runs in that permutation needs no large descriptor sort.
This is a smaller bounded alternative to worker sorting the entire snapshot.
Raw member/offset payload copying uses <=65536 bytes per turn. All newly large
output/input/validation buffer initialization is incremental or on the existing
CPU worker, with allocation credit before uninitialized storage and no readable
slice before complete initialization. The narrow buffer primitive owns cancellation
and deallocation; it is not a snapshot framework.

Inventory row slot identity is separate from mutable backing position. Issued keys
continue to bind inventory nonce, immutable slot and generation; generation lookup
checks all three. A checked monotonic next-slot counter never recycles IDs after
prefix retirement. Reserved roll structural position remains private to its exact
inventory transition. This representation change also receives ordinary user-log
inventory/roll regressions. Prefix compaction preclaims backing/custody, moves rows
cooperatively and installs the complete sorted surviving array under sole actor
ownership; it must not expose a partially compacted authoritative inventory.

The fixed internal disposal lane preclaims at most two exact objects per checkpoint:
replaced checkpoint and at most one oldest sealed source. The first surviving
source sets new L; the exact checkpoint anchor may be later in that suffix and
must survive. Larger inherited inventories make bounded one-cut progress per
checkpoint. Source reopen, unlink/helper/descriptor admission and unclaimed close
observer references occur before publication. Only after every fallible admission
finishes does the sole actor validate distinct controls/availability and claim the
whole lane without yielding. Any partial claim is retained in the failed accepted
outcome through owner retirement; it never becomes a dropped reversible claim.
Post-publication retirement consumes only accepted capabilities and waits actual
namespace+close witnesses. No helper or descriptor pressure can arise from a new
post-success disposal admission. Automatic internal snapshot-before-next-roll and
truthful control-only roll refusal must preserve progress without an idle retry loop.

Recovery uses the same private physical-removal implementation through opaque
capabilities minted only after complete source/seal replay and Stable synchronization
of the current named state/checkpoint. The authority pins the exact qualified
FileIdentity instances, root/storage identity and hashes. Eligibility precedes
reopen and is repeated before observer claim: only older checkpoints below the
manifest high-water (excluding its required checkpoint), or source generations
strictly below the first surviving authoritative source qualify. Unproven/future
artifacts remain closed and paid. Reopen requires exact imported named metadata,
one namespace link, and rebind of the original actual-close witness; cancellation
retains the entry's stored file, ledger, preparation or accepted disposal state.
Owned paths include `src/storage/reconciliation_custody.rs`, recovery.rs and the
narrow append facade adapter in addition to the paths recorded above.

Automatic internal roll uses the same actor checkpoint stages with an absent
external reply slot when two source rows already exist. It checkpoints one oldest
source only if the committed command anchor has advanced beyond it, waits accepted
retirement, and then resumes the pending roll. A control-only successor parks the
roll rather than generating no-progress checkpoints. Explicit internal roll at two
sources returns reversible Pressure until a replacement checkpoint retires a row;
ordinary user inventory limits/retention remain unchanged. Coordinator activation
refusals remain until independent review of this complete path.

The accepted checkpoint retirement also carries the exact excluded SegmentKey
(inventory nonce, immutable slot, generation). Immediately after successful atomic
install the actor clears only equal read/maintenance/previous-roll scalar close
responsibilities: the accepted removal lane now owns their actual file+ledger
custody. A read already in flight still owns its real alias and delays actual
close; clearing its redundant scalar responsibility cannot refund it. This avoids
looking a removed key up after a drain advanced the snapshot anchor or a read
selected the old source during checkpoint CPU/I/O. Capture-step Pressure is a
reversible prepublication refusal just like dispatch/CPU pressure; automatic work
parks until external activity instead of fencing the actor.

Additional owned qualification paths are `src/io/close_tests.rs`,
`src/cpu/checkpoint/tests.rs`, coordinator_recovery_tests.rs and
`tools/coordinator_lifecycle_oracle.py`. The latter independently reduces every
input plus actual receipt into complete values and compares both live and actual
reopened projections; it explicitly does not claim independent seal decoding.

Live-root rebase is required in addition to physical history reclamation. The
captured snapshot carries the exact original immutable root and canonical group
permutation. The existing Restore parser constructs a fully paid replacement root
before publication, sharing logical group/offset count-credit ownership while new
ID/value slices point only at the snapshot. Count-credit owners are leased shared
objects so old query pins keep counts alive without double-counting replacement
rows. Old-to-canonical group mapping plus bounded offset binary search provides
exact logical identity; there is no second command fold. Final root controls and
both pending/committed references are reserved before publication. Internal
checkpoint gates new coordinator admission while existing accepted commands drain;
installation checks exact original root identity/version and storage C/source
boundary, then swaps the prebuilt roots without allocation only after durable
canonical publication. Unknown outcomes retain both old and replacement custody;
old query pins retire by the existing bounded root worker. Pool ceilings/36 roots
remain additional pressure bounds, not a replacement for this rebase requirement.

Rebase preserves original live group slots. Restore first parses canonical snapshot
order with the captured permutation, then a second preclaimed bounded row backing
copies one row per turn in original live order using its inverse permutation and
bounded offset binary lookup. Offset identities are recreated with ORIGINAL slot
keys and shared count credits; fences retain exact snapshot coordinates. Both row
backings, new identity/count controls, source/reference representations and final
root controls count toward whole checkpoint staging admission before publication.
The rebase basis additionally binds the exact capture-produced immutable buffer
allocation/range, preventing arbitrary same-version snapshot substitution. A NEW
Count::Members lease is reserved for the snapshot-backed State::Record even when
its content equals the old native representation. Only temporary/candidate rows
aliasing those exact same snapshot bytes share this new member lease. Thus old
query pins and snapshot rows both count toward the1024 retained-representation
limit, and inability to retain both is reversible prepublication Pressure. BOTH
byte representations remain charged.

Final phase order is capture -> existing complete CPU checkpoint/snapshot validation
-> `CheckpointRebasing` parser/reorder -> canonical publication -> atomic installed
storage/root state -> accepted disposal/retirement. The exact intermediate shared
buffer and root/permutation basis persist unchanged across validation. Restore
receives the remaining whole-checkpoint staging budget after encoded input/output/
scratch/arrays/capture representations. Its fixed Source/two-row-backing/cursor/
root footprint is checked prospectively before any such allocation, and each row's
identity/count/reference cost is checked before allocation. Shared immutable
buffer control/reference charges are included explicitly. Existing old raw native
backing remains fully funded under its original Coordinator/Native leases while
query pins survive; new snapshot bytes are counted once in the simultaneous
staging footprint. `src/shared.rs` exposes the exact allocation admission layout
already used by LeasedArc::try_new so these costs use authoritative control/reference
sizes, with unchanged budget semantics. This is a narrow owned-path extension.

Qualification-only owned additions: coordinator_snapshot_tests.rs contains separate
publication, capture/admission-pressure, detach/shutdown, held actual read alias,
and checkpoint/source unlink/directory-sync cases. readback.rs adds a fixed pause
inside its already size-funded source scan future, so tests can hold a real source
pin across exclusion. io/publication.rs exposes fixed injected unlink/directory-sync
errors to the existing real helper; internal_reclaim.rs consumes a one-shot test
selection during ordinary preclaim. These hooks neither replace storage results
nor grant exclusion authority. The real crash-child case retains excluded files
through an unknown final publication outcome, then requires complete canonical
Stable qualification before recovery cleanup. Its host oracle independently walks
actual multiple source generations and predecessor/global sequence continuity.

Post-inventory owned qualification extensions: `src/storage/append/metadata_chain.rs` records actual returned publication syscall stage/errno in a test-only owner-local observation; `src/storage/recovery/tests.rs` preserves the missing-required-snapshot negative with precise Source(Damage), zero logical counts and unchanged namespace bytes. `src/storage/internal_reclaim.rs` records actual exact-identity namespace completion/failure and held source charge in test-only owner-local observations. These observations authorize no operation. A post-validation/rebase pre-publication actor gate qualifies funded-candidate cancellation and refund. Frozen initial inventory (both backends: 580 pass,15 fail,3 external timeout,4 ignored) is retained; fault tests previously accepting any error are not counted as boundary evidence until exact stage/errno is proved.

Reviewed shared descriptor boundary extension: `src/disk.rs` permits `PhysicalDisk::rebind_closed` for unchanged Temporary as well as Log custody, preserving exact old-close witness, distinct new control, same root, no old or candidate growth obligations and no pending destination. This grants no namespace authority; qualified final exclusion plus exact named metadata remains mandatory in the canonical recovery adapter. Catalog and other classes refuse. Actual close/reopen, admission rollback, wrong witness/root/incarnation/growth/destination and last-alias accounting are qualified by the focused disk test alongside retained Log regressions. Fixed state-retirement and source-removal domains now progress independently; a pinned excluded source cannot postpone unrelated displaced metadata refunds. Test fixture accounting explicitly includes its persisted272byte Catalog creation intent and the captured one-source preoperation baseline.
