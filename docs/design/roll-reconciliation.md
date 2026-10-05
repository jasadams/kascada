# Exact Preparing roll reconciliation — KAS-18

Status: prerequisite design, not implemented recovery or Serving. The canonical
roll writer is being qualified; restart-to-actor reconstruction belongs to KAS-19.
CreationGrant and prepare_empty describe initial generation1/checkpoint2 only.
They cannot authorize a later Preparing successor.

## Authority and custody

An owner-private, linear ResumePreparing capability must be minted from an exact
persisted PartitionState plus current assigned root/owner authority and actual
resynchronization barriers. Its declaration binds storage identities, whole-state
SHA, state revision, H, complete inventory digest, pending operation/old/new/base/C,
configuration/catalog lifecycle, unchanged checkpoint reference and the qualified
terminal source. H, filenames and a caller boolean are insufficient authority.

Before mutation, rooted no-create inspection reads bounded state/checkpoint
images and metadata for exact known files. Off-owner borrowed validation verifies
the pending triad: active0, final retained Sealed predecessor and one Preparing
successor. Validate full checkpoint hash and exact committed prefix projection,
including a retained Sealed checkpoint source, against a qualified source chain.
A terminal seal's isolated bytes do not prove rolling CRC or source membership.
Retained live qualified custody could supply those exact source proofs only after
a linear recovery handoff is implemented. Currently the driver fences its owner
on exit; failed maintenance outcomes remain private and retire with the Core.
There is no supported transfer of its canonical file/ledger pairs or qualified
history into a reconciliation owner. Reopening those inodes while their original
custody survives would duplicate ledgers and is prohibited. A fresh process
requires the bounded source-chain verifier and physical-ledger import. Neither
route is implemented; neither fabricates empty initial-partition evidence.

Read-only snapshot inspection binds copied bytes, shape, identity and hash. It
does not establish that its FileCore is the current canonical partition.state
pathname, exclude concurrent inode mutation, validate full source replay, or
restore reducer state. Capability minting requires exclusive reconciliation
ownership and exact named-state binding through the retained FileCore and guarded
state predecessor, in addition to the source and resynchronization proofs.

Each inode has one canonical FileCore/PhysicalDisk pair. Reuse an existing pair;
otherwise open once, measure real length/nlink through the helper and preclaim its
actual retained physical category/object/identity before new storage admission.
Aliases of the same source (terminal and checkpoint anchor) share that pair.
Imported state and sources remain charged on ambiguous outcomes. A conflicting
or missing inventory-Active object is damage. It cannot be repaired from H.

## Bounded namespace qualification

The current inventory_directory primitive permits six exact names, appropriate
for initial preparation. A multi-segment partition needs a manifest-derived
bounded namespace plan. Preclaim a sorted exact-name table for at most512 segment
rows,128 already-qualified retained checkpoint objects plus the current checkpoint,
one state and three exact operation temporaries (645 names), plus a fixed presence mask and scratch. Root
intent/producer-authority objects reside outside the partition directory.
Retained checkpoints not described by state require qualified provenance supplied
by live canonical custody/history. State alone does not supply all old checkpoint
names. A fresh process cannot assume this 645-name table is durably available.
Read-only candidate classification and replay may later establish retained artifacts,
but cannot assign active authority; that provenance/handoff design belongs to
KAS-19. Fresh-process resume remains unsupported until those proofs exist. A
discovered checkpoint name is not permission to import it. Unknown, duplicate, oversized or foreign names fail closed.

Use an independent rooted directory cursor, one preaccepted tracked task/helper
program and FD-close obligation. Each helper turn consumes at most eight entries;
binary lookup uses at most ten bounded comparisons per name. Names are bounded
single components, byte scratch and all controls are preclaimed. Preserve the
cursor through serial turns, reuse accepted helper capacity, and close it before
terminal completion. Do not turn this into an unbounded list/walk API.

## Complete reconciliation plan

All read-only classification precedes cleanup or publication. Preclaim the fixed
existing-file resync plans, any exact-orphan unlink plus actual-close observers,
header-if-missing publication, guarded final-state replacement, all disk plans,
output/control/task layout and current-state observer before the first mutation.
The existing serial reconciliation helper can qualify three files per accepted
plan; multiple fixed plans may run serially using the shared sync pool. Its
namespace witness alone grants no semantic permission.

After actual state/source/checkpoint/ancestor barriers and accepted-authority
validation, mint ResumePreparing for the recorded generation. If the successor is
absent, create its complete160-byte header exclusively under that capability. If
present, require exact identity/base/predecessor/header bytes and resync it; never
replace a mismatching candidate. The successor epoch is the qualified last predecessor seal's leader epoch, which
was the writer's assigned epoch at the original roll boundary. It is neither the
predecessor header's historical creation epoch nor a restart owner's newer epoch.
Require an existing header to match that target exactly; create a missing header
with the same target. Current durable assignment must authorize an epoch at least
that target. A later leadership EpochStart belongs to the subsequent qualified
handoff. This policy requires full-source/terminal validation before execution;
reading an isolated seal or trusting the caller's epoch is insufficient.

Publish the stable state through the same guarded metadata machinery. Preserve
L, C, producers/epochs and the checkpoint reference. Retire displaced state only
with exact namespace displacement and actual last-FD-close witnesses. Uncertain
cleanup/publication retains every attempted artifact and ledger and fences the
owner; only provably unattempted plans refund their reservations.

The supported choice is exact resume. Abort is not a fallback to initial creation,
a decrease of H, or deletion of unexplained files. A durable abort transition and
its orphan policy need their own authority/barriers before being supported.

The result is qualified storage reconciliation evidence and owned files/ledgers.
It cannot claim a runnable recovered Core until KAS-19 reconstructs committed
reducers, history/source keys and current authority and performs its canonical
handoff. Qualification must cover absent/exact/conflicting successor, repaired
CRC/hash inconsistencies, foreign names, missing Active, actual Closing/full
post-admission pressure, dropped interest and real SIGKILL boundaries. Process
kill retains kernel page cache and is not power-loss evidence.
