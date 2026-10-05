# Fresh full-source replay — KAS-18/KAS-19

Status: composition design, not an implemented source reader or recovery issuer.
The semantic group and private workspace prerequisites do not grant authority.

Exact Preparing reconciliation after process death needs one fresh source reader.
Start from the retained initial generation and an empty producer/epoch projection;
do not initialize from the checkpoint being verified. Cropped retention prefixes
require independently qualified seed provenance and remain unsupported in this
first slice. Live recovery requires a separate linear custody handoff; it cannot
reopen files while an old Core still owns their physical ledgers.

Initial broker time is not necessarily zero: empty preparation persists the
durable CreationIntent.broker_time. Bind origin epoch/time to independent durable
creation/catalog evidence, then initialize the private scalar projection from
that origin. The checkpoint under comparison cannot supply its own seed. Without
origin provenance, full fresh-source qualification remains unsupported.

Read bounded named state/checkpoint images under exclusive root and current
reconciliation ownership. Validate state identity, revision/H, complete inventory,
pending triad and current checkpoint hash using existing codecs. The sole
namespace scanner supplies exact known-name presence and bounded retained
checkpoint candidates. Candidate discovery never selects an anchor or grants
import rights. Complete read-only classification precedes any cleanup or resume
publication.

Each inspected inode gets one canonical FileCore/physical custody entry. Stat
its actual regular-file identity, nlink and length; aliases use the same entry.
Bind category/object/extent accounting once before admitting new storage writes.
Malformed or unexplained files remain retained and fence reconciliation. Merely
closing an imported file cannot refund its physical bytes. No temporary duplicate
ledger may be minted for a checkpoint source already present in the inventory.

Stream from header/ordinal/physical offset0/160 through the expected complete
Sealed terminals. Preclaim bounded frame buffers, parser/Native LZ4 workspace,
the private projection and every simultaneous operand/result/control layout.
Use owned rooted no-create IO and the existing incremental Native Stored and
FramingScan validators. No whole-journal read, owner-blocking syscalls, unchecked
forward search or second Native parser. Bind each validated summary to the exact
immutable frame range that was read; Producer-mode append proofs cannot stand
in for that Stored-source binding. Validation workspace may run off-owner;
mutable serving partition state never does.

Carry semantic producer/epoch/time projection and global group sequence across
segments while resetting frame ordinal/physical position. Release group effects
only after full framing and semantic seal validation. Apply chronological
effects with persistent capacity at every transition, bounded shifts and a
private applying/failed phase. A partial or failed projection supplies no proof.
Sealed rows must match exact terminal length/end/C/sequence. Preparing successor
inspection permits only absent or the exact recorded160-byte header; unrelated
Active/missing Active or conflicting contents fail closed.

Stop at every checkpoint's exact generation/byte/group position. Require a
complete group boundary and compare every producer state/retry, ordered epoch
projection, broker time, C and source position against the existing decoded
checkpoint. L comes from independently bound retention state; no truncation or
pruning is inferred from C. Verify coordinator absence for this storage-only
scope. Continue with the same projection after comparison. A retained Sealed
checkpoint source remains valid when the final successor is header-only.

The resulting private SourceChain evidence retains exact state/checkpoint bytes,
hashes, named file custody, source terminals and projection provenance. It still
does not mint ResumePreparing. Current durable assignment/lifecycle authority,
named-state predecessor binding and actual file/name/ancestor resynchronization
must independently qualify before that linear mutation capability is issued.
Guarded final-state publication uses the existing canonical metadata machinery.

Qualification needs actual multiroll/retained-checkpoint files, exact complete
prefix comparisons and repaired shape/hash/CRC mismatches; missing/conflicting
Active/Preparing/foreign candidates; admitted cancellation/Closing/pressure with
real joins; and process-kill replay. Final source-freeze constrained qualification
comes after integration. Pure kernels and host fixtures cannot complete this gate.
