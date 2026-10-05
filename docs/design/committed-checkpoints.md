# Exact committed checkpoints — KAS-17

Status: implementation in progress, 2026-10-04. This extends the canonical
KAS-16 actor below Serving. Full restart recovery is KAS-19; segment rolling is
KAS-18. No source-segment, checkpoint or coordinator reclamation is activated.

The shard owns current manifest authority separately from immutable creation
evidence. It tracks the state revision/hash, shared generation high-water,
checkpoint reference, inventory and a structural namespace version. A single
maintenance operation excludes roll, L changes and other manifest replacements.
An append advancing C does not change that structural version.

## Capture and ownership

A checkpoint request has bounded mailbox, terminal, SnapshotJobs, operation and
staging credits. Before capture, the actor drains its accepted flight and
collecting group through the existing sync and deterministic commit path. It
temporarily holds new native admission. Funded linear producer and epoch capture
guards prevent mutation during copying. Copying scans at most128 cells and64KiB
per turn and captures committed rows only, including all five modular retry
ranges, activity revisions/times and epoch lookup entries. Projected effects and
speculative broker time are excluded.

L, C, source generation/group/seal end and durable broker time belong to one
known committed seal. The source descriptor and physical inventory stay pinned.
After the immutable capture is complete, append may resume. Sorting, shared
payload encoding, shape validation and checksum/hash passes use charged owned
inputs on the typed CPU path, with bounded steps. No borrowed mutable table or
second serializer crosses to a CPU worker.

## Durable publication

Before the first namespace mutation, all exact encoded buffers, three rooted IO
plans, temporary/destination physical claims, predecessor pins, close observers,
completion cells and task representations exist. Oversized backing must never
become padding in a published file. The current single-segment state is340 bytes;
checkpoint length is224 +12E +36P +32R, with R at most5P.

The actor holds one exclusive maintenance slot. A fully preaccepted, tracked
owner-local task executes the three IO plans serially and returns their exact
files, barriers, ledgers and close observations. The actor polls its terminal
alongside append/timers/Closing. No other manifest operation can observe or use a
stale in-memory H during the chain. The task validates accepted authority before
each step; final owner application revalidates the structural state. A failure or
unwind fences and retains the actual burn/outcomes for strict recovery.

The chain is:

1. Replace `partition.state`, increasing H by one and its revision while
   preserving its old checkpoint reference and inventory. Real file fsync,
   inode-checked rename and directory fsync precede an opaque burned-generation
   capability. H alone is neither checkpoint authority nor a roll intent.
2. Consume that capability to publish the immutable checkpoint at the reserved
   generation using exclusive creation and no-replace rename. Its exact complete
   file hash becomes the candidate reference.
3. Replace state again with that reference. Validate the original owner/root,
   authority/configuration, structural version, L, inventory and pending-roll
   exclusion before applying the new manifest evidence.

The final application updates manifest metadata only. It never restores captured
producer/epoch state or moves current C backward when a concurrent append has
advanced it. Both old checkpoint and source segment remain linked and charged.
Checked generation/revision exhaustion refuses before mutation.

Every state replacement carries its exact predecessor FileCore. Its prospective
successor pin and close observer can be prepared before the predecessor's FD is
installed. Helpers verify the old named inode and single link before replacement,
then verify displacement after rename and the directory barrier. Only the exact
namespace-retirement witness plus actual last-FD close can release its physical
charge. A new file's publication witness cannot retire its predecessor.

## Failure and evidence

Preflight refusal leaves old authority unchanged and append remains usable. After
any attempted filesystem mutation, a failed chain conservatively fences mutation
Offline and retains its exact artifacts, even when the old canonical name is
known unchanged. This avoids a second cleanup/retry path. The old anchor remains
a durable recovery source where its authority is certainly unchanged; this is
not a promise of continued online maintenance. A successfully burned H is never
rolled back or reused. Unknown writes, renames or sync outcomes retain both old
and candidate physical obligations. Post-barrier owner-validation
failure also fences; cancellation drops interest while accepted work drains.
No ordinary resource acquisition is permitted after the first burn mutation.

The independent oracle and literal vectors precede writer activation. It checks
complete producer/epoch snapshots, exact whole-file references, reservation versus
roll intent and old/burn/final state transitions. Real close/reopen qualification
must read the canonical files independently. Faults cover every chain boundary,
concurrent later-C append, detached interest, pressure, Closing and credit
retirement. Higher-epoch codec fixtures are labelled separately from actual
authority issuance; no new EpochGrant is invented to satisfy a test.

Alternatives rejected: checkpoint filename discovery cannot authorize recovery;
volatile generation increments permit reuse after crashes; an unguarded rename
cannot prove predecessor retirement; restoring a snapshot into the live owner
rolls back later commits; keeping the actor paused through all CPU/IO work causes
avoidable streaming stalls. Existing rooted IO and shared codec operations remain
authoritative instead of introducing a second metadata or append engine.
