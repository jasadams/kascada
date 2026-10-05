# Segment inventory and committed-boundary rolling — KAS-18

Status: implementation in progress, 2026-10-05. KAS-17 qualification is complete;
reviewed custody and CPU prerequisites are integrated. The actual Roll writer and
size/age triggers are implemented; exact Preparing reconciliation and complete
failure/resource qualification remain unfinished. This is below Serving; full restart replay and handoff belong
to KAS-19. No segment, checkpoint or producer history is reclaimed here.

## Ownership and durable intent

The canonical partition actor owns rolling through the same exclusive maintenance
slot as checkpoint publication. It stops Native admission and drains accepted
groups to A=D=C. Readback of committed data can continue through retained exact
FileCore pins. The shared allocator reserves H+1 with checked revision counters;
neither the in-memory reservation nor a discovered filename authorizes creation.

One guarded state replacement records the old Active segment as Sealed with its
exact last committed C, group sequence and seal end. It sets activeGeneration=0,
adds the Preparing successor at base=C, and persists the complete pendingRoll
tuple: operation UUID, old generation, new generation, base and predecessor C.
The state keeps L, the existing checkpoint reference, format/configuration and
the original catalog lifecycle operation. A roll operation is a separate identity.
The complete intent and its namespace barrier precede successor header creation.

The successor's 160-byte header binds the original storage identities, reserved
generation, current assigned epoch, base and predecessor. After its file and
namespace barriers, a second guarded state replacement changes only that entry
to Active, selects it as activeGeneration and clears pendingRoll. The actor may
resume Native admission only after accepted-authority validation and owner apply.
An attempted chain failure fences mutation and preserves its exact outcomes.
Closing drains fully preaccepted work; dropped receipt interest does not cancel it.

## Required structural changes

The owner retains a charged, bounded inventory of segment files, identities,
physical ledgers and canonical metadata. Use the codec's inventory ceiling and
actual resource admission rather than a special two-segment implementation.
Checkpoint CPU work captures and encodes the complete immutable inventory;
this replaces the former one-entry KAS-17 state input.
Copying, validation and inventory lookup remain bounded across actor/CPU turns.
Old state displacement uses the existing namespace plus actual-close retirement
proof; old segment and checkpoint objects stay linked and charged.

Separate the active writer cursor from the last committed source anchor. A roll
resets the writer's byte position to160 and frame ordinal to0, while retaining the
partition group sequence and prior committed source anchor until a successor
group actually commits. It must not invent a seal for a header-only successor.
Each committed history entry/readback selection identifies its source generation;
read planning pins that generation's FileCore instead of whichever file is active.
Producer/epoch reducers, current C and captured checkpoint state are not reset.

All successor inventory slots, immutable CPU inputs, exact output buffers, rooted
IO plans, prospective predecessor pins, disk/close/task/terminal credits and timer
continuations must exist before the first intent mutation. Use the qualified
shared codec and publication helpers; do not add a separate metadata serializer,
append engine or ordinary admission after the durable intent.

## Reconciliation and triggers

An exact persisted Preparing tuple permits resuming its recorded generation,
including preparation of a missing empty successor. Validate any existing header
against that tuple and all identities; conflicting candidates fail closed.
An opaque witness of the exact persisted state, current authority and actual
resynchronization barriers authorizes resume; a caller boolean or volatile
authority input does not.
A missing inventory-Active file remains damage. H alone never permits repairing
it. Reconciliation validates the retained checkpoint anchor and sealed terminal
source before a transition. Reuse canonical rooted inspection/publication and
qualified accounting rather than constructing initial empty-partition authority.
Full journal recovery and the restart-to-actor handoff remain KAS-19.

Size and age triggers run only at an actual committed seal, with validated bounded
configuration. Age arms once from actual committed content: a sealed content
segment may roll after its deadline even if no new append arrives, while its
header-only successor remains dormant. There is no periodic idle polling.
Collection deadlines and roll deadlines have separately preaccepted timer state.
Multiplex those two logical deadlines onto the actor's one reusable physical
timer at their minimum, preserving each latched deadline independently. This
keeps the existing bounded runtime timer-slot and partition admission profile.
A header-only successor cannot roll again without an actual committed group;
expiry does not justify fabricated empty groups or repeated idle rolls.

## Evidence before activation

Extend the existing independent state decoder to understand the pending triad:
active0, terminal Sealed predecessor and Preparing successor with exact tuple.
Extend literal fixtures and a publication oracle before the writer. They check
full header identity, exact old/burn/Active revisions, unchanged checkpoint SHA,
terminal seal/C/sequence, shared generation nonreuse and the permitted deltas.
Repaired CRCs must not hide wrong identities, predecessors, bases or operations.

Actual qualification must cover size/age and idle behaviour, readback across rolls,
checkpoint source on a retained Sealed segment, two successive rolls, exact
Preparing reconciliation, missing Active refusal, checked exhaustion, resource
pressure, lost namespace outcomes, Closing/detach and real SIGKILL boundaries.
Injected outcomes, actual syscalls, process-crash images and power-loss assumptions
are labelled separately. All consequential source changes need independent review.

Rejected alternatives: high-water-only intent loses the exact successor contract;
filename discovery admits foreign data; resetting the committed anchor fabricates
a seal; current-file-only readback returns bytes from the wrong segment; uncharged
inventory growth hides capacity limits; an alternate initial-preparation path
recreates storage rather than reconciling its authority.
