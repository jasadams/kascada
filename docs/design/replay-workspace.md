# Private replay projection workspace — KAS-18

Status: implemented private prerequisite; independent source review clear for its recorded frozen scope; no source/CP/resume authority or recovered
actor is activated. Values are canonical ProducerState/EpochPoint facts, never
live ProducerEntry, producer grants or current leadership authority.

The workspace owns paid fixed-capacity sorted optional producer cells and ordered
optional epoch cells, scalar ReplayAnchor and one fixed GroupReplay/apply operand.
Capacities are checked against accepted configuration and codec ceilings. Backing
allocation and its lease are co-owned; initialization visits at most 16 cells per
step, and Copy-only cells require no per-element retirement action on disposal.
All fixed operand layouts are charged before initialization. The large fixed
group/apply storage is one precharged Box, keeping ordinary workspace moves small;
its real allocation plus simultaneous finish/apply temporaries are included in
the representation charge. A first inline draft exposed a real debug shard stack
overflow; boxing the funded operand fixed that without raising stack budgets. Caller task/CPU
execution and immutable source-frame buffers are separate preaccepted obligations.

A scalar original-anchor equality cannot establish that a producer effect was
reduced against this workspace's base table. Therefore the workspace owns the
active GroupReplay: begin_group captures its anchor, native/command feed the same
kernel, and command obtains the exact base producer internally. Only that group's
successful finish can create its apply cursor. There is no external projection
injection, mutable table escape or fabricated replay seed. Fresh initialization
sets L/C 0, no epochs/producers and explicit nonnegative initial epoch/broker
time assumptions. The reader must independently bind those origin facts to
durable creation/catalog provenance, never the checkpoint under comparison.
EpochStart and anonymous Native batches preserve the supplied origin time.

Producer lookup is bounded binary search (13 comparisons at 4096 rows). Each
producer effect is applied chronologically, checking actual PID membership and
capacity at that point before any insertion. An insertion at full capacity refuses
even if a later expiry would reduce the final count. Sorted insertion/removal
uses persistent cursors, moving at most 16 source/destination pairs per step.
Apply requires a 128-cell offered quantum (and caps its own work at 128); smaller
profiles refuse before application rather than overstating a two-cell budget.
The binary search is one bounded phase; shifts are separate phases.
The anchor is published internally only after every producer/epoch effect applies.
Epoch reductions are checked against the shared pure transition and append or
replace the last point with exact capacity checks.

Ready, Collecting, Applying and Failed phases are private. Any semantic/apply
error or explicit abandoned group makes the workspace Failed; it emits no
projection proof and is not reusable. Partially applied values remain quarantined
until disposal. No rollback of live state or resource acquisition after mutation
exists. Initialization pressure does not mutate a workspace or broker state.

The original workspace slice omitted checkpoint comparison and pruning: fresh-origin
source replay has L 0 and uses the shared command reducers. Exact CP prefix
comparison and any pruned-prefix policy require separate bounded composition with
existing RecordRef/ArrayRef/ProducerRef and canonical reducers. Full source reader,
framing/CRC/Native verification, named-state custody, resynchronization and
ResumePreparing capability minting remain independent unfinished prerequisites.

Concrete source/layout tests and historical failures are recorded in
[workspace qualification](../evidence/kas-18/replay-workspace/qualification.md).

The later borrowed comparison prerequisite adds only Ready-only O(1) producer_at;
its independent review/evidence is separate from the original workspace freeze.
