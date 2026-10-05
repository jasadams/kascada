# Borrowed checkpoint projection comparison — KAS-18

Status: implemented private prerequisite; independent source review clear at
[the frozen-source review](../evidence/kas-18/replay-checkpoint/source-review.md). It
compares facts and does not mint source, snapshot, recovery or resume authority.

CheckpointComparison borrows the immutable checkpoint payload and a Ready
ReplayWorkspace. The borrow excludes workspace mutation. The caller supplies an
independently established SourcePosition and codec ceilings; it must separately
qualify the complete snapshot envelope and the source prefix/origin. No value
from the checkpoint seeds the workspace.

A persistent TypedFieldIter walks all seven required checkpoint fields in order:
L, C, source position, epochs, producers, empty coordinator and broker time.
Unknown optional fields retain the codec's extensibility: they are consumed,
charged and ignored; required unknown fields refuse through the typed parser.
Known fields must occur exactly once with their required flags. Completion
requires real TLV EOF after field seven, including any optional extension fields.
ArrayIter is retained while comparing rows, and receives its explicit terminal
probe after the declared rows to reject trailing array bytes. Every refusal is
sticky; later parser EOF cannot turn a failed cursor into success.

Producer rows use ProducerState::from_checkpoint and exact canonical equality
against the workspace's O(1) indexed row. Strict PID order and exact row count are
checked. There is no per-row binary lookup. Each row reserves a conservative
32-cell quantum, including all five retry slots and canonical conversion; a
128-cell turn compares at most four producer rows. Epoch rows, scalar/TLV steps
and array/EOF probes each cost eight cells from the same turn budget. The cursor
accepts at least 32 cells per step and caps offered work at 128, so phase changes
cannot compose independent full budgets in one turn.

The cursor allocates nothing and acquires no resources. Its actual representation
and conservative simultaneous typed/conversion operands are exposed as a size-of layout requirement
for the future preaccepted reader/CPU plan; borrowing itself does not pay that
plan. It returns only private success (). No broker mutation, IO, live producer
entry, leadership grant or checkpoint-derived origin is involved.

The operand allowance includes the actual cursor, two ProducerState copies and
getter Option<ProducerState>, five optional conversion ranges and previous/current
range, RetryIter, parsed ArrayItem/ProducerRef/ValueRef/TypedField and ReplayAnchor.
This conservative sum does not assume optimizer elimination of value copies.
It remains distinct from the actual caller task/CPU execution frame.
