# KAS-10: owned I/O and bounded CPU work

F4 supplies execution adapters, not a partition append engine. Future log/catalog
owners alone decide offsets, fencing, commitment and publication. No protocol
handler receives an alternative broker append path.

An owner admits a complete immutable job, its terminal representation and its
local/global count and byte plan before submitting physical work. The tracked
owner task retains the job across receipt cancellation. A result returns to the
same runtime assignment; completion after admission closure may still drain, but
stale/wrong-owner completion must not authorize state mutation. Directory rename
and synchronization are separate operations, not a fabricated durable receipt.

File operations use real Compio positioned reads/writes and checked synchronization
and namespace opcodes. Short writes continue only the remaining bytes at checked
positions; errors are never retried as if they proved no side effects. Polling
file helpers can physically serialize work and native operations can fall back to
helpers when opcodes are unsupported. Driver selection alone is not proof of the
backend of every operation.

The current adapter deliberately has one physical opcode lane per owner in both
driver modes, with bounded FIFO admission ahead of it. This keeps fallback
submission within the fixed helper capacity; native selection does not currently
imply parallel file opcodes. A singleton owner permit prevents constructing extra
adapters to bypass that lane or the local job limits. Files and accepted jobs keep
the permit alive. This is an explicit execution limit, not a throughput result.

File handles reserve descriptor/cache/control and eventual-close obligations
before open. Final close waits for submitted descriptor references to retire and
runs on the existing bounded helper, even in native mode. Upstream CloseFile's
ManuallyDrop descriptor cannot safely recover from a refused helper submission;
using it and assuming the helper is available was rejected. The adapter instead
retains an owned close job, checks actual close on the helper and only refunds the
descriptor after terminal retirement. A refused direct helper dispatch returns
that exact job, proving it was not admitted. A fixed, pre-reserved capacity waiter
parks the retained obligation without allocating tasks or spinning; versioned
notifications prevent a dequeue-before-registration lost wake. This does not
retry writes, synchronization or namespace mutations.

Pending close obligations are bounded by tracked Operations and descriptor/cache
limits. Actual helper execution/queue remain fixed. They are distinct from normal
FileJobs admission. All close obligations drain before helper shutdown and data
root/lock release. A physically stuck syscall cannot be canceled or reported as a
successful drain; supervisor deadlines retain ownership and fail explicitly.

One CPU worker is prestarted globally, shared across owners, rather than one pool
per shard. Its bounded queue accepts only typed immutable checksum/serialization
work, not arbitrary partition callbacks. Local and global validation credit is
shared with the authoritative runtime pools. Cooperative owner work yields after
configured byte/record budgets; offloaded jobs use the same bounded work units.
Worker failure closes broker admission, completes accepted result lifetimes and
is reported by final join. CPU and filesystem workers do not own partition state.

An owner-tracked drain watcher is installed before each CPU queue admission. Its
terminal flag survives a dropped receipt and prevents supervisor drain from
joining a worker while accepted work is still executing. Result and watcher
references retain their measured allocation and credits until retirement. Plans
that can never fit are invalid input, rather than retryable pressure.

Evidence must exercise real files and namespace barriers in both selected drivers,
short/zero/error continuations, helper/submission saturation, delayed completion,
receipt cancellation, stale return authority, byte/count conservation, worker
bounds, cooperative progress and drain/root lifetime. Injected syscall outcomes
qualify isolated error handling; they do not prove physical disk stalls or power
loss. Independent source/failure review and source/artifact fingerprints precede
completion. Full integrated pressure qualification remains KAS-11.
