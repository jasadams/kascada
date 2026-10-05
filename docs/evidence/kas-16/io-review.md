# KAS-16 independent preaccepted I/O review

Independent read-only source/failure review by the owned-state prerequisite
agent, 2026-10-04. No blocker found in the append-parts, reusable sync-capacity
and receipt-owned polling scope. This is a primitive review, not acceptance of
the canonical append actor, committed producer/epoch effects, recovery or Kafka
acknowledgements.

Reviewed source and exercised test hashes:

| File | SHA-256 |
| --- | --- |
| `src/io.rs` | `7be8ccf9b204b56c6068bf3bdd9c670649099de579946127f65687b939de5256` |
| `src/io/append_parts.rs` | `6fe7dba0c149b1b9f4dd76b0d4b3b8ce12cffbbd99e92ed9ad6dbd7b8c542d73` |
| `src/io/append_parts/tests.rs` | `a197695831a0eec332a7243b3f4996ad4be0a9b9d6629d1a86c81d516ec74433` |
| `src/io/transfer_tests.rs` | `f34d93f0108ec334c9a05a0555540022450a3493d86a23e7d04a1f3821a85661` |
| `tests/io_contract.rs` | `486c8b774e38b4b7e2ec542dcb84367e469c9224b9ccacddae19e5b5c7844ca0` |
| `tests/storage_root.rs` | `871e036a8b6d1187ca637e9fbe49aeffb95972c9711f56afe3f5ed0ed2fa01ed` |

Preclaim acquires the exact file identity/handle, root pin, whole inline/control
layout, task, reply, helper waiter and FileJobs capacity before launching its
parked task. Extent donors are transactional: abandoning one does not change
the bound extent, and committed growth merges into one lease. Bind returns the
builder and immutable group unchanged on mismatch. Execution transfers them
into an already allocated ready cell; there is no new resource admission after
collection mutation. Scope, root, exact group and FileCore control are rechecked
after FIFO entry and before the first positioned write. A retired owner while
queued produces a Binding failure with zero confirmed prefix.

Parked collectors remain outside the physical FIFO and have zero active sync
occupancy. The adapter owns its configured SyncJobs capacity at startup and
releases it when the adapter actually retires; it does not reacquire sync count
after data writes. All existing synchronization/publication/reconciliation jobs
use this same capacity through their physical FIFO job. The current physical
lane serializes complete jobs, so active synchronization peaks at one despite
the default capacity of two. This preserves bounded FIFO fairness among ready
jobs; it supplies no concurrent media throughput evidence or latency bound.

ReadonlyGroup owns the entire immutable FramedGroup through each opcode and
suffix. Its IoBuf implementation exposes only the current piece and has no
mutable-read capability. The shared authoritative continuation loop advances
only successful prefixes, preserves the complete source on errors, retries at
most eight consecutive raw positioned EINTR results, resets that cap after
progress, and yields after sixteen continuation steps. Opaque helper admission
refusal alone authorizes waiting/retry before dispatch; string or ErrorKind
similarity does not. Synchronization uses the same preaccepted waiter but actual
fsync/fdatasync errors, including EINTR, remain terminal. The seal is the last
written piece, followed by same-file fdatasync. The completion retains source,
file identity, root/scope pins, confirmed prefix and exact failed stage.

Receipt-owned polling shares the borrowed Wait terminal logic, refuses an
outstanding borrowed waiter, and consumes the terminal result once. Subsequent
polling returns Consumed. Dropped reply interest does not cancel an accepted
write or release its actual file/task obligation before completion. Parked
builder Drop wakes its preaccepted task to retire without entering the FIFO.

Independent GNU qualifications passed on both polling and native backends:

```text
KASCADA_TEST_DRIVER=<backend> cargo test --lib io:: -- --test-threads=1
KASCADA_TEST_DRIVER=<backend> cargo test --test io_contract --test storage_root -- --test-threads=1
```

Each backend passed 48 I/O unit tests (including all nine append-parts tests),
eight external I/O contract tests and six storage-root tests. Evidence covers
real none/LZ4 writes and independent host readback, source-pointer conservation,
bounded injected short/EINTR/error prefixes, terminal injected sync EINTR,
catalog FIFO progress beside a parked collector, dropped interest, foreign
canonical scope, queued retirement and actual supervisor Closing under saturated
remaining byte and FileJobs capacity. Helpers/drain deadline tests preserve the
root lock and descriptor through actual joins. Error injections do not establish
kernel signal interruption or power-loss durability. All new fixture retirement
checks use actual Foundation joins and zero final pool/count usage.

Concurrent unfinished actor integration emitted dead-code warnings. This review
does not claim final strict Clippy, constrained-container qualification, pinned
Java decoding of canonical writer output or milestone completion. The canonical
driver must still establish complete admission before projection mutation,
durable authority, FIFO post-sync publication, uncertainty fencing and committed
readback/recovery. The I/O primitive itself grants no permission to acknowledge
or expose a speculative image.
