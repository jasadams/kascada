# Canonical file-helper tail custody — KAS-18

The metadata publication session must distinguish opcode disposal from physical
helper retirement. A helper can send its completion while it still owns the
boxed BlockingJob and its wake epilogue. Owner-side opcode disposal does not
prove that those objects have been destroyed.

Each shard therefore reserves a fixed Native grant before creating its helper
pool and retains it through the actual `close_and_join`. The owner runtime may
already have exited; neither a semantic completion nor a drain timeout releases
this grant. The session separately funds its exact Source opcode layout through
actual opcode disposal. Neither reservation replaces file/job obligations.

The tail envelope covers canonical adapter file submissions and retained Job
obligations, whose configured count bounds outstanding completion records.
Arbitrary direct Runtime submission, DNS/network blocking fallbacks, and the
polling Ready cancellation queue are outside this envelope. This is not a claim
that all generic provider allocations have a broker bound.

For H helper threads and N configured file jobs, reserve 2H boxed jobs (running
plus queued), three times max(N,8) completion records for minimum deque capacity
and overlapping growth, and a 512-byte channel metadata envelope. Byte queries
use the actual enabled backend BlockingJob layout and actual BlockingEntry
layout. The channel source is pinned flume 0.12.0: its Shared/Chan descriptors,
lock, atomics, optional sender and Arc header fit the metadata envelope; these
unbounded sends and try_recv calls do not allocate waiter Hook heaps. Requested
layouts exclude allocator/RSS overhead. All arithmetic is checked.

The fixed item grant is 4H+5: boxed allocations, two overlapping queue backings,
channel backing, sender/receiver references and helper sender references. H=1
adds nine Native items per shard. This increases the original baseline and must
be included in complete roll admission qualification; session-only savings do
not prove that the unchanged total limit fits.

The vendored handoff now carries FrozenKey intact in a separate BlockingEntry
channel until the owner receives it. Failed helper sends retain the existing
foreign-thread FrozenKey drop protection. Polling Ready cancellation uses its
existing separate channel. This prevents failed sends from disposing owner-local
opcode/descriptor state on a helper. No new raw-pointer recovery exists in the
production path; a known retained reference is reclaimed on the owner only in
an isolated unit-test fixture after its actual helper pool has joined.

Focused evidence on the current draft source: driver library 15/15 tests;
snapshot inspection 3/3 each polling/native; runtime lifecycle 13/13 plus permit
1/1. The new lifecycle test performs actual file sync on a held helper, observes
a drain timeout and zero live runtimes while the owner remains unfinished and
the Native grant remains reserved, then releases the helper and observes actual
join and zero Native/operation usage. It proves tail lifetime, not a generic
submission bound or power-loss durability. Whole-engine repeated-roll and final
constrained storage qualification are still required.
