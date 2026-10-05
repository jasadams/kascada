# KAS-15 physical disk ledger

[The publication contract](storage-publication.md) requires disk credits to follow
physical files through write, rename, uncertainty and retirement. A partition's
owning shard owns each `PhysicalDisk` entry. The runtime supplies one shared
`DiskBudgets` instance; local entry ownership does not duplicate its counters or
introduce shared mutable partition state. Future leaders reconstruct the same
validated physical inventory before opening admission.

`PendingPhysicalDisk` reserves category bytes, ordinary shared-total bytes and one
physical-object item in both ordinary and shared object quotas. Its emergency
constructor instead uses the separate emergency byte and object quotas. Pending
reservations refund on refusal before mutation. Retention precedes the first
operation capable of creating an entry or bytes; dropping a retained entry is
never evidence of physical removal. Existing validated objects use the same
accounting. The recovery owner keeps admission closed until the complete bounded
inventory is charged; failure to reconstruct is not permission to serve.

Temporary publication preclaims the destination category before rename. This
reserves a second category claim while retaining exactly one shared-total byte
charge and one physical object. Before mutation, dropping the destination permit
refunds only that additional claim. Retaining the permit before rename pins both
category claims through uncertain outcomes. An unresolved transition refuses
additional growth. Exact successful publication must resolve the transition;
an unknown callback or logical rename cannot release either physical credit.

Growth preclaims only the exact byte delta against the object's existing category
and shared total (or the existing emergency total). It exclusively borrows the
physical owner, preventing concurrent growth and category changes. Retention
merges the delta into existing linear leases before issuing any write. A short or
uncertain write retains the full reserved extent. No new physical-object item or
per-append chain is allocated. `Lease::try_merge` checks shared budget identity and
aggregate arithmetic before moving charges; donor retirement refunds zero. A
fixed per-object representation uses at most one category lease, one shared-total
lease, one two-lease object reservation and one destination lease. Caller-owned
ledger slots and pending-operation representations require their actual
`size_of` native charges before allocation; the disk ledger does not allocate
those slots itself.

The KAS-15 Rust 1.98.0 Linux x86_64 build measured `PhysicalDisk`,
`PendingPhysicalDisk` and `BoundPendingPhysicalDisk` at 184 bytes each,
`GrowthPermit` at 72 bytes and `DestinationPermit` at 48 bytes. These measured
representations exclude separately charged immutable I/O identity/control
allocations and enclosing task/array metadata. Engine admission uses actual
`size_of` rather than assuming these figures across targets.

Production creation binds the unopened publication permit's already-charged
`FileIdentity` while the object plan is still pending. Destination claims can be
included in that pending plan, so refusal before the first create attempt refunds
every category, total and object claim. Retention begins at the first create
attempt, not after a success callback. Existing-file reconstruction instead binds
the validated canonical handle before enabling admission.

`resolve_published` consumes an opaque namespace-publication witness matching that
identity before releasing the temporary category. `confirm_removed` consumes both
a matching namespace-retirement witness and a matching actual physical-close
witness before releasing any physical credit. Mismatch returns all inputs intact.
A bundle that stops after an earlier failure emits an opaque
`FileNeverAttemptedWitness` only for terminal later plans that never attempted
creation. `confirm_unattempted` consumes a matching witness to refund unused
claims; attempted creations cannot obtain this witness. A wrong ledger returns
both original entry and witness unchanged. This is precreation refund, distinct
from namespace/physical-close retirement of a real object.

No public boolean-confirmed constructor exists. Unbound model fixtures can reserve
and retain credit but cannot reclaim it by claiming that cleanup happened. The
storage owner must enforce one canonical FileCore per physical inode and clone
that core for readers. Namespace retirement rejects additional hard links;
independently reopened validation handles must retire before binding the active
ledger. External descriptors and external namespace mutation are outside the
exclusive storage-owner assumptions.

`PhysicalDisk` is explicitly owner-local (`!Send`). Its conservative destructor
releases the immutable I/O identity, avoiding a leaked runtime-owner reference,
and forfeits its physical leases without refunding the shared startup counters.
Each consuming crate-private forfeiture clears only its local lease charge and
drops its Budget reference. Stranded byte/item usage remains visible while the
budgets live; after the last real handle retires, the volatile counter backing
can deallocate. Physical storage must still be reconstructed on a fresh runtime.
Stranding capacity must not strand Budget Arc allocations across runtime lifetimes.

Retained lease bundles are inline Option-owned values, taken exactly once.
Conservative Drop takes and forfeits every category, total, object and unresolved
destination claim; confirmed physical retirement or a typed never-attempted proof
takes and normally drops the bundle. An empty bundle makes the subsequent
destructor inert. There is no unsafe manual teardown or mem::forget of retained
leases. This KAS-15 ownership change left the measured canonical PhysicalDisk at184
bytes on the pinned platform; callers continue charging actual size_of values.
The fixed ledger representation and identity control references remain charged
separately through their real memory lifetime. Legacy
`RetainedDisk::confirm_removed` remains a foundation resource fixture interface
and must not become a second engine publication path. The canonical storage engine
owns transition and retirement; namespace uncertainty keeps that entry retained.

Alternatives rejected: reserving another complete physical object per append;
refunding the temporary on rename; obtaining destination capacity after rename;
copying one disk counter per partition; accumulating a lease chain per append;
and treating logical deletion or caller cancellation as physical retirement.

The resource tests establish category/total conservation, destination refusal and
rollback before mutation, 1,000 exact merged growth reservations with one object,
separate emergency capacity under ordinary saturation, reconstruction pressure,
foreign-budget rejection and uncertainty retaining credits. These are accounting
tests, not filesystem, process-crash or power-loss durability evidence. Actual
unlink/sync/close witness tests and integrated publication qualification remain
required before KAS-15 completion. The accounting fixtures alone never establish
physical retirement or publication durability.

Forfeiture regressions independently observe actual Arc strong-reference
retirement, final dynamic-counter Native backing reconciliation, unchanged live
physical counters, thirty-two repeated fully retired quota lifetimes, budgets
retiring before their last physical token, and normal legacy confirmed refunds.
Test-only Weak observers retire before checking final backing reconciliation;
production Budget handles expose no Weak references. These checks qualify
volatile resource lifetime, not removal of the corresponding physical files.

## KAS-16 owned pending growth

The canonical driver needs a collecting reservation while it retains the ledger
and awaits the preceding group. Its crate-private `OwnedGrowthClaim` holds fixed
category/total lease cells, an already charged immutable FileIdentity reference,
and scalar expected extent/version/class/ledger/predecessor bindings. It is
noncloneable and owner-local. Caller-funded fixed group slots include its actual
representation before admission; no per-append object credit, heap metadata or
linked lease chain is created. The new Rust1.98 Linux x86_64 sizes are136bytes for
the claim and208bytes for PhysicalDisk/PendingPhysicalDisk/BoundPendingPhysicalDisk.
The borrowed GrowthPermit and DestinationPermit remain72/48bytes.

Shared DiskBudgets issues checked nonzero volatile nonces for ledger ownership
and group claims. These are not durable generations, producer identities,
catalog authority or serving permission. Exact Budget identities separate startup
scopes. Each ledger keeps its growth version and last merged claim nonce; object
admission allocates one ledger nonce, never a new object per append.

`preclaim_owned_growth` anchors at the canonical ledger's current reserved extent,
version, class and previous claim. `preclaim_following` reserves the next slot
behind that exact pending claim. `preclaim_more` consolidates a never-attempted
group's additional bytes into the same two cells, including complete seal/command
overhead supplied by the caller. Extending a predecessor can invalidate an already
issued following extent. Cancelling a predecessor cannot be replaced by another
same-size claim: following merge additionally requires its exact predecessor nonce.
The caller cancels/rebuilds an invalidated plan before mutation/admission; the
primitive never silently rebinds it.

`merge` checks the exact file identity, distinct ledger nonce, category and total
Budget scope, current class, absence of an unresolved namespace transition,
expected reserved extent/version and exact predecessor before taking any lease.
Refusal returns the complete original claim and leaves the owner unchanged.
Success consolidates held byte credit, increments the version and records its
nonce without new admission or object credit. Borrowed legacy growth advances the
same version and clears owned lineage. Every arithmetic/nonce exhaustion refuses
before change, and owned planning requires an identity-bound canonical object.

The pending claim is a crate-private consumed pre-I/O resource plan. Its Drop
normally refunds unused bytes because the driver must consume/merge it before
handing a write plan to I/O; there is no API allowing writes through an unmerged
claim. The immutable identity reference provides no descriptor or write authority.
Once merged, the claim no longer exists and the physical owner retains the whole
admitted extent through short or unknown writes. Logical rollback/truncation is
not a refund. This resource boundary does not prove preceding-group fsync or
serialize writes; the single driver still owns that ordered terminal protocol.

Rooted-file tests cover following merges with full disk/Native pressure, distinct
files and distinct ledgers sharing one file identity, cancelled predecessor
replacement with identical extent/version, fixed-cell extension and partial
acquisition rollback, foreign budgets, borrowed-growth staleness, unresolved
category transition, immutable-reference pressure, nonce/version exhaustion,
and actual backing retirement with budgets/ledger retiring before the pending
claim. No append writer, commit receipt, physical truncation or Kafka ACK follows
from these resource tests; exact opaque removal/unattempted proofs remain required.
