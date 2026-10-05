# KAS-16 owned disk-growth prerequisite

Reviewed source `src/disk.rs`, SHA256
`bfd79939bfdc03aa1dbeabb9904203f7287079e34a64cf1c548d87b6fb899083`.
The coordinating agent independently reviewed this source and reran all seven
owned-growth tests without finding a blocker.

The crate-private, noncloneable, owner-local claim reserves exact category and
shared-total bytes without another physical-object charge. Fixed lease cells and
an already charged immutable file identity bind the expected file, ledger nonce,
budget scope, category, extent, version and predecessor claim nonce. Checked
volatile nonces carry reservation ownership only. Same-size replacement of a
cancelled predecessor cannot satisfy a following claim's exact lineage.

Every merge refusal preserves the original claim and ledger. A successful merge
uses held credit without new admission. Pending claims cannot authorize I/O:
the driver must consume/merge them before dispatching a write. Their normal Drop
refunds never-attempted reservations; merged uncertain writes retain the whole
physical capacity conservatively. Counter forfeiture releases volatile Budget
backing references without refunding uncertain physical usage.

The Rust1.98 Linux x86_64 representation is136bytes for OwnedGrowthClaim and
208bytes for PhysicalDisk/PendingPhysicalDisk/BoundPendingPhysicalDisk. The
existing borrowed growth and destination permits remain72/48bytes. Caller-funded
group slots must charge actual representation and identity references before
admission; this primitive introduces no per-append heap chain.

Verification passed:

```sh
cargo test --lib disk::owned_growth_tests
cargo test --lib disk::retirement_tests
cargo test --test disk_publication_ledger --test resource_contract
```

These comprise seven owned-growth, three backing-retirement, eight ledger and
twenty resource tests. Rooted-file fixtures exercise real identity/publication
bindings, full disk and Native pressure at merge, foreign files and distinct
ledgers sharing one identity, cancelled-predecessor substitution, extension
staleness, category-then-total acquisition rollback, scope mismatch, unresolved
namespace transitions, immutable-reference pressure and nonce/version exhaustion.
Dynamic backing tests retire budgets and the physical ledger before the final
pending claim, then observe actual Native backing reconciliation.

This is resource-primitive evidence. It does not establish ordered writes,
preceding-group fsync, append recovery, truncation refunds, commit receipts or
Kafka acknowledgements. The canonical driver and final constrained integration
matrix remain separate qualification gates. Exact opaque removal/unattempted
witnesses remain required for physical-object refunds.
