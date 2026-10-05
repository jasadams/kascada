# Retained disk counter-backing lifetime review

Independent doc-only review; no resource or disk source edits in this step.
Reviewed `src/disk.rs` SHA256
`7d33f630eb9c8bdb4603678226b973733dbece7739cde6e853fed6aa2c98a8eb`
and `src/resources.rs` SHA256
`c5989bdb0f2835a42126f55022d7076da6c86375ca346a5e22ad1dff1767b523`.

`PhysicalDisk::Drop` releases its immutable I/O identity but deliberately leaves
PhysicalLeases in ManuallyDrop. Legacy RetainedDisk similarly suppresses the
entire DiskLeases bundle. This correctly prevents physical refund, but it also
suppresses each Lease's Budget destructor. Those forgotten Arc strong references
keep Counter allocations alive after the last visible Budget/Foundation retires.

Budget handles allocate no new backing on clone, so one active Foundation does
not accumulate a new heap object per dropped ledger. Its fixed shared counters
remain reachable through leaked strong references. Repeated Foundation lifetimes
nevertheless leak separate counter backings; dynamic Budget::try_new also retains
its Native allocation lease past actual retirement. That is a restart/lifecycle
memory reconciliation defect, distinct from intentionally stranded disk capacity.

An independent temporary program reproduced the mechanism with public resource
APIs: create a dynamic quota funded by a4096-byte backing Budget, reserve7bytes/
1item, forget its Lease, then drop the last visible dynamic Budget. Dynamic usage
was7/1; the backing charge stayed128bytes/1item afterward. This demonstrates the
shared-reference lifetime defect, not physical filesystem allocation or power loss.

The proposed narrow correction is crate-private consuming Lease::forfeit and
Reservation::forfeit. Forfeiture zeros only the local lease's charge, never
decrements the physical counter, then drops the Budget reference normally.
Counters continue reporting stranded capacity while any Budget remains alive;
their volatile allocation can finally retire when all real handles are gone.
This supplies no removal witness, refund permission, reusable token or boolean
proof. A fresh Foundation must still reconstruct physical inventory before
admission rather than treating teardown as disk removal.

Conservative disk destruction should take its owned bundle once, drop identity
normally and forfeit every category/total/object/destination lease. The pending
rollback and typed confirmed-removal/unattempted paths must retain normal refund
semantics. If legacy RetainedDisk gains Drop while retaining ManuallyDrop, its
confirm_removed must explicitly avoid that destructor after manually releasing
the bundle; otherwise it would read/drop already retired fields. An Option-owned
bundle with take is an alternative, with actual representation changes recharged.

Required follow-up tests: forfeiture leaves live bytes/items unchanged; other
normal leases still refund once; global/dynamic backing retires after the final
real handle; repeated Foundation shutdown does not retain volatile counter
backings; pending refusal and exact opaque I/O retirement still refund correctly.
Engine lifetime qualification remains blocked until this correction is integrated
and reviewed. This review does not authorize a general physical refund API.

## Correction and targeted evidence

The coordinating agent authorized the correction after the doc-only finding.
Frozen implementation for subsequent independent review:

- `src/disk.rs`: `3fd3e0b2fe675bf6c2e72b56d163c799032a5f8a5ed7f4351b7871cad54c6914`
- `src/resources.rs`: `651cf695c98159dce98ba126f65da23b4b5ba6a0a9ba06762c2e612adc29d5d1`

Crate-private consuming Lease/Reservation forfeiture now releases each real
Budget handle while subtracting zero from its physical counters. An inline
Option-owned bundle replaces manual retained destruction: normal confirmed
refund takes and drops once; conservative destruction takes and forfeits once;
the later destructor sees an empty bundle. No disk teardown uses unsafe or
mem::forget. PhysicalDisk, PendingPhysicalDisk and BoundPendingPhysicalDisk remain
184bytes; the legacy retained fixture grows from96 to104bytes, while its pending
fixture stays96. Callers must continue charging actual representations.

Tests passed: two forfeiture/Weak/backing unit tests, three dynamic-disk lifecycle
unit tests, eight physical ledger and twenty resource integration tests,
twenty-six actual I/O publication/witness tests, eight preparation tests and the
owner-local compile-fail doctest. Strict library Clippy passed. Dynamic-disk tests
cover thirty-two repeated quota lifetimes with zero final Native backing, unchanged
ordinary/emergency/object/category usage while budgets live, unresolved destination
and merged growth claims, budgets retiring before the last physical token, and
legacy confirmed refund versus conservative Drop. This repeated quota test is
not presented as an instrumented Foundation heap-retirement test.

The source-level lifecycle defect is corrected. Independent source review and
renewed complete constrained native/polling Foundation qualification remain
required because this materially changes resource retirement. No physical file
removal or capacity refund is inferred from that volatile-memory correction.
