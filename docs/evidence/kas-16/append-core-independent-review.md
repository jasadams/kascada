# KAS-16 append-core prerequisite independent review

Read-only review of the fixed-group append core and transactional physical growth
addition during prerequisite integration. This records a narrower checkpoint than
final actor/readback qualification; it does not establish Serving or Kafka ACKs.

The first core draft consumed `PreparedPartition` before fallible startup and
could drop its canonical physical ledger on resource pressure. Conservative disk
Drop would then retain counters while losing the retry owner. The coordinator
changed startup to return `AppendStartFailure` with the exact partition and
supplied known-producer authority, and provided `into_parts` for explicit retry.
Fallible initialization borrows the partition and authority; partially allocated
producer/epoch representations retire through their preaccepted bounded retirement
tasks. Canonical file cores and physical ledgers remain available to the caller.
The undirty core-to-startup-refusal path additionally excludes merged growth,
accepted frontiers, history and committed state.

The core stages pure reduction and CPU membership, physical growth donors, I/O
extent donors and producer mutation before committing held resources. The physical
`OwnedGrowthAddition` mutable borrow stabilizes the original claim; abort drops
only unused donor leases, while commit merges the already-held category/total
credits without admission or extent rebinding. Following-claim lineage remains
exact. The staged growth regression test passed independently:

```sh
cargo test --lib disk::owned_growth_tests::staged_growth_refunds_on_abort_and_commits_under_full_pressure
cargo test --lib storage::append::tests
```

Both core tests passed: startup pressure returns exact prepared files and known
producer authority for retry; real native none/LZ4 group writes and fdatasync gate
native/activity effect publication. Review also identified successor ordinal
checking before effects/frontiers and exact PublishedGroup versus I/O context
binding; the coordinator added both before the passing rerun. Rejected publication
effects remain restored in their original slot, and partial publication failure
requires Offline recovery while retaining the complete physical image.

Actor scheduling, epoch-start IO activation, committed readback, pinned Java
validation of actual writer output and the final constrained integration matrix
remain separate gates. The source continues to evolve under those scoped tasks;
this record does not claim the later integration source was independently frozen.
