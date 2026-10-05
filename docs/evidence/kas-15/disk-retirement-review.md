# KAS-15 disk backing retirement correction

The coordinator independently reviewed the correction at disk source SHA256
`3fd3e0b2fe675bf6c2e72b56d163c799032a5f8a5ed7f4351b7871cad54c6914`
and resources source SHA256
`651cf695c98159dce98ba126f65da23b4b5ba6a0a9ba06762c2e612adc29d5d1`.
No blocker remains in this ownership correction; renewed whole-project resource
qualification is a separate gate.

The old conservative destructor suppressed Budget Arc retirement as well as disk
credit refunds. Fixed live budgets hid that backing retention in the initial
matrix. Dynamic-backed budgets and repeated complete quota lifetimes expose it.
The ticket was reopened rather than treating the earlier freeze as qualification
of this correction.

Crate-private consuming forfeiture clears only the lease's local refund amount.
The live counter remains charged. Ordinary Budget destruction now releases its
backing references; after its last real lease/handle retires, backing allocations
and their Native reservations can retire too. This does not refund physical
objects or let the same live budget admit over its declared capacity.

Retained bundles use a private inline Option. Confirmed removal and exact
unattempted witnesses take and normally drop the bundle once. Conservative Drop
takes it once, drops volatile identity and forfeits all physical accounting axes.
Mismatch returns every owned input unchanged. No manual unsafe destruction or
forgotten Budget reference remains. Growth/category overlap semantics are
unchanged. PhysicalDisk/Pending/Bound representations remain 184 bytes.

Independent commands both passed:

```text
cargo test --offline --lib forfeiture
cargo test --offline --lib disk::retirement_tests
```

Two resource tests verify stranded live counters, real strong-reference retirement
and eventual backing-credit release. Three disk tests cover 32 fully retired
dynamic quota lifetimes, temporary/final/emergency growth, budget-before-token
retirement, and legacy confirmed refund versus conservative Drop. Existing exact
publication/retirement witness tests remain required in final qualification.
