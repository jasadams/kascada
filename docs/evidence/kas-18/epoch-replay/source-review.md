# Independent pure epoch transition review

Verdict: no source blocker found in this bounded factoring. This review does not
qualify complete semantic source replay, Preparing reconciliation, a recovery
issuer or Serving. No broker mutation or replay path is activated by this change.

Reviewed frozen source:

- `src/storage/reducer.rs`: `ee2aa5a6ae2a1ae5f2d75d7a724f25086887bfb640b6d3495ac5b172618ff45a`.
- `tests/storage_reducer.rs`: `1d93a4a2f57a2bcff7b2b3d7b3a8443c5a998993496b1ada4066f49f7ce43735`.
- `docs/design/epoch-replay-transition.md`: `42bc3db575bae4dfe98f070cc1f9d570391ce0fe86758f5bcf93493762e5d1e9`.

`reduce_epoch_start` is allocation-free and returns only an epoch point and
whether the last same-start point is replaced. Its first-point equality
`start == C == L` matches the previous live checks together. For an existing
point it requires a strictly newer epoch and no backward start. A retained
anchor may precede L; pruning preserves that case. Negative/inconsistent
frontiers and malformed previous points fail closed. The result is not an epoch
grant, count reservation or committed projection.

`EpochState.prepare_epoch` remains the authoritative live admission path. It
keeps Offline and exact current-authority checks, delegates ordering to the pure
transition, then applies capacity and the existing local/global count admission.
Same-start replacement transfers the old count credit through the unchanged
bounded change kernel; it does not claim another slot at full capacity. It also
rejects malformed internal length, a missing last point and disagreement between
current epoch and the last point. Owned preparation retains catalog-revision,
version and owner/pending gates outside this pure transition. No new authority or
resource bypass was introduced.

The two new tests have useful distinct assertions: exact first/append/replace
results, a pruned anchor below L, historical epoch values without a current grant,
and negative frontier/order/previous-point cases including exhausted i32 epoch.
They complement the existing live borrowed/owned tests for pruning, full capacity,
wrong executor, pending effects, committed capture and retirement. They do not
assert that these facts alone reconstruct an owned projection.

Independent commands:

```sh
KASCADA_TEST_DRIVER=polling cargo test --test storage_reducer -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --test storage_reducer -- --test-threads=1
KASCADA_TEST_DRIVER=polling cargo test --lib storage::epoch_owned:: -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib storage::epoch_owned:: -- --test-threads=1
```

All passed: 10 reducer tests and eight owned-epoch tests on each GNU backend.
Full logs are `/tmp/kas18-epoch-replay-review-reducer-{polling,native}.log` and
`/tmp/kas18-epoch-replay-review-owned-{polling,native}.log`. These are source-specific
host checks, not a new whole-project or constrained-MUSL qualification claim.
