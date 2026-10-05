# KAS-18 remaining physical publication programs

Independent tests in `src/io/publication/session/remaining_tests.rs` SHA256
`1be0a86941fc25ac89965f6bb74f08b41a8498e30c73a3c1ba9152a9bd15294a`.
Root-owned production session observed at
`71b907fa5071f4269fcd920f889f715960f16fb8788ef05cd07aa5c5e99b63e6`.

Commands (GNU host):

```sh
KASCADA_TEST_DRIVER=polling cargo test --lib io::publication::session::remaining_tests:: -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib io::publication::session::remaining_tests:: -- --test-threads=1 --nocapture
```

Nine entries pass each backend, exercising sixteen runtime fixtures each. Success
checks actual state replacement, exact predecessor displacement, actual predecessor
and candidate close witnesses, and host reopen of unchanged existing header or
new complete header. Negative checks preserve original buffers/names/predecessor on
preflight pressure, reject incorrect stage roles, preserve failed physical prefix,
reject no-replace collision, and stop an unrequested next stage after lost interest.
Actual Open helper-body panic and worker panic while Open is held each run both
program shapes; following accepted publication remains behind active physical IO,
then succeeds after helper retirement. Declared supervisor failures and all memory
and count budgets reaching zero after real joins are asserted. Actual Foundation
Closing with all remaining Native bytes/items held drains both preaccepted shapes.
DirectorySync faults substitute EIO after actual write/file-sync/rename work;
they are not a filesystem-generated errno or power-loss experiment.

Retained preparation observations, identical on both backends:

| Remaining files | Native bytes delta | Native items delta | Fixture retained total items |
| --- | ---: | ---: | ---: |
| 1 | 272436 | 26 | 99 |
| 2 | 404748 | 41 | 114 |

Baseline is taken after original buffers and exact predecessor are prepared. These
are retained deltas, not transient peak measurements: preparation briefly funds all
six helper guards before dropping absent slots. No whole-inventory admission fit is
inferred. Host fixture headers/state are literal primitive operands; no snapshot,
source-chain, catalog, Stage0, or ResumePreparing authority is minted. These tests
qualify physical programs only, not restart integration, recovery or Serving.

Initial draft checks required fixture-literal correction and replaced an unstable
post-failure work-slot expectation with absence of a later result plus actual host
state/namespace checks. An unrelated root module missing test child blocked one
build attempt. Final passing logs contain the frozen corrected test scope. Strict
Clippy initially reported only root's unrelated StateProjection drop-non-Drop test
lint, subsequently fixed by root; final all-targets strict Clippy passed (`clippy.log`).
Independent peer source review cleared the frozen tests and root production;
independent polling nine-entry rerun passed, native review rerun pending at this
recording. See `../remaining-publication-program/design-review.md`.
