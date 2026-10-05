# Private replay workspace qualification

Scope: fresh-origin canonical value staging. This is not a source reader,
checkpoint comparison, physical-ledger import, ResumePreparing capability,
recovered Core or Serving claim. Origin epoch/time are explicit assumptions that
the eventual reader must independently bind to durable creation/catalog evidence;
the checkpoint under comparison cannot supply them.

Frozen source SHA256:

- `src/storage/replay_workspace.rs`: `b11d5b8579beb1f428893c74fb18090b31b52b13e4ca4171be805e801e095cf0`.
- `src/storage/replay_workspace/tests.rs`: `669b0e8c03a0227d288277571894eda0d711294ac65d5abd1e086bf9af002010`.
- `src/storage/replay_group.rs`: `5013c572a910985134ead6f5298cedfcb944ea9968e30731b5e65f5e140a2b45`.
  Its only delta is two constant-time crate-private effect accessors; no reducer
  semantics were changed.
- `src/storage/mod.rs`: `cbd09879c9f2be6b4d7aba644268e6029b3bd6dbcc6fc3573928bc9e1e083de9`.
  Its only delta is the private prerequisite module hook.

Commands:

```sh
KASCADA_TEST_DRIVER=polling cargo test --lib storage::replay_workspace:: -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib storage::replay_workspace:: -- --test-threads=1 --nocapture
cargo clippy --all-targets -- -D warnings
cargo fmt --check
KASCADA_TEST_DRIVER=polling cargo test --test semantic_group_replay -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --test semantic_group_replay -- --test-threads=1
```

Nine workspace tests passed on each GNU backend, plus all five unchanged semantic
group integration tests on each. Strict all-target Clippy and formatting passed.
Full logs are adjacent. Independent source review is clear for this original
frozen scope in [source-review.md](source-review.md); these checks are not a new
whole-project or constrained-MUSL matrix. The later Ready-only indexed getter is
covered separately by the borrowed checkpoint comparison review.

## Coverage

One private workspace owns its active GroupReplay and supplies producer base
states internally. It accepts no externally produced projection or seeded producer
table. Tests compose the recorded actual canonical None/LZ4 four-segment images
through existing framing/rolling CRC, Stored Native validation and this workspace.
They compare exact C9, broker time, epoch point and the producer's three modular
retry ranges. This rechecks recorded bytes; it does not run a new durable reader.

Labelled semantic operands test chronological capacity: a new PID at full capacity
refuses even when a later expiry would reduce the final count. Expiry/recreation of
the same PID preserves reset revision/range order. A mid-apply failure retains the
changed private value but prevents all ready-state access and scalar boundary
publication. Sorted insertion exposes a persistent cursor:40 occupied cells move
in16-pair steps before insertion. Epoch tests distinguish same-start replacement
at full capacity from a later append that must refuse. Zero offered apply budget
and abandoned groups fence the workspace.

The maximum4096-producer/4096-epoch initializer visits16 cells per step. Incomplete
finish and memory-pressure refusal return all paid credit. Accepted group/apply
operations run with the remaining Checkpoint and Native memory budgets held;
unrelated startup tasks are actually reaped before the full-pool snapshot. Live
producer/epoch count usage does not change. Nonzero origin time42 survives
EpochStart and anonymous Native; a subsequent activity time41 fails closed.

## Measured funding and historical corrections

Actual test-build representation: Option<ProducerState>232 bytes,
Option<EpochPoint>24 bytes. Maximum arrays use1048576 bytes. Fixed operand
reservation is43848 bytes, including the actual single Box backing and overlapping
finish/apply operands. Total: **1092424 Checkpoint bytes, three items**. Caller
CPU/task representations and immutable source-frame buffers are separate future
source-reader obligations, not supplied or waived by this workspace.

An initial inline operand draft caused a real debug shard stack overflow. The
paid fixed operand Box corrected ordinary workspace move size without increasing
stack or resource quotas. The same first run exposed an incorrect test expectation
of sequence9: these recorded batches wrap the sequence modulus and finish at7,
confirmed by the unchanged independent semantic fixture assertions. The archived
failure log preserves both observations. A later pressure test snapshot failed
because unrelated admitted startup controls retired while the test yielded; it now
performs actual bounded task retirement before filling the remaining pools. No
semantic expectation or capacity refusal was relaxed.

Apply explicitly requires an offered128-cell quantum and moves at most16 pairs
per step; smaller profiles refuse rather than claim a two-cell binary lookup.
Initial epoch/time are facts only. CP-prefix comparison, pruning policy, immutable
source custody, framing/source provenance and actual resynchronization/authority
handoff remain unfinished and must be composed before reconciliation activation.
