# KAS-8 joined Compio helper patch

This is a narrowly patched dependency, not evidence of implemented broker I/O.
Root `Cargo.toml` selects it through `[patch.crates-io]`; its version remains
`compio-driver 0.12.5`, used by `compio 0.19.2` / `compio-runtime 0.12.6`.

## Provenance and scope

Source is the crates.io `compio-driver-0.12.5.crate`, SHA-256
`293e8086a35f52b5002402937cf4e69b5e414917e511c29c5e7ba2cebe6ef7b3`.
Its `.cargo_vcs_info.json` identifies upstream commit
`1ff9aedeaf69939459fa45aef664d0a7eec856a0`, path `compio-driver`.
The [upstream MIT license at that exact commit](https://github.com/compio-rs/compio/blob/1ff9aedeaf69939459fa45aef664d0a7eec856a0/LICENSE)
is copied into `vendor/compio-driver/LICENSE`; the archive did not include it.
Original manifests (`Cargo.toml`, `Cargo.toml.orig`) and upstream `Cargo.lock`
remain unchanged. Registry-only `.cargo-ok` and `.cargo-checksum.json` are omitted:
this is an explicitly modified path dependency, not an unmodified registry cache.
No build artifacts remain under the vendor directory.

Exactly five upstream source files change; LICENSE is added. The hash inventory
below describes this patch snapshot. Independent public tests are in
`tests/helper_contract.rs`, outside the upstream source tree.

| Vendored file | SHA-256 |
| --- | --- |
| `LICENSE` | `386a2583a79c7f1381ea0ac18a3bf488d92ee71514535cdba3f0b6e2a1920aa2` |
| `src/asyncify.rs` | `9570db6310c41cf0c7443867a0df35c176b322e1e2dac94635e2ec69f4fff4ce` |
| `src/lib.rs` | `a26b3be2ff231d93c5cf825f7233923157f4a3824d02514d4074e9b900a4759e` |
| `src/sys/driver/poll/mod.rs` | `2e4f1d54e02a39d0cbb05b67e92680c7dedcf78baadd1e7ac8153fb4c94592e9` |
| `src/sys/driver/iour/mod.rs` | `b546e48a269f933ad6b851f87bb18a1984b4a72bf7de1c68d8577658d3c072cc` |
| `src/sys/driver/iocp/mod.rs` | `0d7449aae5e14d828a4c8480dd4deeb5f49326397c4d383ab1d165c7fe78b940` |

## Lifecycle and admission contract

`AsyncifyPool::try_new` prestarts a fixed worker set and reports thread creation
errors. Partial creation failure closes the channel and joins workers already
started. Existing `new` remains source-compatible and panics on construction
failure; the supervisor uses `try_new`. A zero-worker pool admits no jobs.
`recv_timeout` remains an accepted API parameter but workers no longer expire.

The channel has capacity `thread_limit`: a cap-one pool has at most **one running
and one queued** job. `dispatch` uses nonblocking mutex acquisition and
`try_send`; it never starts a worker, waits for a rendezvous, or waits for a
running syscall. Failed admission preserves the original generic dispatchable.
Queue slots are a count bound, not byte accounting: subsequent I/O admission must
also charge immutable jobs, buffers and operation bookkeeping through completion.

`close_and_join(&self)` closes submission, drains accepted jobs, joins every
worker and caches its outcome. Concurrent callers wait for that same result.
A raw job panic is recorded while remaining accepted jobs drain; join then reports
an error. Worker closures do not own the pool Arc, avoiding a pool/worker cycle.
The final external pool Drop also joins if explicit shutdown was missed.
Explicit joining from a helper returns an error before waiting. Dropping the final
pool owner from its own helper is prohibited and fails the process rather than
detaching a live worker; supported supervision retains a pool clone until join.

Polling, io_uring and IOCP blocking-job dispatch no longer spin/yield when the pool
is full. Failed admission completes the original operation key through the normal
completion queue, with `ResourceBusy` for full/contended admission or `BrokenPipe`
for a closed pool. No opcode syscall executes in this refusal path, and no
automatic append retry is introduced. The driver wakes its owner normally.

Compio `Runtime::spawn_blocking` discards the submitted opcode's `BufResult` error
and calls `Asyncify::into_inner`; refusal leaves no inner result, so that wrapper
produces a task `JoinError` from panic. It does not return a fabricated success.
Future storage adapters must use **checked `Runtime::submit(Asyncify)` plus
explicit admission**, not rely on `spawn_blocking` to propagate typed errors.
No additional compio-runtime patch is included.

## Verification and limits

`cargo test --locked --offline --test helper_contract` passed **5/5** using the
production patched dependency.
`cargo clippy --locked --offline --test helper_contract -- -D warnings` also passed.
Tests exercise a genuinely running held helper,
one queued job, immediate saturation refusal, two concurrent closers waiting for
actual drain, cached close, raw job panic with queued-job progress, final external
Drop, zero-worker refusal, and self-join rejection followed by supervisor join.
A real polling Runtime checks typed full/closed opcode completions, retained F1
buffer accounting, and `spawn_blocking` JoinError without owner spinning.

The four private pool unit tests also passed in a direct rustc test harness.
A standalone vendor Cargo test could not resolve uncached optional
`compile_warning` offline; `cargo test -p compio-driver --lib` cannot test dependency
dev-dependencies outside the workspace. The copied upstream integration tests are
preserved verbatim and are **not claimed passing**: their old pool-zero panic and
retry-on-saturation expectations intentionally differ from this patch. Public
contract tests above are the qualification for the new behavior.

Linux polling is exercised directly; io_uring source is compiled by the root's
fusion features and qualified separately by runtime fixtures. The analogous IOCP
change is not Windows-build or Windows-runtime evidence. Joining can wait
indefinitely for an actual hung syscall: no cancellation or finite-shutdown claim
is made. The supervisor must stop admission and drain owned I/O before joining,
and a fixture watchdog kill is failure evidence, not successful graceful shutdown.

## Parked-owner wake boundary

Pinned `compio-runtime 0.12.6` exposes `Runtime::waker()`. The foundation publishes
its stop request under a mutex protecting bounded waiter slots, then wakes the
registered waiter wakers after releasing that mutex. Each local stop future
rechecks the request while holding the same mutex when polled. This wakes a
parked proactor without a busy-loop timer and prevents a lost request between
checking the request and registering a waiter.
Owner handles must be released after the owner joins. Runtime/JoinHandle Drop is
not a drain primitive: handles must be retained and awaited, since dropped task
handles cancel and runtime Drop clears the executor. Pending completion futures
retain their buffers/leases through observed completion; cancellation cannot be
used as evidence that a syscall stopped.
