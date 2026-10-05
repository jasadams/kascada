# KAS-36 independent helper-custody review

Verdict: **approved for the fixed reconciliation migration**. Reviewed the final
eight-path staged ticket diff against `3cd2280214c1541d0c88c3c2877e11141acd663f`
on 2026-10-05, including the new `io/helper_custody.rs` and reconciliation tests.
The intervening planning commits are outside this review. No implementation
files were edited by the reviewer; no unresolved finding remains in this scope.

## Architecture and failure behavior

The IO-owned seam now contains acceptance, FIFO/Sync entry, bounded dispatch and
capacity waiting, physical terminal/retirement, observer isolation and result
drainage. Closed typed input/pin/payload branches represent reconciliation only;
rooted Open remains KAS-37. The filesystem program and ordinary prefix/action
certainty remain authoritative in `reconciliation.rs`.

One tracked adapter task owns the accepted obligation independently of public
interest. Launch refusal restores the exact prepared permit before FIFO insertion.
The cross-thread cell contains one authoritative raw result and only a private
adapter-task waker. The owner consumes its result after token retirement; helper
body unwind publishes unknown and resumes into existing pool supervision.
Descriptor/root pins and Job/Lane/Sync survive lost interest and observer failure.
Observer panic immediately closes runtime admission and latches public failure,
while physical work continues until retirement. Untaken public success is revoked
if requester wake panics; an already taken result remains final.

Consequential findings were resolved: the initial cell-only extraction became a
shared lifecycle; delayed supervision became immediate Closing; untaken success
could no longer escape the panic latch; both simultaneous boxed future backings
receive allocation items; and undispatched helper refusal now uses allocation-free
BrokenPipe/EPIPE with empty witnesses and definite no-new-mutation certainty.
The owner/cell references have no direct ownership cycle, and the terminal waker
is removed at retirement. No partition state, append authority, recovery authority
or distributed leadership is introduced.

## Acceptance evidence

Read actual completed foreground logs `/tmp/kas36-validation.log` and
`/tmp/kas36-final-lints.log`; every final required command exited zero:

| Check | Result |
| --- | --- |
| `scripts/dev-build cargo fmt --all -- --check` | Passed |
| `scripts/dev-build cargo check --locked --all-targets` | Passed |
| GNU `cargo test --locked --target x86_64-unknown-linux-gnu reconciliation -- --test-threads=1 --nocapture`, polling | 26 passed, zero failed/ignored |
| Same GNU selection, native with strict startup | 26 passed, zero failed/ignored |
| `scripts/preflight-clippy.sh` | Passed after representation-neutral lint corrections |
| Final staged ticket diff whitespace check | Passed |

The real-helper fixtures cover held lost interest, ancestor/descriptor/root
custody, FIFO exclusion, Job/Sync occupancy, accepted Closing under exhausted
Native bytes, observing-worker panic before dispatch and while held, body panic
before/after real unlink, public-waker panic after stored success, capacity refusal,
intact launch refusal/retry, and partial verification-FD prepare refusal with exact
Native/Operations/FileJobs/FD refunds. Partial-refund baselines await actual helper
outstanding zero; capacity evidence waits this operation's own refusal increment.
Fixtures verify real helper/owner joins, zero helper outstanding/running/queued,
and zero resource pools/counts after joins.

Both backends measured GNU debug-test layouts in bytes:
`[752, 2216, 448, 32, 32, 128, 1872]` for helper box, owner value, terminal backing,
cell/token aliases, tracked frame and combined boxed frames. Production layouts
are computed independently. These are reservation/refund measurements, not RSS
or a new concurrency-fit claim.

## Preserved limitation

Closed-dispatch terminal mapping is qualified with an actually preclosed/joined
separate helper pool selected by a test-only dispatch hook. Production selects
the canonical pool, which remains live for funded descriptor closes and actual
joins in this fixture. This establishes the real refusal/NotDispatched mapping.

Forcibly closing the whole canonical pool while descriptors remain initially
produced SIGABRT at the existing `FileCore::drop` closed-pool branch in `io.rs`.
That broader premature-pool shutdown remains unsupported; the alternate-pool
fixture does not establish its graceful drain. Normal Closing and panic fixtures
use canonical drain-before-pool-join ordering. The design note preserves both
outcomes explicitly. Publication migration, scanner/recovery activation, Serving,
Kafka-client compatibility, performance and power-loss durability are unqualified
by KAS-36.
