# KAS-15 independent helper refusal review

The coordinating agent independently reviewed the IO agent's retry boundary and
the separate review agent's vendor marker/wake implementation on 2026-10-04.
No blocking finding remains for the Linux paths reviewed.

`HelperAdmissionRefused` has private fields and is constructed only by the pool's
crate-private constructor. The Poll, io_uring and IOCP driver branches call that
constructor only after `dispatch` returns the original blocking job intact.
Neither an errno nor an error string permits retry. A closed pool produces an
unmarked terminal error. This marker establishes nonexecution of the blocking
body; it does not authorize retrying arbitrary custom opcode initialization.

Linux positioned read/write and sync initialization and submission selection were
inspected separately. Linux polling selects `Decision::Blocking` before operating;
io_uring chooses unsupported-opcode fallback before submitting the operation.
The Kascada transfer/sync retry retains the exact admitted operation and uses a
preaccepted capacity waiter reset before submission. Actual syscall errors remain
terminal in this slice; explicit EINTR continuation belongs to KAS-16.

The fixed contention flag and bounded second try-lock close the release-before-
registration race. Dispatch releases both guards before notifying contenders.
Stable full-queue refusal produces no self-notification; close and observation
reader/worker release have independent notifications. No accepted helper job is
cancelled by a refusal or lost receipt.

Independent command:

```text
cargo test --offline --manifest-path vendor/compio-driver/Cargo.toml --features polling,io-uring --lib asyncify::pool_tests
```

All 11 tests passed, including mandatory actual Poll/io_uring operation return,
typed-error distinction, stable-full pending, contention handoff and actual join.
Source hashes are frozen in `docs/design/compio-helper-refusal.md`; this review
covers that freeze. IOCP is source-reviewed only, not runtime-qualified on Linux.
These checks do not establish power-loss durability or whole-project resource
qualification; the canonical preparation integration has separate acceptance.
