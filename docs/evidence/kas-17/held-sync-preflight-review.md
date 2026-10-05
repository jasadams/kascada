# Independent held-sync duplicate diagnosis

The rebuilt KAS-17 GNU native suite stalled in the existing held-sync duplicate
qualification. Read-only GDB attachments to the owned test process were detached
without changing its state. The CPU worker was idle in its empty queue; the native
owner remained alive while Foundation destruction waited for actual joins.
The supervisor error was `local task panicked`. A narrow read of the owned test's
captured panic output identified the original anonymous Pending assertion at
`src/storage/append/tests.rs:1206`; its unreleased qualification gate prevented
normal diagnosis completion. Parent terminated that failed matrix and retained
its unchanged-source evidence.

The only diagnostic source edit adds the existing ReleaseGate guard immediately
after this test's gate allocation and replaces the anonymous boolean loop with
named, equally strict duplicate/second/flush Pending assertions. Unexpected
Native terminal results report the exact error and whether the original proof
was returned. No engine code or expected ordering/durability assertion changed.

The exact test initially passed GNU native and GNU polling. Bounded35-second
native subprocess repetition reproduced the duplicate terminal error on run16;
a second repetition with input-return diagnostics reproduced on run5:

```
duplicate must remain pending before held sync release:
error Cpu(Pressure), original_native_returned=true
```

Both failing owned subprocesses were bounded and terminated by their wrapper after
the host drain deadline; there is no claim that panic/drain completed correctly.
The added guard did not cure that separate observed shutdown failure.

The returned source proves an unaccepted append-plan refusal rather than an
accepted framing-dispatch failure. The actor's Ready path attempts to create an
otherwise unused collecting group before Core's canonical reducer recognizes a
duplicate. Concurrent validation can legitimately occupy the two-job shard quota;
a duplicate must not require a new framing/write/growth plan to wait for its
already accepted range. The sound correction is a shared, checked classification
step in Core before group planning: Duplicate follows the existing pending/history
path, while New alone requires the full existing group admission and commit path.
Source/assignment/deadline/known-producer checks and deterministic reduce_batch
semantics remain shared; no duplicate sequence reducer is introduced in the actor.
No producer state, A, broker activity or physical ownership changes for Duplicate.

The parent-owned correction now shares canonical classification before group
planning. Independent source review found no blocker: source/binding/deadline and
known producer checks are retained; the canonical reducer runs without absent-row
allocation; New alone enters the existing sole membership path, rechecking source,
deadline and base==A synchronously. Duplicate uses the existing collecting/flight
and bounded history route without advancing A/time or reducer state.

A deterministic actual held-sync regression saturates every spare FileJobs credit
AFTER both Native proofs are independently validated. It requires the duplicate
ticket to remain Pending before sync and keeps those spare credits unavailable
until both original and exact duplicate committed receipts have completed. The
same new tests/harness against all334 hash-verified archived retirement-baseline
sources fails with `Io(Admission(Exhausted)), original_native_returned=true`. That
red fixture and record remain beside its failed matrix.

The qualification harness also uses its existing funded output alias in a terminal
Drop guard constructed before its async future. Panicking or dropping unfinished
work publishes failure and wakes the waiting fixture root, without new resource
admission/aliases; normal results remain unchanged. An actual tracked panic fixture
proves the waiter receives failure and Foundation preserves `local task panicked`
while all memory/count budgets return to zero after real joins. The deterministic
old-source duplicate failure also now drains promptly rather than hanging.

New pressure and actual panic fixtures pass GNU polling and native. The original
strict held-sync test passes20 consecutive corrected native runs. Source hashes:

- Core `8efd6a316ebc2fb0e60b153061cff924c3b8c76d2ce775450da2a20f95e6396f`
- Driver `39354aa224e190f9a1626245a0aa5c5cf89e154c6d3d6da1905dcb950f312664`
- Tests `a37be726e59c2ea072930c605c69c13cbff01586b0499ab2e37e137d30294427`

Broader final GNU/static qualification remains a required gate. This is causal
resource/admission and panic/drain evidence, not a Kafka or milestone completion claim.
