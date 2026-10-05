# KAS-10: owned file and CPU adapters

Recorded 2026-10-04 for [KAS-10](https://trakkt.app/issues/KAS-10), slice F4.
[Design decisions](../../design/owned-adapters.md) define ownership and admission;
[dependency additions](dependency-patch.md) describe the narrow Compio changes.
These primitives do not implement a Kafka broker, partition append authority,
commitment, recovery, or a durable producer acknowledgement.

## Implemented scope

Owned real positioned read/write, fdatasync/fsync, directory synchronization,
relative-directory rename and checked descriptor close. Admission owns file,
buffer, task, result and eventual-close reservations before submission. Refused
read/write admission returns the original buffer; terminal errors preserve the
known successful prefix without asserting that the failed range was unchanged.
Dropped receipts only drop interest. Wrong-runtime/owner results cannot authorize
state mutation, and Closing permits already accepted work to finish.

One live adapter per owner enforces local/global job and synchronization limits.
File opcodes currently serialize on one lane per owner in both driver modes.
Each owner has one prestarted file helper with one queued slot; native opcodes can
fall back to that helper. Descriptor close retains its owned job across proven
helper admission refusal, parks with a fixed capacity waiter, and runs exactly
once after all descriptor references retire.

One global CPU worker with a fixed four-slot queue shares authoritative quotas
across owners. Only typed immutable CRC32C and u64 endian-serialization work is
accepted. Cooperative execution yields by configured bytes/records; complete
oversized plans are invalid input, not retryable pressure. Accepted offload has
an owner-tracked watcher before queue admission. Worker panic fails accepted
jobs, closes broker admission and is reported by final join.

## Evidence and limits

GNU and MUSL each passed **116 checks**. Formatting, strict all-target Clippy and
Python compilation passed. Native and polling containers each passed **51 checks**
using the same six static MUSL artifacts: 18 library, eight real-file, seven CPU,
five helper-capacity, 12 runtime and one task-permit checks.

Final commands, frozen source/artifact hashes and qualification outcomes are in [verification.json](verification.json). Both backend containers run the same
static MUSL contract artifacts, with one CPU, 768 MiB and no network. Fixture
assertions check actual runtime drivers; cgroup readbacks check imposed limits.
Owned container cleanup and artifact identity are recorded independently.

Real fixtures exercise file contents, namespace barriers and helper pressure.
Injected short/zero/error outcomes qualify continuation decisions; artificially
held jobs qualify ownership/deadlines, not physical disk stalls or power loss.
A held helper lifetime witness qualifies drain ordering; an actual catalog/root lock does
not exist yet. Integrated 1 GiB/768 MiB pressure and health qualification remains
KAS-11. Linux is the qualified platform; no throughput or full durability claim
is made from these isolated fixtures.

The [initial retirement-test failure](initial-retirement-test-failure.txt) is
preserved. It exposed a test assertion that assumed result consumption also
retired the independently scheduled CPU drain watcher. The corrected fixture
keeps the result-retention assertion and waits with a deadline for actual terminal
watcher retirement before requiring all credits to return.

## Independent review

Separate agents implemented file and CPU work and independently reviewed failure
behavior. Applicable findings included close ownership under helper pressure,
capacity-notification lost wakes, authoritative per-owner adapter limits, CPU
watcher-before-admission ordering, stale runtime checks, complete-plan bounds,
terminal publication before panic handling, panicking notification cleanup, and
partial-write progress. Final independent review found no applicable unresolved
blocker. Internal Compio panic with an outstanding kernel opcode was not fault
qualified; task failure remains node failure, without an automatic retry or
recovery promise.

[Harness failure review](harness-review.md) records independent cleanup and
interruption diagnostics separately from real container qualification.
