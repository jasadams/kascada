# KAS-16 independent append actor review

Read-only review by the owned-state/timer prerequisite agent, 2026-10-04.
No remaining blocker found in the actor/failure/resource scope below. This clears
this review's original findings; final constrained whole-tree qualification and
milestone acceptance remain the coordinator's gates.

Reviewed source:

| File | SHA-256 |
| --- | --- |
| `src/storage/append/driver.rs` | `ab043904c9de210853687137dfab2b0d352e6338588c74ba47ee285614875bdf` |
| `src/storage/append/driver/tests.rs` | `37baa9b2c5c74ca48b83541741b120f2ab1c556b2e5cfd3a7e878aa4ef3460c9` |
| `src/storage/append.rs` | `c5e062cac348f54767dc630678ee8e87d9750293cebec4d25463a0de84c5c089` |
| `src/storage/append/readback.rs` | `4b5ebe61e002e365182b689b0da43e504ada5e629bda607e85420bfb27150410` |

The original actor Drop blocker is fixed by a preaccepted retirement guard with
its own funded mailbox alias and owner-scoped fence handle. Actual Drop fences,
sets Offline, wakes readiness and terminalizes at most 32 typed request slots.
Queued unaccepted native proofs are returned unchanged; accepted requests cannot
pretend to return their original source. Detached interest retires only at actual
terminal processing. Waker panic is contained during guard retirement. A strict
unpolled task-launch refusal disables this guard before returning the exact
PreparedPartition/initial plan, preserving retryable ownership. Normal retirement
disables it only after active CPU/I/O/read work is finished.

The original fairness blocker is fixed by one event per yielded actor turn and
resumable admission/readback cursors. Lookup, duplicate-history and readback
steps examine at most 64 cells, leaving headroom for fixed mailbox/event work.
History128 plus a mailbox interest visit was independently identified as too
large and corrected to 64. Stop, oldest CPU/I/O completion, read completion and
collection deadline are polled before the next cursor step or mailbox request.
No whole multi-turn producer lookup/history search is awaited inside one event.
The fixed mailbox is 32 slots; committed history is 128 groups of at most 32 native
ranges. These are explicit finite ceilings, not unbounded allocation policies.

One in-flight group and one collecting group preserve immutable predecessor
context and physical growth lineage. Complete CPU/I/O/disk/effect plans predate
membership; source-bound proofs remain exact, and absent producer state cannot be
invented by a later refusal. The oldest accepted member arms the reusable 1 ms
deadline; later members do not extend it. No idle CPU/file slot is retained by an
empty collection. Closing rejects queued/cursor work while draining already
accepted groups and read work. Errors fence and prevent following dispatch.
Actual I/O is consumed on the explicit failure path; panic/cancellation retains
accepted jobs under their independent supervisors until real retirement.

Both actual task allocations are funded before launch: the measured inner
Driver::run frame and the outer ActorTask representation. Current test-build
measurements are 237784 and 96616 bytes respectively (334400 combined, plus funded
terminal overhead); Driver is 96600 and Mailbox 15976 bytes. The actor frame itself
is not 64 KiB. Framing payload-work and readback task ceilings are separate checked
bounds; no smaller actor-memory claim is made here.

Independent final GNU polling and native runs each passed all 13 append entries:

```text
KASCADA_TEST_DRIVER=<backend> cargo test --lib storage::append:: -- --test-threads=1
```

These include exact preaccept-source refusal, stale mailbox generation, interest
detach, actual owner retirement, four real tracked actor panic phases (including
a held pre-fdatasync operation), initial EpochStart gating, real canonical sync,
held-sync pending retries/two-group order/flush, actual supervisor Closing under
full Native and FileJobs pressure, committed readback/header corruption and
actual none/LZ4 EOF damage. Joined fixtures require zero volatile memory/count
usage. Earlier stale sync-gate runs were explicitly terminated and are not
passing evidence. Four read-permit tests and two timer tests also passed
independently on each backend; their detailed scopes are in companion reviews.

This is a single-owner below-Serving append/readback engine qualification. It
establishes neither Kafka response/ACK compatibility nor restart recovery,
replication, power-loss durability, production catalog issuance or performance.

A later independently reviewed bounded-retirement delta updates driver SHA-256
to `234f5e0c725c4195cc8cbad0f9c72c05749c7e3c93371ef607f317f107a7755e`.
The dedicated yield/reap8/yield turn preserves the above event work bound and
retires only actually joined tasks. Independent full append reruns passed 19/19
on each GNU backend, including two-owner FIFO and additional authority/librdkafka
fixtures; the ENOSPC entry was explicitly inert without its opt-in tmpfs env.
See `task-retirement-review.md` for exact source and lifecycle scope.
