# KAS-16 owned state prerequisite qualification

This records the implementation agent's qualification of owned producer/epoch
primitives, below Serving. It is not an independent review of its own code or
qualification of the canonical append driver. The coordinating agent reviews
integration separately.

## Producer table

`producer_owned.rs` uses a fixed open-addressed array sized from the actual
configured producer limit: default 4096 live rows and 8192 slots. The local
producer-count budget is charged and configured; existing global producer-count
and memory quotas remain mandatory. Other quotas can honestly refuse before the
global count upper bound is reached. No PID magnitude cap or unbounded map exists.

Lookup visits at most 128 slots per call and returns a source-pinned continuation.
Keys/vacancies retain the exact table control allocation and checked slot
generation/version. Keys used for committed application must be precharged before
write; `get_mut` obtains no admission. The canonical driver must reschedule bounded
lookup/initialization steps rather than loop indefinitely in one owner poll.

A detached reservation owns an existing `ProducerEntry`, its real count/backing
credit, and the prospective slot. It does not create a live row. Installation
requires the actual noncloneable first `PreparedEffect`, pending count one,
ordinal one, exact entry/effect identity, matching PID and absent committed state.
It returns the same effect with the installed key without allocation/admission.
Discarding the effect cannot leave an installable invented row; replacing the
entry with a different PID or a same-PID checkpoint-seeded entry refuses unchanged.
A separate future restoration path must require validated checkpoint provenance.
The table neither allocates producer IDs nor grants durable authority.

Sequence/retry/expiry policies remain in the existing reducer. Two pending effects
for a producer retain its projected/committed FIFO semantics. Removal requires an
exact matching row with no pending, committed or projected state, after committed
expiry; it leaves a tombstone and advances checked generation/version.

Before allocating slots, construction preaccepts a supervised retirement task.
Drop transfers the real backing to that task. Each poll pops at most
`min(128, 65536 / (sizeof(Slot) + sizeof(ProducerEntry)))` slots, including occupied
boxed entries, before yielding. Actual allocation/count credits remain until
those resources retire. No shutdown reservation, leaked backing or permanent
volatile count retention represents physical uncertainty.

Seven GNU tests passed independently on polling and native backends. Fixtures
cover 129 colliding rows, modular sequences and higher producer epoch FIFO
publication, wrong-table effects, discarded first effects, count/backing pressure,
actual configured 4096-row refusal, all 8192 tombstones with exactly 64 bounded
lookup turns, partial initialization and populated retirement, retired-key pins,
and both replacement attacks. Every fixture performs actual Foundation joins and
asserts zero final usage in all memory/count pools.

## Epoch and exact allocation correction

The same qualification reran all seven owned epoch tests on GNU polling and native
after integrating the exact fixed-slot allocator. Epoch count/effect/control
credit is claimed before IO; post-sync application has no fresh admission.
Same-C replacement transfers existing count at capacity. Dropped effects or
interrupted transitions fence Offline while their volatile resources retire.

The corrected Closing fixture uses a host readiness handshake and an actual
supervisor `Foundation::close()`. The owner awaits `ctx.stop()`, asserts
`is_closing()` and failed ordinary `validate(token)`, then commits under fully
held Checkpoint/Epochs quotas. Actual joins release every memory/count budget.
The earlier fixture merely subscribed/dropped the stop waiter: its Closing claim
was incorrect and is superseded by this corrected evidence.

Both modules use `buffer::try_fixed_slots`: an exact checked typed Layout and
representation are funded before Global allocation; the returned Vec has zero
initialized length and exact capacity. This replaces post-allocation rejection
of possible `try_reserve_exact` overcapacity. Independent review of the helper
found matching allocation/deallocation layout/allocator, preserved lease refusal,
and no uninitialized destructor exposure. Its two helper tests were run by the
coordinating agent; integrated owned tests exercise real nontrivial retirement.

## Frozen sources and limits

| Source | SHA-256 |
| --- | --- |
| `src/storage/reducer.rs` | `7fe0d3a48765ed13f26390aca331546dc833fe45bedc96984895291c507f9f77` |
| `src/storage/epoch_owned.rs` | `e0071eef43ad68bcdb4969964bf723e80ef7f973891d5b97029ef02ad49a469d` |
| `src/storage/epoch_owned/tests.rs` | `1afdadc4a5590427da9f3188a1a79e18df98f0a4b7a074245557ba2b76d49780` |
| `src/storage/producer_owned.rs` | `dd37a06a9ddb6e634f15f69a3ef39f2c43cc5a77efb6e2a97355e8387785d53c` |
| `src/storage/producer_owned/tests.rs` | `2f16067147a6f846dbf57784590104d7b370b9e88d66fbb080d6137280906b6d` |

Global strict Clippy currently encounters concurrent unfinished framing/authority/IO
integration diagnostics; these owned sources/tests emitted none. Full broker and
constrained matrix qualification, canonical driver integration, opaque durable
authority, synchronization receipts and Kafka/Arcstream readiness are outstanding
separate gates. No storage durability or producer acknowledgement claim follows
from this state-only qualification.
