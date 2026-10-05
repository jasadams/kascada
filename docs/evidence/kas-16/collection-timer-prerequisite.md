# KAS-16 collection timer prerequisite

Implementation qualification, 2026-10-04. The coordinating agent independently
reviews this code; the implementation agent does not claim self-review is an
independent acceptance gate.

Frozen source hashes:

| File | SHA-256 |
| --- | --- |
| `src/runtime/timer.rs` | `3562f3d7859d9524f1c54da0731ec07977dde41541dd823f8ed527de130c1844` |
| `vendor/compio-runtime/src/time/reusable.rs` | `cf61fbaee58677c599901082441013acbb696e9e16475d056230f4c76dabaede` |
| `vendor/compio-runtime/src/time/runtime.rs` | `422715d5394eae5afd68cce4faecdb176fed12dc54f66a2ac68787ae99da10b8` |
| `vendor/compio-runtime/src/time/mod.rs` | `458e8a64f7616e4c59d10f30c4e662df78103a2346e85cf1283140d91dac2dba` |

The vendored 0.12.6 package's exact source/notice provenance is retained in
`vendor/compio-runtime/KASCADA-PATCH.md` and `LICENSE`. Cargo uses a local patch
for this pinned runtime. Ordinary BTreeMap timers, executor and driver semantics
remain unchanged. Coordinator-owned runtime startup installs the reusable arena
before publishing the owner report/runtime-live flag and Foundation Ready. The
same Runtime retains the arena across startup and factory block_on calls.

One fixed typed allocation holds at most `min(configured partitions,128)` slots;
each slot embeds its heap-index cell. The exact checked Layout plus inline arena
and actual boxed funding payload is reported before install. Its real Native
lease stays inside the arena until actual backing retirement and last runtime/
timer reference Drop. Each CollectionTimer separately preclaims its actual inline
layout before claiming an exclusive dormant slot. Slot exhaustion and duplicate/
invalid install return without changing the old arena or losing funding input.

No dormant slot is armed at an artificial future time. Arm/rearm/disarm perform
one bounded heap repair; deadline readiness is latched until rearm/disarm. Runtime
expiration processes one due timer per turn, leaving a zero next timeout while
more due work remains. Maximum heap depth is seven; two comparisons and one swap
visit at most fourteen heap/slot cells per level, so fixed operation/expiration
work fits 128 cells. Startup initialization and final array retirement visit at
most 128 cells. Accepted operations validate assignment and remain usable during
Closing without ordinary admission or timer storage allocation.

Passed qualifications:

```text
cargo test --manifest-path vendor/compio-runtime/Cargo.toml --features time --lib time::reusable::tests -- --test-threads=1
cargo clippy --manifest-path vendor/compio-runtime/Cargo.toml --features time --lib --tests -- -D warnings
KASCADA_TEST_DRIVER=polling cargo test --lib runtime::timer::tests -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib runtime::timer::tests -- --test-threads=1
```

Four vendor tests and two broker tests passed on the final source. Vendor evidence
covers 128-slot exhaustion, 4096 heap rearm/repair operations with invariants and
fixed backing pointers, equal deadlines, real deadline wake/latch, ordinary timer
coexistence, one-expiration turns with overdue timeout zero, unchanged funding
refusal and funding retention until the last timer drops after Runtime Drop.
Broker evidence covers exact pressure rollback, actual deadline without credit
growth, exact timer representation refunds, idle timeout absence, and an actual
supervisor Closing handshake under saturated Native bytes followed by arm/wake/
disarm and zero final memory/count use after Foundation joins.

The real deadline wait can also retire earlier fixture I/O tasks. Consequently
its global Native assertion permits decreasing usage, while immediate timer Drop
requires the exact 128 representation credits to refund; the separate Closing
fixture saturates the remaining budget before accepted arm. This avoids treating
unrelated asynchronous retirement as timer allocation.

The initial ceiling is an explicit earlier actor admission limit. There is no
wall-time wake precision guarantee, timer task, idle periodic wake or durability
authority. Canonical actor integration must still arm the oldest accepted
member's one-millisecond deadline and poll this one timer alongside receipts and
mailbox work. Global Clippy/final constrained integration are coordinator gates;
concurrent actor warnings are not hidden by this prerequisite.

Startup-order correction independently reviewed and rerun: exact Native funding
is installed during Starting, after actual driver verification and before Ready.
An installation error/panic unwinds the actual Runtime/arena before the worker
reports finished; supervisor failure closes the Foundation and actual joins
remain required. No owner token/runtime retention cycle or early backing refund
was found. The unchanged `every_owner_reuses_foundation_budgets_and_tracked_tasks_hold_global_credit`
runtime contract passed, and both timer tests passed again on GNU polling and
native. Reviewed runtime.rs SHA-256:
`8d26bd26bbc55dda1b961014f93e5b4f9f0064f71b22013d066a3a2577f9dc6b`.
