# KAS-15 preparation and task handoff ownership review

Independent source review on GNU Linux x86_64 with Rust 1.98.0. This is an
ownership/accounting review and targeted test record, not the final constrained
static qualification, production catalog issuer, append engine or Kafka ACK gate.

Reviewed source hashes:

- `src/runtime.rs`: `ed3ab646fb9a697185248ee61378a1d75964d2a5d2f90ddd38668c1cbfd80bbc`
- `src/config.rs`: `718967b90bda75eb46d61a30ba2cc8f682717c53853bfda5de6d1fdcaeb4a0c7`
- `src/storage/preparation.rs`: `354beaee8ebc8d6c240011a5d0984945b281fb281aed13724b465e342d1f89db`
- `src/storage/preparation/tests.rs`: `574a480fa6f68c2408b56d2469a0b40153dfafc3c059c45c24a6f367168d58ac`

## Preparation ownership

The consumed owner and opaque grant remain in one accepted, supervised task.
Full checkpoint/state shape validation and three whole-file SHA jobs finish
before filesystem work. The immutable precharged definitions are private and
cannot be replaced by externally mutable sources. Fixed empty outputs are 160,
224 and 340 bytes, totaling 724; this bounded owner encoding is not a license to
encode or scan populated snapshots on the owner.

The namespace inventory bounds the exact six final/temporary names. Existing
bytes must match complete qualified definitions. A checkpoint without its source
segment, or state without either dependency, is damage. Dense missing-file slots
preserve segment/checkpoint/state order during partial recovery. Reconciliation
and missing-file publication are both preaccepted before mutation; partial resume
can occupy two synchronization slots. No fresh post-write admission is required.

Missing-file disk claims stay reversible until the bundle can execute. Retained
objects have their exact I/O identity; successful namespace witnesses resolve
category overlap without duplicating total/object charges. Terminal unstarted
slots refund only by consuming the exact opaque never-attempted proof. Known
orphan handles, physical ledgers, close observers, namespace-retirement and close
proofs remain in fixed arrays in Work and then Failure. Failed or uncertain
cleanup cannot turn Drop into a physical refund.

The reversible failure predicate requires all three conditions: no mutation has
started, no canonical or orphan physical ledger is retained, and the error is an
explicit admission-pressure class. The flag is set before executing either
namespace plan. There is no fallible operation between retaining physical claims
and setting that flag. `into_refusal` returns the original owner, grant and error
only under this predicate; other failures fence the owner and retain obligations.
Read-only handles on a refused attempt can retire through supervised close.

The qualification caller uses at most four attempts for these explicit refusals.
That bounded caller policy does not add a retry loop inside the engine or retry
an uncertain mutation. The explicit post-admission pressure test proves zero
retained objects, preserved Nonserving ownership and unchanged grant, then a
successful later attempt. Private prepared evidence is created only after the
complete barriers and renewed owner/grant checks. It grants no Serving authority.

## Task handoff envelope

All launch refusal checks occur before allocation. The future is boxed/pinned
before Compio insertion, using its already reserved maximum frame bytes. Its
original TaskCredit survives actual join. Shared caught_pinned handling still
catches polling and destructor panics; drain does not cancel accepted obligations.

An independent temporary Rust program using the same caught_pinned/outer async
source measured a 56-byte wrapper for both 1-byte and 70,001-byte futures. A
source-replicated Compio 0.1.4 header using the actual public dependency types
measured 56 bytes, its future/result union 56 and TaskAlloc 112. An independent
tracked-task representation using actual Admission, Lease and JoinHandle types
measured 112 bytes. Combined fixed task/track representation is therefore 224
bytes for this pinned platform and feature set, before small synthetic panic
messages. Dynamic future storage is separately charged; cloning the existing
Shared Arc creates no new backing allocation.

The new 1,024-byte validated terminal minimum conservatively covers these fixed
controls; every actual wrapper is also size-checked at handoff. This estimate
does not bound caller-created arbitrary error payloads, allocator size classes,
RSS, stacks or kernel memory. Dependency/features/platform changes reopen the
representation review and constrained qualification. The default remains 64 KiB.

## Targeted verification

- `cargo test --lib storage::preparation::tests`: eight tests passed with default
  parallel execution, including the explicit reversible-pressure test.
- `cargo test --lib terminal_reserve_covers_fixed_executor_control_for_custom_profiles`:
  passed; a 1,023-byte reserve refuses and 1,024 bytes validates.
- `cargo test --test runtime_contract --test runtime_permit_contract`: thirteen
  tests passed on the reviewed change. Before the new floor, the same handoff
  passed all thirteen with polling and native drivers.
- `python3 tools/test_publication_oracle.py`: twenty-five independent oracle
  tests passed during this review. The expectation JSON is not durable authority.

An earlier seven-test parallel preparation run exposed CPU admission pressure
and failed because the fixture treated every accepted-task error as damage. The
isolated test and serial suite passed. The reviewed change preserves the precise
CPU failure and exposes only proven pre-mutation pressure as a reversible refusal;
the bounded fixture now handles that ordinary backpressure explicitly. This
record does not claim pressure disappears or that repeated parallel stress has
been qualified. No source blocker remains in this review scope.
