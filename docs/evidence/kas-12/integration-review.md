# Independent KAS-12 integration review

Reviewed 2026-10-04. No remaining blocker for the inactive codec/CPU primitive
scope. This review does not qualify an append engine, recovery implementation,
Kafka handler, filesystem synchronization or physical power-loss behavior.

## Frozen inputs and independent check

| File | SHA-256 |
| --- | --- |
| `src/cpu.rs` | `40e0c75401ad8ffd13bb4535eb23d35799847b46a9dbd1c4de5d486c5c169736` |
| `src/codec/envelope.rs` | `31be5588212ab666073e44fca5fac844d83ee2a0301c5bf91f644840a907affe` |
| `src/codec/native.rs` | `9f804aea98d969443f2b89d1356d0f5d22fb70d167b0b24b84b7704b76508564` |
| `src/codec/state.rs` | `cadd1b92df6b3510cd03c240c0c84605d86ff783409ec879b01ea6c0c3e8834b` |
| `src/codec/coordinator.rs` | `73911f746c2f51bb12d6cdcdd7b1a55990c1c4a5a5b2b7171bf74d648f3ce621` |
| `tests/cpu_contract.rs` | `c3e656564ea8d893edcd3db04748159c5c29c4f69b660a9756f4ee93486abdca` |
| `Cargo.lock` | `f1886998cebead3579c58326dd04e134186e4b1217920d15d8ea100b59cc9ee0` |
| `docs/design/coordinator-codec-registry.md` | `2b88cb9c73dad1d21d6269e1a56c41b129637333eeef3a1f92bacece629595a4` |

Independent execution: `cargo test --offline --test cpu_contract` passed all
13 tests in the GNU host build, using the test's default polling driver. This
review did not independently run another driver or MUSL/container qualification;
those are separate root evidence. Native codec 12 tests, final state codec
12 tests and independent Python oracle 23 tests were also checked separately.

## Ownership, admission and work bounds

`CpuHandle::prepare` binds execution pools to the current Foundation, checks
owner readiness and ranges, and constructs limits from the actual validated
configuration. It checks complete execution/output plans before reservation;
permanently impossible plans return InvalidInput. Shared immutable input retains
its allocation lease, while local/global Validation, ValidationJobs, terminal
metadata and precharged output/scratch remain owned by the job/completion.
Borrowed state/coordinator validators are constructed inside the CPU worker stack;
there is no self-referential job or mutable partition state transferred across
workers. Their fixed stack representation is included in the execution plan.

A counted owner DrainWatcher launches before queue handoff. Receipt cancellation
removes interest but cannot abandon queued/running work or refund its retained
credits. Completion publishes a monotonic terminal flag and wakes receipt/drain
waiters independently; the supervisor drains owners and joins the CPU worker.
Results require the originating owner/runtime token before application, including
successful completion during Closing. Codec errors are typed results, rather
than being misclassified as worker panic or durable publication.

Digest scans SHA256 and CRC32C in half-quantum input chunks, charging both passes.
FrameChecksum handles only the fixed header on admission and hashes payload in
bounded chunks. Native validation and header planning retain scalar state,
charged LZ4 workspace and bounded incremental passes. State/coordinator documents
are offload-only: each walker step is bounded by 64KiB and configured item count,
clamped to 256. The worker yields between steps. This is not round-robin service
among queued CPU jobs or a guaranteed wall-clock latency bound: the single worker
finishes one finite job before taking the next.

The default snapshot staging ceiling is explicitly 16MiB with two snapshot jobs
inside the 32MiB aggregate Checkpoint pool. The 32MiB schema ceiling is separate.
The 17MiB digest test explicitly configures 20MiB staging and one snapshot job;
it exercises actual configured admission, not the default profile or an invented
limit obtained by dividing a pool. CPU ValidationJobs do not replace the future
checkpoint publisher's snapshot-job/pool admission.

## Consequential scope and activation gates

AssignNative accepts an opaque, copyable NativeSummary and source separately.
The header plan checks the original 61-byte header and recomputes original CRC32C.
This detects ordinary mismatches but is not source identity or authentication:
a different malformed payload with a colliding CRC and matching header could
satisfy those checks. Its current contract requires the exact same immutable
source previously validated. That trusted-caller precondition is acceptable for
this inactive primitive; summary/header success must not be treated as permission
to append an arbitrary candidate buffer. Before L2 publication, retain the exact
validated SharedBuffer/range in an opaque source-bound capability, or independently
validate the candidate records. A fixed header plan is not committed authority.

State/coordinator validation proves the reviewed structural/static registry only.
Live historical expected versions, journal order, catalog/file identity,
producer activity pairing, configured retained-state allocations and publication
barriers remain subsequent owner responsibilities. CpuStats.bytes is not a
uniform throughput unit: digest reports logical input bytes, native validation
reports charged multi-pass work, and state walkers include conservative work
allowances. These numbers must not be summed or compared as equivalent payload
throughput. Allocation/RSS or queue latency qualification is separate evidence.
