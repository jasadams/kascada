# KAS-18 isolated roll CPU prerequisite

This is an encoding and equality-proof primitive, below publication and Serving. No roll writer is activated. Immutable intent/header/final images are ready and validated before any namespace I/O. The CPU output does not authorize generation creation; the guarded metadata chain must obtain its domain-bound capability from actual durable intent publication.

## Integration scope

Apply `handoff/roll-cpu.patch` after the reviewed complete-inventory checkpoint prerequisite. Its `cpu.rs` base is the current main CPU module (including actual execution retirement/readiness); `checkpoint.rs` is relative to the complete-inventory staging module. New files are `cpu/image.rs`, `cpu/roll.rs`, and `cpu/roll/tests.rs`. Exact bases and resulting hashes are in `handoff/source-manifest.json`.

Copy the independent fixtures under `tests/fixtures/kas-18-roll-max/` with their provenance. Do not copy the isolated runtime, storage checkpoint compatibility adapter, or the whole isolated tree. The one-row adapter inherited from earlier inventory staging is excluded. The original eight checkpoint test files are byte-identical to the reviewed inventory prerequisite.

## Typed boundary

`RollStaging::prepare(ctx, count)` precharges exact original and successor arrays, Plan/representation, and credits before allocation. The original array remains immutable. `into_input` consumes staging and an exact `AdmissionScope`; failure returns both. It preclaims three output buffers and one shared shape-validation workspace before submission. Count must be 1..511, within configured physical-object bounds. Supported roll worker quantum is at least 64 KiB and eight cells; prepare/configure/CPU submission all reject an unsupported profile before accepted execution.

`RollMetadata` holds the exact original StateMetadata, original whole-state SHA, historic header, terminal SourcePosition/C/epoch, explicit checkpoint SourcePosition, and PendingRoll. Its original lifecycle operation is preserved; the pending operation is a separate maintenance identity. Scope identity, active/header/base/predecessor, revisions, high-water successor, current epoch and checkpoint anchor bounds are checked before output planning.

The worker re-encodes and shape-validates the exact original state with the shared codec, compares its whole SHA and ordered field-four digest, then derives the complete successor inventory. It emits Preparing intent, the 160-byte successor header, then stable Active state. Original and derived arrays are separate; only the derived final row changes Preparing to Active after intent bytes are immutable. Existing Sealed inventory and checkpoint reference remain intact.

`EncodedRoll` is opaque. Read-only metadata, hashes, original/final inventory summary and `matches_scope` permit the canonical owner to match its exact reservation. Equality with a scope from another actual owner is false even when storage identity scalars match. The owner must check this before publication; no durable authority is inferred from CPU validation. `into_parts` transfers the three immutable buffers and hashes without re-encoding.

## Shared bounded work

`ImageKernel` is the sole shared continuation/payload CRC/snapshot header/whole SHA kernel used by checkpoint and roll. `validate_image` runs the existing borrowed ShapeValidator on worker stack, with explicit bounded yields. No alternative wire serializer or fabricated checkpoint is introduced.

All worker turns cap 64 KiB and 128 cells. Original digest and final digest/derivation each visit at most 42 inventory rows per turn. Header encode/decode/equality/hash is a fixed 1 KiB/eight-cell stage. Predecessor generation is cached, so row traversal does not hide repeated predecessor-array visits. Buffers, row allocations, workspace, scope and terminal backing remain funded through actual CPU retirement. CPU readiness and watcher behavior retain the current main implementation.

## Executed evidence

Seven roll tests pass on GNU native and polling (`roll-native.log`, `roll-polling.log`). The unchanged eight checkpoint tests pass on both (`shared-checkpoint-native.log`, `shared-checkpoint-polling.log`). Strict all-target Clippy and formatting pass (`roll-clippy.log`, `roll-fmt.log`). Independent peer review is recorded separately.

The roll tests execute actual off-owner CPU work for first and second complete images and maximum 511→512 inventory. Maximum images match independent stdlib-generated binaries; direct continuation inspection also checks per-stage bytes/cells, validator maxima, unchanged allocations and bounded multi-turn progress. Other cases verify complete preflight pressure rollback, malformed metadata/source digest rejection before derivation, exact returned input on CPU/cooperative refusal, independent owner-scope mismatch, detached receipt retirement, and real Foundation Closing under saturated Checkpoint/Native/Validation/job pressure with zero resources after joins.

The maximum fixture is a synthetic structural inventory model. It proves exact encoding and bounds, not 511 observed journals or their rolling CRC. Existing first/second literals and the production host oracle qualify image/source relations separately. These tests do not claim roll I/O durability, restart recovery, power-loss safety, protocol compatibility or throughput.
