# KAS-15 primitive architecture and failure review

Scope: typed payload serialization, root-bound one-file/three-file publication,
the shared positioned-transfer implementation and exclusive SharedBuffer recovery.
These primitives do not complete KAS-15 or activate a canonical engine writer.
Reviewed against the project goals, architecture, MVP and L2 contracts.

## Serialization

The borrowed checkpoint/state encoder covers empty and populated producers,
fixed five-range retry history, epochs, coordinator bytes, inventory, exact
checkpoint references, lifecycle/configuration and pending roll. Checked planning
computes complete field/total lengths before obtaining an exact-sized output
cursor. Errors retain borrowed inputs; a wrong output size leaves output unchanged.
Planning inspects at most 128 producer entries per call, with at most five retry
lengths per entry. Cursor steps write at most 65,536 bytes and construct at most
128 new scalar cells. A previously pending cell can also finish in that step;
this is not a claim of at most 128 total cells touched. Scratch is fixed at 64
bytes; a producer uses a 36-byte prefix and up to five 32-byte retry cells.

Serialization allocates no storage or authority capability. Owner/CPU integration
must charge actual planner/cursor/input/output representations and finish existing
ShapeValidator validation off-owner before publication. GNU's five encoder tests
were independently run and passed. Pending-roll coverage is a production-decoder
roundtrip, not independent literal/oracle qualification: extend that evidence
before the later roll writer activates.

## Namespace publication

Inspected these frozen sources:

- `src/io.rs`: `f18e2ed33a38ef5ac72ea095f9e3877a4f3e1c81c517ca1a74ce0ce5a46b9732`
- `src/io/publication.rs`: `daeb5b2fb32e8386164acf5205e743a033c03988689dda49c1c46413d1b6cd76`
- `src/io/publication/tests.rs`: `5d474568352ef0874ff4cf17ebe03a36a4a1dd6529854566439321057907b660`

The accepted plan preclaims buffers, charged names, file/directory handles and
their physical close tasks, helper output controls, helper box, verification FD,
capacity waiter and terminal representation before mutation. Fixed namespace
depth is eight; bundles contain at most three contiguous file requests and require
any partition.state replacement to be last. All files share the exact preclaimed
destination FileCore. A bundle uses one serial Job/SyncJob, one reusable helper
box/verification descriptor/waiter, and preclaims every file plan before the first
mkdir or temporary creation. Actual result/control layouts are charged by the
existing typed completion/task machinery. The successful saturation test keeps
the other synchronization slot and remaining descriptor capacity occupied.

One-file and bundle execution share execute_file and the authoritative
transfer_owned positive short-transfer continuation path. Errors return the
completed prefix; this review does not establish an explicit EINTR retry at
that layer. There is no new broker admission
between creation, whole positioned write, actual file fsync, rename and destination
directory fsync. Generation names use RENAME_NOREPLACE; only the explicit state
policy can replace partition.state. Root/handle pins survive Closing, cancelled
reply interest and physical close. Helper-local failed descriptors close on the
helper; returned artifacts retain tracked owner close and root obligations.

Review found and resolved two failure defects. Existing ancestors now receive
child and parent fsync, since EEXIST cannot establish durability after an uncertain
prior attempt. Every terminal-helper failure now reports whole-publication
mutation_attempted=true, including root verification failure before rename but
after the temp was created/written/fsynced. The regression actually replaces the
root pathname after file fsync, returns ESTALE with the synced temp artifact, and
independently reads the old-root bytes with no final rename or replacement-root
write. No implementation blocker remains in this low-level frozen scope.
Independently reran all eleven GNU publication tests; all passed.

Bundles preserve prior successful artifacts, the first failed outcome/artifact,
unstarted original buffers and cumulative mutation status. They stop at the first
failure; later canonical state is untouched. artifact=None is never evidence of
absence: ancestor/temp creation may precede an initial helper error. The engine
must reconcile exact recorded names/intents, never retry an uncertain operation
by guessing from filenames. These primitives perform no cleanup/unlink or disk
ledger reconciliation.

## Immutable backing recovery

SharedBuffer::try_into_owned uses the actual Arc::try_unwrap exclusivity decision,
not a racy strong-count observation. Backing/control references are private with
no Weak/raw Arc escape. Failure restores the identical strong reference and keeps
both allocation and reference credits. Success transfers the original OwnedBuffer
allocation/address/capacity/lease, then releases the retired sharing control and
reference metadata. It neither copies bytes nor permits mutation while a worker,
proof or remote reader still retains backing. Tests cover same-pointer success,
same-pointer refusal, zero-length backing and an actual remote holder's retirement.
Independently reran all four GNU shared-buffer recovery tests; all passed.

## Qualification limits and remaining prerequisites

The independent Python preparation oracle's ten tests were independently run and
passed. It checks exact fresh g1/g2 identity/epoch/revision/operation/configuration,
empty C/L/source anchors, inventory and whole-checkpoint hash reference, including
CRC-valid foreign identity/reference negatives. The fresh-state literal and
expected JSON ledger precede engine activation. The JSON ledger is qualification
input, not evidence of durably issued production authority or syscall ordering.

KAS-15 remains incomplete. Canonical integration still needs an exact durably
recorded Preparing creation grant, burned shared generations, semantic validation,
identity/hash-matched engine receipts, disk/category/emergency reservation and
physical-retirement cleanup/ledger handling. Uncertain publication must fence
mutation until canonical reconciliation. Publication outcome/failure tests around
every required barrier, close/reopen independent readback and constrained resource
qualification must cover the integrated engine before closure. Production catalog
transaction issuance is L3; no alternative volatile authority or temporary engine
is authorized by these primitives.

I/O completions and literal byte checks establish neither engine commitment nor
Kafka acknowledgements, producer idempotence, Arcstream replacement, distributed
fencing or physical power-loss durability. Required later L2/L3/client gates remain
explicit.
