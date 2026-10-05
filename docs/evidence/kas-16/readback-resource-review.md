# KAS-16 independent committed readback resource review

Read-only review by the owned-state/timer prerequisite agent, 2026-10-04.
No remaining production blocker found in the readback/resource scope below after
the coordinator corrected the two findings. Actor failure/fairness qualification
and final constrained integration remain separate gates.

Reviewed source checkpoint:

| File | SHA-256 |
| --- | --- |
| `src/storage/append/readback.rs` | `4b5ebe61e002e365182b689b0da43e504ada5e629bda607e85420bfb27150410` |
| `src/storage/append.rs` | `c5e062cac348f54767dc630678ee8e87d9750293cebec4d25463a0de84c5c089` |
| `src/io.rs` | `1bad43bcd078a36630f66e4eb1bfe6713fbf6a4b91e7b8fca8fd9bdea57c03db` |
| `src/io/read_parts.rs` | `f296e1a7f855a91377b64035d3bc2172ae1c56388e654c9d50f140ef8339f7ad` |
| `src/io/read_parts/tests.rs` | `bec1b9aea6bd07d261e4b916a02fabb23599cc63ba8cd3a8f2ae4795522ece65` |

The scan captures L, C, group sequence and the append-only history length once.
Private inline cursor/selection storage permits at most 128 examined cells per
step; the canonical actor requests 64. It never scans beyond the captured history,
returns one whole native batch containing the requested offset, or an empty view
at captured C. Selected native extent must precede that group's seal. Later
commits cannot add bytes to the captured view. The fixed 128-group history is an
explicit admission ceiling; no unbounded map or allocation is added by scanning.

Plans preclaim the source-scoped operation, actual response backing, complete
read job/handle/FileIdentity/helper waiter, actual LZ4 workspace, validator and
reply representations, and orchestration task. The physical descriptor is the
canonical source FileCore, checked against its physical ledger identity. Reading
never opens a pathname or imports another generation. The whole buffer remains
owned through generic authoritative short-read, raw-EINTR and typed helper-refusal
continuations. A dropped interest retains its actual job/descriptor obligation;
accepted execution permits Closing without new admission.

Two simultaneous task allocations are now explicitly funded: the actual boxed
`run` future plus the actual opaque `owned_work<Output,Work>` orchestration frame.
The same authoritative function constructs and measures the latter; a guessed
`ReadbackPlan` size no longer stands in for its allocation. The terminal reserve
continues to fund the existing handoff/task control separately. Their combined
future charge is checked against 64 KiB before either task is accepted.

Before inserting committed metadata, Core captures the exact 61-byte assigned
native header from the actual synchronized FramedGroup and checks assigned base
offset and leader epoch. Read execution requires exact known byte count and that
entire header, including fields outside native CRC coverage. Stored native
validation then checks CRC, record count, timestamp, PID/producer epoch/sequences,
expanded size and compression in at most 64 KiB/128-record steps. It retains
cursor state, yields and rechecks accepted scope between steps. Response bytes
remain original native/compressed bytes; no per-record output conversion occurs.

The coordinator corrected error classification: actual read syscall errors retain
`Io(System(error))`; successful EOF/short extent, wrong known header and native
validation failures are `Damage`. The actor may conservatively fence failures,
but a failed read is not evidence that a byte comparison proved corruption.

Independent final GNU polling and native reruns each passed all four read-permit
tests and all thirteen append tests. They include real short/EINTR/EOF read
continuations, actual Closing with saturated ordinary budgets, detached interest,
committed none/LZ4 EOF damage, actual native-header corruption outside CRC,
committed snapshots and actual actor failure/retirement. Two earlier broader runs
used a stale single-waiter sync-gate fixture and were explicitly terminated; they
are not passing evidence. The corrected current-tree runs above supersede them.
The separate oracle evidence in `append-readback-verification.md` qualifies actual
positive core/actor disk output with independent journal/native decoders.
Final constrained whole-tree qualification remains the coordinator's gate.

This is below Kafka Fetch/Serving. It validates one selected committed native
batch against trusted in-process committed metadata; it does not revalidate the
entire journal/seal chain on every read or establish restart/power-loss recovery.
