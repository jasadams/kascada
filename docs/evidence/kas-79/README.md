# KAS-79 coordinator genesis recovery evidence

Base: `ab4fc9585ddfcd62cb97ebe595ae2e4d32c529d4` (merged KAS-78).
Design and ownership decisions: [design](../../design/kas-79-coordinator-recovery.md).

## Implemented boundary

The canonical source reader qualifies every coordinator native command using its
exact Stored proof, persisted role/bucket and bounded CPU validator. It retains
at most32 paid immutable source proofs until the full canonical seal qualifies,
then uses the same charged Owner reducer/admission/publication as live append.
The reconstructed Owner moves into the recovered Core; no second state fold or
recent-descriptor cache supplies state. Coordinator checkpoint/replacement anchors
remain refused until KAS-63. Existing generic user-source recovery remains required.

Replay owns one accepted operation. Every proof retains a paid shared operation
pin AND a separate partition-first byte-only admission with the unchanged
conservative source/proof/scope/terminal byte formula. Native allocation/items and
CPU jobs remain separately charged. Ordinary live admissions stay unique;
Producer validation and Producer proof checks reject replay provenance.

## Independent semantic and crash evidence

`coordinator_recovery_actual_sigkill_genesis_history_and_independent_oracle` launches
the actual canonical actor in a child process, commits141 commands (including all
six command types, offset vectors, generation transitions/expiry and a topic fence),
checks live checkpoint/roll refusal, then the host sends SIGKILL and asserts signal9.
A fresh owner/runtime reopens the same files and queries complete reconstructed state.
The supplied durable authority fixture deliberately preserves its original boot
scalar, matching existing recovery fixtures; this is not catalog-backed restart proof.

[The independent oracle](../../../tools/coordinator_recovery_oracle.py) parses the
actual source header, frame/native/rolling CRCs, ordinals, Kafka one-record framing,
complete seals and exact receipts. It feeds decoded keys/commands to the existing
independent Python `CoordinatorModel`, then compares every normalized state field
with both live and recovered observations:12 rows including generation floors,
operation identities, all offset fields (also offsets masked by fences), and exact
fence source/sequence/end/offset/C provenance.141 commands exceed the disposable
128 recent descriptors; state from earlier source is required.

The separate32-frame test uses a host-reframed canonical fixture derived from that
crash image, with independently rebuilt framing/seals. Its recovered state is
compared with a fresh disk model; it is explicitly not described as a live32-frame
commit or another process-crash claim. Cancellation tests stop after32 retained
proofs or after the first applied effect of a sealed group and verify complete
Coordinator byte/count refunds without returning an append handle.

Semantic fault fixtures rebuild all native/frame/seal CRCs before unsupported,
malformed and impossible required commands are offered to recovery. Tests establish
owner refusal, not a particular public error taxonomy. A separate native-CRC fault,
wrong bucket authority, local pressure, non-genesis checkpoint refusal and valid
unsealed-tail discard complete the focused refusal matrix. Scope tests check
one-operation32-pin custody, byte growth/pressure/rollback, last-pin retirement,
ordinary admission counts, Producer refusal, fencing and Closing behavior.

Actual process kill/restart, host-generated semantic/corruption faults, and injected
canonical I/O failures are distinct evidence. Physical power loss was not tested.
No coordinator Kafka API, transaction or real-client coordinator compatibility is
advertised. KAS-62 retains integrated acceptance and KAS-63 complete snapshots.
Production catalog role consumption remains distinct from cfg(test) fixture issuance;
existing catalog/serving tests are required regressions, not substitutes for a
catalog-backed coordinator client acceptance run.

## Failure inventories and corrections

All independent selected scenarios were inventoried on each unchanged source
before a repair batch. Initial named inventory: both drivers9passed/4failed.
The exact failure logs are `*-inventory.log`. Failures exposed inline32 staging
inflating raw root futures and33 accepted operations at the32-operation ceiling.
Paid boxed staging and shared accepted replay operation with retained per-proof
partition byte admission corrected those conditions without quota changes.

Postrepair: both drivers13/13 coordinator recovery,2/2 scope,8/8 source tests passed.
The raw recovery grouped executable aborted, so every remaining selected scenario
was run independently on the same artifact:17passed/12stack-overflow aborts per
driver. Full results: [focused results](focused-repair-results.json) and
[individual recovery inventory](recovery-individual-results.json).
Artifact: `/tmp/kascada-kas79-target/debug/deps/kascada-07c43374dd3a3027`, SHA256
`9f36c2a39a23cf2eba18b39e0a82f929b788683faa5a6ad8dfa151bce2671462`.

GDB [callers](recovery-caller-sizes.log) and [sizes](recovery-stack-sizes.log)
measured21,600-byte saved replay session and128,384-byte session poll, with
126,320-byte caller poll and repeated generic root frames. The148KiB source poll
prologue hit the existing2MiB stack guard. Raw `replay_stable` now uses the same
paid pinned session box as already passing synchronized recovery. Its complete
work/pointer/lease charge precedes allocation; disposal drops work before credit.
No stack-size increase or fixture-only workaround was used.

The first full all-target inventory then aborted in ten retained/sealed-source
qualification scenarios per driver. The no-fail-fast run completed other targets;
all remaining library scenarios were then inventoried independently on that same
artifact (64 passed, ten stack aborts per driver). See
[full inventory](full-matrix-inventory.json) and
[remaining library inventory](remaining-lib-results.json).

The replay-only operation payload now has paid boxed backing, preserving the
original live AdmissionScope layout (112 bytes by an exact baseline field-type
witness); its layout funding remains external until deallocation. Each proof's
local and Native byte charge explicitly includes this backing layout, separately
from its physical Checkpoint reservation. Coordinator staging follows the same
external-credit disposal order. This layout correction alone did not remove the
ten stack failures: [compact inventory](compact-results.json) and
[fresh GDB trace](compact-retained-stack-gdb.log) preserve that result.

The canonical SourceReplay boundary now pins its paid child future separately,
charging exact future plus wrapper before allocation. This applies to every
source-reader consumer, including SealedQualification, without changing fixtures
or stacks. [Final focused inventory](reader-box-results.json) records all 28
selected scenarios passing: per driver ten previously aborting scenarios plus
three scope, 13 coordinator, eight source and 29 recovery tests. The coordinator
count includes one inert child entrypoint; 12 are active parent scenarios.

## Commands and environment

All builds/checks/tests/Clippy ran in the foreground and were polled to actual exit.
The machine queue/disk guard was retained. It sometimes refused before Cargo when
home was below its100GiB reserve or another build held its cleanup lock. Exporting
CARGO_TARGET_DIR into the guard also misdirected its Cargo sweep; final commands
set the task target only inside the queued command, keeping guard behavior intact:

```
scripts/dev-build cargo fmt --all -- --check
scripts/dev-build env CARGO_TARGET_DIR=/tmp/kascada-kas79-target cargo check --locked --all-targets -p kascada
scripts/dev-build env CARGO_TARGET_DIR=/tmp/kascada-kas79-target scripts/preflight-clippy.sh -p kascada
```

The isolated task target is on `/tmp` tmpfs (initially5.8GiB free; observed target
737MiB after focused builds). Exact Java3.4 inputs were prepared using
`python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`; the helper
verified the checked-in SHA256 pins. Final all-target executable runs must set its
resulting classpath, driver polling/native, and `--no-fail-fast`.

Final frozen source input SHA256 (560 paths under src/tests/tools/vendor plus
Cargo manifests): `489e4be4851cac2d1b3006338848d94f4c6bffd32d5e041adc284a1a58aefc51`.
Library artifact SHA256:
`25f08e2646a42df6ea2b67871e18d5a6780abdee2f2f6a59bf8d70352eb75719`.
Toolchain: rustc 1.98.0 (88d9e12ae 2026-08-18), unchanged default test profile.
Final fmt, locked all-target check and project Clippy each exited 0; logs are
`fmt-final.log`, `check-reader-box-final.log`, `clippy-reader-box-final.log`.

[Final matrix manifest](final-matrix.json) records exact outcomes. Polling Cargo
all-target no-fail-fast exited 101: 755 passed, one failed, four ignored across
29 executables. The sole failure was the existing producer Java lost-reply test's
30-second actual-age-roll wait, before its checkpoint, kill or recovery
(`producer_retry_tests.rs:521`). All coordinator scenarios, all retained-source
cases and every other target passed. This is an unresolved observed failure,
not a claimed clean Polling matrix or a diagnosed unrelated defect.

The Native Cargo attempt was refused before Cargo by the unchanged shared
build/disk guard (`native-final-guard-refusal.log`, exit 1). The complete Native
inventory therefore executed every already-built final-source target directly,
sequentially and without fail-fast; each artifact's SHA256 was checked before
and after. All 29 targets exited 0: 756 passed, zero failed, four ignored.
[Exact paths/hashes/counts](native-final-artifact-inventory.json) distinguish this
verified executable inventory from a successful Native Cargo invocation.

An unchanged exact Polling reproduction of the single failed scenario passed;
[host observations](polling-lifecycle-repro.json) record decoded actual state,
child liveness and load without sending extra broker requests. Its actual source
advanced from generation 1 to generation 3. The first observer wrapper failed on
an absent `ps --ppid` match despite the test passing; its separate log is retained.
The corrected wrapper awaited exit 0 and checked artifact identity. The original
integrated failure's cause remains unknown and was not hidden by increased waits,
additional client requests or modified assertions.

The authorized complete unchanged Polling repeat also passed all 29 verified
executables: 756 passed, zero failed, four ignored (every exit 0). Its
[artifact inventory](polling-repeat-artifact-inventory.json) records hashes and
counts. [External lifecycle observations](polling-repeat-lifecycle-observations.json)
record child PIDs, actual state decoder results and host load throughout the
library run. The failed scenario passed in this full context as well. The
original failure remains unknown and unreproduced; no cause was claimed fixed.
The observed first live age-roll wait precedes checkpoint/kill/recovery and does
not enter SourceReplay; all KAS-79 recovery/resource/cancellation scenarios passed
in both complete final executable inventories.

Captured log presentation strips trailing whitespace and surplus blank lines at
EOF; test outputs, commands, exits and artifact hashes retain their recorded values.
