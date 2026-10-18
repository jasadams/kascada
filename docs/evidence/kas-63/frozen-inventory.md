# KAS-63 frozen runtime inventory selection

Historical selection and original `/tmp` attempt follow unchanged. The original
attempt exited101 during compilation with quota os122, before runtime. Root then
authorized and completed exclusive relocation of the unused owned target to
`/home/jason/.cache/kascada-kas63-target-20261018`; no source/quota/profile change.
The same two Cargo matrix commands below were executed with only that target
path substituted. [Relocated Native](frozen-native-relocated-inventory.log)
exited101 after lib SIGABRT6; [relocated Polling](frozen-polling-relocated-inventory.log)
exited101 after root-authorized exact-process SIGTERM15 of the held-read hang.
Other28 targets each passed192 tests. Complete isolated leftovers/failures were
then collected on both backends before repairs; see
[exact602-case outcomes](frozen-inventory-outcomes.json).

After recorded repairs, the exact relocated commands ran again without changing
source between drivers: [final Native](final-native-inventory.log) and
[final Polling](final-polling-inventory.log) each exited0,29 targets,
792 passed/0 failed/4 ignored. The [current acceptance map](README.md) binds final
provenance and preserves every earlier failure/unknown.

This selects the independent checks BEFORE the first runtime inventory. It is
not a results document. Every selected case runs on both Native and Polling from
one frozen source batch; collect both complete failure inventories before making
runtime repairs. Compiler/lint failures are corrected before that boundary.

The final affected matrix is the full locked all-target package test suite because
buffer initialization, shared allocation accounting, close observation, readback
fixture plumbing and inventory keys affect ordinary user partitions as well as
internal snapshots. No new filter excludes existing failures. A harness abort
requires enumerating remaining cases from the exact fresh artifact, verifying its
source manifest/hash and running remaining independent cases before edits.

| Required boundary | Selected cases |
| --- | --- |
| Frozen complete encoding and independent semantics | Existing codec state/coordinator fixtures, CPU checkpoint literal/hash/validation suites; new complete141-command capture/restore Python disk oracle |
| Exact source/suffix/anchor and no speculative authority | New CPU excluded-anchor negative versus surviving-anchor positive; existing malformed/required-version/identity/damage source and snapshot inspection suites |
| Actual checkpoint + later commands + restart | New271-command,135 checkpoint/roll lifecycle; complete independent receipt/input model compared with live and distinct-runtime reopen; namespace <=2 sources/<=1 checkpoint |
| Live root rebase | Same lifecycle checks original live slots against inverse canonical ordering, pinned predecessor immutability, one snapshot backing per root, nonempty members; full retained-member pressure, no mutation, bounded refund/retry |
| Whole staging ceiling | New CPU simultaneous intermediate/output/scratch/capture refusal/retry and new zero-remaining-rebase-budget refusal BEFORE Source/row allocation; ordinary byte/count pool pressure suites |
| Actual capture allocation | New pause after capture admission, exhaust Checkpoint bytes, require reversible step Pressure/no namespace mutation/same-generation retry |
| Helper/descriptor/checkpoint admission | Three separate new internal tests exhausting FileJobs, FileDescriptors or Checkpoint bytes, with exact committed/disk invariance and retry |
| Canonical publication syscall failures | Twelve separate new internal cases: write, file fsync, rename, directory fsync at each burn/checkpoint/final state stage; old source/checkpoint retained, no false success, actor fenced |
| Accepted outcomes and closing | New final namespace barrier pending receipt; detached/lost reply completes; accepted shutdown under full Native/FileJobs pressure finishes publication/reclaim; prepublication shutdown has no namespace mutation |
| Physical namespace/close failures | Four new internal cases: checkpoint/source unlink and directory-sync failure; canonical new anchors survive, unknown physical custody stays paid, later mutation fenced |
| Actual held read + exact close responsibility | New scan beyond128 cache descriptors holds a real source alias across final exclusion; captured old L/C response succeeds; paid custody until actual close, refund after release, subsequent actor progress |
| Drain across source boundary | New delayed actual successor append sync while CP captures pre-drain old key; drain advances anchor, CP newL/C exact, excluded close responsibility transferred, later actor progress |
| Crash with excluded files present | Real SIGKILL child after final reference rename with unknown directory-sync outcome; independent multi-source native/seal oracle BEFORE cleanup; complete Stable recovery qualification then only excluded prefix/old CP removed |
| Wrong, duplicate, reordered, lost outcomes | Existing coordinator actual reordered/duplicate completions and lost interest; existing checkpoint actor/metadata-task panic and actual close helper panic/sticky failure/wrong witness suites; internal unknown namespace cases above |
| Unlink identity/cancel/refund | Existing actual wrong inode/symlink/hardlink, cancellation, directory-sync-no-witness, exact same-instance namespace+close double-witness suites; new unclaimed observer cancellation/retry/duplicate/held alias |
| Generic user regressions | Full buffer, shared, IO/publication/close, user segment inventory/roll/checkpoint/recovery/readback and protocol/real-client all-target suites |

Both commands run FOREGROUND via the shared queue, retaining actual exit and logs.
The target variable and driver selection are INSIDE the queued command. Java pins
are verified by `tools/produce/prepare_java.py --output /tmp/kascada-java3.4`.

```sh
scripts/dev-build env CARGO_TARGET_DIR=/tmp/kascada-kas63-target KASCADA_TEST_DRIVER=native KASCADA_KAFKA_CLIENT_CLASSPATH=/tmp/kascada-java3.4/kafka-clients-3.4.0.jar:/tmp/kascada-java3.4/lz4-java-1.8.0.jar:/tmp/kascada-java3.4/slf4j-api-1.7.36.jar cargo test --locked --no-fail-fast --all-targets -p kascada -- --test-threads=1
scripts/dev-build env CARGO_TARGET_DIR=/tmp/kascada-kas63-target KASCADA_TEST_DRIVER=polling KASCADA_KAFKA_CLIENT_CLASSPATH=/tmp/kascada-java3.4/kafka-clients-3.4.0.jar:/tmp/kascada-java3.4/lz4-java-1.8.0.jar:/tmp/kascada-java3.4/slf4j-api-1.7.36.jar cargo test --locked --no-fail-fast --all-targets -p kascada -- --test-threads=1
```

Authority is the existing supplied durable fixture, not catalog coordinator
bootstrap. Process crashes/syscall injections do not establish physical power-loss
or real coordinator protocol compatibility. The original KAS-79 producer age-roll
timeout remains UNKNOWN irrespective of this new matrix's outcome. Required
failures remain failures until diagnosed and repaired with fresh evidence.
