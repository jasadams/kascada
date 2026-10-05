# Canonical actor process-crash qualification

Frozen test source: `src/storage/append/crash_tests.rs`, SHA256 `9c8feda036c257e292eea85e04b259ce4ad33c200e15089fbbb75e8f310a22b8`.

The parent test executes six independent subprocesses: Java-produced none and LZ4 sources, each killed at three actual canonical actor stages. An isolated test-owned root is prepared using durably recorded creation intent and producer authority qualification fixtures. Each child starts the actor, awaits the initial standalone EpochStart publication, validates a scoped native source and submits it through the bounded mailbox. There is no direct append path or production issuer.

1. Before Group2 fdatasync: the existing SyncGate is entered only after all real positioned writes. The child asserts A=3, D=0, C=0, active sync occupancy=1 and a pending append receipt; it retains the unreleased gate and actor.
2. After Group2 fdatasync and publication: the child releases the gate, awaits the real append receipt, then awaits flush and asserts A=D=C=3 and group sequence2.
3. Detached accepted interest: at the same real pre-sync gate, the child drops its pending accepted ticket, releases the gate and awaits flush with the same committed frontiers. This tests completion after interest loss, without inventing a producer receipt.

The child sends one bounded nonblocking host-channel notification after its stage assertions. A host notifier writes stdout readiness. The parent observes readiness, sends actual SIGKILL using `Child::kill`, waits/reaps and asserts the terminating signal equals SIGKILL. No child actor Drop, normal Foundation drain, or graceful cleanup runs. The parent then opens the actual segment afresh and compares the independently included literal160-byte segment header, walks exact frame lengths/kinds, and compares every original native payload byte after the assigned61-byte Kafka header. Parent-owned roots are removed only after verification. The complete native/activity/seal image is readable even at the pre-sync stage; this **does not establish durability or producer success** at that stage.

GNU polling and GNU native each passed both harness entries, including six actual child kills and six explicitly enabled independent Python storage-oracle decodes. The second harness entry is inert unless the parent supplies the exact child environment. Ordinary/static tests do not depend on Python. Host command:

```sh
KASCADA_TEST_DRIVER=polling KASCADA_APPEND_CRASH_ORACLE=1 \
KASCADA_APPEND_CRASH_EVIDENCE_DIR=docs/evidence/kas-16/append-crash/artifacts \
cargo test --offline --lib storage::append::crash_tests -- --test-threads=1 --nocapture
# Repeat with KASCADA_TEST_DRIVER=native (export omitted to preserve these artifacts).
```

The six exported `.log` files and assigned `.batch` payloads are from the actual polling subprocesses. `storage-oracle-verification.json` records their hashes and independent decoder output, using the pinned Java source-evidence inventory and exact original source vectors. This is not a fresh Java decode of these assigned outputs; any separate pinned Java host verifier evidence is recorded separately.

SIGKILL preserves kernel pagecache and filesystem state. These tests do not simulate power failure, device cache loss, or a reboot. They do not launch KAS17 engine recovery, establish Serving after recovery, or prove acknowledgment durability beyond the declared actual fdatasync/filesystem assumptions. A valid decoded seal before sync is format evidence only. No production authority is issued by this suite.

Independent peer review (`/root/l2_review`) found no source blocker in the frozen `9c8feda...` scope and separately reran both GNU backends with `KASCADA_APPEND_CRASH_ORACLE=1`: both2-entry suites passed, including six actual kills/backend. This independently checks the stated barrier, receipt, reap and physical-image sequence; it does not extend the scope to power loss or recovery.
