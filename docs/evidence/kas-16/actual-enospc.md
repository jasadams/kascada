# KAS-16 real ENOSPC qualification

Implementation and actual execution scope, 2026-10-04. All four constrained
actual tmpfs runs passed; a normal
missing-environment pass is explicitly NOT EXECUTED and supplies no ENOSPC evidence.

Frozen test `src/storage/append/enospc_tests.rs` SHA-256:
`b485ff5425c662d7927cb7bf03b68447247da51de9494d3eeba7d33781785379`.
The coordinator independently reviews this implementation.

The opt-in test checks actual host statfs TMPFS magic and total capacity at most
64 MiB, creates a unique child root, and prepares real canonical storage through
the durable qualification intent and normal preparer. After actual initial
EpochStart synchronization/actor readiness, a host thread fills an unrelated
qualification filler using 64 KiB writes, bounded to 32 MiB, until the real write
syscall returns ENOSPC. It closes the filler descriptor and returns its precharged
LeasedArc alias through a bounded channel. The owner uses try_recv plus async
sleep, and retires both aliases before it can finish; no synchronous owner wait.

The normal source-bound CPU validator supplies the independent literal 1 MiB
`native-limit.batch`, checked as PID -1. A precharged SyncGate alias assigned to
group2 observes the actual append WriteAt raw errno; no injected error is used.
An unexpected successful path is released before assertion so a held sync cannot
hang retirement. The required outcome is real ENOSPC, accepted Offline refusal
with no original source returned, A=1 while D=C=0, Offline flush, and the whole
planned Log growth retained after failure/handle Drop. The existing Foundation
fixture requires zero volatile memory/count usage after actual joins. Retained
physical disk credit is not treated as a witnessed deletion/refund.

Compile/ordinary qualification passed:

```text
cargo test --lib storage::append::enospc_tests:: -- --test-threads=1 --nocapture
cargo clippy --lib --tests -- -D warnings
```

The first command printed NOT EXECUTED without the environment variable; only
compilation and that explicit opt-in behavior are established by this run.
Actual execution requires an isolated container-owned tmpfs, for example a
Podman `--tmpfs /enospc:rw,size=2m` mount, and:

```text
KASCADA_APPEND_ENOSPC_ROOT=/enospc KASCADA_TEST_DRIVER=<polling-or-native> <test-binary> --exact storage::append::enospc_tests::actual_tmpfs_enospc_fences_accepted_actor_without_committed_success --test-threads=1 --nocapture
```

This tests process-visible filesystem capacity failure and conservative engine
handling. It establishes neither power-loss recovery nor Kafka ACK behavior.

Actual qualification completed on the frozen final static MUSL artifact in four
container-owned 2 MiB tmpfs mounts: native/polling × 768/1024 MiB memory, each with
one CPU quota. Each verification.json records the opt-in root, exact test filter,
2097152-byte tmpfs, exit 0, matching source/artifact hashes before and after,
OOM kill 0, successful container removal and subsequent container absence. Stdout
records that the actual test body passed; its raw errno 28 assertion, accepted
Offline refusal, A=1/D=C=0 and retained-growth checks therefore executed.

| Case | Record | Peak memory bytes |
| --- | --- | --- |
| native 768 | `qualification/frozen-final/enospc-native-768/verification.json` |20582400 |
| native 1024 | `qualification/frozen-final/enospc-native-1024/verification.json` |20566016 |
| polling 768 | `qualification/frozen-final/enospc-polling-768/verification.json` |20066304 |
| polling 1024 | `qualification/frozen-final/enospc-polling-1024/verification.json` |19832832 |

The implementation reviewer read the frozen execution/verification records;
actual constrained container execution was performed by the independent qualifier.
No recorded qualification artifact was modified by this evidence update.
