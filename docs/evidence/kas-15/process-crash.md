# KAS-15 process-crash preparation qualification

Scope: actual subprocess termination and recovery of empty canonical preparation.
This is process-crash evidence on the same running host/filesystem, not a simulated
power outage, kernel crash, device cache failure, production authority issuer,
producer acknowledgement, or Kafka/Arcstream acceptance.

Source: `src/storage/preparation/crash_tests.rs`, SHA256
`18e913b4370d1cd255c9704ed6c7d90be44c6894b04617d9ba5cb93f8a90b7b0`.
The root coordinator independently reviewed the subprocess cleanup, barrier and
matching proof structure before the final prefix inode assertions were added.

## Actual failure boundaries

One parent test executes three isolated subprocess cases. Each child uses the
canonical consumed-owner preparation path and the separate qualification-only
issuer. The issuer really writes, synchronizes, reopens and verifies the exact
creation intent before granting generation creation. A bounded fixture pause holds
the helper after real containing-directory fsync for segment g1, checkpoint g2,
or initial `partition.state`, respectively. A host-only observer reports that
physical boundary through flushed stdout. The parent sends SIGKILL and reaps the
child, asserting signal 9. Rust drops, normal runtime drain and graceful storage
shutdown do not run in that process.

After process death the parent opens the destination independently. It compares
the completed prefix against immutable complete-file hexadecimal literals and
asserts that later files and temporary names are absent. It records each prefix
file's actual device/inode and the durable intent bytes.

A new runtime acquires the released physical root lock. The test-only recovery
issuer reopens and validates the same recorded intent under boot 2, leader epoch
9 and assignment 2; creation epoch remains 7. Canonical preparation resumes the
same operation with generation high-water 2. It returns Nonserving, retains three
canonical objects/724 bytes, reconstructs the total including intent to four
objects/996 bytes, and leaves Temporary category usage zero. After actual fresh
owner/helper joins, host opens compare all three full files against the independent
literals, assert exactly three destination entries, unchanged intent bytes and
unchanged already-published prefix device/inodes. The shared fixture also checks
all memory/count pools return to zero after joins.

Only explicit pre-mutation refusals receive bounded fixture retries (at most
four attempts). The pause is reapplied on those retries. Mutated, damaged and
unknown outcomes are never retried by this helper.

## Checks run

Both commands passed on the frozen source with GNU debug execution:

```text
cargo test --offline --lib storage::preparation::crash_tests::
KASCADA_TEST_DRIVER=native cargo test --offline --lib storage::preparation::crash_tests::
cargo clippy --offline --all-targets -- -D warnings
```

Each test command reports two harness entries: the subprocess entrypoint is inert
when its private environment is absent; the parent performs the three actual
SIGKILL/recovery cases. This is six physical crash cases across polling and native
runs, not six independently advertised durability modes. MUSL execution and the
complete constrained qualification matrix belong to the coordinator's final
run; they are not claimed by this scoped GNU report.
