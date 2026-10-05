# KAS-16 qualification records

The coordinator-authorized frozen-source qualification passed. This records
local append/readback and controlled failure paths; it does not by itself mark
KAS-16 complete or establish Kafka Serving, Arcstream acceptance, restart recovery,
physical power-loss durability or throughput.

[Final verification](frozen-final/verification.json) records exact commands, 275
recursive source/fixture/tool hashes and 25 static MUSL artifact hashes. All source
and artifact hashes matched before/after the complete run. No engine/test/tool
source was changed during qualification.

## Results

Both serial GNU suites passed 354 Rust checks, including five compile-fail doctests.
All 25 manifest-owned MUSL test artifacts passed 349 checks per constrained full-suite
run; doctests are covered by GNU because they are not standalone static artifacts.
Default full-suite runs leave the opt-in ENOSPC root unset; the four extra rows
below execute that actual fault explicitly.

| Suite | Driver | Memory limit | Passed | Observed cgroup peak |
|---|---|---:|---:|---:|
| [Full suite](frozen-final/native-768/verification.json) | native | 768MiB | 349 | 40.8MiB |
| [Full suite](frozen-final/native-1024/verification.json) | native | 1024MiB | 349 | 29.9MiB |
| [Full suite](frozen-final/polling-768/verification.json) | polling | 768MiB | 349 | 29.7MiB |
| [Full suite](frozen-final/polling-1024/verification.json) | polling | 1024MiB | 349 | 29.4MiB |
| [Actual ENOSPC](frozen-final/enospc-native-768/verification.json) | native | 768MiB | 1 | 19.6MiB |
| [Actual ENOSPC](frozen-final/enospc-native-1024/verification.json) | native | 1024MiB | 1 | 19.6MiB |
| [Actual ENOSPC](frozen-final/enospc-polling-768/verification.json) | polling | 768MiB | 1 | 19.1MiB |
| [Actual ENOSPC](frozen-final/enospc-polling-1024/verification.json) | polling | 1024MiB | 1 | 18.9MiB |

Every container read back CPU quota `100000 100000`, its exact memory limit, and
zero OOM/OOM-kill events. Each actual ENOSPC container independently read back
its 2MiB `/enospc` tmpfs and exact test filter. The fixture captures actual raw
positioned-write errno 28 and checks accepted Offline failure, A1/D=C0, retained
physical growth and actual retirement. Peak figures describe these test runs,
not production load capacity.

All eight unique owned containers were removed with exit 0, then absence verified
with exit 1. Final label-scoped ownership discovery found no remaining KAS-16
qualification containers. Each per-run record preserves static file descriptions,
cgroup readbacks, source/artifact hash checks and cleanup results. The pinned image
has no network; native cases use the recorded io_uring seccomp policy.

## Actual process images and pinned Java

Each GNU backend executed six real SIGKILL child cases: none/LZ4 crossed with
before-sync, acknowledged, detached-interest-plus-flush. Each emitted actual
post-reap disk images and ran the independent native-stream oracle on the host.
Separate pinned Kafka 3.4.0 Java decoding checks extracted native batches, complete
original compressed bodies and record/metadata preservation; the independent
oracle checks headers, native assignment/CRC, activity, seals/digests and frontiers.

- [Polling SIGKILL Java/oracle report](frozen-final/crash-polling-java.json)
- [Native SIGKILL Java/oracle report](frozen-final/crash-native-java.json)
- [Polling librdkafka Java/oracle report](frozen-final/librdkafka-polling-java.json)
- [Native librdkafka Java/oracle report](frozen-final/librdkafka-native-java.json)

The librdkafka reports independently validate actual none/LZ4 actor disk output
per backend, including PID-1, empty producer projection and one Native frame with
no ProducerActivity companion. Actual committed readback and receipt SHA checks
run in the Rust fixtures. Before-sync readable complete seals after SIGKILL do
not imply producer success or power-loss durability; the reports label that
stage explicitly. Static containers execute all six real process kills but leave
the host Python-oracle option unset because manifest paths are unavailable there.

The preserved [orchestration](frozen-final/orchestration.py),
[crash Java verifier](frozen-final/verify-crash.py), JSON static build output and
stdout/stderr logs make this run reproducible. The top-level verification records
the exact offline build command and every artifact and per-run command.

## Earlier discovery

`prequalification-*` logs preserve regression discovery before the freeze.
Polling discovery passed 344 checks. Default-parallel native discovery failed:
four native-ring startup ENOMEM refusals and one preparation Cpu(Pressure) failure.
A separate serial native diagnostic passed 345 after another test landed. Host
CPU/memlock limits are recorded separately. Final GNU qualification uses serial
execution, matching constrained per-artifact scheduling; it does not claim that
unrestricted parallel native test startup is supported by this host.

The earlier incomplete `frozen/` snapshot was started before explicit FREEZEGO
and failed the new two-partition FIFO fixture with `Io(Admission(Exhausted))`.
It is retained as failed discovery evidence; no MUSL build/container started in
that snapshot. The coordinator corrected the shared-root setup and bounded
preparation reaping before the final freeze. Its failed record was not rewritten.
