# KAS-8: supervised dedicated shard workers

Recorded 2026-10-04 for [KAS-8](https://trakkt.app/issues/KAS-8), implementation
slice F2. [Worker design](../../design/shard-workers.md) records invariants,
ownership, alternatives and limits; [helper patch provenance](helper-patch.md)
records the dependency correction.

## Implemented scope

- Dedicated named Compio executor threads; non-Send owner state stays local.
- Validated native/polling selection, cold-start-only configured polling restart,
  visible cgroup quota discovery, explicit CPU sharing and verified affinity.
- All-owner startup barrier, separate runtime readiness, fresh opaque local owner
  tokens, failure notification and atomic admission closure.
- Bounded local task/stop-waiter tables, local-before-global leases, complete
  rollback, retained task handles, and explicit cooperative drain/worker join.
- One authoritative set of memory/count pools shared by supervisor and owners,
  with accessors for later routing to reuse those exact quotas.
- Focused MIT-licensed Compio driver patch: prestarted bounded file helpers,
  nonblocking dispatch, owned full/closed error completions and explicit joining.

CPU helper count is validated and capped to one. F4 implements the CPU work
executor; F2 does not create an unused CPU thread. Local runtime tokens are not
durable BrokerIncarnation, partition identity or Kafka leader epochs. Catalog
activation, real routing, storage and Serving remain later slices.

## Independent tests and review

Both GNU and MUSL targets passed **55 checks**: ten configuration/parser unit
tests, twenty resource contract tests, twelve runtime lifecycle tests, seven
worker-configuration contract tests, five helper contract tests and one
compile-fail lease doctest. Formatting, strict all-target Clippy and Python
compilation also passed. Full commands, exit codes and final source/vendor hashes
are in [verification.json](verification.json).

| Check | Recorded output |
| --- | --- |
| `cargo fmt --check` | [Formatting](check-1.txt) |
| `cargo clippy --locked --offline --all-targets -- -D warnings` | [Clippy](check-2.txt) |
| `cargo test --locked --offline` | [GNU tests](check-3.txt) |
| `cargo test --locked --offline --target x86_64-unknown-linux-musl` | [MUSL tests](check-4.txt) |
| `python3 -m py_compile tools/qualify_workers.py` | [Python compilation](check-5.txt) |

Independent reviewers implemented configuration, dependency correction and
public contract tests in separate scopes. Source review covered lifecycle,
failure and unsafe operation-key ownership; harness review covered actual driver
checks, quota/affinity readbacks and cleanup exception/late-start paths. Applicable
findings are resolved, including:

- Every pending stop waiter receives a wake; a single overwritten waker was
  insufficient. Slots are fixed and reusable when waiters drop.
- Poll and destructor panic handling preserve sibling drain; dropping a live
  Compio task handle would have canceled accepted work.
- Partial startup failure joins verified siblings without invoking factories.
  Post-readiness failures never trigger cold-start fallback.
- Drain deadline expiry keeps ownership instead of detaching workers.
- Root/factory representation is checked before construction, admission is
  rechecked after complete reservation, and task admission avoids a global mutex.
- Quota pools remain shared with the supervisor; future routing cannot recreate
  Native/Operations pools and multiply global capacity unnoticed.
- Compio's missing helper join and owner-side saturation spin were corrected;
  full/closed opcode errors preserve owned payloads without executing them.

## Container qualification

The static MUSL example `examples/runtime_qualification.rs` runs the actual
production Foundation. `tools/qualify_workers.py` uses network-disabled owned
containers, bounded watchdogs and independently checks reports, source/binary
hashes, actual CPU/memory limits, affinity and cleanup. Its checked helper jobs
perform real file metadata syscalls and return distinct helper thread identities.

Final accepted runs live in [qualification-final](qualification-final/).
[Earlier runs](qualification/) are retained pre-final diagnostics: they precede
the shared-pool integration correction and do not qualify the final artifact.
The [acceptance audit](acceptance-audit.json) ties every final run to one static
binary, source fingerprints and independently validated outcomes.

The twelve final scenarios are normal, owner/task drain error and affinity for
each driver; fractional 0.1-CPU runs for each driver; default-policy denied native
startup; and an explicitly configured polling restart after that native failure.
Successful runs use two owners sharing one CPU (or 0.1 CPU) and 768MiB, with
ten-second parked idle measurements. Native uses the recorded minimal io_uring
syscall policy; actual modes are checked rather than inferred from configuration.
Affinity fixes owners to allowed CPUs 0 and 1 without reserving those CPUs.

All twelve final cases passed their independent acceptance checks on static binary
SHA-256 `11d38a71422f0ad5c4c00a7b754952ee1dc79de950413f02c28402c57675a183`.
The eleven live runs completed idle windows of 10.0001–10.0018 seconds. Measured
idle CPU ranged from zero to 0.100% of one core; endpoint RSS ranged from
0.875 to 1.121MiB. Normal polling/native runs measured 0.879/1.113MiB respectively,
with zero observed CPU tick increments during those two idle windows.

Two first attempts (`native-denied`, `fallback-default`) had passing runtime
results but failed container-control cleanup checks due to host command timeouts.
They are excluded from acceptance. Their original failures and verified cleanup
retries remain recorded; fresh `*-retry1` runs passed with clean cleanup. No owned
qualification containers remain. These operational failures do not disappear from
the audit merely because retry succeeded.

## Limits and downstream gates

Idle CPU samples have Linux tick resolution; a zero tick delta is not proof of
zero CPU. Endpoint RSS and sampled cgroup use characterize this small foundation,
not a complete broker or full allocation peak. Fractional quota establishes finite
progress with the configured limit, not sustained throttling or overload capacity.
Initial inspect-before-create sample errors are retained and excluded from actual
measurement checks. The fast denied-native trial is startup failure evidence;
it has no useful resource sampling interval.

Container owner/task errors are injected during drain. Spontaneous child panic
and global admission closure are covered by independent real polling-runtime
tests. Driver verification, timers and checked metadata jobs do not qualify all
future networking/read/write/sync opcodes. F4 supplies owned I/O/CPU adapters and
their pressure/cancellation qualification; F5 measures the integrated foundation.
No Kafka compatibility, durable storage or broker throughput claim follows.

Hung tasks/syscalls can prevent shutdown. A drain deadline is an error and retains
worker ownership; forced process termination is failure evidence, not graceful
drain. The copied upstream driver integration suite and Windows runtime are not
claimed passing; the focused public helper contracts qualify the changed behavior.
An unrecoverable proactor panic is foundation failure, with no graceful-drain
claim. F4 must independently retain submitted-job credits through real completion;
managed local-task panic tests do not qualify that catastrophic driver path.
