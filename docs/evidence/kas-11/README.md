# KAS-11: integrated execution foundation

Recorded 2026-10-04 for [KAS-11](https://trakkt.app/issues/KAS-11), slice F5.
The [qualification design](../../design/foundation-qualification.md) defines the
scope and gates. This integrates actual F1–F4 resource, ownership, transport,
routing, reply, file and CPU boundaries. It does not implement Kafka handlers,
an append log, recovery, or producer durability.

## Implemented scope

Fixed observations expose authoritative byte/count use, peaks and refusals;
owner task, mailbox, CPU/file-lane and helper activity; and distinct runtime
liveness, admission, failure, drain timeout and join states. Snapshot axes are
not a transactional multi-budget view. Runtime readiness is not broker Serving.
The [Compio observation delta](dependency-patch.md) retains checked helper close
and capacity notifications without changing dependency versions.

The private raw-frame fixture uses four fixed scratch rings owned by two shards.
Requests fan out through real bounded mailboxes and partition admission. Only
the partition owner performs positioned writes and synchronization. Immutable
CPU work uses the global bounded worker. External clients check correlation,
reply order and checksums; the independent collector regenerates final scratch
records and checks every written and unwritten slot. Fixed slot reuse bounds the
workload; its known-written final snapshot is not a historical durable ACK ledger.

Partial prefix/body EOF, a real slow-reader partial response/deadline, actual
EISDIR file errors, cancellation, overload and accepted-work shutdown run through
these boundaries. The cancellation diagnostic sequences its two CPU/file stages
after both routing leaves are accepted, without resubmission; concurrent load
and pressure remain unchanged. Independent contract tests cover CPU panic and
a two-owner failure after a completed CPU result, with accepted file work and
retained close resources across a drain timeout.

## Final qualification

All four `*-r2` profiles passed from the same frozen static MUSL executable:
`1e2dc420581f8552d033fa032d0ede1a54de0e3d26dd0bd1c298146983c71648`.
Each container has one CPU, no external network and the verified memory limit.
Each independently sampled at least 30 seconds idle and 603 seconds of load
across three cycles; guard seconds cover the requested 30/600-second windows.

| Driver / memory cap | Idle CPU, one core | Idle RSS MiB | Sampled load/pressure RSS peak MiB | Sampled cgroup peak MiB | Sampled file cache peak MiB | Sampled FD / thread peaks |
| --- | --- | --- | --- | --- | --- | --- |
| Native / 768 MiB | 0.00% | 2.098 | 2.246 | 26.879 | 2.266 | 22 / 14 |
| Polling / 768 MiB | 0.00% | 2.000 | 2.164 | 26.516 | 2.270 | 24 / 10 |
| Native / 1 GiB | 0.00% | 2.074 | 2.188 | 27.445 | 2.414 | 22 / 12 |
| Polling / 1 GiB | 0.00% | 1.914 | 2.082 | 27.324 | 3.488 | 24 / 10 |

Idle CPU is the sampled Rust process tick-based mean, not a claim of zero total
container work. Every profile recorded no OOM events or loaded-phase cgroup
throttled time. One CPU worker and one explicit file helper per owner remained
bounded; helper running peaks were one and outstanding/accepted-queue peaks at
most two. Native io_uring also creates kernel workers, separately reported in
total process thread counts. Owner task peaks were at most 23, mailbox queues
two, file jobs eight, sync jobs two and the physical file lane one per owner.
All accepted routing leaves reached terminal; each final report reconciled all
eight byte pools and 22 count dimensions to zero. Every independent scratch
oracle verified 1,024 written slots. Both ordinary cancellation results published
success independently of the selected final shutdown sequence.

GNU and MUSL each passed **126 checks**, including the compile-fail lease
contract. Four resource-limited regression containers each passed **125 checks**
from the same 15 static artifacts. Formatting, strict all-target Clippy, ten
control/oracle regressions and Python syntax checks passed. Five additional
private helper checks use the original standalone vendor lock; their dependency
scope differs from the root lock and is recorded separately.

[Verification](verification.json), [static build provenance](build-provenance-r2.json),
[contract build provenance](contract-build-final.json) and [final checks](final-checks.json)
record commands, frozen source/artifact fingerprints and result locations.
Raw profile directories retain sample/event streams, readback reports, semantic checks,
actual driver/cgroup assertions and exact-owned cleanup/absence. Independent
[source/failure review](review.md) resolved applicable findings. The separate
[final resource review](resource-review-final.md) assesses raw RSS/cgroup growth
and records its finite-fixture limits.

## Failures and limits

The first full matrix is retained in the profile directories without `-r2`.
All four wrappers failed a cgroup-limit serialization bug; polling 768 MiB also
failed its two-success cancellation gate. The original native 768 MiB contract
suite timed out after a routing fixture treated a legitimate preadmission Busy
refusal as fatal. The [failure record](development-failures/README.md),
[routing reproduction](development-failures/routing-refusal/README.md) and
[original resource review](resource-review.md) explain fixes and diagnostic
scope. Failed measurements were not rewritten into acceptance results.

The four profiles ran concurrently with separate cgroups. Existing host workloads
were untouched; this qualifies resource behavior/correctness, not comparative
throughput or the future broker's maximum workload. Rust CPU/RSS includes embedded
client threads. The Python sampler is excluded from process measurements but
included in cgroup charges; retained sampling history grows its own memory.
Read-only observer snapshots temporarily add cgroup overhead and are explicitly
recorded. Kernel/cache charges are measured separately. The bounded scratch
workload does not saturate every configured pool or qualify future schema sizes.
Logical delays and held helpers verify ownership; they do not force a stuck
kernel syscall or establish power-loss durability. Kafka compatibility and the
unchanged Arcstream MVP remain later milestones.
