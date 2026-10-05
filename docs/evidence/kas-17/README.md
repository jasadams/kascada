# Exact committed checkpoints — KAS-17

Status: qualified and independently reviewed, 2026-10-05. The complete frozen
GNU/client/static constrained and actual ENOSPC matrix passed. This work is below Kafka Serving. Full engine restart replay is KAS-19;
there is no Arcstream, physical power-loss or throughput acceptance claim.

The canonical partition actor captures only committed producer retries/activity,
epochs, broker time and a pinned source seal. CPU offload uses the shared codec to
produce exact immutable burn-state/checkpoint/final-state buffers. All rooted
publication, disk, task, close and terminal resources precede the first mutation.
The existing checkpoint remains authoritative until the final state reference is
published. Appends may advance C during metadata IO; checkpoint install never
rolls live committed state backward. Closing drains preaccepted publication;
uncertain outcomes fence mutation and retain actual physical obligations.

Evidence:

- [Actor and failure review](actor-review.md),
  [independent primitives review](independent-primitives-review.md).
- [CPU encoding/capture evidence](checkpoint-cpu.md) and
  [independent literal oracle](checkpoint-oracle-prerequisite.md).
- [Actual checkpoint process-crash scope](checkpoint-crash/README.md).
- [CPU execution-retirement diagnosis and review](cpu-execution-retirement-review.md).

## Preserved qualification attempts

`qualification/frozen-final` contains the first unchanged-source qualification:
GNU/client/oracle checks passed; the native768MiB one-CPU preparation cases failed
with CPU quota pressure. Its exact333-file source archive and deterministic old
red regression remain reproducible. Completed consumed CPU jobs were charged
through retained watcher references. The reviewed correction separately tracks
actual job destruction and result consumption; it adds no retries or larger limits.

`qualification/frozen-retirement-final` retains the subsequent334-file source
archive and run. Polling and independent client checks passed, but native GNU
stalled after a strict pending-result assertion panicked in the preexisting
held-sync append fixture. Independent live stack inspection found the CPU worker
idle and supervisor failure `local task panicked`. The fixture then could not
drain its unreleased sync gate. This attempt was stopped and remains failed,
with an unchanged-source audit. The named terminal result and a reproducible old-source regression identified
unused append-plan admission before duplicate classification. The shared
classifier now resolves duplicates before claiming a New append group. Actual
fixture panic cleanup also reports completion and releases its held sync gate.
Neither correction weakens the pending-receipt assertion.

`qualification/frozen-admission-final` preserves the next complete GNU/client
checks and failed CPU1 native768MiB run. Two New append groups encountered CPU
pressure while a terminal validation job retained its actual LZ4 workspace.
Independent GDB inspection identified the shared Validation item refusal. CPU
receipt and drain readiness now require actual Job destruction, with consumed
results and held results retaining their separate quota obligations.

`qualification/frozen-readiness-final` preserves an explicitly interrupted
qualification: both GNU suites and independent client checks passed. Review found
a separate terminal supervisor StopSignal poison-recovery seam before the static
build completed; the owned build process group was stopped to repair and test
that seam. This is not an accepted qualification or an observed static test
failure. Its original335-file source archive and command exit remain retained.

No failed attempt is replaced by a green subset or a weaker assertion. Segment
rolling must not activate until the corrected complete qualification passes.

## Passing frozen qualification

`qualification/frozen-supervised-readiness-final/verification.json` records the
passing final matrix; `acceptance-audit.json` checks its source archive, readbacks
and cleanup. Both GNU drivers pass385 tests, including actual process-crash and
client-source checks. All25 static MUSL executables pass380 tests per driver at
768MiB and1024MiB with an actual one-CPU quota. Four additional isolated2MiB
tmpfs tests assert real kernel ENOSPC, Offline fencing and no committed success.
Strict all-target Clippy, formatting,62 independent oracle tests (one optional
external-oracle skip) and10 qualification-tool regressions pass.

The pinned Kafka Java3.4.0 decoder independently verifies original and assigned
Native batches, complete checkpoint source prefixes and exact producer/retry,
epoch and broker-time projections. Actual checkpoint crash images cover durable
burn, checkpoint publication before final reference, and acknowledged final
reference for both codecs/drivers. These are process-crash/conditional syscall
evidence, not restart-to-owner or physical power-loss qualification.

All335 source inputs and25 executable hashes remain unchanged through the run.
The byte-verified source archive SHA256 is
`33cb066c026c5bfa3d7377546e47ae1ab653942fa4beef232492a1769f25666c`.
Observed CPU quota is100000/100000 and memory limits are805306368/1073741824
bytes. OOM counters are zero; all8 owned containers were removed and absence
verified. Test-container memory peaks span roughly19–41MiB, not a broker
performance or deployment-footprint claim.

The corrections preserve actual CPU work/result lifetimes, pure duplicate
classification before append resources, and supervised shutdown callback cleanup.
No quota increase, retry loop, weaker pending assertion or early receipt was
used. Segment inventory/rolling remains KAS-18 and complete engine restart
replay remains KAS-19.

Independent final evidence review verified all live/source-archive hashes,
per-row limits/cleanup, source-verifier inputs and pinned decoder/reference
provenance. No remaining source or evidence blocker was found.
