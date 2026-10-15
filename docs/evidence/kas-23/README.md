# KAS-23 current Kafka durability/readback qualification

Status: the full current local qualification passed. Final independent review,
combined publication and current-head hosted CI remain required; this is not a
merge/Done, Arcstream or physical power-loss claim. Approved KAS-73 correction
`05540ac45598df09dc82ea5af31e9be245800cea` is the parent worktree HEAD.
Parent changes are test-only fixtures, existing observers and evidence; the
production correction belongs to KAS-73.

The [current acceptance map](resumed/acceptance-map.json) records all14 actual
outer exits0, five GNU format/check/Clippy/test-build/broker-build exits0, exact
commands, source/artifact bindings and every required check. The
[current inputs](resumed/inputs.json) bind the actual compiled GNU executable
bytes, Cargo/vendor/Rust/client/oracle/tool inputs and frozen runtime scripts.
Every outer boundary and the final audit confirmed those bytes unchanged.

## Actual Kafka ACK/readback evidence

Native and Polling each completed72 externally fsynced ACK batches/216 records
from both owners, None/LZ4, acks1/all, fresh8/restart1 rounds and deterministic
600000-byte values. Natural16MiB roll produced21,610,918 bytes of retained
journals per owner, within the independent32MiB aggregate oracle bound.
Each owner retained36 ACK batches and committed C108. Values, keys, nulls,
duplicate headers, nonmonotonic timestamps, full readback and offset/timestamp
seek were checked by the actual pinned Kafka3.4 Java consumer and separate
native/source/reducer oracles.

Each rolling dataset has **one actual broker SIGKILL and one existing-root broker
restart**, followed by ordinary SIGTERM. Three Java readback invocations exercise
both isolation modes (six sessions per driver). This is distinct from the engine
matrix's two fresh-process recovery/readback phases per case; repeated engine
reopens do not establish repeated Kafka broker restarts for those datasets.

All32 actual Java fault cases passed across both drivers/codecs: lost reply,
actual kill plus stopped-fixture short tail, and checkpoint/roll publication
stages0/1/2. Ordinary recovery checks current metadata/stored epochs, retained
readback and continued canonical append. Unknown lost replies never become ACK
receipts: those cases retain C9 but only four callback-and-wire-proven ACK batches.
Other fault cases retain C6 with four observed ACK batches.

All4 owned4MiB tmpfs ENOSPC cases passed: real prefill ACKs, deterministic16384-byte
values, actual canonical WriteAt errno28, Kafka storage error56 and no success
callback, free only owned filler, ordinary same-root broker restart, Java/native
readback of C3 and both ACK batches. The cfg(test) group3 gate only observes the
actual error; no errno injection or production cgroup relaxation occurs. Private
networking and explicit localhost publication avoid the inherited invalid host
cgroup mount. Primary membership/complete mountinfo, exact limits and resolved
runtime libraries are captured. Tmpfs pressure proves this syscall/refusal and
process-restart behavior, not power-loss persistence.

## Current constrained resource evidence

Every profile uses kernel cpu.max `100000 100000` (one CPU quota, not fixed
single-CPU affinity), exact768MiB/1024MiB memory.max and the existing owned
systemd complete-foreground-tree accounting wrapper. Each profile passed42
engine cases plus104 protocol/bootstrap/foundation tests: bootstrap42,
protocol11, transport11, replies10, resource20 and routing10.

| Driver / limit | Engine cases | Engine peak bytes | Protocol tests | Protocol peak bytes |
| --- | --- | --- | --- | --- |
| Polling /768MiB |42/42 |420835328 |104/104 |227233792 |
| Polling /1024MiB |42/42 |420986880 |104/104 |241901568 |
| Native /768MiB |42/42 |420827136 |104/104 |246120448 |
| Native /1024MiB |42/42 |421023744 |104/104 |265650176 |

All memory event counters, including max/OOM/OOM-kill, were zero. Engine cases
include concurrent held-hot/cold committed progress, bounded count/byte/mailbox
pressure, ordinary/emergency reserve refusal, lost interest, actual kills,
interrupted/error I/O, roll/checkpoint/recovery and real drain/joins with zero
aggregate volatile leases. Each engine profile records12 actual SIGKILL exits;
these supplied-authority engine fixtures remain below production Serving.
Protocol checks add actual wire-held-sync ACK boundaries, ordering, public seek,
real Java and partial-write/deadline/Closing behavior under the same limits.
ENOSPC container peaks are separately reported in the map; they do not include
host Java/oracle processes. No throughput or latency equivalence is inferred.

## Provenance, cleanup and limits

[Fourteen compact run capsules](resumed/capsule-index.json) preserve exact critical
UTF8 observation/log/control bytes and hashes. Encoding each member as UTF8
reconstructs its original bytes; no newline normalization occurs.
[Raw manifest](resumed/raw-manifest.json) hashes all3953 files/136829616 bytes in
`/tmp/kas23-resumed-final-20261015`; bulky native batches and journals remain there.
[Final cleanup](resumed/final-cleanup.json) independently verified all8 exact
owned units absent and all4 owned ENOSPC containers absent. All commands completed.
Python23 observer/orchestration tests, the isolated real-process timeout failure
control, syntax and whitespace checks passed. No source repair was needed after
current inventory execution.

[Historical pre-child map](history-before-approved-child.md),
[blocked readiness map](history-before-capacity-retry.md), original source/log
provenance, raw capsules and all failed pre-correction attempts remain intact.
[Six initial guard refusals](resumed/initial-build-refusals/build-inventory.json)
remain failures before Cargo execution; capacity later admitted the current
five-command GNU selection. The named stash and exact parent restoration are
recorded in [approved child integration](approved-child-integration.json).
The eight historical early-roll recovery failures are uncorrected-source evidence,
not failures of this final reviewed source.

User-log deletion/automatic retention knobs remain unsupported under KAS-51.
Producer/group expiration and internal coordinator snapshot/reclamation remain
separate required contracts; this validation neither removes them nor claims
infinite retention capacity. Physical power loss/device stalls, default
idempotence/coordinator completion, librdkafka qualification, performance and
unchanged full Arcstream acceptance remain unqualified by this ticket.
**No deferrals and no acceptance waiver.** Final independent review and new-head
CI still govern delivery; this worker did not commit, push or mutate the tracker.
