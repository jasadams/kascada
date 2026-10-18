# KAS-80 reference transaction contract evidence

Current: capture-04 command exited0; all three reference profiles completed.
Independent semantic/final review is pending. Kascada transactions remain
UNIMPLEMENTED. Full parent acceptance, full Flink job and original frozen65-record
STR-146 qualification are outstanding. [Current design](../../design/kas-80-transaction-contract.md).

## Current acceptance map

| Evidence | Observed result | Limit |
|---|---|---|
| Java3.4 multi-partition commit/abort + both isolation readbacks | command0 | Synthetic producer, reference broker only |
| Pinned Flink connector class prepare/fresh-JVM identity-only resume/readback | all commands0 | Not a running Flink EXACTLY_ONCE job |
| Preserved STR binary four-record worker-loss/recovery/fresh suffix | command0, both outputs4 records, physical prefix preserved | Original65-record workload remains required |
| Raw capture04 |2128 frames,37,265,117 charged bytes, no observer failure | Six no-reply UNKNOWN requests are never inferred successful |
| Root independent JSON/physical-prefix and identity-only wire audit | analysis command0 | Await independent reviewer verdict |
| Owned cleanup |18 resources removed0; exact-label listings empty0 | Initial03 cleanup failures remain separately recorded |

## Reproduction and artifacts

`capture-04-outcome.json` records exact command/exit/source diff, profile results,
all raw-file hashes, archive hash and exact cleanup. `capture-04-raw.tar.gz` contains
raw wire frames/index/forwarding, decoded pairs, command streams/exits, fixture
case export and cleanup receipts. Live original directory:
`/tmp/kascada-kas80-capture-04-20261018`. No archive extraction is needed for audit.
The exported STR case is command028stdout in older attempts; use commands.json to
locate the actual podman-cp stream in each attempt rather than assume an ordinal.

`capture-04-analysis.py` recomputes the raw client/version matrix; verifies final
STR rows against the independently frozen expected fixture; exact physical TSV
prefixes1→2→4, increasing offsets and ordered content on both outputs; correlates
successful selected EndTxn responses after fresh-worker/JVM start with prior
transactional payload and no selected InitProducerId or payload replay in that
resume window. Run from repository root after restoring raw archive to its
recorded original path: `scripts/dev-build python3 docs/evidence/kas-80/capture-04-analysis.py`.
`capture-04-analysis.json` is its root result, awaiting independent review.

`artifact-pins-04.json` freezes actual capture inputs; current artifact-pins and
harness-source-manifest pin current harness/design. Seven jar pins, Java17 image
system modules/classfile61, fixture classes, scripts and exact immutable STR
binary/source/native linkage are retained. No Kafka API version forcing; Java target matches the actual image runtime.
Source-manifest1267 entries and15 linkage inputs were checked in initial prep.
`licenses/attribution.json`, source LICENSE/NOTICE and schema originals record
reference attribution; no implementation was copied from Redpanda source study.

## Finite infrastructure and refusal

32 active connections,96 connection/pump tasks,32 pending requests/connection,
4096 lifetime connections,2MiB/frame,4096 frames and64MiB charged raw/index/
forwarding. Frame/index credit is preclaimed before forwarding. Requests pair by
connection+correlation; raw forward stages distinguish capture/write/drain from
actual broker success. Whole-boundary no-response remains UNKNOWN; partial or
uncertain forwarding, limit/decode error or unmatched response is INCOMPLETE.
Control receipts share64KiB; offline receipt cap4096*3+384 can refuse earlier.
No receipt is dropped to reach a nominal connection ceiling.

Work840s plus cleanup60s,7 containers,10 exact-owned named tmpfs volumes,1 private
network,zero published ports. Broker512MiB/one worker; every temporary root64MiB/
4096inodes, brokerdata2GiB/8192, STRcase256MiB/4096, identitymetadata1MiB/128.
Read-only container roots; detached logs disabled. Nonwire work collector384MiB,
independent cleanup8MiB; fixed JSON metadata4MiB,200 work/256 total commands.
Both byte/inode limits were actually probed; reference tmpfs/dev mode proves no
power-loss durability. Cleanup exact label/identity, immediate forced teardown,
network preserved after container failure. Foreign resources remain untouched.

## Attempts and retained failures

| Attempt | Actual result | Preservation |
|---|---|---|
| static initial |4/8 tests passed,4 cleanup cancellation errors; missing javap and unsupported host Java release also retained | static logs/indexes and compile01–04 |
| reviewed prelaunch repairs |18 tests0, compatible Java17 artifacts, attribution/pins0 | repair/residual logs, original reviewed diffs and canonical review log |
| capture01 |exit1 before broker: unsupported --tmpfs nr_inodes; all profilesUNRUN; cleanup0 | capture-01-outcome/raw/supervisor |
| mount-probe01 |actual rootless tmpfs1MiB/128inodes + sole mount + cleanup0 | mount-probe-01/ code, commands, mountinfo/statvfs and cleanup |
| capture02 |exit1 before readiness, brokerexit1/no OOM; profilesUNRUN; cleanup0; original causeUNKNOWN | capture-02-outcome/raw/supervisor |
| startup-probe01 |foreground brokerexit1: advertised_rpc_api default ADDR_ANY invalid; cleanup0 | reference-startup-probe-01 archive/source/supervisor |
| capture03 |exit1, Java/Flink commands0; STRfailed after128-lifetime observer limit; initial cleanup failures then exact root reconciliation | capture-03-outcome/raw/prefix-decoded/supervisor |
| capture04 |exit0, three profiles complete;2128frames; six unknown replies;18resources removed0 | capture-04-outcome/raw/analysis/supervisor |

Probe01 actually enforced256KiB work retention and existing840s deadline, not the
initial16KiB/60s plan wording; actual small output/time stayed below those values.
Independent affected review explicitly recorded this discrepancy; capability
claim rests on actual mountinfo/statvfs/cleanup, not exact plan-envelope compliance.

Capture04 fixes keep concurrent resources finite while increasing only the
separate lifetime connection count128→4096 for real recovery polling. Twenty
focused stream/collector/cleanup tests passed, including active-slot refunds,
cumulative refusal and preserving network dependency after failed container rm.
`capture-repair-04-unit.log` retains actual queued output/exit evidence. Earlier
states/proposals survive in `readme-at-capture04.md.gz` and
`design-at-capture04.md.gz`; they are historical, not current approval/bounds.

## Required remaining work

Approved KAS-81→82→83→84 implement authority/preparation/completion/visibility.
No placeholder support is activated by this capture. Parent retains complete real
client/Flink-job/frozenSTR65 workload, lost-reply and client/broker crash windows,
partial markers, all refusals/expiry/fencing, resource and KAS-28/KAS-30 evidence.
Actual STR requests establish DescribeConfigs1 compact-only generic marker topics
and OffsetCommit7 as concrete current gaps. Broad administration/compaction is
not included in the four approved children; newly required foundational work
needs the recorded concrete approval proposal before creation/implementation.
