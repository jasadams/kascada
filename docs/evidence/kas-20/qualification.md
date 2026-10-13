# KAS-20 current storage qualification

Status: KAS-20 final local engine qualification passed under the conditional
process-crash/stable-storage contract. Independent final staged review and PR
delivery remain pending. Fetched default base
`51a7300d1509cd7aad97ad379668db897d1c1fb2` (KAS-52 merged); qualified source
`756dc06224a9d595272cd5830729b02888d13996` is the approved KAS-69 child.
[PR #25](https://github.com/jasadams/kascada/pull/25) remains open; both required
checks passed on that source-only head. Final KAS-20 documentation will join PR25
as a combined KAS-69/KAS-20 delivery. Updated-head CI must pass after publication;
the source-only CI does not qualify that later head. Both tickets await atomic
merge. Neither this local qualification nor the child CI claims merged/Done status.
The [KAS-52 history](README.md) remains historical evidence; this document is the
current KAS-20 capability map. Instructions: AGENTS.md, CLAUDE.md,
.claude/{team,build-test}.md, implementation role, docs/CODING_STANDARDS.md,
goals/architecture/MVP/planning, current L2 ledger and canonical backlog-fast.

Authorized outcome: reconcile approved KAS-69 qualification evidence against the
existing canonical storage contract. This final validation owns only this map and
compact evidence; it changes no broker, runner or tooling code. KAS-69 extends
the existing runner and test-only fixtures; production broker code is unchanged. KAS-19 and KAS-52 are completed prerequisites. Refusal is distinct from
unknown admitted work; missing externally persisted ledger entries never become
successful receipts after replay. Completion requires every acceptance row and
independent review; successful partial checks cannot close this ticket.

## Acceptance map

| Required behavior | Evidence / boundary |
| --- | --- |
| Persisted external receipts survive actual restart | Existing runner, every None/LZ4 and shard0/1 case; each observation fsynced outside child root, two fresh-process recovery/readback phases and independent frame/reducer oracles |
| Short/error/delayed I/O, lost caller/reply | `write-error` injects EINTR/EIO around actual two-byte positioned write; `interrupted` holds sync callback before actual SIGKILL; `lost` drops caller interest; no kernel-stall claim |
| Kill/checkpoint/roll/recovery/publication | Actual SIGKILL and canonical operations; publication dir-sync failure injected; `unsealed` explicitly mutates stopped fixture after actual presync kill |
| Isolated real ENOSPC | Existing exact actor test on owned 2MiB container tmpfs; real WriteAt ENOSPC, Offline/no committed success, unchanged C and conservatively retained charge |
| Ordinary/emergency reserve exhaustion | KAS-69 adds actual canonical append/publication/refusal/reopen under synthetic pending ordinary Log/Temporary and emergency byte/object exhaustion; qualified in all four constrained profiles. Emergency-funded mutation is unavailable: no storage operation consumes that pool |
| Overload/stalled drain and actual joins | KAS-69 concurrent case holds accepted sync under finite hot mailbox overload while cold commits, enters actual Closing, proves local custody and pending tickets, releases the gate, and observes commits plus actual joins with zero aggregate volatile leases; injected completion delay, no physical device stall claim |
| Concurrent hot/cold two-owner fairness | KAS-69 adds one Foundation with both live owners, distinct partitions and shared immutable broker-root pin; hot held-sync mailbox overload, cold committed progress before hot release. Qualified in all four constrained profiles |
| One CPU, 768MiB/1GiB, both drivers, resource peaks | Current constrained receipt inventories and ENOSPC results in adjacent compact evidence; kernel cgroup readbacks/peak/OOM counters, exact command/source/build/artifact hashes |
| Catalog/bootstrap and Kafka handoff | Exact inputs and boundaries below; supplied authority remains test-only |

The failure model is process crash with the conditional stable-storage contract.
Physical power loss, filesystem/device qualification, production Serving, Kafka
client compatibility and Arcstream acceptance remain outside these claims.
No throughput gate or heterogeneous CpuStats byte summation is introduced. KAS-69 emits ready-to-physical-lane queue, native-piece write, injected completion hold and actual fdatasync durations separately in monotonic nanoseconds. Collector/group timing remains explicitly unavailable; submit-to-receipt or whole-run duration is not substituted for it. No latency distribution or throughput acceptance target is claimed.

## Historical partial qualification (2026-10-13, before KAS-69)

The preserved earlier KAS-20 qualification retained source/build hashes, exact
12-command inventory, host orchestration/accounting script contents and hashes,
per-case persisted ledger/exit records and oracle/artifact hashes. Raw roots, logs
and scripts remain at `/tmp/kas20-current-qualification`,
`/tmp/kas20-execute.py` and `/tmp/kas20-constrained-inner.py`.
The static MUSL lib executable was built once with the absolute worktree
`scripts/dev-build cargo test --locked -p kascada --lib --target x86_64-unknown-linux-musl --no-run`
(exit 0, Cargo reported 1m15s); its path/hash and toolchain are in the compact evidence.

| Driver / limit | Receipt cases / exit | Complete receipt tree memory.peak (bytes) | ENOSPC tests / exit / peak (bytes) |
| --- | --- | --- | --- |
| polling / 768MiB | 32/32 / 0 | 339800064 | 1/1 / 0 / 32129024 |
| polling / 1024MiB | 32/32 / 0 | 335020032 | 1/1 / 0 / 20226048 |
| native / 768MiB | 32/32 / 0 | 335519744 | 1/1 / 0 / 32292864 |
| native / 1024MiB | 32/32 / 0 | 335794176 | 1/1 / 0 / 32108544 |

Every profile reads `cpu.max=100000 100000` and the exact requested
`memory.max`; all memory max/oom/oom_kill event counts are zero. Receipt peaks
cover the host observer, real actor subprocesses and independent Java decoders
together, sampled from kernel memory.peak after every owned child exited.
ENOSPC uses the unchanged owned-container qualifier with 2MiB tmpfs and native
io_uring seccomp profile when selected; cleanup verifies each owned container
absent. This is one CPU of quota, not fixed CPU affinity.

All 128 historical receipt cases passed, each with two independent corruption controls and
two real reopen phases. Each profile records 12 SIGKILL exits (-9); surviving
children exit 0. Observed receipt ledgers preserve unknown lost/presync outcomes.
Direct checks of that earlier artifact passed 14 disk and 1 actual Closing test
per driver (30 total), with no failures/ignored cases. Those focused checks ran
on the host outside resource services and do not independently qualify limits.
All 12 earlier selected commands completed on their revision without a failure
or executable repair. Their 112 Rust source hashes and runner hash matched KAS-52
provenance. These statements describe the preserved earlier artifact, not the
KAS-69 runner and fixture changes or their failure/repair inventory.

That earlier documentation-only qualification did not rebuild check/Clippy/tooling
and remained incomplete pending the subsequently approved KAS-69 scenarios. Its
partial results are historical evidence, not final KAS-20 acceptance.

## Current KAS-69 integrated qualification

The frozen runner and MUSL artifact completed the eight-command integrated
inventory: 168/168 receipt cases and 4/4 real ENOSPC tests, with every command
exit zero. The current [compact evidence](qualification-evidence.json) records
actual limits and complete-tree peaks, child argv/environment,
source/build/artifact hashes, persisted ledgers and both partition restart
oracles. Raw artifacts and the archived frozen MUSL executable remain under
`/tmp/kas69-final-qualification`.

| Driver / limit | Receipt cases / exit | Complete receipt tree memory.peak (bytes) | ENOSPC tests / exit / peak (bytes) |
| --- | --- | --- | --- |
| polling / 768MiB | 42/42 / 0 | 352124928 | 1/1 / 0 / 31965184 |
| polling / 1024MiB | 42/42 / 0 | 352133120 | 1/1 / 0 / 27521024 |
| native / 768MiB | 42/42 / 0 | 352911360 | 1/1 / 0 / 31596544 |
| native / 1024MiB | 42/42 / 0 | 352124928 | 1/1 / 0 / 21950464 |

Each profile read `cpu.max=100000 100000`; memory.max was exactly 805306368
or 1073741824 bytes as requested. All memory max/oom/oom_kill event counts were
zero. Receipt peaks cover the complete observer, Rust child and Java oracle
process tree after all child exits. ENOSPC used the owned 2MiB container tmpfs;
all four cleanup removals exited zero and container-existence checks exited one
(absent). One CPU means quota rather than fixed CPU affinity.

The final KAS-20 reconciliation accepts every implemented-contract row above
on this exact frozen artifact. Final independent staged review and canonical
delivery remain required. Collector
formation timing and an emergency-funded storage mutation remain explicitly
unavailable within the implemented contract boundaries below.

## Catalog/bootstrap handoff (L3)

Production must supply a single authoritative durable catalog issuer, not reuse
the identity-qualified `.qualification-creation.<cluster>-<topic>-<partition>.intent`
or `.qualification-append.authority`. The test
owner receives cluster/topic/broker/directory UUIDs made from respectively
01/02/03/04 repeated 16 bytes, partition 0, assignment 1, config 1, epoch 7, broker
incarnation 1 and operation 05 repeated 16 bytes. Creation intent has catalog
revision 9, initial segment 1/checkpoint 2, burned generation high-water 2,
checkpoint/state revision 1 and broker time 0. Each runtime creates a distinct
nontransferable shard token and validates the exact root device/inode.

L3 must durably record matching Preparing identity/operation/revisions before
creating named files, issue root/identity/binding-bound CreationGrant, and match
prepared source origin and receipts before atomically publishing Active/name
binding. It must supply assigned EpochGrant and committed producer allocation
reservation (qualification range 42..46), preserving absent initial retry state.
Recovery must validate exact persisted authority and canonical state/source
references, charge retained/unresolved physical custody, finish reconciliation
and obtain owner readiness before publishing routes. Missing/foreign/corrupt
required authority fails closed; filenames or volatile configuration never
reconstruct authority. Local shard tokens are distinct from future leadership.
See src/storage/{creation,authority,authority_qualification}.rs and
[ownership metadata](../../design/ownership-metadata.md).

## Kafka receipt/visibility handoff (L4)

The canonical owner assigns offsets, writes framed native batches and commit
seal, waits for all writes and segment fdatasync, applies reducer effects, then
publishes D/C and an eligible committed receipt. Under the initial RF1 policy,
acks1 and acks-1 both wait for this boundary; acks0 follows the same admitted
path but has no successful Produce response. Protocol handlers must map exact
base/last offsets and errors from this authoritative outcome, preserve
idempotent retry results, and never infer success from written bytes, physical
charge, flush completion or a lost waiter. A disconnect/deadline after admission
is unknown to the caller; accepted work remains owned until terminal completion.
Write/sync failure fences affected mutation and requires canonical recovery.
Fetch uses the retained interval [L,C), with C as readable high watermark; no data beyond C
is visible. This qualification proves engine receipts/readback, not implemented
Kafka response mapping or real-client compatibility. See
[durability contract](../../design/log-durability.md).

L5/C2 must separately implement identity-bound retention/prefix authority,
checkpoint anchors, witnessed physical cleanup/refunds, and coordinator command
replay/durable offset semantics. Dropping custody is not physical disk refund;
coordinator receipts must retain internal partition, command offset, seal group/C
and operation identity. None of those downstream capabilities is established by
a storage fixture or current user-partition receipt.

## KAS-69 bounded qualification composition

KAS-69 is authorized and supplies the previously missing scenarios. KAS-20 has
reconciled the completed current matrix and actual artifacts against the final
engine acceptance contract. Historical observations retain their original source
and limitations; current acceptance uses the frozen child evidence below.

Each owner uses a dedicated shard executor, IoAdapter, nontransferable token,
PartitionOwner and canonical AppendHandle. The runtime permits one broker root;
owner 0 acquires it and transfers one charged immutable RootLease clone through
a capacity-one test channel to owner 1. Root validation intentionally spans the
same runtime. Partition indices 0/1 and their test authority names are distinct.
No mutable partition state crosses owners. Separate broker roots were rejected
because they violate the existing single-root registry; multiple Foundation
instances were rejected because they would not qualify shared admission and
actual aggregate drain.

The finite hot load is 41 submission attempts of the unchanged pinned native
batch, one physically accepted group and its pending duplicate requests. At most
32 mailbox tickets survive, with remaining attempts returning the exact original
proof on preaccept Pressure. Cold submits one actual group after the hot-pressure
flag and must observe its committed receipt within the existing five-second test
watchdog while hot A=3,D=C=0 and sync is held. The watchdog bounds test failure,
not a throughput service-level promise. Closing is initiated by the actual
Foundation after both owner factories reach the cold-progress boundary. During a
10ms deliberately injected completion hold, the hot ticket stays Pending, local
physical lane/sync and source/byte charges remain owned, and new flush admission
returns Closed. After release, every retained ticket must produce its exact
committed range; actual owners/helper threads join and every aggregate Pool/Count
volatile lease returns to zero. Legitimate cold-owner retirement may release
aggregate credits during the hold, so no false aggregate-equality condition is
imposed there. Physical disk custody is retained, never refunded on normal drop.

Ordinary exhaustion holds finite unused pending Log and Temporary credits before
canonical commands. Refusal returns native custody before irreversible append,
keeps exact frontiers/retained Log charge and preserves readback of the committed
prefix. Emergency exhaustion independently proves byte refusal and object refusal
with partial-acquisition rollback, then holds both dimensions during ordinary
canonical append/checkpoint/roll and each actual recovery/reopen phase. Pending
unused reservation drop refunds exact counters; no nonexistent physical file is
retained or fictionally removed. This is synthetic reservation pressure, not
kernel ENOSPC. config.rs requires protected checkpoint/publication/terminal
emergency envelopes; disk.rs prohibits ordinary growth borrowing them. Existing
storage operations use ordinary Temporary/Checkpoint/Log preclaims and have no
emergency-pool consumer. These scenarios qualify isolation and safe canonical
outcomes under exhausted reserve; they do not establish an emergency-funded
publication or recovery implementation.

An external observer fsyncs only actual receipt events, tagged by owner, outside
the shared broker root. New independent processes recover and read each partition
and compare retained native frames, committed image hashes, exact source-bound
checkpoint projection and Java None/LZ4 references. Duplicate ticket receipts
refer to one retained range and remain distinct observed operations; missing
receipt observations remain unknown. Negative controls reject missing/reordered
progress, early hot receipts, missing terminal/join observations, corrupt content,
commit images, canonical readback and valid-CRC altered reducer snapshots.

Timing array `queue_write_hold_sync_ns` is ordered: ready immutable group queued
to physical lane acquisition; first piece transfer to all writes complete;
all writes complete to test gate release; actual fdatasync submission/wait to
completion. All endpoints use std::time::Instant. These are group-specific
observations, not whole-run elapsed time, kernel-stall evidence, summed CPU byte
units or a new latency gate. Collector/group formation has no hook and is reported
`unavailable-no-collector-hook`.

KAS-69 local qualification gates: locked all-target Cargo check, canonical
preflight Clippy, formatting check and workflow tests exited zero on the frozen
executable revision. The workflow observer suite includes 18 passing positive and
negative tests. Before freeze, the selected ten new cases passed in both native
and polling modes, including actual recovery and independent second reopen.
After freeze, the reusable MUSL artifact passed 65 selected append, creation and
physical append-parts tests in each driver (130 total, zero failures/ignored).
The only excluded append case was actual tmpfs ENOSPC, exercised separately in
the constrained matrix. These direct tests ran outside the resource services.
The final reusable MUSL executable SHA-256 is
`f3c07fff5d30eb5acfba310271b0d74286f36a44d79dae95069dccacdf0c4ac4`.
The constrained integrated matrix is the acceptance boundary; these local results
alone do not establish its resource profiles or final KAS-20 acceptance.

Initial failure inventories are retained under `/tmp/kas69-initial-focused` and
`/tmp/kas69-initial-native`. Repairs preserved the single broker-root registry,
used distinct partition identities, tested roll refusal after a real committed
prefix, removed a colliding observer event field, and replaced incorrect exact
aggregate-credit assertions during independent cold-owner retirement with hot
owner-local custody assertions. Failure-safe gate release and bounded waits keep
fixture failures observable. Canonical no-follow recovery correctly refused an
observer symlink; the harness now resolves its owned fixture path before root
acquisition. One native/LZ4 watchdog failure before hot-pressure observation did
not recur after these fixture repairs; its first cause was not conclusively
identified. It remains recorded rather than presented as a proved scheduler
defect or a resolved performance claim; all constrained profiles must exercise
the final fixture.

## Final KAS-20 acceptance audit

`python3 /tmp/kas20-final-audit.py` exited 0: 5582 source/artifact/raw-file hash
bindings, 176 independent retained-source/checkpoint reprojections, 536 observed
ledger entries compared with exact native content and committed image hashes,
and both real recovery/readback phases. It checked all 520 actual child exits
(including 48 SIGKILLs), eight concurrent cases and 32 ordinary/emergency reserve
cases. Every concurrent case has hot 32 accepted tickets/9 preaccept refusals,
cold commitment while hot remains pending, ordered Closing/custody observations
and actual joined aggregate-zero counts/bytes. Four ENOSPC source/artifact/limit/
cleanup records and two focused 65-test logs match their manifest hashes. The
18-test observer suite's recorded workflow log is retained and hash-bound.

The audit recomputes source chains and checkpoint projection from retained files
using hash-bound independently Java-decoded original/restart references; it
starts no broker or Java process and mutates no fixture. JSON serialization
normalizes the oracle's tuple/list representations for comparisons. The audit
script, SHA256, counts and exact claim limits are included in compact evidence.
Current KAS-20 source matches all 455 qualification source entries and each
profile's Rust source/runner hashes; the archived executable bytes match the
frozen build and every profile. Execution paths from the retired KAS-69 worktree
remain unchanged historical provenance. The live replay artifact is
`/tmp/kas69-final-qualification/binary/kascada-ab67a82179cf06ba`.

No rebuild or repeated integrated matrix is needed for this documentation-only
reconciliation of unchanged executable source. JSON parsing, current source/
archived-binary/raw-artifact bindings, local document links and staged diff checks
pass. Initial child failures and the unexplained first native watchdog remain
recorded above; final accepted matrix has zero failures. No deferrals. Final
review, combined PR25 publication and updated-head CI remain delivery gates. Both
tickets then remain In Review awaiting atomic merge; this worker does not merge
or mark Done.
