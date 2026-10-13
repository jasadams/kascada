# KAS-20 current storage qualification

Status: KAS-69 implementation qualified; parent KAS-20 final acceptance and
delivery remain pending. Base/source revision
`51a7300d1509cd7aad97ad379668db897d1c1fb2` (fetched `origin/main`, KAS-52 merged).
The [KAS-52 history](README.md) remains historical evidence; this document is the
current KAS-20 capability map. Instructions: AGENTS.md, CLAUDE.md,
.claude/{team,build-test}.md, implementation role, docs/CODING_STANDARDS.md,
goals/architecture/MVP/planning, current L2 ledger and canonical backlog-fast.

Authorized outcome: qualify existing canonical storage mechanisms and record
honest evidence boundaries. Owned files are this map, compact qualification
results and the historical map's pointer. KAS-69 extends the existing runner and test-only fixtures; production broker code is unchanged. KAS-19 and KAS-52 are completed prerequisites. Refusal is distinct from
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

The canonical KAS-69 scenarios are qualified on this frozen artifact. This child
result does not itself close parent KAS-20: final independent staged review,
acceptance reconciliation and canonical delivery remain required. Collector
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

KAS-69 is authorized and supplies the missing scenarios; KAS-20 owns final
integrated acceptance after independent review and current matrix reconciliation.
This map retains existing passing results above as their exact historical
snapshot until the new evidence is attached. It does not declare the new cases
passed merely because they exist.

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
