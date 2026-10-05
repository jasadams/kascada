# Thread-per-core runtime and I/O evaluation

KAS-3 is complete. Select Compio 0.19.2 as the execution foundation, with explicit native
io_uring and polling startup modes. The decision is based on owned-buffer I/O,
local partition ownership and bounded pressure/drain evidence, not a speed win.
Kascada has no implemented broker. The experiment is isolated under
`tools/runtime-probe`, and its opaque frames are not a Kafka protocol or log.

## Invariants and scope

Two dedicated OS threads each run one local executor. Four experimental partition
identities have fixed owners; only their owner thread may mutate ordering and
completion state. Local tasks never migrate. Optional affinity is explicit and
restricted to the process's allowed CPUs. Shards are workers, not replicas.

Ingress reads a bounded header before allocating a body. Partition admission
must precede global count/byte reservation, so blocked sends for a hot partition
cannot consume every global credit. Count and byte limits include allocated
body/readback/reply capacity through routing, I/O and response completion, not
just queue membership. Connection and blocked-waiter counts are separately bounded.
A transfer moves ownership; it does not create another mutable buffer owner.

Partition owners submit immutable file jobs and consume completion results.
A bounded file worker may operate a descriptor but cannot mutate partition state.
Native completion operations retain their buffers until actual completion.
A client disconnect does not prove cancellation or an unwritten request; admitted
work must be drained to a terminal outcome. Permits must not be released while
kernel/offload work still retains a buffer. Shutdown closes ingress/admission,
reconciles admitted work and joins workers; a watchdog kill is a failed shutdown,
not evidence of graceful cancellation.

The same path performs real TCP transfer, file append/synchronization and readback.
The synchronization boundary is an experiment parameter. It does not specify
Kafka acknowledgement semantics, group commit, segment/index formats, recovery
or power-loss safety. Those belong to the storage design. No application settings
or reference repositories change.

Future broker integration preserves these ownership/admission/I/O boundaries.
Native Kafka batches will be opaque owned buffers at the runtime boundary;
protocol handlers cannot bypass partition admission or commitment. Stable topic
identities, distributed authority and actual partition lifecycle are separate
designs, not invented runtime abstractions.

## Evaluation approach

Compare native completion I/O with Tokio current-thread/LocalSet networking and
explicitly bounded persistent file offload. Review Glommio and Monoio as alternatives
against primary documentation and pinned reference code. Do not equate a library's
name, thread-per-core claim or use by Iggy with a measured fit.

The shared developer host was heavily contended during KAS-2. This evaluation
prioritizes ownership, cancellation/resource correctness, idle behavior and fair
progress. Timing figures retain host load and backend/configuration provenance;
no portable throughput winner follows from noisy microbenchmarks.

Required experiment scenarios:

- Route ingress on one shard to both owners; independently verify TCP responses,
  persisted bytes and partition order, with zero owner-thread violations.
- Saturate count and byte budgets separately, reject oversized headers before
  allocation, and reconcile permits/allocation peaks after each scenario.
- Keep a cold partition on the hot owner progressing, alongside the other shard;
  measure timer delay and service gaps, not merely throughput across two executors.
- Retain a once-polled pending real I/O future to model delayed completion
  consumption without claiming physically slow media; disconnect during I/O
  and keep owned buffers charged until operations finish.
- Exercise an actual failing file operation and preserve failures explicitly.
- Stop under routing/I/O pressure without leaked work, permits or detached threads.
- Measure idle/light phases and repeat under a one-CPU quota and declared memory
  cap, recording actual backend selection, CPU throttling and optional affinity.

Experiment parameter choices are not broker defaults. A startup/kernel probe
alone cannot complete this ticket.

## Alternatives

Primary documentation and pinned reference source are compared in
[runtime research](../evidence/kas-3/runtime-research.md).

| Candidate | Fit and tradeoff | Evaluation |
| --- | --- | --- |
| Compio 0.19.2 | Local executor and owned completion buffers; native and polling drivers share the ownership interface. Pre-1.0 API/toolchain and deployment qualification remain costs. | Same two-shard experiment with explicit driver selection |
| Tokio 1.53.2 | Mature local task interface and broad ecosystem. Filesystem operations require bounded immutable offload jobs; started jobs are not cancellable by dropping their waiters. | Same experiment, current-thread + LocalSet, one persistent file worker per shard |
| Glommio 0.9.0 | Local scheduling shares/latency hints and direct I/O; alignment, memlock and deployment constraints add work for this small Linux deployment. | Source comparison; not benchmarked or ruled out by measured speed |
| Monoio 0.2.4 | Owned-buffer native/legacy I/O and explicit cancellation support. Another adapter without a demonstrated advantage for the current contract. | Source comparison; not benchmarked |

Iggy's Compio use is supporting reference evidence, not the decision. Its
zero-helper policy, ring sizing, kernel flags and inline allocation syscalls are
not copied. A future incompatible or unsafe dependency change reopens this choice.

## Required implementation policy

- One local runtime per explicit shard thread, with fixed partition owners;
  affinity optional and validated against the allowed CPU mask. Worker count must
  respect quotas and actual workloads; the experiment's two owners on one CPU
  deliberately exercise sharing rather than prescribe a deployment default.
- Both Compio `io-uring` and `polling` features must be compiled for selectable
  drivers. Without the fusion build, `driver_type` is ignored. Select a configured
  driver and verify/report it on every owner before admitting traffic. Native
  startup failure may lead to a deliberate configured polling restart; an I/O
  error never triggers transparent append retry on another backend.
- No SQPOLL/busy-spin assumption. Bound helper workers explicitly (one per shard
  in the experiment), and bound their operation submissions through admission.
  A helper-thread cap alone does not bound pending bytes or jobs.
- Admission precedes body allocation; a partition quota precedes global credits.
  Requests/completions carry their leases until terminal I/O and response handling.
  The concrete mutex/event counters here are experiment instrumentation, not an
  approved global mutable-state design for the broker hot path.
- Blocking calls, compression and large CPU work never run unchecked on owners.
  Use bounded immutable jobs with count/byte credits acquired before submission,
  keep the lease with the job through actual completion, return messages to the
  owner, and drain/join workers. Small CPU loops have explicit cooperative yield
  bounds. No unbounded `spawn_blocking`/helper queue or external callback may
  mutate partition state. The exact CPU-work executor is a later implementation
  slice; this experiment qualifies bounded file workers and cooperative work.
- Kafka ingress, admission, append/commit and reply remain separate boundaries.
  Runtime completion is not broker commitment; durable acknowledgement semantics
  and group synchronization are finalized by KAS-4 after KAS-5 identities.

## Qualification limits

The pending-future gate does not freeze the kernel or file worker: physical I/O
may finish while its future and buffer lease remain retained. It tests ownership
and eventual drain, not reliable cancellation or a physically hung disk.
Tokio's diagnostic submission handshake transfers the job and lease before
allowing the worker to start, guaranteeing a pending offload completion on the
first poll; it does not establish a pending kernel submission at that instant.
The worker is released to perform real I/O while the owner retains that future.
The shutdown manager signals stop under pending-I/O pressure, ends ingress after
the current cooperative requests, then drains and joins clients and owners.
Idle connections, partial bodies and clients that
never read a response still require an explicit broker connection deadline policy.
Tiny experiment responses do not fill socket buffers; nonreading-client response
backpressure is not qualified here.

The fairness test holds hot partition replies and checks cold progress on the
same owner, alongside timer delay and observed completion gaps. This establishes
admission isolation during an I/O wait, not scheduler shares or starvation freedom
under sustained runnable computation. Large comparison work yields in 64 KiB
chunks; fixture SHA hashing and file verification run outside partition owners.
Future compression/decompression, checksums and HTTP/S3 clients need separately
bounded work admission and completion adapters, with partition state kept local.
Those integrations are not supplied by this probe.

## Decision and integration boundary

Select **Compio 0.19.2** for the Linux execution foundation. Its owned completion
buffers and local executor fit partition ownership without making cross-thread
file workers the default native data path. Qualify both operating modes: native
io_uring where the kernel and effective syscall policy support the required
operations; explicitly selected polling with bounded helpers otherwise. Preserve
Tokio 1.53.2 current-thread/LocalSet as the measured alternative and ecosystem
reference. This choice does not claim that Compio is faster or more mature.

The isolated experiment is not promoted into `src/`. Its framing, response gates,
trace mutexes, four synthetic partitions and temporary file format are diagnostics.
Implementation tickets must build the actual broker boundaries with native Kafka
batches and KAS-4/KAS-5 authority/storage contracts. Pin Compio, its transitive
lockfile and a qualified toolchain; pre-1.0 API/MSRV changes are an explicit cost.
Test real deployment opcodes/policy at startup and publish useful failure messages.
Windows/macOS and alternate kernel/filesystem combinations are not qualified.

## Measured pressure results

Accepted final runs use the same static binary, two local owners, one CPU quota
(`cpu.max=100000 100000`) and 768 MiB memory. Exact commands, SHA-256 provenance,
raw samples, responses and file checks are in [KAS-3 evidence](../evidence/kas-3/README.md).
All nine scenarios pass on each of Tokio, Compio/IoUring and actual Compio/Poll.
Native runs use only the documented io_uring syscall policy change; Tokio and
polling runs use the ordinary policy. Global and all partition credits reconcile
to zero, with acquired/released counts equal. External file hashes and TCP
response offsets match the independently verified payloads.

| Observation | Tokio | Compio native | Compio polling |
| --- | ---: | ---: | ---: |
| Normal synchronized 1 KiB responses, p99 ms (128 records) | 20.11 | 131.48 | 124.18 |
| Cold same-owner completion, ms from phase start | 57.42 | 61.32 | 66.55 |
| Normal 10 ms heartbeat maximum lateness across owners, ms | 2.71 | 8.45 | 84.02 |
| Cooperative stop to final drain, ms | 273.03 | 158.11 | 143.66 |

Cold clients deliberately wait 50 ms before sending. Stop figures include the
intentional 100 ms completion-observation gate. These are observed diagnostic
values on a contended host, not latency guarantees or a ranking. Polling's observed
84 ms heartbeat delay remains visible; neither cause nor an intrinsic backend
penalty is established by these single short runs.

Count saturation reaches eight global requests and observes a blocked count
waiter. Byte saturation holds a 256 KiB frame charged at 524,352 bytes and observes
another request blocked by the 1 MiB budget, while count remains below eight.
An oversized header is rejected before body/credit allocation. The hot partition
holds its maximum three credits while a cold partition on the same owner finishes.
A real EBADF returns an error with no successful ACK, while the other owner writes.
Real RST disconnect retains admitted work, permitting a stored unacknowledged
record. Stop is initiated with eight charged requests and a pending completion
observed; current cooperative requests end ingress and all work, leases and
workers drain before successful exit. This is not a general admission-close or
connection-cancellation lifecycle.

## Idle, light load, quota and affinity

Each timed phase runs for approximately 30 seconds. Light load uses four paced
closed-loop clients and 128 total 1 KiB records (about 4.27 requests/s before
I/O delays). Every owner has an experimental 10 ms heartbeat, so idle CPU includes
those deliberate timer wakeups and is not an untimed parking-only measurement.
The final summaries retain actual sample intervals and coverage.

| Mode | Idle CPU % of one core | Light CPU % of one core | Idle/light maximum sampled RSS, MiB | Idle/light maximum sampled cgroup memory, MiB |
| --- | ---: | ---: | ---: | ---: |
| Tokio | 0.48 | 0.76 | 1.84 / 1.93 | 0.51 / 1.86 |
| Compio native | 0.61 | 0.79 | 2.13 / 2.20 | 1.17 / 1.61 |
| Compio polling | 0.67 | 2.04 | 1.95 / 2.02 | 0.90 / 1.70 |

These are sampled process intervals, not full broker capacity or exact allocation
totals. RSS and cgroup accounting differ, including shared/file-backed pages.
Observed total process threads are idle 5/3/5 and light 9/8–11/9 respectively;
counts include fixture clients, not just the two owners. Native helper/worker
composition was not separately profiled. The explicit helper-pool cap does not
imply the same cap for all native
kernel workers. Outstanding application operations are separately admission-bounded.
No OOM was observed. Host load and transient startup sampling errors are retained;
missing short-phase bracketing is explicit in summaries.

All nine native scenarios also pass at a **0.1 CPU quota** (`10000 100000`),
with two throttled periods observed over the 0.79-second sampled process interval,
normal p99 83.08 ms and maximum normal heartbeat lateness 76.89 ms. This supports
finite progress/accounting under measured throttling, not sustained overload
capacity. All nine pass with the two owners explicitly pinned to allowed CPUs
0 and 1 while sharing a one-CPU quota. Affinity does not reserve those CPUs or
remove host contention. These runs use the same final binary and memory cap.

The isolated runtime fits comfortably within the KAS-2 small-deployment memory
envelope. It does not establish that a complete Kafka broker and Arcstream will
fit, nor that the proposed serial/bulk throughput gates are achieved. Compression,
segments, metadata, producer/groups state and caches remain to be budgeted.

## Review findings and resolutions

Independent source and runtime-policy reviews cover ownership, buffer accounting,
driver selection, failure drain and measurement claims. No blocking source finding
remains at source SHA-256 `732241bca7ab6af5025b79e6fbf72995492167ee42995a302fa2f34f864c491f`.

- Added startup/error supervision, reachable byte admission checks, payload caps,
  both-owner readiness/driver checks and explicit one-helper limits.
- Replaced completed-I/O shutdown pressure with retained pending completion plus
  an explicit manager stop. Added heartbeat/service-gap/cold timing, independent
  response-offset reconciliation and successful unrelated work alongside EBADF.
- An actual capped trial exposed timing-based admission ordering; explicit
  held-credit prerequisites replace sleeps. Its failed evidence is retained.
- Default-policy qualification exposed missing Compio polling build features;
  enable fusion and assert each actual driver. Requested-Poll/native-only trials
  are explicitly rejected as fallback evidence.
- A fast Tokio helper exposed first-poll-ready variability; a bounded diagnostic
  submission handshake guarantees pending admitted completion before worker start.
  The original failure is retained and the distinction from kernel submission is
  documented.
- The orchestration independently checks exact scenarios/configuration, actual
  driver, peak bounds, all credit reconciliation and streamed file hashes. Summary
  acceptance also requires exit zero, no watchdog failure and successful cleanup.
- Cooperative clients, gated fairness, nonreading-socket pressure, physical disk
  stalls and crash recovery remain explicit qualification limits above. They must
  be addressed in broker integration; isolated prototype success cannot waive them.

Final independent review verified the decision, all numeric tables, actual quota,
affinity qualifications and cleanup on 2026-10-03. The [acceptance audit](../evidence/kas-3/acceptance-audit.json)
records eleven accepted final runs (51 pressure/timed phases) on the same binary,
zero OOM terminations and no remaining experiment-owned containers. All seventeen
retained container runs have empty cleanup-error lists. Crate tests passed 3/3;
root/scoped formatting, root Cargo check and Python compilation checks passed.


## KAS-33: separate backing, alias and operation accounting (2026-10-05)

Decision after [KAS-32](../reviews/architecture-2026-10-05.md), at baseline
`b7c25c4`: retain the existing quota/linear-lease mechanism; charge shared aliases
for representation **bytes only**, and charge each allocated backing once for
bytes and one pool item. Dedicated job, descriptor and retained-metadata counts
remain independent. This is future policy, not implemented capability; current
`LeasedArc` and `SharedBuffer` charge one item per alias. No quotas change here.
This supersedes alias-item policy in [KAS-7](resource-accounting.md), not its
allocation, rollback, ownership or physical-retirement rules.

Retaining per-alias item charges was rejected because harmless ownership sharing
would still consume scarce backing/work headroom independently of physical jobs.
Raising Native quotas would conceal that coupling without defining a useful
operation envelope. Replacing the accounting framework would expand scope and
risk existing rollback/retirement guarantees; the existing byte and dedicated
count axes express the required boundaries with a local alias-policy change.

| Dimension and owner | Current counter/source | Selected meaning and retirement |
| --- | --- | --- |
| Actual requested bytes/backings; allocating component | `Pool::*` bytes/items; `OwnedBuffer::charge`, `Budget::try_new`, shared backing control credit | Keep exact requested layouts, inline/control allowances, full old+new replacement peak and one item per backing. Hidden owned allocations need their own leases. |
| Immutable alias representation; sharing component | `LeasedArc::reference_charge`, `SharedBuffer::reference_charge`: handle size bytes **and one item** | Keep handle bytes; use zero items, including first handle. Strong references retain backing credit until actual final retirement; no raw/Weak escape. Finite byte quota still bounds aliases. |
| Admitted work; partition owner/runtime/I/O adapter | Partition quota then runtime Native/`Count::Operations`; adapter local slots and `Count::FileJobs`; preclaimed sync pool | Keep work counts independent of allocation/alias items. Reserve complete operation/terminal bundle before mutation, retain accepted work through actual helper/kernel retirement and join. |
| Open descriptors/pins; I/O adapter | `Count::CachedFiles`, `Count::FileDescriptors`, FileCore close/control credit | Bound prospective plus open pins, including verification/root/transient FDs, until actual close. Separate retained identity from pins only through KAS-38–40's rooted reopen contract. No FD cache is introduced here. |
| Retained metadata; authoritative metadata/storage owner | Producer/Coordinator/Catalog/Checkpoint pools plus applicable `Count::{Producers,Groups,Members,Offsets,TopicIdentities,LifecycleIntents,Epochs,CatalogViews,SnapshotJobs}` etc.; retained disk ledger | Count logical entities independently from handles; retain actual metadata/backing bytes and disk extents through their authoritative retirement rules. Closing a descriptor or dropping an alias cannot retire durable identity or refund occupied disk. |

### Source-derived worksheet and intended envelope

The following charges are exact **reservation formulas**, not RSS. `S(X)` and
`A(X)` mean the compiling target's `size_of::<X>()` and `align_of::<X>()`;
`w=S(usize)`. Task calculations below use the default configured
`terminal_reserve_bytes=65536`; runtime reads that configuration, so custom
profiles must substitute their actual terminal allowance. Do not assume Rust
layout across targets or `cfg(test)`.
[resources](../../src/resources.rs), [sharing](../../src/shared.rs),
[buffers](../../src/buffer.rs), [runtime](../../src/runtime.rs) and
[configuration](../../src/config.rs) are the authoritative calculations.

| Selected operation; incremental cost over its stated retained baseline | Current charge and selected change |
| --- | --- |
| New capacity-`n` OwnedBuffer; existing pool | `n+S(OwnedBuffer)` bytes / 1 item. A copy retaining old capacity `m` peaks at `m+n+2*S(OwnedBuffer)` / 2; logical length does not refund capacity. Unchanged. |
| New shared metadata `T`, `k>=1` simultaneous handles; existing pool, excluding heap owned by `T` | `C=S(Backing<T>)+2*w+A(Backing<T>)`; `R=S(LeasedArc<T>)`. Current `C+k*R` bytes / `1+k` items; selected same bytes / 1 item. Each clone adds `R` bytes, currently 1 item, selected 0. |
| Share existing OwnedBuffer into `k` handles; original allocation already charged | Add `C=S(SharedBacking)+2*w+A(SharedBacking)` plus `k*S(SharedBuffer)` bytes / `1+k` items; selected same bytes / 1 item. Original buffer charge stays live separately. |
| Dynamic Budget; existing backing quota | `S(Counter)+2*w+A(Counter)` bytes / 1 backing item. Budget/Lease clones do not reserve separate alias credit today; do not add a universal handle-accounting framework. Unchanged. |
| Partition task with operation bytes `b`, future maximum `f` | `b+f+65536` bytes / 1 item in each partition and runtime-local quota, same bytes / 1 Native item, plus `Count::Operations=1`. These are overlapping constraints on one reservation, not three physical allocations. Unchanged. |
| Complete three-stage publication preflight; root/directory/original state and adapter already retained | `prepare_program` local FileJob bytes = `S(Owner)+sum(S(PublicationPlan)+buffer_capacity+names_size)`; local slot=1, global `FileJobs=1`. Worker task Native=`48+3080+65536=68664` bytes / 1; custody task=`88+65536=65624` / 1 in retained GNU x86-64 test layout. Three candidate FileCores each preclaim FD=1, CachedFiles=1 and close task `65536+65536=131072` Native bytes / 1; shared verification FD=1. Total candidate/verification delta FD=4, CachedFiles=3, accepted task delta Operations=5. Close jobs reuse preclaimed controls, not new work admission. |

For the last row, [current preflight](../../src/io/publication/session.rs)
preaccepts six distinct helper guards, one shared maximum Open/Finish/WriteAt/Sync
allocation, path backing, candidate controls and owner aliases. Paths use
`names_size=2*temporary.len()+final.len()+3+sum(ancestor.len()+1)`.
The [same-fixture test](../../src/io/publication/session/tests.rs) uses no ancestors,
`.intent.tmp/partition.state`, `.header.tmp/segment-3`, `.final.tmp/partition.state`:
path bytes `40+34+38=112`; input capacities `6+16+5=27`. These path and buffer
credits are also present in the local Job envelope: local bytes constrain the
job's footprint; they are not another Native allocation. The shared helper
allocation is `max(S(OpenPublicationJob),S(FinishPublicationJob),WriteAt layout,
Sync layout)`, **not their sum**; actual serial physical exclusivity permits reuse.

[Retained close-terminal evidence](../evidence/kas-18/close-terminal/io-retirement.md)
reports the same test-build preflight at **67 Native items / 537664 bytes** for
one session, versus **83 / 794096** for three standalone plans. Both include two
predecessors and one prospective close observer. Savings are **16 items / 256432
bytes**. This supersedes the older 76/92-item ledger in
[the publication note](metadata-publication-session.md). Two independent copies
of this incremental session subtotal are **134 items / 1075328 bytes**, requiring
2 FileJobs, 8 prospective FDs, 6 CachedFiles and 10 task Operations. Native defaults
are 256 items / 67108864 bytes; FileJobs 16 broker / 8 per shard; CachedFiles 256;
FDs 512; Operations 256. Those comparisons do **not** prove total fit: caller disk
identities, original FDs, semantic CPU/output/task controls, engine/inventory,
runtime/root startup and helper-tail-through-join funding are excluded. No
post-policy item total is inferred without classifying every backing versus alias.

The intended default acceptance envelope is one prepared partition doing one
maximum 1 MiB native append through durable receipt and checkpoint/roll, then two
prepared partitions each doing that sequence with both complete bundles admitted
before either irreversible transition. Qualify both same-owner and split-owner
placement, and a cold ordinary append admitted while the other partition has a
held checkpoint/roll helper; FIFO physical execution may serialize. Each partition
allows 4 MiB / 32 operations; Native allocation and work counts must include all
retained baseline state and terminal work. Two sync slots are preclaimed **per
adapter** from global `Count::SyncJobs` (2*shards); live sync occupancy is adapter
`sync_active`, not a newly acquired global token per sync. Two partitions need not
mean two parallel writes. This envelope is a future admission/lifetime acceptance
gate, not an implemented concurrency or throughput promise. Retained-history FD
bounds require KAS-40, not extrapolation from this tiny fixture.

### Invariant-preserving migration and evidence boundary

[KAS-34–43](../planning.md#simplification-work-after-kas-32) own implementation:
KAS-34 changes only shared-reference items to zero, retaining byte failure/rollback
and last-holder tests; KAS-35 decides helper retirement/panic before KAS-36 migrates
fixed reconciliation custody and KAS-37 rooted publication Open. KAS-38 decides
identity/pin separation; KAS-39 demonstrates one Sealed close/reopen before KAS-40
bounds history FDs. KAS-41 simplifies scanning after Open custody; KAS-42 separates
qualification profiles after alias policy; KAS-43 requalifies integrated live roll
after its listed prerequisites. No helper migration, cache, configuration tuning,
resource replacement, benchmark or new ticket belongs to this decision.

One owner still controls mutable partition state; immutable job inputs/results
cross helper boundaries. Native batches, stable identities, authority fencing,
assigned/durable/committed frontiers and real file/directory barriers remain
unchanged; future distributed authority fits these same boundaries. Preflight
refusal must return exact inputs without mutation; after submitted I/O, dropped
interest/panic never implies cancellation or success, and unknown outcomes retain
custody until qualified retirement. No acknowledgement precedes declared commitment.

Default pool allowances total **336 MiB**, plus **48 MiB** runtime and **256 MiB**
cache headroom = **640 MiB**, leaving 128/384 MiB in the reviewed 768/1024 MiB
profiles. These are conservative planning ceilings, not mandatory preallocation,
measured minimum memory, actual free disk, or broker RSS. KAS-33 checks source,
arithmetic, local links and diff only; retained test-build evidence is not rerun.
Whole-bundle admission, physical retirement under held work/drop/panic/Closing,
quiescent lease reconciliation, history-independent FDs and the intended concurrency
envelope remain migration qualification requirements; Serving, restart recovery,
real-client compatibility and power-loss durability remain unqualified here.


## KAS-34: implement byte-only shared aliases (2026-10-05)

KAS-33 is the prerequisite. `LeasedArc::reference_charge` and
`SharedBuffer::reference_charge` now retain their exact handle bytes with zero
items, including the first handle. Their backing controls and OwnedBuffer
allocations still consume one item each. No quota, dedicated work/FD/queue count,
consumer ownership, helper custody, mutation or retirement path changes.

The same three-plan preflight classifies Native items independently of aliases:
two predecessors each retain representation/name leases (4); three candidates
retain descriptor backing, close box, close task, close-control backing and
FileCore backing (15); path backings (3). Standalone adds three helper allocations,
three tasks and nine completion backings (15), totaling **37**. The session adds
one helper allocation, two tasks, one Owner backing and the unchanged PhysicalRoot
allocation/root/native/six-helper charges (13), totaling **35**. The latter's eight
specialized representation items are deliberately outside this narrow change;
helper custody decisions/migration remain KAS-35–37. The old 83/67-item values
therefore lose 46/32 LeasedArc handle items; their GNU Linux x86-64 test-build
bytes remain **794096/537664**. This replaces the prior item comparison for this
fixture, not its historical physical-retirement evidence.

| Evidence and changed numeric expectations | Contract |
| --- | --- |
| `shared::tests`, `buffer::shared_tests` | Exact control/handle bytes, one backing item even with aliases, byte refusal, second-backing item refusal and final refund. Metadata creation failure returns its value and refunds partial control. |
| `resource_contract`, `shared_buffer_reclaim` | Shared reference items 3/2/13 become 1; clone adds handle bytes and zero items. Refusal now uses exact byte ceilings instead of alias items; conversion still returns exact payload and refunds partial control. Existing remote-holder, concurrent final-drop and reclaim checks remain. Duplicate Budget preflight still refuses even with zero-item requests. |
| `preflight_pressure_returns_exact_buffers_and_predecessor` | Partial-plan headroom 45→20 items: initial worker/custody/helper/PhysicalRoot=12, first path/candidate=6, next path/descriptor backing=2. Refuses the second close box, returns exact buffer pointers/predecessor and refunds the full partial plan. 45 now admits the complete plan; retaining it would erase this refusal test. |
| `concrete_preflight_ledger_compares_same_three_physical_plans` | Source-classified 37/35 items and unchanged bytes, exact preflight refund. Ledger/pressure fixtures first await the existing helper outstanding=0 boundary using CapacityWaiter with a 10s timeout; a reply alone may precede RootChildJob input retirement. This preserves exact baselines without sleeps or accounting tolerances. |
| `two_partition_preflights_keep_work_counts_independent_and_refund_exactly` | Two same-owner partition directories simultaneously hold complete preflight bundles before either mutation: **70 items/1075328 bytes** plus retained baseline. Dedicated deltas remain FileJobs=2, FDs=8, CachedFiles=6, Operations=10; exact pool/count refund and unchanged files after dropping permits. |

Validation: all Rust commands used `scripts/dev-build` in the foreground.
Focused `resource_contract`/`shared_buffer_reclaim`/`dynamic_budget_contract`
passed 20/4/3 tests; library filters `shared::tests`, `buffer::shared_tests`,
`config::tests` and `io::publication::session::` passed 3/2/11/23 tests (66 total),
all exit 0. The final publication run includes held work, dropped interest,
helper/worker panic, Closing, pressure rollback and both numeric ledgers above.
`cargo check --locked --all-targets`, `scripts/preflight-clippy.sh` and scoped
`rustfmt --check --edition 2024` on all five changed Rust files passed (exit 0).
Global `cargo fmt --all -- --check` exits 1 solely because pre-existing empty
`src/io/reconciliation/tests.rs` requires a newline; HEAD and final worktree are
both zero bytes. That unrelated file remains unchanged. Staged diff checks pass.
The initial publication run exposed obsolete 45-item pressure headroom; a later
run exposed startup helper retirement crossing the baseline. The mapped partial
budget and observable retirement boundary above resolve these test findings;
final publication checks pass without weakened expectations.
The bounded two-partition fixture is preflight admission only; it does not qualify the maximum 1 MiB append/roll
sequence, split-owner placement, held-helper execution or startup/recovery
concurrency envelope. No backend matrix, recovery activation, Kafka serving,
real-client compatibility, performance, RSS or power-loss claim belongs to KAS-34.
