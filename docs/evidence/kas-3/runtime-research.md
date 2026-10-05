# KAS-3 runtime source comparison

Research date: 2026-10-03. This is source/documentation evidence, not measured
performance, a soundness audit, or a selected broker runtime. Kascada's goals,
architecture and MVP require shard-local partition ownership, bounded admission,
stable-storage acknowledgement and explicit cleanup of abandoned requests.

## Candidates and versions

Versions were checked against the primary crates.io API:
[Glommio](https://crates.io/api/v1/crates/glommio),
[Monoio](https://crates.io/api/v1/crates/monoio),
[Compio](https://crates.io/api/v1/crates/compio), and
[Tokio](https://crates.io/api/v1/crates/tokio).

| Candidate | Published stable version | Platform/toolchain scope | Qualification concern |
| --- | --- | --- | --- |
| Compio | 0.19.2, 2026-08-18 | Completion I/O with Linux io_uring, polling fallback and Windows IOCP; current project makes no MSRV guarantee before 1.0 | Operation-specific kernel support, fallback blocking work, cancellation accounting and evolving APIs |
| Tokio | 1.53.2, 2026-10-03 | Rust 1.71; one current-thread runtime plus LocalSet per shard | Filesystem work uses helper threads; explicit admission must bound queued jobs and bytes |
| Glommio | 0.9.0, 2024-03-25 | Linux 5.8+; README requires at least 512 KiB memlock per executor | Direct-I/O alignment, deployment requirements and older published release |
| Monoio | 0.2.4, 2024-08-20 | Versioned README specifies Rust 1.75 and Linux 5.6+ for io_uring; legacy epoll/kqueue available | Cancellation/result recovery and adaptation to its owned-buffer I/O interfaces |

Do not conflate published and development versions. Glommio 0.9.0 crate metadata
declares Rust 1.65, while its current README/source says 1.70. Compio development
HEAD was 0.20.0-beta.1 at inspection; the comparison version is 0.19.2, tag commit
`1ff9aedeaf` (abbreviated). Monoio tag `0.2.4` resolves to `f7827ddd54`
(abbreviated). Published release age alone does not establish project inactivity.

Primary platform sources: [Glommio README](https://github.com/DataDog/glommio),
[Monoio 0.2.4 README](https://github.com/monoio-rs/monoio/blob/0.2.4/README.md),
[Compio project](https://github.com/compio-rs/compio).

## Ownership, durability and cancellation

All four can express local shard tasks; none supplies the broker's commit,
recovery, request accounting or byte limits automatically. Tokio LocalSet runs
local tasks on their owning thread. Disk-offload workers must receive owned jobs
and return completion messages, never mutate shard-owned partition state.
[LocalSet documentation](https://docs.rs/tokio/1.53.2/tokio/task/struct.LocalSet.html).

Compio and Monoio pass owned buffers into completion operations and return buffers
with operation results. This addresses buffer lifetime, not operation rollback.
Compio's submitted future attempts cancellation on drop, but its driver explicitly
says the underlying operation can continue. Monoio documents that dropping a
timed-out read can lose the result of bytes already consumed; its explicit cancel
API allows the caller to await the original future and recover result and buffer.
Broker leases must therefore remain charged until actual I/O completion or
confirmed cancellation, even after the client waiter disappears.
[Compio submitted future](https://github.com/compio-rs/compio/blob/v0.19.2/compio-runtime/src/future/future.rs),
[Compio driver cancellation](https://github.com/compio-rs/compio/blob/v0.19.2/compio-driver/src/lib.rs#L197),
[Monoio cancellation design](https://github.com/monoio-rs/monoio/blob/0.2.4/docs/en/io-cancel.md).

Compio and Monoio provide positional file writes and `sync_all`/`sync_data`.
Glommio DmaFile uses aligned owned DMA buffers and direct I/O, but drive caches
still require `fdatasync`. A successful write completion alone is not the durable
acknowledgement boundary. Segment publication and directory sync remain broker
responsibilities.
[Compio File](https://github.com/compio-rs/compio/blob/v0.19.2/compio-fs/src/file.rs#L171),
[Monoio File](https://docs.rs/monoio/0.2.4/monoio/fs/struct.File.html),
[Glommio DmaFile](https://docs.rs/glommio/0.9.0/glommio/io/struct.DmaFile.html).

Tokio filesystem APIs currently use `spawn_blocking`. Started blocking jobs cannot
be aborted; shutdown timeout only stops waiting. Acquire count/byte admission
before submission and move its lease into the job through completion. Merely
limiting worker threads does not bound the pending queue. Group append and sync
can be performed in one admitted job. Keep write completion, buffered flush and
stable-storage sync distinct.
[Tokio filesystem](https://docs.rs/tokio/1.53.2/tokio/fs/index.html),
[blocking task cancellation/shutdown](https://docs.rs/tokio/1.53.2/tokio/task/fn.spawn_blocking.html).

## Scheduling, helper pools and deployment

Glommio exposes task queues with shares and latency hints; its preemption checks
remain cooperative. Its published builder documents 10 MiB registered I/O memory,
ring depth 128, a 100 ms default preemption-check timer and a blocking helper pool.
Do not describe it as having no helper threads for every operation.
[Glommio builder](https://docs.rs/glommio/0.9.0/glommio/struct.LocalExecutorBuilder.html),
[shares](https://docs.rs/glommio/0.9.0/glommio/enum.Shares.html).

Compio 0.19.2 defaults to checking external events every 61 scheduler ticks. Its
driver defaults to a blocking-thread limit of 256; the source warns that operations
other than network receive/send/connect/accept may need that pool. Disabling the
pool is not a general guarantee that filesystem operations remain nonblocking.
Required opcode probing can select enabled polling fallback or return Unsupported.
Fallback driver and helper-pool behavior must be reported in results.
[Compio runtime](https://github.com/compio-rs/compio/blob/v0.19.2/compio-runtime/src/lib.rs#L452),
[Compio helper-pool settings](https://github.com/compio-rs/compio/blob/v0.19.2/compio-driver/src/lib.rs#L626),
[opcode probing](https://github.com/compio-rs/compio/blob/v0.19.2/compio-driver/src/lib.rs#L766).

Tokio's fairness guarantee assumes bounded task count and bounded duration of
each poll; it does not promise equal scheduling or ordering. Local ownership alone
does not prevent one long CPU poll from stalling its shard. No candidate's source
establishes Kascada's idle CPU, memory or acknowledgement budgets under cgroup
quota throttling: those require measurement.
[Tokio scheduling guarantees](https://docs.rs/tokio/1.53.2/tokio/runtime/index.html).

Docker's documented default seccomp policy blocks io_uring syscalls. Inspect and
test the effective Podman policy separately; kernel version alone is insufficient.
Do not claim a single general Compio minimum kernel for every operation or flag.
[Docker seccomp policy](https://docs.docker.com/engine/security/seccomp).

## Iggy reference scope

Local `/home/jason/repos/iggy` HEAD inspected:
`2d7fddba5552640518aa7f1372f69af9c77e436a`. This is checkout evidence, not proof
of behavior in a published Iggy release or a production deployment.

`Cargo.toml:80,129` declares Rust 1.95 and Compio 0.19.2. Its server bootstrap
creates a runtime per shard thread. `core/server_common/src/executor.rs:20-95`
uses ring capacity 4096, event interval 128, COOP_TASKRUN/TASKRUN_FLAG and a zero
blocking-pool limit on Linux. The source notes test rings reduced to 256 for
memlock budgets and inline fallocate in the storage path. The two taskrun flags
require Linux 5.19+, which is an Iggy configuration requirement rather than a
general Compio minimum. Do not copy the zero-pool/inline syscall policy without
independent qualification.
[Iggy dependency source at inspected revision](https://github.com/apache/iggy/blob/2d7fddba5552640518aa7f1372f69af9c77e436a/Cargo.toml),
[executor source at inspected revision](https://github.com/apache/iggy/blob/2d7fddba5552640518aa7f1372f69af9c77e436a/core/server_common/src/executor.rs),
[Compio flags requirements](https://github.com/compio-rs/compio/blob/v0.19.2/compio-driver/src/lib.rs#L714).

## Suggested evaluation order

Compare Compio 0.19.2 with Tokio current-thread + LocalSet + bounded disk offload
using the same two-shard ownership and append/sync/TCP workload. Glommio is a useful
third candidate if task-queue shares are a material requirement; Monoio remains an
alternative. Evaluate idle parking, CPU quota throttling, unrelated-partition
progress during slow sync, cancellation with I/O outstanding, overload admission
and drain. Do not select or rank speed before matched, verified measurements.
