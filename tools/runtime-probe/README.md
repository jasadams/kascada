# KAS-3 runtime/I/O experiment

Isolated finite diagnostic, **not a broker or Kafka implementation**. No crate in
Kascada imports this standalone workspace. It compares Compio 0.19.2 and Tokio
1.53.2 using the same admission, routing, partition ownership and verification.
Versions and transitive dependencies are pinned in Cargo.lock.

```sh
cargo test --locked --manifest-path tools/runtime-probe/Cargo.toml
cargo build --release --locked --target x86_64-unknown-linux-musl \
  --manifest-path tools/runtime-probe/Cargo.toml
PROBE=tools/runtime-probe/target/x86_64-unknown-linux-musl/release/kascada-runtime-probe
"$PROBE" --backend tokio --scenario all --data-dir /tmp/new-tokio-data --output /tmp/tokio.json
"$PROBE" --backend compio --driver io-uring --scenario all --data-dir /tmp/new-uring-data --output /tmp/uring.json
"$PROBE" --backend compio --driver poll --scenario all --data-dir /tmp/new-poll-data --output /tmp/poll.json
"$PROBE" --backend tokio --scenario idle --duration-seconds 30 --data-dir /tmp/new-idle-data
"$PROBE" --backend tokio --scenario light --duration-seconds 30 --records 300 --data-dir /tmp/new-light-data
```

Each data directory must be new. Output contains bounded metadata and checksums,
not payloads. The experiment intentionally leaves its small files for independent
verification; the orchestrator owns deletion and container resource limits.
Exit 0 requires every reported check; exit 2 means a completed failed check;
other nonzero exit means setup, I/O or execution failed. Stderr retains errors.
Use an external finite wall deadline: killing a genuinely stuck syscall is a
failed fixture, never evidence of graceful shutdown.

## Ownership and acknowledgement boundary

Two dedicated shard threads own four partitions (partition modulo two). Each
partition has a fixed serial task with `Rc<RefCell<Partition>>` state, including
its stable thread ID and appended tail. Partition state cannot cross threads.
TCP ingress on shard zero transfers owned opaque frames through bounded channels.
The listener admits only the declared finite client connections; task creation
is bounded by `--max-connections` plus fixed owner/timer tasks.

Before allocating a body, ingress validates the length header, stages ten bytes
of bounded routing metadata, acquires a partition count credit (maximum three),
then global count and byte credits. Each body reserves `2*length+64`: body,
readback scratch and bounded header/reply slack. Temporary body assembly fits
that bound. Credits travel through route queues, file operations and socket
response completion. Fixed trace/client statistics are separately bounded by
10,000 records. Socket buffers and runtime allocations are outside the application
byte pool; connection limits and the container memory budget remain necessary.

The file path has one authority: partition owner assigns the offset, writes the
whole frame, calls `sync_all`, reads it back, then returns status/sequence/offset.
A fresh verifier outside the shard executors regenerates every payload, checks
whole files, offsets, duplicate sequences and SHA-256. TCP response offsets are
reconciled against the independently verified log. This is not a recovery format,
Kafka batch protocol, group commit, crash test or power-loss guarantee.

Tokio runs a current-thread runtime plus LocalSet per shard. One persistent file
worker per shard receives a channel of capacity two; immutable jobs/buffers and
credit clones cross the boundary, partition state does not. It never uses
`tokio::fs` or an unbounded `spawn_blocking` pool. A stuck physical operation can
stall that shard's worker; the experiment does not pretend it can safely abort it.

Compio reports the actual driver on **both** initialized shards; it forces the
requested driver rather than silently falling back. Poll uses a helper pool;
its explicit limit is one thread per runtime. Native io_uring can also need that
bounded pool for unsupported metadata operations. Submitted work remains bounded
by fixed tasks/credits, despite library-internal queues. SHA-256 is outside the
executors; native readback comparison yields after each at-most-64-KiB chunk.
The futures containing kernel-owned buffers are retained until completion.

This probe is Linux-only. Both Compio `io-uring` and `polling` features are
explicitly enabled to compile its Linux fusion driver. Upstream ignores
`driver_type` when fusion is absent; an earlier build requested Poll while actually
running IoUring. Those results are diagnostic only. Each shard now rejects any
actual/requested driver mismatch before traffic, preventing false fallback claims.

## Scenarios and limits

`all` runs normal traffic, count saturation, byte saturation, oversized header,
same-owner fairness, slow completion observation, real EBADF, disconnect and
shutdown pressure. Idle and light are separate timed phases. Light evenly paces
four closed-loop clients across the requested duration; it is not open-loop
saturation. A 10-ms heartbeat per shard records maximum timer delay and tick
counts; service gaps and cold completion time are bounded diagnostic metrics.

Fairness holds hot-partition completion replies after real I/O while a cold
partition on the **same owner** progresses. Its cold completion and timer metrics
can include host scheduling noise and intentional gates. Count/byte cases require
an observed blocked admission waiter, not merely reaching a numeric peak.

Slow/disconnect/shutdown retain an actual I/O future after its first poll returns
Pending. A bounded Tokio submission handshake first transfers the immutable job
and credit to its persistent worker, polls its result future while the worker
waits, then authorizes real file I/O before awaiting the observation gate. This
removes a race where fast physical completion could precede the first poll. The native operation or file helper can physically finish while its
completion is held; this establishes safe delayed observation/drain, **not a
forced hung kernel syscall or cancellation**. Disconnect performs a real TCP RST
while that future is retained; unacknowledged data can remain stored. Shutdown
explicitly stops admission/acceptance under pressure, uses client half-close,
releases gates and joins all owned operations and helper threads. It is an internal
cooperative stop test, not a SIGTERM signal test. Failure exits also stop empty
accept, close routing/gates and join owned tasks; admitted I/O is never aborted.

EBADF is a real write to a read-only partition descriptor. It returns an error
response and no successful acknowledgement for that write; another owner still
writes successfully. Replies are only 17 bytes: these tests do **not** establish
backpressure with a persistently nonreading consumer or large Fetch responses.

Default bounds: global eight requests/1 MiB, maximum frame 256 KiB, sixteen
connections, three requests per partition, and 128 normal/light records. CLI
rejects impossible single-frame admission, unreachable saturation settings and
normal/light payload totals above 64 MiB per phase. Counts cap at 10,000,
connections at 32 and timed phases at 120 seconds. Optional `--affinity CPU,CPU`
requires distinct CPU IDs in the process's allowed mask; affinity is not CPU-quota
isolation. No throughput measured here is Kafka/Arcstream throughput.

Primary API references: [Compio runtime](https://docs.rs/compio/0.19.2/compio/runtime/struct.Runtime.html),
[owned file operations](https://docs.rs/compio/0.19.2/compio/fs/struct.File.html),
[driver/pool configuration](https://docs.rs/compio-driver/0.12.5/compio_driver/struct.ProactorBuilder.html),
and [Tokio LocalSet](https://docs.rs/tokio/1.53.2/tokio/task/struct.LocalSet.html).
