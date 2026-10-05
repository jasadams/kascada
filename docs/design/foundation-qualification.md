# KAS-11: integrated foundation qualification

F5 qualifies the implemented F1–F4 execution boundaries. It does not implement
Kafka handlers, an append engine, catalog activation or producer durability.
The partition owner alone runs isolated scratch-file operations; the ingress
fixture routes immutable frames and observes ordered replies. No protocol
handler writes files. The earlier runtime probe remains a separate diagnostic.

## Invariants and observation

All admission still uses the authoritative local/global budgets. Fixed-size
atomic observations expose resource use, peaks and refusals without retaining
request histories or introducing another admission decision. Byte/item snapshots
are individually sampled, not an atomic transaction or proof of allocator RSS.
Queue/helper observations describe their actual execution boundary; admitted
file jobs and physically queued helper jobs are different quantities.

Runtime liveness, admission availability and later partition Serving are distinct.
Starting, failed, closing, draining and joined states must not report available.
Ready can report runtime admission available; it cannot report broker readiness.
A deadline does not release accepted jobs or imply cancellation. Shutdown remains
owned until tasks, descriptors and helpers actually retire.

## Qualification plan

Run the same frozen static Linux MUSL artifact in four isolated containers:
native and polling drivers, each at one CPU and 768 MiB or 1 GiB. Both owners
must report the requested actual driver and keep their thread identity. Verify
cgroup CPU/memory limits rather than relying on command-line arguments.

After fixture readiness, observe at least 30 seconds of idle behavior with parked
owners. Require mean process CPU at most 2% of one core and sampled RSS at most
256 MiB. Observe at least ten minutes of load across three bounded cycles, then
exercise independent pressure cases through raw TCP, owner
mailboxes, partition admission, real file operations, CPU work and reply ordering.
Record loaded RSS (gate 512 MiB), cgroup memory/cache, throttling, FD/thread/helper
maxima and cycle growth. Measure warm-up separately from retained growth; no OOM
or steadily accumulating leases is acceptable. Pressure must produce explicit
refusal or bounded waiting rather than expanding queues.

The four containers may run concurrently with independent CPU/memory cgroups.
Report host contention and embedded client/collector accounting; these runs are
resource/correctness qualification, not comparative throughput measurements.
Finite RSS series require independent plateau assessment. Do not turn an
invented growth allowance or a passing internal counter into a leak-free claim.

Use independent contract checks for partial frames, slow readers, cancellation,
I/O errors, worker failure and shutdown, alongside the integrated workload.
External scratch-file/readback and reply oracles must verify observable results;
an internal completed counter alone is insufficient. Final endpoint, registry,
receipt and worker retirement must reconcile every count/byte pool.

The fixture is a bounded test workload, not a supported broker protocol or a
throughput benchmark. Artificial delay and injected error cases stay labelled;
they do not prove physical disk-stall recovery or power-loss durability.

## Evidence and review

Retain phase markers, resource samples, failures, commands, frozen source and
artifact hashes, actual-driver assertions and exact-owned cleanup/absence.
The container parent sampler is outside the measured Rust process; its cgroup
charges are still included in total container memory and CPU observations.
Independent architecture/failure review must resolve applicable findings before
completion. Passing isolated contracts alone cannot substitute for the four
integrated runs or their idle/resource gates.
