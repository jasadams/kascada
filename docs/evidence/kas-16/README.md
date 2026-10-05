# KAS-16 ordered append qualification

Status: qualified, 2026-10-04. Implementation, scoped independent reviews and
final frozen whole-tree constrained qualification passed. This directory is evidence for
an owner-local partition engine below Serving. It is not Kafka protocol,
Arcstream, recovery, replication, tiering or power-loss acceptance.

The actor consumes the canonical prepared partition, gates native admission on
an actually synchronized EpochStart, and owns one flight plus one collecting
group. Original none/LZ4 record bytes survive assigned headers. Actual same-file
fdatasync precedes typed effect application, D/C and eligible receipts. Pending
retries attach to the original group; detached interest drains accepted work.
Readback captures committed L/C and returns one complete native batch through the
same canonical descriptor, validating its committed header and full native body.

Collection uses oldest-batch +1ms, 256KiB native bytes and at most32 data/command
frames, including complete Native/Activity pairs. These are collection limits,
not a latency/throughput claim. Whole physical IO jobs currently serialize fairly
on a shard FIFO (peak1); two reusable sync credits are precharged, with one loan
per active partition job. The actor has a fixed32-entry mailbox; committed history
has fixed128-group backing and refuses further admission at capacity until later
maintenance. Production producer/epoch authority issuance remains an L3 gate.

Scoped evidence includes actual Java and librdkafka source vectors, pinned Java
decoding plus an independent full-journal oracle, actual committed EOF/header/body
damage, deadline/config/authority refusal with original source ownership, held
sync/pending retry/interest loss, two-partition FIFO scheduling, actual Closing
under full Native/FileJobs pressure, post-sync authority loss and actor unwind
fencing. Every successful ordinary fixture reconciles all memory/count credits
after actual joins; physical obligations are not refunded by unwitnessed cleanup.

Six real SIGKILL scenarios per backend distinguish pre-sync Pending from
published commitment and detached interest followed by flush. Readable pre-sync
images survive in kernel cache; this does not prove a stable-storage receipt or
power-loss survival. Checkpoint publication follows in KAS-17; full engine reopen/replay belongs to KAS-19.
Real ENOSPC is an opt-in bounded tmpfs fixture; ordinary missing-environment runs
explicitly do not execute it. Required isolated execution is part of the final
matrix, not replaced by an injected errno.

Review records: [actor](actor-review.md), [core](append-core-independent-review.md),
[readback](readback-resource-review.md), [task retirement](task-retirement-review.md),
[intent namespace](qualification-intent-names-review.md),
[CPU](cpu-preaccepted-review.md), [IO](io-review.md),
[damage](readback-damage-qualification.md), and
[process crashes](append-crash/process-crash.md).

[Final qualification](qualification/README.md) passed GNU serial suites with354
checks per backend, an offline static MUSL build with25 manifest-owned artifacts,
and four complete static suites with349 checks each under CPU1 and768/1024MiB
limits. Four separate real ENOSPC runs used isolated2MiB tmpfs mounts. Pinned Java
and independent journal oracles passed all exported crash and librdkafka images.
All275 source/tool/fixture hashes and25 artifact hashes remained unchanged across
the run; all eight owned containers were removed and no OOM kills occurred.
Earlier incomplete/discovery runs remain labelled and retained.
