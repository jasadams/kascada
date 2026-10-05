# KAS-14: root ownership and source-bound admission

This slice implements inactive partition ownership and reducers beneath Serving.
It adds no durable append, checkpoint publication, producer allocator, Kafka ACK
or Arcstream replacement. [Ownership design](../../design/storage-ownership.md)
describes the lifecycle, authority seam and actual allocation rules.

An immutable counted root lease shares the pinned Linux directory inode across
owners. A true duplicated flock descriptor remains supervisor-owned until actual
owner/helper/CPU joins. Root-relative child opens reject symlinks and path inode
replacement. Cancellation and timed-out draining retain accepted work and locks.
One registered root per runtime is supported; local advisory exclusion does not
provide distributed fencing or protect separately copied directories.

An exclusive storage claim reuses the existing routing partition inventory.
Native validation returns an opaque capability retaining the exact immutable
source, range, owner, effective limits and partition admission. Assignment
consumes that proof; retained proofs release finished CPU job slots while keeping
partition pending bytes/counts. Owner admission rejects foreign bindings and
unknown producer IDs. Header assignment is speculative and emits no commit receipt.
Stored-mode proofs cannot authorize producer assignment.

Pure owner-local producer reducers distinguish speculative FIFO effects from
committed state, five modular retry ranges, paired durable activity and expiry.
Epoch projections edit caller-precharged backing in bounded steps. Seed authority
is labelled test input. Abort or interrupted projection changes fence further
mutation; canonical recovery is required before reuse. Resource ceilings can
refuse before maximum logical populations when actual metadata consumes pool
items. Complete writer/group envelopes remain a KAS-16 activation requirement.

## Verification

GNU `cargo test --offline`, format checks and strict all-target Clippy pass.
The static MUSL build contains 21 artifacts and passes 182 checks per run:

| Driver | Memory | CPU quota | Evidence |
| --- | --- | --- | --- |
| Native io_uring | 768 MiB | One CPU | [result](native-768/verification.json) |
| Polling | 768 MiB | One CPU | [result](polling-768/verification.json) |
| Native io_uring | 1024 MiB | One CPU | [result](native-1024/verification.json) |
| Polling | 1024 MiB | One CPU | [result](polling-1024/verification.json) |

[Verification](verification.json) records recursive source/fixture hashes before
and after all runs, unchanged artifact hashes, actual cgroup readbacks, container
exit/cleanup and build artifacts. The reused harness's internal scope label says
F5 regressions; this manifest identifies the KAS-14 additions and includes nested
storage source files omitted by that harness's own shallow source manifest.
Two compile-fail doctests pass on GNU, including proof-source substitution.
The root, owner and reducer checks reconcile all memory pools/counts after actual
joins. Deliberately delayed completions are lifecycle checks, not physical device
stalls or power-loss qualification. Reference vectors are real client encodings;
these engine/CPU tests do not prove broker client compatibility.

Reproduce the build with `cargo test --offline --target
x86_64-unknown-linux-musl --no-run --message-format=json`. Each matrix command is
recorded in its result; artifact paths correspond to that captured build.
[Independent review](independent-review.md) found no remaining implementation
blockers. Three additional direct tests cover foreign owner/runtime native proofs
and foreign root authority. Their [delta verification](identity-verification.json)
records all four constrained runs passing, with unchanged source/artifact hashes.
The original full matrix plus this delta covers 185 static checks per setting;
GNU additionally passes two compile-fail doctests. KAS-15 encoder drafts are
unintegrated and are outside this KAS-14 completion claim.
