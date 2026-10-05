# KAS-14: storage ownership and admission

The shard owner exclusively mutates partition admission and projected/committed
state. Immutable root pins and validation scopes may cross the bounded CPU worker
boundary; mutable partition state does not migrate. Local ownership is separate
from future authority-assigned distributed leadership. This slice stays
Nonserving; durable preparation, append, visibility and recovery remain later L2
slices. No Kafka response or engine commit receipt is fabricated.

## Root lifetime

One exclusive root registration per runtime opens an existing Linux directory
through the bounded filesystem helper, rejecting symlinks. It takes nonblocking
exclusive flock on the directory inode. This avoids a replaceable lock-file inode
and an extra artifact that could confuse L3 empty-root checks. It is advisory local
exclusion, not distributed fencing or protection for a copied root.

Acquisition precharges path, control/reference metadata, both descriptors and
tracked lifetime/close tasks. A true F_DUPFD_CLOEXEC descriptor shares the flock
open-file description. The supervisor owns that duplicate without retaining an
OwnerToken or RootControl, avoiding a runtime-reference cycle. The fixed inline
registration lives in the existing startup representation; it is not a newly
leased heap registry. The root descriptor exposed internally is the supervised
duplicate, stable through actual owner/helper/CPU joins. No explicit LOCK_UN is
issued: closing all duplicates releases the lock.

Tracked owner lifetime retains its directory handle until the last public or
accepted-work pin retires; close then uses the existing supervised close path.
Child handle close retains its own root pin through physical close. Acquisition
installs the supervisor guard before publishing a root result, including when
reply interest has gone. Timed-out draining retains supervision and the lock;
only actual joins permit release. Root-relative single-component opens validate
pathname inode identity and use the pinned directory FD, reject symlinks/special
files, and never fall back to a reconstructed absolute child path.

## Partition binding and exact source

An exclusive StorageClaim reuses the existing routing quota and physical
partition count; there is no second inventory. Counted immutable scope backing
retains that claim and a root pin until every accepted proof retires. Routing
fences and owner drop close further admission. AuthorityInput binds the expected
root inode, complete storage identity, assignment/configuration/epoch, revision,
broker incarnation and lifecycle operation. It is a trusted supplied view, not a
catalog transaction proof. L3 supplies production authority; KAS-15 needs an exact
durably recorded creation grant before any generation-named file exists.

Before CPU handoff, owner admission reserves partition-local bytes/items and
global Native/Operations capacity for source length, proof metadata and terminal
reserve. This occupancy transfers with the exact-source proof and assignment;
CPU-job execution credits retire separately. The effective topic limits are
captured at validation and remain within the broker limits.

ValidatedNative is opaque and noncopyable: it owns the immutable input/range,
summary, mode, limits, owner and scope. Assignment consumes this proof, rather than
accepting a caller-supplied summary plus another buffer. It checks owner/runtime,
partition scope and the assigned epoch. Stored-mode capabilities cannot authorize
producer assignment. The owner rejects unknown producer IDs and wrong bindings.
Assignment preserves record bytes, produces only a speculative header and does
not establish durability or advance a committed frontier. The public diagnostic
CPU operations supply no owner scope and cannot qualify an owner append.

## Deterministic reducers and resource bounds

Producer reducers use fixed five-range retry history and modular 31-bit sequences.
Known higher epochs require sequence zero; genuinely absent/expired partition
state may initialize nonnegative nonzero sequences under the reviewed contract.
This primitive does not authorize unknown producer identities. Typed activity and
expiry effects distinguish speculative FIFO state from committed application.
Opaque pending effects retain entry and operation credits even if reply interest
or the caller's entry handle disappears. Commit application must follow an actual
seal synchronization in the later writer. Abort fences the entry Offline rather
than guessing which uncertain effects persisted.

Epoch projection borrows caller-precharged fixed backing and its lease exclusively.
Initialization, edits and retirement take bounded steps of at most 128 cells.
Interrupted edits fence mutation. Pruning checks the committed frontier and keeps
the necessary L anchor; repeated empty epoch starts collapse without inventing
records. There is no heap map, global partition mutex or callback interpreter.

All dynamic representations use actual sizeof charges, including CPU Job,
completion, AssignedNative, owner/backing and reducer/effect controls/references.
CountProducers and epoch counts are independent logical ceilings: combined pool
byte/item pressure may refuse earlier. Complete population/group/writer staging,
publication and disk reserves must be reconfirmed before later writer activation;
passing isolated reducer tests does not establish those envelopes.

Independent tests and constrained runtime evidence are recorded in
[the KAS-14 evidence](../evidence/kas-14/README.md). The larger publication design
is [specified separately](storage-publication.md); no alternate temporary catalog
or append engine is introduced to bypass those prerequisites.
