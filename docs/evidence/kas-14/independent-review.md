# KAS-14 independent architecture and failure review

Reviewed the project goals, architecture, MVP constraints, L2 implementation plan,
storage ownership design and KAS-14 evidence. Inspected root/owner/reducer,
routing claims, CPU capabilities and the I/O/runtime lifetime changes, together
with the root, owner, reducer and CPU contract tests. No implementation blocker
remains within this inactive ownership/reducer scope.

The root uses a real F_DUPFD_CLOEXEC duplicate of the locked directory's open-file
description. Installation precedes result publication, including abandoned caller
interest. The supervisor guard retains no OwnerToken or RootControl, avoiding a
runtime ownership cycle. Tracked root and child close pins retain the descriptor;
Foundation retires the supervisor duplicate after actual owner/helper and CPU
joins. Tests check actual lock exclusion after public pins retire, cancelled
accepted acquisition/open, delayed helper completion and timed-out drain. Child
opens remain anchored to the pinned inode and reject changed paths and symlinks.

Native capabilities retain the exact immutable source allocation and range.
Assignment consumes that capability, checks its original owner/runtime and mode,
and checks scoped epoch authority. Partition admission transfers with the proof;
finished CPU execution slots retire separately. Owner checks reject foreign scope,
stale binding and unknown producer identities. Diagnostic CPU capabilities cannot
qualify owner append because they carry no owner scope. Header assignment is
speculative and emits no commit receipt.

Producer effects preserve FIFO instance/generation/ordinal checks and retain entry
and operation credit after handle retirement. Abort fences further mutation
Offline. Fixed retry history and paired activity/expiry transitions are bounded.
Epoch projections borrow their backing lease exclusively, reject pruning behind
the latest committed epoch start, retain the L anchor and fence interrupted edits.
Actual logical count limits remain distinct from earlier pool pressure.

The review identified two missing direct negative tests in the original evidence:
the existing foreign callback test used a digest completion rather than a native
capability, and wrong-authority coverage changed partition identity rather than
the physical root witness. Added independent tests in
`tests/storage_identity_boundary.rs`: cross-owner and fresh-runtime producer-proof
assignment refuse and return the identical source pointer/bytes; real different
root inode authority refuses binding and releases the routing claim. Both root
directories remain alive to prevent inode reuse. All memory pools and counts
reconcile after actual joins. These three tests pass on GNU; strict all-target
Clippy also passes. Frozen test SHA-256:
`190860a32542489617f62cdfce6e7282f4e475329baf0b92806eb9080ef60323`.

Independently checked all 208 recursive before/after source and fixture hashes in
the original verification manifest against the reviewed files; all matched.
Inspected the four recorded native/polling and 768/1024 MiB matrix results; those
runs are evidence for the original frozen sources, not the newly added test
artifact. The coordinator must capture the additional test's constrained matrix
evidence before ticket closure. No implementation source changed for these review
findings. Updated the L2 plan's obsolete lock-file wording to the documented
directory-inode lock with no artifact.

This signoff covers exclusive local lifetime, inactive authority binding,
source-bound speculative assignment and deterministic reducer primitives. It does
not qualify durable preparation, append, checkpoints, roll, recovery, production
catalog authority, Kafka acknowledgement, producer allocation/idempotence,
Arcstream replacement, distribution or physical power-loss durability. Those
activation gates remain explicit in later tickets.
