# KAS-15: durable storage publication

This is the L2.2 implementation contract, below Serving. [KAS-15](https://trakkt.app/teams/kas/issues/KAS-15) follows KAS-14 and prepares empty identity-bound storage; it does not enable append, catalog allocation, Kafka APIs or Arcstream cutover. The [L2 plan](l2-implementation-plan.md), [log contract](log-durability.md) and [ownership contract](ownership-metadata.md) remain authoritative. This document describes required additions, not implemented capabilities or measured durability.

## Root-bound filesystem operations

KAS-14 supplies an existing-directory inode lock and immutable root pins. Its supervisor retains a true duplicate of the locked open-file-description through actual owner/helper and CPU joins. Owner-local descriptors close through tracked helpers; cancellation and drain timeout cannot release the supervisor lock. No explicit `LOCK_UN` is permitted. This local advisory lock does not fence another copied directory or stop an external process renaming a pathname.

Storage publication needs opaque root-bound directory handles, retaining RootLease through descriptor close. Obtain the root directory handle by a charged helper duplicate; traverse/create only validated single components beneath pinned directory descriptors. Reject symlinks, wrong file kinds and root pathname replacement; never fall back to pathname access. Current plain `open_directory(path)` is not this capability. Directory handles carry a same-root witness; cross-root publication is rejected.

Add typed bounded operations for directory creation/open, exclusive temporary creation (`O_CREAT|O_EXCL`, no truncation), file and directory synchronization, descriptor-relative rename and confirmed orphan unlink. Immutable generation names require no-replace rename; replacement of `partition.state` is a distinct deliberate operation. An existing final name is not success: reconcile its exact identity, generation and validated canonical bytes under the recorded intent. Every syscall uses the existing owned I/O/helper mechanism, with no synchronous owner I/O, naked descriptor escape or alternative append path.

Existing file synchronization and descriptor-relative rename can contribute internally. Their independently admitting public calls cannot alone form a publication transaction: fresh admission after an irreversible write may fail without the reserved terminal/recovery capacity.

## Linear publication permit and physical lifetime

Before the first mkdir, file creation or write, acquire a non-cloneable publication plan under the actual owner/configuration and authority binding. Reserve the maximum simultaneous requirements, not the sum of sequential syscall stages: owner operation and local/global file/sync quotas; fixed stage/completion metadata; all descriptor, close-task and helper-waiter obligations; encoded buffers, names and immutable identity references; owner publication/receipt capacity; physical bytes/objects and required emergency recovery headroom. A serial operation may reuse its preaccepted stage capacity; it must not obtain new ordinary admission after its irreversible boundary or multiply quotas. Check every size and complete-plan impossibility before allocation/handoff.

The tracked plan retains accepted work independently of its waiter. Stage execution may continue under Closing using existing accepted permits; stale runtime/owner/authority cannot publish state. Close obligations must already exist for every potentially opened descriptor. Releasing caller interest does not cancel writes, change known outcomes or refund still-live allocations/files.

Disk credits follow physical objects. Renaming a temporary does not remove its bytes or object; category transition must preserve that physical charge. Define the per-file ledger and reserve destination/category capacity before mutation. Never use `confirm_removed` to refund a renamed live file. During replacement, both old and new physical objects remain accounted until actual safe retirement. Failed/unreferenced temporaries retain physical credits until identity-based cleanup is admitted and removal is confirmed. Emergency capacity is separate from ordinary publication admission and cannot be consumed to admit more logs. Existing physical objects must be reconstructed and charged before new admission.

## Durable creation grant and ordering

A creation grant is an opaque authority capability for one exact durable Preparing intent: root witness and complete StorageIdentity; operation ID and authority revision; broker incarnation and applicable assignment/configuration/epoch; reserved segment g1 and checkpoint g2 from one burned allocator whose high-water is at least2; exact initial base/predecessor and empty-root definitions. Structural validity, a volatile `AuthorityInput`, or a filename is insufficient proof that this intent committed.

Production grants come from the future validated committed catalog authority in L3. KAS-15 must leave that integration gap explicit rather than add a production temporary authority file/database. Qualification fixtures may supply a separately labelled grant only after actually persisting the exact intent and synchronizing its required file and directory publication before any generation-named file exists. Keep this fixture producer separate from production authority construction. The production capability boundary must be reviewed before writer activation; a public constructor accepting a claimed durable boolean or ordinary volatile witness is not that boundary.

Under the same grant, prepare canonical segment g1 and checkpoint g2 and publish them durably before publishing the referencing `partition.state`. Empty anchors are L=C=0, sequence0, source segment g1/position160, with no invented EpochStart; g2 consumes the shared generation allocator. Use the shared publication chain:

1. Exclusive unique temporary in the destination directory; complete bounded encoding/write.
2. Actual file fsync; rename to the exact final name with the required replacement policy.
3. Actual containing-directory fsync, plus synchronization of newly created ancestors that makes their directory entries durable.
4. Validate/apply the prepared owner publication; issue the exact identity/revision/operation/hash receipt.

Define the ancestor order explicitly: synchronize created child contents and the parent entries that expose each child, through the retained root. An atomic rename alone is not namespace durability. Never overwrite the only usable checkpoint before the durable state references its replacement.

Recognized incomplete preparation resumes the same recorded intent and burned generations. Validate any existing files against that intent and canonical references; do not infer authority from the highest filename. Missing/foreign/corrupt Active storage remains an error and is never recreated as a healthy empty partition. Nonempty coordinator readiness remains outside this preparation slice.

## Failure and qualification gates

Before irreversible mutation, refusal returns original ownership and refunds reservations. After accepted work, expose only actual known completion. A short write continues the known remaining suffix; an errored opcode is not permission to resubmit the full write. A failed fsync does not establish durability. An uncertain rename/directory-sync outcome fences affected mutation Offline until canonical recovery resolves it; no guessed success, old-manifest fallback or new-intent retry. Post-durability owner publication failure also fences recovery rather than undoing persisted files. Lost replies resume by exact operation/intent, not a new generation. Cleanup requires authority proving an object unreferenced; uncertainty retains its physical credit.

Extend the independent publication/authority oracle and literal fixtures before activating preparation writers. Required gates cover exact L1 golden encodings; malformed/missing/foreign identities and grants; each write/file-sync/rename/directory-sync/publication boundary; no early receipt; exact-intent resume and burned-generation preservation; orphan cleanup without deleting required files; accepted cancellation; saturated ordinary quotas with bounded recovery capacity; and drain timeout retaining lock/descriptors/disk obligations.

Actually close/reopen and independently decode identities, bytes, hashes and canonical references after publication. Use real local file/directory I/O and process-kill/lost-result fixtures; distinguish injected errors, delayed callbacks, actual ENOSPC and process crashes. A delayed helper is not a physical kernel stall. Fsync tests rely on the explicitly declared local filesystem/device power-loss assumptions; process kill alone does not prove power-loss durability. Reconcile all memory/count leases after actual joins and all physical objects only after confirmed retirement. Engine preparation receipts do not satisfy Kafka ACK or Arcstream acceptance.

## KAS-15 IO preparation implementation note

The IO layer now has a fixed, root-bound publication bundle of at most three
files and at most eight ancestor components. One preaccepted serial IO/sync
allowance covers all file stages. Every traversed child and parent receives a
real synchronization barrier, including existing directories: existence after
an uncertain prior barrier is not evidence of namespace durability. Initial
`partition.state` uses a separate no-replace policy; deliberate state replacement
is explicit. Bundle failures preserve successful prefixes, current artifacts,
and original unstarted buffers. Opaque never-attempted witnesses identify only
terminal plans whose execution never began, allowing exact unused ledger charges
to be returned without inferring absence from filenames.

Reconciliation is a separate fixed program, accepted in full before cleanup:
no-create ancestor synchronization, at most three validated existing-file
synchronizations, and at most three exact orphan removals. It retains one shared
helper/lane/sync allowance through the physical work. An error stops the program
and preserves already established witnesses. Its admission can coexist with the
preclaimed missing-file bundle; no ordinary resource reservation is required
between irreversible stages. Bounded inventory and metadata helpers run before
this plan, rather than allowing an unbounded directory walk or importing unknown
objects.

The shared positioned transfer and synchronization paths retry only the driver's
opaque marker that proves helper dispatch never occurred. Their bounded capacity
waiter is acquired before acceptance and reset before submission. Real syscall
errors, including EINTR and ResourceBusy, still return the known completed prefix
or synchronization failure; an error kind or message cannot authorize replay.

Namespace retirement and physical descriptor retirement are distinct proofs.
Unlink checks the opened regular inode against its exact rooted name, rejects
multiple hard links, and produces a namespace witness only after directory fsync.
Each unopened FileCore precharges one independent close-observer control and one
observer waker slot. Capturing that observer before unlink does not retain the
FileCore or duplicate its descriptor. A non-cloneable physical-close witness is
produced only after the existing tracked close job actually closes the descriptor;
reader clones and outstanding opcode references delay it. Dropped caller interest
or Closing does not cancel accepted filesystem work or release its root pin.

The physical ledger combines matching namespace and close witnesses, with the
canonical owner enforcing one FileCore per physical inode and no remaining
authorized links. IO does not refund disk charges. These local proofs do not
exclude independently reopened external descriptors or hostile namespace changes
between verification and a syscall; the canonical ownership/exclusion rules and
local filesystem assumptions remain necessary. The public IO primitives are not
semantic authority, production catalog grants, writer activation, or append ACKs.
