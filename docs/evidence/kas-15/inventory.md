# KAS-15 bounded namespace inventory qualification

This is an implementation and test record for the read-only inventory primitive,
not independent review signoff or KAS-15 completion. The canonical preparer still
must validate exact recorded intent, physical identity and every existing file's
bytes before selecting reconciliation actions.

`src/io/inventory.rs` accepts exactly six distinct, valid components of at most
255 bytes each. The result is a fixed six-bit mask. It rejects unknown names,
symlinks, directories and regular files with multiple hard links. It neither
selects a generation nor infers storage authority from filenames.

The helper verifies the root pathname against the held physical root, then opens
`.` relative to the pinned directory using a new open-file-description. It does
not duplicate or disturb the parent's directory cursor. Linux getdents64 uses a
fixed 280-byte scratch buffer, which accommodates one maximum-length directory
entry. At most eight entries are accepted, including `.` and `..`; at most nine
getdents64 calls allow the final EOF or overflow probe. At most six recognized
entries receive fstatat with AT_SYMLINK_NOFOLLOW. Missing dot entries, malformed
records, duplicate names, extra entries and syscall errors refuse.

All six names, helper representation, output control, capacity waiter and one
additional descriptor credit are claimed before dispatch. Root verification's
helper-local FD closes before the inventory cursor opens; that cursor closes
before completion and descriptor credit release. The accepted owner task retains
the exact directory/root handles through helper completion. No namespace mutation,
file content read or additional admission occurs on the helper path.

Five GNU qualification tests passed. They exercise empty and exact six-file
inventories twice with independent cursors, six maximum 255-byte names, unexpected
and overfull namespaces, symlink/directory/hardlink refusal, invalid expected
components, and descriptor exhaustion before dispatch. The shared fixture checks
all runtime memory/count pools retire after actual owner joins. Strict all-target
Clippy reported no inventory findings; it was blocked by concurrent changes in
other owned files. Whole-project qualification remains the coordinator's gate.

This inventory is a bounded preflight observation, not an atomic filesystem
snapshot, content validation proof, commit receipt or producer durability claim.
The filesystem ownership and canonical reconciliation rules remain required.

Independent review by the publication/oracle agent found no blocker in the
primitive scope at source SHA256
`42cbc8934af0425d2908cd154e6b854a2de7abd16a2fa3a52fee21edf4f6653d`.
The reviewer checked parser slicing, maximum record width, cursor independence,
accepted-job cancellation lifetime and helper descriptor retirement. The limits
are syscall/cell counts, not filesystem wall-time guarantees. Integration must
run inventory before cleanup/create and independently validate every exact file.
