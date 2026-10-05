# Bounded manifest namespace inspection

Status: implemented read-only IO primitive; independent source review pending. This is a read-only name-table
inspection primitive, not ResumePreparing, physical-ledger import, source-chain
qualification or engine recovery. Caller provenance remains a separate obligation.

The existing six-name API and the manifest API use one scan program. The manifest
input is a strictly byte-sorted table of one to 645 exact single-component names;
legacy six-name input is sorted internally with original-index mapping preserved.
One admitted packed NUL-terminated name allocation and offset table replace
per-name CString allocations. Manifest preflight copies/validates at most 16 names
per owner turn. Presence is a fixed 81-byte bit mask with explicit table length.
All names and output allocations are accepted before dispatch.

The first filesystem helper opens an independent rooted O_DIRECTORY open file
description and processes at most eight dirents. Its opened descriptor is installed
into one precharged rooted FileCore, including close task and observer. Subsequent
turns use that pinned cursor. A fixed 2240-byte getdents buffer preserves its unread
offset across helper turns; no ninth entry is parsed in one helper turn. A nonterminal successful turn consumes exactly eight entries, issuing bounded
getdents calls as needed across short buffers (at most nine calls/probes). Every
recognized name uses binary lookup with at most ten comparisons and a no-follow
fstatat requiring regular nlink 1. Unknown/duplicate/overbound entries refuse.
Directory entries are hints, never authority to read/import/delete/publicize.

The accepted program has at most ceil((N+2)/8)+1 helper turns, at most 82 for 645
names. Preclaim that exact number of distinct monotonic helper guard references
and slots in one backing; no shared Receipt reset or cross-thread alias-loan reuse.
Each turn owns one guard. Its boxed job is unboxed before the owned body; caught
body unwind disposes its fields before the guard retires outside active unwind,
then resumes original panic to the existing helper-pool supervisor. A result is
consumable only after actual guard retirement. Name/path/output/scratch/box
funding remains held through that boundary, including helper-thread tail alias
retirement. The fixed runtime helper tail remains a separate startup obligation.

One independently tracked owner-local custodian pins the original DirectoryHandle,
private cursor FileHandle, Job/lane and allocation obligations. Worker Drop marks
terminal before its inner future drops. Custodian waits for all dispatched guards
and installs an unconsumed successful first-open descriptor into the precharged
core before dropping it, so cancellation does not close on the owner thread or
refund an untracked FD. The existing accepted CloseJob owns actual cursor close.
Successful public completion waits for the exact cursor close observer. Dropped
public interest and worker panic cannot discard accepted physical obligations.

The concrete API returns an opaque ManifestInventoryMask with contains(index),
count() and len(); no descriptor/path escape or resume capability. The current
InventoryMask wrapper preserves six original caller indices. Preflight refuses
invalid/unsorted/duplicate names, size overflow and any Native/FD/FileJob/task/
helper capacity shortage before opening. Already accepted work drains in Closing.
Exact layouts/reference counts and 6/645 real filesystem pressure/cancellation/
panic qualification must be recorded before activation; 82 references are a bound,
not a claim that all existing engine custody plus the maximum plan fits defaults.

The name table and helper slots have separate paid backing. Guard references and
that vector's backing remain co-owned, and both guards and slots retire in groups
of at most eight. The bounded custodian is accepted before any initializer yield
that can leave partial guard-reference ownership; abandoned or refused partial
preflight sets its terminal flag and retires through that task. Active helpers use
one constant-time counter rather than scanning all 82 slots on an owner turn.

A second descriptor reservation covers transient root verification independently
of the private cursor. It remains in custody through actual helper retirement;
success releases it only after the last helper has physically retired. A helper
panic after publishing an Open result marks its slot failed, so that result cannot
produce a mask. The custodian installs the retained descriptor into the existing
precharged FileCore and delegates actual close to the sole canonical close path.

Source-specific tests, concrete layouts and limitations are recorded in
[namespace inspection IO evidence](../evidence/kas-18/namespace-inspection/io.md).
The mask API has no engine reconciliation caller or ResumePreparing authority.
