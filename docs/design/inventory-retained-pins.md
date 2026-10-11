# Inventory retained pins — KAS-40

Issue: [KAS-40](https://trakkt.app/issues/KAS-40).
Base: 415a982ecdacbee7003c14b554041cc2301999c6.
Instructions: AGENTS.md, CLAUDE.md, .claude/agents/feature-implementation-engineer.md,
.claude/team.md, .claude/build-test.md, docs/backlog-fast.md,
docs/CODING_STANDARDS.md, goals/architecture/MVP, planning and
docs/evidence/l2/remaining-work-plan.json.
Prerequisites: completed KAS-34/39/68; retained-object-lifecycle.md,
retained-sealed-reopen.md and segment-inventory-ownership.md govern.

## Outcome and implementation boundary

One canonical inventory retains immutable Sealed rows under the shared
RetainedObject lifecycle while its Active writer remains pinned. Owned paths:
segment_inventory.rs, retained_object.rs only for caller/pin integration, direct
append driver/capture/roll/readback seams, existing repeated-roll fixture and
this note. No importer, recovery, Serving, retention, generic LRU or full-history
open collection is introduced.

## Invariants and failure behavior

The inventory key, canonical metadata and header identify a row independently
of the current descriptor incarnation. One original physical ledger stays in
that row and never refunds or readmits retained bytes on close/reopen. Sealing
comes only from the real canonical committed-roll boundary. Live qualification
checks the exact terminal source/header and rooted named metadata under the
existing exclusive owner; filenames and callers' assertions grant no authority.

The existing owner-local driver serializes transitions. Open work and close
observation need bounded representation and IO admission before their relevant
mutation; pre-entry pressure refuses unchanged. Accepted uncertainty fences
dependent use and retains ledger/candidate disposal. Actual accepted IO lifetime
blocks close even when caller interest disappears. Source capture borrows only
the selected generation, never all historical descriptors. Future distribution
continues to use owner/route authority; volatile row keys and local inode identity
remain distinct from distributed leadership and restart qualification.

Rejected: duplicate lifecycle, shadow inventory/ledger, permanent historical
FileHandles, descriptor identity reuse, arbitrary raw file/write access from a
retained pin, unbounded retries or per-row parked task creation.

## Completion evidence

Required local checks: queued fmt check, locked all-target package check and
canonical package Clippy; focused segment_inventory, capture, roll and committed
readback tests on GNU polling/native. Select exact test names before execution.
The real repeated-roll fixture must retain more Sealed rows than its configured
open allowance, capture/checkpoint an older Sealed source, and independently
verify unchanged bytes, generations, frontiers, physical charges and bounded
actual descriptor/close-task counts. Full 512/645 qualification and real Kafka
Serving are outside this ticket. Independent final architecture/failure review
is required before delivery.

## Final implementation and evidence

Sealed facts retain the original inventory key, fixed generation filename,
metadata, physical identity, exact encoded header and typed synchronized terminal
seal. Admission checks the real rooted file and CRC/terminal/frontier bindings;
reopen reuses the shared qualified source and physical ledger. Active remains a
StoredFile. Maintenance and readback use a read-only owned primitive pin whose
actual canonical alias excludes close, including simultaneous checkpoint capture
and readback. The existing actor drives funded transitions and bounded reaping;
retirement drops one inventory row per cooperative turn, including Closed rows.

Pre-entry reopen pressure replies Pressure with unchanged frontiers and ledger.
Dropped unpolled close and close admission pressure leave Open unchanged. Entered
uncertainty quarantines and fences. After a successful durable roll install, subsequent known pre-entry descriptor
qualification/close pressure preserves its fixed retirement key and parks behind
an external-work retry flag. The accepted roll remains successful. Three scalar
responsibilities (read source, maintenance source and rolled source), registered
immediately after successful open/install, survive every reversible prepare,
capture, CPU/publication-plan refusal and final retirement. They clear only after
safe close/retirement. Further source-opening requests refuse while idle cleanup
is pressured; append terminals, existing maintenance and shutdown still drain.
No per-history work or self-waking retry is introduced. Automatic demand-open
pressure uses the existing roll_admission_wait external-work gate. Entered
uncertainty still fences; earlier durable receipts are never undone.

The real fixture performs 16 rolls with an allowance of 12 cached handles. It
retains 16 Sealed rows plus Active, reads the oldest closed source after every
roll, refuses a pressured old-source reopen without mutation, then reads the
same bytes after admission returns. It checkpoints older Sealed generation 17
while Active is generation 18 and readback overlaps capture. Host file checks and
independent Python storage/checkpoint oracles verify all 17 rows, bytes, generation
keys, C=48, high-water generation 19, state revision 35 and physical Log charge
40,896 bytes. Every pool/count drains to zero.

Both GNU polling and native report cached-handle peak 9, descriptor peak 11 and
task peak 43. Fixed prehistory setup already has task peak 43/current 35; all roll
samples remain peak 43/current 11. The fixture requires every roll/checkpoint to
stay at or below that measured prehistory peak, with a separate settled bound
12 + 8 = 20: at most one canonical close task per admitted descriptor, plus the
fixed actor, inventory retirement, root lifetime, fixture, one read and
publication/CPU terminal controls. This replaces an unsupported literal 40 that
failed on both backends before any history accumulated; review must assess the
independent fixed-control bound. No history-dependent task allowance is added.

Final required fmt, locked all-target package check and canonical Clippy exit 0.
The final selected matrix passes 59 tests per backend (118 total): inventory 5,
checkpoint 4, checkpoint Closing 1, readback 2, roll 2, shared retained custody 30,
IO close 6, automatic roll 5 and driver 4. The retained-custody checks include close admission pressure and
unpolled-future cancellation. Logs, exact staged-diff SHA-256 and source/executable hashes are in
`/tmp/kas40-repaired-checks-20261011/results.json`; final gate logs use
`/tmp/kas40-repaired-{fmt,check,clippy,build}.log`, matrix logs use
`/tmp/kas40-repaired-{polling,native}-{0..8}.log`.

Earlier compile errors and two Clippy findings were fixed. Repair builds also
caught mechanical test-hook/import errors. The initial repair runtime assertion
expected SnapshotJobs Pressure on a header-only roll; both-backend inventory
confirmed only that assertion failed. It now checks the contractual NotReady
there and independently tests SnapshotJobs Pressure on each content-bearing
writer before the successful roll. The literal task-bound
failure was inventoried on both backends before repair; there are no known
remaining local test failures. This evidence does not qualify importer, recovery,
Serving, restart/power-loss or the full 512/645 matrix. No new prerequisite or
scope-expansion ticket was created. Initial review requested repairs for successful-open refusal cleanup and known
pre-entry pressure handling. The centralized fixed-key responsibility repairs
both findings; fresh independent review remains pending. The real history fixture
now tests Response plan refusal and checkpoint/roll SnapshotJobs prepare refusal
on every historical generation (plus header-only roll NotReady), plus pressure/release/resume after successful
read, roll and checkpoint receipts. A real second automatic roll tests pressured
closed-source reopen and external-work resumption. These are driver-boundary
tests, distinct from the shared primitive cancellation/admission checks.
