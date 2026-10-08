# Bounded manifest namespace inspection

Status: read-only IO primitive; KAS-41 representation correction awaiting
independent source review. This is a name-table inspection primitive, not
ResumePreparing, physical-ledger import, source-chain qualification or recovery.
Caller provenance remains a separate obligation.

The six-name API and manifest API use one scan program. Manifest input is a
strictly byte-sorted table of one to 645 exact single-component names; legacy
input is sorted internally with original-index mapping preserved. One admitted
packed NUL-terminated allocation and offset table replace per-name allocations.
Preflight validates/copies at most 16 names per owner turn. Presence is a fixed
81-byte mask with explicit table length. Retained discovery shares this program,
with bounded candidate backing, canonical lowercase hexadecimal generations
at/below captured H, regular/nlink-one qualification and fail-closed unknown names.
Names and candidates are hints, never import, deletion or recovery authority.

## Invariants, ownership and failure

The first filesystem helper opens an independent rooted O_DIRECTORY open file
description and processes at most eight dirents. The owner installs its returned
descriptor into the precharged rooted FileCore and actual-close obligation.
Subsequent dispatches use that pinned cursor. Fixed 2240-byte scratch preserves
unread bytes. A nonterminal turn consumes exactly eight entries; getdents calls
remain bounded across short buffers. Each recognized name has binary lookup of
at most ten comparisons and a no-follow fstatat requiring regular nlink one.
Unknown, duplicate and overbound entries refuse. There are at most
ceil((N + candidate allowance + 2)/8)+1 dispatches, at most 82; no ninth entry
is parsed in one dispatch. Root verification has a separately reserved transient
FD, held through actual helper retirement.

KAS-41 replaces the old 82-slot result vector and upfront guard-reference vector
with one scanner-private physical terminal cell. `issued` and `retired` are
monotonically increasing bounded generations; each Guard carries its immutable
zero-based index. `issue` requires previous generation retired, previous result
taken and no active helper. It advances issued once before dispatch. Capacity
refusal retains that same Guard and input, with the existing paid waiter; retries
do not issue another generation. Completion requires exact generation match,
no existing result and no retirement. Guard Drop advances retirement only for
that exact generation, after caught body disposal, outside active unwind. It
marks a missing result failed unknown. Observing a stale wake cannot satisfy the
next generation. No shared retired-bit reset or wraparound is used.

The owner takes one matching result only after matching physical retirement.
Panic after publishing a result marks that generation failed, preventing public
success while preserving its descriptor/candidate obligations. Body panic resumes
the original unwind to the existing pool supervisor. Definite pool closure before
dispatch returns Closed without new filesystem work; accepted obligations still
retire. The existing independent custodian owns DirectoryHandle, private cursor,
Job/lane and close funding. Worker Drop marks terminal before dropping its inner
future. Custodian waits for active retirement, adopts an unconsumed opened cursor
from the sole terminal into its reserved FileCore, then delegates actual close to
the canonical CloseJob. Lost receipt interest, observing-worker panic and Closing
cannot discard these obligations. Success waits for exact cursor close; candidate
sorting then moves/compares at most 16 values per owner turn after releasing the
IO lane. The root, ownership and authority boundaries are unchanged for future
distribution; the cell synchronizes helper completion, never partition state.

## Concrete funding and alias bound

The physical backing is a scanner-private Arc with one backing allocation item,
including Physical, both Lease fields, Arc control words and alignment. Three
Arc-reference byte slots (zero items) are reserved before acceptance and held in
that backing until its final alias retires. One slot is the Owner's physical pin;
one is the current/prepared Guard; one covers the previous retiring Guard's tail
when its wake lets the owner issue its successor before the old Arc field drops.
`issue` is the only production clone site and enforces at most two existing
aliases before cloning. No Clone/Weak/raw escape is exposed. Guard/wrapper bytes
are also part of the exact helper box and worker-frame reservations.

This proof requires one physical helper worker: the next queued Guard cannot run
and retire until the previous job returns, so a second retiring tail cannot
accumulate. Builder explicitly refuses a pool whose observed worker count is not
one; it does not rely on a default. The validated runtime currently requires one
worker per shard. A future multi-worker configuration needs a separately proved
alias bound. No new allocation, reference admission, slot reset or task launch
occurs between turns. There is no physical-to-owner/control reference cycle.

Packed names, table, candidate backing, helper box, worker/custodian frames,
Owner backing/aliases, waiter, directory/root pins, prospective cursor/core,
verification FD and canonical close tasks retain their actual layout funding.
Job/FileJobs and FD counts retain existing meanings. Partial preflight can now
leave only bounded name copying, with no guard-reference initializer to drain;
dropping/refusing it releases the paid candidate/name/core obligations. No quota
increase or whole-engine fit claim follows from this correction.

## Decision and evidence map

A whole-scan single-job candidate was rejected before activation. The real
queued-helper qualification uses a 645-file directory, the canonical eight-entry
body and the configured one-worker pool. At the gate there is one running helper,
one queued independent operation and two outstanding. The queued operation runs
after 8 entries for one dispatch, versus 647 entries (645 names plus dots) for a
whole scan inside one dispatch. Both GNU polling/native focused runs confirmed
this. A thread yield inside that job would still occupy the worker. The
qualification-only closure allocations do not establish production admission fit
or timing. Its bounded gate wait and release-on-drop preserve failure cleanup.

The chosen scanner-specific generation representation retains eight-entry
dispatches and the existing accepted custody; it is within KAS-41's representation
correction scope. A generic scheduler/framework, changed helper fairness, import,
watchers or recovery authority are excluded. Alternatives rejected: keeping 82
full result slots multiplies fixed scratch/cursor storage; resetting one retired
bit permits generation confusion; a whole-scan job violates the documented work
slice. KAS-36's helper lifecycle is the architectural prerequisite; no new common
helper variant or shared API is needed.

The current acceptance map is the namespace test selection in `io/inventory.rs`
and `io/inventory/retained_tests.rs`: six/645 names, retained H/name/count/order
boundaries, exact pressure/drop refunds, first/later helper and observing-worker
panic, published-result custody, detached interest, actual Closing/full Native,
independent cursors and canonical actual-close success. New generation tests
reject stale tokens and duplicate completion; a forced retiring-Guard tail holds
the sole worker while the owner queues the next turn, observes all three funded
aliases and actual pool occupancy, exhausts Native headroom and verifies exact
retirement/refunds. Final command results and concrete 6/645 layouts belong in the
KAS-41 validation report. Compiler/test success does not imply Kafka compatibility,
recovery, power-loss durability or an implemented milestone.

Historical pre-correction IO evidence remains in
[namespace inspection IO evidence](../evidence/kas-18/namespace-inspection/io.md);
its 82-guard/slot layouts are superseded by KAS-41, not current resource claims.

KAS-41 local qualification (2026-10-08): foreground `scripts/dev-build` ran
`cargo fmt --all -- --check`, `cargo check --locked --all-targets -p kascada`,
`scripts/preflight-clippy.sh -p kascada`, and
`KASCADA_TEST_DRIVER=polling cargo test --locked -p kascada --lib io::inventory -- --test-threads=1 --nocapture`
plus the identical `native` command. All exited 0; 28 selected tests passed on
each backend. Expected injected/caught panic messages are failure-path evidence,
not test failures. Final staged diff checks passed separately.

Both backends measured the same test-build layouts: Physical 2776 bytes, terminal
state 2504, helper box 2448, worker frames 10112 combined, custodian frame 2520,
Owner 464 and mask 96. The 6/645-name preflights used 282220/301390 Native bytes,
13 allocation items and two additional FD items each. The ledger independently
asserts 13 items in both cases and exactly name/table byte growth between them;
helper-control cost does not grow with dispatch count. Test-only controls affect
these layouts; production preflight computes its actual compiler layouts, rather
than copying these measured constants. This is bounded cost/refund evidence,
not an increased quota or whole-engine concurrency-fit claim. Full storage,
real-client/recovery/durability matrices were outside this internal namespace
representation change; PR/current-head CI and final independent review remain
coordinator delivery gates.
