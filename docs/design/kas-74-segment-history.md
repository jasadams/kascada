# KAS-74 bounded segment history lookup

Base: f02f9a200011d3fc81f377af336f96eb633a9a19, fetched origin/main.
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
canonical backlog-fast skill; goals, architecture, MVP, planning and current
remaining-work-plan.json. This is the user-approved prerequisite for KAS-61;
the KAS-61 staged tree is preserved separately and is not this ticket's base.

## Outcome and owned paths

Remove the lifetime128 committed-group admission limit. Retained canonical
segments remain authoritative; bounded disposable recent descriptors accelerate
current retry receipts, and historical queries reconstruct facts from their
original source through its containing commit seal. A single disposable
resume hint supplies an offset lower bound for repeated reads of the same segment;
there is no per-lifetime descriptor index. Recovery validates required
source bytes and restores exact producer/epoch state while retaining only a
fixed recent descriptor window and the latest committed anchor.

Owned production paths: src/storage/append.rs; new
src/storage/append/history.rs and src/storage/append/segment_scan.rs;
src/storage/append/readback.rs, src/storage/append/driver.rs,
src/codec/framing_scan.rs (cloneable validated scalar scan state). Existing
checkpoint/source replay consumers use the bounded history abstraction unchanged. Owned tests:
src/storage/append/recovered_tests.rs, src/storage/append/readback/tests.rs,
new src/storage/append/history_tests.rs, src/bootstrap/producer_retry_tests.rs
and narrowly required test-only bootstrap process composition in
src/bootstrap/produce_tests.rs, src/bootstrap/tests.rs and helper visibility in
src/bootstrap/position_tests.rs. This note and
one docs/evidence/kas-74.md map record decisions and outcomes.

## Invariants, authority and failure

The existing partition actor owns append, producer admission, descriptor cache,
canonical segment inventory and source open/retirement. No protocol write path,
mutable cross-shard state, second state store, data deletion or changed native
representation is introduced. Future distributed leadership can supply the same
identity/epoch/commit source boundaries; local cache entries confer no authority.

Use a fixed128-entry ring for live/recovered descriptors, replacing one fixed
record on eviction; no lifetime vector, growing allocation or whole-window shift.
Cache eviction cannot remove durable producer state. Five RetryRanges remain the
producer dedupe authority. Cache-miss duplicate receipts reconstruct the existing
internal group SHA/sequence/seal facts from the canonical source, rather than
fabricating fields or treating a missing cache entry as unknown producer state.
The latest descriptor stays available for checkpoint anchor validation even when
roll creates a header-only successor. Recovery keeps the same bounded ring while
continuing all existing framing/semantic/checkpoint validation.

A single opaque scan hint holds a canonical source key, validated FramingScan
state, structural ReplayAnchor and its verified group-end byte position. It owns
no file handle or producer state. Only the scanner constructs it after a complete
seal. Reuse requires exact source/header identity, requested offset at or beyond
its C, byte end within the captured committed prefix and group sequence no newer
than the captured sequence. Restoration includes CRC boundary, epoch, previous C,
ordinal and group sequence. Backward queries and timestamp queries ignore it.
Reading the actual segment header again and canonical source open qualification
still precede reuse. This removes quadratic sequential Fetch scans while keeping
constant index memory; corruption in requested bytes is always revalidated.

For historical data, select from canonical ordered segment inventory with at most
128 cells per actor step. Capture L/C, group sequence, committed source key and
byte end once. Cursor progress uses segment identity and physical positions;
never borrow mutable ring positions across yields. One accepted owner-local scan
holds one canonical source pin at a time; the actor's existing actual-close source
retirement remains responsible for its descriptor custody. Timestamp scans visit
segments/batches/records in offset order because timestamps may regress.

A new bounded segment scanner reuses FramingScan, the stored NativeValidator and
structural GroupReplay: fixed headers plus one bounded frame payload at a time,
64KiB/128-record CPU turns and at most32 frames in a group. Separate cooperative
turns reap at most8 completed helper tasks so long scans do not accumulate task
permits while the actor waits for their final terminal. Match the trusted
segment header and predecessor, validate group frame/rolling CRC, activity pairing,
C/epoch and the containing seal before returning a batch or reconstructed receipt.
Active reads stop at the captured committed byte end, excluding later accepted
or speculative bytes. A matched group can return after its complete seal; a retained-prefix entry
without a predecessor must first reach the independently captured terminal. A
timestamp miss advances to the next captured segment
without growing a collection or opening all segments at once.

All task/terminal/source representation claims precede scan dispatch; per-frame
IO and bounded payload/workspace admission remains explicit, as in existing source
replay. Pressure returns a refusal without invented empty results, state loss or
healthy-owner fencing. Closing before a still-needed frame admission returns
Closed and drains the original accepted pin/terminal; already dispatched IO keeps
its actual custody. Corruption/identity/short committed reads fence honestly.
Detached interest never refunds an outstanding IO/source pin; accepted work drains
under its own funded custody. No unbounded retries, task spawning, buffers or
per-record materialization are permitted.

## Reference and alternatives

Kafka3.4.0 commit 2e1947d240607d53f071f61c875cfffc3fec47fe is the reference:
[LocalLog](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/LocalLog.scala),
[LogSegment](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/LogSegment.scala),
[ProducerStateManager](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/ProducerStateManager.scala).
It selects segments by offsets, uses reconstructible index lower bounds followed
by source scanning, and retains five producer receipt ranges independently of
lifetime segment history. Reviewed Apache-2.0 headers; no reference code copied.
The existing bounded inventory is the initial segment index; persisted sparse
indexes are unnecessary for correctness and can remain optional acceleration.

Rejected: increasing128; clearing history before replacing its consumers; cache
indices as durable cursors; trusting arbitrary filenames; retaining all groups
in recovery; changing client defaults; fabricating receipt hashes; replaying old
producer mutations during an observational historical query; repeated no-progress
rolls to pretend to reclaim global descriptor history.

## Evidence and completion

Before final repair collect all selected failures on one revision. Required gates
are worktree dev-build fmt check, locked all-target kascada check, project Clippy;
focused append/readback/retry/checkpoint/recovery matrices with --no-fail-fast.
Add >128 actual committed groups within a segment and across multiple segments;
a producer's five receipts followed by >128 other-producer groups; oldest Fetch,
offset and regressing timestamp lookups; checkpoint before/after roll and
header-only successor; exact real process crash/restart and continued append.
Exercise concurrent cache eviction/read, held-sync exclusion, corrupted historical
bytes/header identities, bounded pressure/drop/Closing and actual lease retirement.
Use unchanged pinned Java defaults where applicable, preparing SHA-pinned inputs.
Report native/polling, syscall/process and physical-power-loss evidence separately.
Completion requires those affected outcomes and independent final architecture/
failure review; no milestone or KAS-61 completion is inferred from this slice.
