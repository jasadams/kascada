# Independent original-source reader review

Interim source review of `src/storage/source_replay.rs` SHA256
`e5dfac94797d83cd2d12e11977d519e4e678f86e5b6035d1d68c34a0e02e3648`,
`src/cpu.rs` `4be4f511597bd3ed7a66ca352e89badd1b5decb68c688771a954d4e7bdd09429`,
and tests `250c2cc65b30f6535615746f18ca440259dce005e507a8571a323fc50fea249b`.
No remaining production source blocker was found at this snapshot after the
corrections below. This is not final failure/cancellation qualification; further
tests are being authored and require review against their final source snapshot.

The reader continuously borrows the same mutable workspace across files. Only
its private complete previous Sealed terminal can begin a successor; callers
cannot replace the workspace or inject copied predecessor scalars. Fresh entry
requires empty Ready producers/epochs, zero L/C and no last epoch. Epoch/time are
independently supplied origin assumptions, not facts derived from a checkpoint.
Active/Preparing completion permanently ends the reader lineage. Projection
inspection is denied during collection and after reader failure.

Three concrete findings were corrected in the reviewed snapshot:

- The fixed-header-only rule originally used status2 (Active), rejecting valid
  content-bearing Active files and permitting content-bearing Preparing files.
  It now uses status1 (Preparing) and validates canonical declared terminals.
- Funding originally measured only the inner async future. `PaidRun<F>` now
  charges its exact complete layout including the lease, and its declaration
  drops the inner work before that lease. Its private structural pin projection
  never moves/replaces the pinned future and has no custom destructor.
- A header-only path could accept EOF after awaited IO without rechecking its
  fenced storage scope. Accepted checks now follow the header read and final EOF
  metadata observation. Closing may drain accepted work; route fencing cannot
  produce a successful terminal.

Canonical StoredFile custody is borrowed; no second live-inode descriptor/disk
pair is created. Identity is checked against the rooted file and its original
disk identity; full exact reads use existing funded IO and owner receipts.
Initial metadata and EOF restat reject extent/link changes. They do not prove
byte immutability: complete-chain custody and exclusion are caller obligations.
The private Stored CPU check binds mode, accepted owner, exact same scope,
configured limits, full range and actual pinned immutable input pointer/length;
equal bytes in a substituted allocation are insufficient. Producer checking is
unchanged. IO/CPU inputs retain their independent funded custody after requester
cancellation.

Profiles below64KiB/128cells explicitly refuse. Fixed header work, bounded CRC
steps, frame finish, semantic application and subsequent admission are separated
by yields. Framing supplies CRC/ordinal/position/group continuity; the sole
command codec and workspace reducers supply semantic effects and seal-derived
projection. Cancellation after first poll leaves reader failure sticky; dropping
a collecting/applying reader abandons the workspace group. EOF requires exact
length, no partial frames, scalar agreement and declared Sealed terminal facts.

Independently reran the current three tests on polling and native; each passed3/3.
Full logs: `/tmp/kas18-source-replay-independent-polling.log` and
`/tmp/kas18-source-replay-independent-native.log`. They exercise actual copied
four-generation None/LZ4 sources through rooted IO, paid workspace, off-owner
Stored Native CPU, snapshot inspection and CP7 comparison; content-bearing Active
success; and eight original-file/header/semantic/tail/declaration damage cases.
Fresh test file/ledger pairs are explicitly fixture imports, not a production
fresh-resume or a reopened live actor inode. Host checks preserve original bytes.

Actual held-operation cancellation, scope fencing, Closing, pressure and physical
join tests remain pending at this interim snapshot. Rooted IO primitive evidence
does not automatically qualify this composed reader. Full namespace/snapshot
selection, immutable origin provenance, fresh-process inode import, cleanup,
Preparing reconciliation, live custody handoff and resume authority remain
separate. Reader returns private replay facts only: no physical import,
SourceChain grant, ResumePreparing or Serving. No KAS-18 completion or L2
Arcstream qualification follows from these tests.

## Subsequent review and qualification

The separately authored four failure tests are described in
`failure-qualification.md`; their parent independent review is complete. Combined
eight tests passed each GNU backend after the actual header boundary API was
added. That boundary follows fixed-header CRC/identity/origin/scope validation,
retains the private predecessor sequence, and permits initial CP group0/byte160
comparison without replaying the first group. The new
`QualifiedSnapshot::matches_file` getter compares its retained exact FileIdentity
in constant work; accepted owner validation remains a separate requirement and
no named-current authority is added. Root's additional CPU test confirms exact
Stored proof input, rejects an equal-byte copy and shifted range, and preserves
Producer proof semantics.

One final production finding was identified at the reviewed
`ae81f98a5b8b49e18a6b0153a1d0ab2c11b1f0e2cc5a608a6bd97053f6d7c9e6`
snapshot: a declared Sealed source must have terminal_seal_end strictly greater
than160. Permitting equality allows a header-only successor's inherited sequence
and C to impersonate a seal in this file and become a predecessor. Canonical
SegmentInventory already requires a seal beyond the header. Final source
clearance required the same reader preflight rule and a real header-only
successor regression; passing earlier tests did not excuse this missing check.

## Final scoped verdict

Source clear at reader
`0889b29813cbbd78152d646153dc6f2c57fbd64c5fe71a3a25cb5e0e050262bb`,
main tests `dc958bf09f9e3fe85cb20c631885a1d06a5158f1abc0c1395c11e0d2d00427e6`,
failure tests `0ee40a7853f5e762c2be4c2c647da40220a0fa712064effd4b5d512b93519c10`,
CPU `4be4f511597bd3ed7a66ca352e89badd1b5decb68c688771a954d4e7bdd09429`,
and snapshot inspection
`bb0a37919922b8d3159a8e8025d2e6bccacea2232f73c129781d3739833240f8`.
The reader now rejects terminal_seal_end<=160. The actual two-codec regression
replays the three Sealed sources into a second fresh private workspace using the
same original StoredFile borrows, then rejects and quarantines a header-only
generation6 falsely declared Sealed(C9/sequence4/end160). It opens no second
canonical descriptor or disk ledger. Existing content-bearing Active success
and exact committed CP source comparison remain intact.

Independently reran all eight tests on this final source on both GNU backends:
8/8 each passed. Final complete stdout/stderr are adjacent
`independent-polling.log` and `independent-native.log`. Four failure tests have the
parent's separate independent review; the production code and four main tests
have this agent's independent source review. Prior standalone Clippy/fmt evidence
is retained; the parent coordinates final integrated checks as the subsequent
importer module is being authored. An intervening focused compilation was blocked
by that module's incorrect CountBudgets snapshot call, then passed after its
author corrected it; this was not a reader runtime failure.

Clearance covers the specified original-file facts and accepted metadata-await
failure boundaries. It does not cover kernel positioned-read stalls, helper
panics, mid-apply requester cancellation, byte immutability without caller
exclusion, origin provenance or named-current-state selection. Subsequent fresh
custody import and complete Preparing reconciliation remain required. No source,
resume or Serving authority is activated, and no KAS-18/L2 completion is claimed.
