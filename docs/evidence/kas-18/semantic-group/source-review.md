# Independent semantic group source review

Verdict: no source blocker found for the pure fixed semantic transition
prerequisite. This review does not establish an activated source reader, complete
checkpoint projection, physical source authority, Preparing resume or recovery.

The reviewed implementation is `src/storage/replay_group.rs`, with the contract
in `docs/design/semantic-group-replay.md`. Production code retains no external
mutable projection and publishes effects only by consuming the operand through
successful `finish`. The source inputs remain explicit caller assumptions.

Reviewed SHA-256 snapshots:

- `src/storage/replay_group.rs`: `0d3f2eb9bb43b6b81a1bb7bc4ee139c038d1ba3ae6e0828651706bb397bda76d`.
- `docs/design/semantic-group-replay.md`: `3c14023d989c5e293c97f0a8783fed844393d797a6f5e6a1dc0b633074196211`.

`begin` permanently poisons the operand before every fallible member operation;
only successful acceptance clears that latch. Pending tracked Native forbids
another Native, any non-Activity command and final seal. Native position requires
Stored-mode summary fields at exactly staged C and epoch and a preceding epoch
point. C advancement is checked. The reader still must bind that summary to the
exact validated immutable frame.

Every inserted effect corresponds to an accepted member frame. Before insertion,
the accepted frame count is below the validated limit of at most 32. Consequently
both effect indices remain within their fixed arrays. Total populated effects
cannot exceed accepted frames, although the concrete operand and result contain
two separate 32-slot arrays; admission must charge their actual layouts, not only
populated cells.

Producer state lookup walks the latest same-PID effects first, including an
expiry tombstone, and uses supplied committed state only if no overlay exists.
The canonical `replay_batch` checks expected Activity and rejects duplicates;
`replay_expiry` checks the exact expected producer incarnation and activity.
Both command paths also enforce global broker-time monotonicity. Untracked Native
does not refresh time. Epoch changes delegate to the shared `reduce_epoch_start`,
including same-start replacement. No live ProducerEntry, admission effect, epoch
grant or second global producer table is fabricated.

`finish` validates seal shape, nonempty membership, no pending companion, previous
C, derived next C/epoch and exact member count. Physical end, sequence, ordinals,
rolling CRC and source membership must already have been qualified by FramingScan
for that same group. Isolated CommitSeal decoding supplies none of those facts.
Errors or dropping the operand cannot reveal or apply a partial projection.

The eventual reader must separately fund its complete persistent producer/epoch
workspace and validate ordered capacity changes. It must replay fresh state or
an independently qualified predecessor anchor, bind checkpoint L and exact source
prefix, and compare complete committed projections before issuing any capability.
The CPU plan must account for simultaneous operand/result/caller frames, retained
immutable input and actual Native/LZ4 workspace through physical retirement.
Funding only the nominal operand is insufficient.

At initial review, root was still authoring the separate integration test source.
No test pass or production CPU/reader integration is asserted by this note.

## Final focused test addendum

The final `tests/semantic_group_replay.rs` was independently read and rerun with
`cargo test --test semantic_group_replay -- --test-threads=1`. All five tests
passed; complete independent stdout/stderr is retained at
`/tmp/kas18-semantic-group-independent-tests.log`. The earlier root log
`/tmp/kas18-semantic-group-tests.log` also reports all five passing. Production
kernel source remains the reviewed `0d3f2eb9` snapshot above.
Reviewed test source SHA-256:
`bcf5e797f9a96ec332041b270733720ccfc87b02cdef216340be01158395ae80`.

The composition test processes all four independently qualified generations for
each None/LZ4 codec at byte quanta 64, 127 and 65536. It uses the actual fixtures,
canonical Stored NativeValidator and FramingScan, then applies output only after
successful seal to an explicitly test-only BTreeMap/Vec projection. Literal
assertions cover each source's C/global sequence, final epoch/time, producer
epoch/next sequence/activity revision and all retained retry fields, including
the modular sequence wrap. The final header-only generation preserves the
predecessor projection without inventing a new group.

The independently repaired-envelope fixtures first prove framing acceptance,
then require semantic rejection of wrong assigned Native base/epoch, companion
PID/revision and derived seal C. Separate pure transition fixtures are labelled
as isolated seal facts and do not claim physical framing. They test insertion,
expiry tombstone and recreation overriding stale committed base; missing/extra
companions; duplicate append; global time regression; exactly 32 epoch effects;
poisoned pressure; Stored-mode/epoch prerequisites; and untracked Native's lack
of broker-time refresh. The test-only native workspace is explicitly allocated
without a production funding claim.

No remaining source or focused-test blocker was found for this pure prerequisite.
The pending production CPU workspace/custody, persistent projection bounds,
checkpoint comparison and immutable source binding gates remain unchanged.
