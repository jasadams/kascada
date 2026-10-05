# Semantic group replay — KAS-18/KAS-19

Status: pure prerequisite, not an activated source reader or recovery issuer.

Reuse the canonical producer replay and pure epoch reducers in one fixed group
operand. It holds at most 32 producer after/tombstone effects and epoch changes,
plus staged L/C/epoch/broker-time scalars and one pending Native summary. No
allocation, live owner table, mutation authority or count admission belongs here.
The eventual reader funds this actual operand layout and its immutable inputs.

Inputs are explicitly checked facts supplied by the reader: Stored Native
summaries, decoded commands, a framing-qualified seal, and committed producer
state from the reader's current complete projection. These facts alone are not
SourceChain or ResumePreparing capabilities. The reader must bind every summary
to the exact immutable frame bytes using existing Native validation and compose
FramingScan's CRC/physical/ordinal/sequence checks before using an output.

Require Native base == staged C, exact current epoch and an established EpochStart.
Advance C from the validated record count. Tracked Native must immediately pair
with ProducerActivity, including before a seal. Use replay_batch to reject
duplicate journal appends and incorrect companions. Resolve prior same-PID group
effects, including expiry tombstones, before the supplied committed state.
Activity and expiry advance global broker time monotonically; untracked Native
does not refresh it. EpochStart reuses reduce_epoch_start, including replacement
of same-start epochs and retained anchors below L.

Only a seal with exact derived C/epoch, previous C and data-frame count releases
the fixed effects. FramingScan additionally establishes actual end, global group
sequence, rolling CRC and source membership; this pure kernel cannot establish
those from an isolated CommitSeal. Errors permanently invalidate the operand.
Dropping an unsealed group has no externally published projection. No partial
effect is applied to committed state by this kernel.

Tests compose actual canonical None/LZ4 journals with NativeValidator Stored and
FramingScan, then replay the returned effects into a test-only projection. Assert
literal committed C/epoch/time and retry state. CRC-repaired Native-position,
companion/time, seal-C and ordering mutations must fail semantic checks even
when framing alone passes. Explicit tests cover tombstone overlay and group
limits. These are kernel facts, not a charged production source reader or actor.

Complete checkpoint-prefix projection, producer/epoch capacity plans, imported
physical custody, retained-chain provenance, named-state exclusion and actual
resynchronization remain separate gates before exact Preparing resume.
