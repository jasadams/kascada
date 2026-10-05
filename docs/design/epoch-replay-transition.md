# Shared epoch transition — KAS-18/KAS-19

Historical source replay must validate EpochStart without claiming current
leadership authority. Factor the existing pure ordering decision out of
EpochState.prepare_epoch, and reuse it there. This introduces no recovery issuer
or second projection table.

The allocation-free transition consumes the previous final epoch point, proposed
point, log start L and current semantic frontier C. Require nonnegative epochs
and positions, C >= L, proposed start exactly C, first start exactly L, strictly
increasing epoch after an existing point, and no backward start. A new epoch at
the same start replaces the final point; a later start appends. A retained anchor
may start below L after pruning. The result describes this deterministic change,
not its authority or commitment.

The live EpochState retains its Offline, current-authority, exact projection,
capacity and count-credit checks before mutation. Existing owned and borrowed
projections continue through the same bounded change kernel. Replay will compose
this transition with decoded commands, complete framing/Native source checks and
charged projection custody; that composition is not activated by this change.

Verify exact first/append/replace/pruned-anchor outcomes, invalid epoch/start
transitions and unchanged live epoch/append/roll regressions. Independent review
must check equivalence to live behavior and separation from historical authority.
Do not use a fabricated current epoch grant to replay an older command.
