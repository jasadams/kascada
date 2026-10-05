# KAS-18 close-control/source-pin custody correction

Current bounded slice: sole FileCore control transfers to the same precharged
CloseJob at actual last FileCore Drop. Independent disk identities and observers
still retain funded references; unopened files manufacture no close witness.
Source pins retain their FileHandle and compare against the same borrowed exact
canonical disk identity after generation-qualified lookup, eliminating another
redundant alias without substituting keys for physical identity.

Checkpoint checks pass 9/9 each GNU backend; actual roll-trigger checks pass 4/4
each. Runtime lifecycle 13/13 and permit1/1 pass; snapshot inspection3/3
passes on each backend; strict all-target Clippy and format check pass. IO primitive qualification and
review are recorded by its author/reviewer separately.

The unchanged multiroll scenario now completes its three real rolls on both
backends but still FAILS at its final checkpoint preflight. Actual GDB refusal is
Native used256/request1/limit256 at candidate file identity index1 inside
plan_checkpoint_publication. No limits or test expectations changed. The full
host oracle never executes, so no whole-scenario success is claimed. Both None
and LZ4 qualification remains required; the first failing loop case blocks the
second case. Reconciliation, crash/final constrained qualification and Arcstream
Serving remain unfinished. Prior failures are preserved in engine-session/.
