# Independent private replay workspace source review

Verdict: no remaining source blocker found for the frozen private value workspace.
This clears a funded pure prerequisite, not a source reader, checkpoint authority,
physical import, live producer table, Preparing resume, recovery or Serving.

Reviewed SHA-256:

- `src/storage/replay_workspace.rs`: `b11d5b8579beb1f428893c74fb18090b31b52b13e4ca4171be805e801e095cf0`.
- `src/storage/replay_workspace/tests.rs`: `669b0e8c03a0227d288277571894eda0d711294ac65d5abd1e086bf9af002010`.
- `src/storage/replay_group.rs`: `5013c572a910985134ead6f5298cedfcb944ea9968e30731b5e65f5e140a2b45`.
- `src/storage/mod.rs`: `cbd09879c9f2be6b4d7aba644268e6029b3bd6dbcc6fc3573928bc9e1e083de9`.

The review read all production paths, tests, design and recorded qualification.
It independently reran the nine focused workspace tests on each GNU backend;
both passed. Complete logs are adjacent as
`kas18-workspace-independent-polling.log` and
`kas18-workspace-independent-native.log`. Author logs separately record the
unchanged five semantic-group cases per backend and strict Clippy/fmt success.

## Binding and failure behavior

The workspace owns its sole active GroupReplay. It resolves the base producer
from its own sorted backing and accepts no externally constructed GroupProjection.
The new group getters are constant-time crate-private indexed effect accessors;
they do not weaken semantic seal validation or expose mutable projection storage.
Fresh preparation supplies empty rows, L/C0 and explicit nonnegative initial
epoch/broker-time assumptions. The nonzero origin-time correction is necessary:
creation permits nonzero broker time. These inputs still require durable origin
binding by the eventual reader and cannot be derived from the CP under comparison.

Producer effects apply in chronological order. Capacity is checked when each new
PID would insert, so a later expiry cannot excuse a transient overbound history.
The latest same-PID semantic overlay, expiry and recreation use the existing
canonical reducers. Sorted shifts are persistent and finish before the next
lookup. Insert indices use the reserved spare cell; removal clears the vacated
tail. Epoch effects recheck the shared append/replacement transition and exact
capacity. Private phases exclude ready-state access during collection/apply.

Only full application publishes the scalar anchor and restores Ready. Errors or
explicit abandonment quarantine any partially changed rows in Failed; subsequent
read/begin/apply calls cannot turn them into a healthy projection. There is no
rollback or count admission after mutation. Invalid preflight begin parameters
can refuse before a group exists; they do not publish partial effects.

## Bounds and paid lifetime

Each backing owns its Vec before its lease. Cells are Copy-only values with no
per-element resource references or destructor work. The fixed operand Box is
disposed before its separate credit; both large group and apply storage and
simultaneous transfer temporaries are included in the compiled representation
charge. Capacity arithmetic for dynamic arrays is checked before reservation.
All three reservations precede allocation/initialization, and partial refusal or
initializer disposal returns them without broker mutation.

Initialization writes at most16 cells per call. Accepted capacities are bounded
by u32 codec limits and validated configuration. Binary lookup is bounded at33
comparisons for the general accepted ceiling (13 at4096); lookup/effect selection
and shift phases do not compose in one apply call. Apply requires at least128
offered cells and caps shifts at16 source/destination pairs, at most7424 bytes for
the recorded232-byte producer cells. Unsupported smaller profiles fail and
quarantine the application rather than pretending to fit.

The recorded maximum4096/4096 workspace uses1092424 Checkpoint bytes/three items,
including43848 operand bytes. It consumes no live producer/epoch count credits.
Tests verify exact partial initialization and pressure refunds, and accepted
collection/application with remaining Checkpoint/Native pools held. Those facts
do not fund a production CPU task, immutable source input or a second live table.
Their layouts and actual retirement must be preclaimed by the future reader.

Actual recorded None/LZ4 source bytes compose with FramingScan and Stored native
validation in tests. Literal final C/time/epoch and modular producer retry fields
are checked; synthetic seal/capacity operands are explicitly labelled semantic
facts. Mid-apply failure demonstrates a changed private row with the old scalar
anchor and denied ready access. Origin42 remains through EpochStart/anonymous
Native and lower Activity41 fails. No test fabricates a source or resume grant.

## Remaining gates

This review covers only the frozen snapshots above. Subsequent CP read accessors
or reader integration require their own review. Full immutable source binding,
actual IO/CPU custody, exact predecessor and CP prefix comparison, named-state
exclusion, pruning and physical/lifecycle handoff remain unfinished. This workspace
cannot manufacture any of those capabilities from its private replayed values.
