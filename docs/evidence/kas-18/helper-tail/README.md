# KAS-18 helper tail and blocking handoff evidence

Focused checks on draft source; no metadata-chain activation or full storage
qualification. See [design](../../../design/file-helper-tail-custody.md).

- Runtime: 13 lifecycle tests and one permit test pass, including an actual held
  filesystem helper after runtime exit and before pool join; Native credit stays
  reserved until join, then Native and operation use return to zero.
- Snapshot inspection: three actual-file tests pass each GNU polling/native.
- Vendored driver library: 15 tests pass with polling and io-uring features,
  including actual backend BlockingJob handoff success and disconnected send.
  These handoff tests exercise blocking helpers, not kernel io-uring cancellation.
- Strict all-target Clippy passes.

Hashes identify root-owned source at this focused check. Session source was
concurrently authored and has separate qualification. The historical KAS-17
freeze does not qualify these runtime/vendor changes. Whole-engine unchanged
limits, repeated rolls, reconciliation, crash and constrained-source checks are
still required. No Arcstream, Kafka Serving or power-loss claim.
