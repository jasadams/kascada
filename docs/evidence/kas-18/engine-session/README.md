# KAS-18 canonical session integration — in progress

The sole metadata chain now requests stages individually from the qualified fixed
IO session, preserving scope/domain/identity/disk and physical barrier checks.
The checkpoint/roll producers preclaim that session directly. Supported physical
I/O still uses the shared canonical publication implementation.

Nine checkpoint checks and four actual roll-trigger checks pass on each GNU
backend. They include actual process-kill images, uncertain fault results,
Closing and actor/task panic. Missing accepted metadata task outcomes now report
Offline deterministically, preserving supervisor panic diagnostics; reversible
preflight pressure classification is unchanged. Strict all-target Clippy passes.

The unchanged actual multiroll test FAILS on each backend: third roll from
writer generation5 refuses before intent, after bounded reversible retries.
GDB records Native used256/request1/limit256 at prospective close observation.
No quotas, retry deadlines or expected outcomes were weakened. This is preserved
failed qualification, not evidence of usable repeated rolling. The passing
checkpoint/trigger source hashes include the subsequent iterator-only Clippy
correction; the failed multiroll/GDB logs precede that correction.

Primitive source/layout and review are recorded separately in
../metadata-chain/session-primitive.md and session-review.md. These checks do not
qualify Preparing resume, full recovery, roll crash boundaries, constrained
MUSL source freeze, Kafka Serving or Arcstream replacement.
