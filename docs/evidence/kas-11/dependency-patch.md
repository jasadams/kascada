# F5 Compio observation delta

The existing pinned Compio 0.19.2 / vendored compio-driver 0.12.5 arrangement
remains; there is no dependency-version change. The retained KAS-10
[patch evidence](../kas-10/dependency-patch.md) describes owned close and capacity
notification. F5 adds fixed helper-pool observations and a lifecycle failure hook
in `vendor/compio-driver/src/asyncify.rs`.

Queue handoff, running and outstanding counts share bounded pool control with
actual dispatch/worker transitions. Refusal leaves the original job owned by its
caller. Observations are fixed counters, not event histories. Releasing an
observer's control lock signals capacity waiters, because a concurrent dispatch
can legitimately refuse while that lock is occupied. This prevents observation
from stranding an otherwise idle retained close job. Measurement introduces
synchronization and notifications; it is not zero-overhead tracing.

A helper panic closes foundation admission promptly. Finite accepted helper work
still drains, and the joined owner report publishes whole-lifetime helper peaks.
Unknown kernel completion remains a failure/retained-ownership boundary, without
fabricated success or automatic mutation retries. Linux native/polling are the
qualified targets; source/backend selection alone does not prove the physical
backend used by every opcode.

Five private helper regressions and package/source hashes are recorded in
[helper-private-tests.json](helper-private-tests.json). They use the original
vendored standalone lock, whose dependency scope differs from the root lock;
they supplement the root GNU/MUSL and capped-container tests. The temporary
standalone target was removed and the vendored manifest/lock were unchanged.
