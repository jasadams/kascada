# KAS-16 owned epoch prerequisite review

The coordinating agent independently reviewed `epoch_owned.rs` and the extracted
`EpochState`/`step_epoch_change` core in `reducer.rs`, then reran all seven owned
epoch tests on GNU. All passed. The original borrowed reducer remains supported
and uses the same checked transition core.

A pending effect pins the exact projection control, owner token and expected
version, and reserves the new epoch count plus effect/control representation
before IO. Same-C replacement transfers the existing count at full capacity.
After the caller's successful synchronization boundary, application obtains no
fresh admission, including during Closing. Dropping a pending effect or
interrupting an update fences the projection Offline. The crate-private
pre-dispatch cancellation path cannot cancel an effect marked started.

Projection construction preaccepts a supervised retirement task before allocating
slot backing. Initializer/projection Drop transfers the actual allocation to that
lane; it pops at most 128 initialized slots per poll before releasing backing.
Empty initialized slots also retire through the bounded lane. Tests cover partial
initialization, dropped effects, interrupted changes, foreign effects, saturated
admission, count rollback, and zero final memory/count usage after actual joins.
Volatile allocations are not leaked to represent physical uncertainty.

No blocker was found in this prerequisite. It is not an epoch authority issuer or
a synchronized append path: the canonical driver must supply opaque durable
authority, precharge its group operation/IO plan and apply only after actual
same-segment fdatasync. Full KAS-16 engine qualification remains outstanding.

Further review caught an evidence error in the first Closing fixture: subscribing
to and dropping `ctx.stop()` does not request shutdown. That claim was withdrawn.
The corrected fixture now waits for the supervisor's actual `Foundation::close`,
awaits the owner stop signal and asserts both `is_closing()` and rejected ordinary
admission before applying under saturated budgets. Both backends passed the
corrected test; the original borrowed reducer behavior was unchanged.
