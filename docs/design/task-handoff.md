# KAS-15: charged future handoff

TaskPermit remains the owner of task admission. It checks the actual future
size against its precharged maximum and reserves terminal/control overhead
before launching. The executor receives a pinned pointer to that same future;
the allocation is already included in the frame charge and survives until actual
future destruction. Local ownership, cancellation, task count and drain rules
remain the existing ones.

Pin the future before passing it through Compio's generic spawn/queue insertion
layers. Previously the wrapper carried the entire inline future and only boxed
it after the executor started polling. Debug code duplicated large operand
storage at those insertion layers. A GDB trace of initial preparation observed a
roughly 70 KiB wrapper at the executor's Task::new stack overflow. Increasing the
shard stack or weakening the future bound would conceal this unnecessary copying.
Moving the existing charged allocation to handoff gives the executor a small
pointer/control wrapper instead; no new queue, migrating task or extra credit
admission is introduced.

The measured Rust 1.98 Linux outer wrapper is 56 bytes for both a one-byte and
a 70,001-byte future. The pinned executor's header/result, tracked-task metadata
and panic terminal are additional fixed controls. Validate a conservative 1 KiB
minimum terminal envelope for custom profiles, rather than the previous owned
buffer-only floor; the default remains 64 KiB. Every actual handoff asserts its
wrapper fits that fixed envelope. Dynamic future bytes remain separate. The
minimum is tied to the pinned executor/control representation and must be
requalified if those dependencies or features change.

Polling/destruction panic capture and actual join semantics use one common
caught_pinned implementation. Bootstrap uses the same catch mechanism. Required
evidence includes initial preparation on the ordinary debug shard stack, task
size/refusal and panic/drop/drain regressions, independent ownership review and
constrained static native/polling qualification. This note is a design choice,
not a claim that those final checks have already passed.
