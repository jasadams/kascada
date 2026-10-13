# KAS-52: recovered logical append extent and conservative disk charge

User approval on 2026-10-13 authorizes this bounded correction, in addition to
the reviewed receipt runner. Base c53a085eff397492c35686c9f14fb7c24304cd47;
guidance: AGENTS.md, .claude/build-test.md, current L2 ledger, broker ownership,
recovery/truncation and disk contracts. Original runner worktree is untouched.

Plan/invariants before implementation: own src/disk.rs (owned growth only),
src/storage/append.rs (canonical call), focused existing disk/recovery/custody
fixtures, receipt runner/script and its KAS-20 map. WriterState and its frame
context own the sole logical append offset. PhysicalDisk owns exact file identity,
version/claim lineage and conservative physical charge. Witnessed recovery can
shorten observed bytes from322 to320 while retaining322 paid bytes; the next
canonical append must start320, with its whole bounded image credit preaccepted.
No success before sync/publication, no shared mutable ownership or second append
path, no premature refund, and no uncertain write/truncate interpreted as success.

Chosen small boundary: explicit logical start in owned-growth preclaim, separate
logical and charged extents in its existing anchor. Logical start must not exceed
the paid bound. Merge checks immutable file identity, exact charged extent,
ledger/version/predecessor/category and complete donor budget before either merge.
Following claims advance both logical end and conservative paid end. Full group
credit remains reserved; overlapping paid bytes are conservatively overcharged
until ordinary witnessed physical retirement. The canonical actor supplies start
from its validated frame context; the disk ledger never independently derives a
Kafka/logical position. Recovery's existing witnessed shortened metadata and
FramingEnd transfer remain the source of the canonical writer position.

Rejected alternatives: resetting/refunding disk charge on truncate violates the
existing conservative unknown-outcome contract; adding a mutable logical offset
to every physical object duplicates canonical WriterState and broadens unrelated
publication/borrowed-growth paths; bypassing disk growth for already-paid bytes
would split canonical admission and complicate chained speculative claims. No
quota increase or shrink/refund subsystem is needed.

Distribution fit: identities, sole shard custody, writer authority, replay seal
boundary and physical completion remain explicit. Future leadership must supply
qualified recovered custody; local accounting does not create distributed authority.

Evidence: independent short/unsealed tail input, None/LZ4 and both shard owners /
backends; original receipt/hash ledger, fresh append/checkpoint/roll, second actual
process reopen and full retained-source/reducer comparison. Disk tests must prove
pressure/drop refuse without charge changes, exact charged-vs-logical chaining,
identity/stale-claim refusal and no refund after uncertain IO. Run complete selected
both-driver inventories before repairs, fmt/check/Clippy, focused affected tests,
script/observer tooling and final runner. KAS-20 constrained/ENOSPC/fairness remains
separate. Independent review must assess this decision and final failure behavior.
