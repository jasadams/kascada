# Duplicate recognition before append admission — KAS-17 prerequisite

Status: correction under qualification, 2026-10-05. The final native GNU run
exposed a strict held-sync duplicate assertion. Independent live inspection and
named-result reproduction established `Cpu(Pressure)` with the original native
source returned: an honest preacceptance refusal, not an early successful receipt.
The actor demanded a new append group before recognizing a producer retry, even
though a duplicate has no new frame, growth, IO or producer activity to commit.
Concurrent native validation could legitimately occupy the two CPU job slots.

The canonical owner now classifies a completed bounded producer lookup with the
existing fixed-five-range `reduce_batch` before requesting an append group. It
checks exact immutable native source, binding, known producer authority and
expiry, and reads projected/committed producer state without allocating an absent
row or advancing A, broker time or reducer state. A duplicate enters the existing
pending-flight or committed-history search; its success still requires the exact
canonical committed group. Pending retries continue to wait for actual sync.

Only a new batch enters the existing sole membership path: group/CPU/IO/growth,
producer effect and complete plans still precede the frontier mutation. Pure
classification and new membership execute on the same owning shard without an
intervening await; membership rechecks source authority and deadline and verifies
the assigned base still matches A. No additional append path, quota increase,
retry loop, fabricated producer state or ACK boundary is introduced. This split
also preserves the same reducer classification for private stage tests and later
recovery; future distributed leadership still binds through the existing authority.

Evidence must include a held actual sync plus pending duplicate under saturated
unused append-plan resources, no successful receipt before sync, exact original
pending/committed retry ranges and unchanged A/time/reducers. Retain new-batch
pressure/source return, ordering, stale authority and full CPU/append regressions.
The qualification fixture must release held IO and publish its failure even when
an assertion panics, allowing real runtime joins instead of trapping the suite.
Independent review and complete frozen GNU/static qualification remain required.
