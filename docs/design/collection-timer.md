# KAS-16 preaccepted collection deadline

Compio-runtime 0.12.6 stores ordinary sleep timers in a `BTreeMap` and creates
their entry on the first poll. Its public timer API cannot retain a dormant,
reusable entry across arm/disarm. Guessing opaque tree-node charges or keeping an
idle far-future sleep would violate canonical append admission.

The narrow local extension leaves ordinary timers unchanged and adds a separate
fixed arena and indexed binary min-heap. Arena allocation reports the exact
checked typed-array layout, metadata and retention payload before allocation.
The broker supplies a real Native lease retained by the arena until its backing
and the last runtime/timer reference actually retire. Actor preparation claims
one dormant arena slot and its actual inline representation before acceptance.
Arming, rearming and disarming change only existing slots/heap indices. Idle slots
contribute no deadline or wakeup. Expiration is latched until rearm/disarm.

Heap operations are logarithmic. Runtime polling processes one reusable
expiration per turn. Heap depth is at
most seven; two comparisons plus a swap visit at most fourteen heap/slot cells
per level, so removal and fixed expiration work stay within 128 cells. Rearm
repairs the existing heap position rather than remove-and-insert. An overdue
remainder contributes a zero next timeout. Each slot embeds one heap index, so
startup initializes a single array of at most 128 typed cells.
The initial arena ceiling is 128 timers per owner, additionally limited by the
configured partition count. This is an explicit earlier admission limit, not a
claim to support every configured partition concurrently. It also bounds startup
initialization and final slot retirement to 128 cells. Collection never allocates
a second timer and arm/poll continue after Closing without ordinary admission.

The wrapper has `prepare(&ShardContext)`, `arm(Instant)`, `disarm()` and
`poll_elapsed(&mut Context)` operations. The canonical actor arms exactly the
oldest accepted member's deadline and polls the same timer beside mailbox and
completion receipts. No idle busy polling or periodic timer task is introduced.

Vendored source: crates.io `compio-runtime` 0.12.6, repository
https://github.com/compio-rs/compio, MIT license. The source provenance and retained
license accompany the local dependency. Only reusable timer storage, its public
capability, and its integration into existing minimum-timeout/expiration handling
are extended; executor, driver and ordinary timer semantics remain unchanged.
