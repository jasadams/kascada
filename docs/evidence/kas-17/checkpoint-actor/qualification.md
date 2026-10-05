# KAS-17 canonical actor checkpoint qualification

Source: `src/storage/append/checkpoint/tests.rs`, SHA256
`9d00cb42d132e91380a00b1bc9296486b20bd31f466d66dcfedab2cbfdd7f635`.
Four entries cover eight actual Foundation fixtures per driver. They passed GNU
polling and native with `KASCADA_CHECKPOINT_ORACLE=1`; independent peer reruns and
source review cover the same final source. The ordinary tests run without Python;
the separate oracle claim requires the explicit host invocation.

The success fixture uses durably issued fixture KnownProducerAuthority for PID42,
the actual canonical actor and actual Kafka none/LZ4 payloads from the pinned Java
vectors. It changes only each client batch's base sequence and corresponding Kafka
CRC. The five ranges are `2147483646..0`, `1..3`, `4..6`, `7..9`, `10..12`, with
assigned offsets0..14, preserving every original byte after the61-byte header.
These are derivative pinned batches through the native actor interface, not a
Kafka network-client compatibility claim or production authority issuer.

Checkpoint3 captures C15/group6. After actual burn-state publication, a fixture
holds the tracked metadata task outside the physical IO FIFO. A sixth real append
commits C18/group7 while that captured snapshot remains immutable. Releasing the
chain produces checkpoint3 with C15; current C remains18. Checkpoint4 uses burned
generation4, state revision5 and checkpoint revision3, with C18 and the latest five
retry ranges. Both producer activity revisions, modular next sequences, epoch7 at
L0, source positions, complete producer/retry rows and CRC/SHA values are checked.
No older checkpoint capture is installed as live producer/append state.

After each success, bounded observation waits for exact physical-ledger totals:
CP3 adds432 bytes/one object plus the sixth source group's growth; CP4 adds another
432 bytes/one object. Replacement state keeps its340-byte footprint only after
both displaced state FileCores actually close. Temporary usage is zero and final
Checkpoint usage is1428 bytes (state340 + CP2 224 + CP3 432 + CP4 432). The original
CP2 and CP3 are intentionally retained. An immediate subsequent metadata request
can receive reversible Pressure while the previous exact-close Retirement phase
is pending; the fixture retries only that typed prepublication busy result with a
fixed32-attempt bound. No uncertain operation is retried.

Separate attached/detached-interest runs hold the final actual directory-sync
boundary and explicitly poll the checkpoint ticket Pending. Dropping the ticket
continues the accepted chain; a subsequent generation4 proves installation was
completed. A preflight run fills the remaining Checkpoint bytes and checks exact
Cpu(Pressure), unchanged frontiers and later generation3/revision3 success.

Three fault runs inject EIO for directory synchronization at burn, checkpoint and
final-state stages. Real temp creation, complete writes, file sync and rename
precede this injected opcode refusal. Each returns no checkpoint success, fences
Offline, preserves committed C3 and retains exactly one/two/three additional
physical objects. Host namespace state and generation high-water agree with the
actual attempted prefix. This is injected-error failure/accounting evidence; it
is not a filesystem-produced errno, device power-loss or restart-recovery test.

All host reads occur after the fixture's actual descriptor retirement and
Foundation joins. The fixture retains the existing strict zero-after-joins checks
for all volatile memory and count budgets. Actual artifacts under `artifacts/`
were exported from the native oracle-on run; caller-owned export paths are never
removed. Checkpoint payload/header and exact state/reference/source checks are
independent literal field checks in the fixture. The host Python checkpoint
oracle independently decodes the actual snapshots and validates committed source,
epoch and producer/retry metadata. Java decoder and stronger independent source
projection verification, where run by the coordinating agent, are separate
artifacts and must be cited as their own evidence. These tests do not establish
Serving, distributed authority, recovery replay, retention or power-loss safety.
