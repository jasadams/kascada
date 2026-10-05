# KAS-15 bounded qualification caller retry review

Independent narrow source review of `src/storage/preparation/tests.rs`, SHA256
`c552580efcf88288ae83268ccfcb1aa95636e729047a4a95b06c538b9ff02b20`.
No source edits were made by this reviewer. This updates the test caller evidence,
not production engine behavior or the final qualification status.

The archived `prequalification-parallel-failure.txt` records 74/76 passing with
two tests expecting Offline before reaching their intended publication/damage
checks; actual phase was Nonserving. The archive alone does not print the exact
pressure subtype. `prequalification-gate-pressure-failure.txt` records 75/76
passing with the held-barrier fixture timing out before its gate. Both failures
remain visible rather than being discarded as passing durability evidence.

`executed()` has at most four attempts. It retries only when the engine's opaque
`PreparationFailure::into_refusal()` returns original ownership. The production
classification requires no mutation started, no retained normal/orphan physical
ledgers, and an explicit admission-pressure error. Damage, stale authority,
mutated/unknown publication and retained physical obligations are not reversible.
The helper reconstructs the same owner and exact grant and reapplies the same
fault and pause. Exhausted pressure fails the test. Nonreversible failures return
unchanged to the original Offline and Publication/Damage assertions. The explicit
CPU-pressure test still directly observes and verifies refusal without this helper.

`at_gate()` also has at most four attempts and a finite per-attempt deadline. It
polls the real receipt while waiting for physical gate entry. Success before gate
entry is an explicit test failure; terminal uncertainty fails; only the same
engine-proven pre-mutation refusal can reconstruct the exact owner/grant/pause.
Each temporary receipt waiter is dropped before another is obtained, preserving
the single-waiter/result contract and keeping receipt interest alive. Once the
actual gate enters, the original receipt returns to the test. The original
Pending assertion, saturated Native budget after write, actual durable completion,
lost-interest accepted work and exact disk accounting assertions remain intact.

No test acceptance condition was relaxed to allow pressure, damage, early receipt,
unknown mutation or missing barriers to pass. These are bounded fixture caller
backpressure corrections; they are not automatic retries of failed mutations or
an unbounded production admission queue. No blocker was found in this scope.
The coordinator's full GNU/MUSL qualification is required independently; this
source review does not claim that final execution matrix has passed.
