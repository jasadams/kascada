# KAS-16 committed readback damage qualification

Controlled corruption fixtures; these are not production truncation APIs or
process/power-loss recovery evidence.

Two independent EOF tests use separate pinned Java none/LZ4 batches and the actual
append actor. They await its successful canonical commit receipt for offsets0..2
and confirm A=D=C=3. Only then does a bounded signal release a host control thread
to open the exact fixed canonical segment and truncate it to
`352 + native_batch_length - 1`, removing the final native byte and subsequent
activity/seal bytes. Synchronous host filesystem operations run outside all shard
threads. The original canonical FileCore remains the actor's file.

The actor's real positioned read therefore cannot return the full committed
native extent. Both tests require `AppendError::Damage`, preserve A=D=C=3 and then
require subsequent readback and flush to return Offline. No successful readback
value is accepted. The host closes its temporary fixture descriptor before
signalling completion. A second bounded retirement handshake proves its charged
LeasedArc gate alias was dropped before the strict resource reconciliation check;
the host thread is also joined before the test returns.

The shared preparation fixture asserts every memory Pool and Count budget is zero
after actual Foundation joins. Persistent physical credits remain conservatively
charged as specified; external fixture mutation/cleanup is not a witnessed
physical-ledger refund.

Passed on both GNU polling and native drivers:

```sh
cargo test --lib storage::append::readback::tests
KASCADA_TEST_DRIVER=native cargo test --lib storage::append::readback::tests
cargo test --lib storage::append::tests::actor_readback_uses_committed_native_bytes_and_fences_actual_corruption -- --exact
KASCADA_TEST_DRIVER=native cargo test --lib storage::append::tests::actor_readback_uses_committed_native_bytes_and_fences_actual_corruption -- --exact
```

Each EOF invocation runs two separate tests. Each corruption invocation runs four
actual media corruption cases: none/LZ4 crossed with native header/body damage.
The coordinator-owned corruption test also checks committed native readback,
Response pressure refusal without changing C, dropped readback interest and flush,
then Damage and Offline after a one-byte canonical positioned overwrite. Header
damage changes the assigned base-offset byte outside native CRC coverage, so the
captured expected-header check is exercised separately from body CRC/record checks.

Reviewer-owned EOF test source SHA256:
`ec6a0808a191a22122af2dc739bb84393ce27945de88b2633036f2b0900bfb6b`.
No root core/readback/actor source was edited by this reviewer.

Global strict Clippy at this checkpoint found no issue in the new EOF tests. It
was blocked by existing staged append-parts unused members, a read-parts trace
MutexGuard lexical scope and an actor test `err().expect()` finding. Those were
reported to their owners; this record does not claim global Clippy green. The
separate [actual disk verification](append-readback-verification.md) records pinned
Java decoding and full-journal seal/digest checks for successful writer outputs.
