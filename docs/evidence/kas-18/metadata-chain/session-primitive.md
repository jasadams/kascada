# Inactive fixed metadata publication session

This qualifies the IO primitive, not the engine integration, KAS-18 completion,
Preparing recovery or power-loss durability. The existing semantic owner has not
been migrated from three standalone permits in this slice. The architecture
review and unchanged actual third-roll resource test remain integration gates.

## Source and ownership

The single syscall/transfer path now separates immutable work from retained
PublicationBindings and is shared by old standalone/bundle APIs and the new
closed three-file session. Open/Finish boxes unbox before body execution; six
independent monotonic physical-result slots replace six Completion allocations.
Worker Drop latches terminal before cancelling its inner frame. Independently
tracked custody retains FileCores, paths, lane/sync/job/resources until physical
helper/native retirement. Unconsumed successful Open descriptors are installed
into exact precharged cores before supervised close. The private owner-only
native source loan returns a funded reference only after legal owner disposal.

| Frozen source | SHA-256 |
| --- | --- |
| src/io.rs | 0a8bddfdb29064452e15e5565ca8d89e977053d36b44090848d497aa5aca284b |
| src/io/append_parts.rs | 73a70f643479a6cdae25a0e90f3149b23449ed5302bcf477a248d001de7fe6dd |
| src/io/publication.rs | fc25ac5e3ce20726c2416ce7329c271704f510f002b52a6ae040a2860eef6d0f |
| src/io/publication/session.rs | a25ae6334c15075f99e1d24679674a0ff2e1fc14a14cbbbabd90ee163d1a0e78 |
| src/io/publication/session/physical.rs | 0e26c09a3a248353ee24345274d12921b5af80308bbc39adc0e584d41902fe84 |
| src/io/publication/session/tests.rs | 95229f98ef4c585fc224b5a25746e44aeee0f7c1fd9129477b2bf84d5cd93439 |
| src/io/publication/tests.rs | e4f8298e2501c469e8845277f94a0b56c1e7bd32a4a207a92ef99ed8a3ca20f3 |
| vendor/compio-driver/src/key.rs | 2edb4a058a49daaa60d7ea3e8c55e6a1b378eaff8d12adfb9bce327aa9d25224 |

The parent separately owns FrozenKey completion handoff/startup helper-tail
funding. Its new backing/tail records are not attributed to this session subtotal.

## Commands and results

Run in /home/jason/repos/kascada:

```
KASCADA_TEST_DRIVER=polling cargo test --lib io:: -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib io:: -- --test-threads=1 --nocapture
```

Both exit 0, **68 tests each**, including 11 session entries, 32 unchanged
standalone publication entries, parts/read/continuation regressions. Logs:
`/tmp/kascada-session-all-io-polling.log` and
`/tmp/kascada-session-all-io-native.log`. Three session tests intentionally cause
actual supervised Worker panic and require exactly that supervisor failure; all
other fixtures continue to reject supervisory failures. Every actual Foundation
join ends with zero memory/count budgets, including panic/Closing fixtures.

```
cargo clippy --lib -- -D warnings
```

Exit 0, `/tmp/kascada-session-lib-clippy.log`. Prior all-target strict run exited
0 at `/tmp/kascada-session-final-clippy.log`; a later concurrent root-owned test
revision failed at an unavailable tempfile reference, archived unchanged at
`/tmp/kascada-session-reviewed-clippy.log`. The parent corrected that unrelated
fixture; final all-target rerun is reported separately.

The test build's exact comparable preflight ledger is **92 Native items / 794744
bytes standalone** versus **76 / 538312 session**, each including two predecessor
capabilities and one candidate close observer. IO subtotal is **81→65**, saving
**16 items**, rather than the proposal's 17. Worker outer/inner/custodian inferred
layouts are 48/3080/88 bytes; source carrier48, WriteAt RawOp216, Sync RawOp144.
The test asserts exact item figures and conservation after reversible permit
Drop. Caller identities/disk/task outputs and runtime startup controls are
excluded equally; no claim that this alone fixes whole-engine third-roll pressure.

## Consequential evidence and limits

Tests prove monotonic requested stage progression and parked FIFO release; real
stored bytes/displacement plus exact close witnesses; full and partial preflight
refusal with original buffers/predecessor and unchanged Native accounting; full
Native saturation after acceptance; real host-driven Closing; dropped interest
retains current helper and starts no later stage; injected EIO after actual
write/file sync/rename yields an uncertain artifact/prefix without final state.

Held Open/Finish helper Worker panic retains the semantic requester, path/FD
credits and FIFO until actual helper release, then permits a preaccepted following
publication and actual tracked close/drain. Open leaves its created temporary
without pretending it published. The submitted Source-opcode test witnesses a
real WriteAt **or Sync** guard and driver cancellation/disposal; it does not identify
a specific kernel CQE, blocking backend or kernel stall. Native and helper driver
teardown beyond accepted runtime drain remains conservatively unsupported.

A safe arbitrary semantic Waker synchronously consumes a completed stage,
requests the next stage and registers its next waker; no RefCell/mutex borrow
survives callbacks. Physical wakers are private tracked-task wakers and enqueue
owner work; they are not arbitrary semantic callbacks.

## Subsequent qualification-only adapter snapshot

The parent requested equivalent checkpoint/roll fixture adapters before engine
integration. The final hashes above include checked-index cfg(test)
`fixture_fail(self,index,fault)->Result<Self,IoError>` and
`fixture_pause_after(&mut self,index,boundary,gate)->Result<(),IoError>`. They set
the exact existing shared-body fields; ordinary production code is unchanged.
No new syscall boundary or durability event is invented.

Both GNU11 session reruns pass at the adapter hashes:
`/tmp/kascada-session-fixture-adapter-polling.log` and
`/tmp/kascada-session-fixture-adapter-native.log`. Global all-target strict Clippy
passes at `/tmp/kascada-session-fixture-adapter-clippy.log`; whole-tree format
check passes at `/tmp/kascada-session-final-format.log`. The failed intermediate
root-owned tempfile fixture build remains archived; it is not counted as passing.
