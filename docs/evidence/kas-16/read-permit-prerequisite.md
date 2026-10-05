# KAS-16 preaccepted read prerequisite

Primitive qualification record; this permit does not establish storage visibility,
committed offsets, serving authority, or Kafka Fetch compatibility.

## API and lifetime

`IoAdapter::prepare_read_at(&FileHandle, OwnedBuffer, offset)` returns a
crate-private, noncloneable `ReadPermit`, or the unchanged original allocation and
an admission error. The permit captures the canonical FileCore, opaque identity,
root lifetime through FileCore, helper waiter, fixed ready/FileJobs slot, task
permit, terminal/completion controls and charged representation before acceptance.
Signed positioned extent overflow is refused before dispatch.

`identity()` exposes the captured immutable identity for caller binding;
`execute()` returns the original precharged `Receipt<FileCompletion>`. It obtains
no fresh ordinary credit, metadata alias or file handle. The precharged task is
launched at execution before its first read; this reader boundary permits the
existing charged executor allocation. It shares the adapter's physical FIFO and
authoritative positioned transfer implementation. Read jobs consume no sync pool
occupancy. Dropping a never-executed permit releases unused reservations normally.
Detached receipt interest retains the buffer and descriptor until actual task
completion, then drops the unobserved result. Actual Foundation drain reconciles
all memory and count budgets.

The shared generic transfer seam now distinguishes mutable allocation capacity
from initialized length. `IoOwned` returns `IoBufMut::buf_capacity`; immutable
framed pieces retain their initialized piece length. A short read updates
initialized length, so using that length as the total target would have prematurely
ended continuation. The independent positive-short-read test exercises two
limited real reads, injected raw EINTR, remaining positive bytes and a final real
EOF, preserving the original allocation and reporting the complete known prefix.
The descriptor opcode aliases remain the existing bounded inline SharedFd aliases.

## Qualification

Four tests passed with GNU polling and native drivers:

```sh
cargo test --lib io::read_parts::tests
KASCADA_TEST_DRIVER=native cargo test --lib io::read_parts::tests
cargo test --lib io::
```

All 52 current I/O unit tests also passed with polling after the generic read
capacity correction, including append pieces, publication, shared sync capacity,
positioned write continuations and actual retirement fixtures.

The four read tests check overflow and actual FileJobs pressure preserve pointer/content; unused
permit cancellation; exact captured FileIdentity; short-read/EINTR/EOF offsets and
prefix; zero-length completion; detached-interest buffer/descriptor retention;
and actual supervisor Closing while all remaining Native bytes and FileJobs slots
are occupied. The accepted Closing read reads exact bytes from its pinned file
without new admission. Injected EINTR qualifies retry semantics, not actual
signal-induced kernel interruption.

Source SHA-256 at qualification:

- `src/io.rs`: `f18668d204dd7524c657f2c41598826ba779693e8e8c5c11e693803d70187670`
- `src/io/read_parts.rs`: `f296e1a7f855a91377b64035d3bc2172ae1c56388e654c9d50f140ef8339f7ad`
- `src/io/read_parts/tests.rs`: `6ebb6cd302ced930504976ca8cbe0caf921bb0ad2eb37aa67de51bdb9d4bf80f`

The storage readback caller must independently capture a committed bound, bind
this identity, interpret short EOF against that bound, validate stored native
batches cooperatively, and fence stale authority. Those are separate integration
gates. This record does not claim canonical writer activation or pinned Java
decoding of actual writer outputs.
