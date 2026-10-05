# KAS-16 preaccepted append-parts I/O prerequisite

Source hashes at primitive qualification:

- `src/io.rs`: `7be8ccf9b204b56c6068bf3bdd9c670649099de579946127f65687b939de5256`
- `src/io/append_parts.rs`: `6fe7dba0c149b1b9f4dd76b0d4b3b8ce12cffbbd99e92ed9ad6dbd7b8c542d73`
- `src/io/append_parts/tests.rs`: `a197695831a0eec332a7243b3f4996ad4be0a9b9d6629d1a86c81d516ec74433`

The complete task/control/ready representation is allocated during preflight.
The parked task waits outside the authoritative FIFO, with no active sync lane.
Transactional extent donors refund on Drop before membership commit. Bind refuses
with the original builder and immutable group unchanged; execute only moves the
payload into its precharged ready cell and wakes its existing task. Scope/root/
exact FileCore identity is checked again after FIFO entry. Retirement while queued
returns a zero-prefix Binding error and retains the complete image.

The whole FramedGroup remains owned by the write-only IoBuf through each actual
positioned piece and short suffix. It exposes no IoBufMut and concatenates no
payload. Owned mutable buffers and readonly writes use the same generic authoritative
continuation loop, including bounded raw EINTR, suffix advancement and opaque
helper-never-dispatched retry. Native sources retain exact original pointers and
compressed bytes. The seal is the last piece, followed by same-file fdatasync.
Terminal output retains image, identity, completed prefix and failing stage.

All existing sync/publication/reconciliation paths share the startup sync-capacity
pool. SyncJobs budget usage represents owned capacity throughout IoAdapter lifetime;
sync_capacity and sync_active separately report scheduling occupancy. Ready jobs
are bounded by actual FileJobs slots. Existing tests were updated by the coordinator
to preserve pre-mutation pressure/refusal/source conservation against that changed
contract, including startup pool exhaustion. The current physical FIFO serializes
complete jobs: active occupancy peaks at one, within the configured default two.
This is the explicit F5 physical serialization limit, not parallel media evidence.

Passed on the GNU host:

```sh
cargo test --lib io::append_parts::tests
KASCADA_TEST_DRIVER=native cargo test --lib io::append_parts::tests
cargo test --lib io::
cargo test --test io_contract --test storage_root
```

All nine append tests passed with polling and native drivers; all48 current I/O
unit tests passed with polling; all eight external I/O contract and six storage-root
tests passed after the coordinator updated the shared-pool accounting contract.
Fixtures independently read actual files, check
retained source pointers/bytes, observe exact partial prefixes and failing stages,
test cancelled parked builders, dropped receipt interest, catalog FIFO progress,
foreign canonical scopes and bindings retired while queued. The actual supervisor
Closing test saturates remaining Native/Validation bytes and FileJobs slots before
binding/execution; accepted writes and synchronization still complete. Fixture
drain checks actual retirement of all memory pools and count budgets.

Controlled EINTR/EIO and synchronization error fixtures are labelled injections.
Positive limited steps execute real positioned writes. Injected sync EINTR is
terminal; it does not establish signal-induced kernel interruption. Receipt-owned
polling is exercised through actual completion and subsequent Consumed refusal,
using the same polling helper as the public borrowed Wait.

This evidence does not activate the canonical writer, establish producer-effect
publication, Kafka ACKs, distributed authority or process/power-loss recovery.
Pinned Java decoding of actual writer outputs and the final constrained integration
matrix remain separate gates. Global strict Clippy during concurrent prerequisite
integration was blocked by unused staged primitives/actor code and unrelated
draft findings; it is not claimed green here. The later read-permit prerequisite
corrected mutable-read length handling in the shared generic positioned transfer
seam; its evidence separately records the new `src/io.rs` hash and qualification.
