# KAS-16 CPU framing independent review

Read-only review of the speculative framing primitive found no blocker within
its declared scope. Reviewed source SHA256:

- `src/cpu.rs`: `a92b19e3fc791642b31ad0b0aed512d219e5509005c9c77133eda770383f9aa2`
- `src/cpu/framing.rs`: `cd0d76de582ddc505ed5502077d08d629f6e92aa608fcd7b4b4960a40200de59`
- `src/cpu/framing/tests.rs`: `235205c420392db2e6acc6010db47d3f2fbced0618a9a59c51c8ca3b44287548`

The opaque input retains every original ValidatedNative, selected SharedBuffer
range, immutable admission scope and credit. Preparation, dispatch and accepted
completion validate exact scope backing identity and current execution/root/route
binding. Native base offsets advance the exclusive frontier with checked
arithmetic. Idempotent natives require an immediately adjacent activity command
with matching PID, epoch, base/last offsets and effect index. Orphan activities,
repeated effect indices and holes in the fixed frame prefix refuse. EpochStart
is a standalone group tied to the context's epoch/frontier.

Each native frame constructs a fresh assignment cursor. That cursor checks the
original61-byte header against its qualified summary and independently recomputes
the original CRC before emitting an assigned header. Compressed source bytes
remain the exact readonly source[61..] view. The source is neither copied into
the header allocation nor recompressed. Private second-source corruption tests
show that the worker does not accidentally reuse the first source's qualification.

Frame CRC excludes the checksum field; the worker inserts that checksum before
visiting the complete frame for rolling CRC. The final seal records that rolling
CRC and exact context, position and count, then receives its own frame CRC. The
seal is excluded from rolling CRC and included in the final whole-image SHA256.
The CPU result remains a speculative immutable image, without write/sync/commit
authority or successful acknowledgement semantics.

The plan has32 fixed frame entries,65 fixed pieces and3080 header/seal bytes.
Only fixed metadata/header work runs during preparation; payload visits occur on
the CPU worker. The stepping wrapper caps each turn at65536 byte work and128
fixed-cell work. Assignment charges both original and assigned CRC passes;
frame CRC, rolling CRC and SHA consume separate budgets. Header copying,
command/seal encoding and SHA finalization reserve fixed byte work. Cursor state
persists between turns. The accepted CPU job also charges its retained group
representation against its existing local quota and keeps sources/credits through
actual worker retirement when receipt interest is dropped. Cooperative owner-side
framing refuses with OffloadRequired.

Independently ran on the GNU host:

```sh
KASCADA_FRAMING_ORACLE=1 cargo test --lib cpu::framing::tests
```

All seven current tests passed. They cover original none/LZ4 pointers and bytes,
frame/seal CRC and SHA,32 frames, a legal oversized native with many worker yields,
missing companions, header/dispatch pressure preserving original input, foreign
claim scope, dropped interest, second-source corruption, and actual framed output
accepted by the independent Python native-stream oracle.

Remaining integration requirements are explicit: acquire collection/header/CPU
dispatch resources before canonical collection mutation; build activity revision
and broker-time values from exact owner reducer effects; preserve ordered physical
write/sync retirement and immutable piece ownership in I/O. Structural companion
matching does not establish producer-state authority. Python acceptance does not
decode Kafka records itself; pinned Java decoding of extracted framed batches is
a separate gate. These primitive tests do not establish a canonical append writer,
process/power-loss durability, Kafka ACKs or full compatibility.
