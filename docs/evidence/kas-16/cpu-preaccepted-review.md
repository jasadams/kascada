# KAS-16 preaccepted CPU framing review

Independent source and failure review by the owned-state prerequisite agent,
2026-10-04. No blocking finding in the source scope below. This review covers
the CPU preparation/membership/dispatch seam and its framing worker, not the
canonical append driver, durable epoch/producer issuance, I/O synchronization,
recovery, producer acknowledgements or Serving activation.

Reviewed source hashes:

| File | SHA-256 |
| --- | --- |
| `src/cpu.rs` | `9f48a2f503201ec541408f96742b35762b3d0b3a05ae0b3e16e1904441e9624c` |
| `src/cpu/framing.rs` | `ed8ccdcedbc70cca22b7bb7ff14beb75e1a4deeb94184966a6f6e0db5309ac0c` |
| `src/cpu/framing/tests.rs` | `92b4b645a3ed0afc543724c8271fb7e15474cda1969068d36d8a99cbaebd3ad9` |

`prepare_framing` allocates the fully charged fixed plan and header backing,
reserves job/completion/receipt ownership, and launches the supervised terminal
watcher before returning its linear permit. Membership staging inspects at most
32 borrowed entries and reserves both byte-growth donors before mutation. An
aborted membership returns the original source and companion and drops both
donors; committing merges them into two fixed completion cells without new
admission. Complete native/activity pairs, unique effect indices, checked offset,
image length and ordinal successor arithmetic are established before commit.

Freezing uses accepted assignment/source binding rather than reopening ordinary
admission. Queue contention, closure and invalid accepted input produce one
terminal failure; they do not return permission to replay speculative effects.
The canonical driver must fence such failures. Dropping an undispatched permit
publishes Cancelled; dropping receipt interest does not cancel dispatched work.
Original source buffers and proofs remain in the actual job until retirement or
move into its successful immutable result. Job and watcher completion controls
retain execution credits through their actual lifetimes.

The worker retains at most 32 data/command frames, 65 immutable pieces and 3080
header bytes. Native output combines a new 93-byte frame/native header with a
read-only view of the original source after byte 61. It does not concatenate or
recompress payloads. Each worker turn is capped at 64 KiB of counted byte work
and 128 counted cells; checksum passes, assignment passes, rolling CRC, SHA and
fixed finalization work each consume their own allowance. The fixed header bound
also accommodates all command encodings, which are smaller than a native prefix.
These are work and retained-layout limits, not latency or throughput guarantees.

Independent GNU reruns passed all 12 framing test entries on each backend:

```text
KASCADA_TEST_DRIVER=polling KASCADA_FRAMING_ORACLE=1 cargo test --lib cpu::framing::tests:: -- --test-threads=1
KASCADA_TEST_DRIVER=native KASCADA_FRAMING_ORACLE=1 cargo test --lib cpu::framing::tests:: -- --test-threads=1
```

The oracle flag was set in both reruns: the host Python oracle actually inspected
the produced none/LZ4 images rather than taking the opt-in test's early return.
Evidence includes actual supervisor Closing with byte/job pools saturated,
unchanged staged inputs under donor pressure, missing companion and successor
overflow refusal, independently bound foreign source rejection, second-source
corruption, abandoned permit retirement and the independent epoch literal.
Concurrent unfinished append/owner integration emitted dead-code warnings; these
runs do not claim repository-wide strict Clippy or final KAS-16 qualification.

Remaining integration prerequisites include a canonical consuming append owner,
complete pre-mutation I/O/disk/effect/reply admission, durable epoch and known-PID
authority, fair sync lane scheduling, FIFO post-sync effect application, fencing
on uncertain writes, and committed bounded readback/recovery evidence. A framed
group is a speculative image and supplies no durability or protocol acceptance
claim on its own.
