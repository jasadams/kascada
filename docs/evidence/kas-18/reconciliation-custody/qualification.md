# Fresh accounting custody qualification

Private prerequisite only. Caller supplies fresh-process exclusive Nonserving
assignment/root assumptions. No source/namespace/resume authority, ordinary write
permission, recovered actor or Serving entry is emitted. Selected names/classes
are accounting operands; accounting them is not whole-manifest qualification.

Frozen SHA256:

- reconciliation_custody.rs: af192e35b581d4bb3c65e9909513857376cd94f5563b83b98c1546416f2b5063.
- child tests: 2f31563e48c9b1c140359ab93802011bbb6eecac18df5329f99898882b846a54.
- storage/mod.rs: d109c3a5242d9ace0dc3b750e4fbc1ff659b51277c219c503bc60f18784b095d
  (only private hook added to the preceding source/comparison hooks).

Nine focused tests passed each GNU backend. Strict all-target Clippy/fmt green.
Independent source review is clear in [source-review.md](source-review.md),
SHAaaf09094c8c0ac034fcbfba591e88e8758e50ecb7bc34dd7cf487a93320f0495;
its nine focused tests also passed independently on both GNU backends. Logs adjacent; commands:

```
KASCADA_TEST_DRIVER=polling cargo test --lib storage::reconciliation_custody:: -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib storage::reconciliation_custody:: -- --test-threads=1 --nocapture
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Host fixtures are created before the runtime/root acquisition; none is imported
from a live actor or initial preparer. Canonical state is copied from the recorded
actual None multiroll state in current-integrated/multiroll-polling. The host creates
two simple additional regular byte files for accounting-only classification.
The tests do not claim their content is a valid journal or checkpoint.

Tests import state exactly once, inspect its original pair, and populate the same
funded backing through the qualified snapshot/identity/metadata gate. Observed
length/nlink/device/inode match independent host metadata. Typed index aliases
borrow the identical pair; a foreign custody key refuses. After custody disposal
and bounded actual task retirement, disk usage stays charged: closing descriptors
is not removal. Foundation fixtures enforce actual root/FD/memory/task joins.

Pressure tests return the exact healthy owner before any open, then retry it.
Disk pressure after opening the next selected file leaves that unresolved handle
and measured metadata retained alongside the prior charged state. Missing file,
invalid/same-state/unsorted selections, symlink, directory and real hardlink all
refuse without losing the prior retained ledger. Entered import cancellation is
sticky and its accepted IO retires. Partial table-copy cancellation exposes16
copied cells before its first yield and delegates paid backing disposal to the
preaccepted retirement task. The full645-name table can be copied with remaining
Checkpoint memory held, without opening or charging the remaining files.

Actual test-build Entry584 bytes; configured645-cell backing plus fixed owned
representations/refusal uses377728 Checkpoint bytes. FileMetadata32 bytes,
retirement Payload368 and private retirement task future824 bytes. LeasedArc
control/reference, scope/directory aliases and tracked task resources are also
preclaimed through their existing exact APIs. Each import/selection PaidRun
charges its inferred full frame; caller tracked-task execution is separate.
No claim that645 simultaneously imported files fit Native/FD/disk quotas.

Fresh full source replay, namespace selection/provenance, all-file resync,
linear ResumePreparing and remaining publication are still unfinished integration.

Independent review found that fixed quanta did not declare a supported minimum
profile. The corrected constructor refuses byte1/cell1 before allocations,
retirement task or import open and returns the healthy original owner. The ninth
test covers both modes with unchanged Checkpoint and zero disk usage. Final nine
cases reran both GNU and strict checks on that correction. Cancellation qualifies
an entered open with eventual actual joins; it does not claim a held syscall,
Closing or actual importer panic fixture.
