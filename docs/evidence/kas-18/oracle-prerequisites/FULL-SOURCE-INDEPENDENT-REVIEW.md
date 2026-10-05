# Independent full-source review — KAS-18 prerequisite

Reviewed 2026-10-05; this is isolated oracle evidence, not actual roll writer,
syscall ordering, fsync, crash recovery or power-loss qualification. Main repository
source/tools/tests were not changed by this review.

Reviewed source SHA256:

- storage_oracle.py: a1b3639ecd54792e0c6fa0d54b2818c3c98017a0e15fe0d77529ae2fd4aca6bb
- roll_oracle.py: d52d2fecf7cfd8deaedd3c149cd60e30d2bd1c250b6b25e507aba2a150b00167
- roll_source_tests.py: 5cba4216c205b36073b7065e1efdbba00a8987dc17965a19965ad91576131062

Executed independently:

```text
python3 /tmp/kascada-kas18-oracle/tools/roll_source_tests.py
  11 tests passed
python3 -m unittest discover -s /tmp/kascada-kas18-oracle/tools -p 'test_*oracle.py' -q
  60 tests passed
python3 /tmp/kascada-kas18-oracle/tools/storage_oracle.py self-test
  23 tests passed
```

The shared private replay routine preserves fresh-only native_stream behavior and
rejects a standalone rolled source. Successors inherit producer retries/activity,
durable broker time, epoch projection and global group sequence exclusively from
the preceding complete replay. Physical ordinal and previous seal-end reset to
0/160, while identity, predecessor generation/C, base and epoch constraints bind
each successor. Native content remains qualified against exact independent source
bytes; command pairing, frame CRC and rolling CRC remain authoritative. Retained
source membership and sealed terminal anchors are checked in exact inventory order.

## Blocking checkpoint-source gap

The full-source gate currently checks a checkpoint's complete SHA and scalar
reference, retained source membership and loose terminal bounds. It does not check
the checkpoint's exact source prefix seal and full reducer projection. A corrupt
but self-consistent checkpoint can therefore pass this stronger gate.

Executed reproduction: take first_args(), set checkpoint's last broker-time i64
from0 to1, repair payload/header CRCs, update the complete checkpoint SHA in all
three state field5 references and repair their CRCs. The full-source gate accepted
time1. Existing checkpoint_oracle.verify_source against the same fresh journal
rejected it with `checkpoint complete replay projection`.

Required correction: exact source-prefix replay using the complete preceding
segment state when the checkpoint is anchored in a successor. Check identity,
generation, exact C/group/position, producers/all retry rows/activity, epoch
projection, broker time and empty coordinator. No checkpoint state may seed its
own verification. Add repaired CRC/hash negatives plus a positive successor-source
checkpoint; calling fresh-only verify_source alone cannot validate a rolled anchor.

## Host resource scope

The 512-journal/32-MiB aggregate input limits are explicit and checked before replay.
They do not imply a32-MiB resident-memory limit: the result retains a deep-copied
producer/epoch projection per segment. A worst-case retained output may contain
512 projections of4096 producers, each with up to5 retry dictionaries, even if
small later journal segments merely preserve those rows. Document this separate
amplification, or enforce a decoded replay-cell ceiling before each retained copy.
The helper is host-side and must not be described as a bounded owner/CPU actor job.

The tests and documentation must distinguish actual KAS17 g1 images from constructed
successor model fixtures. Independent Java evidence remains separate from Python
reducer verification. No complete KAS18 roll commit has been observed here.

Review outcome: prerequisite blocked on exact checkpoint source qualification.
The existing compatibility suites passed; that does not close the identified gap.

## Corrected CP delta review

Subsequent frozen sources reviewed independently:

- storage_oracle.py: 9f8792138bf37ab938700f50f741f9547a1c5a95f8ae382d4ac51215b996c3d2
- checkpoint_oracle.py: ac473bfcb7fb78e61d16850abe4d052fb0cc6eb5548ba6dd85e6238c36f84436
- roll_oracle.py: d52d2fecf7cfd8deaedd3c149cd60e30d2bd1c250b6b25e507aba2a150b00167
- roll_source_tests.py: 80d4d2de17151c3d602c2b046b36f7817993f72386433032976244beef1191a7

Exact chain-prefix replay now seeds only from preceding complete journals and
shares the existing checkpoint projection checker. Full roll qualification
invokes it unconditionally. Positive rolled-source CP coverage preserves inherited
rows, epochs and time; repaired CP/hash and non-seal position negatives close the
original gap. Retained replay cells and per-source groups now have explicit host
ceilings, with decoded object amplification separately documented.

Independent rerun:14 source tests,60 discovery tests and19 roll tests passed.
However, storage self-test23 had4 errors: the legacy stream(data) function at
line541 references undefined group_limit. This native-only bound was accidentally
inserted into the compatibility decoder. The owner was notified; corrected source
and actual self-test rerun are required before integration clearance. Earlier
reported23 green does not describe this frozen source.

## Final corrected delta clearance

The sole final source delta removes the unintended native-only group bound from
legacy stream(data); the shared native decoder still enforces it. Final
storage_oracle.py SHA256 is
455bd85b58f69ef559c440bd14723f5c1201e8120840cd7824ed6f8ab20bf7af.
Other corrected-delta source hashes above are unchanged. Independent final rerun
passed23 storage self-tests and14 full-source tests (exit0). The previously passed
60 discovery and19 roll suites cover unchanged code apart from that corrected
legacy line; the implementation owner additionally reran all four suites exit0.

No remaining blocker was found in this isolated oracle prerequisite. The original
checkpoint gap and accidentally introduced decoder regression are closed. The
failed frozen intermediate remains recorded above. This clearance covers byte
verification and compatibility only, not an actual KAS18 roll writer or recovery.
