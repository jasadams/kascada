# Independent borrowed checkpoint comparison review

Reviewed source `src/storage/replay_checkpoint.rs` SHA256
`c93d31efe033e671ad32c35ef1777203167714a3f221f26f593bcaef83a35cf2`,
tests `243159ca44ca543edd667b66e5c59ccf0b827a696e67b97014f1b7e429bdbeb1`,
and the Ready-only indexed getter in workspace
`25eab20e5b5eb482af680f85f22bc109b24afba9aabb7a199099a8f168d795df`.
Verdict: clear for this private, borrowed projection-equality prerequisite.
This does not qualify the newly composed source reader or Preparing resume.

The immutable workspace borrow excludes mutation during comparison. Ready-only
access denies Collecting/Applying/Failed projections; indexed producer access is
constant work, not an independent table or an externally injected projection.
The cursor consumes the existing typed codec, requires all seven known fields in
order, checks both array counts and their actual terminal probes, and requires
full typed TLV EOF. Unknown optional extensions are consumed and charged;
unknown required fields and malformed/duplicate tails refuse. Errors and an
unsupported sub32-cell offer latch failure. Finish exposes only a private unit
fact after complete successful EOF.

Producer rows require strict PID order and canonical `from_checkpoint` conversion,
then full ProducerState equality, including every one of the five retry slots.
Epoch rows, L/C, time, supplied SourcePosition and empty coordinator are compared
exactly. Producer rows cost32 cells; other rows, headers and terminal probes cost8
from the same capped128-cell budget. Thus one step admits at most four producer
rows, rather than composing separate independent maxima.

One funding finding was resolved before clearance: the initial declared operands
covered only the cursor and one ProducerState, although conversion and the copied
indexed result can coexist. The final conservative actual-type sum includes both
states, Option state, canonical retry array/iterator/ranges, typed values and
fields, and scalar anchor. It does not rely on optimized copy elimination.
The cursor itself allocates and admits nothing. Its future caller still must
fund the actual execution frame, these operands and immutable payload custody;
the size declaration alone is no funded acceptance or CPU ownership proof.

Independently reran the five tests on both GNU backends:

```
KASCADA_TEST_DRIVER=polling cargo test --lib storage::replay_checkpoint:: -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib storage::replay_checkpoint:: -- --test-threads=1
```

Both passed5/5. Complete independent logs are
`/tmp/kas18-replay-checkpoint-independent-polling.log` and
`/tmp/kas18-replay-checkpoint-independent-native.log`; author final logs and
Clippy/fmt evidence are adjacent to this note. Independently compared both copied
CP7 fixtures byte-for-byte with their recorded current-integrated originals.
The tests compose actual four-generation None/LZ4 journals with framing and
Stored Native validation, compare independently recorded CP payloads, and keep
the checkpoint source on the committed Sealed generation despite its header-only
successor. Tests also cover each required field, each retry slot, producer order,
array terminal garbage/counts, mandatory EOF, optional extensions, sticky failure,
Ready exclusion, nonzero origin time and no new admission under full Checkpoint
pressure. Test-only vectors construct comparison fixtures, not a production seed.

Snapshot envelope CRC/hash/full shape, immutable original-source binding, origin
provenance, actual CPU admission, checkpoint selection and reader lifetime remain
separate prerequisites. SourcePosition is a supplied comparison assumption; no
checkpoint-derived replay seed, physical import, SourceChain authority,
ResumePreparing or Serving grant is produced here. This is not KAS-18 completion
or L2 Arcstream qualification.
