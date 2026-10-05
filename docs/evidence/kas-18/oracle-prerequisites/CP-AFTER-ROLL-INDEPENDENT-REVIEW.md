# Independent checkpoint-after-roll oracle review

Reviewed isolated final source2026-10-05, with no main repository edits:

- storage_oracle.py SHA256:3ece82cee011a088e8b6084033a1b503160ff57082140f06ad619727f5654557
- checkpoint_oracle.py SHA256:52c9132f0f68b486e70b6cdda4e6123eed001a91de395c8265b84f312903acc0
- roll_checkpoint_tests.py SHA256:b6811a26308bf726dd79b2856b47dea29c5f5d6b3a85ce96a3fd216ade1ce340

No blocker found in the isolated byte/model-verification scope. The same
checkpoint_publication function retains its prior call shape and stable endpoint
requirements, adds explicit refusal of pendingRoll, and permits the captured
source to be an exact retained Sealed generation. Sealed selection requires actual
complete journals plus independent NativeReferences; bounds alone cannot pass.
Old and new checkpoints both undergo exact source-prefix/reducer verification.

The shared native_inventory_chain implementation permits only the last source
to be exactly its160-byte header without groups. Predecessor identity/generation,
base/C and epoch binding remain checked by the authoritative private replay.
The Active cursor does not synthesize a seal or reset producer/epoch/time history.
Existing native_segment_chain remains strict about every source containing a
complete sealed group. Missing, duplicate, foreign, incomplete and conflicting
physical sources are rejected by exact membership/replay checks. Inventory Sealed
terminal C/sequence/end must equal the actual complete replay, not just upper bounds.

The nine new tests exercise both codec models, exact cached source preservation,
pending refusal, repaired new/old checkpoint hashes and wrong times, header-only
or absent source selection, terminal bound mismatches and lifecycle preservation.
Constructed successor/checkpoint fixtures are explicitly labelled model evidence;
none proves an observed KAS18 broker roll or checkpoint commit.

Executed independently, each exit0:

```text
python3 /tmp/kascada-kas18-oracle/tools/roll_checkpoint_tests.py
  9 tests passed
python3 /tmp/kascada-kas18-oracle/tools/roll_source_tests.py
  14 tests passed
python3 /tmp/kascada-kas18-oracle/tools/storage_oracle.py self-test
  23 tests passed
python3 -m unittest discover -s /tmp/kascada-kas18-oracle/tools -p 'test_*oracle.py' -q
  60 tests passed
python3 /tmp/kascada-kas18-oracle/tools/roll_oracle_tests.py
  19 tests passed
```

The inherited host input limits and explicit decoded replay-cell/group ceilings
remain in effect. Multiple complete-prefix checks are a fixed number of chain
passes, not one preceding-chain replay per inventory row. The host verifier does
not claim exact Python resident-memory budgeting or cooperative actor execution.
Full engine recovery, durable issuance, syscall ordering/fsync and actual process
crash images still require separate canonical writer qualification.
