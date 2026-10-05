# Isolated complete-source oracle qualification

All work is staged in `/tmp/kascada-kas18-oracle`; no main source, tests, tools,
fixtures or vendor files were changed. Integrate selectively after KAS17 freeze.

Final owner rerun inspected each independent process exit code: all zero.

| Suite | Entries |
|---|---:|
| `tools/roll_source_tests.py` |14|
| `tools/roll_oracle_tests.py` |19|
| `tools/storage_oracle.py self-test` |23|
| original `test_*oracle.py` discovery |60|

Pinned Java3.4.0 actually decoded newly derived original seq16 none/LZ4 sources
when generating frozen inputs. Original six references and actual g1 journal
images come from KAS17 checkpoint-actor evidence. The constructed g3 journal and
its checkpoint are independent wire/model fixtures, not actual roll commits.
Final outputs include complete reducer state and source SHA256 bindings in
`full-source-verification.json`.

Corrections during independent review: the initial full-source gate did not bind
checkpoint rows/time to the exact source prefix. Added chain-aware prefix replay
and shared existing projection checker, with repaired CRC/hash reproduction and
rolled-source positives/negatives. The later retained-cell cap accidentally touched
legacy stream, causing four NameErrors; removed that unintended line. An earlier
owner statement that all23 old self-tests passed was wrong because its log was not
inspected. Final independent process exits above supersede that statement.

Final storage source455bd85b, checkpointac473bfc, rolld52d2fec, tests80d4d2de.
Full hashes, exact two patches and frozen source manifest are staged alongside.

This qualifies complete byte-source membership, exact checkpoint prefix/reducer,
frame and rolling CRCs and terminal/header/state relations. It does not qualify
producer success, syscall order, fsync, disk ownership, KAS18 actual writer,
production authority, power loss or KAS19 restart activation. Python input limits
and decoded-cell ceilings do not constitute broker scheduling/resource evidence.
