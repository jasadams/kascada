# Persisted snapshot inspection independent review — KAS-18

Reviewed 2026-10-05, source only; no mutation/resume/Serving qualification claim.

- src/storage/snapshot_inspection.rs SHA-256: 6541ec3034078aeaac2dd72e6cf3146c2119ba967dd26c912ba1053a564ed9a9
- src/storage/snapshot_inspection/tests.rs SHA-256: 99bd48b6d119800c12c7e04c321d1d2f1ed87659934b904f7f5df38c187402bd
- docs/design/persisted-snapshot-inspection.md SHA-256: 98a6408e191c272d5713d3db2df56152fb961b4145e81e8dbf3f605454974bb4

No actionable source correctness finding under the documented immutable-inode
contract. Prepare reserves source/result representation, a funded owner scope,
an exact FileCore alias and opaque file identity. The descriptor stays pinned
across actual metadata/read and off-owner CRC, complete borrowed state validation
and whole-image digest. The final accepted-scope check rejects fencing; validate
also checks the live owner's exact ScopeBacking pointer. Buffer, immutable aliases,
CPU/IO operations and representations use existing charged bounded paths. No
snapshot is fabricated on damage or pressure, and no mutation precedes later
read-only admission. Index inspection is explicitly unsupported.

QualifiedSnapshot owns immutable copied bytes, observed metadata and source
identity. It does not retain the source FileCore after inspection, prove the inode
remains unchanged, or select the current canonical state file. Its validate method
confirms accepted current ownership and exact scope, not current namespace
selection. This is consistent with its documented inspection-only boundary. A
future reconciler must separately establish exact persisted-state/catalog/config
binding and actual resynchronization authority. Do not use this result alone as a
Preparing-resume or current-canonical-state witness.

The metadata/read sequence has no second fstat or change detection. Under the
contract, snapshots are immutable inode images and canonical updates use rename;
reading a retained old image is coherent. Concurrent in-place writes or growth
can invalidate that assumption, and a consistent measured prefix need not reveal
later growth. This implementation and its result must not be described as
qualification against concurrent mutable-inode modification. The corruption tests
modify files before inspection and do not supply that evidence.

Observed /tmp/kas18-snapshot-inspection-polling.log reports three passing focused
tests. It covers real preparation state/checkpoint reads, CRC/identity/kind damage,
repaired-CRC malformed fields, trailing bytes, constructor pressure and fencing.
The reviewer ran no additional suites. Closing or dropped inspection during real
metadata/read, multiple links and oversized images are not exercised by these
focused tests. Caller interest loss relies on the existing independently tracked
IO/CPU ownership paths; it is not new cancellation qualification.

The initial review requested independent hashing evidence beyond comparison with
production preparation evidence. The revised test now exports exactly two reader
hashes through a bounded sync_channel(2), after which host-side Python snapshot /
state_control decode the actual post-drain files, check fixed independent identities,
partition and revision, and compare hashlib digests with those returned reader
hashes. The bounded channel cannot block these two sends, and no host filesystem
IO runs on the shard. This resolves the reporting finding. The final native log
/tmp/kas18-snapshot-inspection-native.log reports three passing focused tests;
final polling rerun is owned by the coordinator. Successful shape/CRC/SHA inspection
establishes bounded serialized-image validation, not reducer replay or authoritative
recovery.
