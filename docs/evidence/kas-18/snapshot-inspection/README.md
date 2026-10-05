# Persisted snapshot inspection prerequisite — KAS-18

Three focused tests pass on both GNU polling and native backends (2026-10-05).
All-target Clippy with warnings denied passes. Source bindings and complete logs
are retained here; independent review is in ../metadata-chain/snapshot-inspection-review.md.
This is an inactive read-only prerequisite, not integrated Preparing reconciliation.

Actual canonical prepared state/checkpoint files are read through pinned owned IO,
then checked with existing bounded off-owner payload CRC, full borrowed state-shape
validation and whole-image SHA. After Foundation drain, an independent Python
snapshot/state decoder verifies actual files and hashlib digests against exactly
two returned hashes transferred through a bounded channel. Test files are temporary
and removed after each fixture; these logs are not a frozen crash-image archive.

Six real preinspection damage cases reject header CRC, payload CRC, wrong identity,
malformed fields with repaired CRCs, trailing bytes and wrong kind. Full Checkpoint
pool pressure before preparation and after metadata-stage admission refuses without
an image result and refunds reader credits. Fencing rejects both previously inspected
evidence and an admitted but unexecuted inspection. Index inspection is unsupported.

The result establishes copied serialized-image integrity and exact owner/source
binding under the immutable snapshot inode contract. It does not prove current
canonical namespace selection, source-chain replay, resynchronization, disk import,
recovered reducers, ResumePreparing permission or Kafka Serving. Concurrent in-place
inode mutation is outside that contract. Closing/drop during a real held metadata/read,
multiple links and oversized-image paths remain unqualified by this focused suite.
No restart, SIGKILL, power-loss or whole-L2 claim follows from these checks.
