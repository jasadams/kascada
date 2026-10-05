# KAS-15: durable empty preparation qualification

Qualified on 2026-10-04, below Serving, after a lifecycle accounting correction.
Further independent review found that conservative disk Drop retained budget
allocations after final runtime retirement. The correction preserves live disk
usage while releasing budget references, and passed independent review and
renewed qualification. The original integration record remains historical
evidence for its exact source freeze.

The canonical consumed-owner path accepts an
opaque grant for the exact durable Preparing intent and returns private prepared
evidence after real file/namespace synchronization. Segment g1 and checkpoint g2
consume the shared burned generation space; L=C=0, sequence0/source position160,
with no invented EpochStart. The issuer actually persists, syncs, reopens and
validates a bounded intent, and is compiled only for tests. Production catalog
issuance/bootstrap remains L3; AuthorityInput and JSON expectations are not grants.

Complete typed encoders, immutable off-owner validation/hash jobs, bounded exact
inventory, preaccepted reconciliation/publication and physical ledgers are
integrated. Unknown files, foreign bytes and missing dependencies fail closed.
Exact-intent recovery preserves published inodes and resumes partial temporaries.
Uncertain mutation fences Offline and retains obligations. Only proven admission
pressure before mutation with no retained physical ledger returns original owner
and grant. Physical credit refunds require exact namespace/actual-close witnesses.

Evidence:

- [Final verification](integration-retirement/verification.json): 272 GNU checks including
  four compile-fail doctests; 25 frozen MUSL artifacts; 268 checks in each of four
  native/polling × 768/1024 MiB runs under one CPU and no network. All 164 relevant
  recursive source/fixture hashes and artifact hashes stay unchanged. Each run
  verifies cgroup limits and owned container removal. Strict Clippy/fmt pass.
- [Disk retirement review](disk-retirement-review.md): exact proof refunds remain
  intact; conservative retirement preserves live capacity without leaking budget
  backing. Five independently rerun lifecycle regressions pass.
- [Ownership/task review](preparation-ownership-review.md),
  [reconciliation review](reconciliation-review.md) and
  [helper refusal review](helper-refusal-review.md): no unresolved blocker.
  Eleven vendor helper tests independently pass.
- [Process-crash evidence](process-crash.md): actual SIGKILL after each of the
  three file namespace barriers, fresh-runtime exact-intent resume, independently
  reopened literal files and unchanged published prefix inodes.
- Five namespace tests cover 15 fixtures: unknown/higher generations, foreign or
  corrupt temporaries, hardlinks, symlinks/directories and three partial resume
  stages. Independent peer review/rerun pass. Thirteen applicable injected file
  barrier failures, delayed completion, lost interest, pressure and zero final
  memory/count leases after actual owner/helper joins also pass.
- [Bounded fixture retry review](bounded-fixture-retry-review.md) records preserved
  assertions and bounded explicit pre-mutation refusal handling. Earlier parallel
  fixture failures remain archived; uncertain mutation and early success cannot
  pass through those retries.
- Independent Python publication/intent oracle: 25 tests pass against complete
  literals, bitwise CRC and hashlib; expectations are test evidence.

Historical [primitive verification](primitives/verification.json) and
[review](primitives-review.md) keep their original freezes. Later changes are
covered by the final integration freeze; historical hashes were not rewritten.

No append/commit, Kafka ACK, production catalog, Arcstream replacement, replication,
tiering or physical power-loss test is claimed. Real synchronization uses the
declared filesystem/device assumptions; process-kill/injected faults are labelled.

```text
cargo test --offline
cargo clippy --offline --all-targets -- -D warnings
cargo fmt --all -- --check
cargo test --offline --target x86_64-unknown-linux-musl --no-run --message-format=json
python3 -m unittest discover -s tools -p test_publication_oracle.py -v
```

Final verification records exact static build/per-run commands, artifact hashes,
logs, container identities, cgroup readbacks and cleanup results.
