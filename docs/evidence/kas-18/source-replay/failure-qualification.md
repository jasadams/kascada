# Accepted metadata failure qualification

Author-owned tests `src/storage/source_replay/failure_tests.rs`, SHA256
`0ee40a7853f5e762c2be4c2c647da40220a0fa712064effd4b5d512b93519c10`.
The parent independently reviewed the complete fixture and assertions after
author qualification. Four focused tests passed each GNU backend. Full logs are
`failure-polling.log` and `failure-native.log`; strict all-target Clippy and final
fmt checks are `failure-clippy.log` and `failure-fmt.log`.

```
KASCADA_TEST_DRIVER=polling cargo test --lib storage::source_replay::failure_tests:: -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib storage::source_replay::failure_tests:: -- --test-threads=1
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The fixture creates a fresh host copy of a real recorded segment header and
imports exactly one canonical rooted FileHandle/disk pair. A separate direct
helper executes real sync_all and waits on a Condvar; its owner-created descriptor
is charged before cloning and its FD credit lasts through actual file disposal.
Its real closure/lease representation is precharged. The owner observes that
helper's actual entry, then polls the paid reader until a real accepted metadata
helper is queued: exactly one helper is running and two are outstanding. This is
an accepted metadata-await witness, not a submitted positioned-read/kernel stall
or general direct-helper capacity qualification.

Fencing closes the exact scope backing while metadata waits. An independently
funded scope is verified to share the reader's backing and refuses with Closed;
the reader itself refuses that fenced scope instead of returning a header fact.
The Closing case uses actual host Foundation.close, verifies the same accepted
scope remains valid after Closing, and drains already accepted metadata. A later
new read admission refuses rather than inventing a complete proof.

Interest loss disposes the actual pinned future at its lexical boundary, then
reader/workspace/file/owner/root requester custody. Reader failure stays sticky.
The descriptor charge is exactly unchanged from its post-dispatch observation;
real queued metadata still holds the original custody. Host drain times out at
20ms while the independent helper remains held. Only release followed by actual
Foundation drain/join establishes retirement and zero memory/count pools. The
fixed failure timeout is10seconds; no configured quota or timeout was enlarged.

Full Native pressure is imposed after reader setup and before its first read.
Actual metadata admission refuses; no helper is dispatched and reader failure
remains sticky. Releasing pressure restores the exact original Native budget.
Each case requires every memory pool and count budget to be zero after actual
join, and independently verifies the original host file bytes unchanged.
Physical disk disposal conservatively forfeits existing-file charge; descriptor
close is not evidence of filesystem removal or a disk refund.

Initial compilation caught tuple disposal trying to move borrowed workspace/file
before reader destruction. Disposal was corrected to sequential reader then
workspace/file drops, preserving API borrow constraints. Clippy caught a useless
drop of a Pin reference; the actual future already dropped at the enclosing
scope boundary, now documented explicitly. Assertions, quotas and semantics were
not weakened.

This slice does not cover an in-progress kernel positioned syscall, helper body
panic, mid-semantic-apply interest loss or power loss. Existing primitive evidence
is not relabelled as those reader tests. Independent combined8/8 runs are recorded
in `independent-{polling,native}.log`; these final combined runs include the
corrected header-only Sealed declaration check and its actual-source regression.
Final source hashes and independent verdict are in `source-review.md`. No resume,
SourceChain/Serving authority, KAS-18 completion or L2 acceptance is claimed.
