# KAS-5 design evidence

Issue: [KAS-5](https://trakkt.app/issues/KAS-5). Date: 2026-10-03.
The resulting contract is [ownership-metadata.md](../../design/ownership-metadata.md).
This is read-only source research and design review, not a broker experiment or
proof of crash recovery. No reference code was copied; reference checkouts were
not modified.

| Research | Scope and pinned sources |
| --- | --- |
| [Lifecycle](lifecycle-research.md) | Kafka checkout `bec089ce82688e6eec8ec57a8fb04f0aae058bc3`; Redpanda checkout `3cfce474a872090e7c74d14181885f5838c54cf2`; stable identities, SQL catalog alternatives, filesystem publication, create/delete/recreate and orphan handling |
| [Coordinator](coordinator-research.md) | Kafka 3.4.0 `2e1947d240607d53f071f61c875cfffc3fec47fe`; Redpanda v24.3.7 `58938b05ee4c3016e917c0b008e2126c941be111`; pinned classic group/offset schemas, validation, recovery, stable reads and expiry |
| [Routing](routing-research.md) | Kafka 4.1.0 `13f70256db3c994c590e5d262a7cc50b9e973204`; Redpanda checkout above; ownership/epoch separation, ordered pipelining, bounded lifetime, replication/tier handoff |

Newer checkout observations are architectural references, not claims about the
older executable measured in KAS-2 or a wider supported client/API range. KAS-1's
pinned compatibility contract controls the initial wire scope. Source links in
each note resolve to immutable revisions; local historical reads use `git show`
and leave HEAD unchanged.

## SQLite catalog durability notes

The chosen local catalog uses one embedded connection/worker and immutable
published views; it is not an external service or the offset/data hot path.
SQLite's [synchronous documentation](https://www.sqlite.org/pragma.html#pragma_synchronous)
specifies EXTRA's additional containing-directory sync when DELETE-mode journal
removal commits. The implementation must verify effective settings, preserve the
database/hot journal during recovery and qualify its filesystem/VFS assumptions.
[Atomic commit](https://www.sqlite.org/atomiccommit.html) explains SQLite's own
transaction recovery; it does not transact with separate partition files.

[WAL documentation](https://www.sqlite.org/wal.html) describes another local
option requiring checkpoint management and suitable local shared-memory support.
Rollback journaling is selected because one control writer and immutable actor
views do not need concurrent SQL readers. A custom metadata journal or an atomic
snapshot remains an alternative with additional publication/recovery machinery.
No SQLite binding/library version or performance has been qualified by this
design-only ticket; those are pinned and tested before implementation acceptance.

## Validation scope

The contract contains a crash/lifecycle case table and downstream KAS-4/KAS-6
requirements. Independent reviews check invariants and failures, not simulated
compatibility. No implementation tests were added for this document change.
Three final reviews passed after resolving their findings; the contract records
each resolution. [design-audit.json](design-audit.json) records document hashes,
link/whitespace checks, clean reference checkouts and the review scope.
Real crash, filesystem fault, pipelining, slow-reader, group restart and same-name
recreation tests remain mandatory when the corresponding broker paths exist.
