# Assigned-offset coordinator qualification

The current KAS-64 source passes all 27 selected cases on both Native and
Polling, plus both default-parallel all-target matrices: each 29 targets,
815 passes, 0 failures and 4 ignored helper entrypoints exercised by parents.
[The design](../../design/kas-64-assigned-offsets.md) records
owned paths, prerequisites, architecture, admission/refusal rules and reviewed
corrections. This is the one current acceptance map.

Production SQLite catalog authority fixes mapping version 1, bucket count, storage
identities and broker boot incarnation. SHA256 group bytes select the persisted
bucket independently of current local shard placement. Listener work routes to
that bucket's canonical owner/native append actor; SQLite contains no group/offset
journal. Advertised APIs are FindCoordinator v2–3, OffsetCommit v8 and OffsetFetch v7.

| Contract | Decisive source assertions and retained evidence | Current result |
|---|---|---|
| Exact schemas/advertisement | [Protocol literal and coordinator tests](../../../src/protocol/coordinator_tests.rs): dense unknown tags, invalid duplicate tags, empty-topic cursor progress, bounded UTF8 validation; legacy ApiVersions independently asserts all ten tuples and 74/78-byte framing | Both drivers pass |
| Stable bucket/owner/listener and restart authority | [Production bootstrap cases](../../../src/bootstrap/coordinator_tests.rs), `coordinator_two_buckets_two_owners_listener_discovery_and_catalog_restart`: two listeners/two owners, stable production catalog mapping across actual restart | Both drivers pass |
| Atomic eligible vector and original response order | `coordinator_mixed_duplicate_backward_metadata_and_missing_semantics`, configured metadata profile and100-entry/1024-duplicate shared-prefix cases: exact per-occurrence errors, valid siblings, backward updates, stored null/empty and missing sentinels; [LE1/256 ordering regression](../../../src/bootstrap/coordinator.rs) independently encodes/decodes canonical keys | Both drivers pass |
| Exact admission seal and operation/time authority | [Canonical actor tests](../../../src/storage/append/driver/tests.rs): stale roots, real same-version cross-bucket proof and isolated distinct-operation substitution refuse before admission with exact unchanged A/C and paired roots, then valid intent succeeds | Both drivers pass |
| RequireStable, dropped interest, unknown and drain | Actual canonical sync-held cases prove committed queries progress, absent pending keys return 88 only when stable requested, dropped listener interest retains admitted custody, restart recovers committed values; injected synchronization-result EIO gives 15/actual closed outcome with no speculative success and independent bucket progress; shutdown refunds exact pools/counts | Both drivers pass |
| Actual assigned asynchronous client | Pinned Kafka 3.4 Java normal negotiation/defaults/poll: callback absent while actual sync held, exact callback after release, fetch/restart and new-boot commit; [independent wire oracle](../../../tools/consume/assigned_offsets_wire_oracle.py) matches EVERY successful request vector to [strict catalog/native disk oracle](../../../tools/consume/assigned_offsets_oracle.py) | Both drivers pass |
| Bounded CPU/bytes/counts and retained custody | [Reply tests](../../../src/replies/coordinator_tests.rs): 8 MiB concurrent preclaims, cancellation/closed/stale ordinal/wrong thread/duplicate install and exact refunds; count-pressure 14/no pending/same-generation retry; [actual selector tests](../../../src/bootstrap/coordinator_lane_tests.rs):32-slot scan bound, ready-ingress fairness, multiple coalesced child wakes, retained-waker resumption, parked quiescence and last-alias credit retirement | Both drivers pass |
| Integrated regression | Final default-parallel Native/Polling `--no-fail-fast --all-targets` matrices | Both drivers: 29 targets, 815 pass, 0 fail, 4 ignored |

The exact [27-case selection](focused-selection.json) and [bounded runner](run-focused.py)
resolve every name exactly once against the verified artifact, require an actual
single-test pass summary, and preserve every exit/signal/timeout. Current raw
journals are [Native](focused-native-07/outcomes.json) and
[Polling](focused-polling-07/outcomes.json): each 27 passes,0 failures/signals/timeouts.
Focused serial execution does not substitute for the final default-parallel matrix.

[Current provenance](transport-provenance-07.json) binds the reviewed staged boundary,
[616 source/vendor/runtime inputs](transport-source-inputs-07.json), all 145 vendor files,
Java pins, fresh retained artifact and actual fmt/locked all-target check/project
Clippy/test-compilation exits0. The current executable diff hash, excluding docs,
is `fc08a09c519b5417cf61363e9951fa35b8a73d5cac23e889a3573d97cbfe1af5`.
No client, stack, quota, global deadline or CI-parallelism override was used.

Wire evidence survives fixture cleanup under
[Native boot10](focused-native-07/02-wire/boot10/) and
[boot12](focused-native-07/02-wire/boot12/), and
[Polling boot10](focused-polling-07/02-wire/boot10/) and
[boot12](focused-polling-07/02-wire/boot12/).
The bounded transparent observer forwards unchanged frames and correlates by
connection plus correlation ID. Its complete successful commit ledger, including
normal poll/close auto-commits and backward 0, independently determines final
values/versions. Each explicit 17/29 checkpoint vector must occur atomically in one
native command before any later default overwrite. Every native operation equals
the independently persisted catalog boot for that lifetime (2 then3); every segment
header matches production catalog cluster/broker/directory/topic/partition authority.
No-reply outcomes are not silently counted successful. All observer forwarding
threads actually join; capture files retain frame hashes and forwarding outcomes.

## Historical failures and corrections

[Initial structural attempts](structural-attempts.json) and
[correction attempts](correction-attempts.json) preserve failed commands and explicit
early missing raw/source pins. Historical manifests/provenance are immutable;
replaced artifacts are not claimed retained.

* [First advertised freeze](activation-provenance.json): each driver 20/24 passes,
  Java oracle101, injected-sync observation SIGABRT, prefix provisioning101 and
  stale legacy ApiVersions literal101. [Original summary](frozen-inventory-01-summary.json).
* [Wire freeze](wire-provenance-02.json): each driver 23/25 passes; unknown case
  incorrectly expected supervisor failure for actor-local Offline, and prefix16
  physical partitions exceeded unchanged default resources. [Original summary](frozen-inventory-02-summary.json).
* [Third freeze](final-provenance-03.json): each driver 24/25 passes; prefix request
  socket WouldBlock then SIGABRT. [Native rows](focused-native-03/outcomes.json),
  [Polling rows](focused-polling-03/outcomes.json). [Backtrace diagnostic](prefix-backtrace-native03-outcome.json)
  proves the first100-entry request, before duplicate1024 request.
* [Phase diagnostic](prefix-phase-diagnostic04-native-outcome.json), with explicit
  diagnostic environment, also exits134/SIGABRT between duplicate marking and
  canonical-sort completion. Independent source analysis proves a finite-sort,
  owner lost-wake counterexample: an empty-tail scan consumes a coalesced child
  wake. The exact timed diagnostic interleaving remains unproven. The approved
  correction retains a paid owner child-dirty latch through complete bounded
  sweeps; diagnostic-only markers were removed. The subsequent26-case inventories pass; the current27-case selection also covers the
  corrected existing transport oracle.

The prefix fixture retains100 mixed wire keys and1024 duplicate occurrences while
provisioning the existing two-user/two-internal baseline. Source Native handle
accounting proves 16-user+2-internal requires at least 288 items before fixed costs,
exceeding default 256; this does not identify an exact throwing quota or imply a
FileJobs leak. The EIO case injects a synchronization result, not actual kernel EIO.
Actor-local fencing deliberately returns clean task completion after draining;
supervisor failure is a different domain. Unknown writes may still form a qualified
recoverable prefix; the tests do not claim those bytes can never become durable.

## Supported profile and limits

Stored null metadata and empty metadata remain distinct; missing offsets use -1,
epoch -1 and empty metadata. UTF16 length above 4096 or stored UTF8 bytes above
min(configured,frozen 4096) rejects only that entry with 12. Total eligible command
size refusal 28 is distinct from retriable resource pressure 14. Static instance IDs
are unsupported 35, duplicates are per-occurrence42, and epoch below -1 is per-entry 42;
these declared profile differences are explicit rather than exact Kafka parity.

This qualifies assigned commit/fetch, not JoinGroup, transactions, full Flink or
Arcstream execution, user deletion/recreation, physical power loss or arbitrary
protocol versions. Downstream transaction scope remains real. Historical KAS-63
Native abort and KAS-79 age-roll causes remain UNKNOWN. Earlier supplied-authority
child evidence remains historical; current actual catalog-backed assigned-client
restart is established here. Retired-source child artifacts are not used for
current executable proof.

Historical first final matrices are retained in [Native outcome](matrix-native-05-outcome.json)
and [Polling outcome](matrix-polling-05-outcome.json). Both select 627 lib tests,
then abort without a terminal lib summary; 28 other targets complete 192 passes
each. Those original05 logs alone did not name the concurrent abort origin;
the later06 diagnostic and core identify it below. These remain historical
nonpasses with incomplete lib evidence; current complete qualification is bound
to the corrected source and fresh artifact.

[The unchanged-artifact default-parallel diagnostic](lib-default-parallel-native06-diagnostic-outcome.json)
exposes the stale compact-array count in the existing pipelined transport test.
[Exact core metadata/backtrace](lib-default-parallel-native06-core-info.log) binds
SIGABRT to the same panic thread during Broker/Foundation unwinding through
StopSignal and compio Remote::schedule AbortOnPanic. This identifies this delivery's
abort, not the cause of older child UNKNOWNs. The corrected transport test constructs
the entire response independently from the declared ten tuples/ranges and Kafka
schema, including correlation, error, tags, throttle and complete framing. No
production cleanup, operation budget, thread count or assertion was weakened.

## Reproducible audit and raw output custody

[Native final matrix](matrix-native-07-outcome.json) and
[Polling final matrix](matrix-polling-07-outcome.json) record actual exit0 and exact
summary counts. [Qualification history](qualification-history.json) links every
frozen runtime inventory and diagnostic rather than overwriting failures.

From repository root run `python3 docs/evidence/kas-64/verify.py`. The read-only
[audit](verify.py) checks all current source/runtime/vendor and retained-binary
hashes, Java pins, exact selected pass rows, both complete matrix summaries,
independent wire ledgers, raw archive transformations, local links and staged
whitespace. [Its recorded result](verification.json) is produced after final staging.

[Raw-log archive/index](raw-log-archive.json) pins compressed original outputs
and each original SHA256 before presentation cleanup. Only trailing spaces/tabs/CR
at line ends and surplus blank EOF lines are removed from readable `.log` copies;
command/output meaning, exits, counts and all source/artifact pins stay unchanged.
Original outcome journal hashes refer to archived raw bytes; presentation hashes
are separate in the index. Wire frames and executable/oracle inputs are untouched.
