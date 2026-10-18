# Assigned-offset coordinator qualification

The current KAS-64 source passes all 63 selected cases on both Native and
Polling, plus both default-parallel all-target matrices: each 29 targets,
818 passes, 0 failures and 4 ignored helper entrypoints exercised by parents.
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
| Integrated regression | Final default-parallel Native/Polling `--no-fail-fast --all-targets` matrices | Both drivers: 29 targets, 818 pass, 0 fail, 4 ignored |

The exact [63-case repair selection](idle-repair-selection-09.json) and [bounded runner](run-idle-repair.py)
resolve every name exactly once against the verified artifact, require an actual
single-test pass summary, and preserve every exit/signal/timeout. Current raw
journals are [Native](idle-repair-focused-native-09/outcomes.json) and
[Polling](idle-repair-focused-polling-09/outcomes.json): each 63 passes,0 failures/signals/timeouts.
Focused serial execution does not substitute for the final default-parallel matrix.

[Current provenance](idle-repair-provenance-09.json) binds the reviewed staged boundary,
[618 source/vendor/runtime inputs](idle-repair-source-inputs-09.json), all 145 vendor files,
Java pins, fresh retained artifact and actual fmt/locked all-target check/project
Clippy/test-compilation exits0. The reviewed executable repair delta hash against `31ed41c`, excluding docs,
is `e1426c4063c062c17dd2f6c667680d27217ce25a1595eb528625023e9515baea`.
No client, stack, quota, global deadline or CI-parallelism override was used.

Wire evidence survives fixture cleanup under
[Native boot10](idle-repair-focused-native-09/02-wire/boot10/) and
[boot12](idle-repair-focused-native-09/02-wire/boot12/), and
[Polling boot10](idle-repair-focused-polling-09/02-wire/boot10/) and
[boot12](idle-repair-focused-polling-09/02-wire/boot12/).
The bounded transparent observer forwards unchanged frames and correlates by
connection plus correlation ID. Its complete successful commit ledger, including
normal poll/close auto-commits and backward 0, independently determines final
values/versions. Each explicit 17/29 checkpoint vector must occur atomically in one
native command before any later default overwrite. Every native operation equals
the independently persisted catalog boot for that lifetime (2 then3); every segment
header matches production catalog cluster/broker/directory/topic/partition authority.
No-reply outcomes are not silently counted successful. All observer forwarding
threads actually join; capture files retain frame hashes and forwarding outcomes.

## CI49 and bounded idle-capacity correction

[CI39097573384 raw failure](ci-39097573384-failed-raw.log) records the actual
age-roll assertion failure (622 passed,1 failed,4 ignored; other targets not run).
The original assertion discarded Python probe output, so that CI failure's cause
remains UNKNOWN. The unchanged-artifact [isolated observer](age-roll-observer-ci49/outcome.json)
and [default-parallel observer](age-roll-observer-ci49-lib-context/outcome.json)
both passed and observed valid state progressing from active generation 1 to 3.
These are nonreproductions, not proof of the CI cause. The preserved
[harness history](age-roll-harness-history.json) binds the exact original inputs.

A separate source counterexample and controlled real-driver experiment establish
an idle-liveness defect: reversible prepublication capacity refusal parked a due
roll permanently after its lease was refunded unless external work arrived.
[Both original RED outcomes](idle-red-outcomes-08.json) are actual101,0 passed,
1 failed without signals/timeouts. Exact pressure and first-roll retirement
witnesses passed; independent physical state remained at two sources after idle
refund. Clean shutdown and all pool/count refunds completed before the oracle.

The reviewed correction reuses the existing roll deadline for one attempt per
second only after reversible capacity refusal. Both structural inventory ceilings,
Closed/Invalid/NotReady and coordinator no-anchor/no-progress parks stay disarmed;
Stop and terminal unknown fencing cancel retry. No new queue/resource watcher or
append path exists. The unchanged RED case, sustained-pressure cadence/refund,
Stop-held no-successor, original external-work path, epoch-only dormant behavior,
snapshot cancellation/unknown custody and original27 assigned-offset cases all
pass on both drivers. [Real physical exports](idle-repair-focused-native-09/)
retain the strict state/checkpoint/native oracle results. The producer assertion
keeps its existing deadline and active>1 condition; failure-only diagnostics now
retain last probe output/status, elapsed attempts and child liveness.

Current artifact is `21008e3f76e6b8d6f3e2a8a885ebdd6079456386e8cd2510d8ed800f89e0e1fe`.
Original07 artifact55bd and RED08 artifact6e85 were replaced; their manifests and
captured evidence remain historical, not claims that those binaries are retained.
The original [27-case delivery](transport-provenance-07.json) and both
[Native07](matrix-native-07-outcome.json)/[Polling07](matrix-polling-07-outcome.json)
815-pass matrices remain preserved.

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

[Native final matrix](idle-repair-matrix-native-09-outcome.json) and
[Polling final matrix](idle-repair-matrix-polling-09-outcome.json) record actual exit0 and exact
summary counts. [Qualification history](qualification-history.json) links every
frozen runtime inventory and diagnostic rather than overwriting failures.

From repository root run `python3 docs/evidence/kas-64/verify.py`. The read-only
[audit](verify.py) checks all current source/runtime/vendor and retained-binary
hashes, Java pins, exact selected pass rows, both complete matrix summaries,
independent wire ledgers, raw archive transformations, local links and staged
whitespace. [Its recorded result](verification.json) is produced after final staging.

[Original raw-log archive/index](raw-log-archive.json) and separate
[CI-repair raw archive/index](idle-repair-raw-log-archive-09.json) pin compressed original outputs
and each original SHA256 before presentation cleanup. Only trailing spaces/tabs/CR
at line ends and surplus blank EOF lines are removed from readable `.log` copies;
command/output meaning, exits, counts and all source/artifact pins stay unchanged.
Original outcome journal hashes refer to archived raw bytes; presentation hashes
are separate in the index. Wire frames and executable/oracle inputs are untouched.
