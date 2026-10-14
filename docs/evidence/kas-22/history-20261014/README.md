# KAS-22 qualification: blocked, not accepted

Base: `0d6b820b76ba364ad0a2ba72a4d9497563c1e3af`. No production
source changed. The enhanced actual Kafka3.4 Java fixture and evidence are
preserved for independent blocker review; no successful PR/CI handoff is claimed.
[Plan](plan.md), [queued inventory](inventory.json), [independent completion
inventory](direct-initial-inventory.json), and [provenance](manifest.json) record
owned scope, commands, actual exits, counts and exact input/artifact hashes.

The pinned dependencies are the shared three SHA-verified Java artifacts. Runtime
was OpenJDK25.0.3 (the repository requires17+). The existing bootstrap harness
verifies artifact hashes before starting the broker. `Fetch.java` now adds actual
non-idempotent Java None/LZ4 Produce to partition1, while unchanged independent
Java-generated native wire batches seed partition0. Both partitions have different
canonical shard owners. The fixture validates exact producer ACK offsets0–5,
keys/values/nulls/empties, unsorted timestamps, duplicate/null/empty/binary/absent
headers, public offset lookup, seek inside a batch, epoch-bearing seek, and actual
poll readback. It checks listener addresses and opens fresh consumers for both
nontransactional isolation modes. This intermediate fixture never changes Arcstream.

A delegating test proxy observes sends to the original Kafka NetworkClient and
actual decoded response headers; it neither constructs requests nor replaces
responses. Read-only metadata reflection records current leader/epoch. Public
consumer operations remain authoritative. `FETCH_OK` markers occur only after
all four sessions and the required automatic epoch assertion succeed. That
assertion remains load-bearing and failing: evidence missing is not acceptance.


## Latest independent-review fixture correction

The review found that an aggregate OFL send count could be retries from fewer
sessions, and response-header traces did not prove successful epoch results.
The corrected final fixture owns a fresh trace per consumer session. It captures
original automatic request correlations and partition/epoch entries by read-only
inspection of the actual builder; no second request is constructed. Actual
OFL3 responses must match a captured correlation, have a body with success0,
requested epoch and end6 for every requested partition, with no duplicates,
unexpected or missing entries. Only a completely valid response contributes to
that session's validated partition set; both partitions are required in each
session. Successful callbacks in another session or retries cannot satisfy it.

Each session records operation and automatic-validation failures independently;
later sessions still run. The fixture throws only after the bounded four-session
inventory finishes, so pressure and missing epoch evidence coexist. Listener
leader absence now produces a named assertion instead of an incidental null
pointer exception. The ordinary two FETCH_OK markers require zero failures.
The successful OFL-body validation branch is compiled but cannot execute against
the current broker's Metadata8 gate; no passing epoch result is claimed.

Fresh foreground direct attempts used the same SHA-verified unchanged Rust test
artifact with the final Java source hash in the manifest. Both exited134 after
collecting all four consumer sessions and zero automatic OFL sends per session.
Polling completed exact produce and three read/seek sessions, but its first
read_committed session received Fetch89 at offset1/partition0. Native completed
exact produce and two read/seek sessions, but the second read_uncommitted and
second read_committed sessions received Fetch89 at offset6/partition1. Thus the
pressure failure is not isolated to read_committed. All original failed logs
remain preserved; latest logs are `*-java-review-repair-final.log`.

An intermediate reviewer-repair attempt also captured a Metadata partition with
no leader in its fourth session, causing a fixture null pointer before the
listener assertion. That raw outcome remains in `polling-java-review-repair.log`;
final source explicitly requires a nonnull advertised leader. No underlying
reservation/availability cause has been inferred from this additional outcome.

## Current acceptance/evidence map

| Retained criterion | Evidence and actual outcome |
| --- | --- |
| Discovery/listener addresses/two owners, bounded frames, malformed/unsupported requests, response correlations/order | Current unchanged bootstrap discovery scenarios passed on both backends; protocol10/backend passed. Two listener address schemas and exact literal API registry tested; only ApiVersions0–3, Metadata8, Produce7, Fetch11, ListOffsets4 and OFL3 advertised. |
| Independent None/LZ4 native preservation, keys/headers/nulls/timestamps/order | Current wire Produce and Fetch scenarios passed on both backends, independently parsed replies and native record payload byte comparisons; real Java producer inventory passed both backends. Latest reviewed Java produced six successful ACKs/backend and attempted all four consumer sessions/backend. Polling completed both read_uncommitted sessions and the second read_committed session (3/4), failing the first read_committed session at offset1/partition0. Native completed the first session of each isolation mode (2/4), failing the second read_uncommitted and second read_committed sessions at offset6/partition1. All four sessions/backend lacked automatic OFL3 success. This is partial integrated Java evidence, not all-criterion success. |
| Produce write/sync/namespace delay, acks0/1/-1 and same-partition order, lost reply/cancel | Actual canonical I/O under explicit test holds: `kafka_produce_real_sync_no_early_ack_all_modes_two_owner_progress_and_retirement`, namespace-roll barrier, delayed first validation, timeout/lost-reply/restart and acks-zero ordering all passed on both backends. These are injected delays around actual I/O, not physical device/power-loss evidence. |
| Fetch schema/errors/bytes/sessions/waits/HW/LSO, later read failures, slow readers and exact retirement | All seven unchanged Fetch scenarios passed both backends: literal codec; full/incremental sessions and epochs/reset/close/eviction/reconnect; captured HW excluding concurrent later commit; oversize-first batch and sibling budget refunds; real nonreading pipeline resource charging and joined zero retirement. Current readback3/backend and transport11/replies10/resource20/routing10/backend passed. Wire pressure89 is tested but does not prove actual Java can handle it. |
| Actual seek/offset lookup/reconnect/epoch | Existing pinned Java position/explicit generated-codec OFL sessions before/after restart passed both backends. Enhanced public seek/poll sends negotiated ListOffsets4 and Fetch11 and Metadata8 responses, but automatic OFL is absent; primary-source gate below explains why. Explicit OFL traffic never substitutes for automatic validation. **Incomplete.** |
| Actual read_committed nontransactional behavior and all reconnect sessions | Earlier unchanged KAS-58 Java source evidence is historical, not current enhanced-source acceptance. Latest reviewed source gets real Fetch11 pressure89 which Kafka throws as unexpected; all four sessions are attempted per backend, but only Polling3/4 and Native2/4 complete read/seek. Each session separately fails automatic OFL3 qualification. **Incomplete.** |

## Complete failure inventory

Static foreground worktree gates passed: fmt `--check`, locked all-targets check
`-p kascada`, and project Clippy, each exit0. Those gate logs precede Java-only
fixture corrections; all Rust/build inputs remain unchanged. Final diff check
passes. Stored logs normalize trailing whitespace only; the manifest retains
original hashes and reversible normalization details. No unrun gate is represented as green.

Initial queued Polling bootstrap ran35 tests:32 completed successfully before
new Java source compilation failed (generic `List<RecordHeader>` is not
`Iterable<Header>`), causing harness SIGABRT/Cargo101. Polling protocol10,
readback3 and contracts51 still ran and passed through `--no-fail-fast`.
Native's four queued commands each exited1 before execution because the shared
build service reported insufficient disk reserve while another build held its
lock. Those infrastructure failures remain in their original logs.

The just-built verified current Rust test artifacts were then executed directly,
foreground, as permitted by the canonical skill. Native bootstrap completed29
successes before the identical Java compile failure (direct exit134); Native
protocol10/readback3/contracts51 passed. Independent direct scenarios recovered
all interrupted bootstrap cases: Polling2 and Native5, including actual Java
producer and seek/epoch/restart. Thus34 unchanged bootstrap tests/backend have
positive current-base results; the enhanced Java case was attempted and failed
on each backend. The two subprocess-child no-op test entrypoints among those34
are not standalone restart evidence; the actual parent crash/restart tests are.

Only after that inventory completed did the fixture's typed header iterable and
exact per-source header oracle change. Both first repaired Java attempts exited134
at the required automatic epoch assertion, after successful actual produce/read/
lookup/seek on two owners, with zero automatic OFL sends. The pre-review source moved that
same assertion after all sessions, preserving the failure while gathering more
independent evidence. Both pre-review attempts exited134 earlier at real unexpected
Fetch89 errors. The latest reviewed per-session oracle then attempted all four
sessions/backend and collected every failure before its overall assertion;
Polling completed3/4 and Native2/4 read sessions, as detailed above. Logs preserve every failure; neither aborted executable is green.
No production behavior or meaningful assertion was weakened to pass.

## Blocker 1: automatic epoch validation requires Metadata9

The actual latest reviewed traces record Metadata response version8 and
`LeaderAndEpoch{..., epoch=absent}`. Kafka3.4 discards Metadata8 leader epochs:
[MetadataResponse.java](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/java/org/apache/kafka/common/requests/MetadataResponse.java#L245)
only marks versions9+ reliable. Its
[SubscriptionState.java](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/SubscriptionState.java#L815)
requires both the sought record epoch and current leader epoch to enter validation.
[Fetcher.java](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java#L752)
then sends the real OFL request. The first repaired attempts on each backend
confirmed zero OFL sends and failed the retained assertion. This is a missing
implementation prerequisite, not evidence the client validates automatically.

Proposed scope, awaiting approval on existing KAS-22: bounded truthful Metadata9
flexible request/response schema, tags/count/error semantics and listener/identity/
leader-epoch fields; advertise9 only after complete support. Reason: the pinned
client requires it to retain leader epochs for actual validation. Dependencies:
existing KAS-55 discovery and KAS-57 epoch authority, followed by KAS-22 rerun.
Acceptance: independent literal/generated-codec errors/truncation/bounds and two
listener schemas, actual pinned consumer automatic OFL3 send and response after
public epoch-bearing seek/reconnect/restart, no fabricated epochs or altered
client/library settings; both backends and independent architecture/failure review.
No new ticket or production implementation was created.

## Blocker 2: truthful bounded pressure does not interoperate with Java Fetch

The historical pre-review Polling Java run failed with `IllegalStateException:
Unexpected error code89 while fetching at offset6 ... deployment-events-1`;
the historical pre-review Native run failed at offset6 of partition0. The latest
reviewed Polling run fails at offset1/partition0 in its first read_committed
session. Latest Native fails at offset6/partition1 in its second read_uncommitted
and second read_committed sessions. Successful exact reads and all four attempted
sessions/backend remain visible in the latest logs. The result is not retried or hidden with sleeps, quota
increases, error suppression or client settings. Kafka's
[Fetcher.java](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java#L1382)
rejects unhandled Fetch errors. Cause is not fully diagnosed: existing broker
Fetch emits89 for bounded owner/read pressure, but these traces alone do not
establish which concrete reservation/retirement/control slot refused. No claim
that it is a disk or memory quota failure is made.

Proposed scope, awaiting approval on existing KAS-22: diagnose the exact transient
owner/read admission/retirement refusal from a successful real Fetch followed by
rapid public seek and reconnect; implement a bounded, truthful canonical ownership/
protocol response contract which ordinary pinned Java can handle. Dependencies:
KAS-57 committed read and KAS-58 Fetch; consumes the retained KAS-22 regression.
Acceptance: reproduce and classify refusal, real Java completes both isolation
modes/two owners/seek/reconnect without unexpected Fetch exceptions; byte/count/
task/source/transport obligations retain exact custody through actual retirement;
delayed completion, slow readers and pressure keep HW/order/leases correct;
independent wire/general-client refusal semantics and architecture/failure review.
No unbounded retry, false error mapping, capacity increase or bypass append path.

## Limits and downstream ownership

KAS-22 remains incomplete. No implementation deferrals were silently accepted;
the two proposed prerequisite scopes require approval. Automatic librdkafka
qualification remains intact on KAS-27/28, unchanged default Java idempotence on
KAS-24, full actual ACK/readback/failure/resource qualification on KAS-23. Those
existing allocations do not waive KAS-22's Java/epoch/read_committed criteria.
No mocks, physical power-loss claim, Arcstream acceptance, performance claim,
coordinator/idempotence support, production repair, commit/push/PR or green CI
handoff is represented by this evidence.
