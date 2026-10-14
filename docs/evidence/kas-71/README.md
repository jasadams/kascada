# KAS-71 Metadata9 acceptance map

Base:`0d6b820b76ba364ad0a2ba72a4d9497563c1e3af`. [Design/plan](../../design/kas-71-metadata9.md)
records invariants, ownership, file scope, prerequisites and evidence before coding.
Live KAS-71 authorizes bounded Metadata9; KAS-55/57 are completed prerequisites.
No claim that KAS-22 or the Arcstream MVP is complete; coordinator review/PR/CI
remain required after this staged implementation.

One borrowed bounded discovery codec now serves Metadata8 and9.9 adds flexible
request-header2/response-header1 tags, compact nullable topic arrays, compact
strings/arrays and nested tags. Unknown ordered tags are skipped with checked
sizes; null means all topics, empty means no topics. Counts are checked against
configured topic limits and remaining admitted frame bytes before traversal.
Tag counts cannot exceed remaining frame bytes/2; varints are at most5 bytes,
reject overflow/noncanonical encodings, and strings borrow validated UTF8 bytes.
No tag payload allocates or authorizes semantics. Response encoding remains exact
and allocation-free under the existing funded reply path. Unsupported Metadata
versions still refuse; ApiVersions advertises only Metadata8–9, with other ranges
unchanged.9 does not add topic IDs (Kafka adds that field in10).

Listener endpoints, stable broker/cluster identity and per-partition epochs come
from the existing authoritative immutable catalog bindings. The existing bounded
owner qualification controls availability; no storage/append/recovery/ownership,
capacity, producer default, retry or authority path changed. Metadata8 retains
its original field format. Error17/3/5 and requested authorization masks remain
truthful. [Kafka3.4 request schema](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/resources/common/message/MetadataRequest.json)
and [response schema](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/resources/common/message/MetadataResponse.json)
are the field/version oracle; no upstream implementation code was copied.

| Acceptance | Final evidence and limits |
| --- | --- |
| Flexible9 header/body/compact/null/empty/tags/counts/truncation/unsupported versions | `protocol::`11 cases/backend, including independent exact ApiVersions literal8–9 and new Metadata9 valid unknown tags/every prefix/overflow/duplicate tags/null names/invalid bool/count refusal/version10 refusal. Pure codec evidence, not backend I/O. |
| Metadata8 retained, Metadata9 independent literal/generated-codec fields/errors, both listeners and restart | `kafka_metadata9_two_listener_literals_generated_schema_errors_and_restart` passes on each backend. Independent byte parser checks every response field/tag and exact length. Actual pinned Kafka3.4 generated request/response codecs check8 and9, unknown header/topic/body tags, null/all/empty/explicit topic selection, invalid17/unknown3, cluster/controller/internal/authorization/replica/epoch fields, both listener hosts/ports before/after real same-root restart:24 generated-codec confirmations/backend. No synthetic response. |
| Unavailable partition5 and funded exact response size | `kafka_metadata9_two_listener_refusal_schema_unit` passes/backend: supplied-authority isolated codec oracle, false/true availability siblings, leader-1, epoch7, empty ISR/offline replica, nested tags, requested operations and same exact capacity; a one-byte-short output returns Truncated. This is explicitly not proof of live owner readiness. Actual discovery5/backend supplies production owner/listener/resource checks. |
| Actual automatic OFL3 after public epoch-bearing seek, both owners, reconnect/restart, both isolation modes | Final `kafka_metadata9_actual_java_automatic_epoch_two_owner_seek_reconnect_restart` passes/backend. Actual canonical wire None/LZ4 logs contain6 records/partition;8 fresh consumer sessions/backend (4 before and4 after same-root restart). Each session clears only observer epoch evidence immediately before public `seek(OffsetAndMetadata(2,epoch0))`, calls public `position()`, and requires original automatic sends plus correlated successful OFL3 response bodies covering both partitions, error0/epoch0/end6, no missing/extra/duplicate entries.16 independently observed successful partition results/backend; metadata current epoch0 then1 is separately asserted. |
| Same production ownership/storage path, general position and discovery regressions | Current discovery5 and positions4/backend pass. Existing pinned public seek fixture now requires its4 actual automatic OFL requests per lifecycle instead of its old zero-request expectation; explicit generated-codec requests remain distinguished. Joined shutdown assertions retain zero resource custody. No protocol filesystem path was added. |

The focused `tools/metadata/Epoch.java` uses the unchanged pinned Kafka3.4 library,
ordinary assigned-consumer configuration and public seek/position APIs. Its
reflection proxy delegates every KafkaClient invocation to the original client;
it observes actual sends and decoded bodies without constructing an extra request
or changing consumer state. Successful automatic correlations and complete
partition results are load-bearing per session, not aggregate retry counts.
The fixture asserts **zero Fetch sends**. This intentionally isolates automatic
epoch validation from the independently approved KAS-72 Fetch89 correction;
actual combined produce/fetch/readback/pressure qualification remains on KAS-22.
Both nontransactional isolation modes run, but this position-only fixture is not
transactional isolation or payload Fetch proof.

Observer logic was selectively adapted from the preserved reviewed KAS-22 source
SHA`3024940c9f8acfe85a6ebf762945d6c561ad1ad214cb08c6fc525500974dfbca`;
that evidence checkout was never edited. Final Java observer reset before explicit
seek is test-observation state only. No library/client override, fabricated epoch
or generated OFL request substitutes for automatic validation.

## Commands, artifacts and complete failure inventory

All commands used foreground worktree scripts/actual subprocesses, and every
returned session was observed through actual exit. The shared Java preparation
helper and Rust harness verified the three shared SHA pins; runtime is Java25.0.3
(the repository requires17+). Worktree target and temporary broker roots were
isolated. [Initial inventory](inventory.json), [final queue inventory](final-inventory.json),
[recovered direct inventory](recovered-direct-inventory.json), [final explicit-seek
inventory](seek-final-direct-inventory.json) and [manifest](manifest.json) record
commands, actual exits, source/log/artifact hashes and counts.

Final selected static gates all exit0:

- `scripts/dev-build cargo fmt --all -- --check`
- `scripts/dev-build cargo check --locked --all-targets -p kascada`
- `scripts/preflight-clippy.sh -p kascada`

Initial complete same-revision executable inventory: protocol11/discovery5/
positions4 passed on each backend. New wire/epoch cases each failed Cargo101
(SIGABRT during panic cleanup) on both backends solely because new Java source
used a nonexistent generated request collection and its sibling Metadata class
shadowed the client Metadata type. Every separately selected scenario ran before
repair. Initial hashes and all original failure logs remain preserved.

After that inventory, batch fixture repair corrected request List typing and
fully qualified client Metadata. A new explicit unavailable-partition/exact-size
oracle completed response failure evidence. Fresh fmt/check/Clippy passed. Final
queued Polling protocol11 passed; nine other queued scenarios exited1 before
execution because the shared build service refused disk reserve while another
build held its lock. These infrastructure failures remain visible, not green.
No other worktree/target was removed or changed.

The just-built current test artifact was verified before direct foreground
execution: `target/debug/deps/kascada-07c43374dd3a3027`, SHA
`87fda0ce89b1c0bcb7c79115f085f40aaedc7f05d9999af09c747eb3e6730864`.
All10 independently selected direct commands passed0: protocol11, metadata-wire2,
automatic-epoch1, discovery5, positions4 on each backend. This recovers every
queue-blocked executable using actual current source/artifact provenance.

A final Java-only observation tightening prevents initial offset-reset OFL traffic
from satisfying the explicit-seek criterion: require no pending initial epoch
calls, clear observer successes/count, then mark EPOCH_SEEK_BEGIN before public
seek. Both final affected Java epoch scenarios passed0 with8 successful sessions
and16 successful partition results/backend. Rust inputs and compiled artifact
did not change; unaffected recovered Rust/schema/discovery/positions evidence is
reused precisely, not described as a fresh rebuild. No owned executable failure
remains. Staged diff check and Python evidence-runner syntax checks pass.

## Remaining qualification

No implementation deferrals. KAS-72 owns the independently approved transient
Fetch89 investigation/correction; KAS-22 retains the original full combined
qualification. KAS-24 and KAS-27/28 downstream allocations remain unchanged.
The ledger adds approved71/72 prerequisites without removing any22 criteria.
No Arcstream/power-loss/performance/general Kafka completion is claimed.
Independent final architecture/failure review, coordinator commit/PR and
current-head CI are still delivery gates.
