# KAS-57 acceptance and evidence map

Status: implementation staged for independent review; no ticket completion or CI
handoff claimed. Base: 7f2c4c52870743dee918fe9d1677f0c12944a177 (merged KAS-56,
PR31). [Design](../../design/committed-position-queries.md) records ownership,
resource, source-identity, commit and refusal boundaries.

## Implemented scope

The existing append actor provides Earliest/Latest/Timestamp/Epoch position queries
through its bounded readback mailbox. L/C/committed group sequence are captured;
A is excluded. Descriptor scans process at most128 cells per step (actor supplies
64); whole-batch validation and optional first-record timestamp projection process
at most64 KiB/128 records per turn. Native None/LZ4 bytes remain unchanged. The
exact inventory identity/generation, StorageIdentity, base range and physical file
identity are checked before canonical read execution. Query workspace, native
response, scope, task and receipt are precharged and retain physical obligations.
One read selection/flight/source-retirement slot remains authoritative.

ListOffsets4 and OffsetForLeaderEpoch3 alone join the supported API registry.
Borrowed codecs cap one request at128 partition entries and128 topic groups,
further bounded by configured topic count. Empty and repeated topic groups retain
their exact names and ranges. ListOffsets marks every duplicate destination42
and isolates invalid timestamps from valid siblings; OFL independently maps
repeated entries as Kafka3.4 does. Full immutable bindings route via the existing bounded owner control slot;
no protocol filesystem access, extra append path, index authority or shared
mutable partition state is introduced. Current-epoch fencing is74/75, missing
routes3, invalid request fields42, unsupported historical epochs return(-1,-1),
quota pressure89, nonserving/control-slot contention5, infrastructure failure56.
Nontransactional read_committed has LSO=C. Same-start epoch replacement preserves
the canonical cache semantics: before the earliest retained point, return the
requested epoch and that point's start, as Kafka3.4 does; no new authority is issued.

## Executed checks

Java inputs: `python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`
succeeded; `KASCADA_KAFKA_CLIENT_CLASSPATH` contains the three SHA-pinned artifacts
in that directory. Shared `pinned_java_classpath()` verifies bytes and runtime
before broker startup. Ordinary all-target CI discovers these tests and uses its
existing Java17/artifact preparation; there is no silent skip.

Final compile/lint commands all exited0:

- `scripts/dev-build cargo fmt --all -- --check`
- `scripts/dev-build cargo check --locked --all-targets -p kascada`
- `scripts/preflight-clippy.sh -p kascada`

Executable inventories used `scripts/dev-build cargo test --locked --no-fail-fast
-p kascada`, with the target/filter below and `KASCADA_TEST_DRIVER=polling/native`.
Independent scenarios continued after failures. Final unchanged artifact was also
invoked directly by filter, with `--nocapture`, through foreground subprocesses;
no detached build/test was used. Its path is
`target/debug/deps/kascada-07c43374dd3a3027`, SHA256
`fccee069e0064137aaa1d12b88bc4ffb1dc759d37cd9d617c7e9ef3271eae8f8`.

| Target/filter | Polling | Native | Evidence |
| --- | --- | --- | --- |
| `--lib protocol::` |10 passed, exit0 | codec-only | Exact schema response literals; bounded counts, duplicates, every truncation/trailing bytes; registry |
| `--lib kafka_positions` |4 passed, exit0 |4 passed, exit0 | Actual sockets, None/LZ4 timestamps1000/995/1010; earliest/latest/missing timestamps; isolation0/1; stale/future/undefined epochs; missing routes; withheld actual sync excludes speculative A; same-root restarts/same-start epochs; all final memory/count leases zero |
| `--lib readback` |3 passed, exit0 |3 passed, exit0 | Position pressure and canceled interest, containing-batch bytes, exact first timestamp, actual header/payload corruption, actual short None/LZ4 reads; actor fences; C unchanged; cleanup |
| `--lib epoch_owned` |8 passed, exit0 | owner-local logic | Existing projection commitment/capture/retirement |
| `--test native_codec` |13 passed, exit0 | codec-only | Independent Java decoded unsorted timestamps; tiny64-byte/one-record steps; no match exposed before full validation; bad CRC cannot return a position |
| `--test storage_reducer historical_epoch` |2 passed, exit0 | pure logic | Exact same-start replacement and invalid/pruned transitions |
| `--lib repeated_roll_closes` |1 passed, exit0 |1 passed, exit0;10 additional final repetitions passed |16 retained sources, demand-open past12 cached-pin allowance, C48, cache peak9, descriptor peak11, task peak43; source close/pressure and checkpoint races; real retirement and final leases zero |
| `--lib held_sync_keeps` |1 passed, exit0 | reused unchanged semantics | Existing pending append/duplicate/order boundary |
| `--lib kafka_discovery_real_transport` |1 passed, exit0 | intermittent baseline failure; see below | Updated truthful registry count; listener/pipeline/disconnect regression |

`epoch_owned`, `native_codec`, `historical_epoch` and `held_sync_keeps` evidence
was collected before the final test-only busy-slot diagnostic and discovery-count
repair; their affected production source did not change afterward.

## Real Java positions and the exact remaining distinction

`tools/seek/Seek.java` uses the unmodified pinned Kafka3.4 library's public
`beginningOffsets`, `endOffsets`, `offsetsForTimes`, `assign`, `seek(long)`,
`seekToBeginning`, `seekToEnd`, `seek(OffsetAndMetadata)` and `position` APIs.
No group ID is supplied to this explicit manual-assignment fixture; Kafka itself
selects its ordinary no-group automatic-commit policy. No Fetch is fabricated.
Both isolation modes and two newly created consumers run before and after broker
restart: eight public consumer sessions per backend. The actual Kafka-generated
OffsetForLeaderEpoch3 serializer/deserializer sends requests on real broker TCP
sockets and validates each sought position against epoch0/end6: eight explicit
Java broker-validation confirmations per backend. Independent wire checks show
latest current epoch1 after restart while historical record epoch0 still ends6.

A test-only counter keyed to those public consumer client IDs observed **zero**
automatic consumer OFL requests. Public seek+position returns the locally known
position; those calls alone do not prove automatic Fetch-driven epoch/truncation
validation. Explicit pinned-Java broker validation is proven; automatic consumer
validation and actual fetched record consumption remain unproven before truthful
Fetch (KAS-58), with integrated client trace acceptance retained by KAS-22. The independent
review accepted the explicit pinned-Java broker validation as satisfying the
stated KAS-57 requirement; automatic consumer validation remains unproven. This
does not waive or relocate integrated client acceptance.

## Failure inventory and resolution

Initial check failed101 on four codec-error Display conversions; repaired scoped
error formatting. Initial protocol inventory had6 passed/1 failed101 because the
new flexible ApiVersions literal length was49 rather than47; repaired exact
primary-schema literal. An affected discovery fixture expected count4 rather
than6; that assertion was updated without weakening listener/ordering checks.

The first withheld-sync query fixture failed final Native-pool retirement with
808 bytes/one item because its own held-sync control retained the gate. It now
calls the same explicit `control.retire()` as existing Produce qualification;
final Native/Polling position suites assert all pools/counts zero. Java's added
generated-codec fixture initially failed source compilation on its typed topic
collection and collection accessor; both were corrected and the actual Java runs
passed. One later test compile failed101 on an additional test mailbox initializer;
the required new diagnostic field initializer was supplied.

The extra retained-source query initially failed Native with Pressure: two
initial failures and3/10 contextual diagnostic repeats. Clean base's original
retained-roll test passed11/11. Qualification now observes the exact owner gate:
`(read_flight=false, read_source=true, source_retirement_wait=false)`, cached
occupancy7/ceiling12 and descriptors8 (asserted bound14; configured ceiling512).
No pool was exhausted: the prior successful read/result had been dropped and
checkpoint publication had returned while its historical source slot still
awaited actual cleanup. The fixture retries only this classified refusal, at
most16 attempts with an async1ms turn. Every refusal preserves exact frontiers
and actual epoch; quota/unclassified Pressure still fails. A subsequent successful
actual read proves the source slot retired. Final Native test plus10 repetitions
passed with unchanged peak bounds and all final leases zero. No production retry,
quota increase or timing-dependent success response was introduced.

## Native discovery shutdown failure and owned correction

Final extra Native discovery/disconnect regression failed101 at bootstrap
shutdown with `WorkerError("TCP framing: Admission(Exhausted)")`. This is not
reported as passing merely because earlier individual runs passed.

A clean detached probe at the exact fetched base
`/home/jason/repos/kascada-wt-kas-57-baseline-probe-20261014`, separate target,
ran `KASCADA_TEST_DRIVER=native scripts/dev-build cargo test --locked
--no-fail-fast -p kascada --lib repeated_roll_closes -- --nocapture` successfully,
then ten direct repetitions successfully. Its test artifact SHA256 is
`9d64750e5bb9be38e2edf5e73c5e2e6cf54d21e22a0222800b34e04fd7c8b7dd`.
That same verified clean-base artifact, invoked as
`KASCADA_TEST_DRIVER=native target/debug/deps/kascada-07c43374dd3a3027
kafka_discovery_real_transport --nocapture`, reproduced the identical TCP framing
error in7/10 runs (3 passed). The final current artifact reproduced it in7/10
runs (3 passed). Exact logs are `/tmp/kas57-{baseline,current}-native-discovery-N.log`.
The earlier interpretation that this failure was unrelated was incorrect. Base
reproduction establishes provenance, not an acceptance waiver. The user expressly
authorized its necessary bounded correction within KAS-57; no fixing-PR dependency
or baseline exception is used.

The failing reservation is Session's 64KiB cleanup task after accept. Closing
invalidates runtime admission between physical accept and Session construction;
`reserve_work` reports this lifecycle refusal as Exhausted. At the measured failure,
owner quota was3,407,736/33,554,432 bytes and24/128 items; Native8,607,681/67,108,864
bytes and191/256 items; Ingress13,094/33,554,432 bytes and12/256 items;
Operations40/256. All refusal counters were zero: this was the admission gate,
not pool saturation. The listener promoted the late refusal to TCP framing failure.

The listener now preclaims session representation and cleanup, discovery/control
aliases and endpoint representation before accept, alongside its original socket,
connection task and ledger. A funded PreparedSession attaches on its original
runtime during Closing without new admission. Unused custody refunds exactly.
Attachment errors return the actual stream, descriptor permit and preparation;
the listener observes physical close before returning those credits. Only explicit
pre-accept Exhausted follows the existing bounded stop-aware backoff; invariant
errors are propagated. No capacities, producer semantics or assertions are weakened.
The transport regression deliberately pauses after real accept, enters Closing,
forces wrong-runtime attachment refusal, then attaches on the owning runtime and
observes tracked physical cleanup and final zero leases. It also independently
forces preparation quota refusal and verifies exact refunds.

No implementation deferrals or scope-expansion tickets were created. Fetch,
coordinators, automatic client/session qualification and physical power-loss
qualification are not implemented or claimed by this change. CI/current-head
review and handoff remain the coordinator's work.


## Independent-review repairs

The reviewer identified three codec semantic failures: a negative unsupported
timestamp contaminated all sibling results, zero-partition topic groups were
rejected/dropped, and duplicate ListOffsets destinations closed the connection.
The final repair retains a precharged fixed topic-group table (name and partition
range), marks invalid timestamps per partition, and marks all duplicate
TopicPartition occurrences within/across blocks with INVALID_REQUEST42. Valid
siblings still reach their actual owners, and zero-partition/zero-topic arrays
receive exact structured responses on the same usable connection. Structural
truncation, trailing bytes and count-budget violations still reject framing.

Kafka3.4 [KafkaApis](https://github.com/apache/kafka/blob/3.4.0/core/src/main/scala/kafka/server/KafkaApis.scala)
provides the duplicate ListOffsets/per-topic mapping oracle;
[ReplicaManager](https://github.com/apache/kafka/blob/3.4.0/core/src/main/scala/kafka/server/ReplicaManager.scala)
independently maps OFL entries without ListOffsets duplicate detection. The codec
and actual-socket fixtures cover mixed invalid/valid timestamps, empty groups,
zero topics, repeated groups with distinct destinations, duplicate destinations
within/across groups, surviving valid siblings, and connection reuse. OFL empty
and repeated entries are also checked. No reference code was incorporated.

Final repair commands: the same fmt/check/Clippy gates above all exited0;
`scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib protocol::
-- --nocapture` passed10; `KASCADA_TEST_DRIVER=polling/native` with the same Cargo
command and `kafka_positions` filter passed4 on each backend. Both Java runs
remain required and green. A preceding repair inventory passed9/failed1 protocol
case because its old OFL duplicate assertion disagreed with the primary source;
all separately required wire/Java cases still ran and passed4 per backend before
that assertion was corrected. Final protocol/wire scenarios all passed after the
correction. Exact final logs are `/tmp/kas57-review-repaired-polling-protocol__.log`
and `/tmp/kas57-review-repaired-{polling,native}-kafka_positions.log`.
The repaired current test artifact SHA256 is
`4db1366959ca96e23ee941d0997db81e60877a6df9ac7a7614ece6f97800ff70`.
Earlier storage/resource and baseline evidence remains unchanged-source evidence;
unchanged broad Native discovery repetitions were not rerun during this repair.
Fresh review of these material codec changes remains required.


## Final owned transport correction verification

Before repair, the diagnostic revision inventory ran Native discovery (exit101,
actual lifecycle refusal above), Polling discovery1, transport10/backend,
positions4/backend and readback3/backend (all remaining commands exit0).
After repair, foreground queue commands `scripts/dev-build cargo fmt --all --
--check`, `scripts/dev-build cargo check --locked --all-targets -p kascada` and
`scripts/preflight-clippy.sh -p kascada` all exited0. Clippy first exited101 on
only the test closure returning a large custody Result; taking its asserted
failure inside that closure resolved the lint without a new allocation or
production change. Affected fmt/check/transport checks then ran again successfully.

Using `KASCADA_TEST_DRIVER=native` and `polling`, final
`scripts/dev-build cargo test --locked --no-fail-fast -p kascada --test
transport_contract` passed11/backend; the independently forced Closing test passed
on both. With `--lib kafka_discovery_real_transport`, both passed1; ten additional
direct Native runs of the verified current binary passed10/10, compared with the
historical7/10 failures. With `--lib kafka_positions`, both passed4 (including
required pinned Java seek/OFL/reconnect/restart); `--lib readback` passed3/backend;
Polling `--lib protocol::` passed10. Every selected scenario completed before any
repair; there are no unresolved selected failures. Java classpath is the same
three SHA-verified artifacts documented above. Exact final library/repetition logs
are `/tmp/kas57-cleanup-final-{polling,native}-*.log`.

Final library artifact SHA256: `0cad45c2f3268c8576afdf4d5cbc7de44ce0362467e2c197c4ca480cd966b484`; final transport artifact SHA256:
`05dde5960ea17b802e1ea0ab0bf0f94b980108d1ca0415a26132833a336a360c`. The last test-only lint edit leaves library source unchanged;
transport was recompiled and both backend scenarios rerun. All commands were
foreground and all returned sessions were observed through actual exit. No worker
build/test processes remain. The baseline probe is preserved for evidence; no
baseline waiver, new ticket, quota increase, production retry, or weakened
assertion remains. Fresh independent review and hosted CI are coordinator gates.
