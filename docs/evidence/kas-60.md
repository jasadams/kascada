# KAS-60 durable producer retry integration

Base: `dc61f9e555e124c0a570b77c632fadcfc693c624` (fetched origin/main).
Decision, owned files and pre-code plan: [durable retries](../design/kas-60-durable-retries.md).
Prerequisite: KAS-59 / PR38 actual catalog-backed producer allocation.
Tested source is the staged `src`/`tools` diff against this base, SHA256
`05e88a63ab7d827301c9558b235938cfd1238cc569aa0deb5f439bcf224613ef`.
Documentation is excluded from that source-diff hash.

## Implementation and acceptance map

Produce7 now submits actually issued nontransactional producer IDs into the
existing canonical owner/append engine. No reducer, native storage representation,
publication boundary or recovery algorithm was replaced. The same `reduce_batch`
and committed activity commands remain authoritative for live and replay state.
Errors expose sequence 45, epoch 47 and pressure 89 instead of hiding them as generic
storage failures. Unknown producer 59 and transactional/control 43 refusals remain.

| Contract | Evidence |
| --- | --- |
| Five retained original ranges, unchanged content and sequence conflicts | New literal-wire test commits five three-record ranges on both owners, retries all five in reverse order and after real broker close/reopen, then verifies exact original offsets and all stored native bytes. Old evicted range, nonmatching overlap/gap and invalid higher-epoch sequence return45. |
| Changed content under the same retained sequence range | A CRC-valid `first` → `other` value change returns the original receipt; independent Fetch still contains `first`. The initial discovery hypothesis that this needed rejection was corrected before coding: log-durability.md explicitly requires sequence-based Kafka semantics, including valid changed-content duplicates. The ticket's conflict wording is interpreted against that existing declared contract. No content-hash state/schema was introduced. |
| Modular sequence and local epoch rules | A genuinely absent issued PID starts at INT_MAX-1 with a three-record batch crossing wrap, retries at the original range and continues at sequence1. Higher epoch starts at sequence0; stale epoch returns47. Changing one partition's epoch leaves the other owner's old epoch valid. |
| Pending duplicate, cancelled caller and no early publication | Actual segment synchronization is held with the existing syscall gate. A pending retry plus higher-epoch and stale-epoch requests are pipelined; no reply arrives before release and Fetch sees HW0/no records. Another owner commits independently. Original TCP interest is dropped; original and retry preserve one offset range, higher epoch follows, stale epoch refuses, and every native batch is reconciled. |
| Actual Java3.4 default producer retry/reconnect/fencing | `RetryProducer.java` sets only bootstrap and key/value serializers. The bounded TCP relay reads five actual concurrent Produce7 requests, forwards them to the real broker and observes five durable replies, suppresses those replies and closes TCP. Every lost range must be retried after reconnect with identical batch bytes and original offsets. Twelve Java delivery futures assert exact offsets across both owners; Fetch independently proves one batch per record. The owner then commits a higher epoch; Java's next old-epoch future receives actual `InvalidProducerEpochException`. Other-partition epoch state remains independent. |
| Actual durable authority and supported activation | The earlier KAS-59 generated-code allocation test now verifies successful exact offsets, actual byte readback on both owners across three boots, and unknown-ID refusal. Existing unsupported transactions/control tests remain. Physical failure fixtures now pass the same actual catalog `KnownProducerAuthority` as normal startup, instead of a PID-1-only empty authority. |
| Bounded resources and authoritative failure paths | Existing canonical producer-owned/reducer, held-sync, file-job saturation, actor/recovered retry, process-kill and replay suites remain selected. Broker shutdown assertions check every count/pool returns to zero. New relay caps connections 16, frame 1MiB, retained faulted requests 5 and distinct committed trace rows 32; all socket tasks and Java stdout reader join, child cleanup kills/reaps on failure. |

## Commands and results

Environment: Rust1.98.0; OpenJDK25.0.3 running pinned Kafka3.4.0,
LZ4 Java1.8.0 and SLF4J1.7.36. Every build/test/lint command ran foreground
through actual completion. Polling driver is explicitly selected; this evidence
does not qualify native io_uring or physical power-loss behavior.

- `python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`: exit0;
  artifacts verified against checked-in SHA256 pins.
- Before executable edits, `KASCADA_TEST_DRIVER=polling
  KASCADA_KAFKA_CLIENT_CLASSPATH=<pinned classpath> scripts/dev-build cargo test
  --locked --no-fail-fast -p kascada --lib producer -- --test-threads=1`: exit0,
  21 passed, one explicit subprocess entry ignored.
- Before executable edits, `KASCADA_TEST_DRIVER=polling scripts/dev-build cargo
  test --locked --no-fail-fast -p kascada --test storage_reducer --lib
  storage::append:: -- --test-threads=1`: exit0, 49 canonical append tests passed;
  the integration target had zero matches because of the shared filter. The
  separate unfiltered `--test storage_reducer -- --test-threads=1` run passed all 10,
  exit0. No baseline failure was found.
- Initial new `--lib producer_retry -- --test-threads=1` inventory: exit101,
  one passed then held-sync scenario aborted with SIGABRT. Exact built-artifact
  rerun with `--nocapture` exited134 and identified `actual segment sync hold
  entered` timeout. Diagnosis: cfg(test) bootstrap physical-fault driver fixtures
  discarded the real producer authority (`None`); issued PID was refused before
  entering the hold. Repaired fixture composition to `Some(known)` for physical
  sync/write/publication paths, retaining the exact same catalog authority.
- Next focused three-scenario inventory with `--nocapture`: exit101/SIGABRT;
  five-range and held-sync scenarios passed. Actual Java completed retry/reconnect
  and twelve ACKs, then the test control-response reader rejected the larger real
  Fetch payload at its 64KiB size bound. Fencing/readback after that point were
  blocked in that attempt. The independent Fetch oracle now frames native replies
  up to 1MiB+64KiB, retaining all payload/parser assertions and bounded allocation;
  the discovery-only control-reply bound remains unchanged.
- Initial `scripts/preflight-clippy.sh -p kascada`: exit101, one
  `needless_range_loop` finding in the new test. Repaired to iterator/enumerate;
  rerun exited0. No lint suppression or expectation weakening.

Final executable source gates:

- `scripts/dev-build cargo fmt --all -- --check`: exit0.
- `scripts/dev-build cargo check --locked --all-targets -p kascada`: exit0
  (rerun after the final executable edits).
- `scripts/preflight-clippy.sh -p kascada`: exit0 on final executable source.
- `KASCADA_TEST_DRIVER=polling
  KASCADA_KAFKA_CLIENT_CLASSPATH=/tmp/kascada-java3.4/kafka-clients-3.4.0.jar:/tmp/kascada-java3.4/lz4-java-1.8.0.jar:/tmp/kascada-java3.4/slf4j-api-1.7.36.jar
  scripts/dev-build cargo test --locked --no-fail-fast --all-targets
  -- --test-threads=1`: exit0. Across 29 target summaries, 702 tests passed,
  zero failed, two annotated explicit subprocess entries ignored. The library
  passed 510 tests, including all three new retry scenarios and actual Java
  fencing. All 25 integration targets and both example targets passed. Existing
  canonical crash harness parents invoke their subprocess entry points explicitly.
  Full local command output: `/tmp/kascada-kas60-all-targets.log`.
- Current library test artifact: `target/debug/deps/kascada-07c43374dd3a3027`,
  SHA256 `b178385cff8eed009fa91cadc96ff9f0d48171b4086a803531289104edcc42d8`.
- `git diff --cached --check`: exit0.

Implementation is staged for coordinator inspection and independent review.
Hosted current-head CI and PR delivery are coordinator-owned subsequent gates;
this worker did not commit or push. No unresolved implementation findings and
no new deferrals.

## Limits and ownership

KAS-61 retains producer checkpoint/roll/expiry lifecycle completion and its final
qualification; KAS-24 retains integrated unchanged Java/Flink producer acceptance.
These remain existing approved dependencies, not new scope or hidden deferrals.
Automatic librdkafka qualification remains KAS-28. No Arcstream setting/code change,
transaction support, replication, unrestricted ID/state capacity or physical
power-loss claim. The relay injects a transport fault around actual broker replies;
the sync test injects a hold around actual filesystem synchronization. Neither is
represented as a physical device failure. No new scope-expansion ticket was created.
