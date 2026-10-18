# KAS-85 decision evidence map

Current artifact: [compact-topic foundation design](../../design/kas-85-compact-topic-foundation.md).
Decision/proposals only. Independent review is a delivery gate; no code, runtime
qualification, implementation tickets or compact support is established here.
Base source: `58200a3a7e8b2c60fab48cf6b2123dca0dcbeccd`.

| Contract / evidence | Exact source and limit |
| --- | --- |
| Required client/config/version forms | [Merged PR50 contract](../../design/kas-80-transaction-contract.md) and [capture map](../kas-80/README.md), artifact-pins-04.json/raw archive/capture-04-analysis.json. Redpanda24.3.7; Java Kafka3.4.0/Flink connector3.3.0-1.20; preserved STR executable/source and patched librdkafka2.3.0. Reference capture, not Kascada support or full parent workload evidence. |
| Existing implementation | Base `src/catalog/{mod,sql}.rs`, config.rs; protocol/{mod,codec}.rs; codec/{native,state,framing_scan}.rs; storage/append/{driver,readback,segment_scan,checkpoint}.rs; storage/{producer_owned,segment_inventory,retained_object,internal_reclaim,recovery}.rs; io/publication.rs. Actual source inspected; intended behavior in older designs is not counted as implementation. |
| Retry/history and custody contracts | [KAS-74](../../design/kas-74-segment-history.md), [KAS-60](../../design/kas-60-durable-retries.md), [KAS-61](../../design/kas-61-producer-lifecycle.md), [retained lifecycle](../../design/retained-object-lifecycle.md), [publication](../../design/storage-publication.md). Current-source seams constrain the proposal; they do not prove replacement is implemented. |
| Transaction interface study | Unmerged KAS-81 worktree note `/home/jason/repos/kascada-wt-kas-81-durable-transaction-authority-20261018/docs/design/kas-81-transaction-authority.md`, inspected SHA256 `1efba8f902bf4a6085e59e68c0694566d27070bf3953ae773067338d4a84eaba`. Draft is read-only and mutable afterward, not a dependency already in base. KAS-83/84 boundaries come from the merged parent contract and approved ledger descriptions: real markers/progress then recovered LSO/abort visibility. |
| Primary Kafka reference | Apache Kafka3.4.0 commit `2e1947d240607d53f071f61c875cfffc3fec47fe`: [DefaultRecordBatch](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java) class format/compaction comments; [LogCleaner](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/LogCleaner.scala) Cleaner/cleanInto/shouldRetainRecord; [ProducerStateManager](https://github.com/apache/kafka/blob/2e1947d240607d53f071f61c875cfffc3fec47fe/core/src/main/scala/kafka/log/ProducerStateManager.scala). Inspected primary sources for offsets/sequences, empty batches, LSO eligibility, tombstone and marker safety. Apache-2.0 attribution; no code copied. |
| Public semantic contract | [Kafka3.4 compaction design](https://kafka.apache.org/34/design/design/#log-compaction): keyed retained state, unchanged offsets, tombstones and full-scan grace. Our streaming cross-extent comparison/owner-gate resource envelope is a proposal, not a claim that Kafka implements it. |

Validation for this documentation change: `git diff --check`; JSON parse, unique
keys and acyclic proposed tracker dependencies; resolve relative Markdown links;
source-symbol existence; inspect final staged file set/conflict markers. No
Cargo/build queue or real-client/crash/resource runs: all runtime acceptance in
proposals and the original parent remains explicitly unverified. Review findings
and final exact-diff verdict are recorded by the coordinator's independent reviewer.
