# KAS-58 — bounded Fetch11

Base: origin/main f7b890c340893d64d790e339b4aac2d7f17a4aee. Instructions: AGENTS.md,
CLAUDE.md, .claude/team.md, .claude/build-test.md, docs/CODING_STANDARDS.md,
canonical kyomi-private/skills/backlog-fast/SKILL.md and broker goals/architecture/MVP.
KAS-57 (PR32) supplies committed whole-batch readback, L/C and epoch positions.

Owned files: src/protocol/fetch.rs, src/protocol/fetch_session.rs,
src/protocol/mod.rs, src/bootstrap/fetch.rs, src/bootstrap/fetch_tests.rs,
src/bootstrap/mod.rs, src/bootstrap/network.rs, src/bootstrap/owner.rs,
src/storage/append/readback.rs, docs/design/kas-58-fetch.md and
 docs/evidence/kas-58/README.md. Existing routing/readback tests are regression gates.

The owner remains sole partition authority; Fetch uses immutable route identities
and canonical readback, never direct filesystem reads. Whole native batches remain
canonical; only readable committed C is HW, L is truthful and nontransactional
LSO equals HW. Reads at C are empty; invalid offsets/epochs/routes refuse explicitly.
Transactional writes remain rejected by existing Produce admission.

A broker-owned cache shared by listener shards owns session IDs, expected epochs,
request partitions and last sent metadata. Reconnect does not change session
ownership. Short cache locks protect only cache metadata, never partition state or
I/O. Bounded count and paid allocations precede cache insertion; idle/LRU eviction
and close retire cache custody. In-flight sessions cannot be evicted and concurrent
requests with stale epochs fail. Cancellation evicts unfinished session state so
clients renegotiate rather than reuse uncertain metadata. Response suppression
includes all records/errors/new or changed HW/log-start partitions.

The listener owns bounded response assembly and wait permits. Request-wide and
partition limits apply to whole batches in request order; the first batch in the
first nonempty partition may exceed wire limits to guarantee progress, but never
configured native/envelope bounds. Min-bytes retries use a finite client deadline,
a bounded wait permit and timer backoff, not spawned polling tasks. Each read's
resources remain charged until terminal retirement. The existing single-cell
owner mailbox needs cancellation retirement to prevent abandoned replies from
stranding the lane; cancellation never discards an accepted storage obligation.

Alternatives rejected: connection-local cache would break broker session identity
across reconnect; direct file reads bypass authority/commit/recovery; sharing mutable
partition state breaks shard ownership; per-wait spawned tasks weaken resource
bounds. No foundational subsystem or coordinator implementation is included.

Completion requires independent schema/wire/session oracles and actual two-owner
broker tests covering bytes, waits, visibility, seek/errors, churn/eviction,
slow readers/reconnect and exact retirement, both real Native/Polling backends,
plus fmt/check/clippy and affected regression tests. Full automatic pinned
Java/librdkafka qualification remains mandatory on KAS-27 after coordinator.
Failures and unavailable checks are evidence gaps, never successful acceptance.

Review refinements: records-bearing session partitions rotate to the tail for
incremental fairness (Kafka3.4 FetchSession.scala). Cache completions carry a
separate generation in addition to ID/epoch; close/reset invalidates the original
entry, and old completion/cancellation cannot replace/delete a newer generation.
The single-cell owner lane retains an abandoned-inflight tombstone until actual
owner completion. A multi-batch pass captures the first C and includes only
batches entirely below that C; new wait passes replace ranges and release every
prior read. Native copy work yields at configured cooperative byte boundaries.
Server maximum wait is bounded by fetch_idle_ms, within the client's maximum;
shutdown cancels waits through the tracked connection task. Client socket loss
is detected on the next socket operation, with in-progress waiting bounded by
that deadline. Additional owned files: src/protocol/tests.rs,
src/bootstrap/tests.rs, src/bootstrap/produce_tests.rs and tools/fetch/Fetch.java.

Primary schema/semantics references (consulted Kafka3.4 official source):
https://github.com/apache/kafka/blob/3.4.0/clients/src/main/resources/common/message/FetchRequest.json
https://github.com/apache/kafka/blob/3.4.0/clients/src/main/resources/common/message/FetchResponse.json
https://github.com/apache/kafka/blob/3.4.0/core/src/main/scala/kafka/server/FetchSession.scala
No reference implementation code was copied.

Final acceptance map: docs/evidence/kas-58/README.md. Readback storage source itself
needed no change. The explicit final owned implementation paths are recorded in
its source manifest. The additional deterministic selection hold is test-only,
correlation-scoped and deadline-bounded; production builds contain no pause or
experimental supported path. Large nonreading-pipeline evidence records actual
admitted requests/charged bytes and joined zero-credit retirement, rather than
claiming pressure from small unread packets. Configured terminal reserve funds
the read/assembled-response/reply envelope; native records are copied cooperatively
both into assembly and the ordered reply. The final busy-cell result is retriable
pressure89; a stopped/stale owner is leader-unavailable5.

Final review repair: a terminal read/owner refusal must return no records for the
failed partition, even if an earlier batch was successfully assembled. The listener
owns a contiguous range per partition; refusal clears its encoded length and resets
assembly usage to that range's start. Previously successful sibling ranges remain
valid; subsequent siblings reuse the recovered wire budget. The deterministic
three-partition oracle injects storage56 and pressure89 on the second read after a
real first committed batch; these are explicitly injected terminal outcomes,
not claims of actual on-disk failure. Existing real corruption evidence remains
in the current acceptance map. Every Fetch scenario was rerun independently on
both backends after this material repair, including actual pinned Java readback.
