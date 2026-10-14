# KAS-58 Fetch11 acceptance map

Base: f7b890c340893d64d790e339b4aac2d7f17a4aee (KAS-57/PR32). Fetch11
is activated only through the real canonical committed readback and immutable
owner routes. [Design and invariants](../../design/kas-58-fetch.md).
The source manifest records the final implementation artifact before delivery;
review, commit/PR and current-head CI belong to the coordinating worker.

## Evidence

Every selected command used the ticket worktree's foreground build queue and
blocked to its actual exit. fmt `--check`, locked all-targets `cargo check -p
kascada` and `preflight-clippy.sh -p kascada` exit 0 on the final source.
Java17+ dependencies were prepared by `tools/produce/prepare_java.py` with the
shared pinned SHA checks; actual Kafka client is 3.4.0, not a mocked client.
Both Native (startup must succeed with Native) and Polling were exercised.

| Contract | Independent evidence / scope |
| --- | --- |
| Fetch11 schema, truncation, trailing data, bounded counts and invalid fields | `kafka_fetch_codec_prefix_limits_and_invalid_semantics`; literal wire builder and separately parsed wire replies; protocol literal API/version registry gates |
| Request-wide/per-partition bytes, oversized first batch, containing-batch seeks, committed HW, LSO=HW, log-start and empty aborted metadata | `kafka_fetch_wire_bytes_waits_sessions_reconnect_fairness_errors`: real None/LZ4 native logs on two owners; exact preserved record bytes, HW/L and independent response schema assertions |
| Full/incremental sessions, suppression, expected epoch/errors, forgotten partitions, close, reset, cache/idle eviction, reconnect and fairness | Same wire test plus `kafka_fetch_cancellation_tombstone_and_reset_generation_unit`; broker cache shared across connections, records-bearing partition rotation, generation-guarded cancellation/reset |
| Byte threshold and deadline | Wire test independently checks nonzero min/wait at empty C and immediate min=0; `kafka_fetch_wait_new_commit_disconnect_slow_reader_retirement` admits a real wait, commits via real Produce and observes new HW/data |
| HW does not leak later commits during multi-batch assembly | `kafka_fetch_captured_hw_excludes_commit_between_batch_reads`: explicitly injected selection pause after first committed read, actual concurrent durable Produce advances C6 to C9, first response remains HW6 with only original two batches; later Fetch returns third batch at HW9 |
| Real client readback | Independent `kafka_fetch_actual_pinned_java_seek_poll_preservation`: ordinary Kafka3.4 consumer seek inside a batch, poll, exact offsets/nulls/key/value/header/timestamp checks for read_uncommitted/read_committed. This is focused implementation evidence, not full automatic client qualification |
| Cancelled owner calls and stale session generations | Unit test polls the actual Slot call, removes accepted request then drops caller future; unavailable tombstone survives until explicitly injected owner terminal completion. Actual cached old/new generations cannot resurrect or delete replacements. Unit/injected evidence, not disk/client recovery qualification |
| Large responses, nonreading clients and exact resource retirement | `kafka_fetch_large_native_nonreading_pipeline_pressure_and_exact_retirement`: actual 1,048,472-byte native batch, two sockets with 4096-byte receive buffers and four pipelined Fetches each. On each backend after 100 ms, two requests remain admitted and 1,064,927 response bytes remain charged. Real joined shutdown asserts every memory pool and count equals zero |
| Later-batch terminal refusal | `kafka_fetch_later_batch_refusal_discards_records_and_reclaims_sibling_budget`: three actual partitions; explicitly injected second-read storage error 56 and owner pressure 89 after a genuine first committed batch. Both responses have empty failed-partition records/HW/L=-1, preserve 2160 bytes for the earlier successful sibling and reclaim 2160 bytes for the later successful sibling under a 4321-byte request limit; actual joined shutdown checks every lease/count is zero |
| Corruption, disk read failures, canonical cancellation/order and blocked transport writes | Reused affected readback3 tests plus routing/replies/transport/resource51 tests, including actual nonreading-peer partial-write/deadline drain and genuinely blocked-write cancellation tests. Fetch uses that same transport/reply custody path |
| Transaction refusals and append durability remain authoritative | Existing Produce admission refuses transactional batches; affected bootstrap integration also reruns actual Java producer and delayed validation/sync/namespace ACK fixtures, rather than replacing them with Fetch mocks |

The final focused logs contain all eight Fetch scenarios on the final repaired
source for each actual backend, each independently executed with exit 0. This
includes fresh pinned Java readback, wire/session/byte/deadline, cancellation/reset,
HW isolation, slow-reader pressure, codec and later-batch terminal failure evidence.
The preceding integrated revision passed all 32 bootstrap, 10 protocol, 3 readback
and 51 contract tests per backend, including unchanged producer/delay/ACK coverage;
its logs remain preserved. Subsequent changes are the three additional evidence
scenarios/test-only pauses/refusals, explicit busy-owner Fetch pressure error 89,
and terminal-refusal assembly rollback. Fresh final static checks and the complete
Fetch inventory cover these changes; unaffected broader integration passes are
reused rather than represented as fresh final-source runs.

## Failure inventory and repairs

All independently selected backend scenarios were collected on the same revision
before repair. Initial wire-only (pre-advertisement) tests passed both backends;
these are intermediate evidence only. After server wait was capped by idle budget,
a 30 ms fixture requested 70 ms and wrongly expected at least 60 ms: both backends failed
that assertion. Fixture now gives 300 ms budget, retaining 70 ms deadline assertions
and separately proving eviction after 350 ms.

A later complete inventory found the same failures on both backends: incremental
cooperative reply fills returned 0 to `RequestTicket::with_response`, whose contract
requires a complete length >=8. Wire/new-commit reads saw EOF and the independently
run Java consumer could not complete; each partial fill now preserves the full
encoded response length and publishes only after all chunks finish. Discovery's
literal compact ApiVersions count expected 6 after activating a sixth API; its
assertion now independently expects 7. Protocol/readback/contracts and cancellation
unit passed throughout that inventory. Panicking broker fixtures subsequently
aborted during cleanup (SIGABRT); neither aborted executable was counted as green.
Repaired independent scenarios and the integrated matrix all exited 0 before the
last targeted evidence additions. No unrelated failures were fixed.

Final independent review found one major error: a later-batch read/owner refusal
changed HW/L to -1 while retaining an earlier assembled native batch. The listener
now sets that partition's record length to zero and rolls assembly `used` back to
its start on every terminal refusal. Earlier successful siblings stay intact and
later siblings can reuse the reclaimed request budget. The independently parsed
wire test injects both storage 56 and pressure 89 only after a real first read; both
backends report failed_records=0 and earlier/later sibling_bytes=2160. All 16 final
Fetch outcomes were collected on the same revision and passed before staging;
no executable failure remained in this repair inventory.


## Supported limits and remaining qualification

Consumer Fetch11 only; replica Fetch and invalid isolation/epochs/limits refuse.
No transactions are implemented; read_committed is truthful for the supported
nontransactional log. Session admission may honestly return a full sessionless
response; pressure never creates a pretend cached session. Wait count, cache count,
partitions, native batches, assembly and reply bytes are bounded before allocation.
Server wait is at most client max_wait and configured fetch_idle_ms. Socket loss
while waiting is observed at the next socket operation; tracked shutdown cancels
waits and retains accepted read/transport obligations through actual retirement.

Full automatic pinned Java/librdkafka session/offset/pressure/reconnect/retirement
qualification remains mandatory on KAS-27 after genuine coordinator readiness,
with application qualification on KAS-28. No Arcstream code, serializers or client
settings were changed. Physical power-loss, complete application compatibility,
performance and distributed broker claims are outside this focused evidence.
