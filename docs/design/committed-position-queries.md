# KAS-57 committed position queries

Base: 7f2c4c52870743dee918fe9d1677f0c12944a177. Instructions: AGENTS.md,
CLAUDE.md, .claude/agents/feature-implementation-engineer.md, .claude/team.md,
.claude/build-test.md, docs/CODING_STANDARDS.md, canonical backlog-fast skill.
Prerequisites: merged KAS-56 and canonical committed readback, replayed epoch
projection, discovery stable identities and Native/Polling I/O adapters.

The append actor remains the sole partition owner. Queries capture L/C/group
sequence and inspect only committed descriptors and committed epoch points.
Timestamp lookup selects the first offset whose actual record timestamp meets
the target, including unordered CreateTime records. NativeValidator projects that
match while validating the complete batch; None/LZ4 use the same decoder and
bounded 64 KiB/128-record steps. One read flight, canonical physical source pins,
response/workspace leases and actor mailbox remain authoritative. Epoch scans
use bounded steps; same-start epochs use the existing final-point replacement
contract. Future distribution extends stable bindings and commitment, without
inventing replicated leadership.

ListOffsets4 and OffsetForLeaderEpoch3 borrow bounded frames and precharge exact
responses. A fixed paid table preserves requested topic groups, including empty
ones. Invalid timestamps are per-partition; every duplicate ListOffsets
TopicPartition gets42 while independent siblings succeed. OFL maps each repeated
entry independently, matching its primary implementation. Immutable position commands travel through the existing one-cell
owner control slot with full binding/authority verification. Slot contention is
explicit refusal; no waiting queue, shared partition state or extra append path.
The partition actor performs all storage access. Missing routes, stale/future
current epochs, unavailable storage, pressure, unknown timestamps and undefined
historical epochs have explicit results. Damage fences rather than fabricates
success. Nontransactional read_committed uses LSO=C; invalid isolation refuses.

Owned files: src/storage/append.rs; src/storage/append/{readback.rs,driver.rs,
tests.rs,roll_tests.rs,readback/tests.rs,driver/tests.rs}; src/codec/native.rs;
src/protocol/{mod.rs,tests.rs,positions.rs}; src/bootstrap/{mod.rs,owner.rs,
network.rs,tests.rs,produce_tests.rs,position_tests.rs}; tests/native_codec.rs;
tools/seek/Seek.java; this note and docs/evidence/kas-57/acceptance.md.
Rejected alternatives: persisted index authority, separate record decoder,
filesystem reads in protocol, speculative A-based latest and fabricated Fetch.

Completion requires final independent review; fmt/check/Clippy; focused bounded
readback/epoch/protocol tests and real Native/Polling wire refusal/tail/restart
checks; pinned Java3.4 beginning/end/timestamp/seek/reconnect APIs and truthful
position validation where usable before Fetch. Fetch/session qualification stays
KAS-58/KAS-27. Process restart is not physical power-loss evidence. Executed
commands, counts, failures and incomplete acceptance belong in the single map.


Primary schema and epoch behavior references: Kafka3.4
[request](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/resources/common/message/OffsetForLeaderEpochRequest.json),
[response](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/resources/common/message/OffsetForLeaderEpochResponse.json),
[ListOffsets](https://github.com/apache/kafka/blob/3.4.0/clients/src/main/resources/common/message/ListOffsetsRequest.json),
and [epoch cache](https://github.com/apache/kafka/blob/3.4.0/core/src/main/scala/kafka/server/epoch/LeaderEpochFileCache.scala).
No reference implementation code was incorporated.

A completed checkpoint publication is not a historical read-source retirement
boundary. Qualification retains the actual source slot through physical cleanup,
observes its explicit no-admission refusal, and allows only bounded fixture retries
while proving unchanged L/C/epoch and final lease retirement. Production queries
continue to refuse honestly. Automatic Java Fetch-driven validation is separately
unproven; explicit generated-codec Java epoch validation and public seek APIs are
recorded distinctly in the evidence map for independent acceptance review.


The semantic-response correction follows Kafka3.4
[KafkaApis](https://github.com/apache/kafka/blob/3.4.0/core/src/main/scala/kafka/server/KafkaApis.scala)
and [ReplicaManager](https://github.com/apache/kafka/blob/3.4.0/core/src/main/scala/kafka/server/ReplicaManager.scala).
Each bounded table stores only borrowed names and ranges; the complete table is
included in the existing pre-admission sizeof scratch charge. No dynamic topic
map, extra queue or storage owner is introduced.

## Accepted-session cleanup admission — KAS-57 correction

The Native discovery/disconnect failure is owned by this work, without a baseline
waiver. Exact cause: listen returns a kernel-accepted socket, then Session::new
calls reserve_task for cleanup after Foundation.close has closed runtime admission.
The same Exhausted variant represents that lifecycle gate; measured Native,
Ingress, Operations and owner quotas all had spare capacity and zero refusals.
The listener promoted the lifecycle race into a fatal worker error.

Invariant: before starting accept, hold socket/count custody, connection task and
ledger, session cleanup task and metadata, immutable discovery/control references,
and endpoint representation. The listener owns this linear plan. An unused plan
refunds without kernel work. Once a socket is accepted, attach only consumes the
funded session; no runtime-admission check or new credit acquisition occurs.
Closing stops new request work, while the original Session cleanup retains the
socket/count/metadata through actual shutdown, operation terminal and close.
Genuine quota pressure remains a pre-accept refusal; invariant/runtime errors are
explicit, not blanket retried or treated as graceful close.

PreparedSession wraps the existing empty Session and its existing cleanup permit;
there is no extra queue, fallback writer, migrating task or quota increase. Each
listener holds at most one prepared connection. Future remote routing and partition
commit boundaries are unchanged. Qualification must force Closing precisely after
real accept/before attachment, verify no attachment admission, physical peer close,
tracked cleanup and zero final leases, plus genuine preclaim pressure/refunds.

This correction additionally owns `src/transport.rs`, `src/bootstrap/network.rs`
and `tests/transport_contract.rs`. Attachment runtime/linger failure returns the
original accepted stream, descriptor credit and prepared cleanup custody without
allocation; the listener awaits actual close before returning them. The API requires
a fresh exclusively owned socket, with no external owner changing SO_LINGER.
Session::new uses the same returned-custody failure boundary for existing callers.
