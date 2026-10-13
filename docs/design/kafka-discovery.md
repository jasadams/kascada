# KAS-55 bounded negotiation and discovery

Base: 4b2b370ae815c7286f6f9b5a0cbff7931e4122a8. Instructions: AGENTS.md,
CLAUDE.md, .claude/team.md, .claude/build-test.md, docs/backlog-fast.md,
docs/CODING_STANDARDS.md and implementation role. KAS-21's durable bootstrap
is prerequisite evidence, not protocol compatibility evidence.

Owned: src/protocol/, src/lib.rs, src/bootstrap/{mod.rs,owner.rs,network.rs},
src/bin/kascada.rs, tools/discovery/, focused discovery tests and this design/evidence map.

One registry activates ApiVersions0–3 and Metadata8. The Kafka 3.4 primary
request/response JSON schemas govern field order and flexible tags. No other API
is advertised. Unsupported ApiVersions returns its schema-defined v0 error with
negotiation range; other unsupported/malformed requests close the connection.
Unknown topics return UNKNOWN_TOPIC_OR_PARTITION; invalid names return
INVALID_TOPIC_EXCEPTION. Auto-creation is disabled broker policy. Security is
absent; requested authorized operations reflect unrestricted resources.

The connection owns count admission before prefix, ingress byte admission before
body allocation, exact encoded response admission before owner probes, and one
request at a time through the existing ordinal ledger. Pipelined wire requests
remain ordered. Slow reads/writes have finite deadlines; disconnect drains Session
and submitted I/O. Each listener/socket/task and immutable routing snapshot has
precharged bounded custody. Parsing borrows the funded frame; no request arrays
or strings are allocated. Count and length validations precede traversal.

The durable FinishBoot view and exact ready receipts build immutable discovery
routes carrying stable PartitionId, owner token, assignment, config and leader
epoch. Each partition is verified by its actual canonical owner through the
existing bounded owner control cell; the owner checks current append readiness
and exact binding. A precharged result vector records each exact route separately;
only refused partitions return LEADER_NOT_AVAILABLE with no leader/ISR. Cell contention refuses with retriable availability, without
unbounded waiting or retry. Protocol never performs filesystem/SQL I/O. Local
shard assignment does not become distributed leadership. Future remote routing
replaces the owner-control transport while preserving these identities and
checks. Metadata advertises only the endpoint of its accepting listener.

Rejected: volatile definition-only readiness, unsupported version ranges, a new
runtime/append path, response growth after dispatch, one task per request and
unbounded retry queues. Accepted discovery has no mutation/commit uncertainty;
loss of response interest merely discards a read-only result. Runtime/owner
failure never authorizes fabricated success.

Completion requires fmt/check/Clippy; focused schema, malformed/truncated/tag,
length/count/byte, pipeline/slow-reader/disconnect and two-owner checks; real pinned
Java3.4/librdkafka2.12.1 discovery through both listener endpoints; independent
architecture/failure review. Produce, Fetch, groups, admin, security, transactions
and physical power-loss qualification remain unsupported/outside KAS-55.

Primary schemas: https://github.com/apache/kafka/tree/3.4.0/clients/src/main/resources/common/message


The Discover control operation runs inline in the existing supervised owner loop.
One precharged control cell per owner bounds command/result count (maximum two
across this bootstrap), and the existing paid future funds bytes before allocation.
It reads canonical scope/actor gates only, with no file I/O, mutation, partition
execution task or accepted append. Connection tasks retain global execution/count
custody. Data operations in KAS-56 must use canonical routing's partition-before-
global admission; this control read never grants append authority.

All listener sockets/descriptor/task custody are bound in a fixed eight-entry
startup array before any serving task launches. Launch-all has no await before
the startup future yields. A failed second bind therefore activates no handler,
publishes an immediate startup error and closes held sockets through Foundation
retirement. serve is an additive CLI mode:
`kascada serve definition.txt polling 2`; the optional shard count is validated
by existing BrokerConfig/WorkerOptions. SIGINT/SIGTERM request normal Foundation
shutdown; provision continues to drain without opening Kafka sockets.

Polling and explicit Native startup (Fail policy, no driver fallback) both passed
production discovery/client qualification. Four focused discovery tests also honor
Native via KASCADA_TEST_DRIVER; the independent connection-quota fixture explicitly
selects Polling and is not counted as Native evidence. Both drivers' pinned clients
passed both listener endpoints, fresh startup and same-root restart. The current
single evidence map records artifact/source relationships and the narrow subsequent
review repair; native/polling availability is no longer merely assumed.
