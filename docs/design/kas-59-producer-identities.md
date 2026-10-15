# KAS-59 producer identity allocation

Base: 78bf28cbc8230023a08d1b913cf6b7dd191fe9a6 (fetched origin/main).
Guidance: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
docs/backlog-fast.md, docs/CODING_STANDARDS.md and implementation role;
goals, architecture, MVP, catalog-authority, append-authority,
ownership-metadata, log-durability and MVP compatibility/design review.
Prerequisite: KAS-23. KAS-60 owns supported idempotent Produce activation.

## Outcome and boundaries

Serve InitProducerId3 nontransactional allocation with fresh durable PID/epoch0.
The catalog SQL worker alone commits count-one reservations through the existing
bounded operation ledger; no listener allocates a volatile counter or caches
unused range members. Retry after a lost reply obtains a fresh ID: committed
reservations stay burned. Arithmetic or ledger exhaustion refuses allocation.
A SQL/publication/namespace failure fences the catalog and returns unavailable;
no receipt is interpreted as proof of a failed reservation. Reopen reconciles
all retained intervals with the durable high-water before publication.

A read-only catalog publication carries stable cluster/broker/directory identity,
boot incarnation and committed producer high-water. Partition owners independently
check that authority plus their existing route/runtime/root binding. Publication
is bounded fixed state and never contains mutable partition retry state. The
catalog worker owns its updates; its publication credit follows the final reader
through shutdown, including partition capabilities. The existing canonical
partition actor still
owns sequence/epoch fencing and append/commit/recovery. Future replicated catalog
commands can preserve the same stable issuer boundary; local SQL is not consensus.

InitProducerId advertisement describes allocation only. Known positive-PID Produce
still returns UNSUPPORTED_FOR_MESSAGE_FORMAT(43), unknown IDs return
UNKNOWN_PRODUCER_ID(59), and stale/fenced authority refuses. KAS-60 owns supported
idempotent Produce semantics and activation. This ticket does not claim producer
idempotence. Transactional IDs and unsupported tagged options refuse; valid v3
previous identity fields request a fresh identity, per the pinned Kafka contract.

Owned files: catalog publication, storage authority, bootstrap control/owner/network,
InitProducerId codec/registry, focused tests and Java generated-code client fixture,
this decision and one current evidence map. Existing reservation SQL is authoritative.
Rejected alternatives: volatile PIDs, preallocating count>1 then trusting an unused
range as issued authority, listener SQL, a second append path, and enabling
idempotent Produce before KAS-60.

Completion requires independent architecture/failure review; codec malformed and
unsupported-field cases; durable catalog recovery/exhaustion/lost-response checks;
actual owner issued/unknown/stale/fenced authority checks; pinned Java3.4 generated
InitProducerId3 allocation and restart evidence; focused failure checks; and the
required formatting, all-target check and Clippy gates. Process crash/restart
checks do not qualify physical power loss or client automatic idempotent production.
