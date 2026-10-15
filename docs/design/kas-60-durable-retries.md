# KAS-60 durable producer retries

Base: dc61f9e555e124c0a570b77c632fadcfc693c624 (fetched origin/main).
Instructions: CLAUDE.md, AGENTS.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
canonical backlog-fast skill; goals, architecture, MVP, native log durability,
ordered-append, duplicate-admission, kafka-produce and KAS-59 producer authority.
Current ledger: docs/evidence/l2/remaining-work-plan.json. KAS-59/PR38 is the
allocator prerequisite; KAS-61 owns checkpoint/expiry lifecycle qualification.

## Outcome and owned changes

Activate issued nontransactional producer IDs in existing Produce7, using the
canonical AppendDriver, fixed-five-range reducer and owner table. Expected code
files: src/bootstrap/owner.rs, src/protocol/producer_id.rs (stale capability
comment), src/bootstrap/producer_id_tests.rs, src/bootstrap/produce_tests.rs,
src/bootstrap/fetch_tests.rs (independent wire oracle), new
src/bootstrap/producer_retry_tests.rs, src/bootstrap/producer_retry_relay.rs and
tools/produce/RetryProducer.java. This note and docs/evidence/kas-60.md record
choices and acceptance evidence. The canonical producer reducer/owned state and
append/replay algorithms need no replacement: prior qualified machinery already
expresses the required ownership and ordering contract.

Bootstrap fault fixtures must install the same actual catalog producer authority
as ordinary startup. Previously their None authority permitted only PID-1 and
would refuse issued idempotent requests before the intended physical hold.
Supplying Some(known) corrects fixture composition without inventing authority.

The bounded Rust relay accepts at most 16 connections, at most 1MiB per frame,
five retained faulted requests and at most 32 distinct committed batch trace rows.
It reads five actual Java Produce requests before forwarding each to the real
broker. It observes all five actual durable replies, suppresses them and closes
that TCP connection. Every affected sequence/partition must reappear after actual
reconnect with its original response offset and bytes. The twelve Java sends
use only bootstrap/serializer properties; idempotence, retries, acknowledgements
and max-in-flight remain unchanged Java3.4 defaults. A bounded stdin phase lets
the test admit a higher producer epoch through the actual canonical owner before
Java attempts another old-epoch send. Real Fetch reconciles all resulting records;
relay receipts alone do not prove absence of duplicate append. Relay socket tasks
join at shutdown and Java is killed/reaped if a test fails.

The partition actor alone orders native batches and paired ProducerActivity
commands. Its projected state fences later admissions; committed state and retry
receipts publish only after the actual seal synchronization. Cancellation removes
interest, never accepted work. Five retained sequence ranges return their exact
original offsets. Higher epochs require sequence zero and fence later lower
epochs; modular arithmetic remains the shared live/replay reducer. Genuinely
absent state permits nonzero initial sequence under the reviewed Kafka contract.
Future distribution preserves stable catalog issuer authority, partition binding
and the existing deterministic command/commit boundary.

A changed valid payload with an identical retained sequence range returns the
first receipt: docs/design/log-durability.md explicitly requires sequence-based
Kafka idempotence. Content hashes would change this contract and are rejected.
Nonmatching overlaps/gaps return OUT_OF_ORDER_SEQUENCE_NUMBER(45); stale producer
epoch returns INVALID_PRODUCER_EPOCH(47); unissued PID returns 59. Expired deadline
returns 7 with unknown outcome; pressure 89 and storage failures 56 retain existing
custody/fencing rules. Transactions remain unsupported 43. No listener-side state,
second append path, new storage schema, unbounded history or client-setting
changes are introduced.

## Evidence and completion

Prepare SHA-pinned Java3.4 dependencies. Run baseline focused producer/append and
reducer tests before edits, collect all failures, then qualify final source.
Add independent literal wire assertions for five retained ranges, pending retry
under held sync, lost reply/reconnect, changed-content duplicate, nonmatching
sequence, modular wrap, higher epoch and cancellation/delayed-commit fencing.
Use real unchanged-default KafkaProducer sends on two owner partitions and a
bounded TCP fault relay for actual automatic retry/reconnect with lost replies;
never disable idempotence or change max-in-flight. Reconcile committed data via
canonical real readback/offset queries and restart where relevant, without
absorbing checkpoint/expiry acceptance from KAS-61.

Required gates: scripts/dev-build cargo fmt --all -- --check;
scripts/dev-build cargo check --locked --all-targets -p kascada;
scripts/preflight-clippy.sh -p kascada; selected producer/reducer/append tests
and affected integrated matrix using --no-fail-fast and polling driver when native
is unavailable. Every command runs foreground to exit. Completion requires actual
Java and canonical failure evidence, bounded resource retirement, all gates green
and independent review of final staged diff; unrun checks remain explicit gaps.
