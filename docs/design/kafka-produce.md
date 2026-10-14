# KAS-56 bounded non-idempotent Produce7

Base: 6baddeb1a04bfef2215435b5ca03b5a4ebe648f6. Instructions: AGENTS.md,
CLAUDE.md, .claude/team.md, .claude/build-test.md, docs/backlog-fast.md,
docs/CODING_STANDARDS.md, implementation role and canonical backlog-fast skill.
KAS-55 discovery/bootstrap and the existing codec/routing/append durability
boundaries are prerequisites. This document is the decision and acceptance map
outline; executed evidence belongs in docs/evidence/kas-56.

The connection borrows Produce7 from its funded immutable ingress frame. The current native admission envelope is one Kafka batch per partition record_set;
concatenated batches are refused without partial mutation. One
request has at most 128 destinations; count/length checks precede traversal.
Topic blocks and destinations must be unique. Null or empty records receive a
partition refusal; unsupported transactional IDs never dispatch mutations.
Produce7 alone is added to the supported API registry; no producer-ID allocation,
Fetch, groups or transactions follow from this activation.

The existing routing aggregate gets a sparse constructor. Absent slots are
already terminal; real destinations carry exact immutable Binding and source
ranges. Each owner has one bounded 32-entry canonical routing mailbox. The
existing owner loop fairly alternates control and data, reaps tracked terminals,
and prepares data in mailbox order. The narrow process_prepared seam reserves
partition-before-global task/terminal custody, retains the exact source alias,
then awaits bounded native CPU validation and submits to AppendHandle before
preparing the next envelope. Only terminal append waiting launches independently.
This prevents asynchronous CPU completion from reordering same-partition submits,
while synchronization proceeds independently across partitions. The public raw
routing fixture API continues through the same implementation with immediately
ready preparation. No protocol task opens a file or mutates partition state.

AppendHandle aliases contain charged immutable scope/mailbox references. One
owner-local AppendDriver remains the sole mutable partition/log authority.
Native validation enforces CRC/records/limits/attributes through the existing
bounded CPU path, then rejects positive producer IDs before append submission.
None/LZ4 record payloads retain their original backing. Canonical assignment only
edits documented Kafka batch headers; keys, nulls, headers, CreateTime timestamps,
record order and compressed bytes follow the native storage contract.

For RF1, acks=1 and acks=-1 both use the stronger existing CommittedAppend boundary:
actual ordered writes, segment synchronization, required publication barriers and
committed owner publication. Successful offsets are assigned base offsets;
CreateTime responses use log_append_time=-1 and unchanged log_start=0. The policy
makes no claim that Kafka universally requires per-request synchronization.
acks=0 has no response; its ordinal stays occupied until every destination is
terminal. A failure closes the connection after terminal accounting.

A request timeout returns REQUEST_TIMED_OUT with base_offset=-1 for unresolved
partitions. Timeout is an unknown outcome, not proof of no append. Completed
partitions retain their actual result. A retained charged request-credit witness
stays with the routing aggregate after its response ticket is detached, so reply
completion cannot retire source, operation, request or I/O obligations early.
Pending envelopes lose interest; already accepted preparation/append work drains.
Disconnect similarly detaches interest without undoing accepted mutation. CPU
and I/O receipts retain actual resources until their physical terminals.

Well-framed unsupported required_acks values receive INVALID_REQUIRED_ACKS(21)
for every requested partition before routing/append admission; the ordered
connection remains usable. Malformed lengths/counts still refuse framing.

Errors: invalid required acknowledgements=21, corrupt/malformed native input=CORRUPT_MESSAGE(2), oversize=10,
unsupported attributes/transactional IDs=UNSUPPORTED_FOR_MESSAGE_FORMAT(43),
unissued producer IDs=UNKNOWN_PRODUCER_ID(59), stale/nonserving owner=5,
resource admission quota pressure=THROTTLING_QUOTA_EXCEEDED(89), expired/unknown=7, and storage/CPU infrastructure failure=56.
No retriable error means proven no mutation unless routing explicitly refused
before acceptance. Unsupported framing/version/duplicate destinations close
without a fabricated success.

Rejected alternatives: discovery-cell data dispatch (serializes slow sync across
partitions), async validation+submission races (reorders accepted input), a second
append/log writer, byte-copy/recompression, fake producer allocation and releasing
request credits when a timeout response is sent. Sparse inline slots bound the
current integration without introducing a dynamic scheduler or waiter framework.
Future remote transport replaces local mailbox destinations while preserving
stable identity, assignment/leader fencing, admission and commitment boundaries.

Required completion evidence: fmt/check/Clippy, independent codec/wire oracles,
partition refusal without offset mutation, two actual owners, acks0/1/all,
timeouts, delayed validation/write/sync/publication, post-admission lost reply,
retained credits through actual completion, same-root restart, real pinned
Java3.4 non-idempotent None/LZ4 automatic clients, and independently persisted observed-wire
ACK ledger. Ledger success derives only from successful decoded wire responses or
client delivery callbacks; broker receipts cannot substitute. Lost reply/ledger
persistence races remain unknown. Arcstream stays unchanged. KAS-23 later qualifies
integrated pressure/wire durability; physical power loss remains separate evidence.


## Reviewed acceptance sequencing (2026-10-14)

KAS-56 retains native Produce7 preservation/refusal, two owners, acks0/1/all,
unknown timeout/lost reply, bounded retirement, delayed validation/write/sync/
namespace, Native/Polling, and Java3.4 automatic producer with independent
kill/restart observed-ACK evidence. Only automatic librdkafka qualification moves
to KAS-28 after genuine Fetch (KAS-58) and coordinator prerequisites; KAS-27 owns
Fetch session variants. KAS-22 owns final real-client evidence, KAS-23 integrated
pressure/durability, and KAS-24 unchanged-default Java idempotence. KAS-64 remains
gated by KAS-25. Historical failed runs remain incomplete evidence.

## CPU dispatch contention correction (KAS-56)

The real Java default-budget reproduction observed queue mutex contention with
ValidationJobs occupancy two of four. Returning quota pressure from that lock
race is false overload; framing can encounter the same race after projection.
Existing CPU execution credits remain authoritative and their limits do not grow.

The owning CPU adapter will retain each original prepared Job through bounded
pending dispatch. A preclaimed actor-local ready cell and prelaunched dispatch/
retirement task follow the existing append-parts preclaim model. Normal submit
publishes immediately; framing prepares the same representation before membership
or projection, then freeze publishes with no new resource admission. Dropping a
receipt cannot cancel dispatch. Pre-projection cancellation refunds the original
job; post-projection failure follows existing terminal engine fencing.

At most MAX_JOBS fixed wake cells are funded in Shared and claimed under the same
execution credits. Registration precedes a queue try-lock recheck. Every queue
unlock notifies registered waiters outside the lock. Worker park/unpark replaces
queue-bound condvar sleeping so the idle unlock seam cannot lose a wake. Callback
panics retain supervisor failure and finite cleanup. Completion readiness still
requires terminal plus actual execution retirement; original Job/resources remain
alive through pending dispatch and execution.

Rejected alternatives: blocking a shard on queue.lock, increasing quotas,
unbounded retries, timer polling, retaining pending work only in a droppable public
receipt, and fresh task/resource admission after framing projection. The correction
changes execution transport, not owner authority, append semantics or distributed
routing identity. A proven nonblocking atomic waker supplies the fixed wake cells.

Required proof: real held-lock Pending with shard progress and retained resources;
release/register, close, callback panic, multiple waiter and cancellation races;
projected framing contention without false fencing; genuine quota refusal;
existing actual-retirement checks; four-case real Java reproduction; complete
Produce Native/Polling delayed-boundary and observed-ACK/restart qualification.


## CI fixture ownership and explicit inputs

KAS-56 test cleanup releases only a live broker's own physical-root hold. An
unrelated normal shutdown or Drop cannot advance another root's validation,
write, sync or publication boundary; the deterministic regression and full
default-parallel suite cover this ownership rule. No production path changes.

The real Java producer test is required. CI installs Java17 and obtains all three
SHA-pinned dependencies from the shared artifact manifest; Rust preflight checks
those same hashes and availability before broker startup. Local commands and
explicit classpath preparation are documented in .claude/build-test.md. The
namespace input is a checked-in hashed batch generated by the unmodified pinned
Java3.4 builder, with separate provenance; it proves native-codec input, while
actual automatic producer and observed-wire ledger runs prove client acceptance.
