# KAS-78 charged canonical coordinator owner

Base: `d7e41e95688484677fa4d95933a1d273de3f62a6` (fetched origin/main).
Instructions: `CLAUDE.md`, `AGENTS.md`, feature implementation role,
`.claude/{team,build-test}.md`, `docs/{backlog-fast,CODING_STANDARDS,goals,architecture,mvp,planning}.md`,
current remaining-work ledger, coordinator/codec/ownership/durability/resource designs,
and complete canonical `/home/jason/repos/kyomi-private/skills/backlog-fast/SKILL.md`.
Signing is retired. Independent architecture review preceded executable edits.

## Approved outcome and owned surface

KAS-77 supplies the frozen pure reducer/envelope. KAS-78 adds charged owner state,
exact-source typed canonical admission and post-sync committed queries. KAS-79 owns
genesis recovery before supported coordinator activation; KAS-62 retains integrated
acceptance. No coordinator Kafka API is advertised or implemented here.

Owned implementation: `src/coordinator/{mod,owner}.rs`, `src/cpu.rs`,
`src/cpu/framing.rs`, `src/codec/state.rs`, `src/catalog/{mod,sql,tests}.rs`,
`src/storage/{owner,creation,authority,append}.rs`, the isolated
`src/storage/authority_qualification.rs` fixture issuer,
`src/storage/append/{driver,checkpoint,roll,tests,coordinator_tests}.rs`, plus the
fixture initializer in `src/storage/append/driver/tests.rs`,
`src/io/append_parts.rs`, `src/io/append_parts/qualification.rs`, and the paid
handoff enum annotation in `src/bootstrap/owner.rs`. Documentation: this note and
`docs/evidence/kas-78/README.md`. The I/O additions only extend existing test fault
hooks; no second write path exists.

Completion requires the full selected two-driver canonical fault/resource matrix,
affected catalog/codec checks, independent oracle evidence, formatting/all-target
check/preflight Clippy and independent final-diff approval. Missing evidence is not
completion. No commit/push/PR is performed by the implementation worker.

## Sole owner, pending state and canonical publication

The existing append actor exclusively owns `coordinator::owner::Owner`. It retains
immutable pending and committed roots. A resumable cursor validates all command
preconditions against pending state, stages the complete vector and merges retained
entries once per command. No entry is published before the whole vector succeeds.
Membership installs pending state only after the canonical native framing, disk
and I/O plans exist. It uses the sole existing native append membership operation.

Each prepared effect captures the actual immutable source address/range and command
operation, source generation, group sequence, frame and assigned offset. After
actual canonical write/seal synchronization, publication reconstructs those facts
independently from the completed FramedGroup's retained original native proof,
assigned header and canonical context. A private single-assignment receipt cell
then resolves exact source-generation/sequence/seal-end/command-offset/seal-C facts.
Only afterward does the committed root change. Fence queries cannot observe
placeholder coordinates. Duplicated/reordered context or source/frame/operation
substitution cannot authorize another root.

Committed queries pin one immutable version. Group selection uses stable numeric
slots; offset/fence lookup uses bounded binary searches. Current offset queries mask
committed topic fences. An earlier pinned snapshot retains its earlier linearization
point; releasing the pin cannot publish or roll back state. The mailbox retains its
existing32 fixed cells, including requests whose reply interest was dropped.

Accepted outcome loss or write/sync failure never rolls back to speculative facts.
The owner fences mutation and preserves the prior committed prefix. Cancellation
before membership retires the candidate; after membership it only ends interest.
Actual owner shutdown/failure retains custody until source, query and retired-root
references physically release.

## Role authority and immutable source qualification

The SQL creation/recovery receipt captures durable internal TopicId and bucket
layout. Exact `CreationGrant::from_catalog` and `EpochGrant::catalog` consumption
validates current receipt/root/identity/config/epoch/operation/boot, then installs a
charged immutable role attestation once in the shared scope. Exact reinstallation
is allowed; conflicts are refused. Precreated CPU proofs see that same scope.
Missing role fails closed. Supplied `AuthorityInput` cannot manufacture production
User or internal classification. Fixture role minting exists only under cfg(test).

Generic Native requires an attested User and cannot accept a typed coordinator
marker. Typed CPU qualification consumes the existing exact-source native proof,
checks one-record uncompressed frozen framing, command/key/operation/time linkage
and persisted SHA256 group bucket, and runs the existing CommandValidator on a CPU
worker. The opaque typed result remains speculative. Admission and publication
revalidate current scope/catalog role and canonical owner authority.

Native framing retains its original source proof through actual I/O completion.
The typed wrapper fits the existing AssignedNative proof representation reserve;
a compile-time size assertion enforces that relationship. Raw source diagnostics,
CRC agreement or a caller-supplied summary never become append authority.

## Resource and work bounds

Roots contain separate logical group/offset/fence rows in one sorted fixed-capacity
backing. Group identities have stable slots (max64); offsets sort by slot, TopicId
and canonical little-endian partition bytes (max65536); fences sort by TopicId
(max1024). A maximum of1024 member representations is charged globally. Identity
leases are shared across immutable versions; member replacement representations
and all retained versions remain charged and may cause earlier safe refusal.

Every source backing/reference, row/index allocation, candidate, query result,
receipt and control carries Coordinator/Native and applicable count credit before
allocation/admission. Retaining a larger ingress frame charges its whole retained
capacity conservatively. Old committed, pending, candidate and query-pinned roots
coexist within the same aggregate limits. No count ceiling promises that every
maximum metadata shape fits the byte pool.

Each root reserves one of36 retirement cells before allocation. Final root or
candidate Drop only moves its backing into that preaccepted cell and wakes a
tracked local task. It never traverses the index. This custody survives actor
failure/shutdown and final query release without an allocating enqueue. Actual
retirement drops at most6 rows per poll and yields between roots, retaining array
credit until deallocation. A conservative32-edge/8192-metadata-byte allowance per
row covers nested identity/member/source/backing/quota releases;16 edges/8192 bytes
cover final array/control completion. Maximum per retirement turn is192 edges and
131072 bytes; actual row counts and conservative allowances are exposed separately.

Owner merge work reserves before every reduction, clone or row movement:

- Maximum64 operations,192 conservative reference edges and131072 input/copy bytes
  per turn; group resolution finishes in its own phase before reduction.
- Each reduction reserves16 edges,64 TLV headers,16 decodes,1024 static schema checks,
 768 fixed source bytes and4096 metadata initialization bytes. TerminalGroup adds
 at most65534 protocol-comparison input reads once per command.
- Existing-row cloning reserves8 edges; row movement/copy charges both source and
 destination representation bytes. Finalization reserves16 edges/8192 metadata bytes.
- Per command: at most65536 reductions,66624 retained-row visits and66624 output rows;
 conservative reference allowance <=1581592, plus separately counted lookup pins.
 Group comparison reads at most4194176 bytes (both slices), with protocol comparison
 giving the4259710 combined comparison allowance.
- Initialization touches only emitted rows, at most66624/root; no eager zeroing of a
 whole uninitialized array occurs. Failed partial arrays use the same bounded custody.

The reducer is unchanged. Positive strictly increasing field IDs mean each lookup
of the contiguous required IDs inspects at most11 descriptors; optional tails do
not create a whole-record scan. Reader::take skips payloads in constant work.
Protocol equality has the separate32767-pair allowance above. No prepared-record
index or second semantic reducer was introduced.

CPU native/shape/linkage qualification is a separate bounded worker phase. Existing
codec Progress.bytes are accounting units and are not described as literal reads.
Source length, entry count and fixed schema bounds constrain its total passes;
CPU completion statistics remain separate from owner merge allowance counters.
The existing canonical publication phase processes at most32 fixed effects without
suspension: conservative bound1024 reference edges/131072 metadata bytes, with O(1)
root/custody transfers and no retained-index traversal. It is distinct from merge
and retirement turn budgets; no speculative intermediate state can be queried.

## Refusal and future contracts

Wrong scope/bucket/identity/epoch, malformed or unsupported required structure,
stale/fenced/exhausted versions, deadlines and capacity exhaustion refuse before
membership. Resource pressure stays pressure. Supported coordinator checkpoint/roll
capture is absent: manual capture and automatic roll triggers refuse/stop before
any durable intent. Nonempty internal recovery is refused; nonempty coordinator
checkpoint roots are already rejected by the recovery workspace. KAS-79 and KAS-63
must establish genuine recovery and complete replacement state before activation.

Stable identities, explicit assigned fields and the sole canonical commit boundary
fit future authenticated distributed commitment. Local shard ownership is not
leadership. Rejected alternatives: SQLite offsets journal, listener cache, shared
mutable state, a second append path, per-key history folds, eager full-vector commit
application, an unnecessary persistent-tree framework and unfunded destructor work.

The evidence map records actual gates/failures and limits. These tests establish no
real-client coordinator compatibility, process-restart reconstruction or physical
power-loss durability. Those are not inferred from the owner implementation.
