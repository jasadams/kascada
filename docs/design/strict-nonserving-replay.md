# KAS-44: strict owned nonserving recovery

Base: `4c8360017fca15f983e8db53314cd5906527fd87`. Instructions: `AGENTS.md`,
`CLAUDE.md`, `.claude/agents/feature-implementation-engineer.md`,
`.claude/team.md`, `.claude/build-test.md`, `docs/CODING_STANDARDS.md`, and
canonical `/home/jason/repos/kyomi-private/skills/backlog-fast/SKILL.md`.

The observable outcome is one owned NONSERVING result after reopening Stable
state under the root lease and supplied partition authority. Custody owns every
imported descriptor and physical charge; the existing private replay workspace
owns producer/epoch values. SnapshotInspection remains the sole image validator,
FramingScan the sole ordinal/rolling-seal validator, and Stored native CPU
validation and canonical reducers remain authoritative. No result grants append,
Serving, sync qualification or production catalog authority.

Owned implementation files: reconciliation_state.rs, reconciliation_custody.rs,
source_replay.rs, replay_workspace.rs, replay_group.rs, codec/framing_scan.rs,
retained_object.rs (sealed replay-qualification trait integration only),
one recovery composition module and exports,
focused tests, this note, and L2.6 in l2-implementation-plan.md.

Prerequisites KAS-18/KAS-32 are complete; KAS-67 supplies exact inode/named-state
custody and KAS-68 supplies retained-file lifecycle. Existing replay only accepts
empty origin state, so add a bounded loader to its fixed backing. Restore the
qualified required checkpoint exactly, including L, producer retry rows, epochs,
and durable broker time; never reconstruct expired producer state from older
retained records. Structural validation before the exact checkpoint source
position must still validate native records, command schemas, CRCs, ordinals,
rolling seals and contiguous frontiers. Only later groups apply reducer effects.
The checkpoint source must be present and its position must be a real complete
header/seal boundary with matching C and global group sequence.

Reject missing state/checkpoint/Active/source, pending roll, foreign identity,
wrong reference/hash/revision, unsupported required structures, complete/interior
damage, and incomplete tails. Refusal/cancellation retains custody until existing
actual retirement; no empty fallback, repair, truncation or publication occurs.
Actual input, cursor, result, future and fixed backing layouts are precharged;
all loops yield at bounded quanta and accepted work owns inputs through retirement.

Rejected alternatives: fresh-origin semantic replay violates checkpoint expiry
semantics; checkpoint-only replay misses older retained corruption; a second
parser/verifier duplicates authority; automatic tail repair belongs to KAS-48.
The local supplied authority continues to distinguish shard ownership from future
distributed leadership. KAS-45 and KAS-50 own resync and actor transfer.

Completion evidence: real none/LZ4 Stable multisegment close/reopen fixtures,
independent exact state/frontier/native bytes, expired pre-checkpoint state,
missing files, damaged snapshots/identity/required structures, repaired-CRC
malformation, ordinal/rolling-chain/interior damage, pressure/cancellation and
unknown outcomes. Run fmt, locked all-target check, preflight Clippy and focused
real-file tests through dev-build; independent review is required. L2.6 is the
sole current recovery evidence map; no Kafka, power-loss or integrated KAS-20
qualification is claimed.

## Retained prefix entry

Independent anchor analysis confirms durability permits deleted whole prefixes.
The state/CP lacks an oldest-retained predecessor sequence, so the canonical
FramingScan now offers an explicitly provisional first-retained mode. It derives
the first complete seal sequence from the inspected bytes; subsequent groups
require exact +1 with overflow refusal. Every ordinal, previous seal position,
rolling CRC, C/offset and epoch check stays active. Match every Sealed inventory
terminal and the exact required CP boundary before qualification. A constant
sequence shift therefore fails the authenticated state/CP operands. No copied or
fabricated predecessor FramingAnchor enters this path.

Historical C/epoch comes from the qualified oldest header; unknown preceding
EpochStart is represented by absent historical EpochPoint. Structural Native
validation still checks exact offsets/epoch and companions. Historical observed
broker times are monotonic and may not exceed checkpoint time; the CP restores
its exact durable time, including activity outside the retained prefix. Full
origin sources retain their stronger exact-time/origin checks.


Required checkpoint filename generation is allocator identity, while its envelope
revision is checkpoint revision. Validate both through their authoritative
representations and the state reference's whole-file SHA; do not equate these
separate counters. Real generation7/revision3 fixtures exercise the distinction.

Result ownership includes state/CP images, fresh canonical custody and the private
workspace; no borrowed reader or unqualified provisional terminal escapes. The
entry precharges its actual future layout before polling. Result/name/row/key and
selection backing are separately precharged before allocation; names use fixed
Copy-only ASCII cells. Existing custody provides bounded descriptor retirement.
Typed refusal causes preserve IO, pressure, codec, reducer and ownership evidence;
interrupted work returns no result. Real complete post-checkpoint Active groups
may be adopted despite an unknown prior reply, but D/C durability and write rights
remain unqualified until KAS-45 resynchronizes the recovered prefix.

### Independent review repairs

KAS-44 reuses KAS-68 `RetainedObject` slots in reconciliation custody. Each
historical Sealed source is imported, verified by the sole SourceReplay kernel,
matched to its named metadata, adopted with its original physical ledger and
opaque complete-source proof, and physically closed before importing its
successor. Cancellation keeps the entry and ledger in existing retirement
custody. The cache bound is two root descriptors (RootLease lock plus
DirectoryHandle), State, checkpoint and one source; history length does not
increase cached descriptors. No alternate parser or accounting engine is
introduced. Result APIs expose immutable facts and bounded owned source
readback through canonical reopen/pin/close, with no raw FileHandle, directory
or owner aliases. Historical readback requires one additional admitted cache
slot while the Active source remains open and returns pressure/refusal when no
slot is available. Four transient
backings use fallible exact reservation after admission; partial allocation
refusal uses the same custody retirement path. Focused acceptance includes
six sources exceeding cache capacity five on both backends and partial allocation
refusal, in addition to the existing eight strict replay cases.

Final repair validation: `scripts/dev-build cargo test --locked --no-fail-fast
-p kascada --lib storage::recovery::tests` passed 11/11 on polling and native
(`KASCADA_TEST_DRIVER=native`), each exit 0. The same command with
`storage::source_replay::tests` passed 4/4 and with
`storage::reconciliation_custody::tests` passed 30/30 on polling, each exit 0.
Final `scripts/dev-build cargo fmt --all -- --check`,
`scripts/dev-build cargo check --locked --all-targets -p kascada` and
`scripts/preflight-clippy.sh -p kascada` each exited 0. All commands ran in
foreground and completed. The preliminary cache stress at capacities three and
four refused before source admission; inspection established the two root
charges and corrected the acceptance profile to five, with six source files.
No sync, recovered actor, production Serving, Kafka or integrated recovery
qualification is claimed. Independent review of this repaired diff remains a
separate completion prerequisite.
