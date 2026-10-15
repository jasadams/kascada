# KAS-77 coordinator command foundation

Base: `7802035565559f6535a9e3a169211741a99b3bb5` (fetched `origin/main`).
Instructions: `CLAUDE.md`, `AGENTS.md`, `.claude/agents/feature-implementation-engineer.md`,
`.claude/team.md`, `.claude/build-test.md`, `docs/backlog-fast.md`,
`docs/CODING_STANDARDS.md`, goals/architecture/MVP, `docs/planning.md`,
`docs/evidence/l2/remaining-work-plan.json` and the complete canonical
`/home/jason/repos/kyomi-private/skills/backlog-fast/SKILL.md`.
Agent review signing is retired by current user instructions.

## Approved boundary and work plan

The user approved KAS-62 delivery as KAS-77 foundation, then KAS-78 charged owner
and typed canonical commitment, then KAS-79 genesis recovery and fault evidence.
KAS-62 retains integrated acceptance. This implements only KAS-77, dependent on
KAS-12's frozen typed schema and independent fixtures. It does not activate a
supported coordinator execution path.

Owned files: `src/codec/coordinator.rs`, `src/coordinator/{mod,reducer,tests}.rs`,
`src/lib.rs`, this note, `docs/evidence/kas-77/README.md`,
`tools/coordinator_envelope_fixture.py` and
`tests/fixtures/storage-v1/coordinator-native-envelope.hex`.
The foundation was recovered from the explicitly stopped KAS-62 worktree after
inspection of its complete source, staged codec/lib diff and preservation note.
The source tree and index were preserved. The recovery base was
`f02f9a200011d3fc81f377af336f96eb633a9a19`; earlier test results are provenance,
not KAS-77 acceptance evidence.

Plan recorded before implementation: recover the inspected bounded foundation;
qualify all six frozen transitions and independent envelope bytes; add later-entry
atomic candidate refusal, malformed and resource-work checks; run selected
foreground gates; stage only owned files and obtain independent final review.
Completion means reviewed pure transition/envelope behavior and passing selected
gates. No commit, durability, supported coordinator or KAS-62 completion follows.

## Invariants, owner and failure behavior

The reducer has no owning shard or state tables. It returns borrowed candidate
effects. Input structural validation must finish for the entire immutable command,
with exact outer-key, operation and time linkage, before reduction. Each entry's
pre-state must be the exact journal-position projection; the pure API accepts
facts and does not grant capabilities. Module documentation marks this boundary
experimental and isolated. There are no production callers.

Issued generation and completed generation remain distinct. Assignment
publication checks issued generation and state revision independently. Ordinary
admitted offsets retain causal revision witnesses across later group changes;
existing group classification is preserved. Offset expected versions and expiry's
original commit time must match. Topic fences are negative facts and prevent old
UUID offsets. All six transitions preserve exact frozen assigned values without
reading a new clock or inventing identities, operation IDs or versions.

Stale/exhausted versions or floors, impossible semantic state, a fenced TopicId,
malformed structure, unsupported required structure or mismatched identity refuse.
A candidate from an earlier vector entry is discarded when a later entry refuses;
all eligible entries must be staged before exposing any effects. The test-only
collector demonstrates this contract. Enforcing atomic publication in the actual
charged owner remains KAS-78, not an uncharged owner hidden in this foundation.
Unknown accepted append outcomes are outside this pure API; it cannot submit I/O,
assert success, produce receipts, roll back append or publish speculative state.

## Bounds and distribution fit

Command input is capped at one MiB and 65536 entries. Existing structural worker
validation is resumable and validates the full vector, nested values and order.
Reduction inspects a fixed set of typed fields per entry; those fields have
bounded encoded length and `Limits`, but this establishes no whole-owner
admission, aggregate-state, queue, copy or retirement bound. Native envelope
planning performs constant header work, includes all Kafka overhead in the one-MiB
ceiling, and copies at most 65536 bytes per step into caller-owned output. CRC is
an external CPU-worker responsibility. Parsing is bounded framing work, not native
CRC/source/catalog/owner validation or append authority.

Stable TopicIds, explicit assigned fields and expected versions fit later replay
and distribution through the existing canonical append/commit boundary. Local
shard ownership must remain distinct from future distributed leadership. Rejected
alternatives: SQLite offset journal, listener cache, untyped state replacement,
caller-minted successful commitment receipts and an alternative append path.

## Remaining approved slices

KAS-78 must charge retained immutable sources, staging, indexes and exact receipts
before admission, project pending versions, enforce aggregate counts/bytes and
measured total/per-turn work, bind CPU qualification to actual catalog/owner
identity and publish only at the canonical sync/seal frontier. A unique wrapper
is sound only if generic internal admission cannot bypass it. The canonical actor
is the intended authority. Do not hide 65536 mutations in synchronous publish or
use per-key full-history folds; bounded retained-entry scans plus sorted-key
lookup are an option to measure, not an implemented algorithm here.

KAS-79 must validate every retained genesis command before Serving, bind exact
source coordinates/operations/fences, prove live-versus-restart state and unknown,
failed/delayed sync and dropped/reordered/duplicate reply behavior, and hard-refuse
unsupported checkpoint/roll roots until KAS-63 provides complete replacement
state. KAS-63 snapshots and KAS-64 protocol routing remain downstream. Existing
`Core.history` limits are unchanged. KAS-25 retains final integrated qualification.

See [the evidence map](../evidence/kas-77/README.md) for current commands/results
and explicit limitations. Independent fixtures and pure tests establish no
real-client compatibility or physical power-loss durability.
