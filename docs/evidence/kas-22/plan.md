# KAS-22 combined qualification recovery

Base: 6b8bf61f7356020471e08cd97635d9a4ac95bb67.
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
docs/goals.md, docs/architecture.md, docs/mvp.md, docs/design/mvp-compatibility.md,
docs/evidence/l2/remaining-work-plan.json.

Owned files: tools/fetch/Fetch.java and docs/evidence/kas-22/** only.
Outcome: one current combined acceptance map, independent literal/native wire and
actual pinned Java3.4 non-idempotent None/LZ4 produce/read/lookup/seek/reconnect
with per-session automatic correlated OFL3 after explicit public epoch-bearing
seek; both owners and isolation modes, Native and Polling.

Prerequisites: merged KAS-20/21/55/56/57/58/71/72. KAS71 supplies truthful
Metadata9, KAS72 bounded FIFO control admission. No production changes permitted.
Historical prior worker artifacts are copied byte-for-byte under history-20261014;
the original dirty worktree/index remains read-only and untouched. Its failures
are historical, never current successful evidence.

Refusal/unknown: unsupported/malformed/pressure and cancelled/lost outcomes remain
truthful; missing acceptance evidence blocks completion. Any production gap is
reported with proposed separate scope/reason/dependencies/acceptance, never fixed
here. No waiver of required semantics. Librdkafka remains KAS27/28 and unchanged
default idempotent Java remains KAS24.

Checks: foreground scripts/dev-build fmt check, locked all-targets check -p kascada,
scripts/preflight-clippy.sh -p kascada; combined bootstrap/protocol/readback and
transport/replies/resource/routing contracts on both drivers, Cargo --no-fail-fast.
Every independent selected scenario executes before repairs; record every actual
exit/failure and preserve logs. Completion requires all retained criteria with
artifact/source provenance and independent final evidence review; coordinator owns
commit/PR/current-head CI. Injected delay around actual I/O is distinguished from
physical power loss. Existing canonical ownership/commit boundaries are unchanged.
