# KAS-23 validation plan

Base: `ff6217bac232757666730bcba580f287789b7572` from fetched origin/main.
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
docs/goals.md, docs/architecture.md, docs/mvp.md, docs/planning.md,
docs/evidence/l2/remaining-work-plan.json and the canonical backlog-fast skill.

Outcome: qualify the completed Kafka path using the existing independent
client callback/wire ACK observer and canonical retained native-log oracle.
KAS-22/71/72 provide current real-client and protocol prerequisites; KAS-20
supplies the separately proven engine failure/resource matrix. Neither engine
receipts nor missing callbacks may become observed Kafka success after recovery.

Owned files: tools/produce/run.py, tools/produce/Produce.java,
tools/produce/test_observer.py, tools/produce/Readback.java and tools/produce/qualify_faults.py, src/bootstrap/produce_tests.rs, src/bootstrap/owner.rs (cfg(test) branches only),
src/bootstrap/tests.rs (test module wiring), src/storage/append.rs (cfg(test) alias for existing checkpoint fixture), src/bootstrap/readback_tests.rs, and this
single docs/evidence/kas-23 acceptance map/evidence directory. Production broker
behavior, new fault frameworks and new indexing subsystems are excluded.

Invariants: sole owner canonical append/commit/roll/recovery; callbacks and
successful captured Produce7 replies bind exact native payload hashes; external
ledger fsync precedes owned SIGKILL; every observed range remains in committed
retained bytes after recovery. Lost replies remain unknown. Histories remain
retained until declared disk refusal, never silently deleted. Test mutation is
limited to stopped isolated roots and explicitly labelled, never power loss.

Checks: bounded None/LZ4 and acks1/all actual Java on Native/Polling, natural
rolling, full readback/public offset and timestamp seek, lost wire response,
actual process kill, isolated fault/refusal/recovery scenarios and actual tmpfs
ENOSPC. Reuse only valid unchanged-source KAS-20 resource/fairness evidence with
exact hash provenance; add affected protocol resource checks. Inventory all
selected exits before repairs. Executable changes require fmt, locked all-target
check -p kascada, project preflight-clippy -p kascada, focused Cargo tests with
--no-fail-fast and affected Python observer checks, foreground to actual exit.

Completion: each retained ticket criterion has exact source/artifact/settings,
actual exit/count and independently verified readback; final independent review
resolves findings. Any production failure is a blocker on this validation ticket,
reported with proposed fix scope/reason/dependencies/acceptance criteria; no
implementation fix or acceptance waiver here. Producer/group expiry and internal
snapshot lifecycle remain separately required; no user-log deletion claim.
