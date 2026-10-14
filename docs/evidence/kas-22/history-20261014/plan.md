# KAS-22 validation plan

Base: `0d6b820b76ba364ad0a2ba72a4d9497563c1e3af` (fetched origin/main).
Instructions read: CLAUDE.md, AGENTS.md, .claude/agents/feature-implementation-engineer.md,
.claude/team.md, .claude/build-test.md, docs/CODING_STANDARDS.md, docs/goals.md,
docs/architecture.md, docs/mvp.md, docs/design/mvp-compatibility.md,
docs/evidence/l2/remaining-work-plan.json and the canonical backlog-fast skill.
Live KAS-22 description/comments/relations read; KAS-20/21/55/56/57/58 are Done.

Owned files: tools/fetch/Fetch.java and docs/evidence/kas-22/{plan.md,README.md,
manifest.json,*-qualification.log,fmt.log,check.log,clippy.log}. No production
source or private bootstrap test modifications. The existing Java fixture's two
FETCH_OK markers remain load-bearing and follow stronger record assertions.

One observable outcome: actual pinned Kafka3.4 non-idempotent None/LZ4 produce
and public assigned-consumer discovery/offset/seek/poll/reconnect/epoch validation,
plus independent literal-wire/native and failure/resource inventories, through
canonical broker storage on two owners. The Java producer adds partition1 while
existing wire batches seed partition0. Neither fixture changes Arcstream.
Read-committed here is nontransactional only. Instrument actual KafkaClient sends
by a delegating test proxy; do not fabricate network requests/responses or alter
protocol/client behavior. A missing automatic epoch send remains failed evidence.

Existing broker owns routing/admission/append/commit/recovery; handlers must keep
HW=C and preserve native record bytes. Delay controls are explicit injections
around actual I/O, distinct from physical power loss. Unsupported versions,
transactions/idempotence/coordinator semantics and malformed requests must refuse;
no implementation repair is authorized in this validation ticket. Failed required
checks stop completion and propose necessary implementation scope on KAS-22.

Checks: foreground worktree scripts/dev-build cargo fmt --all -- --check;
cargo check --locked --all-targets -p kascada; scripts/preflight-clippy.sh -p
kascada. Prepare exact shared SHA-pinned Java dependencies, then Native and Polling
cargo test --locked --no-fail-fast -p kascada --lib bootstrap and protocol plus
relevant readback and transport/replies/resource/routing contracts. Collect all
independent outcomes on one revision before repairs. Reuse prior unchanged-source
evidence only with exact source hashes/provenance. Isolate target/data directories.

Completion: every retained KAS-22 criterion mapped to current passing or precisely
reused independent evidence, no unresolved required failures; final staged diff
reviewed independently, followed by coordinator PR/current-head CI/In Review.
Automatic librdkafka qualification remains intact on KAS-27/28; unchanged Java
idempotence on KAS-24; full ACK/failure/resource qualification on KAS-23.
