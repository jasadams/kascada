# Project instructions

Read `docs/goals.md`, `docs/architecture.md` and `docs/mvp.md` before planning or
implementing broker work. These documents describe intended behaviour, not
implemented capabilities.

## Project tracking

The project uses the **KAS** team in Trakkt:
https://trakkt.app/teams/kas/issues

Use that team for Kascada planning and implementation tickets when issue-tracker
work is requested. Link relevant issue IDs in design notes and changes. Record
architectural prerequisites and acceptance evidence in the work breakdown;
ticket completion never overrides the project contracts below.

## Canonical backlog delivery

Use `/home/jason/repos/kyomi-private/skills/backlog-fast/SKILL.md` in full for
`backlog-fast`; read its current contents before running the workflow. The user's
canonical-workflow correction supersedes the former local-commit-only override.
Apply Kascada's team, paths, build commands and broker contracts through
`.claude/team.md`, `.claude/build-test.md` and `docs/backlog-fast.md`. Do not use
Kyomi ticket IDs, crates or repository URLs for Kascada work.

Select the highest-priority unblocked `agent-ready` KAS ticket, breaking ties by
creation time. Completed or cancelled prerequisites do not block selection.
The urgent simplification tickets KAS-33 through KAS-43 take precedence over
remaining milestone work; honor dependency order and completed prerequisites.
KAS-42 reconciles documentation; broad configuration whitelist removal is post-MVP
and does not block KAS-43. KAS-19 and KAS-21–KAS-26 now own bounded final evidence
checks after their approved implementation children, not tracking umbrellas.
Do not pick tracking umbrellas as implementation tickets.

Use one implementation worker per ticket worktree and inspect existing changes
before starting. Fetch `origin/main`, run the shared in-flight guard before
claiming, and create the worktree from `origin/main`. Dispatch the implementation
and independent review roles, inspect actual changes after every return, and run
the guard again before review with `--self "$BRANCH"`. Resolve findings, obtain a
signature covering the final staged diff, commit with the KAS ID, re-fetch/rebase
before pushing, open the PR and block within the same turn until current-head CI
passes. Preserve review logs and retire the worktree through the shared helper.

Record PR, head SHA, review, checks and deferrals in Trakkt; leave the ticket
**In Review**, PR open awaiting `/merge-sweeper`. This worker never merges or
marks Done. Missing remote/CI/signing infrastructure is a blocker, not permission
to substitute local delivery or claim successful handoff. A baseline snapshot is
not evidence that existing code or any milestone is finished.

In unattended backlog-fast, never ask questions: route genuine product/approval
blockers to `needs-jason`, preserve other labels, explain options and recommendation,
return a claimed ticket to Backlog and select the next eligible ticket. The scope
approval rule below still applies: do not create or implement unapproved scope
expansions. Record the proposed scope, reason, dependencies and acceptance criteria
in the existing ticket for approval instead. Routine in-scope implementation
choices remain autonomous. Real deferrals within approved scope follow the
canonical skill's tracked-ticket rule; unverified behavior is reported as evidence
missing, not disguised as a completed acceptance criterion.

## Architectural integrity takes precedence

The Arcstream MVP is an acceptance milestone on the way to a Kafka-native,
distributed Rust broker. It is not permission to optimize the implementation for
one application or to abandon the larger architecture.

The user explicitly prefers slower progress with a clean, tight architecture over
quick MVP shortcuts. Preserve architectural invariants, correctness and durability
before optimizing delivery speed or producing a passing demo. A missing feature
must remain an explicit gap until it is implemented correctly.

Narrow the implemented feature set when necessary; do not weaken the semantics of
features that are implemented. If an architectural correction is needed to make
a feature sound, do that work as part of the feature. Do not knowingly introduce
architectural debt on the assumption that a later agent will repair it.

## Prohibited shortcuts

- Do not change Arcstream application code, serializers or Kafka client settings
  to hide broker incompatibility. Deployment/connection changes are allowed as
  described in the MVP contract.
- Do not hard-code Arcstream topics, group IDs, record shapes, tenant keys or
  partition layouts into broker behaviour. Arcstream is an integration test;
  the implementation must express general Kafka semantics for its supported scope.
- Do not advertise unsupported API versions, return fabricated successful
  responses, allocate pretend producer identities, or silently ignore requested
  ordering, idempotence, configuration or durability semantics.
- Do not acknowledge data before its declared completion boundary. Do not keep
  required durable metadata, producer state or consumer offsets only in memory.
- Do not introduce a second append path that bypasses routing, partition ownership,
  admission, commit or recovery rules. Protocol handlers must not write log files
  directly. Native Kafka batches remain the canonical log representation.
- Do not replace thread-per-core ownership with shared mutable partition state,
  a global broker lock or migrating tasks to finish the MVP faster. Keep local
  shard ownership distinct from future distributed leadership.
- Do not use unbounded queues, buffers, task creation or retry loops to conceal
  missing backpressure. Do not block shard executors with synchronous I/O or
  unbounded CPU work.
- Do not weaken tests, omit failure cases or change expected results merely to
  make a change pass. Tests must verify the contract independently of the code.
- Do not use mocks as evidence of real-client compatibility or durable recovery.
  Mocks are useful for isolated tests, not substitutes for milestone acceptance.
- Do not leave placeholder implementations on a supported execution path with
  a TODO to make them correct later. Experimental code must be isolated, clearly
  labelled and excluded from compatibility and performance claims.

## Keep the implementation tight

Small vertical slices are encouraged. Each slice must fit the final ownership and
commit model and work through the same paths the real broker will use.

Use the smallest abstraction that expresses a required boundary. Distribution
readiness requires explicit identities, routing, authority and commit boundaries;
it does not require speculative frameworks, dummy consensus or unused transports.
Do not build a disposable single-node engine beside the intended distributed one.

Prefer one authoritative implementation of each operation. Remove obsolete paths
when replacing them. Shared helpers must have a clear owner; avoid catch-all
modules, duplicated state and hidden coupling through global configuration.

Before significant changes to runtime ownership, storage/recovery, metadata,
protocol semantics or acknowledgements:

1. State the invariants, the owning component and the relevant failure behaviour.
2. Explain how the implementation fits future distribution and existing contracts.
3. Identify the evidence needed to show correctness and resource bounds.
4. Record consequential choices in a short design note, including alternatives
   and why they were rejected. Routine local edits do not need a design document.

Work through these decisions within the authorized scope. Raise unresolved
product tradeoffs rather than silently relaxing requirements. If a task cannot be
completed soundly yet, report the missing prerequisite and implement useful work
that preserves the contract; never substitute a shortcut and call it complete.

## Review and completion

Implementation plans must include relevant prerequisites and architectural review,
not just tasks that make the happy path run. For consequential broker changes,
obtain an independent review of architecture and failure behaviour, using a
sub-agent when available, and resolve applicable findings before declaring the
change complete.

A passing Arcstream run alone is not sufficient. Verify general supported
behaviour with real Kafka clients and targeted failure tests. Explicitly report
what is implemented, what was tested, what remains unsupported and which required
checks could not run. Never equate a scaffold, stub or partial test with a finished
milestone. Describe any remaining architectural debt honestly; do not conceal it
behind throughput figures or green CI.

## Working practices

- Scope an implementation ticket to one session and one observable outcome.
  Record owned files, prerequisites, refusal/unknown outcomes, focused checks and
  the completion condition before coding. Decision tickets produce a short
  reviewed decision; validation tickets do not absorb implementation fixes.
- If work requires another foundational subsystem or is growing beyond one
  session, stop expanding it and propose separate tickets. Report each proposed
  ticket's scope, reason, dependencies and acceptance criteria to the user for
  approval before creating it in Trakkt. Do not create scope-expansion tickets
  or implement the expanded scope without that approval. Continue independent
  work within the existing approved scope where useful; report any blocked
  acceptance criteria honestly. Do not carry
  an ever-growing implementation ticket through repeated compactions. Tracking
  umbrellas are not agent-ready implementation tickets; preserve their original
  acceptance requirements in the smaller tickets.
- Use one current acceptance/evidence map per capability. Run focused checks
  during changes and the relevant integrated matrix at the final boundary;
  repeat broader qualification only when an affected contract requires it.
- Keep Kafka semantics and thread-per-core ownership explicit.
- Implement small vertical slices with observable behaviour.
- Use real Kafka clients for compatibility checks and failure injection for
  durability claims. Benchmarks must state acknowledgement and durability settings.
- Do not claim unsupported APIs or acknowledge work that has not completed.
- Keep undecided runtime, I/O and consensus choices open until evaluated.
- Reference repositories are for study. Attribute any reused code and review its
  license before incorporating it. Do not change sibling reference checkouts.
- Proactively delegate independent research, implementation or review when useful;
  coordinate file ownership and verify the integrated result.
