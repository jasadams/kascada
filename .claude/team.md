# Kascada backlog configuration

- team_key: `KAS`
- team_name: `Kascada`
- canonical_repository: `/home/jason/repos/kascada`
- worktree_pattern: `/home/jason/repos/kascada-wt-kas-{NN}-{slug}`
- branch_pattern: `jason/kas-{NN}-{slug}`
- Trakkt team: `KAS` (`173a962b-9618-482e-b012-852c4457927e`)
- Issues: https://trakkt.app/teams/kas/issues
- Project: `db617d47-f002-475e-91e9-fae57d3c8ffb`
- GitHub repository: `jasadams/kascada`; actual `origin` observed 2026-10-08 is
  `git@github.com:jasadams/kascada.git`. Recheck at pickup; do not configure a
  remote or substitute a sibling repository.
- Delivery: independent review, local gates, pushed PR, current-head CI
  green, then In Review awaiting `/merge-sweeper`; this worker never marks Done.
- Status flow: Backlog/Todo -> In Progress -> In Review. Discover label/status IDs
  from KAS in Trakkt; do not reuse another team's identifiers.
- Selection: highest-priority unblocked `agent-ready`, oldest first on ties;
  `needs-build` is additive, not an exclusion. Honor KAS-33–43 simplification
  dependencies before remaining milestones; KAS-33 is first. Exclude umbrellas.
- Scope: one session and one observable outcome. Newly discovered foundational
  work requires user approval before creating expansion tickets or implementing
  expanded scope. In backlog-fast route approval blockers to `needs-jason` with
  the proposed scope/reason/dependencies/acceptance criteria, without asking a
  question or silently weakening acceptance.
- Approved execution map (2026-10-08): KAS-44–50 implement recovery, then KAS-19
  reviews its evidence; KAS-52 composes the runner, then KAS-20 alone qualifies
  integrated storage. KAS-53–66 implement catalog, protocol, producer and
  coordinator slices before final evidence tasks KAS-21–26. KAS-13 and KAS-27–31
  are bounded investigation/validation tasks. See docs/planning.md and the current
  remaining-work plan for exact dependencies. The earlier 66-ticket proposal
  remains withdrawn; these are separately approved children, not its revival.
- Approved acceptance sequencing (2026-10-14): KAS-56/KAS-22 retain all Java implementation, failure/delay/resource and observed-wire ACK criteria; KAS-24 retains unchanged default Java producer acceptance. Automatic librdkafka Produce/producer qualification transfers intact to KAS-28 after truthful Fetch and FindCoordinator; full Fetch/session client qualification belongs to KAS-27. Explicit KAS-56/KAS-58/KAS-64 inputs to KAS-28 preserve the existing acyclic DAG; KAS-64 remains gated by KAS-25. See docs/planning.md and the current remaining-work plan; no API fabrication, client override or acceptance waiver.
- MVP exclusions: KAS-51 records broader administration, deletion/recreation,
  automatic user-log retention and configuration flexibility. KAS-42 is
  documentation only and does not block KAS-43; no whitelist-removal work here.
- Roles: `.claude/agents/feature-implementation-engineer.md` and
  `.claude/agents/code-review-architect.md`; reviewer review/logging procedure
  comes from `/home/jason/.claude/agents/code-review-architect.md`.

The complete canonical skill governs orchestration, stranded claims, duplicate
checks, review, PR creation, CI waiting and cleanup. Kascada's broker
invariants and product scope approval requirements remain binding.
