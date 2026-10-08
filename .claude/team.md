# Kascada backlog configuration

- team_key: `KAS`
- team_name: `Kascada`
- canonical_repository: `/home/jason/repos/kascada`
- worktree_pattern: `/home/jason/repos/kascada-wt-kas-{NN}-{slug}`
- branch_pattern: `jason/kas-{NN}-{slug}`
- Trakkt team: `KAS` (`173a962b-9618-482e-b012-852c4457927e`)
- Issues: https://trakkt.app/teams/kas/issues
- Project: `db617d47-f002-475e-91e9-fae57d3c8ffb`
- GitHub repository: not configured; discover from the actual `origin` remote.
  Do not invent a URL or substitute a sibling repository.
- Delivery: signed independent review, local gates, pushed PR, current-head CI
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
- Planning horizon: KAS-19 has approved recovery children KAS-44–50. KAS-20
  remains an acceptance gate; refine after recovery exists. KAS-13 and KAS-21–31
  remain coarse packages. The previous 66-ticket proposal is withdrawn.
- Roles: `.claude/agents/feature-implementation-engineer.md` and
  `.claude/agents/code-review-architect.md`; reviewer signing/logging procedure
  comes from `/home/jason/.claude/agents/code-review-architect.md`.

The complete canonical skill governs orchestration, stranded claims, duplicate
checks, review, signatures, PR creation, CI waiting and cleanup. Kascada's broker
invariants and product scope approval requirements remain binding.
