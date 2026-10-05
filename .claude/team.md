# Kascada backlog configuration

- Repository: `/home/jason/repos/kascada`
- Trakkt team: `KAS` (`173a962b-9618-482e-b012-852c4457927e`)
- Issues: https://trakkt.app/teams/kas/issues
- Project: `db617d47-f002-475e-91e9-fae57d3c8ffb`
- Delivery: reviewed, verified local Git commit; no remote or PR required.
- Ticket selection: highest priority, unblocked, `agent-ready`; oldest first on ties.
- Simplification queue: KAS-33 through KAS-43 are Urgent and `agent-ready`.
  Follow dependencies; start with KAS-33. Other milestone work follows them.
- Status flow: Backlog -> In Progress -> Done after review, checks and local commit.
  Discover status IDs from Trakkt; do not reuse another team's identifiers.
- Scope: one session, one observable outcome. Propose separate tickets for newly
  discovered foundational work rather than expanding a ticket indefinitely.
  Report proposed scope, reason, dependencies and acceptance criteria for user
  approval before creating tickets or implementing the expanded scope.
  Decision tickets deliver
  reviewed decisions; validation tickets deliver evidence and separate fixes.
- Planning horizon: KAS-19 has approved agent-ready recovery children KAS-44–50.
  KAS-20 remains an acceptance gate; refine it after recovery exists. KAS-13 and
  KAS-21–31 remain coarse work packages, not worker tickets. The previous
  66-ticket proposal is withdrawn; do not recreate its future children.
- Agent roles: project-local `.claude/agents/` instructions.

`AGENTS.md` is authoritative. The user-selected local delivery flow replaces
`backlog-fast` PR, CI, signing and merge-sweeper steps. Preserve the skill's
selection, scope, implementation, independent review and verification discipline.
