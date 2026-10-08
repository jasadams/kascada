# Canonical backlog-fast in Kascada

Use `/home/jason/repos/kyomi-private/skills/backlog-fast/SKILL.md` in full. This
project guide maps its mechanics to Kascada; it does not replace any delivery
gate. The former local-only delivery override has been removed following the
user's correction. This setup request does not select or claim a backlog ticket,
install cron, or prove that the unfinished broker meets a milestone.

## Requirement map

| Canonical requirement | Kascada configuration/evidence |
| --- | --- |
| Team and required config | `.claude/team.md`: `team_key=KAS`, `team_name=Kascada`; `.claude/build-test.md` |
| Selection and product constraints | KAS agent-ready priority/age; KAS-33–43 dependency order; AGENTS.md architectural and scope-approval contracts |
| Fetch and current base | Canonical `/home/jason/repos/kascada`, fetch `origin main`; inspect main divergence; worktree from `origin/main` |
| In-flight protection twice | `scripts/check-ticket-in-flight.sh KAS-NN` at pickup; worktree helper with `--self "$BRANCH"` immediately before review |
| Reclaim stranded claims | Canonical Step 0.5 thresholds/evidence; `mark-worktree-stranded.sh`, then `mark-branch-stranded.sh`, verify guard exit 0 |
| Implement and review | Mandatory project implementation/reviewer sub-agents; inspect stall/scope/leftovers/staging after every return |
| Signed final review | Existing global reviewer procedure; project `sign-review.sh`; staged changes require re-review and re-sign |
| Machine merge verification gate | Separate independent verifier and `sign-verification.sh` supply the local `gh` wrapper's approval; this remains outside backlog-fast |
| Concurrent review logs | `append-review-log.sh` resolves canonical root and locks daily append; rescue worktree logs before retirement |
| Local quality gates | Worktree `dev-build`, check, formatting, `preflight-clippy.sh`, focused contract checks; scripts test suite |
| PR and current-head CI | Fetch/rebase before push; KAS PR with evidence/deferrals; foreground check watch; fail closed on empty/pending/unknown checks |
| Handoff and status | PR open, CI passed, KAS In Review awaiting `/merge-sweeper`; worker never merges or sets Done |
| Cleanup | Logs safe first, `retire-worktree.sh` with documented ownership/pushed/clean conditions, then delete verified-pushed local branch |
| Standards maintenance | Read applicable standards; preserve logs, but no per-ticket mining or unrelated standards commits |
| Unattended decisions | Route genuine product/approval blockers to needs-jason without questions; continue queue; do not implement unapproved expansions |

The complete skill also governs rework feedback/root-cause comments, unpublished
commit rescue, duplicate-race salvage, already-implemented evidence and real
deferrals. Its examples use Kyomi names: substitute KAS IDs and Kascada paths;
never execute against a sibling repository. `needs-build` remains additive. No
Kascada execution-only drainer or merge-sweeper schedule is installed by this
setup; a consuming sweeper must be configured before claiming automated delivery
is operational. Do not invoke the Kyomi drainer for Kascada.

## Stranded and unpublished work

Before selection, inspect In Progress claims in canonical Step 0.5 order. A PR
in any state prevents reclamation. A pushed branch without PR is evidence, not
permanent ownership: require claim age >=8 hours and >=8 hours quiet. Without a
pushed branch require claim age >=2 hours and >=30 minutes quiet. Compute an
absolute cutoff for `find`, exclude target/.git, and check its exit status:
errors mean live. Process absence is inconclusive; never release on `ps` alone.

When all evidence permits release, comment with claim/worktree/branch state,
mark the worktree first while preserving contents, mark a pushed branch into
remote `stranded/` next, return ticket to Backlog, and verify shared guard exit 0.
A local STRANDED.md suppresses only local evidence; remote tombstones suppress
only remote branches; neither suppresses a PR. Delete the marker before any
intentional later adoption. Never open a fake completion PR for a stranded
branch or adopt an unreviewed partial diff.

Inspect local branches/worktrees even for Backlog tickets. For completed
unpublished commits confirm neither remote branch nor any-state PR exists,
compare against current main and ticket status (squash merges make commit-count
alone misleading), then rescue onto fresh origin/main and obtain fresh review.
For uncommitted partial work preserve it as reference and implement fresh. If a
duplicate race is lost, compare implementations and preserve any unique delta
before closing; do not silently discard the losing worker's contribution.

## Delivery and blockers

`.claude/build-test.md` owns precise workspace, build, review, CI and cleanup
steps. Run ticket scripts from the ticket worktree through absolute paths; the
canonical clone's on-disk tooling can lag fetched refs. Use foreground builds
and wait for actual process/agent completion within the same turn. A stalled
agent is resumed, never silently replaced. No signature, no completed gate,
missing check or unverified behavior becomes success by narration.

Architectural scope approval remains binding. If a new subsystem is required,
record proposed ticket scope, reason, dependencies and acceptance criteria on
the existing KAS ticket, route it to needs-jason and return it to Backlog; do not
ask questions in unattended backlog-fast or create expansion tickets before
approval. In-scope tracked deferrals follow canonical Step 6.5 with concrete
acceptance criteria, agent-ready (or genuine needs-jason), parent relation and
IDs linked from PR/handoff. Never apply the user's deferred/manual-implementation
labels. Merely unverified behavior belongs in evidence limitations, not a
fabricated verification ticket or a relaxed broker acceptance requirement.

## Setup evidence and external dependencies

On 2026-10-08 the canonical skill, Kyomi and Trakkt `.claude` templates, and
Kascada goals/architecture/MVP contracts were inspected read-only. Sibling
checkouts were not edited. New configuration maps the workflow without importing
Kyomi UI/server behavior. Script reuse and license attribution are recorded in
`scripts/README.md`; broker source is outside this setup's scope.

Read-only Trakkt checks confirmed KAS has required agent-ready/needs-jason/
bug/feature/improvement labels and Backlog/Todo/In Progress/In Review/Done/
Cancelled statuses. Discover IDs at run time; this setup made no tracker changes.
At the initial setup inspection, GitHub authentication worked but `origin` was
absent; the missing-remote refusal below is historical. Current 2026-10-08
read-only verification finds `origin=git@github.com:jasadams/kascada.git`, with
local main and fetched origin/main 0/0 at `f31ae3c`. Recheck remote, fetch, guards
and GitHub access on each pickup; documentation does not configure infrastructure.
The local workflow file and helper tests are not hosted CI results. Hosted
checks, branch protection and a Kascada merge-sweeper consumer remain unverified;
report those dependencies explicitly rather than reverting to local-only Done.

The local primary branch was renamed from `master` to `main` without changing
history. `scripts/setup-hooks.sh` activated the tracked hooks for this clone and
its worktrees. The initial `check-ticket-in-flight.sh KAS-33` smoke check returned 3
for then-missing remote/PR access, correctly refusing pickup. Formatting, all-target
check, Clippy and all-target tests passed locally; these do not qualify native
I/O, Kafka client compatibility or hosted CI.

Subsequent setup created private `jasadams/kascada`, configured `origin` and
published `main`; fetch and the KAS-33 duplicate guard then passed. The earlier
missing-origin observations above are historical, not a current refusal rule.
Hosted workflow scripts passed. Initial hosted broker tests exposed two failures;
later green PR checks are evidence for their checked heads, not proof of every
broker acceptance contract.

A portable merge-sweeper run then exposed a separate missing prerequisite:
`~/.local/bin/gh` requires a test-verification signature, and Kascada lacked its
signing helper. The project now provides that helper and a verifier role using
the existing global verifier key and acceptance process. No global tool or merge
gate is disabled, and no Kyomi-specific wrapper exception is inferred. Canonical
backlog-fast still hands off a green PR in In Review. Independent verification
and the merge-sweeper's remaining gates are required before an actual merge.
