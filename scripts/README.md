# Canonical backlog workflow tools

The scripts implement the repository side of the canonical `backlog-fast`
workflow. Read [the workflow configuration](../docs/backlog-fast.md) and
`.claude/build-test.md` before use. These scripts never select or finish a Trakkt
issue themselves.

- `check-ticket-in-flight.sh KAS-N [--self <branch>]` checks paginated GitHub PRs,
  remote branches, local branches and worktrees. Only exit 0 permits proceeding;
  1 means existing work, 2 invalid usage, 3 incomplete checks. It preserves
  tombstone and rework-target visibility. Run after fetching `origin/main`, both
  before claiming and before independent review. No remote/GitHub access means
  an incomplete check, not permission to claim.
- `mark-worktree-stranded.sh KAS-N --worktree <path> --note <text>` preserves a
  dead linked worktree with a ticket-specific `STRANDED.md` marker. It refuses
  the primary checkout, `main` and detached HEAD. Establish actual strandedness
  using the skill's age and successful quiet checks before calling it.
- `mark-branch-stranded.sh KAS-N --branch <branch> --note <text>` preserves pushed
  abandoned work under `stranded/`, verifies the copied remote ref before
  deleting the original and reconciles local claims. It mutates remote refs;
  it is not a dry run. A local marker never hides remote claims or PRs.
- `retire-worktree.sh <path>` refuses live, dirty, unpushed or tombstoned trees.
  An explicitly justified `--force <path> <path>` requires the same path twice;
  it cannot override invalid paths or failed checks. It removes the worktree,
  never its branch. Preserve review evidence before removal.
- `append-review-log.sh` appends standard input to the canonical clone's daily
  review log under `docs/review-logs/`, including from a linked worktree. The
  shared resolver lives in `lib/canonical-root.sh`.
- `setup-hooks.sh` validates executable hooks and sets relative
  `core.hooksPath=.githooks` in this clone. Pre-commit checks staged whitespace errors; pre-push protects the remote
  `main` ref. Independent review is recorded through the workflow.
- `dev-build COMMAND [ARGS...]` uses `rust-build` from PATH, then executable
  `$HOME/.local/bin/rust-build`, otherwise directly runs the command. Queue
  errors propagate; arguments, working directory and exit status are preserved.
- `preflight-clippy.sh [-p kascada]` runs
  `cargo clippy --locked --all-targets -- -D warnings` from the repository root
  through `dev-build`. This repository has one native package, so the canonical
  package selection retains the same full gate. Other arguments fail.

The shared stale-tooling guard compares on-disk helpers against cached
`origin/main`. Fetch before use. Confirmed mismatches warn, or exit 42 with
`KASCADA_STALE_TOOLING_STRICT=1`; unavailable comparisons warn. This guard does
not replace the fail-closed in-flight check.

KAS has no retired ticket-numbering scheme. Its `KEY_RESTART_CUTOFF` default is
1970-01-01, so the imported Kyomi restart classifier suppresses no historical
KAS PRs. The suite explicitly supplies Kyomi's historical boundary to exercise
that optional classifier. Upstream comments describe historical Kyomi incidents
and retain their original KYO IDs; operating ticket keys and branch matching use
KAS. Do not import Kyomi's restart date into Kascada configuration.

Run all focused workflow tests with:

```sh
bash scripts/test-workflow.sh
```

The tests use isolated temporary repositories, local throwaway bare remotes,
stub GitHub responses. They never mutate the actual
repository's remote or prove broker
compatibility. Dependencies: Bash, Git >=2.31, Python 3, GNU-compatible core utilities, util-linux `flock` and Linux `/proc`. Production
remote checks also need authenticated `gh`. Host build queuing remains optional.

## Template provenance and license

The in-flight, tombstone, retirement, review-log and stale-tooling
helpers, their shell suites, and hook setup were adapted from
`/home/jason/repos/kyomi/scripts` at commit
`0bcf71053925c380240503ca23903109983dbfd2`. The pre-push
hook were adapted from that checkout's `.githooks/`. Kyomi's root license was
reviewed and is preserved in [licenses/kyomi-AGPL-3.0.txt](licenses/kyomi-AGPL-3.0.txt).
The reused files remain under AGPL-3.0; original historical comments are retained.

Modifications on 2026-10-08: KAS ticket matching, Kascada strict-mode environment
name, no KAS numbering-restart suppression,
minimal commit hook without Kyomi product lint systems, hook
validation before configuration, and repository-specific tests/runner. The
single-package preflight and queue wrappers extend Kascada's existing scripts;
Trakkt's `scripts/cargo-dev` was studied for the executable home queue fallback
(root AGPL license reviewed). No Trakkt source was copied. Sibling checkouts
were not changed.

On 2026-10-10, agent signing scripts and approval enforcement were removed.
Independent review, review logs and remote-main protection remain required.
