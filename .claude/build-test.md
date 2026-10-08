# Kascada build, review and PR procedures

Read `AGENTS.md`, the complete canonical backlog-fast skill and the ticket first.
Record initial Git state and preserve unrelated work. This file supplies project
commands; it does not waive any canonical gate.

## Worktree Setup

Run pickup and stranded-claim checks from `/home/jason/repos/kascada`. Confirm the
actual `origin` exists and GitHub access works before claiming. On 2026-10-08
`origin` is `git@github.com:jasadams/kascada.git`; local main and fetched origin/main
were 0/0 at `f31ae3c`. This is a dated observation, not a future pickup check or
hosted CI result. Do not configure a remote. Fetch before trusting cached refs:

```sh
git -C /home/jason/repos/kascada fetch origin main
git -C /home/jason/repos/kascada rev-list --left-right --count main...origin/main
```

Report both counts. If local main is ahead, list `origin/main..main`, name the
commits prominently and recommend branch + push + PR. Continue this ticket from
`origin/main`; do not reset, rebase or publish somebody else's main commits.
Run `scripts/check-ticket-in-flight.sh KAS-NN` from the canonical clone before
claiming. Only exit 0 permits pickup; 1 is in flight, 2 usage error, 3 unknown
and treated as in flight. Investigate stale-tooling warnings before proceeding.
The guard compares local tooling to cached `origin/main`; it never fetches for you.

After rereading status/comments/relations and claiming in Trakkt, set absolute
`WORKSPACE` and `BRANCH` for the ticket, for example:

```sh
BRANCH=jason/kas-NN-slug
WORKSPACE=/home/jason/repos/kascada-wt-kas-NN-slug
git -C /home/jason/repos/kascada worktree add -b "$BRANCH" "$WORKSPACE" origin/main
git -C "$WORKSPACE" merge-base HEAD origin/main
git -C "$WORKSPACE" rev-parse origin/main
```

The final two SHAs must match. Use actual ticket number/slug, not literal NN.
Run every subsequent project helper via `"$WORKSPACE/scripts/<name>"`, even if
shell cwd remains in the canonical clone. Configure that worktree's hooks per
`scripts/README.md`. No Kyomi .env, WASM assets, path dependencies or application
ports are required. Use isolated temporary data directories for broker tests;
never share a live broker data directory or kill another worktree's processes.

## Build Cost and command completion

Kascada cold-build timings are not yet measured. The canonical skill's ~1-hour
Kyomi estimate is a planning caution, not a measured Kascada result. Narrow to
`-p kascada` first; widen only for affected scope. Keep a separate target directory
per worktree. Use the shared machine build queue through `scripts/dev-build`.
Queue finite builds/checks/tests, then run the resulting binary directly.

Run every build/test/clippy command in the foreground and block on its exit.
Never use `&`, `nohup`, `run_in_background` or a Monitor. A tool returning a
session ID is still running: retain it and use `write_stdin` within this turn
until exit. Never end a turn promising to resume a build, CI or agent later.
If a check cannot be completed, narrow it or report precisely what is unverified;
that report is not a passing gate. Wait for every required sub-agent to finish.
Fix only the ticket: unrelated failures are evidence to report, not permission
to edit another subsystem.

## Build Commands

From the ticket worktree, the pre-PR local gates are:

```sh
"$WORKSPACE/scripts/dev-build" cargo fmt --all -- --check
"$WORKSPACE/scripts/dev-build" cargo check --locked --all-targets -p kascada
"$WORKSPACE/scripts/preflight-clippy.sh" -p kascada
```

The Clippy script owns CI-equivalent flags; do not duplicate them in prose.
Only exit 0 passes. A missing tool, target or unrun pass is a failure, including
exit 3. If scope affects the entire repository, use the full check/Clippy gate.
Run focused tests (`scripts/dev-build cargo test --locked -p kascada <filter>`)
and targeted failure/real-client checks required by the contract. Compiler/lint
success cannot prove Kafka compatibility or durability. Run the integrated
acceptance matrix at its relevant boundary, not for unrelated edits. For tooling
changes run `bash scripts/test-workflow.sh`, matching CI and covering wrapper
and lifecycle checks. `python3 -m unittest discover -s scripts/tests -v` is an
optional wrapper-only check, not the complete tooling gate. Documentation-only
decisions need evidence review and diff checks rather than unrelated broker tests.
A canonical pre-existing-main exception requires reproduction on clean fetched
main, focused green evidence, and explicit fixing-PR dependency in PR/ticket;
never silently waive a failure or admin-merge past red checks.

## Independent review and signatures

Dispatch the project implementation role, then the independent reviewer role;
include canonical build, completion and scope rules in every dispatch. After
every return inspect stall, scope, mutation leftovers and staging. Run
`git -C "$WORKSPACE" diff origin/main --name-status` before review and commit,
and inspect staged/unstaged diffs; preserve pre-existing unrelated work. Resolve
findings through the same implementer/reviewer. Before review run the second
mandatory duplicate check:

```sh
"$WORKSPACE/scripts/check-ticket-in-flight.sh" KAS-NN --self "$BRANCH"
```

Only exit 0 permits review. The reviewer reads the existing global role at
`/home/jason/.claude/agents/code-review-architect.md` for its exact signing
command and review-log format. Run that command from the worktree; do not create
new keys or substitute written approval for its signature. Any staged change
invalidates the approval; re-review and re-sign. Reviewer appends through
`"$WORKSPACE/scripts/append-review-log.sh"`, preserving a failed entry separately
for retry. Never overwrite the shared daily log. Do not mine standards on each
ticket; periodic maintenance is separate and is not scheduled by this setup.

Commit only the reviewed ticket diff with its KAS ID after checking
`git diff --cached --check`. Before pushing fetch `origin main` again and inspect
`HEAD...origin/main`; if main advanced, rebase, resolve conflicts, inspect the
diff and rerun affected review/signature/local checks. Push the ticket branch,
create a PR with `Closes KAS-NN`, concrete behavior, evidence, limitations and
tracked deferral IDs (or affirmatively `No deferrals`). Use `--body-file` for a
multiline PR body. Never push directly to main.

## Current-head CI gate and handoff

Use `gh pr checks "$PR_NUMBER" --watch --fail-fast` and block until it exits.
Read `headRefOid` before and after the watch, then inspect
`gh pr checks "$PR_NUMBER" --json name,state,bucket`. Green requires at least
one passed check and every check passed or legitimately skipped on the same head.
Zero checks, pending, failure, cancellation, query error or a changed SHA are not
green. Fix failures with the same implementer/reviewer and repeat local/base
checks, push, and wait again. A confirmed external blocker leaves an open PR In
Review with dependency evidence and an explicitly incomplete handoff; never use
the green-CI template. A missing remote prevents PR delivery outright.

After green CI, leave the PR open, put KAS ticket In Review and record PR URL,
head SHA, review/check evidence, deferrals and batch QA limitations. Never merge
or mark Done: `/merge-sweeper` owns both. Fast mode omits full binary builds and
browser QA; required broker failure/compatibility acceptance remains explicit.

## Merge verification prerequisite

The machine's `gh` wrapper requires a separate test-verification approval before
`gh pr merge`. This is a merge prerequisite, not an added backlog-fast worker
stage. Missing approval is a hold; do not call `/usr/bin/gh` to evade it or edit
the global wrapper. The portable merge-sweeper does not inherit Kyomi's scheduled
wrapper exception.

Dispatch the independent project `test-verification-architect` role when merge
verification is requested. It verifies the actual PR head and original KAS
acceptance criteria, then uses the existing global role's signing command with
the project `scripts/sign-verification.sh`. Pass `--repo jasadams/kascada` and
`--verified-head <checked-SHA>` to bind the approval to the head actually checked.
The helper writes the wrapper-compatible approval in the shared Git common
directory, so it is visible from canonical and linked worktrees. A changed head
requires fresh verification. The helper only signs; it neither verifies behavior
nor grants permission to merge. The merge-sweeper must still inspect all its
current-head CI, reviews, human holds and deployment gates before merging.

## Worktree Cleanup

Rescue review logs before retirement. Inspect canonical and worktree
`docs/review-logs/`; normal logging already appends to canonical root. For any
worktree-only entry, preserve it through `append-review-log.sh` into the shared
log (avoid duplicating entries already present). Preserve a recovery copy if
append fails; do not remove the worktree until logs are safe.

Use the helper from the canonical clone, never raw `git worktree remove`:

```sh
/home/jason/repos/kascada/scripts/retire-worktree.sh "$WORKSPACE"
```

Read its usage and `scripts/README.md` before overriding a refusal. The force
form repeats the identical absolute path as an ownership acknowledgement:

```sh
/home/jason/repos/kascada/scripts/retire-worktree.sh --force "$WORKSPACE" "$WORKSPACE"
```

Force cannot override failed safety checks.
A recent-write refusal is expected for your just-completed worktree. `--force`
is permitted only for your own completed ticket after all agents/builds exited,
Git status is clean, HEAD is pushed and verified against origin, PR is open,
current-head CI passed (or a confirmed external dependency is documented),
Trakkt handoff is recorded, and review logs are preserved. Never use force to
bypass dirty/unpushed work or uncertainty about another worker's activity.
After successful retirement, delete only your verified-pushed local branch with
`git -C /home/jason/repos/kascada branch -D "$BRANCH"`; remote PR remains open.

The initial baseline contains unfinished KAS-18 work and unqualified I/O changes.
A snapshot is not recovery acceptance. Consult
`docs/reviews/architecture-2026-10-05.md` and `docs/planning.md` before resuming it.
