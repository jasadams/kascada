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
- `sign-review.sh <private-key-pem> [--reviewed-hash <sha256>]
  [--allow-unstaged <reason>]` writes `.review-approval` for the staged diff.
  The reviewer captures the hash before reviewing and passes it with
  `--reviewed-hash`; a changed index then fails rather than receiving a new
  signature. The historical one-key interface remains accepted. A deliberate
  narrowed scope requires a signed reason. Keep key material in the existing
  reviewer role; do not put it in shell history, logs or repository files.
  Canonical `--committed-range <base-ref>` and
  `--verify-committed-range <base-ref>` support renewed review after a rebase.
- `sign-verification.sh <pr> <private-key-pem> [--repo OWNER/REPO]
  [--verified-head <sha>]` signs the exact SHA of an open PR. It infers the
  repository from the GitHub `origin` URL and rejects an explicit repository
  mismatch; every lookup includes `--repo`. The verifier records the tested
  head and supplies `--verified-head` to prevent signing a different head.
  It rechecks the head before atomically publishing a mode-0600 approval in
  Git's common directory at `verification-approvals/pr-<pr>`, preserving the
  existing merge wrapper's three-line PR/SHA/base64-signature format. Failed
  lookup, signing, or final head checks publish no new approval and preserve
  an existing approval. The wrapper rechecks the live head again at merge.
  Keep the verifier key in the existing verifier role; never commit it or
  paste it into logs. The canonical two-positional-argument call remains
  supported. Only the verifier should call this after recording actual
  verification evidence. Usage errors exit 2; operational refusals exit 1.
- `setup-hooks.sh` validates executable hooks and sets relative
  `core.hooksPath=.githooks` in this clone. Pre-commit verifies the exact signed
  staged diff and rejects unacknowledged unstaged/untracked work; pre-push
  protects the remote `main` ref. The public verification key matches the
  existing canonical reviewer role; no new private key is supplied here.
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
stub GitHub responses and ephemeral signing keys. They never mutate the actual
repository's remote, use the real reviewer private key or prove broker
compatibility. Dependencies: Bash, Git >=2.31, Python 3, OpenSSL with Ed25519
`pkeyutl -rawin`, GNU-compatible core utilities, util-linux `flock` and Linux `/proc`. Production
remote checks also need authenticated `gh`. Host build queuing remains optional.

## Template provenance and license

The in-flight, tombstone, retirement, signing, review-log and stale-tooling
helpers, their shell suites, and hook setup were adapted from
`/home/jason/repos/kyomi/scripts` at commit
`0bcf71053925c380240503ca23903109983dbfd2`. The signature verifier and pre-push
hook were adapted from that checkout's `.githooks/`. Kyomi's root license was
reviewed and is preserved in [licenses/kyomi-AGPL-3.0.txt](licenses/kyomi-AGPL-3.0.txt).
The reused files remain under AGPL-3.0; original historical comments are retained.

Modifications on 2026-10-08: KAS ticket matching, Kascada strict-mode environment
name, no KAS numbering-restart suppression, staged reviewer hash binding,
minimal signature-only commit hook without Kyomi product lint systems, hook
validation before configuration, and repository-specific tests/runner. The
single-package preflight and queue wrappers extend Kascada's existing scripts;
Trakkt's `scripts/cargo-dev` was studied for the executable home queue fallback
(root AGPL license reviewed). No Trakkt source was copied. Sibling checkouts
were not changed.

Verification-helper repair (2026-10-08): `sign-verification.sh` follows the
Kyomi and Trakkt helpers' interface and approval format (both root AGPL licenses
reviewed), adding exact repository/head validation, OpenSSL 3 `-rawin`, secure
cleanup and atomic publication. The existing host `~/.local/bin/gh` wrapper was
studied read-only; its private test copy replaces the real GitHub executable and
public key with fixtures, so compatibility tests cannot merge a live PR.
That integration test runs only where the wrapper exists; portable tests always
verify the exact signed SHA with an ephemeral public key. The host wrapper's
flagless Ed25519 verification requires a sufficiently recent OpenSSL (the
current host passes); the helper itself supports OpenSSL 3.0 via `-rawin`.
