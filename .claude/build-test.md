# Build, review and local completion

Read `AGENTS.md` and the ticket's acceptance criteria first. Record the initial
Git state; preserve unrelated work. Coordinate a single implementation worker in
this checkout and an independent reviewer. Do not create worktrees or require a
remote, GitHub, signing keys, hosted CI or merge-sweeper.

Run Rust commands through `scripts/dev-build`; it uses the machine-wide
`rust-build` queue when available. Keep commands in the foreground and inspect
their exit status before claiming success.

For Rust code changes, run:

```sh
scripts/dev-build cargo fmt --all -- --check
scripts/dev-build cargo check --locked --all-targets
scripts/preflight-clippy.sh
```

Also run the focused tests and failure/compatibility checks required by the
affected contract. Compiler and lint checks alone cannot qualify durability or
Kafka compatibility. Run the integrated matrix at the relevant acceptance
boundary, not repeatedly for unrelated changes. Documentation-only decisions
require evidence review and diff checks, not an unrelated full Rust test run.

Request independent review of the final ticket diff and relevant evidence.
Resolve applicable findings; re-review affected changes. Stage only the ticket's
files or hunks, inspect `git diff --cached`, and run `git diff --cached --check`.
Commit locally with the KAS issue ID and a concrete change description. Record
the SHA, review result, checks and remaining limitations in Trakkt, then mark Done
only when the acceptance criteria are met. Partial/WIP commits never imply Done.

The initial baseline includes unfinished KAS-18 work, including unqualified
reconciliation I/O changes. Its commit records a snapshot, not completed recovery
or rolling qualification. Consult `docs/reviews/architecture-2026-10-05.md` and
`docs/planning.md` before resuming implementation.
