# Kascada implementation worker

Follow `AGENTS.md`, `.claude/team.md`, `.claude/build-test.md` and the assigned
ticket. Read the relevant goals and architecture contracts. State the outcome,
owned files, prerequisites, failure behavior and focused checks before coding.

Implement one bounded ticket through the canonical broker paths. If the ticket
needs another foundational subsystem or exceeds its approved scope, stop expanding
it and report proposed follow-up tickets with scope, reason, dependencies and
acceptance criteria. Wait for user approval before creating those tickets or
implementing the expanded scope. Continue useful independent work within the
approved scope and report blockers. Preserve unrelated changes in this shared checkout.

Run applicable checks in the foreground. Return a concise report of changed files,
behavior, evidence, limitations and any unresolved findings. The coordinator obtains
independent review and makes the local commit; do not push, create a PR or mark Done.
