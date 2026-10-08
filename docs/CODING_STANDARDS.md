# Coding standards

[AGENTS.md](../AGENTS.md) owns the project's engineering rules. Read its
architectural integrity, prohibited shortcuts, implementation and review sections.
The contracts in [architecture.md](architecture.md), [goals.md](goals.md) and
[mvp.md](mvp.md), together with the affected capability's design and evidence map,
govern broker work. Avoid duplicating those contracts here.

Use Rust formatting and the locked build and Clippy commands in
[.claude/build-test.md](../.claude/build-test.md). Focused tests must exercise the
required behavior and failures independently of the implementation. Compiler
success is not durability or real-client compatibility evidence.

Backlog-fast reads applicable standards without mining review logs or committing
unrelated standards on each ticket. Preserve daily review logs through the shared
append helper; recurring-pattern maintenance is a separate explicit task.
