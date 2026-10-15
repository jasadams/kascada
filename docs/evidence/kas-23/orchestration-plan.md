# KAS-23 resumed ENOSPC orchestration

Base ff6217bac232757666730bcba580f287789b7572; worktree
`kascada-wt-kas-23-qualification-resume-20261015`. Instructions: AGENTS.md,
CLAUDE.md, .claude/team.md, .claude/build-test.md,
.claude/agents/feature-implementation-engineer.md, docs/CODING_STANDARDS.md,
goals/architecture/mvp/planning and remaining-work-plan; canonical backlog-fast.

Owned files: tools/produce/qualify_faults.py, focused Python orchestration tests,
and this orchestration evidence. No production edits or original-worktree writes.

Inventory before repair: six ENOSPC attempts failed before broker startup because
podman exec's child cgroup membership contained traversal components. Eight
independent early-roll recovery failures remain KAS-73, not harness defects.

Use an interactive primary container supervisor whose broker child inherits the
primary process namespace. Keep that primary alive between ordinary child exits
so the owned 4MiB tmpfs and root persist. Verify exact cpu.max/memory.max and
membership before launching. Exec remains suitable only for filler/control probes.
No production cgroup relaxation, limit fabrication or source-copy correction.

Completion: syntax and meaningful lifecycle tests pass; optional scoped original
artifact smoke proves orchestration only. Final Java ACK/refusal/restart/native
oracle and four constrained engine configurations await reviewed KAS-73 source.
Container cleanup is owned and checked. Failed commands remain evidence, not
passing qualification. No acceptance criteria are deferred or waived.

## Findings and final bounded changes

Primary execution alone was insufficient: host networking retains an inherited
hidden cgroup2 mount with root `/../../../../../..`; a second current mount has
root `/`. Rust rejects the invalid mount path before reaching the valid one.
Private networking provides the clean namespace; explicit loopback port publication
connects the host observer without changing Kafka client settings. Full mountinfo,
actual limits and dynamic runtime libraries are captured by the primary supervisor.

The compressed 2048-byte request can fit existing allocated log pages even with
zero new tmpfs blocks. Such successful ACKs are truthful, not a broker defect.
Use deterministic noncompressible 16384-byte records for this bounded pressure
case; the existing Java and native-batch oracle receive the same payload bound.
The existing test SyncGate watches append group2, which prefill consumes.
Dedicated cfg(test) Enospc watches group3 (after bootstrap group1 and prefill
ACK group2); this only observes the actual canonical WriteAt, without injecting
an errno. Final recovery remains an ordinary fault-free same-root child restart.
The attempted intermediate restart with the old artifact exposed missing recovery
fixture installation and is preserved as a failed diagnostic; it is not the final
approach. No production cgroup parsing, completion semantics or log path changed.

The harness now requires `--artifact-receipt` (JSON with base, artifacts and
source_sha256) and optional `--artifact-source-root` (defaults to this worktree).
It fails closed on changed source or artifact bytes and records the receipt hash.
Original source receipt was checked against the untouched original worktree;
that artifact remains explicitly pre-KAS-73 and cannot prove the corrected gate.

Verification: Python suite23 passes, py_compile exits0, diff whitespace exits0.
Required queued Rust format check exited1 before formatting: shared queue cleanup
refused insufficient disk reserve while another build holds the lock. Current
Rust check/Clippy and corrected-source ENOSPC execution are not run/pass evidence.
Parent must run them on the reviewed combined source/artifact after the shared
queue is available. KAS-73, the full constrained42-case engine matrix and full
Java ACK/readback/fault qualification remain required; none is waived or deferred.

`bash scripts/test-workflow.sh` completed in the foreground with exit0, including
all workflow shell suites and Python wrapper/lifecycle checks. No command remains
running. The42-case standalone engine executable needs no host network namespace;
its constrained containers should retain default private networking to avoid the
same hidden-mount issue. Kafka scenarios require explicit published listener ports.
