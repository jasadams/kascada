# KAS-49: bounded nonauthoritative artifact reconciliation

Base: `a43a76042f4d6dbab5bb3af50c2f7cd1c9e12398`. Instructions: `AGENTS.md`,
`CLAUDE.md`, `.claude/team.md`, `.claude/build-test.md`, `docs/backlog-fast.md`,
`.claude/agents/feature-implementation-engineer.md`, `docs/CODING_STANDARDS.md`,
and goals/architecture/MVP. Prerequisites: KAS-40/41 bounded namespace scanner,
KAS-44 strict replay, KAS-47 exact existing successor, KAS-48 eligible tail handling.

Owned files: `src/io/inventory.rs`, `src/io/inventory/retained_tests.rs`,
`src/storage/reconciliation_custody.rs`, `src/storage/recovery.rs`,
`src/storage/source_replay.rs` (canonical per-read task retirement only), focused
`src/storage/recovery/tests.rs`, `src/storage/recovery/artifact_tests.rs`, this note and the existing L2.6 evidence table.

The observable outcome is a NONSERVING strict recovery whose entire bounded
partition namespace is reconciled. Named State, its inventory and exact checkpoint are validated first through
existing validators. Only then the
sole namespace scanner collects up to 128 additional regular singly-linked names,
with known plus additional names at most 645. Additional names are opaque
nonauthoritative artifacts: interrupted publication, unreferenced checkpoint,
orphan segment or arbitrary/foreign content. None is parsed as authority,
selected as a source or used as healthy fallback. Missing/corrupt State or required checkpoint refuses before artifact classification.
The scanner checks all named inventory entries; full source replay follows opaque
accounting and gates every result. Source corruption refuses with already
accounted artifact extents retained, never a fallback. Non-UTF8 names (the rooted open API accepts UTF8 only), unsupported namespace structures,
overbound scans and resource pressure refuse, leaving admission closed.

ReconciliationCustody remains the sole shard-local owner. Its precharged bounded
backing retains each artifact's canonical PhysicalDisk ledger. Each artifact is
opened through the existing rooted helper, actual metadata and exact named inode
are verified, and its full physical logical extent and one object are charged
in Temporary, including bytes outside any valid frame/header. The original
actual-close mechanism retires its descriptor before the next artifact opens;
closing or ignoring a file never refunds disk. Cancel/refusal retains accepted
charges through original retirement; an uncharged over-budget artifact causes
failure, never a successful partial inventory. Fresh runtime restart reconstructs
charges anew from unchanged files under fresh root exclusion. No destructive
cleanup, unlink, adoption, import into replay, rename or quarantine movement.

Name hints have fixed byte cells and paid bounded backing. The scanner keeps its
existing eight-entry dispatch, fixed scratch, independent cursor, single helper,
generation terminal, paid aliases and actual-close custodian. Known-name copying
and candidate ordering remain cooperative. Artifact opens/metadata/close execute
serially before any source opens, keeping descriptor count at five (two roots,
State, CP and one cursor/artifact/source), independent of artifact/history count. Canonical bounded task reaping after each actual close prevents completed
helper/close tasks accumulating across artifacts. The future and
all artifact/custody/name backing are funded before use. The closed 128-artifact
profile may refuse beside existing custody; quota changes are excluded.

Stable identities and independently validated state remain the authority boundary
for future distribution; artifact names confer neither local ownership nor
leadership. This adds no partition lock, append path or catalog authority. KAS-50
owns actor handoff; KAS-19 final evidence and KAS-20 integrated qualification remain
separate. Alternatives rejected: destructive quarantine adds publication/removal
semantics; unknown-name failure alone cannot reconcile harmless interrupted
artifacts; adopting a valid-looking orphan bypasses durable inventory authority;
keeping all artifact descriptors makes count scale with namespace size.

Required evidence: real interrupted bytes, orphan/foreign identity and arbitrary
artifacts with exact byte/object counters, no data adoption and unchanged files,
repeat root/runtime restart, bounded artifact count, disk/Native/FD pressure,
symlink/hardlink refusal and authoritative corruption precedence. Existing strict
recovery/scanner selections cover validator and helper failure behavior. Run fmt,
locked all-target check, preflight Clippy and relevant real-file tests on native
and polling; independent architecture/failure review remains required. These are
supplied-authority process/file tests, not production Serving, Kafka client,
physical power-loss or complete milestone qualification.

## Validation history and limits

Initial post-source reconciliation legitimately required a sixth scanner slot:
polling recovery passed20/22 and native recovery/roll passed38/40, with the two
unchanged five-cache history checks refusing IO admission. The sequence now
qualifies State/inventory/exact CP, reconciles opaque artifacts and observes each
close, then replays all sources; both old five-slot oracles remain unchanged.
The initial128-artifact test also exposed accumulated tracked terminal tasks.
Canonical eight-visit task reaping after each close retains physical identities
and charges while bounding volatile terminal custody. A subsequent focused run
passed128, but isolated repetition still exposed intermittent late Active named
metadata refusal. A temporary failure-site probe established Native item
high-water256/limit256/current253,56 tracked tasks, no runtime task-quota refusal
and one real running helper; artifacts had already imported and closed correctly.
Twenty isolated trials per driver passed18/20 polling and19/20 native on that
revision. The recovery source work produced55 unreaped IO/CPU tasks after artifact
reconciliation, while128 immutable physical identities correctly remained charged.

The narrow integration correction invokes canonical eight-visit task reaping
per SourceReplay read retirement and at existing recovery source/import/group
and final named-check boundaries. Per-read maintenance handles arbitrary supported
frame counts; a group-boundary-only fix would conceal cumulative work within
large groups. This joins only completed tracked tasks and preserves pending
helper/watcher custody, PhysicalDisk/FileIdentity and every byte/object charge.
No extra helper, wait loop, admission override, identity shedding or quota change.
Supervisory join failure returns no usable replay result; the existing runtime
records the cause. Temporary failure-site probes are removed before final checks.

An initial Native/FD pressure test saturated free quota before the first close
finished, allowing its already-accepted cleanup to release headroom and admit the
second29-byte artifact. That oracle's expected17-byte charge was invalid. A
qualification-only owner pause now stops after witnessed first close and reaping,
before the next open; the harness retires completed tasks/helpers and saturates
remaining Native or FD capacity there. Both cases must refuse the next admission
with exactly17 bytes/one artifact still charged after full retirement. Disk
pressure separately permits17 bytes but refuses the29-byte second file; entered
requester drop stops immediately after the first accepted charge. All files
remain unchanged. A temporary diagnostic probe used for this investigation was
removed; its first compile failed on a nonexistent snapshot field, then corrected.

Real process-crash evidence uses the canonical publication helper on an isolated
Stable fixture, SIGKILL after actual Write or FileSync and before rename, then two
fresh root/runtime replay lifetimes. This distinguishes real process interruption
from simulated byte images; neither establishes physical power-loss behavior.
A conflicting exact operation temporary still fences Preparing publication;
KAS-49 does not erase, rename or adopt it to force resume. Nonauthoritative names
are accepted only as opaque inaccessible extents, never future replay selection.
Native immutable CloseControl identity backing is retained per object by design;
maximum envelopes can still refuse beside other funded live custody.

### Final qualification (2026-10-12)

All checks below completed in the foreground on the final repaired source, based
on `a43a76042f4d6dbab5bb3af50c2f7cd1c9e12398`; every command exited 0.

| Command | Evidence |
| --- | --- |
| `scripts/dev-build cargo fmt --all -- --check` | clean |
| `scripts/dev-build cargo check --locked --all-targets -p kascada` | all targets checked |
| `scripts/preflight-clippy.sh -p kascada` | clean |
| `KASCADA_TEST_DRIVER={polling,native} scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib storage::recovery -- --test-threads=1` | 46/46 each driver |
| Same test command with filter `storage::source_replay` | 8/8 each driver |
| Same test command with filter `io::inventory` | 28/28 each driver |
| Same test command with filter `storage::reconciliation_custody::tests` | 30/30 each driver |
| Final test binary, `--exact storage::recovery::tests::artifacts::artifact_ceiling_and_nonregular_aliases_refuse_without_fallback_or_mutation --test-threads=1`, repeated with each driver | 20/20 polling and 20/20 native; 40/40 total |

The direct repetitions reused the executable produced by the final repaired-source
Cargo test runs (no source edits between compilation and repetitions):
`/home/jason/repos/kascada-wt-kas-49-artifact-accounting-20261012/target/debug/deps/kascada-527d4ad79d879b09`.
Its SHA256 is
`a72b6c4622480b0d54c05aee40899f1094963f53d9e7ef1bfbd098e04f2115a1`.
The executable-source staged diff (the seven changed Rust files, excluding docs)
has SHA256 `4e1cf41746e12edf22e86e04b38635af459c14f55706d71897bc0b48604ce93d`
against verified HEAD/base `a43a76042f4d6dbab5bb3af50c2f7cd1c9e12398`.
For each of `polling` and `native`, the foreground loop ran twenty times:

```sh
KASCADA_TEST_DRIVER="$artifact_driver" target/debug/deps/kascada-527d4ad79d879b09 --exact storage::recovery::tests::artifacts::artifact_ceiling_and_nonregular_aliases_refuse_without_fallback_or_mutation --test-threads=1
```

Every invocation exited 0 with one passed test; the collecting loop exited 0.
The forty captured logs independently report forty successful single-test runs.

This evidence qualifies the affected bounded recovery paths, including unchanged
five-slot admission, opaque accounting, cancellation, pressure, aliases, repeated
fresh boots and actual interrupted publication. It does not establish Kafka
Serving, physical power-loss behavior, KAS-50 actor handoff, or completion of the
remaining KAS-19/KAS-20 acceptance matrix. No in-scope acceptance is deferred;
independent final review and current-head CI remain delivery gates.
