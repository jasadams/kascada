# KAS-21 integrated catalog/bootstrap acceptance

Validation-only source: `e10a342f0085f7367a9ab828afb9aadd3bcc87bd`, fetched
`origin/main`, branch `jason/kas-21-catalog-validation-20261013`. No production or
Rust fixture changes. This is the current integrated acceptance map; the
[KAS-53 catalog map](../kas-53/README.md) and [KAS-54 bootstrap map](../kas-54/README.md)
retain their implementation evidence and historical failures. Prerequisites
KAS-11/12/20/53/54 are completed; status alone is not evidence. Catalog PR #26
merged as `5c93f7999fa2c5ac7b05a96386b51737ebafa3b0`; bootstrap PR #27 merged at
the source above, after KAS-70's separately approved retirement/fencing repair.

Instructions read: `CLAUDE.md`, `AGENTS.md`, `.claude/team.md`,
`.claude/build-test.md`, `docs/backlog-fast.md`, implementation role,
`docs/CODING_STANDARDS.md`, goals/architecture/MVP/planning and current remaining
work ledger; catalog-authority, broker-bootstrap, creation-authority,
ownership-metadata and MVP compatibility contracts. Signing is retired.

Before execution, scope was recorded as this directory, optional integration
fixtures only for gaps, and no production edits. Existing substantive scenarios
already cover catalog/bootstrap composition; reuse them rather than duplicate
the engine or fault hooks. The one added CLI evidence runner closes public input
boundary coverage using a real built executable and fresh isolated roots.
Unknown transaction outcomes fence and reopen exact durable intent; damaged Active
storage must refuse readiness, never become an empty successful partition.

| Acceptance | Current-source executable evidence |
| --- | --- |
| Durable identity/configuration/intents, fresh/repeated startup | Catalog `compiled_sqlite_settings_schema_identity_and_exact_intents_reopen`; bootstrap `two_owner_format_restart_and_listener_inputs`; CLI polling format/native reopen/polling reopen compare actual complete topic/config/operation/time rows, identity fields, prepared receipts and immutable partition reservations. SQL observes 2 Active topics, 4 ready partitions, epoch 2, incarnation 4 and BootstrapComplete after the second reopen. |
| Lost outcomes and transaction failure | Catalog lost-reply, actual rollback, and process-kill scenarios recover exact committed authority or fence without guessing. Real hot-journal precommit and postcommit-before-response SIGKILL are run by the parent test. These are actual transactions/process failures, distinct from ordinary reply abandonment. |
| Exclusive root custody through actual joins | Catalog pending-command/abandoned-owner case retains root through worker join; bootstrap two-owner scenario excludes concurrent startup, checks `[2,2]` actual partition receipts, drains Foundation and checks all memory/count pools zero before fresh reacquisition. CLI exits only after Broker shutdown. |
| Canonical internal/user creation, exact activation and durable epoch/readiness barriers | Catalog exact-receipt activation/completion negative; bootstrap six-boundary SIGKILL restart and nonempty LZ4 process restart/readback run against the production catalog/preparer/append/recovery path. Internal and user topics each have two partitions; saved UUID/operation/time/creation boot survive. Actual LZ4 native bytes/offsets 0..2 survive, C=3, new epoch starts at C. |
| Damaged Active remains Offline; no filename-derived authority | Bootstrap missing-file and seven corruption/exhaustion mutations cover UUID/checkpoint/creation epoch/schema/receipt/ready-boot/assigned-epoch refusal. Definition UUID/config/layout conflicts refuse. CLI foreign broker identity, config conflict and missing partition.state return exit 1; the absent state stays absent and durable topic/preparation definitions stay identical. Six interrupted bootstrap boundaries recover exact catalog definitions, rather than infer authority from filenames. |
| Bounded catalog requests/state | Catalog pending queues/live views, row/byte limits, operation/partition exhaustion, actual SQLITE_NOMEM and unsupported retention tests pass. Bundled SQLite qualification and actual settings/build assumptions are rerun; limits retain child-map caveats about process-wide heap cap and supported stable local namespace. |
| Bounded listener/readiness inputs | CLI >64KiB input, 9 listeners, 65 topics, 130 partitions, zero advertised port, duplicate listener and 254-byte host each exit 1 and leave fresh root empty. Bootstrap retained distinct bind/advertise pairs and invalid preformat refusal pass. No socket or Kafka discovery claim follows. |

## Exact selected checks

Run from this worktree. All builds/tests/checks ran in the foreground to actual
exit, with isolated serial test scheduling retaining internal concurrency and
subprocess work. [manifest.json](manifest.json) records commands, exits, counts,
artifact/source SHA256 and actual binary SHA256. Committed logs normalize only
trailing whitespace; original bytes are retained in `/tmp/kas-21-original-logs-20261013`.

| Command | Exit / result | Log |
| --- | --- | --- |
| `KASCADA_TEST_DRIVER=polling scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib catalog::tests:: -- --test-threads=1 --nocapture` | 0; 15 passed, 1 explicit crash child ignored | catalog-polling.log |
| Same with `KASCADA_TEST_DRIVER=native` | 0; 15 passed, 1 ignored; **catalog helper explicitly uses Polling**, so this is a polling repeat | catalog-native.log |
| Polling command above with `bootstrap::tests::` filter | 0; 9 test entries passed | bootstrap-polling.log |
| Native command above with `bootstrap::tests::` filter | 0; 9 test entries passed; bootstrap honors driver selection | bootstrap-native.log |
| `scripts/dev-build cargo build --locked -p kascada --bin kascada` | 0; actual executable built | binary-build-confirmed.log |
| `python3 docs/evidence/kas-21/qualify_cli.py` | 0; 13 CLI cases, 3 successful provisioning/reopens and 10 expected refusals | cli-qualification.log, cli-results.json |
| `scripts/dev-build cargo fmt --all -- --check` | 0 | fmt.log |
| `scripts/dev-build cargo check --locked --all-targets -p kascada` | 0 | check.log |
| `scripts/preflight-clippy.sh -p kascada` | 0 | clippy.log |

The nine bootstrap entries include two subprocess entry functions which return
immediately without child environment. There are **seven substantive scenarios**,
including one parent driving six SIGKILL boundaries, one parent driving two real
nonempty LZ4 child processes, one seven-mutation refusal scenario and one
three-conflict scenario. Counts do not imply nine independent acceptance cases.
The ignored catalog child is explicitly invoked twice by its passing crash parent.
Native integrated startup/recovery is qualified by bootstrap and real CLI; catalog
unit assertions alone do not establish native-driver qualification.

CLI reproduction builds first, then runs the Python runner above. It waits for
every child with a finite 45-second subprocess timeout (Python kills/waits on timeout)
and removes only its own TemporaryDirectory on success or exception. It never
opens a live broker root. Generated large inputs are described by the runner and
hashed rather than repeated in full in JSON. Snapshots include real SQLite rows,
not expected mock authority. JSON's temporary paths identify the actual executed
run and are not persistent deployment paths.

## Failure inventory and limits

No selected scoped product check failed. [harness-error.log](harness-error.log) retains
one initial ad hoc evidence inspection failure after successful format: the
harness queried `identity` instead of the actual `authority` table. The evidence
runner was corrected and the complete 13-case inventory then passed. No broker
behavior or assertion was weakened. No deliberate capability deferrals.

Child maps retain historical default-parallel/Native intermittent failures and
their unresolved causes; these scoped serial results neither erase those failures
nor establish their cause. The default-parallel all-target inventory below was
added after hosted CI failed; one-CPU constrained storage matrices were not repeated:
KAS-20 owns constrained storage qualification, and executable broker source is
unchanged here. Serial selection is a test-resource configuration, not a change
to broker guarantees.

### First hosted failure and bounded diagnosis

PR head `bcf2cd4e93a68efd5598c820d1f21afd03a4db9d`, hosted run
`38379042399`, failed Rust tests (exit 101): 442 library tests passed, 1 failed,
1 explicit subprocess child ignored. Workflow tooling passed. Cargo failfast
prevented later test executables from running in that hosted attempt. The failure
was `storage::reconciliation_custody::tests::sealed_preaccept_pressure_wrong_key_and_alias_return_original_custody`,
reported by the generic fixture at `src/storage/creation.rs:891:9` as
`Some(WorkerError("Cpu(Pressure)"))`. This failed attempt remains failure evidence.

[ci-diagnosis.log](ci-diagnosis.log) records exact commands, all result groups,
base/PR source parity and hashes/paths of complete original logs. Existing source,
Cargo manifests/lock, vendor, scripts and CI workflow have identical Git object
IDs on fetched base and PR head; only this evidence directory changed. Therefore
the current worktree/compiled executable inputs are a verified byte-identical
base comparison, without an unnecessary duplicate cold build.

- CI command with complete inventory:
  `KASCADA_TEST_DRIVER=polling scripts/dev-build cargo test --locked --all-targets --no-fail-fast`
  exited 0: 633 passed, 0 failed, 1 ignored across 29 result groups.
- Same all-target command filtered to the exact failed test with `-- --exact --nocapture`
  exited 0: 1 passed, 0 failed; all other tests filtered out.

`Cpu(Pressure)` denotes a bounded CPU admission refusal. The fixture's diagnostic
does not identify the particular reservation/submission stage. Snapshot inspection
contains several such admission points; the log does not establish which one
refused or why. Host contention, helper retirement timing and other causes remain
unproven. The source path predates this documentation-only change, but successful
local inventory and isolated retry do **not** establish a blanket baseline
exemption or resolve production/test behavior. No source or unrelated fixture was
edited. One new hosted run after this evidence update is justified as bounded
diagnostic verification; any success would establish that run's delivery checks,
not the cause of the first failure. Repeated failure requires concrete prerequisite
diagnosis, rather than assertion weakening or indefinite reruns.

This establishes local durable catalog/bootstrap **storage Serving**, not Kafka
listeners, wire API/client compatibility, producer/coordinator/group serving,
Arcstream readiness, replication, physical power-loss survival, deletion/recreation,
CreateTopics/DescribeConfigs or schema migration. SIGKILL is process-crash evidence;
the LZ4 bytes come from the pinned real librdkafka capture, not a live Kafka client
talking to this broker. Unsupported features remain downstream work. Independent
final review and hosted current-head CI are separate coordinator delivery gates.
