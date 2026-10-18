# KAS-63 coordinator snapshot acceptance map

Current delivery boundary: PR47 CI repair passes both full default-parallel local
matrices; final independent repair review and current-head remote CI remain
delivery gates. The initial delivery's serial matrices, source/artifact
pins, audits and approvals below are historical evidence of that exact boundary.
They do not establish current-head CI success or retain an overwritten artifact.

## CI repair of the long workload fixture

PR head `414845f2a3564e011d979dced60861f4334da98a`, CI run39087713453,
failed only the271-command/135-replacement lifecycle:599 lib tests passed,
1 failed,4 ignored; checkpoint index222 observed Closed. The
[original CI log](ci-39087713453-original.log.gz) and
[capture hashes](ci-39087713453-failure.json) are retained. An unchanged verified
artifact then reproduced the same sole failure at checkpoint index213 with the
default parallel harness: [outcome and exact command](ci-diagnostic-default-parallel.json),
[presentation](ci-diagnostic-default-parallel.log),
[original bytes](ci-diagnostic-default-parallel.log.gz). That run exited101,
599 passed/1 failed/4 ignored in31.31s; its external300s guard did not trigger.

The existing ordinary fixture waited10s for the entire workload to finish, then
called Foundation::drain, which immediately requests runtime close. The ongoing
checkpoint correctly observed Stop/Closed. The scoped correction uses the
existing `check_with_timeout` only for this135-replacement workload, with its
existing30s WAIT as a finite fixture budget. This helper bounds BOTH host
completion wait and fixture drain; it is not solely a completion timer. Global
fixture WAIT10, production code, operation/pressure/negative deadlines, every
semantic/accounting assertion, default CI parallelism and the external300s bound
remain unchanged. The8-line source delta adds no new helper or production path.

Fresh [fmt check](ci-repair-fmt-check.log),
[locked all-target check](ci-repair-check-final.log) and
[project Clippy](ci-repair-clippy-final.log) each exit0. Fresh
[Native](ci-repair-native-default-parallel.log) and
[Polling](ci-repair-polling-default-parallel.log) each exit0 across29 targets:
792 passed/0 failed/4 ignored. Exact aggregates:
[Native](ci-repair-native-outcome.json), [Polling](ci-repair-polling-outcome.json).
Both use default parallelism with no thread override:

```sh
scripts/dev-build env CARGO_TARGET_DIR=/home/jason/.cache/kascada-kas63-target-20261018 \
  KASCADA_TEST_DRIVER=native \
  KASCADA_KAFKA_CLIENT_CLASSPATH=/tmp/kascada-java3.4/kafka-clients-3.4.0.jar:/tmp/kascada-java3.4/lz4-java-1.8.0.jar:/tmp/kascada-java3.4/slf4j-api-1.7.36.jar \
  timeout --signal=TERM --kill-after=5s 300s \
  cargo test --locked --no-fail-fast --all-targets -p kascada
# Repeat exactly with KASCADA_TEST_DRIVER=polling, without changing inputs.
```

[Current589-path provenance](ci-repair-provenance.json) records source/runtime
digest `7ef21645bfc37c76ba7ad17e5f2985d8344a9259d8a6973952100d97be97a5e4`
and fresh compiled artifact SHA256
`3484585c4af0b1da06ad9532bb81048162de24e574a44cf80819abf3f0eaeded`.
Only `src/storage/append/coordinator_recovery_tests.rs` differs from the original
implementation inputs. All9 new gate/matrix raw logs were archived and read-back
verified BEFORE whitespace-only presentation normalization:
[ci-repair-rawlogs.tar.gz](ci-repair-rawlogs.tar.gz), SHA256
`891b36e698499ee5e0ee5109e6a9cdb2fb8b7ce851d19beac1ec2019669be5ab`;
[manifest](ci-repair-rawlogs-manifest.json) records original and presentation
hashes and the exact transformation. Original CI/reproduction101 failures remain
linked above. The first delivery's original archive and audits are unchanged.

## Original implementation acceptance

Complete canonical snapshot/rebase/replacement paths are implemented and active
and qualified through the focused and final all-target Native/Polling matrices.
Independent complete code/design review approved the frozen boundary without
findings; final combined evidence/staged-diff review remains pending. Base
`8e21f81374f0dfefbc8840559b5e2ff8d2f89194`; see
[design](../../design/kas-63-coordinator-snapshots.md).

All commands are foreground and polled to actual exit. No quota, stack, guard,
client or test-expectation bypass. Build target is set only inside queued commands.

## Current acceptance and authority

| Required boundary | Evidence and result |
| --- | --- |
| Complete generation floors, group membership/protocol state, offsets including expiry, operations and exact fence coordinates | Independent complete native-to-snapshot/live/restore model, plus `coordinator_complete_snapshot_capture_and_restore_match_independent_native_model` in the [focused selection](repair-2-selection.json); both backends pass |
| Exact durable checkpoint plus later commands; bounded repeated history | 271 commands and 135 checkpoint/roll replacements; independently reduced complete live and separately reopened state equal, <=2 surviving sources and <=1 checkpoint. [Native](oracle-repair-native-000.log), [Polling](oracle-repair-polling-000.log) each pass |
| Snapshot-backed live root releases old command frames while preserving old query pins and live group slots | Two-group admission order z,a differs from encoded order a,z; exact six offset lookups, old pins, source-allocation separation, fresh member representation pressure/refund/retry. Focused selection/results below |
| All resources and complete validation precede publication | CPU validation -> paid bounded restore/reorder -> publication -> atomic inventory/L/manifest/checkpoint/root install. Zero remaining staging budget refuses before Source/row allocation; simultaneous staging includes input/output/scratch, both row backings and reference/control representations |
| Wrong/malformed/omitted required state never becomes Serving | Exact missing-snapshot `Source(Damage)` negative retains zero logical counts and unchanged state/checkpoint bytes; independent codec/CPU and source-recovery negatives remain selected in the affected matrix |
| Unknown publication cannot authorize reclaim | 12 actual injected write/fsync/rename/directory-sync boundaries across burn/checkpoint/final state require the exact returned stage and EIO. Old required checkpoint/source remain retained and paid. Final-barrier lost reply/shutdown completes accepted work using preclaimed resources |
| Durable exclusion, exact opened inode unlink + directory sync, then actual last-alias close before refund | Exact namespace receipt and state-retirement observations; held canonical read retains old L/C and exact source charge until its alias closes. Separate checkpoint/source unlink and directory-sync failures prove exact syscall/EIO and preserve paid unknown custody |
| Excluded-but-present crash images clean up only after canonical qualification | Real child SIGKILL after final state rename/directory barrier; independent actual-source/seal oracle followed by qualified Stable recovery removes only excluded old source/checkpoint. Both backend focused cases pass |
| Descriptor identity and namespace accounting remain exact | New real Temporary close/reopen test covers wrong old close/root/incarnation/growth/destination, Catalog refusal, held alias and exact byte/item/category conservation; all existing Log owned-growth regressions pass both backends |
| Bounded owner CPU, copying, bytes, queues and history | Cooperative zeroing/capture/CPU validation/restore/reorder/prefix rotation and funded fixed disposal lane; exact immutable source identities and monotonic inventory slots never shift/reuse. Generic inventory, buffer and I/O regressions are included in final affected all-target selection |

The [46-case focused selection](repair-2-selection.json) ran unchanged on both
backends: [92 result rows](repair-2-results.jsonl) record 45 pass/1 oracle failure
per backend. The sole failure was then corrected in two Python runtime inputs;
the [two lifecycle rerun rows](oracle-repair-results.jsonl) pass. This is 46
passing focused cases per backend across the retained, explicitly scoped runs.
The [request/assigned authority regression](oracle-mode-check.py) and its
[log](oracle-mode-check.log) prove that request placeholders are accepted only by
the request-specific parser; canonical disk envelopes remain strict. No raw
request is relabelled as assigned disk evidence.

The durable authority is supplied by the existing qualification fixture. Its
272-byte persisted creation intent is a Catalog-class object, separately included
in exact physical accounting; it is not coordinator state. SQLite catalog code
is unchanged. These tests do not claim a catalog/coordinator client restart,
Kafka protocol support, physical power-loss durability, general user-log
retention, distributed consensus or downstream coordinator APIs.

## First-delivery provenance and commands (historical)

Historical first-delivery Rust artifact: `debug/deps/kascada-07c43374dd3a3027` under
`/home/jason/.cache/kascada-kas63-target-20261018`, SHA256
`dfdbcecf016f7035757eb23cbd81f8696855a27b4fc5428e95edd0ebdab835c4`.
The [589-path compile manifest](repair-2-provenance.json) includes all 145 vendor
paths; its source digest is
`8b0fb5af2bbcabf9ea88e41169b2328c878e7ce82cde87632134a03ce81f86d3`.
At that boundary only the two independently checked Python runtime inputs changed afterward;
[supplement](oracle-repair-provenance.json) records their hashes and verifies the
then-unchanged compiled artifact. This binary is superseded by the fresh CI-repair
build and is not claimed currently retained. The original [partial manifest](frozen-source-inputs.json),
[vendor supplement](frozen-vendor-inputs.json) and
[combined provenance](frozen-complete-provenance.json) remain historical evidence.
Vendor bytes equal the fetched base. Toolchain/Cargo/environment are recorded in
the combined provenance; Java artifacts remain pinned to the verified 3.4 client
classpath in the retained commands.

Root authorized relocation of only the unused owned target from
`/tmp/kascada-kas63-target` to the current home-cache path under the exclusive
guard after confirming no active Rust/open references. The move exited 0;
sources/configuration/quotas were unchanged. Original `/tmp` commands and quota
failures remain recorded in [frozen inventory](frozen-inventory.md).

Current successful gates: queued fmt check, locked all-target package check and
project preflight Clippy, all exit 0 without warnings. Logs:
[fmt](repair-2-fmt-check.log), [check](repair-2-check-2.log),
[Clippy](repair-2-clippy.log), [fresh test compile](repair-2-test-compile.log).
Focused runners retain exact driver, case, child status, elapsed time and logs.

Final affected matrix, each foreground with unchanged sources:

```sh
scripts/dev-build env CARGO_TARGET_DIR=/home/jason/.cache/kascada-kas63-target-20261018 \
  KASCADA_TEST_DRIVER=native \
  KASCADA_KAFKA_CLIENT_CLASSPATH=/tmp/kascada-java3.4/kafka-clients-3.4.0.jar:/tmp/kascada-java3.4/lz4-java-1.8.0.jar:/tmp/kascada-java3.4/slf4j-api-1.7.36.jar \
  cargo test --locked --no-fail-fast --all-targets -p kascada -- --test-threads=1
# Repeat exactly with KASCADA_TEST_DRIVER=polling.
```

Historical serial results: [Native](final-native-inventory.log) and
[Polling](final-polling-inventory.log) each exit 0 across29 targets:
792 passed,0 failed,4 ignored. Exact aggregate records:
[Native](final-native-outcome.json), [Polling](final-polling-outcome.json).
The four ignored cases are explicit subprocess entrypoints exercised by their
parent crash harnesses. [First-delivery provenance](final-provenance.json) verified all589
source/runtime/vendor inputs, digest
`46d325656c3f1778908c2b2e8e16fbb844d93ee4c5b31314f4166cab3e45edcc`,
and its then-unchanged compiled artifact. Final independent review remains a delivery
gate; no downstream API or integration milestone is claimed.

Independent code/design approval binds
`8436a5be986d6ab904998209e87617ba38c688df0e2cf3521d3caea1155781c4`;
[boundary](final-code-review-boundary.json) lists all34 owned source/oracle/design/
planning paths and confirms no unstaged code. Its implementation bytes remain
unchanged after that approval. The coordinating delivery agent retains the
canonical written review log and owns final full-diff approval and remote CI.

## Retained failure inventory

Log files are whitespace-normalized presentation copies. Before normalization,
all1009 original `.log` files were preserved byte-for-byte in
[original-log-bytes.tar.gz](original-log-bytes.tar.gz), SHA256
`20f2a6d357456955f2ca6cc8b38840ff882dc69956eb60b869f693eeaabcacc5`.
The [archive manifest](original-log-bytes-manifest.json) records every original
file's size/SHA256, every presentation copy's size/SHA256, and the exact
transformation: strip trailing ASCII spaces/tabs/CR per line, remove surplus
empty EOF lines, and retain one final LF for nonempty content. All archived
members were read back and checked against their original hashes before any
presentation file changed. Commands, output meaning, exits, counts and all
failure/UNKNOWN records are preserved. Any earlier raw-log hash refers to the
archived original bytes; source/artifact hashes are unchanged.

The initial unchanged frozen matrix and isolated leftovers attempted all 602 lib
cases per backend: 580 pass,15 fail,3 externally bounded hang/UNKNOWN and4 ignored.
[Exact names/counts](frozen-inventory-outcomes.json),
[individual outcomes](frozen-isolated-results.jsonl). Native full lib originally
aborted SIGABRT6 in the real Java producer sequence-wrap/lost-reply case; isolated
Native and Polling executions passed, but the original context cause remains
UNKNOWN. Polling's held-read hang was captured by worker/root backtraces then
terminated by root's exact-process SIGTERM15. Subsequent isolated gate hangs used
only authorized per-case process-group termination with explicit timeout metadata.
No externally terminated case is a pass.

The first repair matrix recorded28 pass/6 fail per backend
([outcomes](repair-batch-results.jsonl)). The second recorded45/1, as above.
Corrections preserved required semantics: complete bounded reorder, independent
retirement domains, exact Catalog fixture accounting, unchanged Temporary class
rebind with stricter identity/growth guards, and request-versus-disk oracle
authority. A fixture tried updating a fenced topic; extra updates now precede
the retained final fence and a post-fence update explicitly refuses without
advancing A/C. No failed expectation was relaxed into speculative success.

Earlier development command history follows; these are historical boundaries,
not descriptions of the current active implementation.

| Frozen boundary / command | Actual exit / result |
| --- | --- |
| Initial queued locked all-target check | 1 before Cargo: insufficient reserve while unrelated build held shared lock |
| First draft queued locked all-target check, session46151 | 101: one E0596 mutable staging error; two unused import/variable warnings; batched corrections |
| Corrected draft queued locked all-target check, session84717 | 0, no warnings,16.13s |
| First focused snapshot test compile, session38872 | 101 before tests: rustc LLVM output failure, `Disk quota exceeded` os122. `/tmp` had3GiB free but user's12781MiB quota was full; not a test failure |
| Authorized resource-change focused retry, session73026 | Compile succeeded56.96s; runtime0passed/1failed/0ignored. Test name `coordinator_complete_snapshot_capture_and_restore_match_independent_native_model`. Raw observation equality incorrectly equated implicit Initial(I) and exact typed(S) representations. Floors/offsets/fences matched; corrected test delegates ALL persisted-field comparison to the independent Python model/disk oracle, which normalizes both forms |
| Corrected focused attempt, queue16cd7ea7335c | 1 before Cargo: shared-lock/insufficient-reserve refusal; no test ran |
| Atomic-install/disposal draft queued locked all-target check, session40351 | 101: std::io::Error required IoError::System; production excluded-store method was accidentally cfg(test). Both corrected together |

The first fixture failure and os122 remain failures in this inventory; no later
success erases them. The KAS-79 original producer age-roll timeout remains UNKNOWN
and is not diagnosed or fixed here. Root coordinator retired only the completed
merged KAS-79 target after explicit /proc ownership checks to free quota; its old
captured manifests remain historical evidence, not currently retained artifacts.

| Subsequent boundary / command | Actual exit / result |
| --- | --- |
| Corrected focused snapshot test, session68361 | 0; compile55.03s;1passed/0failed/0ignored. Independent Python oracle:141 commands,12 complete rows; native == snapshot == live == restored. Capture/restore evidence only, not checkpoint/reopen/lifecycle acceptance |
| Preaccepted lane/observer/atomic-install draft locked all-target check, session6029 | 0, no warnings,19.78s |
| Exact recovery-exclusion adapter draft locked all-target check, session72961, queue33021ca35075 | 0, no warnings,22.38s |
| Automatic checkpoint/roll draft locked all-target attempt, queue1bd4b95fd168 | 1 before Cargo: shared build lock held and insufficient reserve; cleanup deferred. Driver/roll draft and subsequent tests remain uncompiled pending resource change |

| Further frozen command | Actual exit / result |
| --- | --- |
| Isolated rebase/count support plus qualification drafts, session4100, queue8d489792a57c | 101: one E0507 moved Vec in Fn fixture closure; corrected capture. Seven unused rebase support warnings before wiring. No tests ran |
| Rebase-wiring draft locked all-target attempt, queuebdbd098df1c9 | 1 before Cargo: insufficient reserve while another build held shared lock; cleanup deferred. No compile or tests ran |

The historical prevalidation-prebuild review finding was resolved before final
qualification: complete CPU validation precedes resumable paid prebuild/reorder,
then publication, retaining the exact immutable snapshot allocation throughout.
Current lifecycle results are linked above.
