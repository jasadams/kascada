# KAS-54 canonical broker bootstrap evidence

Original base: `5c93f7999fa2c5ac7b05a96386b51737ebafa3b0` (KAS-53 PR #26).
Current stacked prerequisite: approved KAS-70 PR #28,
`c34c656b60ec1a6a2a5b70a8bec9ed6041334c63`. Repository guidance is unchanged.
Implementation/design: [broker bootstrap](../../design/broker-bootstrap.md).
This is the current acceptance map for this startup capability; KAS-21 remains
its final integrated evidence ticket. Independent final review is still required.

| Acceptance | Evidence and result |
| --- | --- |
| Durable Bootstrapping/Preparing precedes canonical preparation | Sole SQLite transactions persist definitions/reservations. Actual SIGKILL after Preparing reopens exact original UUID/operation/time/creation boot; no generation reallocation. |
| Exact receipts authorize atomic Active and bootstrap completion | Catalog compares all partition preparation receipts to exact persisted receipts; empty receipt vector and premature FinishBoot refuse without revision/state mutation. Ready evidence is opaque and minted only from a Running canonical actor after its epoch sync barrier. Saved preparation fingerprints and persisted ready-boot/lifecycle consistency are verified on reopen. |
| Restart at bootstrap boundaries | Real subprocess SIGKILL at Preparing, prepared receipt, Active, epoch sync, ready receipt and BootstrapComplete; all six resume complete two-owner readiness with original definitions. Preparing replay changes only execution boot/assignment in saved receipts after same-intent canonical storage validation. |
| Active damage has no empty fallback | Missing partition.state remains absent; segment identity damage, checkpoint corruption, invalid creation epoch, schema-v1 mismatch, corrupted saved receipt, invalid ready boot and assigned-epoch exhaustion all refuse startup. |
| Durable new epoch at recovered tail | Actual captured librdkafka LZ4 batch commits offsets 0..2, C=3; a fresh process reopens through catalog Active authority, durably assigns epoch 1 and starts it at C=3 through the existing append actor. Canonical readback preserves committed offsets and original compressed payload. Epoch command/effect use the grant's observed committed catalog revision, separate from immutable creation revision. |
| Two local owners, readiness and actual root drain | Actual actor receipt provenance `[2,2]`; concurrent independent startup on the live root refuses. Foundation shutdown physically joins, all memory/count budgets return to zero, and fresh startup reacquires the root. Runtime availability is separate from immutable durable startup receipt and Kafka readiness. |
| Deployment topic/layout/listener inputs and local surface | Definitions use caller-supplied names/UUIDs/operations/partition counts and independently validated bind/advertised endpoints. Conflicting UUID/config/layout and invalid advertisement refuse. Documented definition file was executed by the real `kascada provision` binary: format and existing exit 0, four partitions, revisions 14/20, incarnations 2/3; SQLite confirms BootstrapComplete and epoch 1. Invalid advertised port exits 1. |

## Combined prerequisite qualification — 2026-10-13

Combined source: `519088ff0380483d8cde7346738e54bde8fd736c`, rebased onto
KAS-70 without bootstrap production changes. [KAS-70's current map](../../design/helper-failure-fencing.md)
owns helper fencing/retirement evidence; its implementation is not duplicated here.

- `scripts/dev-build cargo fmt --all -- --check`: exit 0.
- `scripts/dev-build cargo check --locked --all-targets -p kascada`: exit 0.
- `scripts/preflight-clippy.sh -p kascada`: exit 0.
- CI-exact polling/default-parallel all-target command with `--no-fail-fast` for complete inventory: exit 0, 633 passed (443 library + 190 integration), 1 explicit crash child ignored; no failures. Log: `/tmp/kas-54-stacked-polling.log`.
- Native serial `cargo test --locked --all-targets -p kascada --no-fail-fast -- --test-threads=1`: exit 0, 633 passed, 1 explicit crash child ignored; no failures. Covers integrated bootstrap/restart, recovery, helper failure fencing, physical retirement and actual joins. Log: `/tmp/kas-54-stacked-native-serial.log`.

All commands ran in the foreground to actual exit. No source or assertion repairs
were needed for the combined inventory. Hosted current-head CI and fresh final
independent review remain delivery gates; these local results do not claim them.

Historical PR #27 CI on `1967968` failed the exact Pool::Native full-pool assertion in
`accepted_workspace_group_and_apply_need_no_fresh_memory_admission`: 256 bytes/two
items retired after its pressure snapshot. The exact local polling/default-parallel
command then passed 633 tests. A clean fetched-main `5c93f799` run passed that
workspace test but failed the separate reconciliation helper panic/fencing test;
this did not prove the original CI cause. Jason subsequently approved KAS-70 as a
separate prerequisite. Its actual retirement boundary replaces fixed yields while
preserving exact assertions, and its helper failure ordering is independently
owned/reviewed. Earlier failing inventories remain historical evidence rather
than being relabelled successful or repaired solely by an unchanged rerun.

## Validation before the prerequisite rebase

All commands ran in the foreground to actual completion, using the shared build
queue and serial test harness while retaining internal owner/process concurrency.

- `scripts/dev-build cargo fmt --all -- --check`: exit 0.
- `scripts/dev-build cargo check --locked --all-targets -p kascada`: exit 0.
- `scripts/preflight-clippy.sh -p kascada`: exit 0.
- `scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib -- --test-threads=1`: final source exit 0, 443 passed, 1 explicit crash child ignored.
- Same library matrix with `KASCADA_TEST_DRIVER=native`: final source repeat exit 0, 443 passed, 1 explicit crash child ignored.
- Native complete package matrix before the final grant-revision-only hardening: exit 0, 638 passed (443 library, 190 integration, 5 doctests), 1 explicit crash child ignored. The changed authority/epoch/bootstrap contracts are covered by both final library matrices. No integration API was changed by that private grant hardening.
- `scripts/dev-build cargo build --locked -p kascada --bin kascada`: exit 0; real documented CLI format/reopen/refusal smoke above. The later grant-revision-only hardening has final check/Clippy/library coverage; the earlier CLI smoke qualifies parsing and operational entry, not that later field in isolation.

The first complete serial package inventory had two scoped catalog failures:
unknown-schema fixture hard-coded the newly valid version 2, and missing-topic
creation recovery returned Unknown after an added nonoptional lifecycle query.
The fixture now uses SCHEMA_VERSION+1 and restores the supported version; absent
topic queries explicitly return Conflict. Both contracts pass final matrices.
Early startup inventory found an unintended second owner-local file adapter and
nested large async recovery frames. The sole adapter is reused and exact admitted
fallible pinned backing holds operation frames; no stacks/quotas were increased.
Two early fixture assertions incorrectly assumed two shards/completed owner
reports; the fixture now explicitly configures two owners and observes actual
receipt provenance, draining before assertions. An LZ4 fixture comparison's
reference-only Clippy finding was corrected; final Clippy passes.

One final-source native library inventory observed an intermittent failure in
unchanged `io::publication::session::tests::worker_unwind_after_actual_source_opcode_submission_drains_driver_disposal`
(`actual opcode not submitted`, then Disconnected): 442 passed, 1 failed, 1 ignored.
The unchanged named test passed 1/1 immediately, and the unchanged complete native
library repeat passed 443/443. No unrelated code/test was edited and no baseline
cause is claimed. This unresolved intermittent failure is retained as an evidence
limitation, not hidden by the later passing result.

## Limits

This provides local storage Serving/provisioning, not Kafka listeners or API
compatibility. No CreateTopics/DescribeConfigs, producer/coordinator/group APIs,
Arcstream changes, automatic deletion/recreation, replication, migration/import
or physical power-loss qualification is claimed. Schema v1 is explicitly refused;
only one/two owners and supported message limits/segment policy/unlimited retention
within bounded disk refusal are accepted. Catalog operations and canonical writer
history retain their existing bounded ceilings and refuse exhaustion.

No approved KAS-54 behavior was deliberately deferred. Existing downstream
protocol/producer/coordinator/client and KAS-21 integrated acceptance tickets retain
their original work. Process SIGKILL and real syscall barriers are distinguished
from physical power loss. Remote CI and independent final review are coordinator
delivery gates and are not claimed by this worker.
