# KAS-78 canonical coordinator owner evidence

Base: `d7e41e95688484677fa4d95933a1d273de3f62a6`. Design and owned surface:
[`kas-78-coordinator-owner.md`](../../design/kas-78-coordinator-owner.md).

This slice adds internal charged coordinator admission/publication/query machinery.
It does not advertise Kafka coordinator APIs or establish process-restart recovery.
KAS-79 owns recovery; KAS-62 retains integrated acceptance.

The canonical tests use actual append framing, writes, seal synchronization and
completion custody on Polling and Native drivers. Write errors use the existing
short/interrupted-write qualification script. Sync errors inject EIO in the
existing I/O qualification hook after actual writes; they do not simulate physical
media failures. Exact source/frame/operation substitution is a test-only mutation
of completed private provenance, not a second append route.

## Evidence map

All canonical test names have prefix
`storage::append::coordinator_tests::coordinator_canonical_`.

| Contract | Focused scenario |
| --- | --- |
| No speculative visibility, pending versions, cancellation after membership, lost reply, old query pin | `delayed_sync_lost_interest_pending_versions_and_committed_queries` |
| Delayed write / sync | `delayed_write`, `delayed_sync` |
| Failed write / sync | `failed_write`, `failed_sync` |
| Cancellation before membership | `cancel_before_membership` |
| Atomic vector refusal, exact receipt coordinates | `later_entry_refusal_is_atomic_and_fence_receipt_is_exact` |
| Encoded partitions 1/256/257, committed fence masking | `encoded_partition_order_and_committed_topic_fence` |
| Actual duplicate/reordered completion refusal | `reordered_and_duplicate_actual_completions_never_publish_wrong_prefix` |
| Independent source, operation and frame binding | `source_operation_and_frame_substitution_refuse_after_actual_sync` |
| 64 maximal shared-prefix group IDs and one-key merge | `maximum_group_shared_prefix_and_single_key_work` |
| Largest admitted offset state and one-key merge | `largest_admitted_offset_state_and_single_key_work` |
| Charged assignment/terminal/expiry, mailbox capacity, final pin refund | `charged_group_lifecycle_expiry_and_final_pin_refund` |
| 36 root custody cells, query pin pressure and retirement | `query_pins_saturate_root_custody_and_release_pressure` |

The existing creation fixture checks every memory pool and count budget returns to
zero after Foundation shutdown and joins. Owner-specific tests additionally check
merge/lookup/init/finalization allowances, per-turn maxima and retirement maxima.
The measured maximum admitted offset fixture reaches 41,984 offsets in 41 versions,
then receives explicit pressure; a subsequent single-key replacement succeeds.
The fixture records this observation rather than claiming the configured logical
65,536 maximum always fits concurrently retained resources. Only this deliberately
large fixture uses a finite 60-second harness deadline; production limits do not
change.

## Check record

Independent frozen-envelope generator: 574 bytes, exit 0.
Four independent storage-oracle cases: exit 0 (`/tmp/kas-78-oracles.log`).
Affected codec/replay integration tests: 17 passed, exit 0
(`/tmp/kas-78-codec-inventory.log`). Ordinary catalog producer/stale/unknown/closed
issuer regression: 1 passed, exit 0 (`/tmp/kas-78-catalog-repaired.log`).

Earlier failed inventories and stack diagnosis remain under `/tmp/kas-78-*`.
The two-group debug test originally overflowed while passing a large inline future
through generic task launch. The fixture now reserves its original allocation and
launch wrapper before pinning it. No production stack setting changed. A second
fixture error reserved both group CPU permits before qualifying the second input;
qualification now precedes the second reservation. Actual two-group completions
and all refusal assertions remain.

Final focused coordinator matrix: 23 passed on Polling, 23 passed on Native,
exit 0 on both (`/tmp/kas-78-final-polling2.log`, 6.46 seconds;
`/tmp/kas-78-final-native.log`, 5.57 seconds). The charged lifecycle fixture requests
normal actor Event::Stop through a cfg(test) mailbox flag, waits for Gate::Retired,
retains its final query pin across that retirement, then releases it and observes
Coordinator pool baseline plus zero group/member/offset counts. Dropping a handle
alone intentionally does not stop a Foundation-owned actor.

Final gates all exit 0: `scripts/dev-build cargo fmt --all -- --check`,
`scripts/dev-build cargo check --locked --all-targets -p kascada`,
`scripts/preflight-clippy.sh -p kascada`. Logs:
`/tmp/kas-78-final-{fmt,check,clippy}.log`; machine-readable results:
`/tmp/kas-78-final-gates.json`. Independent staged-diff review remains a required
coordinator delivery gate; integrated all-targets Polling/Native qualification is owned
by the coordinating agent and remains required before final ticket delivery.


## Integrated boundary fixture repair

The first all-targets inventory collected all failures on both drivers:
734 passed, 5 failed and 4 explicitly annotated child tests ignored per driver.
Logs: `/tmp/kas-78-integrated-{polling,native}.log`. The four recovered/history
failures used the isolated supplied-authority fixture grant issuer, which had not
installed its explicit fixture role; production catalog grant consumption already
installed its immutable attestation. The fifth failure exposed allocation pressure
being flattened into a binding refusal by fixture-only error translation.

The cfg(test) durable grant issuer now ensures its explicit fixture role, preserving
any preinstalled internal role. Fixture role allocation pressure remains Pressure
through the creation-grant boundary. Production role minting, generic admission
refusal and catalog authority checks are unchanged. All five affected regressions
pass on both drivers (six focused commands, all exit 0):
`/tmp/kas-78-integrated-repair-tests.json`. The existing exact no-namespace-mutation
and pressure assertions were preserved. This adds the isolated fixture issuer to
the owned surface; it introduces no production fallback authority.

After that fixture repair, formatting, all-targets cargo check and preflight Clippy
all exit 0 again. Logs/results:
`/tmp/kas-78-integrated-repair-{fmt,check,clippy}.log` and
`/tmp/kas-78-integrated-repair-gates.json`. The coordinating agent owns the final
complete all-targets rerun and independent final staged-diff approval.

## Final production pressure classification

The coordinating agent's complete all-targets runs at staged patch SHA256
`974f218d8365919cee75c04baa2e429ac617d0801313eb9ae5d3d625aaff6ba1`
passed on both drivers: 739 passed, 0 failed, 4 annotated child tests ignored per
driver, across 29 target summaries. These integrated results precede the final
narrow production role-credit refusal correction described below.

Production catalog role allocation now preserves CatalogError::Pressure as
StorageError::Pressure and CreationError::Pressure rather than reporting a binding
refusal. Creation-grant refusal returns the original owned catalog receipt. Missing
role still refuses admission; production role minting and successful grant semantics
are unchanged.

`catalog::tests::coordinator_catalog_role_credit_pressure_preserves_receipt_and_retry`
uses an actual catalog receipt, exhausts native-pool role credit, checks both direct
role installation and creation-grant pressure, exact returned receipt binding,
role absence and namespace preservation, then refunds credit and retries. It shares
the existing full role-consumption/recovery scenario. The catalog fixture honors
`KASCADA_TEST_DRIVER` so this final focused qualification exercises both selected
backends rather than repeating Polling.

Final narrow-branch focused qualification: the new pressure case and existing role
case both pass on Polling and Native (2 per driver), logs
`/tmp/kas-78-production-pressure-{polling,native}.log`. Formatting, all-targets
cargo check and preflight Clippy pass again, exit 0:
`/tmp/kas-78-production-pressure-gates.json`. Complete integrated reruns were not
repeated after this narrow refusal/error-classification patch; the prior exact
integrated patch hash is recorded above, and current-head CI remains required.
