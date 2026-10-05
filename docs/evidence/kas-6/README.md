# KAS-6 integrated review evidence

Completed 2026-10-04 (Australia/Sydney). This is design integration and planning,
not completion of the Arcstream MVP or an implemented broker.

[Integrated entry gate](../../design/mvp-design-review.md) combines KAS-1–KAS-5;
[planning](../../planning.md) records 19 dependency-ordered slices across milestones
2–5. Seven concrete starting tickets were created with prerequisite relations:
KAS-7–KAS-11 execution foundation, KAS-12 storage/command codecs and independent
oracles, KAS-13 quiet baseline recovery/performance feasibility. Later slices remain
documented until ready. No deadline, hidden implementation or release promise.

## Independent review

| Evidence | Reviewer / final outcome |
| --- | --- |
| [Client-scope review](compatibility-review.md) | compat_review: source-derived lifecycle/epoch/admin/session choices and integrated scope rechecked; no blockers |
| [Storage/catalog integration](storage-integration-review.md) | fork_assessment: schema/codec/bootstrap/readiness dependencies and aggregate budget integration rechecked; no blockers |
| [Resource integration](resource-review.md) | iggy_adoption: global pools/counts/disk, accounting and scheduling rechecked; no blockers |

The integrated resolution table records the Fetch11/C4 split correction, concrete
provisioning route, idempotent-only companion wording, epoch API requirement and
budget/schema proof separation. F1 validates declared envelopes; L1/L2/L3 validate
actual registry/schema-derived sizes before activation. Review scope is contracts,
not execution of the required real-client or crash tests.

Source pins remain those in KAS-1/3/4/5 research; Kafka3.4.0 and Redpanda24.3.7
historical files were inspected without changing reference HEADs. The packaged
librdkafka2.12.1 source/hash used for LeaveGroup is recorded in client review.
The binding candidate was checked against the official
[rusqlite0.40.2 release](https://github.com/rusqlite/rusqlite/releases/tag/v0.40.2)
and [feature documentation](https://docs.rs/crate/rusqlite/0.40.2).
SQLite's actual bundled version/build/schema and runtime durability qualification
are a catalog activation gate, not inferred from the wrapper release.

## Validation and limits

[Integration audit](integration-audit.json) records document hashes, relative-link/
whitespace checks, budget arithmetic, tracker milestone/dependency verification,
three review signoffs and clean reference checkouts. No application/production
code, dependency lockfile or runtime fixture was changed by this planning work.
No irrelevant implementation tests were added for prose; required future tests
are explicit in each slice and tracker acceptance.

Existing blockers remain visible: KAS-2's full Arcstream restart failure/unstable
diagnostic, 135/s serial and 500ms p99 feasibility on a quiet durable comparison,
actual loaded RSS/cgroup pressure, real epoch/graceful-close/session/client verification,
real crash/fault acceptance and physical power-loss qualification. These block
corresponding supported/replacement claims, not early foundation work. No passing
plan, model or runtime probe substitutes for their proof.
