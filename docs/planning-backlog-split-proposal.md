# Recovery execution plan after backlog scope review

2026-10-05 near-term refinement; superseded in affected scope by the user-approved
2026-10-08 MVP audit, reconciled by KAS-42. The earlier 66-ticket proposal remains
withdrawn; KAS-52–66 are separately approved bounded children. Historical evidence
is retained; unapproved children must not be recreated automatically.

KAS-18 is agent-ready only for live-roll evidence reconciliation after KAS-43.
KAS-19 is now a bounded agent-ready recovery evidence-review worker after its seven
approved implementation children below. High-priority children may carry agent-ready
while blocked; only completed/cancelled prerequisites permit selection. Urgent simplification work KAS-33–KAS-43 retains precedence.

## Approved recovery tickets

| Ticket | Outcome | Acceptance | Prerequisites |
| --- | --- | --- | --- |
| [KAS-44](https://trakkt.app/issues/KAS-44) | Compose strict nonserving replay after close/reopen | Close/reopen a Stable real multi-segment root under the root lease and supplied authority; validate named state, required checkpoint and inventory, return one owned nonserving replay result through existing readers/reducers. Independent exact frontier/state/readback; refuse missing Active/source, identity/checkpoint damage, CRC-valid malformed or unsupported required structures and complete/interior corruption. Check ordinal/rolling-seal chains and older retained required bytes without restoring legitimately expired pre-checkpoint producer state; no empty fallback. | KAS-18, KAS-32 |
| [KAS-45](https://trakkt.app/issues/KAS-45) | Resynchronize a recovered Stable prefix | Fund and complete required source/state/checkpoint/name/ancestor barriers before recovered D/C qualification; include persisted-but-unobserved groups. Held/drop/panic/error cases must not release custody or grant success. | KAS-44, KAS-36, KAS-37 |
| [KAS-46](https://trakkt.app/issues/KAS-46) | Resume an intent with absent successor | Recover exact recorded Preparing generation/UUID/base/predecessor, reserve the full remaining plan, prepare header/name, then publish Active through the canonical session. Actual crash boundaries preserve high-water and intent; never recreate a missing inventory-Active file. | KAS-45 |
| [KAS-47](https://trakkt.app/issues/KAS-47) | Reconcile an existing Preparing successor | Matching header resumes the same operation after barriers; conflicting identity/header/content and unexpected nonempty successor refuse without adoption. Actual interrupted-image tests and independent inventory/frontier oracle. No filename-based authority. | KAS-46 |
| [KAS-48](https://trakkt.app/issues/KAS-48) | Synchronize eligible Active tail truncation | Only incomplete/unsealed Active tails under the declared crash model truncate to the last qualified seal, with sync before reuse. Sealed tails, complete invalid frames, required-seal damage and interior corruption stay Offline; repeat-restart/readback agrees. | KAS-45 |
| [KAS-49](https://trakkt.app/issues/KAS-49) | Account for nonauthoritative artifacts without adoption | Classify only after authoritative inventory validation; bound work/custody, preserve unknown outcomes and exact disk accounting across restart. Physical orphan movement is optional when safe nonadoption/accounting/restart hold. No orphan import or destructive cleanup; never delete required sources. | KAS-47, KAS-48, KAS-40, KAS-41 |
| [KAS-50](https://trakkt.app/issues/KAS-50) | Transfer recovered custody to the canonical actor | Consume one qualified owned recovery result into the existing actor; append/checkpoint/roll after reopen on the same writer, reject duplicated or wrong authority handoff. Compare first post-restart receipt and exact state/leases through actual drain. Remains below production Serving. | KAS-47, KAS-48, KAS-49 |

Owned files, exclusions and focused evidence requirements are recorded in each
Trakkt ticket. Existing private replay/custody/reducer primitives are composition
inputs, not recovered authority. All results remain below production Serving.
Retain native Kafka batches, canonical shard ownership, exact authority/identity,
full admission and actual physical retirement; no alternate append path,
fabricated success, weakened corruption checks or quota inflation.

Every child requires one observable outcome, relevant checks, independent final
architecture/failure review and signature, local gates, pushed PR, current-head
green CI and In Review handoff awaiting merge-sweeper, plus a compact entry in the
existing recovery evidence map. No local-only completion. If the work grows beyond its boundary or needs another
foundation, propose scope/dependencies/acceptance for user approval before
creating a new ticket or implementing expanded work.

All seven children explicitly block KAS-19. KAS-19 completion requires its independent recovery coverage verdict and catalog/
bootstrap handoff against the full contract; child status alone is insufficient.
Reuse child evidence: KAS-20 alone runs the integrated constrained storage matrix. KAS-19 still blocks KAS-20 and its downstream packages.

## Approved downstream execution and final evidence

KAS-52 composes the observed-receipt/restart runner after KAS-19; KAS-20 validates
integrated storage after KAS-19 and KAS-52, without implementing engine fixes.
KAS-53/54 implement catalog and canonical bootstrap before KAS-21 validation.
KAS-55–58 implement Kafka framing/discovery, durable Produce, committed reads/
epoch lookup and complete Fetch11 before KAS-22; KAS-23 qualifies wire ACK survival,
bounded readback and disk-pressure refusal. Its external Kafka ACK ledger is
composed by KAS-56; engine receipts do not substitute for client observations.

KAS-59–61 implement durable producer allocation, retry/sequence admission and
checkpoint/recovery/expiry before KAS-24 validation. KAS-62/63 implement coordinator
commands and bounded snapshots/internal replacement anchors before KAS-25.
KAS-64–66 implement assigned offsets, Join/Sync generations and liveness/managed
commits/offset expiry before KAS-26. KAS-27–31 are final interoperability, client,
pipeline, replay and failure/performance evidence tasks; KAS-13 remains the
independent reference restart/feasibility investigation. Exact dependencies and
owned surfaces are in [planning.md](planning.md) and the current machine-readable
[remaining-work plan](evidence/l2/remaining-work-plan.json).

KAS-51 records post-MVP exclusions: wider Kafka administration, supported topic
deletion/recreation, automatic user-log retention and broad configuration flexibility.
Stable UUIDs, truthful log-start, bounded disk refusal, producer activity/expiry and
coordinator offset-expiry/internal source lifecycle remain required. Index files and
physical orphan movement are optional only when bounded scans, safe nonadoption,
accounting and restart satisfy their contracts. KAS-42 is documentation only and
does not block KAS-43.

Agent-ready means a bounded execution task, including an evidence-review worker;
a pure tracking umbrella is not eligible. Validation tickets do not absorb fixes.
New foundations or scope expansions still require user approval before ticket
creation or implementation. Scope reconciliation performs no broker qualification
and does not weaken corruption/version refusal, exact intents, missing Active-file
refusal, unknown outcomes or conditional crash assumptions.
