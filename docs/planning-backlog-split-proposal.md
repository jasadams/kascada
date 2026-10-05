# Recovery execution plan after backlog scope review

2026-10-05. The user selected near-term refinement instead of the earlier
66-ticket proposal. That proposal is superseded; its uncreated future children
are not approved work and must not be recreated automatically.

KAS-18 is agent-ready only for live-roll evidence reconciliation after KAS-43.
KAS-19 remains a non-agent-ready acceptance umbrella. Its seven approved recovery
children below are created, High priority and agent-ready once their prerequisites
are Done. Urgent simplification work KAS-33–KAS-43 retains precedence.

## Approved recovery tickets

| Ticket | Outcome | Acceptance | Prerequisites |
| --- | --- | --- | --- |
| [KAS-44](https://trakkt.app/issues/KAS-44) | Compose strict nonserving replay after close/reopen | Close/reopen a Stable real multi-segment root under the root lease and supplied authority; validate named state, required checkpoint and inventory, return one owned nonserving replay result through existing readers/reducers. Independent exact frontier/state/readback; refuse missing Active/source, identity/checkpoint damage, CRC-valid malformed or unsupported required structures and complete/interior corruption. Check ordinal/rolling-seal chains and older retained required bytes without restoring legitimately expired pre-checkpoint producer state; no empty fallback. | KAS-18, KAS-32 |
| [KAS-45](https://trakkt.app/issues/KAS-45) | Resynchronize a recovered Stable prefix | Fund and complete required source/state/checkpoint/name/ancestor barriers before recovered D/C qualification; include persisted-but-unobserved groups. Held/drop/panic/error cases must not release custody or grant success. | KAS-44, KAS-36, KAS-37 |
| [KAS-46](https://trakkt.app/issues/KAS-46) | Resume an intent with absent successor | Recover exact recorded Preparing generation/UUID/base/predecessor, reserve the full remaining plan, prepare header/name, then publish Active through the canonical session. Actual crash boundaries preserve high-water and intent; never recreate a missing inventory-Active file. | KAS-45 |
| [KAS-47](https://trakkt.app/issues/KAS-47) | Reconcile an existing Preparing successor | Matching header resumes the same operation after barriers; conflicting identity/header/content and unexpected nonempty successor refuse without adoption. Actual interrupted-image tests and independent inventory/frontier oracle. No filename-based authority. | KAS-46 |
| [KAS-48](https://trakkt.app/issues/KAS-48) | Synchronize eligible Active tail truncation | Only incomplete/unsealed Active tails under the declared crash model truncate to the last qualified seal, with sync before reuse. Sealed tails, complete invalid frames, required-seal damage and interior corruption stay Offline; repeat-restart/readback agrees. | KAS-45 |
| [KAS-49](https://trakkt.app/issues/KAS-49) | Quarantine bounded orphan artifacts | Classify only after authoritative inventory validation; bound work/custody and preserve unknown outcomes. No orphan import or destructive cleanup; deletion requires a separately reviewed authority predicate. Never delete required sources; pressure, foreign identity and interrupted cleanup tests retain exact disk accounting. | KAS-47, KAS-48, KAS-40, KAS-41 |
| [KAS-50](https://trakkt.app/issues/KAS-50) | Transfer recovered custody to the canonical actor | Consume one qualified owned recovery result into the existing actor; append/checkpoint/roll after reopen on the same writer, reject duplicated or wrong authority handoff. Compare first post-restart receipt and exact state/leases through actual drain. Remains below production Serving. | KAS-47, KAS-48, KAS-49 |

Owned files, exclusions and focused evidence requirements are recorded in each
Trakkt ticket. Existing private replay/custody/reducer primitives are composition
inputs, not recovered authority. All results remain below production Serving.
Retain native Kafka batches, canonical shard ownership, exact authority/identity,
full admission and actual physical retirement; no alternate append path,
fabricated success, weakened corruption checks or quota inflation.

Every child requires one observable outcome, relevant checks, independent final
architecture/failure review, a local commit and a compact entry in the existing
recovery evidence map. If the work grows beyond its boundary or needs another
foundation, propose scope/dependencies/acceptance for user approval before
creating a new ticket or implementing expanded work.

All seven children explicitly block KAS-19. Parent completion additionally
requires a reviewed coverage check against its original acceptance; child status
alone is insufficient. KAS-19 still blocks KAS-20 and its downstream packages.

## Keep the rest coarse until it approaches implementation

- KAS-20 keeps its complete fault/resource/receipt qualification and L3 handoff
  requirements as an acceptance gate. After recovery exists, inspect the actual
  runner and propose only the necessary execution split for approval.
- KAS-13 and KAS-21–KAS-31 retain their existing requirements and dependencies.
  They are work packages, not agent-ready implementation tickets. Refine each
  near implementation using the real code and available evidence.
- Do not create future catalog, protocol, coordinator or pipeline tickets from
  the withdrawn detailed proposal. They still belong to L2; no scope is waived.
- Agent-ready means an understood, bounded execution task. A blocked ticket can
  have that label; an acceptance umbrella cannot.

Scope review preserved malformed/required-version rejection, older retained-byte
validation, exact intent and missing Active-file refusal, unknown outcomes and
conditional crash assumptions. Planning performed no new broker implementation
or recovery qualification.
