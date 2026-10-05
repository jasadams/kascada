# Independent L2 planning review

Reviewed 2026-10-04 against `docs/design/l2-implementation-plan.md`, the
KAS-4 durability contract, KAS-5 authority/lifecycle contract, KAS-6 implementation
entry gate, and KAS-12 integration review. This is a planning review; no partition
engine, catalog or restart qualification is claimed.

## Decision

Accept the seven dependency-ordered tickets. Durable empty preparation precedes
append; source-bound validation and deterministic owner reducers precede writing;
checkpoint qualification precedes roll; shared phase reconciliation precedes the
integrated recovery/fault gate. Independent native/ProducerActivity and pending-roll
oracle extensions are explicit prerequisites rather than deferred evidence.

The reviewed changes close the initial generation/bootstrap dependency: a creation
grant refers to an exact **durably recorded** new-identity Preparing intent reserving
initial segment g1/checkpoint g2 before generation-named files exist. Volatile IDs or
configuration are insufficient. L3 qualifies the actual catalog transaction and
constructs these grants; isolated fixture authority remains labelled and is never
installed as a temporary production store. Existing Active storage cannot use this
creation exception. The stable root-lock inode outlives all accepted work and actual
joins, and the later empty-root check explicitly accommodates that held lock file.

Early preparation/publication/roll crash tests exercise shared canonical phase
reconcilers. L2.6 composes them into full bounded recovery; early tickets cannot claim
that full restart path or introduce a separate repair implementation. Reopen and
independent readback must verify the real published files/receipts at each early
publication gate; the integrated ledger/recovery test remains L2.7. In-process
receipt values or write completion alone are insufficient publication evidence.

## Boundaries retained

L2 remains nonserving until L3 identity/lifecycle/assigned-epoch barriers are
qualified. Test-seeded known producer state exercises reducers, not InitProducerId
or advertised Kafka idempotence. Empty internal roots may be prepared; populated
coordinator semantic replay/readiness remains C2. Checkpoints and pinned source
anchors are included; physical retention reclamation stays L5/C2 with bounded
capacity pressure until then.

The native source capability must retain the exact validated immutable buffer/range;
header/CRC agreement with a detached summary does not authorize arbitrary append.
Committed receipts require writes, matching seal, actual synchronization and ordered
state application. Lost interest retains accepted work; uncertain storage or
post-sync application fences availability rather than emitting success or undoing
committed bytes.

No remaining architectural blocker in this plan. Every implementation ticket still
requires review and its own measured resource/failure evidence. L2 completion is
neither Arcstream readiness nor proof of power-loss survival: catalog, wire protocol,
producer/group semantics, unchanged application acceptance and qualified physical
storage remain separate gates. The proposed new 3a L2 milestone and existing 3b
Kafka produce/fetch milestone preserve that distinction without moving milestones
4/5 or weakening their completion criteria.
