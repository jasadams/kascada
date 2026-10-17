# KAS-79: canonical coordinator recovery

Base: `ab4fc9585ddfcd62cb97ebe595ae2e4d32c529d4` (KAS-78).
Instructions: AGENTS.md, CLAUDE.md, .claude/team.md, .claude/build-test.md,
docs/backlog-fast.md, docs/CODING_STANDARDS.md, goals/architecture/MVP,
docs/planning.md and docs/evidence/l2/remaining-work-{plan,tracker}.json;
canonical backlog-fast skill and feature-implementation-engineer role.

## Outcome, invariants and owner

Recover the exact coordinator projection before recovered Serving handoff. The
canonical source reader retains real catalog/explicit fixture role authority;
it never infers a coordinator role from arbitrary record bytes. Every native
batch on a coordinator partition must qualify as a complete supported command,
using the existing bounded CPU validator and the same charged owner reducer as
live append. Ordinary user partitions remain ordinary native data.

The sole shard owns one recovery Owner. At most 32 qualified native source proofs are retained in fixed charged slots
until the canonical group seal validates. Only then are their transitions
reduced, admitted and published in source order using that seal. Incomplete
crash-tail proofs are discarded without entering the owner pending state.
Staging is allocated in an exact-size paid box only for coordinator replay, keeping
ordinary replay futures below their startup representation allowance. Arrays and futures are charged before use; reducer steps yield between bounded turns. Malformed,
unsupported, wrongly routed or impossible complete history refuses recovery;
no Serving capability escapes. A speculative incomplete tail is discarded under
the existing crash-tail rules. No additional journal or storage is introduced.

Coordinator checkpoints and replacement/retention anchors with omitted genesis
history are refused until KAS-63 supplies coordinator snapshots. Existing live
checkpoint refusal remains in force. Recovery must reject a non-genesis
checkpoint before opaque state can be accepted.

## Implementation ownership and prerequisites

Owned files: src/storage/source_replay.rs and a focused coordinator replay helper;
src/storage/recovery.rs; src/storage/append.rs recovered handoff;
src/cpu.rs adds a crate-private Stored coordinator qualification work variant; focused storage recovery,
append and process fault tests; this design and docs/evidence/kas-79/.
KAS-77 schemas/reducer and KAS-78 owner/typed append are merged prerequisites.
KAS-74 provides bounded history traversal beyond the recent 128 descriptors.
KAS-62 retains final integrated acceptance; KAS-63 snapshots stay downstream.

## Alternatives and distribution fit

Reject decoding into a parallel recovery map: it duplicates semantics and would
allow live/restart drift. Reject reconstructing from recent writer descriptors:
they are disposable caches and omit older source. Reject accepting checkpoint
anchors without coordinator snapshots: it silently loses generation floors and
operation/fence identities. Source-ordered authority, canonical seals and the same
owner reducer fit future distributed replay without adding transport/consensus.

## Acceptance and checks

Independent fixture/oracle bytes must match live and recovered offset values,
versions, generation floors, operation identities and fence coordinates. Test
complete malformed/unsupported/impossible histories, arbitrary user native data,
authority routing, omitted checkpoint history, more than 128 groups, incomplete
crash tails and actual child-process kill/restart. Run canonical fault scenarios
on Polling and Native, distinguishing injected errors, actual process kill and
physical power loss (not claimed). Record complete focused failure inventory
before repair. Required gates: fmt, locked all-target kascada check, project
Clippy, selected no-fail-fast coordinator/recovery/process tests with prepared
pinned Java inputs. Completion requires final independent review and concrete
check evidence; no Kafka API or integrated KAS-62 acceptance claim.

Stored qualification validates the exact existing Stored native proof, scope, owner
assignment and internal command size before entering the same CPU command validator.
Producer qualification and generic append keep their Producer-only validation.
The recovered owner is transferred linearly through NonservingReplay into Core.
Nonzero checkpoint C/L or non-genesis source generation/sequence/position refuse
coordinator replay before source opening; KAS-63 owns snapshot anchors.

## Resource correction from failure inventory

Both drivers exposed that inline32 proof staging inflated ordinary recovery root
futures beyond the fixed startup representation allowance. A paid exact-size
box keeps ordinary replay layout small without increasing that allowance.
Full32 staging also exposed per-partition operation pressure: the canonical reader
retains one accepted operation and each Stored proof retains another, requiring33
at the existing32 ceiling. The independently reviewed correction shares
one accepted canonical replay operation via paid immutable pins for read-only
Stored validation, retaining independent byte/job/proof reservations. Live ingress
continues to use unique per-request admissions. No quota increase or smaller test
will substitute for a recoverable legitimately committed32-frame group.

Independent bounded analysis approved sharing the accepted replay operation only
with a separate partition-first byte reservation for every retained proof. The
private replay variant now carries both the paid immutable operation pin and its
byte-only local admission (same conservative source/proof/scope/terminal formula).
Native pool item/byte funding remains independent. CPU Producer validation and
Producer proof checks reject replay provenance; live for_work remains unique.
The final pin, including an outstanding CPU proof, retains accepted work after the
reader disappears. Local byte pressure and clone failure roll back all admissions.

The completed postrepair inventory exposed12 ordinary raw-replay stack overflows
per driver. GDB measured the21,600-byte replay session embedded in caller futures,
with128,384-byte recovery poll/126,320-byte test poll and repeated generic root
frames; the148KiB source poll prologue hit the existing2MiB stack guard. Synchronized
recovery already used a paid pinned session box and passed. Raw replay_stable now
uses that same boundary: reserve exact work+pointer+lease before Box::pin, with
future-before-credit disposal. No stack allowance increase or fixture workaround.

The first full all-target inventory then exposed10 further stack-aborting sealed
qualification consumers per driver, all reaching the same canonical source poll
without replay_stable. GDB trace and complete independent inventory are preserved.
Replay scope initially widened from the exact baseline112-byte field layout to120
because its inline replay payload dominated the operation enum. Only the replay
payload is now boxed, paid before allocation, with the box declared before its
external layout lease. Live Unique admission remains allocation-free and its
original layout is asserted using the exact baseline field types. Per-proof local
and Native byte admission also includes that explicit replay backing layout;
Checkpoint credit independently funds its physical allocation. Coordinator staging
likewise retains its external layout credit until its state box deallocates.

The compact replay scope preserves the original 112-byte live scope layout, but the complete repeated inventory still showed ten retained/qualification stack refusals per driver. Fresh GDB evidence pins the common call chain to `SealedQualification -> SourceReplay::next_boundary -> run_group_inner`, bypassing the already paid boxed recovery session. The canonical reader boundary now reserves the exact child future plus pinned-box wrapper and lease before pinning it. This preserves borrowed sole-shard ownership and cancellation semantics while preventing every reader consumer from embedding the child frame. Increasing stacks and fixture-specific boxing were rejected. Independent bounded architecture review approved this boundary correction.
