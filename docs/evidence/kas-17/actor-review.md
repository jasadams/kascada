# KAS-17 independent checkpoint actor review

Read-only review, 2026-10-05. The reviewed actor snapshot is
`f85c0daec6cbc87a0e4b7251937dbdf9a0338904a5f4f91567e6c8869f929ae1`.
Integration and end-to-end evidence remain in progress; this is not milestone
completion or a recovery, Serving or Kafka durability claim.

## Ownership and scheduling

One fixed checkpoint maintenance slot moves through Draining, Capturing, CPU,
IO and Retiring. New Native requests are gated only during drain/capture; accepted
groups finish before both committed capture guards activate. Source copying is
bounded, gets one event per cooperative actor turn, and releases its guards
before immutable CPU/IO proceeds. Later append can advance current C without
changing the captured source prefix or restoring captured producer rows.

The fixed mailbox retains its generation and Processing slot if a checkpoint
interest is dropped. Dropping interest does not cancel accepted namespace work
or permit reuse of a live slot. No success reply is queued until all three actual
publication barriers complete and exact final owner installation succeeds.
Physical retirement remains in the maintenance slot after that durable success;
it has separate actual-close and namespace proofs and no new admission.

IO/CPU terminal receipts are polled beside append/read completion, Stop and the
collection timer. Capture has no idle timer; a pending checkpoint IO receipt
allows Native admission, oldest collection deadlines and ordinary actor progress.
Retirement probes only two retained close receipts. The actor's actual measured
inner/outer task funding includes its expanded checkpoint state.

Stop rejects unaccepted requests and aborts unmutated drain/capture. CPU preflight
under Closing cannot initiate ordinary new namespace work. An already accepted
metadata chain validates assignment while Closing and drains before retirement.
On Offline the actor fences first and consumes outstanding metadata IO before
Core drop. TerminalGuard reports orchestration panic instead of parking forever;
MailboxRetirement fences actor drop/panic, while the tracked metadata task retains
its own accepted root/source/FileCore pins until terminal. This is source review,
not checkpoint-specific panic injection evidence.

## Corrected preflight finding

The initial snapshot replied to all `preparation.begin` and
`plan_checkpoint_publication` errors without fencing. The owner corrected both
seams with the shared `checkpoint_preflight_refusal` classifier. Independent
re-review confirms explicit admission Pressure/Closed (including nested IO and
storage pressure) remain healthy, while source/structural/authority failures
return Offline. Checked operation/counter refusal happens earlier, before
capture, and does not claim mutation. This finding is cleared. The corrected
actor snapshot is `9c7f21a282dc11bce033aa38d801c256b5174cb4eadfc705a4842ebb98905b60`.

## Independent actual Closing evidence

`actual_closing_drains_burned_checkpoint_under_full_native_and_file_jobs` passed
independently on GNU polling and native. The fixture synchronizes after an actual
burn barrier outside the physical IO FIFO, fills all remaining Native bytes and
FileJobs, and then uses the real Foundation supervisor Closing handshake. It
asserts both `ctx.is_closing()` and ordinary validation refusal before releasing
the preaccepted chain. The ticket completes at generation3/state revision3/CP
revision2/C3 and exact source generation1/group2, while A/D/C stay3. A new request
is Closed. The harness verifies zero volatile resources after actual joins.

Closing fixture SHA256:
`41d04a6be95b2d67dda072d5de4a823421521aa7905280aea93c8bcbc544101d`.

## Independent actual checkpoint panic qualification

NEW `checkpoint/panic_tests.rs` executes two separate real Foundation runs:
`actual_checkpoint_actor_panic_fences_and_drains_burned_chain` and
`actual_checkpoint_metadata_task_panic_fences_and_retires_on_joins`. Both passed
GNU polling and native, including the final own Clippy-only hex decoder change.
The IO peer independently reviewed these fixtures without a blocker.

Each fixture first receives an actual C3 append receipt, requests checkpoint3,
and holds after an actual durable burn outside the physical FIFO. It explicitly
polls the checkpoint ticket Pending before either requesting actual actor panic
or releasing the gate to trigger actual tracked metadata-task panic. Both tickets
become Offline; no successful checkpoint is returned and C remains3. Releasing
the gate lets retained accepted work drain. The actual supervisor report must
contain local-task panic; every memory pool and resource count is zero after
actual joins. Host readback then equals the independent complete burn-state
literal (H3, state revision2, still checkpoint2); checkpoint3 is absent and old
checkpoint2 remains. This establishes panic fencing and joined resource lifetime,
not power-loss or restart recovery.

Frozen owned panic fixture SHA256:
`59a33d2a27bcfca8c2cb69d3dd22402c94d760a8b00a7363e3d6e6c1f5d65915`.
Actor snapshot during these runs:
`62be90b8f63cce4f5531ba80dd2adab8c397319722392e28afabb715fb853635`.
Strict `cargo clippy --lib --tests -- -D warnings` passed independently after
the owned hex-decoder and owner inline-enum/measured-frame cleanups. Inline
CheckpointWork remains funded inside the actual actor frame; the cleanup did
not add post-barrier boxing or admission.

## Independent end-to-end source review and rerun

The four peer end-to-end tests passed independently on GNU polling and native
with `KASCADA_CHECKPOINT_ORACLE=1`. They execute eight actual Foundation fixtures:
none/LZ4 five modular retry ranges; a sixth append while burn is held outside the
IO FIFO (current C18 while checkpoint3 captures C15); checkpoint4/C18; actual
final namespace-barrier hold; detached ticket continuation; complete Checkpoint
pool pressure with unchanged healthy state/generation; and three injected
DirectorySync EIO stages, all conservatively Offline without checkpoint success.
Independent host byte decoding, CRC, whole-file hash, full producer ranges,
source scalar/seal position and canonical state reference assertions follow
actual joins. The optional Python parser actually ran in these reruns.

The reviewed accounting correction waits a bounded 32 fixture turns for exact
physical retirement. After checkpoint3 it requires prior usage plus one actual
source-group growth plus exactly432 bytes/one retained CP object. After
checkpoint4 it requires exactly another432 bytes/one object, Temporary zero,
and Checkpoint class usage1428 (canonical state340, CP2 224, CP3/CP4 each432).
Replacement does not keep displaced state/burn objects charged after witnessed
actual closes. Uncertain injected errors instead assert each attempted physical
object remains charged. This clears the earlier success-accounting evidence gap.

Final reviewed actor snapshot:
`4f75e75f97c62f7efba29694ba7e49b921d612e71b54a64364f9f3d2ceb9d5b0`.
Final reviewed owner chain:
`3f07de4cf5809ab7f8f7a78ca1e2cc209d13efbd81c1b03c5e3b772a079b1972`.
Peer end-to-end fixture snapshot:
`9d00cb42d132e91380a00b1bc9296486b20bd31f466d66dcfedab2cbfdd7f635`.

No remaining source blocker was found in this actor/chain/fixture scope.
Injected DirectorySync EIO proves terminal handling after actual prior work,
not a filesystem-produced error or power loss. Process-crash qualification and
the complete constrained matrix remain separate required evidence; this review
cannot establish recovery activation or production metadata authority.

## Qualification harness review and freeze

Read-only review of `tools/qualify_append.py` clears its generalized
`--ticket kas16|kas17` naming/label boundary. The default remains kas16; create,
inspect, ownership discovery, removal and absence proof use the same unique
exact label and name. Cgroup limits, OOM checks, static artifact checks and
before/after source/artifact hashes remain enforced. An identified provenance
gap was corrected before freeze: the source manifest now recursively includes
all vendored Rust and Cargo sources, including the patched reusable timer
runtime, rather than only compio-driver. Historical KAS16 records are untouched.

Reviewed harness SHA256:
`8f3d41688c6eefa3d1dcdc904e5a08cfff12e175b130b46258680949b9fa6ff8`.
All actor/chain/test hashes immediately above remain unchanged at review freeze.
The reviewer has no remaining source edits or blockers in this scope; matrix
execution and crash qualification are still the coordinator's completion gate.
