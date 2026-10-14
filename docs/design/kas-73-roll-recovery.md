# KAS-73: canonical pending-roll recovery

Approved outcome: ordinary production startup resumes the exact absent or
materialized Preparing successor and qualifies stable readback/current epoch
before Serving. Base `ff6217bac232757666730bcba580f287789b7572`.

The owner is the existing shard-local PartitionOwner/AppendHandle recovery path.
The catalog supplies creation origin, lifecycle/assignment and the current epoch;
qualified State/inventory/checkpoint and complete sealed-source replay establish
roll intent/generation/predecessor authority. A filename is only a rooted presence
probe after that authority qualifies. Missing Active data, malformed/foreign intent,
wrong bytes/identity or authority always refuse; no guessed generation or epoch.

Use one adaptive mode of the existing recovery reader, leaving strict ordinary and
explicit resume modes intact for controls. After complete qualified pending replay,
select existing canonical absent/existing resume publication. Consume its owned
published state/successor pairs into the same reconciliation custody, preserving
nonce, sealed keys/proofs, artifact accounting and retirement. Refresh state/file
metadata and inspect the new active snapshot; continue the same SourceReplay lineage
through the header-only successor, preserving retained writer history. Mint only
StableRecovery; existing actor epoch-barrier readiness still gates exposure.

Keep mutation/failure fencing through publication and promotion. Cancellation,
pressure, wrong named metadata or postpublication failure retains physical pairs
and yields no usable result; fresh startup sees the durable state. No re-import or
refund without actual namespace/close witnesses. Fixed inventory/frame/CPU/I/O
admission and bounded local tasks remain; actual Closing/joins refund volatile
custody. Local shard ownership remains distinct from future distributed leadership;
a later replicated authority can supply the same qualified epoch/intent inputs.

Rejected: retry every generic Damage/Refused through a repair helper (would weaken
ordinary damage rejection); derive authority from files (fabrication); drop resumed
custody and replay/import again (double-account/lost physical custody); invent active
facts or skip sealed replay (false read/commit capability); duplicate writer or new
recovery framework (unnecessary alternate authority).

Owned production files: src/storage/append/driver.rs, src/storage/recovery.rs,
src/storage/recovery/roll_resume.rs, src/storage/reconciliation_custody.rs and
src/storage/source_replay.rs. Owned tests: narrow existing recovery/resume tests,
bootstrap test-only roll fixtures/child and real Java observer/readback helpers.
One docs/evidence/kas-73 map records current acceptance, baseline failures and
source/artifact provenance. Old KAS-23 tree/index/raw evidence stays untouched.

Finite checks: before repair inventory the8 known actual Java early-roll failures
(None/LZ4 × Native/Polling × stages0/1). Then project fmt/check-all-targets/Clippy,
focused recovery/roll/bootstrap matrices with --locked --no-fail-fast on both
backends,8 actual Java cases requiring exact pre-fault ACK readback/current epoch
and continued append, plus existing malformed/foreign/missing Active, interruption,
publication/pressure/cancellation and actual custody/join controls. No blanket
ignored-child execution. Parent full rolling/ENOSPC/constrained matrix remains
KAS-23. Completion needs all selected exits0 and final independent review; blocked
checks never green. No broadened infrastructure, client setting workaround,
physical power-loss or parent completion claim.
