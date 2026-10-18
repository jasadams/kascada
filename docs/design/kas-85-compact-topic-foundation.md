# KAS-85 generic compact-only topic foundation

Decision-only; production compaction remains unsupported. User approval on
2026-10-18 covers [KAS-85](https://trakkt.app/issues/KAS-85), not the implementation
proposals below. Base: `58200a3a7e8b2c60fab48cf6b2123dca0dcbeccd` (fetched main,
merged capture PR50). [KAS-80](https://trakkt.app/issues/KAS-80) retains its full
client/workload/crash/resource acceptance; this design supplies no runtime proof.

## Outcome and verification boundary

Observable outcome: one reviewed ownership/failure design and dependency-ordered
scopes ready for a separate approval decision. Owned paths: this note,
[planning](../planning.md), [remaining-work ledger](../evidence/l2/remaining-work-plan.json)
and [evidence map](../evidence/kas-85/README.md). Prerequisites: merged
[capture contract](kas-80-transaction-contract.md), current catalog/native engine,
producer history and retained-object lifecycle. Unknown reference behavior must
remain an implementation gate; unsupported modes continue to refuse. Completion
requires independent final written architecture/failure approval, whitespace,
conflict-marker, local-link/source-fact and JSON/dependency checks. No build,
Cargo, runtime experiment, API advertisement or implementation ticket is needed
or authorized for this documentation change.

Instructions read: AGENTS.md, CLAUDE.md, implementation role, .claude/team.md,
.claude/build-test.md, docs/backlog-fast.md, CODING_STANDARDS, goals, architecture,
MVP, planning/current ledger and canonical backlog-fast skill/protocol. Current
user policy retires signing and historical elapsed-time limits.

## Source-grounded gap

All repository source observations below are at the base above, not capabilities
inferred from design documents. The [single evidence map](../evidence/kas-85/README.md)
pins the reference material and separates unmerged interfaces.

| Current source | Consequence for this decision |
| --- | --- |
| `src/catalog/mod.rs::TopicConfig`, catalog/sql.rs; `src/config.rs::parse_startup` | No cleanup-policy field. Fixed retention is unlimited; startup definitions and catalog creation are the existing provisioning boundary. A persisted policy/schema migration is required. |
| `src/protocol/mod.rs::APIS`, protocol codec/network dispatch | No qualified DescribeConfigs surface. Do not infer admin support from fixture rpk traffic. |
| `src/codec/native.rs::NativeValidator::new`, Records and broker assignment | Magic2 None/LZ4 only, dense `count=lastOffsetDelta+1`, positive record count, nontransactional attributes. Sparse/empty cleaned batches and transaction/control forms need deliberate validation; weakening Producer mode globally would be wrong. |
| `src/storage/append/readback.rs`, append/segment_scan.rs; codec/framing_scan.rs | Readback/replay use native summaries and contiguous canonical source/seal facts; an inter-segment hole can currently be Damage. Compaction needs a certified replacement representation, not a relaxed corruption check. |
| `src/storage/append/driver.rs`, storage/producer_owned.rs, append/history.rs | Sole partition actor owns admission/commit/history; five retry ranges outlive disposable recent descriptors. Cache-miss retry facts are reconstructed from original native sources. Deleting that source without replacing its proof breaks deduplication. |
| `src/storage/segment_inventory.rs`, retained_object.rs, io/publication.rs; storage/internal_reclaim.rs | Existing identity-bound custody, physical ledger, rooted publication and actual-close retirement are reusable. Current internal reclaim is private to checkpoint ownership; it is not a general user-log deletion grant. |

PR50's patched librdkafka2.3 client requires a preexisting topic with exactly one
partition and `cleanup.policy=compact` alone; DescribeConfigs1 requests null
config-name list and include_synonyms=true. Topic names, keys and values remain
opaque. Exactly one partition is this client's provisioning constraint; generic
compaction is per-partition and must also work on other topic layouts. Captured
CreateTopics6 belongs to fixture tooling, not an application requirement.

## Decision: authority, offsets and visibility

The existing catalog worker owns durable topic identity/configuration; the existing
partition shard owner owns cleaning selection, native rewrite, replacement and
retirement. No second writer, journal authority, SQLite event store, global lock
or independent cleaner actor owns partition state. Bounded CPU/I/O helper jobs
return immutable candidates to that owner. Candidate files confer no authority.
Stable topic UUID/partition, root, current owner epoch, nonreused generation,
source inventory revision and exact committed source seals bind every job.

Compaction changes physical representation, not logical append history. Never
renumber offsets, reset producer sequences, change L/C/HW/LSO as a side effect,
or acknowledge a Produce on a cleaner receipt. Ordinary appends continue through
the same durable native append boundary. Preserve every surviving record's key,
value (including null), headers, timestamp and absolute offset. Byte equality of
keys decides replacement; hashes only accelerate comparisons, never decide them.
Empty key differs from null key. Null-key Produce to a compact-only topic must
return the Kafka-qualified invalid-record error before append. No payload schema,
tenant, transaction-ID or marker-generation knowledge enters the cleaner.

At a captured stable horizon, retain the latest *committed* value/tombstone per
key, and any additional records needed for safety. An aborted or unresolved newer
record must never erase an earlier committed value. Initial selection excludes
the Active segment and every segment intersecting or above the captured LSO;
also excludes any source pinned by an unfinished transaction or marker obligation.
The eligibility proof comes from KAS-83/84's canonical transaction/partition
state, not a coordinator query guessed to mean a completed marker. Below LSO,
classify committed/aborted records using authentic control/abort evidence. Keep
control batches and their required visibility/replay evidence until a separately
qualified replacement makes their removal safe. Initial implementation can keep
all of those control records; it must not clean internal coordinator logs.

Sparse stored batches need a distinct validated mode: original base/last offsets,
producer epoch and sequence span survive filtering even when the first/last
record is removed. Retained deltas increase strictly within the original span;
record count describes survivors and can be zero where Kafka requires a retained
batch header for producer state. Recompute length/CRC and accurate timestamp
metadata; never derive original sequence span from surviving count. Producer
input retains its supported dense rules. Fetch seeks within holes return the
next surviving record/batch or a truthful end at the captured visibility bound;
ListOffsets earliest/latest/timestamp, epoch queries, waits/sessions and restart
use logical frontiers plus validated sparse records. Empty cleaned ranges need
explicit coverage evidence so an actual missing file is still Damage/Offline.

A null value is a tombstone, not an empty value. First remove older matching
values only after a durable replacement covers them. Retain the tombstone at
least delete.retention.ms from its recorded first-clean eligibility time, using
an assigned nondecreasing broker-time witness. Removing the tombstone also
requires durable proof that no older value survives anywhere in the retained
partition history and that the configured full-scan grace has elapsed. A partial
range without that proof keeps it. Slow consumers beyond the documented grace
can miss deletes, as in Kafka; no unbounded tombstone promise. Replay consumes
persisted time/proof, never samples a clock to reinterpret removal. Exact timer
and eligibility field registry belongs to proposal B below.

Five producer retry ranges and expiry/fencing semantics remain authoritative.
Before replacing a referenced original source, publish a versioned canonical
retry-proof record/checkpoint with the exact original offsets, sequence span and
all facts needed by duplicate admission/receipt reconstruction (including its
original group/seal/hash identity). Derive this from validated source bytes before
rewrite, never from rewritten data. Snapshot/replay and later expiry preserve the
same five-range behavior; a held old query pin delays deletion. No lifetime-sized
receipt map. Do not synthesize an original hash from a cleaned batch. If exact
retry proof cannot be transferred through the existing checkpoint/replay owner,
that source remains pinned and compact activation remains blocked.

KAS-81's unmerged authority plan supplies durable ID/PID/epoch/cycle/membership/
decision and partial marker receipts; KAS-83 owns authentic marker issuance and
KAS-84 owns recovered LSO/abort classification. This design does not change their
registry or require them to wait for compaction. A cleaner must preserve any
source coordinates still referenced by those receipts, or atomically transfer
their exact proof under a separately reviewed interface. Initial policy pins
such sources. Completed coordinator receipts cannot be silently rewritten to
refer to a new generation. No global simultaneous cross-partition visibility is
promised; future leadership may replicate the same deterministic replacement
identity/coverage decision, with stale-owner fencing. Local ownership is not
consensus and a local clean generation is not a leadership epoch.

## Finite cleaning and failure protocol

Choose streaming cross-extent comparison, deliberately trading throughput for a
small exact memory bound. This is a design, not runtime evidence. A fair durable
target cursor selects at most8 contiguous sealed sources/32MiB for replacement;
comparison is **not** limited to that target. Capture the complete bounded sealed
inventory through one stable horizon, including all later eligible extents. For
each target record, stream every later record **inside the target as well as all
newer eligible sealed sources** through that horizon with a strictly
increasing offset cursor. Drop a committed value only if a later committed record
with exactly equal key bytes exists; a later tombstone counts, aborted/unresolved
records do not. Otherwise retain it. Thus two mostly-live extents need never fit
one rewrite: a distant newer key still removes the old copy. Every removed value
has a surviving newer witness at the captured horizon; later appends cannot undo
that fact. Process target records in offset order and rewrite native batches with
the sparse rules above. No key map, sort runs, hash-only equality or lifetime
survivor vector is required.

Each comparison keeps only the paid target key/record cursor, one source scan and
one output batch. The paid immutable captured inventory view pins exact source identities/coverage,
not all descriptors; mismatched identity/seal/coverage rejects or fences the scan; open at most one comparison source at a time through the
retained lifecycle. The sole cleaning job excludes competing source retirement;
other required semantic pins still apply. A completed publication advances the
durable target cursor; wrap to the oldest eligible source after a sweep. New tail
sources cannot continually displace old targets. With stable eligibility and
available admitted resources, a finite sweep removes every superseded committed
value through its captured horizon, regardless of unique-key count or distance.
This is a convergence claim to prove before activation, not a throughput claim.
Repeated crashes need not make progress; after any finite crash sequence recovery
must resume or restart the recorded target safely and subsequently advance.

Tombstone removal additionally scans **all older authoritative coverage** for that
key, not just this target. Any surviving older value outside the replacement
keeps the tombstone. Earlier targets eventually remove those values because the
tombstone is their later witness; a later sweep may then remove the aged tombstone.
Crash recovery never advances a target/coverage cursor before its referencing root
is durable. Missing coverage or an unstable transaction keeps records, never guesses.

Key size is bounded by accepted native batch size. Charge key bytes and source/
output buffers before allocation. None is the initial proposed rewrite compression;
bounded LZ4 decode/re-encode is separate. If exact required clients need LZ4 on
the compact topic, activation waits for that scope. Gzip/Snappy/Zstd, magic0/1,
unknown control/transaction attributes and required format fields remain refused
unless qualified by their owner.

All numbers here are **proposed admission ceilings**, not measured defaults:
one cleaning job per partition, one dispatched CPU and one I/O stage per job;
64KiB or128 records per cooperative CPU turn, including resumable key comparisons;
8 target sources/32MiB, at most one output object per input plus the versioned
checkpoint, and4MiB job workspace plus two buffers bounded by configured maximum
expanded/native batch. Suffix/prefix scans can cover the entire configured retained
partition, one source at a time. Their finite total bytes/source/record ceilings
come from the actual shared disk and inventory admission limits, not the32MiB
target. Derive a checked worst-case total-work ceiling from target-record count ×
retained-source bytes, including decompression/comparison/CRC/replay passes and
key length; yield throughout rather than retrying a finished scan or hiding work
in one poll. The configured supported profile must fund that worst case; arithmetic
overflow or an incompatible profile refuses compact configuration before activation.
The total-work ceiling is a completion bound, **not** a periodic abort/restart
budget: a per-turn allowance resumes exact target/source/batch/record/key-byte
cursors on its next scheduled turn. No hard elapsed/job-work cutoff may repeatedly
throw away accepted progress and still qualify activation. After finite crashes,
recovery replays the durable target intent/cursor, validates the same source
coverage, discards only unreferenced candidate bytes and restarts that finite
recorded target if partial candidate recovery is not qualified.

Concretely, derive target-record bound T, captured retained native-frame bound F,
maximum expanded bytes E and maximum records R per admitted batch, and maximum
key bytes K from the accepted profile. A checked conservative comparison ceiling
includes T × (F × E + F × R × K), plus separately bounded source framing/seal,
output encoding and older-prefix tombstone scans. Rooted byte/object limits
bound F; the native/expanded/record limits bound E/R/K. Inventory capture reserves
at most that existing admitted object-count ceiling, with a metered fixed-view
construction and no new object per key. Record actual counters against these
bounds; exceeding an invariant fences, it does not restart a smaller window.
Quadratic work is intentional and must be measured, not disguised as efficient.
Encode/copy/Drop/retirement are also resumable and metered.

Base broker defaults set segment_bytes=16MiB (`src/config.rs`); fit must include
roll overshoot by the largest admitted group, framing and checkpoint expansion.
A nominal16MiB limit alone is no proof that a target fits32MiB. Validate the exact
worst-case segment bound and output reservation at startup; incompatible compact
profiles (including the64MiB catalog test fixture profile) refuse rather than
leaving an accepted topic permanently uncleanable. Production values remain an
activation decision after measurement; do not change other topic defaults.

Before starting, reserve candidate+replacement worst-case bytes (including format
expansion), object count/inodes, output inventory/checkpoint capacity, all close/
unlink/publication obligations and emergency reconciliation headroom, while old
physical bytes remain fully charged. Validate the calculated worst-case against
the actual configured segment/native limits; a profile that cannot fit refuses.
Global/shard budgets cap simultaneous jobs across partitions; no per-partition
allowance can multiply beyond those caps. Reuse one owner timer/cursor for dirty
age, tombstone grace and retry backoff; no per-key timers or hot-pressure loops.
Work yields to append/fetch, and pressure retries only on the funded periodic
wake. Stop drains accepted I/O/helpers/CPU and actual retirement before refund.
A stalled transaction, held read pin or full disk may halt cleaning and eventually
refuse writes; never delete unresolved data to regain capacity. Measure resource
peaks and hot/cold fairness before choosing production budgets.

Publication must extend the existing owner checkpoint/inventory protocol, not
copy old commit seals into a new file and pretend original replay still works:

1. Capture and pin exact sealed inputs and stable horizon. Qualify producer and
   transaction proof dependencies. Allocate burned output generations and a
   versioned replacement intent/coverage identity through the canonical owner
   metadata/checkpoint chain; catalog remains topic/config authority, not a
   parallel per-clean-job journal.
2. Create rooted unique output files; validate candidates, fresh framing
   and replacement coverage plus replay checkpoint against unchanged logical
   frontiers and exact retained producer/transaction state. No replacement may
   replay old mutations twice. Versioned recovery distinguishes cleaned data
   from authoritative mutation history and starts from its qualified checkpoint.
3. Install through a pre-funded **owner admission gate**, not restart-on-tail-write.
   Candidate scanning permits concurrent append; its fixed sealed horizon never
   moves. After candidate file sync, stop admitting new partition mutations
   (Produce and marker/expiry/roll/checkpoint mutations included), drain the
   already admitted finite work through its declared boundary, and capture the
   current tail plus producer/transaction state. Never wait for old query/read-pin
   retirement inside this gate; those pins retain displaced files after install. New requests remain subject to
   existing finite queues/timeouts/refusal; no growing gate waiter list. Fetch
   may continue on pinned roots. Construct the qualified checkpoint with the
   replacement prefix, unchanged intervening/tail sources and the current state,
   without replaying old producer mutations. The install protocol reserves this
   full checkpoint/inventory/terminal capacity before taking the gate. Meter its
   finite capture/encode/sync stages and retain source proof from the original
   horizon; ordinary tail appends do not invalidate that proof or restart scans.
   Publish synced output/checkpoint immutable names with no-replace rename and
   directory fsync, then durably replace partition state/inventory under the
   exact predecessor/owner check and directory fsync. Only this root makes output
   authoritative. Release the gate at terminal known install, known pre-install disposal or
   fencing; a fenced owner remains unavailable for new mutation. Stale ownership/source proof or unknown accepted I/O fences rather
   than force-installs. A blocked syscall may prolong gating under existing
   supervised timeout/unknown rules; no hard wall-clock latency is promised and
   credits remain held through actual completion. This bounds admitted work and
   prevents continuous successful appends from starving the install indefinitely.
4. Retire old sources only after durable exclusion and last read/replay/retry/
   transaction/IO pin, actual descriptor close, identity-bound unlink and directory
   fsync. Reuse/generalize the private canonical retirement boundary; never let
   arbitrary callers mint user-source removal grants. Refund physical credits
   only after confirmed removal, including candidate and orphan files.

Before root publication a crash recovers the old root; afterward it recovers the
new root, independently of whether old unlink completed. Interrupted intent and
unreferenced outputs are reconciled under exact recorded identities; filenames
alone cannot promote them or authorize cleanup. A crash at rename/fsync or any
unknown accepted syscall fences publication/owner until canonical recovery proves
which root committed. Missing referenced output, bad coverage/hash/seal, conflicting
intent, partial retry proof or mismatched owner remains Offline, never empty
success. Lost requester interest retains job/pins/charges until known completion
or tracked disposal. Pre-admission pressure/unsupported forms leave source state
unchanged; irreversible unknown outcomes are not ordinary retriable Pressure.

## Minimal provisioning and discovery

Recommend an explicit immutable compact-only startup definition through existing
catalog Preparing→Active/bootstrap barriers, with a versioned persisted policy
and finite cleaner/grace settings. Old catalog entries retain their actual prior
policy; migration must not relabel old data compact. No dynamic CreateTopics,
AlterConfigs, deletion/recreation, auto-creation or broad config whitelist work
is required by this capture. Nontransactional existing topic behavior is unchanged.

DescribeConfigs1 must genuinely implement topic resources, null/all and explicit
name selection, include_synonyms=true/false, read-only/source/sensitive flags and
bounded synonym lists for the supported immutable configuration. All-names means
all actually supported applicable entries, not a special response to one known
client. Return canonical effective values from the durable catalog revision;
unknown topic/resource/config forms and oversized arrays get qualified errors.
Synonyms must describe real sources/precedence, not fabricated broker defaults.
Metadata reports the actual topic UUID/layout/availability. The client can require
one partition without the broker making it a universal compact-topic restriction.

Only the final activation scope may accept cleanup.policy=compact or advertise
DescribeConfigs versions; implement/refuse each advertised intermediate version
truthfully. The narrow proposal is versions0–1 if both are qualified, otherwise
advertise only the actually implemented supported range permitted by clients.
Until sparse recovery, cross-extent convergence, continuous-append installation,
proof retention, discovery and required compression are qualified together, compact
definitions continue to refuse before mutation. Activation specifically requires
distant duplicates across multiple jobs with mostly unique keys, restart during
the sweep, tombstone aging/full-prefix coverage, exact default-segment fit and an
actual replacement while real producers continuously append. Require measured
cleaning-debt progress under the declared continuous-append workload: oldest
eligible target advances, distant duplicates disappear and reclaimed bytes/physical
charges agree with the oracle while append/fetch remain within their existing
resource/acceptance contracts. Merely proving a finite theoretical worst case,
or repeatedly aborting work at a cap, cannot pass this activation gate.
Mixed compact,delete and time/size user-log deletion remain outside this scope.

## Proposed implementation scopes — approval required, no tickets created

These are sequential bounded outcomes, not approved ticket IDs. Each scope owns
one design/evidence map under its eventual approved ID and must obtain independent
architecture/failure review and normal executable gates/current-head CI. Each
uses real Kafka clients for its observable forms, both native/polling I/O for
affected storage paths and a physical-log oracle independent of its implementation.
Session fit must be checked when approving; split a scope further before creation
if its exact registry/implementation would exceed one bounded outcome.

| Proposal / reason | Dependencies and exact proposed owned paths | Refusal and acceptance boundary |
| --- | --- | --- |
| A. Sparse native stored batches and reads: current dense validation cannot express cleaning | This decision; `src/codec/native.rs`, `src/storage/append/{readback,segment_scan}.rs`, `src/codec/framing_scan.rs`, `src/bootstrap/fetch.rs`, adjacent tests/fixtures | No writer/compact activation. Golden sparse/empty headers, sequence spans, malformed deltas/CRC, seek/timestamp/EOF/epoch gaps and both isolations with real Java/librdkafka reading controlled native fixtures. Real reopen and corruption refuse rather than invent empty success; max-record/expanded-byte/CPU-step pressure is tested. Transaction/control forms remain KAS-83/84-owned. |
| B. Canonical retry proof transfer and replacement checkpoint registry: source deletion otherwise loses authority | A and merged producer lifecycle; `src/codec/{state,envelope,storage_encode}.rs`, `src/storage/{producer_owned,replay_checkpoint,recovery}.rs`, `src/storage/append/{checkpoint,readback}.rs` and adjacent modules/tests | No user-log removal or compact activation. Freeze versioned replacement/coverage/time/retry-proof and durable fair target-cursor fields and old-reader refusal first. Real default idempotent Java retries before/after checkpoint/restart preserve exact five-range receipts after original-source substitution in qualified fixtures; expiry/fencing, corrupted proof, lost sync/receipt and held-pin quota/refund tested. Unknown state stays fenced. |
| C. Bounded cross-extent cleaning candidate: exact keys without a lifetime map | A/B plus KAS-83/84 for transactional classification; `src/storage/append.rs`, new `src/storage/append/clean.rs`, `src/cpu.rs` and a narrow CPU cleaning module, existing `src/io/{read_parts,publication}.rs`, `src/config.rs`, `src/resources.rs`, adjacent tests | Candidate only, no authoritative publication. Real-client generated binary/empty keys, null-key refusal, tombstone/empty value, hash collisions, regressing timestamps, mixed committed/aborted/unresolved epochs and over-workspace unique keys across >one job. Include distant duplicate keys in two mostly-live >16MiB extents that cannot jointly fit32MiB; suffix comparison must remove old copies. Independent offset/content oracle proves fair sweep convergence, restart target progress and tombstone full-prefix safety. Interrupted candidate/restart leaves original sources intact. Prove every memory/disk/source/comparison/CPU/I/O/task/timer bound and fairness; workspace/disk/incompatible-profile refusal drains; measure the quadratic envelope and verify worst-case segment fit. None only initially. |
| D. Crash-safe replacement and retirement through canonical owner: no current general removal grant | B/C and merged KAS-83/84; `src/storage/append/{checkpoint,clean}.rs`, `src/storage/{segment_inventory,retained_object,internal_reclaim,recovery}.rs`, `src/io/publication.rs`, adjacent lifecycle/metadata-chain tests | No catalog compact acceptance yet. Real-client read/retry continuity across authoritative replacement; SIGKILL each output/root/old-unlink boundary on the same volume, actual ENOSPC/short/delayed I/O, unknown rename/sync, corruption and stale-owner/revision rejection. Continuous real-client append must coexist with an actual root replacement: prove the funded owner gate drains finite admitted writes/markers, captures the latest state/tail, installs without revision-restart starvation and resumes admission. Kill during gate/drain/capture/install. Pins retain exact original disk charges until close/unlink+directory sync; reopen chooses one qualified root and resumes orphan retirement without duplicate replay. |
| E. LZ4 cleaned-batch rewrite, if required by exact compact-topic traces: existing LZ4 append support does not prove rewrite | A/C/D; `src/codec/native.rs`, the CPU cleaning module, `src/storage/append/clean.rs`, adjacent independent compressed fixtures/tests | No new compression families. Real Java/patched-librdkafka actual compact-topic compression capture, preservation oracle, sparse LZ4/empty cases and malformed/expanded-limit refusal; crash/reopen on replacements, compressed/expanded/workspace peaks and CPU limits. Required LZ4 remains a blocker until this passes; optional omission must be explicitly documented from trace, never forced client settings. |
| F. Immutable compact provisioning and truthful config discovery, activated together: no fake policy | A–D, E if required, and KAS-81–84; `src/catalog/{mod,sql,tests}.rs`, `src/config.rs`, `src/bootstrap/{mod,owner,network}.rs`, `src/protocol/{mod,codec}.rs`, new bounded DescribeConfigs codec, adjacent tests and startup/operator docs | Real pinned clients see actual arbitrary topic layout and canonical policy through DescribeConfigs1 null/all/synonyms and supported0 forms; unsupported policy/admin/compression/resources refuse before mutation. Catalog migration/Preparing/Active SIGKILL and lost reply recover exact identity/config, no false support. Validate array/name/synonym/catalog/inventory/disk quotas and many-topic pressure; activation remains blocked until >one-job/distant-key/high-unique convergence, sweep restart, tombstone grace/full-prefix safety, actual default-segment fit and continuous-append replacement all pass; cleaner actually removes superseded values and safely aged tombstones. Parent KAS-80 then performs unchanged full Java/Flink/STR-146 workload/crash/resource and KAS-28/KAS-30 evidence, not a new qualification-only ticket. |

Approval question for the existing KAS-85/KAS-80 discussion: approve A–F's exact
scopes/dependencies (including conditional E), or narrow the supported envelope?
Recommendation: approve in that order only after review resolves the risks below;
no proposed implementation scope has been created or implemented by KAS-85.
KAS-85 blocks parent final compact-marker acceptance, never KAS-81/82. A/B can
proceed independently of transaction children; C–F consume their merged qualified
interfaces. Existing KAS-65/66 allocations and all earlier accepted criteria stay.

## Risks and rejected alternatives

The32MiB/8-source target bounds rewrite output, not comparison reach. The chosen
cross-extent algorithm can reclaim distant duplicates but may have unacceptable
quadratic latency/I/O; measured finite work, fairness and production profile fit
are activation gates, not a reason to silently narrow key semantics. The owner
install gate deliberately trades a bounded admission pause for progress; delayed
I/O can extend that pause and must remain observable/refused/fenced accurately.
Immutable history proofs may keep tombstones or receipt sources pinned. Do not
claim sustained bounded disk use with unreclaimable live-key/transaction/pin load;
a bounded broker may refuse writes. If acceptable measured operation requires a
new acceleration/proof subsystem, record its exact proposal for approval before
changing this decision or expanding the implementation scopes. Exact Kafka errors, empty-batch handling, tombstone grace/source
fields, old-format migration and sparse replay registry require primary-source
and independent review at their owning implementation boundary. Process crashes
do not establish power-loss durability. These are explicit unverified foundations,
not deferred implemented acceptance or a waiver of parent requirements.

Rejected: report compact while retaining every value forever; special marker-topic
logic; payload journals/client overrides; global key maps; offset renumbering;
discard producer/control state with compacted records; copy old seals into a
parallel append engine; direct cleaner unlink; filename-derived authority;
publication-before-sync or refund-before-unlink; broad admin parity in this slice.
External sort/merge is rejected for this initial slice because it adds spill/run
lifecycle and disk obligations; it remains a possible separately approved speed
optimization. Streaming comparisons are slower but exact, finite and resumable
across the full captured inventory without another authoritative store.
