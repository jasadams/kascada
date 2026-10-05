# Independent architecture review — 2026-10-05

**Recommendation: refactor IO/resource lifecycles and reset ticket boundaries before expanding KAS-18. Preserve the native log and thread-per-core partition-owner model. Wholesale redesign is not justified.**

The criterion is an efficient, durable, practical Kafka replacement for small deployments and future distribution. Arcstream is not the architecture criterion. No tests, internet research, implementation or tracker mutations were performed. Earlier narrow clearances established local invariants, not aggregate architectural economy; this broader pass finds that economy inadequate.

Single-shard mutable ownership, stable identities, native compressed batches, distinct assigned/durable/committed frontiers, ordered writes, seals, synchronization before receipts and shared reducers are sound foundations. Durable intent, nonreuse, file/directory barriers and strict source validation are necessary. Cancellation cannot remove submitted IO; descriptors and roots must survive actual work. Keep these guarantees.

## Prioritized findings

### 1. High: KAS-18 structurally absorbs dependent KAS-19 recovery

`docs/design/l2-implementation-plan.md:193` requires exact Preparing recovery in KAS-18; `:210` assigns strict replay/handoff to dependent KAS-19. `docs/design/roll-reconciliation.md:17` requires full checkpoint/source qualification before resume; `:23` records no live failed-owner custody handoff, making fresh replay/import necessary.

This explains expansion from rolling into discovery, inspection, framing/semantic replay, workspace, checkpoint comparison, source reading, import and projection. Six inactive modules at `src/storage/mod.rs:22` remain prerequisites, not a recovered writer.

**Correction:** move exact resume acceptance verbatim into recovery composition, or retain KAS-18 as an umbrella with bounded child tickets. Do not waive its missing acceptance. Decide before further implementation: a recovery umbrella cannot be a single-session rolling ticket.

### 2. High: reference accounting governs architecture without a composable envelope

`src/shared.rs:18` charges an allocation item; `:42` charges another for every alias. Native has256 items (`src/config.rs:188`), shared across buffers, scopes, tasks, identities and completions. Small ownership changes can refuse unchanged physical IO.

Pressure drove alias surgery, parked sessions, six helper slots, native-reference loans and close consolidation. Compared chains cost92→76 items (`docs/design/metadata-publication-session.md:314`), later83→67 (`docs/evidence/kas-18/close-terminal/io-retirement.md:57`). Eight file-job slots per shard (`src/config.rs:222`) do not imply eight such chains fit. Backpressure is correct; useful concurrency is unexplained.

**Correction:** separate allocated bytes/backings, admitted jobs, cached files and alias representation. Charge alias bytes; reconsider counting every alias against scarce allocation/work items. Reserve one reviewed operation bundle before mutation and retain it through physical retirement. Do not simply raise quotas or optimize another alias. Measure representative concurrent partitions and startup/recovery before choosing policy.

### 3. High: history permanently consumes open-file and close-task capacity

Inventory rows own live FileHandle/PhysicalDisk pairs (`src/storage/segment_inventory.rs:32`, `:70`). Each FileCore reserves CachedFiles, FD/helper controls and a64KiB close-future envelope (`src/io.rs:1052`, `:1079`). Credit is not necessarily RSS, but affects admission.

Inventory permits512 segments; discovery/import permits645 objects. Defaults allow256 cached files/512 FDs (`src/config.rs:229`), so maximum simultaneous import cannot fit before roots/transients. Existing notes correctly avoid claiming that fit. Fundamentally, history growth consumes runtime controls before disk exhaustion; three-roll success does not prove usable lifetime.

**Correction:** separate durable identity/extent accounting from open descriptor pins. Retain metadata/disk charges, pin only active/in-flight files through one bounded descriptor-cache lifecycle, and preserve exact rooted reopen checks. First demonstrate bounded FDs independently of history with a small real test, rather than attempting645-open qualification.

### 4. High: physical custody is repeatedly repaired above the adapter

Publication (`src/io/publication/session.rs:79`), scanning (`src/io/inventory.rs:480`), import (`src/storage/reconciliation_custody.rs:76`) and reconciliation (`src/io/reconciliation.rs:190`) have distinct worker/custodian/control/waker/frame machinery. Open/Finish/Close repeat owned-body/unbox/catch/resume boundaries. Pin and hanging-receipt problems are real; repeating their solution is not tight.

The stopped reconciliation correction is **compile-passing, unqualified WIP**. It allocates six publication guards and discards five (`src/io/reconciliation.rs:200`), with an unused native-loan representation. Scanner preclaims up to82 helper slots/guards (`src/io/inventory.rs:933`). These prevent resets/post-intent admission but are not inherently necessary to bound a helper-owned job.

**Correction:** establish one IO-owned accepted-job custody contract: immutable inputs, descriptor/root/resource bundle, terminal result and actual retirement independent of public interest. Keep storage stages above it. Extract the minimum lifecycle from two real operations, avoiding a generic workflow framework. Evaluate one bounded scanner job versus82 owner-visible turns. Explicitly decide node fail-stop versus local panic recovery; do not silently replace orderly joins with abort.

### 5. Medium: experiment profiles encode product limits before footprint evidence

`src/config.rs:288` accepts only768MiB/1GiB, one/two shards, one helper per shard and one CPU worker, with48MiB runtime/256MiB cache planning reserves. These are qualification profiles, not measured minimum RSS. Production validation embeds them. There is no broker main/listener/catalog or restart-to-Serving path yet; `src/lib.rs:7` exposes foundations.

**Correction:** separate experiment profiles from eventual general configuration. After lifecycle correction, build a storage executable that prepares, appends, closes and reopens one partition. Measure first durable write, light-load footprint and useful concurrency under small-container limits with unchanged durability.

### 6. Medium: review process has no scope-growth stop rule

Snapshot counts:60,983 src Rust lines, including20,484 dedicated-test lines plus inline tests;55 design notes/6,707 lines;1,022 KAS-18 evidence files/14,108 rs/md/py lines. Counts do not prove tests are waste; they show one incomplete ticket's review footprint. Narrow clearances/matrices found genuine bugs while the aggregate handoff remained missing.

**Correction:** one living acceptance/decision map, compact source manifest and evidence index per capability. Preserve failures without repeatedly duplicating prerequisite packages. Focused tests during changes; relevant integrated/backend matrix at final boundary. Split when a second foundational subsystem becomes necessary, before multiple compactions.

## Session-sized reset

Record roll/trigger/crash-image evidence as qualified sub-capabilities; exact resume remains missing. Pause inactive activation and unqualified reconciliation pending the lifecycle decision.

1. **Resource policy:** reviewed bytes/allocation/job/cache semantics and concrete concurrency envelope; decision ticket only.
2. **Helper custody:** migrate one operation; held-helper/drop/panic/Closing tests establish pin lifetime, terminal receipts and actual joins. Second migration is another ticket.
3. **Descriptor lifetime:** one retained-file accounting/reopen seam, with history-independent FD bound.
4. **Fresh replay:** one nonserving close/reopen result using durable origin and exact current-state/source binding; corruption refusal, no writer grant.
5. **Preparing resume:** existing publication path handles absent/exact/conflicting successor and crash images without changing generation/checkpoint/frontier. Actor handoff is separate.

Each ticket names owned files, one observable result, prerequisites, failure outcomes, focused checks and done condition. Split before implementation if another foundational subsystem is required. Preserve original durability acceptance when rescoping.

## Coverage and snapshot

Read AGENTS, goals/architecture/MVP/planning and relevant log/roll/lifecycle designs; inspected configuration/sharing, actors/owners, metadata chain, close funding, publication/scanner/import/replay and reconciliation draft. No exhaustive network/codec/vendor/unsafe audit, performance or power-loss qualification.

Selected SHA256:

- `src/shared.rs`:42598a597a72e35f4865a05a85a1524d2bc57f46396772c8ac95e2c013bfb408
- `src/config.rs`:718967b90bda75eb46d61a30ba2cc8f682717c53853bfda5de6d1fdcaeb4a0c7
- `src/io.rs`:e0c8ec19e589acd597c96134dc357134bc50402757b83eb8595ae19d1c5712f5
- `src/io/reconciliation.rs` WIP:32e1c47a9c8ef1555fd41a20f3d37bed6a4016b9b8b46203ad5a9cfe968a0b5c
- `src/storage/segment_inventory.rs`:f9a7954b37af2dff01166837bbc77a2cee613e540ba2f56dfbc37dbec2edd3e4
- `src/io/publication/session.rs`:449ac23b23c89e296c74d96a41d432a1b85d0a450038594f9c2b81d4a0b44286
- `src/io/inventory.rs`:0ac5a58710923dac9c8e239a1d0caec7462db7bbcf7710dd1541fa7c83874a15

Targeted refactoring and scope reset are warranted. Continuing specialized prerequisites would repeat the cost pattern; removing crash-consistency guarantees or replacing the runtime wholesale would solve the wrong problem.
