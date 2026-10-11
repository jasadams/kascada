# KAS-43 — current live-writer qualification

On 2026-10-11, the unchanged live-roll scenarios passed on GNU polling and native
at fetched `origin/main` `dc62083fb296c98df19bf5368b7a4c8f001ff001`.
KAS-37, KAS-40 and KAS-41 are prerequisite implementation evidence; KAS-42 is
not a blocker. This validation changes no broker, oracle, fixture, quota or test
assertion. Independent final review and PR/current-head CI remain delivery gates.

[results.json](results.json) records all twelve actual commands, backend/oracle
flags, exits, counts and durations. Eight invocations use worktree `scripts/dev-build`
with `cargo test --locked -p kascada --lib --no-fail-fast`; the final four reuse the
verified current test executable, collecting every independent outcome before any
repair. All exit 0: **18 Rust entries per backend, 36 total, zero failures**.
Checkpoint's nine entries include one inert child entrypoint; this is not an extra
crash case. No ignored subprocess entrypoint was blanket-invoked. No repairs or
scope expansion were needed.

A native-trigger invocation was canceled before execution while waiting in the
shared build queue. [queue-note.json](queue-note.json) records only this worktree's
wrapper cancellation (SIGTERM; collection process exit 143), with its original
queue log. It is not a passing test invocation or a scenario failure; the required
trigger suite subsequently completed on the same verified artifact, exit 0.

[manifest.json](manifest.json) is the single current source and artifact index.
It hashes 516 executable/build/oracle and literal embedded-fixture inputs, the exact GNU test executable,
316 generated exports, and records toolchain and instruction paths. Source-map
SHA-256 is `399ed95c237c9d25ed083562fa3485b87812ba7aae78d2ade6aab1fd094b7022`;
executable SHA-256 is
`8615ea75d920d3bda23f950018351ca76d78f66fce050d77dc67ac2d24ea8930`.
For 152 byte-identical exports it references retained historical files instead of
copying them; the remaining 164 current exports stay here. A generated path records
this run's export name even when its bytes are retained at the indexed historical
path. Historical packages are prerequisite provenance, not current-source passes.
Tracked logs trim only trailing whitespace/blank EOF for diff hygiene; the manifest
records their hashes and preserved raw-log paths/hashes.

| Current acceptance | Existing scenario and independent evidence | Result per backend |
| --- | --- | --- |
| None/LZ4 repeated roll, readback, interleaved/final checkpoint | `real_roll_preserves_committed_source_and_checkpoint_across_three_segments`; actual headers, named state, four-source inventory and both checkpoint source chains, independently decoded by Python oracles using pinned Java batch expectations | 1 entry; both codecs, three successive rolls each |
| Checkpoint state, retry ranges, frontiers and completion barriers | `storage::append::checkpoint::` with both host-oracle flags enabled; modular sequence wrap, final namespace barrier keeps receipt pending, detached interest finishes, preflight preserves generation/state, uncertain I/O/panic/Closing fences/drains, real process-kill images | 9 entries |
| Size/age and dormancy | `storage::append::roll_trigger_tests::`; exact generated state/header/checkpoint hash; EpochStart-only and header-only successors remain dormant; closed-source pressure parks until external work resumes | 5 entries |
| No fabricated successful or unchanged attempted outcome | `actual_roll_each_attempted_stage_error_fences_without_committed_data_loss`; two codecs × intent/header/final × Write/FileSync/Rename/DirectorySync; Offline and subsequent mutation refusal, exact committed frontiers, independently decoded retained source/checkpoint and successor presence | 1 entry; 24 cases |
| Qualified transition images and observed receipt | `actual_sigkill_after_roll_intent_header_and_observed_final_receipt`; parent verifies SIGKILL after intent, durable successor header or observed final receipt; independent old/intent/final state, exact header, source and checkpoint relationship/hash checks | 1 entry; 6 actual process kills |
| Retained history exceeds descriptor allowance | `repeated_roll_closes_history_beyond_cached_pin_allowance_and_checkpoints_old_source`; 16 rolls with 12 cached-pin allowance, pressure/refund/close holds, old-source readback/checkpoint, exact physical Log accounting and independent complete source/inventory oracle | 1 entry |

Generation allocation is shared with checkpoint: multiroll final revision/Active/H
is 11/6/7, checkpoints 4 and 7 refer to sources 1 and 5 with C 3/9 and group sequence
2/4. The source-chain oracles verify exact Native payloads, per-segment ordinal/seal
chains, identities, producer state and checkpoint/frontier relationships. Roll keeps
committed frontiers unchanged; a header-only successor invents no committed seal.
Fault cases retain uncertainty even when a named image appears unchanged: all
attempted outcomes are Offline, never a reversible preflight refusal. Explicit
checkpoint final-directory-barrier holds prove no successful checkpoint receipt
before that barrier; roll crash gates distinguish prefinal images from an observed
successful final receipt. These assertions use the sole canonical actor/publication
path, not a second writer or recovery engine.

Both current history runs measure **cached peak 9**, **FD peak 11**, **task peak 43**
(equal to startup peak), and **40,896 retained Log bytes**. The cache allowance is
12 and FD bound is 14; independent disk summation agrees with the sole ledgers.
Final inventory has 17 rows/16 Sealed, Active generation 18, H 19 and revision 35;
checkpoint 19 retains source 17, C 48 and sequence 17. Logs retain the exact peaks.

The current policy charges immutable aliases by bytes with zero additional backing
items; independent operation/FD counts and backing items remain charged. Native
defaults remain 64 MiB/256 items. Current successful scenarios do not imply a
numeric Native high-water: the unchanged harness emits cache/FD/task/disk peaks,
not Native-byte/item peaks or physical RSS. The classified alias/publication ledger
in [runtime-io.md](../../design/runtime-io.md#kas-34-implement-byte-only-shared-aliases-2026-10-05)
and KAS-41's [scanner ledger](../../design/manifest-namespace-inspection.md) remain
source-specific prerequisite evidence, not whole-engine subtotals. Inspection of
those policies plus the emitted current resource peaks satisfies this bounded
live-writer requalification; numeric whole-engine Native/RSS and the two-partition
concurrency envelope remain **unverified KAS-20 integrated qualification**, not a
claim or newly deferred implementation task here.

Historical [current-integrated](../kas-18/current-integrated/README.md) and
[namespace-integrated](../kas-18/namespace-integrated/README.md) retain earlier
passes; [actual-roll](../kas-18/actual-roll/README.md), close-control and
close-terminal retain original admission failures and their provenance. This run
supersedes them only for the tested current live-writer surface. Earlier foundation
matrices were not repeated. Supplied authority and pinned Java-produced batch
fixtures do not prove new real-client broker compatibility.

Exact interrupted Preparing recovery, missing Active rejection, fresh-process
replay/import/Serving handoff remain KAS-19 and its approved children. Constrained
integrated storage remains KAS-20. SIGKILL retains kernel page cache and establishes
no physical power-loss guarantee. Kafka Serving, Arcstream replacement and broad
configuration flexibility remain outside this evidence. No implementation deferrals;
these existing downstream requirements remain explicit.

Final evidence-only edits require JSON/hash/link validation and staged diff checks,
not redundant broker builds. The actual current source compiled through the scenario
gate; formatting, all-target check and Clippy were not rerun for documentation edits.
