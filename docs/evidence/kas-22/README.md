# KAS-22 current combined qualification

The retained pinned Java produce/fetch qualification passes on Polling and Native
at fetched base `6b8bf61f7356020471e08cd97635d9a4ac95bb67`, including merged
KAS-71 Metadata9 and KAS-72 bounded control admission. No production source changed.
[Plan](plan.md), [current inventory](inventory.json), [manifest](manifest.json) and
[560 input hashes](current-inputs.json) record scope, exact commands, actual exits,
source/build inputs, executed artifact provenance and the SHA-verified Java classpath.
Independent final review and coordinator PR/current-head CI remain delivery gates.

## Current acceptance map

| Retained criterion | Current combined evidence and outcome, each backend |
| --- | --- |
| Supported discovery/schemas/errors, listener addresses and two owners | Bootstrap41 and protocol11 pass. Independent literal registry tests cover ApiVersions0–3, Metadata8/9, Produce7, Fetch11, ListOffsets4 and OFL3; no unsupported coordinator/admin/idempotence API advertised. Metadata8 discovery and Metadata9 literal/generated-codec scenarios check two listener addresses, truthful authority/error fields, tags/truncation/limits and restart epochs. Production discovery/startup uses real owner readiness. |
| Native None/LZ4 preservation and actual pinned Java producer/readback | Wire Produce/Fetch independently decode replies and compare native compressed record payload bytes across allowed broker header changes. Actual Java3.4 non-idempotent None/LZ4 produces six successful ACKs at partition1 offsets0–5; independent Java-generated native batches seed partition0 on another canonical owner. All four consumer sessions check exact offsets/order, keys/values/nulls/empties, duplicate/null/empty/binary/absent headers, unsorted timestamps and leader epoch presence. Both FETCH_OK markers pass. No Arcstream settings changed. |
| Write/sync/namespace delays, ACK modes/order and lost requester outcomes | Actual canonical I/O under explicit test holds passes: all acks0/1/-1 wait declared sync completion, real directory-sync roll barrier withholds the next ACK, delayed validation preserves same-partition connection ordering, timeout/lost-reply/restart preserves admitted append and exact credits. These are injected delays around actual I/O, not physical power-loss evidence. |
| Fetch schema/errors/sessions/limits/waits/HW/LSO and bounded lifetime | All12 Fetch/control cases pass: full/incremental sessions, reset/close/eviction/reconnect, literal codec/epochs/errors, captured HW excludes later concurrent commit, oversized-first-batch and sibling budget refunds, later-batch storage56/pressure89 discards records, delayed commit/read waits, disconnected/slow/nonreading peers and exact joined retirement. FIFO admission/cancellation/exhaustion/Closing and preallocation refund remain bounded. Eight real connections each receive four independently checked1MiB replies while same-owner data and cold-owner work progress. Resource20/replies10/routing10/transport11 pass afresh, not reused historical evidence. |
| Public offset lookup/seek/reconnect and automatic epoch validation | Combined Fetch.java completes4 read sessions/backend, two isolation modes × two fresh connections. Each session clears only observer evidence immediately before public epoch-bearing seek; original automatic OFL3 sends must have correlated complete successful partition responses, error0/epoch0/end6 for both owners. There are4 successful combined epoch sessions and8 partition results/backend. No session can borrow retries/results from another; explicit generated-codec OFL traffic never substitutes. |
| Restart/epoch authority and read_committed nontransactional behavior | Combined Fetch.java passes both read_uncommitted and read_committed exact payload reads. Current pinned position/native readback/restart scenarios pass. The current KAS-71 position-only automatic epoch scenario separately passes8 fresh sessions and16 correlated partition results/backend across same-root restart, requiring authoritative current metadata epochs0 then1; it asserts zero Fetch sends, so is epoch/restart evidence, not extra payload-read evidence. Native batch readback/corruption3/backend pass. For supported nontransactional logs LSO=HW, aborted metadata empty; no transaction support claimed. |

Current automatic client observation delegates every KafkaClient call to the
original NetworkClient. It neither constructs a second request nor replaces a
response or consumer state. The restored KAS-22 gate fails the complete fixture
if any session lacks automatic success. Immediately before explicit public seek,
it requires initial epoch requests finished and clears observer successful
partitions/send counts. Initial offset validation cannot satisfy that seek.
Per-session request correlations, duplicate/missing/unexpected partitions, errors,
epoch and end offset are checked before that session contributes success.

## Commands, provenance and complete failure inventory

The selected static gates each pass0: `scripts/dev-build cargo fmt --all -- --check`,
`scripts/dev-build cargo check --locked --all-targets -p kascada`, and
`scripts/preflight-clippy.sh -p kascada`. Current matrices each pass0 with Cargo
`--locked --no-fail-fast -p kascada`: bootstrap41, protocol11, readback3 and
contracts51 (replies10/resource20/routing10/transport11) on **each** backend.
There are106 passing outcomes/backend. The two bootstrap child entrypoints
`bootstrap_process_child` and `native_restart_process_child` are no-ops in the
parent invocation and are not standalone crash/restart evidence; their parent
process-kill tests provide the actual lifecycle evidence. All selected scenarios
ran before any executable repair; no executable failure or repair was needed.

All builds/tests ran foreground and were observed through actual exit. After
initial infrastructure refusal, one finite outer reservation
`scripts/dev-build python3 docs/evidence/kas-22/qualify.py` admitted job
`a2bdd2ffb37c`, exit0. The inner worktree commands nested under that reservation,
retaining the normal disk guard. Isolated worktree target and broker roots were
used; peer checkouts/targets/processes were untouched. The manifest records the
current library test binary and each contract executable with SHA256, plus a
built broker binary distinguished from executed tests.

Java runtime was OpenJDK25.0.3 (repository requirement17+). The shared preparation
helper and Rust harness checked all three `tools/produce/java-artifacts.sha256`
pins before broker startup. The manifest records exact classpath/JAR hashes,
current Fetch.java hash, source base,560 source/build/test input hashes, outer job
record, actual exits and raw/stored log hashes. Current stored logs normalize only
the trailing LF suffix to one LF; the exact original suffix is recorded in hex,
so original bytes/hashes are recoverable. Inventory `log_sha256` fields identify
raw execution logs before normalization. Historical logs remain byte-identical.

[Initial inventory](initial-inventory.json) retains all11 initial commands,
each exit1 **before** Cargo/fmt/Clippy launched: available149.327GiB was below
the shared guard150GiB reserve while another build held the gate. No current
artifact existed and no current test ran in those attempts. The original logs
remain with `initial-` prefixes. After read-only waiting, the holder changed and
free space rose above reserve; the single outer reservation then completed all
selected checks. These failures are infrastructure evidence, never passing gates.
No disk guard bypass, capacity/reserve change or manual peer cleanup occurred.

## Historical recovery and remaining scope

The prior reviewed failed qualification remains separately in
[history-20261014](history-20261014/README.md), clearly predating merged71/72.
Its38 source/log files were copied byte-for-byte from the released original dirty
checkout, which remains untouched; generated ignored pycache was excluded.
Archived inventory/manifest paths retain their original execution context;
[history provenance](history-provenance.json) maps original paths to copies and
SHA256. Archived `qualify.py` is historical source, not the current runner.
Its Metadata8/Fetch89 failures are preserved, not counted as current failures or
successes. The reviewed fixture source was selectively recovered into current
main, restoring its required gate and tightening explicit-seek observation.

No implementation deferrals, acceptance waivers or production gaps were observed
in the selected current matrix. Automatic librdkafka qualification remains intact
on KAS-27/28; unchanged default Java idempotence remains KAS-24; complete actual
ACK/readback/failure qualification remains KAS-23. These existing allocations do
not remove KAS-22 criteria. No physical power-loss, Arcstream pipeline, performance,
transaction/coordinator/idempotence/general Kafka completion, commit/PR or hosted
CI success is claimed by these local results.
