# KAS-72: bounded Fetch control admission

The independent pinned Java read criterion passes: four sessions per backend,
two canonical owners, public offset lookups, seek/readback and fresh reconnects,
both read_uncommitted/read_committed. Polling and Native each pass the current
12-case Fetch matrix. This is **not combined KAS-22 qualification**: Metadata8
still prevents automatic OFL3; four explicit KNOWN_METADATA9_GATE lines/backend
record that evidence missing. KAS-71/KAS-22 retain the automatic epoch gate.
No commit, PR, CI, merge or completed milestone is claimed by this worker.

[Plan](plan.md), [design](../../design/kas-72-fetch-pressure.md),
[manifest](manifest.json) and inventories preserve commands, source/artifact
hashes, actual exits, failures and acceptance applicability. Logs normalize only trailing newline bytes for Git; the manifest records raw/stored hashes and exact reversible suffixes. Base is fetched
origin/main `0d6b820b76ba364ad0a2ba72a4d9497563c1e3af`.

## Concrete cause and correction

The original reviewed KAS-22 checkout remains immutable. Its Java source
SHA3024940c9f8acfe85a6ebf762945d6c561ad1ad214cb08c6fc525500974dfbca
is selectively reused with the independent read criterion and explicit missing
Metadata9 gate. Actual Java None/LZ4 Produce still verifies ACK offsets0–5 on
partition1; independent pinned native batches seed partition0. Exact keys,
values, nulls/empties, headers, timestamps, ordering and positions remain asserted.

Initial Polling completed three read sessions and failed listener availability;
Native passed all four in its first attempt. Repeated diagnosis reproduced actual
Fetch89 at offset6/partition1 on both backends. Slot diagnostics captured an
active control execution and a completed terminal still awaiting its original
caller. Correlation-scoped Fetch diagnostics identify `control_slot_busy` at
partition1/offset6 and partition0/offset6; no canonical read-reservation,
read-flight/source or source-retirement pressure was observed. See
[polling exact diagnosis](polling-exact-diagnosis.log) and
[diagnosis inventory](diagnosis-inventory.json).
The [test-only diagnostic patch](diagnostic.patch) applies to the recorded base;
`git apply --cached --check` passed against its unchanged index. It is evidence,
not a supported production path; all instrumentation was removed after diagnosis.

The per-owner control cell remains one admitted command/terminal. Previously,
a fresh consumer could collide with an earlier connection's final Fetch and
receive89; discovery collapsed identical contention into no leader. Callers now
park before owner admission in FIFO order, retaining their already-paid request
and connection-task custody. The Slot precharges a fixed waiter metadata table
for `limits.requests - 1`; no configured limit or admitted mailbox capacity
increases. Head removal and cell claim share one lock, preventing barging.
Cancellation removes only unadmitted interest; accepted abandoned work retains
its tombstone until actual owner completion. Physical storage, source, reply and
transport retirement paths remain unchanged. True table/sequence exhaustion and
canonical read errors still refuse explicitly; no error remapping, fake success,
retry timer, extra task, direct read path or partition sharing was introduced.

## Current acceptance map

| Criterion | Current evidence |
| --- | --- |
| Real Java four exact read sessions/backend | Final Fetch logs each contain four READ_SESSION_OK and both FETCH_OK markers; all operations/data assertions passed. Four missing Metadata9 gates are explicit; no automatic epoch success claimed. |
| Exact FIFO/resource/cancellation/Closing | Deterministic admission test checks unpolled cancellation, middle/head cancellation, latest waker/head-only wake, fresh-arrival no-barging, terminal retention until consume/Drop, abandoned completion, exact table exhaustion, ordering-ID overflow/refusal/reuse, close wake/refusal and Foundation joined memory/count zero. Separate test forces waiter preallocation followed by Arc refusal and verifies exact refund. Both backends passed. |
| Actual pressure/data/cold-owner progress | Eight real TCP connections each receive four independently checked1MiB Fetch replies while a same-owner Produce ACK and independent cold-owner Produce/read complete. Exact response length, errors0, HW1/4, assigned epoch0 and native bytes are checked. Final joined pools/counts are zero. Both backends passed. |
| Fetch errors/bytes/waits/sessions/HW/delays/slow/nonreading | Existing wire/session/full/incremental/eviction/reconnect oracle, captured HW excluding concurrent commit, later-batch storage56/pressure89 removing failed records and refunding sibling budget, delayed actual commit/read waits, slow/disconnected peers and large nonreading ordered replies all passed. Nonreading logs record real held requests and charged response bytes; actual Foundation join asserts zero. |
| Affected discovery/positions/readback/schema | Fresh current discovery5, positions4 (including pinned Java seek/explicit epoch/restart), protocol10 and actual readback/corruption3 per backend all passed. Explicit epoch traffic is not automatic client epoch qualification. |
| Unchanged resource/reply/routing/transport contracts | Reused prior KAS-22 resource20/replies10/routing10/transport11 per backend, with [278 exact input hashes](unchanged-contract-inputs.json) and preserved logs/provenance in reused-contracts. All production source outside bootstrap, vendor/build inputs and the four tests match byte-for-byte. These tests never invoke Broker/Slot; new admission is independently covered by current tests above. This is applicable unchanged-source evidence, not a new execution. |
| Static gates | `scripts/dev-build cargo fmt --all -- --check`, `scripts/dev-build cargo check --locked --all-targets -p kascada`, `scripts/preflight-clippy.sh -p kascada`: each exit0 on final source. |

Final commands use the three SHA-verified shared Java artifacts prepared by
`python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`, with
KASCADA_KAFKA_CLIENT_CLASSPATH and KASCADA_TEST_DRIVER=`polling`/`native`.
Current Java runtime and exact classpath/input/binary hashes are in the manifest.
The matrix was built and executed foreground through
`scripts/dev-build cargo test --locked -p kascada --lib fetch --no-fail-fast -- --nocapture`.
Affected independent regressions reused that verified current artifact directly;
[final regression inventory](final-regression-inventory.json) records exact argv.
Zero-test lib `routing`/`replies` filters are recorded but are **not passing contract
evidence**; the unchanged integration evidence above supplies those contracts.

## Complete failure inventory and repairs

Every independent selected scenario ran before production correction: initial
Fetch9 attempted/backend, readback3/backend, discovery5/positions4/protocol10
per backend. Polling's Java assertion aborted its combined Fetch target after
eight successes (Cargo101); Native9/9 passed. Repeated diagnostic Java attempts
collected all four sessions each, with Polling3/4 attempts and Native2/4 attempts
aborting on real Fetch89; successful attempts still exposed control contention.
Exact-site diagnostic reproduction Cargo101 ended at listener availability.
These failures remain preserved, with no production repair before initial inventory.

After the FIFO correction, a new1MiB burst fixture used the discovery-only64KiB
response reader and failed its envelope assertion on each backend. Its combined
Polling executable aborted; [first repair inventory](first-repair-inventory.json)
then ran every12 case independently/backend on the same revision:11 passed and
only that fixture failed. Real Java completed all four sessions/backend already.
The repair changed only the new fixture reader: assert exact83+native response
length before allocation, retaining the existing discovery envelope. No meaningful
wire/data/error assertion or broker behavior was weakened. The final matrices
subsequently passed12/12/backend.

Shared build queue disk-reserve failures also refused two intermediate formatting
attempts and two optional fresh integration-contract attempts while an external
build held its lock. The latter raw logs are
[polling contracts attempt](polling-final-contracts.log) and
[retry](polling-final-contracts-retry.log), each exit1 before Cargo. They are not
green or executed tests. The required affected gates completed through the shared
runner; no queue bypass or peer target/worktree cleanup occurred. Unchanged
contract applicability was verified before evidence reuse as described above.

## Limits

No implementation deferrals. Independent final architecture/failure review and
remote delivery are coordinator-owned and pending. The bounded architecture
analysis approved the FIFO boundary subject to the documented/tested conditions;
it does not replace final staged-diff review. KAS-71 Metadata9 and final KAS-22
combined qualification remain separately required. Full automatic Java/librdkafka
qualification stays with the approved downstream owners. No Arcstream, physical
power-loss, production deployment or performance claim is made. Genuine resource
refusal remains explicit; passing these ordinary Java sessions is not a claim of
universal client compatibility under every overload or unsupported API.
