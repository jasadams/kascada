# KAS-74 bounded retained segment history

Base: `f02f9a200011d3fc81f377af336f96eb633a9a19` (fetched origin/main).
Design/ownership/alternatives: [segment history](../design/kas-74-segment-history.md).
This is the authorized bounded-history prerequisite to KAS-61; neither KAS-61
producer expiry nor KAS-24 final integrated Java qualification is completed here.

## Acceptance map

| Contract | Actual evidence |
| --- | --- |
| No lifetime128 commit-group ceiling | Fixed128 chronological descriptor cache evicts oldest entries; canonical recovery validates source bytes without keeping lifetime descriptors. Process scenario commits245 distinct groups, each with an awaited real Produce reply. |
| Five exact retry receipts independent of global cache | Actor scenario saves five complete `CommittedAppend` values, adds160 other-producer commits, and compares every field before and after real canonical recovery, for uncompressed and LZ4 native batches. Process scenario repeats all five original wire offsets across checkpoint/roll/SIGKILL/restart. |
| Oldest retained Fetch and timestamp/offset semantics | Process scenario checks all native records, earliest/latest, timestamps regressing within batches and across segments, miss continuation, checkpoint before/after roll and a header-only successor. |
| No speculative publication | Cold scan captures committed source identity/end/C/sequence; actual sync gate proves pending append A483/C480 without ACK, then the earlier accepted scan retains C480 after later commit. |
| Damage and resource custody | Warm-index historical body/header identity corruption must return Damage and fence. File-job exhaustion must return Pressure without fencing; detached interest retains source custody until work retires. Closing scenario uses actual supervisor drain and asserts zero resource counts and joined threads. |
| Bounded working state | Fixed128 cache, one qualified scalar resume hint, one source pin, one bounded frame/native/workspace, cooperative64KiB/128-record turns and at most8 task reaps per turn. No lifetime descriptor list, second store or user-log removal. |

## Validation record

All commands run foreground to actual exit. Polling evidence is explicit; process
SIGKILL is a real process failure, not a physical device/power-loss qualification.
Final source checks and counts are recorded below after completion.

Initial unaffected matrices: append49 passed; recovery51 passed; positions4 passed;
Fetch11 passed. Position/Fetch included the pinned Kafka3.4 Java inputs.
Initial legacy producer retry scenarios: three passed. The first new process
scenario timed out due repeated prefix scans; the single validated scalar resume
hint replaced quadratic sequential lookup, without extending socket deadlines.

Initial scanner matrix exposed completed per-frame task handles accumulating
until terminal; bounded reaping was added, genuine admission pressure distinguished
from corruption, and all diagnostic tracing removed. Subsequent process245,
complete receipt recovery and warm-corruption scenarios passed. Closing and
concurrent-pressure tests were blocked by a shared fixture gate: two observers
subscribed to its single entered-waker slot. Independent diagnosis confirmed the
lost wakeup; only the outer observer now subscribes, and the inner work awaits
actual supervisor Stop. Deadlines and drain assertions were preserved.

Clippy initial final-source inventory found two `needless_range_loop` findings
in the new receipt test; production code had no findings in that run.

Final executable source diff (`git diff --cached -- src tools | sha256sum`):
`b91528b32f26bd4e4c420634d3efb2ceb984e3acd809d8d98f8441a83daaf885`.
Documentation is excluded from this source hash.

Completed commands:

- `python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`: exit0,
  checked-in SHA256 pins verified.
- `scripts/dev-build cargo fmt --all -- --check`: exit0.
- `scripts/dev-build cargo check --locked --all-targets -p kascada`: exit0.
- `scripts/preflight-clippy.sh -p kascada`: exit0 after two iterator fixes in
  the new receipt test; no expectations or deadline assertions weakened.
- `KASCADA_TEST_DRIVER=polling scripts/dev-build cargo test --locked -p kascada
  --no-fail-fast --lib segment_history -- --nocapture`: exit0, five passed,
  zero failed, one ignored explicit child entry. Parent process invokes the
  exact child itself. Log `/tmp/kas74-history-polling-fixed.log`.
- `KASCADA_TEST_DRIVER=polling KASCADA_KAFKA_CLIENT_CLASSPATH=<pinned classpath>
  scripts/dev-build cargo test --locked -p kascada --no-fail-fast --lib
  bootstrap::tests::produce_tests -- --nocapture`: exit0,34 passed, zero failed,
  one ignored exact child. Includes actual Java retry/reconnect/fencing tests.
  Log `/tmp/kas74-produce-final.log`.

The two iterator-only test repairs followed the focused matrix; the final
integrated qualification below includes those repairs and all required paths.
Pinned classpath:
`/tmp/kascada-java3.4/kafka-clients-3.4.0.jar:/tmp/kascada-java3.4/lz4-java-1.8.0.jar:/tmp/kascada-java3.4/slf4j-api-1.7.36.jar`.

## Limits

No native io_uring or physical power-loss qualification is claimed. SIGKILL uses
an actual broker subprocess; sync gating injects a hold around actual IO.
Producer expiry remains KAS-61. Replication, unrestricted inventory/producer
capacity, retention/deletion, transactions and KAS-24 integrated Java/Flink
qualification are outside this slice. Existing canonical bounded capacities
still produce honest pressure; removing lifetime history admission does not
promise unbounded storage or resource admission. No new deferral ticket created.

## Final integrated qualification

`KASCADA_TEST_DRIVER=polling KASCADA_KAFKA_CLIENT_CLASSPATH=<pinned classpath>
scripts/dev-build cargo test --locked --no-fail-fast --all-targets
-- --test-threads=1`: exit0,29 target summaries,707 passed, zero failed,
three explicit subprocess entries ignored. Library515 passed; canonical parent
harnesses explicitly execute their child entries, including the new SIGKILL
history scenario. Log `/tmp/kas74-all-targets-final.log`.
The final executable source hash above includes every executable edit in this run.
No required local build/test command remains in flight.

`git diff --cached --check`: exit0. Implementation/evidence staged for coordinator
inspection and fresh independent final review; no commit, push or PR by this worker.
