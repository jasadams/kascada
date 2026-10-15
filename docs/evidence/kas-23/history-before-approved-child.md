# KAS-23 qualification: blocked

Eight current real-Java cases observe successful ACKs but cannot reopen the Kafka
broker after interrupted roll publication. **KAS-23 is incomplete.** No production
fix, acceptance waiver, PR, CI or milestone completion is claimed. Base is fetched
`ff6217bac232757666730bcba580f287789b7572`; [plan](plan.md) records instructions,
owned files, invariants and completion criteria.

| Required criterion | Current outcome |
| --- | --- |
| Observed Kafka ACKs through rolling/kill/restart | Corrected Polling run exit0: pinned Java3.4 None/LZ4, acks1/all, two owners,72 successful batches/216 records total, offsets0–107 per partition. Fresh8 rounds naturally cross production16MiB segments before actual SIGKILL; restart1 round continues offsets. Externally fsynced callback+Produce7 wire ledger agrees with independent retained source/native-seal readback: C108 and36 retained/observed batches per owner. Corrected Native workload remains unrun after the production blocker. |
| Truthful bounded offset/timestamp seek across retained segments | Polling actual Java full payload/header/timestamp/order readback and public beginning/end/offset/timestamp/past-max queries pass before kill, after kill before append, and after append, in both isolation modes (6 sessions). Finite API/poll deadlines and existing bounded Kafka paths; no indexing subsystem. |
| Lost reply/checkpoint/roll/recovery faults | Current GNU artifact12/16 pass **per backend** (24/32 total). Both codecs pass dropped wire replies, actual SIGKILL plus stopped short-tail mutation,3 checkpoint DirectorySync EIO stages and roll stage2. Unknown observations never become ACKs. Both codecs × roll stages0/1 × both drivers fail ordinary same-root recovery with `ordered append: Damage` (8 cases); required Kafka readback is unavailable. |
| Real isolated ENOSPC | **Unverified.** Six attempted cases refused before broker startup because Podman exec exposes a cgroup discovery path with traversal; private cgroup namespace did not fix the2 Polling retries. No broker WriteAt ENOSPC or post-ENOSPC qualification occurred. Owned4MiB tmpfs setup, one-CPU/768MiB readbacks and cleanup exits are retained; all owned containers were removed and final labelled-container inventory is empty. |
| Fairness/overload/resource bounds | Initial current protocol bootstrap includes two-owner progress, bounded Fetch waits/slow/disconnected peers and actual retirement. This host evidence is not a current constrained certificate. KAS-20 hash comparison:412 unchanged/43 changed inputs. Independent review requires existing42-case runner on all4 one-CPU Native/Polling ×768MiB/1GiB profiles plus affected Kafka load checks; **not run**, blocked by recovery defect. Historical engine evidence supports prerequisites only. |
| History/disk/lifecycle contract | Polling retains observed history across roll/kill/restart. Disk-pressure qualification remains incomplete; no infinite capacity claim. User deletion/retention.ms/retention.bytes remain unsupported. Producer/group expiry and internal snapshot/reclamation remain separate KAS-24/25/26 requirements. |

The [durability contract](../../design/log-durability.md) requires resuming the
exact Preparing successor (or durable burn/abort), while rejecting missing Active
data. Ordinary `AppendHandle::recover` always calls
`replay_and_resynchronize_stable`, which rejects pending/nonserving roll state.
Existing `resume_absent_successor`/`resume_existing_successor` helpers are not
selected by production startup. DirectorySync EIO at roll stages0/1 leaves that
recognized state; stage2 has an Active successor and reopens. Independent review
confirmed the production integration gap. Stored ACK bytes are not claimed lost;
unavailable Kafka readback fails acceptance.

Proposed prerequisite for approval: route canonical recover/bootstrap through existing
strict pending-roll resume selection. Preserve identity/operation/epoch authority,
inventory limits, stable synchronization and physical custody; reject foreign/
malformed intents and missing Active data. Dependencies: existing KAS-46/KAS-47 resume helpers, KAS-21/KAS-22
authority/bootstrap contracts, KAS-49 custody rules and this failure evidence. Acceptance: both drivers/codecs resume absent
and existing Preparing successors after stages0/1 interruptions, retain observed
Kafka ranges/content, reject damage truthfully and preserve bounded actual joins/
refunds. No framework or production fix belongs on this validation ticket. User
approval is required before creating or implementing corrective scope; no ticket
was created by this worker.

[Failure inventory](failure-inventory.json) preserves nonzero attempts. Initial32
fault cases reused one test boot operation and correctly failed catalog reopen;
fresh `/dev/urandom` boot operations reveal the8 current roll failures. Initial
rolling runs on both drivers hit observer256-request cap. The explicit readback
profile uses512 while preserving connection/native-capture caps;18 Python observer/
preparation tests pass, including multiple-batch binding and exact-cap refusal.
Next both-driver rolling runs passed all192-offset Java readback but exceeded the
independent oracle32MiB aggregate bound. Corrected Polling keeps8 fresh/1 restart
rounds and passes that unchanged bound. Earlier failures remain partial evidence.

Current fmt/check-all-targets/project-Clippy each pass0 in
[current inventory](current-command-inventory.json). Initial focused Cargo
`--locked --no-fail-fast` checks passed bootstrap41/readback3/positions7 per backend
(102 outcomes), preceding the new child. Current GNU lib no-run build passes0.
MUSL build refused1 before Cargo under shared disk guard; no bypass or peer cleanup.
Final broader/constrained test matrix, corrected Native rolling and CI remain unrun.

[Current inputs](current-inputs.json) bind Rust/client/oracle source and actual
GNU/broker artifact hashes; broker production branches remain unchanged by test-only
additions. [Initial fault inputs](initial-fault-inputs.json) bind earlier constant-boot
source/artifact. Exact commands, outputs and exits distinguish each harness edition.
Java is OpenJDK25.0.3 (17+ required); preparation/Rust check all3 shared pinned JAR
hashes. `/bin/true` is the unused required librdkafka argument under `--clients java`,
never executed or claimed as librdkafka evidence.

[Retained run capsules](runs/) preserve exact UTF-8 observation/exit/control bytes
as JSON text with member paths and hashes (encoding the text reconstructs each file).
[Raw inventory](raw-artifacts.json) preserves paths/bytes/SHA256 including bulky
journals retained in isolated `/tmp/kas23-*` roots; preserve roots and worktree.
[Log provenance](log-provenance.json) records recoverable original LF suffixes/hashes
for normalized project gate logs. [KAS-20 delta](kas-20-reuse-delta.json) records exact
reuse limits. SIGKILL leaves kernel cache alive; injected EIO and stopped-fixture
mutation are distinct. No physical power-loss, Arcstream, default idempotence,
coordinator, librdkafka or performance completion is claimed.
