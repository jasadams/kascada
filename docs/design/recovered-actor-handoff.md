# KAS-50: qualified recovery into the canonical actor

Base: effa6d207eec6875366d5483bbc5e557f7e5bfad. Instructions: AGENTS.md,
CLAUDE.md, .claude/agents/feature-implementation-engineer.md, .claude/team.md,
.claude/build-test.md, docs/CODING_STANDARDS.md and the canonical backlog-fast skill.

KAS-47/48/49 provide exact Preparing reconciliation, synchronized eligible Active
tail truncation, and bounded nonauthoritative artifact accounting. This slice owns
src/storage/recovery.rs and a focused handoff test module, source_replay.rs,
reconciliation_custody.rs, segment_inventory.rs, producer_owned.rs, epoch_owned.rs,
append.rs, append/checkpoint.rs and append/driver.rs, plus this design and the
existing recovery evidence map in l2-implementation-plan.md.

One StableRecovery is consumed, never cloned. Supplied EpochGrant and producer
reservation authority must match the original owner/root/assignment/configuration
and incarnation; recovered facts cannot mint catalog authority. The initial slice
requires the already replayed epoch to equal assigned authority. A newer epoch
still requires the existing explicit epoch barrier before Serving.

Transfer exact State/CP/Active descriptor-ledger pairs and qualified retained
Sealed objects, without reopening or accounting a second time. Retain opaque
artifact accounting and its existing retirement supervision for the actor lifetime.
Restore producer committed/projected snapshots and complete epoch history into
precharged canonical tables in bounded steps. Restore manifest, writer ordinal,
source generation, L/A/D/C and durable broker time from qualified state/replay.
Only the existing Core and Driver admit append/checkpoint/roll; no alternate engine.

All representation/table/task preflight precedes launch. Refusal, pressure or wrong
authority gives no writer and no success; linear recovery custody survives until
actual tracked disposal. Dropped reply interest does not cancel accepted writer
work. Unknown physical append/publication outcomes retain existing Offline/drain
behavior. Future distribution supplies durable grants to this same owner boundary;
local exclusion does not claim distributed leadership.

Reject reconstructing PreparedPartition: creation-only evidence is not recovery
evidence. Reject replay facts as epoch/producer authority. Reject retaining all
Sealed descriptors: migrate the existing bounded retained-object custody instead.

Completion needs independent none/LZ4 real-file first-post-restart receipts, exact
producer/epoch/frontier state and disk/descriptor/resource drain, append/checkpoint/
roll on the same actor, refusal/pressure/drop/unknown tests, independent review and
fmt/check/clippy plus focused recovery/append tests. Tests use labelled authority
fixtures. No production catalog, Serving, Kafka client compatibility, physical
power-loss or KAS-20 integrated qualification claim follows.

The canonical writer history is a lifetime ceiling of 128 committed groups (no
live eviction). Synchronized handoff captures the same qualified source groups
and refuses the 129th before launch; this does not promise an unbounded retained
readback window. Read-only and pending-roll replay remain outside writer launch.
The history staging backing and live backing are separately charged before
transfer; staging credit retires after conversion. Inventory rows, producer
entries, epoch slots, actor union, mailbox and task frame use existing paid pools.
The public async adapter allocates no future itself: its caller owns the future
frame under the existing tracked-task contract. It borrows bounded root path inputs.

The public adapter consumes PartitionOwner, EpochGrant and KnownProducerAuthority
by value. None implements Clone; its internal StableRecovery is likewise linear
and private, so a duplicate handoff cannot be expressed without moved-value errors.
Cross-assignment grants and excluded producer reservations are concretely refused.
Reversible retirement pressure uses the existing bounded metadata-operation retry;
the successful roll still uses generation 9, proving no generation burn.

Validation on the staged implementation:

- `scripts/dev-build cargo fmt --all -- --check`: exit 0.
- `scripts/dev-build cargo check --locked --all-targets -p kascada`: exit 0.
- `scripts/preflight-clippy.sh -p kascada`: exit 0.
- `scripts/dev-build cargo test --locked --no-fail-fast -p kascada --lib storage::append`: polling and `KASCADA_TEST_DRIVER=native`, each exit 0, 47 passed.
- Same test command with `storage::recovery`: polling and native, each exit 0, 46 passed.

The append selection includes six new tests. None/LZ4 byte oracles independently
compare first-restart receipt SHA, assigned native offsets/epoch/payload, exact
published CP frontier/epoch/producer/activity/retry range and subsequent reopen.
The fixture retains a 17-byte opaque artifact with its Temporary charge. Actual
Foundation drain checks all memory/count leases after owner/actor retirement.

The first integrated inventory on this implementation found stack overflow in
both drivers for append and recovery; these were implementation regressions, not
baseline exclusions. Independent debug inspection identified a 907,008-byte
startup stack frame retained on running actor polls and enlarged recovery factory
frames. Startup construction now lives in a noninline borrowed helper that
returns before running poll; the history scratch uses its already prepaid exact
fallible allocation behind a Box. No stack, quota or fixture capacity changed.
Exact formerly failing closing/recovery regressions and the final selected matrix
pass. Earlier focused failures were epoch snapshot restoration, retained qualifier
identity, reversible retirement pressure and new test assertions; all repaired.

Limits: current synchronized stable replay captures the bounded writer history;
its 129th group refuses before actor launch. No production durable metadata issuer
is added. A changed assigned epoch needs the explicit epoch barrier; this adapter
refuses it. Existing selected unknown-I/O tests plus the recovered publication
fault verify Offline without a checkpoint success receipt; no injected boundary
is claimed as a physical power-loss experiment. Independent staged review remains
required before delivery.

Review repair evidence: history reservation/allocation and 129th-group ceiling now
propagate SourceReplay Pressure, and the public adapter preserves nested source,
projection, import, snapshot and I/O admission pressure. Invalid/corrupt facts
remain Damage. Core's prelaunch StateProjection admission likewise returns
Pressure. Dedicated capture exhaustion refuses without history, then succeeds
when the reservation is released; the public early recovery mode and prelaunch
Checkpoint-pool projection mode preserve files and actual drain. The history
ceiling test compares its owned backing pointer/capacity/credit, rather than the
whole asynchronously retiring Native pool. This retains the exact final resource
drain assertions without assuming unrelated fixture retirement has quiesced.

After repairs, focused handoff tests pass 6/6 polling and native. Final integrated
matrix passes append 47/47 and recovery 46/46 on both drivers; check and clippy exit
0. Inventory before repair exposed public early admission classification (4/5
focused in both drivers), then one new initializer test compile mismatch; fixed.
Final fmt inventory found one wrapping-only line; formatted and rechecked exit 0.
No behavioral code changed after the passing final integrated matrix.

Residual review repair: the production mapper now also classifies direct CPU
pressure and CPU pressure nested inside source replay or snapshot inspection as
AppendError::Pressure. The private mapper's exact three-variant test passes 1/1
in polling and native; nonpressure CPU failure controls retain their existing
classification. The real-file recovered tests rerun 6/6 in each driver, and
fmt/check/clippy pass. These are pure error-match additions; the unchanged broad
matrix above was not repeated, as requested by the coordinator. No physical CPU
saturation or additional runtime behavior is claimed by the mapper unit test.
