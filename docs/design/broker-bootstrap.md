# KAS-54 canonical broker bootstrap

Original base: 5c93f7999fa2c5ac7b05a96386b51737ebafa3b0.
Current stacked prerequisite: KAS-70 PR #28,
`c34c656b60ec1a6a2a5b70a8bec9ed6041334c63`. Guidance is unchanged by this rebase.
Instructions: AGENTS.md,
CLAUDE.md, .claude/team.md, .claude/build-test.md, implementation role and
CODING_STANDARDS.md. KAS-53 supplies the sole durable catalog authority.
The approved KAS-70 [helper fencing/retirement prerequisite](helper-failure-fencing.md)
provides fence-before-failed-terminal ordering and observed physical retirement;
bootstrap consumes those existing adapters without duplicating their production
implementation. Combined polling default-parallel and native serial all-target
qualification each passes 633 tests/1 explicit crash child ignored, exit 0, on
source `519088ff0380483d8cde7346738e54bde8fd736c`. This does not establish hosted
CI or final independent approval.

Owned files: src/bootstrap/, src/config.rs, src/catalog/, existing storage
preparation/recovery/authority/append entry points, src/bin/kascada.rs and focused
bootstrap evidence/tests. No Kafka administration or application changes.

Persist identity, Bootstrapping, complete deployment-supplied topic definitions,
Preparing intents and burned initial generations before canonical preparation.
Checked exact preparation receipts, never counts, authorize atomic topic Active.
Active storage always reopens without CREATE: missing/mismatching dependencies
make readiness fail. A recorded prepared root is never repaired as empty storage.
Each boot burns its incarnation and assigned leader epoch durably. The same
canonical append actor records an epoch start at recovered C and synchronizes it
before a checked owner-ready receipt can complete bootstrap. Local owner/shard
assignment remains separate from leadership. Internal bucket roots obey these
same boundaries and advertise no coordinator APIs.

Startup inputs contain stable identities, operation IDs, topics/layouts and
listener bind/advertise pairs. All owner work and cross-owner control slots are
bounded and precharged. One SQL owner remains authoritative; no synchronous
filesystem or SQL calls execute on shard executors. Root custody survives owner
handles, accepted work, close tasks, helper completion and actual Foundation drain.

Failure: invalid inputs refuse before mutation. Accepted uncertain SQL/storage
outcomes produce no Serving witness and preserve durable intent/root custody.
Restart rereads authoritative state and exact reservations; no volatile readiness
or filename discovery grants rights. Epoch/config/UUID/checkpoint conflicts remain
Offline. Future distribution replaces the authority apply boundary, not the
canonical partition append path.

Rejected: counts as activation evidence, re-creating Active roots, retaining stale
creation grants across metadata mutations, a second metadata writer/append path,
and a fake listener or unsupported API advertisement.

Checks: fmt, locked all-target package check, CI-equivalent Clippy, serial focused
bootstrap/catalog/append/recovery tests, actual process restart at bootstrap and
creation boundaries, missing/foreign/corrupt Active storage and two-owner actual
join/resource/root-lock checks, polling/native as available. Completion requires
independent architecture/failure review and explicit final acceptance evidence.
Process-kill evidence is not physical power-loss qualification or Kafka client
compatibility. KAS-21 remains the integrated evidence boundary.

## Deployment input and local command

`kascada provision definition.txt polling` provisions and physically drains before
exit 0. Use `native` explicitly where io_uring is qualified. Provision before
starting Flink. The startup API retains the owners until explicit shutdown;
Kafka networking belongs to KAS-55, so this command does not open a dummy listener.
Change `mode format` to `mode existing` after the explicit empty-root format.
Existing schema v1 is refused as incompatible; automatic migration is unsupported.
The bounded line format is:

```
mode format
root /absolute/existing/empty/data
identity 0000000000000000000000000000000b 00000000000000000000000000000016 00000000000000000000000000000021 9
internal 0000000000000000000000000000002c
topic coordinators 0000000000000000000000000000002c 01010101010101010101010101010101 2 100 1048576 16777216 3600000
topic events 00000000000000000000000000000037 02020202020202020202020202020202 2 100 1048576 16777216 3600000
listener internal 0.0.0.0:9092 broker 9092
listener outside 0.0.0.0:19092 localhost 19092
```

Identity fields are cluster UUID, broker UUID, directory UUID and numeric broker
ID. Topic fields are name, UUID, operation UUID, partition count, initial broker
time, maximum native message bytes, segment bytes and segment milliseconds.
Retention is explicitly unlimited within global bounded disk refusal; finite
retention/configuration changes are unsupported. Every startup supplies the exact
complete durable topic set. The CLI samples only a fresh boot operation UUID;
topic identity/intent/time remain deployment inputs. Listener bind and advertised
endpoints are independently validated and retained for later Metadata routing.

The current bootstrap supports one or two local owners. Per-topic native message
limits are captured by canonical owner admission. Segment bytes/milliseconds must
match the selected BrokerConfig topic policy; definitions requesting another
policy refuse before formatting. This preserves existing supported configuration
bounds instead of accepting a value the actor would ignore.

The SQL schema is version 2. It adds topic Active, assigned leader epochs,
per-partition ready boot and BootstrapComplete. Incompatible v1 roots fail closed
without CREATE, migration or resetting identities. Every boot increments Active
assigned epochs atomically with the incarnation; Preparing definitions retain
creation epoch zero. Gaps left by interrupted boots are burned and do not weaken
storage replay. Empty Active roots are recovered through canonical replay and
receive the assigned epoch barrier, never re-created. Prepared receipt execution
boot/assignment can be reconstructed only after canonical same-intent preparation;
all other receipt bytes must equal the saved definition.

Owner operation future frames use exact admitted fallible heap allocation and
remain pinned until operation completion. This removes nested large recovery-frame
stack copies without increasing worker stacks or quotas. The two fixed owner
control cells are individually charged; mutable routing, preparer/writer state and
handles stay local. Provisioning orders bounded control work serially, while the
existing partition actors run independently. Creation capabilities are completed
before later metadata mutations; mutation occupancy retires before catalog result
publication so committed receipts are usable when observed.

Epoch authority carries two distinct revisions: the immutable creation binding
used by storage identity/reconciliation, and the observed committed catalog
revision qualifying the newly assigned epoch. EpochStart command and pending
projection effect use the latter together; neither substitutes creation revision
for a restart leadership decision. Fixture authority retains its original issued
revision, so earlier byte oracles remain unchanged.
