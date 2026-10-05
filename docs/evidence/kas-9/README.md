# KAS-9: bounded ingress, owner routing and ordered replies

Recorded 2026-10-04 for [KAS-9](https://trakkt.app/issues/KAS-9), implementation
slice F3. [Design decisions](../../design/bounded-routing.md) describe ownership,
acceptance, cancellation and limits. [Verification](verification.json) records
commands, outcomes, final source hashes and container manifests.

## Implemented

- Owned raw TCP framing with signed Kafka-length validation, fragmented reads,
  pre-body ingress reservation and partial-frame deadlines.
- Connection/global request limits before prefix reads, counted socket permits,
  retained read/write/abort futures and precharged supervised cleanup.
- Stable cluster/topic/partition identities and separate local assignment,
  configuration and leader versions; bounded owner mailboxes and local inventory.
- One shared request backing across fan-out, fully reserved routing/response
  bookkeeping, partition-before-global execution admission and explicit rejection.
- Ordered connection dispatch, independently completing owner operations and a
  single bounded aggregate waiter. Accepted work survives disconnect/deadline
  interest loss; accepted panic is Unknown, never retryable no-admission.
- Ordered reply slots, including repeated correlation IDs and no-response requests;
  only one active wire write. Failed no-response work closes the connection.
- Request, immutable partition scope, dynamic quota allocation and operation
  credits retained through their respective actual terminal/reap boundaries.

[Socket-control patch](socket-control-patch.md) explains the narrow Compio polling
correction that makes supported shutdown/close independent of file-helper pressure.

## Verification

GNU and MUSL each passed **91 checks**: 13 library tests, 3 dynamic quota contracts,
5 helper contracts, 10 reply contracts, 20 resource contracts, 9 routing contracts,
12 runtime contracts, 1 task-permit contract, 10 real TCP contracts, 7 worker policy
contracts and 1 compile-fail lease doctest. Formatting, strict all-target Clippy and
Python compilation passed.

- [GNU test output](gnu-tests.txt)
- [MUSL test output](musl-tests.txt)
- [Native io_uring container contracts](native-contracts/stdout.txt)
- [Polling container contracts](polling-contracts/stdout.txt)

Both network-isolated containers used the same three static MUSL test artifacts,
1 CPU and 768 MiB. Each passed **20 selected checks**: nine routing, one permit and
ten real TCP cases. In-container cgroup readbacks confirmed the imposed limits;
Rust assertions checked actual Foundation drivers, including both routing owners.
Artifact hashes matched before/after execution; exact-owned container removal and
absence were verified. These are bounded correctness fixtures, not performance
or long-running pressure benchmarks. Full pressure qualification remains KAS-11.

The tests cover two-owner pipeline ordering and independent completion, cancellation
before/after acceptance, stale configuration/assignment/epoch/wrong owner/inactive
partition, full mailboxes, partition pressure, accepted panic, parked waiter
exhaustion, 128-way fan-out over one shared MiB, registry retirement, repeated
correlation IDs, completed replies waiting behind the wire head, malformed frames,
real blocked socket writes, canceled read/write/abort callers, and actual
shutdown/close while file helpers are occupied.

## Independent review

Separate agents implemented and reviewed routing, transport and replies. Applicable
findings were resolved: ticket ownership and disconnected credit retention; one
active wire reply; canceled abort retaining its close future; actual runtime
identity checks; socket shutdown under helper pressure; dynamically charged quota
backing; partition count retention after inventory retirement; cancellation and
post-reservation deadline checks; bounded completion waiting; distinct send misuse
versus proven no-admission; duplicate destinations and maximum fan-out accounting.

The container harness received independent failure review. Two temporary fake
control-tool fixtures verified failure recording and exact-owned cleanup after a
failed test plus failed inspect, and after SIGTERM during the active control client.
They are harness diagnostics only; actual container qualification is linked above.

## Remaining scope

This is an internal foundation library, not a running Kafka broker. No Kafka API
handler/version advertisement, durable append engine, offsets, groups, producer
idempotence, storage tiering or Arcstream compatibility is implemented here. The
TCP fixtures carry opaque test payloads and prove framing/lifecycle only.

Owner loops must reap completed task handles before sustained admission. Queue
and completion mutexes protect bounded transfer/control bookkeeping only; this is
not a wait-free scheduling guarantee. Sessions require exclusive socket control
and exclude positive SO_LINGER. Irrecoverable runtime/driver failure has no graceful
I/O-drain claim. F4 adds owned I/O/CPU adapters; F5 qualifies integrated pressure.
