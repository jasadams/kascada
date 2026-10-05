# KAS-4 evidence and review

Completed 2026-10-04 (Australia/Sydney). Outcome: an independently reviewed
[log/durability contract](../../design/log-durability.md) and implementation test
specification. No log engine, broker compatibility test, throughput measurement,
crash test or power-loss guarantee was implemented by this documentation ticket.
No reference code was copied, no dependencies changed and Arcstream was untouched.

## Primary-source research

- [Native batch and producer research](batch-producer-research.md): Kafka 3.4.0
  `2e1947d240607d53f071f61c875cfffc3fec47fe` and Redpanda v24.3.7
  `58938b05ee4c3016e917c0b008e2126c941be111`. Native field/CRC boundaries,
  validation, five retry ranges, modulo sequences, local epoch bumps and allocation.
- [Recovery research](recovery-research.md): current pinned Kafka/Redpanda source
  for log recovery, file publication and snapshots; explicit differences from this
  stronger initial durable single-node policy and corruption handling.
- [Batching research](batching-research.md): pinned Redpanda v24.3.7 sync/ack path,
  KAS-2 workload/timeout limits and KAS-3 Compio resource ownership. Proposed
  configuration defaults are qualification parameters, not measured optima.

Read-only reference checkout HEADs:

| Checkout | HEAD |
| --- | --- |
| Kafka | `bec089ce82688e6eec8ec57a8fb04f0aae058bc3` |
| Redpanda | `3cfce474a872090e7c74d14181885f5838c54cf2` |
| Iggy | `2d7fddba5552640518aa7f1372f69af9c77e436a` |

Historical source was read without moving checkout HEAD. These source pins are
not a claim about newer binaries or equivalent release compatibility.

Filesystem assumptions were checked against the primary
[Linux fsync/fdatasync manual](https://man7.org/linux/man-pages/man2/fsync.2.html)
and [Linux rename manual](https://man7.org/linux/man-pages/man2/rename.2.html).
File synchronization and directory publication are separate barriers. The manuals
explain interface guarantees, not qualification of this host's physical stack.
The design explicitly conditions protection on truthful barriers and preservation
of previously synchronized prefixes under later appends. Process crashes, models
and power-loss/storage-fault qualification are distinct acceptance evidence.

## Independent review and verification

Three reviewers independently examined the integrated contract and rechecked fixes:

| Reviewer | Scope | Final result |
| --- | --- | --- |
| compat_review | Native fields/CRC, producer allocation/epoch/sequence/retry, internal records | No blockers; concrete activity/expiry replay and pinned client behavior resolved |
| fork_assessment | Seals, authoritative inventory, roll/checkpoint/retention and recovery | No blockers; exact Preparing roll, checkpoint identity/source and replay anchors resolved |
| iggy_adoption | Batching deadlines, sync scheduling, timeout/cancel/shutdown and resource lifetimes | No blockers; bounded ready-group collection, helper contention and CPU staging resolved |

The design's resolution table records all consequential findings. Layout arithmetic
checks cover the 160-byte segment header, 32-byte frame header, 72-byte seal payload
and 112-byte snapshot header. Relative Markdown links and changed-file whitespace
are checked, and reference worktrees remain clean. [Design audit](design-audit.json)
records document SHA256 hashes, reference HEAD/status, review result and scope.
These checks validate document consistency, not a serialization implementation.

## Required next work

KAS-6 integrates this with the other designs and creates implementation slices:
count/byte/disk budgets; exact coordinator field registry and golden fixtures;
producer expiration policy and replay across configuration changes; disk/segment
sizing and upgrades; real client and external acknowledged-record oracles; all
crash/fault/publication injection points; exact filesystem/device qualification.
Preserve KAS-2's unresolved serial-capacity/ACK gates and unstable Arcstream recovery
blocker. Neither faster cached writes nor a contract review resolves those gates.

Future replication extends the same commit path with actual leadership/quorum
policy; a local seal cannot certify quorum. Future tiering uploads sealed segments
under identity-bound manifests, rather than producer sends or individual events.
