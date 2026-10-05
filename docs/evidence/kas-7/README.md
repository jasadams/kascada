# KAS-7: production build and resource budgets

Recorded 2026-10-04 for [KAS-7](https://trakkt.app/issues/KAS-7), implementation
slice F1. See [build pins and dependency provenance](build.md) and
[accounting invariants](../../design/resource-accounting.md).

## Implemented scope

- Rust 1.98.0, exact Compio 0.19.2, explicit Linux io-uring/polling features and
  checksum-bearing production lockfile. The runtime experiment remains separate.
- Typed, read-only validated small-deployment configuration, with explicit
  768MiB/1GiB profiles, 336MiB controlled memory pools, checked arithmetic,
  local/global limits and complete declared operation/publication envelopes.
- Eight byte/item pools, 22 separate count quotas, linear transferable leases,
  fixed reservation plans with full rollback and partition-first admission.
- Fixed-capacity initialized buffers, complete peak-copy credit, fallible sharing
  and reference acquisition, and backing credit retained through the last owner.
- Category and aggregate disk byte quotas, ordinary/emergency object quotas,
  pre-admission rollback and physical credit requiring explicit confirmed cleanup.

No listener, shard workers, storage writer, recovery inventory or Kafka handler is
implemented here. Native codec sizes and storage/command field registries must
reconfirm declared terminal reserves before L1/L2/L3 writers become supported.
Existing-file growth accounting belongs to the storage object owner; the current
disk token reserves a new physical object. F5/A4 must measure actual resource use.

## Independent review

The build reviewer owned only production pins/build provenance. A second agent
implemented and validated configuration. A third agent independently authored
public-API contract tests and reviewed accounting, failure behavior and unsafe
allocation boundaries. The coordinator integrated and verified the result.

Resolved findings include:

- Impossible and aliased plans are fully preflighted; partial acquisition always
  rolls back, including partition and disk acquisition failure.
- Buffer envelopes include resident representation, beyond the payload limit.
  Copies reserve a complete replacement while the original remains live.
- Failed sharing returns the original buffer and refunds intermediate credit.
  Shared control allocation credit is released after Arc retirement, including
  simultaneous final-holder drops; no Weak/raw Arc escape is exposed.
- Production ordinary object saturation preserves 64 emergency object slots;
  emergency bytes alone could not have guaranteed publication progress.
- Runtime/cache allowances cannot be lowered to disguise overcommit. Legal Kafka
  retention sentinels remain valid; supported configuration is deliberately scoped.
- Dropping retained physical disk tokens cannot refund occupied storage. Cleanup
  confirmation is a caller contract requiring actual removal/namespace barriers.

Final independent reviewers reported no remaining F1 correctness blocker.

## Final checks

All commands below exited zero against the integrated production source and pins.
Each target passed eight configuration unit tests, 20 independent public-API
contract tests and one compile-fail lease doctest (29 checks per target).

| Command | Recorded output |
| --- | --- |
| `cargo fmt --check` | [Formatting](check-1.txt) |
| `cargo clippy --locked --offline --all-targets -- -D warnings` | [Clippy](check-2.txt) |
| `cargo test --locked --offline` | [GNU tests](check-3.txt) |
| `cargo test --locked --offline --target x86_64-unknown-linux-musl` | [MUSL tests](check-4.txt) |

[Machine-readable verification](verification.json) records commands, exit codes
and SHA-256 fingerprints for the tested production source, integration tests and
build pins. These supersede the initial build-only checks for integrated F1 code.

## Qualification limits

The tests exercise primitive accounting, not real kernel I/O or filesystem
durability. They cover exhaustion, overflow, exact bounds, transfer, shared-owner
lifetimes, full-peak growth, concurrent holders, every transaction failure index,
terminal-plan rollback and retained disk cleanup. Logical lease totals do not
prove RSS, allocator slack, bounded future runtime tasks or broker throughput.
Both build targets qualify a library and test executables, not a broker deployment.

The next runtime slice is KAS-8; KAS-12 codec work is independently unblocked.
