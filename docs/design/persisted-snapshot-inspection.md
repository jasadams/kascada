# Persisted snapshot inspection — KAS-18 prerequisite

The owning nonserving partition inspects its exact immutable snapshot FileCore.
The reader pins that descriptor/identity and a funded owner scope, measures actual
metadata through owned IO, reads exactly the bounded measured length and validates
the expected envelope identity/kind, payload length, payload CRC, complete borrowed
state shape and whole-image SHA. Large checks use existing bounded off-owner CPU
work. It never reads a pathname synchronously on the shard or searches for magic.

The result owns immutable original bytes and the exact source identity. It is
inspection evidence, not CreationGrant, ResumePreparing, disk-import authority,
recovered Core or Serving permission. Source/reducer projection, catalog/config
binding and actual resynchronization remain the reconciler's obligations.

Snapshots are immutable inode images; canonical state updates use guarded rename.
The source descriptor remains pinned across every inspection stage. Unknown length
requires read-only metadata first; subsequent buffer/CPU admission may refuse
without filesystem mutation. Each accepted IO/CPU job keeps its own tracked
physical pins until retirement even when caller interest disappears. No ordinary
claim follows a mutation because inspection performs no mutation. Closing can
refuse a later read-only stage; fencing invalidates the final owner match.

Charge source/control representation, original buffer and immutable aliases to
existing pools. Reject unsupported Index snapshots, multiple links, oversized or
inconsistent images, trailing bytes, wrong identities/kinds and malformed complete
payloads. Never return an empty fallback. Qualification uses real canonical
preparation files and actual corruption/pressure with independent hashes; it makes
no restart, resync, process-crash or power-loss claim.
