# KAS-15: linear partition preparation

Preparation consumes the exclusive PartitionOwner and opaque CreationGrant into
a linear permit. Refusal returns both unchanged. Execution uses the existing
owned I/O completion and a preaccepted owner task, without occupying a filesystem
lane while awaiting nested operations. The task retains routing, root, authority,
memory and disk obligations through actual completion even if reply interest
disappears. No shared mutable engine or second partition inventory is needed.

The exact initial definition is fixed and small: segment g1, checkpoint g2 and
the referencing state, all at L=C=0. Encoding is bounded on the owner; immutable
copies are precharged for CPU shape validation before any generation publication.
The publication bundle reserves all missing files and executes in dependency
order, using one synchronization admission slot. Each physical object has one
identity-bound disk ledger entry; temporary and destination category credits
overlap until real namespace publication, while total bytes are charged once.

Reconciliation only opens the exact grant-defined files, without creation. Bytes
must equal the complete CPU-qualified initial definition, including all hashes
and revisions; no filename or checksum can substitute for that definition.
Existing files and ancestor namespaces must be synchronized again before
resolving an uncertain result. A mismatching final file fences preparation. Active
authority cannot enter this creation path. The final typed prepared partition
retains canonical descriptors and ledgers for the later ordered append engine.

Proven admission pressure before mutation, with no retained physical obligations,
returns the original nonserving owner and exact grant through `into_refusal`.
Callers may retry this explicit refusal; the engine contains no admission retry
queue. Damage, stale authority, and errors after mutation return an Offline owner
and retain known physical obligations. Disk credits cannot be refunded by dropping a receipt or owner.
Cleanup requires the exact namespace-retirement and physical-close witnesses.
Publication is below Serving and provides no catalog Active or Kafka ACK.

The consumed-owner design avoids a mutable actor shared with caller-held futures;
the ordinary caller cannot cancel a borrowed future halfway through publication.
It also avoids holding an outer filesystem lane while awaiting a bundle on the
same lane. L3 will issue grants from actual catalog commits, using the same
capability and preparation path; no production authority issuer exists in L2.

Required qualification includes independent bytes after close/reopen, exact-intent
restart, barriers and lost interest, malformed or foreign authority, uncertainty,
physical accounting, bounded admission and final memory/count retirement.
