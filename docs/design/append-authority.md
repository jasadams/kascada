# KAS-16 append authority boundary

The canonical append driver consumes `PreparedPartition` and opaque noncloneable
`EpochGrant`/`KnownProducerAuthority` capabilities. Authority views and runtime
tokens remain execution bindings; they cannot manufacture durable leadership or
producer reservations. Production metadata issuance remains L3.

Initial epoch authority derives privately from the canonical prepared evidence of
the actual durable creation grant, only when the assigned epoch exactly equals
the recorded creation epoch. A preparation resumed under another epoch must
obtain a separately committed authority grant. Initial evidence requires L=C=0,
group sequence zero, source position 160, exact identity/root/operation/revision
and nonzero durable intent hash. Driver construction consumes preparation, so it
cannot install another append path on those descriptors.

Each capability pins the actual root, complete storage identity, runtime/shard,
assignment, configuration, epoch, operation, catalog revision and broker
incarnation. Validation fails before mutation if any binding differs or the owner
is fenced. Empty producer authority permits non-idempotent batches only; an
unknown positive producer ID is an explicit refusal. Reservations grant no
committed retry history or producer state.

The cfg(test)-only issuer publishes a 192-byte `KASCQAA1` qualification record
through the shared rooted publication path, then separately reopens, compares
exact bytes, hashes and reestablishes file/directory synchronization before
issuing either grant. It records one contiguous allocator reservation interval;
all state starts absent. Exact reopen under a new runtime/assignment can rebind
the same durable authority. Changed epoch/incarnation/reservation cannot be
inferred or silently upgraded. Unique new-file publication rejects replacement.
This fixture is excluded from broker binaries and is not an alternative catalog.

Qualification covers exact initial epoch derivation, resumed-epoch refusal,
durable reservation reopen, changed durable fields, explicit unknown IDs and
pressure before namespace mutation. Checksum-valid damage, short/trailing records,
hardlinks, symlinks and a second actual partition owner also refuse unchanged.
The independent Python decoder checks the actual issuer record against external
root stat and pinned identity values, including checksum-valid field changes.

Ordinary validation rejects Closing. A separate crate-private committed gate
validates only fully funded work accepted earlier: exact assignment/root/route,
identity and durable authority bindings must still match, and fencing still
rejects it. This does not capture or reserve new authority during shutdown. A
preaccepted tracked task awaits actual supervisor shutdown and checks this
distinction before actual joins. Canonical writer composition remains outstanding.
