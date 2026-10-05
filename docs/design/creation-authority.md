# KAS-15: durable creation authority

Proposal for the canonical empty preparer's authority boundary. This note adds no
catalog, public formatter, generation allocator or serving path. It refines
[storage publication](storage-publication.md), the
[metadata/bootstrap contract](ownership-metadata.md) and
[L2.2](l2-implementation-plan.md). KAS-15 remains incomplete until this boundary
and its integrated qualification are implemented and independently reviewed.

## Decision and invariant

The canonical preparer accepts one opaque `CreationGrant` for one exact committed
Preparing intent. Structural `AuthorityInput`, parsed configuration, filenames,
an independently expected JSON document and a caller's claimed durable boolean
cannot issue that grant. No generation-named file may exist before the authority
has durably burned its initial segment/checkpoint reservations.

L3's sole committed metadata authority issues production grants after actual
catalog commit/recovery and current-binding validation. Until L3 exists, there is
no production grant issuer and no supported production preparation entry point.
The canonical preparer's implementation is still the sole implementation:
unit/qualification tests invoke it through a separately isolated `cfg(test)`
issuer that actually persists and validates the exact fixture Preparing intent.
Do not introduce a second preparer, temporary production authority file, injectable
callback authority, fake catalog actor or a success-returning catalog stub.

An opaque production `CatalogCommitReceipt` may become the concrete internal
issuer input when L3 implements its existing committed-delta boundary. It has
private construction by the catalog's qualified commit/recovery implementation;
an ordinary `CatalogRevision` is not a commit receipt. Do not add a dummy issuer
or general authority trait now merely to make this future path callable.

## Intent and current execution binding

The durable intent contains the complete stable definition, not a request to
derive missing values later:

- Full StorageIdentity: ClusterId, TopicId/partition index, BrokerUuid and
  DirectoryId; lifecycle Preparing and operation UUID; authority/schema revision
  and exact format/config revision.
- The initial segment generation 1 and checkpoint generation 2 from one allocator,
  with durable burned high-water exactly 2 for this fresh preparation definition.
  An abort never makes either value available again. Later reservations/rolls use
  their own canonical durable intents, not this initial-creation capability.
- Assigned creation leader epoch; segment base/predecessor generation/predecessor
  C all zero; L=C=0; source generation 1, group sequence 0 and byte position 160;
  empty producer/epoch/coordinator state and no invented EpochStart.
- Initial checkpoint/state revisions, their supported schema versions, and the
  exact initially assigned durable broker-time value. These need not equal the
  catalog revision. A resumed attempt preserves them rather than sampling a clock
  or silently adopting newer configuration.

The grant additionally binds the currently locked RootLease/physical inode,
validated identity root, originating runtime, current broker incarnation and
local AssignmentGeneration/owner binding. These are checked again at owner
admission/publication; they are not aliases for the intent's catalog revision or
Kafka creation leader epoch. Keep this compact binding and the exact intent
instead of retaining an unlimited full catalog view through filesystem work.

OwnerToken and local shard/assignment are reconstructed execution authority,
not portable durable identities. Do not serialize an OwnerToken or restore a
prior runtime's token from the fixture/catalog. Recovery reissues a new capability
under the freshly validated runtime/root/boot/assignment while preserving the
same committed creation intent and burned generations. L3 must validate its
current durable boot counter and whether that intent is still Preparing; an old
or aborted intent does not regain authority by being readable. A fresh leadership
acquisition must not rewrite an already reserved segment's creation epoch. Any
required later epoch barrier follows the existing bootstrap/leadership contract.

The local physical inode witness binds use of the grant to this held root. It is
not a distributed fencing token or authority to import a copied directory. The
fixture stores/checks its physical witness explicitly; a changed/copied root
requires a separate authorized import procedure, outside this slice.

## Small concrete boundary

The following signatures describe the proposed boundary, not implemented APIs:

```rust
// Fields private; not Clone/Copy; no public volatile or claimed-durable constructor.
pub struct CreationGrant { /* charged exact intent + root/current binding */ }

impl PartitionOwner {
    pub fn prepare_empty(
        &mut self,
        grant: CreationGrant,
    ) -> Result<PreparationPermit, (CreationGrant, PreparationRefusal)>;
}

// Only in the unit/qualification build; never an installed formatter or feature.
#[cfg(test)]
mod qualification_authority {
    // Publish the exact bounded intent via existing root-bound owned I/O, then
    // reopen/decode it and issue a grant only after all required durable barriers.
    async fn persist_and_issue(/* owner/root, explicit fixture intent */)
        -> Result<CreationGrant, QualificationError>;

    // Existing intent only: no CREATE, identity allocation or reservation repair.
    async fn recover_and_issue(/* fresh owner/root, expected fixture operation */)
        -> Result<CreationGrant, QualificationError>;
}
```

Pre-admission refusal returns the original grant and ownership, with no mutation.
Accepted preparation consumes the grant into its tracked plan; abandoned reply
interest does not release authority/root/operation obligations while work lives.
Existing exclusive partition ownership prevents concurrent preparers for that
identity. A failed/uncertain accepted attempt fences owner mutation; only qualified
same-intent reconciliation can reissue usable authority. A new grant is not a
shortcut around an earlier unretired plan or uncertain outcome.

Represent the exact fixed definition in charged immutable metadata and retain
only required root/identity references. Precharge grant/terminal representation
before its issuing durable authority operation. At preparation admission,
precharge the complete encoding/validation/publication/receipt and physical disk
plan before the first generation file. Grant possession does not replace local
partition quotas, physical object ledger reconstruction or emergency headroom.

## Qualification issuer and process restart

The test issuer owns one explicit bounded, versioned fixture intent artifact in
its isolated root. Its name is an exact operation locator, not identity authority.
Persist all required intent fields and its checksum/hash; the test decoder rejects
truncation, trailing data, unknown required versions, foreign identity and a
different operation/reservation. The artifact is labelled qualification-only and
must not be recognized by production startup as a catalog or new-root authority.
The existing independently authored preparing-intent JSON remains an oracle's
expected ledger; merely reading it does not constitute issuance.

Use the same root-bound publication primitive to write/fsync/rename/fsync the
fixture intent and establish ancestor durability before generation creation.
An uncertain issuing publication produces no grant. Lost issuing replies recover
by reopening and validating the exact recorded artifact, not by overwriting it
or creating another operation. Before reissue, validate the fresh root/current
binding and classify the actual recorded intent. Keep issuer persistence separate
from engine preparation: it models the external authority's ordering without
becoming another production database.

At least one qualification test must terminate the issuing process after durable
intent publication, then launch a fresh unit-test subprocess on the same isolated
root. It reconstructs authority from the persisted artifact and fresh runtime,
with no in-memory token or grant transferred across processes. Assert initial
generation files were absent when intent became durable. Repeat interruption
after segment/checkpoint/state stages and recover the exact same operation/UUIDs
and burned 1/2 reservations. A normal process restart test does not prove physical
power-loss durability or production boot-counter/SQLite qualification.

Keep subprocess selection in test-only machinery; no environment variable enables
a qualification issuer in an installed broker. Qualification can explicitly
assign fixture boot metadata, but it must not claim to implement L3's durable
incarnation increment, full lifecycle catalog or serving recovery.

## Canonical resume and receipts

Resume requires the recovered Preparing grant before inspecting/creating missing
generation files. Reconstruct and charge existing physical objects before ordinary
admission. Bound namespace enumeration and retained temporary inventory; quarantine
unknown/foreign objects rather than importing the highest generation filename.
Missing/corrupt storage belonging to Active authority remains damage, never fresh
creation, including when an old Preparing artifact is still present.

For each exact known file, use root-bound no-create open, bounded owned read and
existing CPU-worker validation/digest. Validate full header StorageIdentity,
format/generation/revision/creation epoch, exact empty checkpoint/state semantics,
operation/configuration and complete checkpoint hash reference. A matching filename,
plausible header, stored checksum or size alone is insufficient. State references
must match both durable g1/g2 and the grant; an already published mismatching state
cannot be replaced as a create retry. Existing exact files are re-synchronized
with the required directory/ancestor barriers when resolving lost durability
results; validation alone establishes bytes, not a lost fsync outcome.

Create missing files only under that same recognized intent/reservation. Publish
segment and checkpoint before referencing partition.state. Resume the minimum
missing stages through the same canonical publication/validation path; do not
add a separate recovery writer or restart the entire write after an errored range.
Only after all required file/namespace barriers and final owner binding validation
may the preparer publish its prepared nonserving state and exact receipt.

The receipt binds full identity/root/operation, intent/catalog and state/checkpoint
revisions, initial generations/anchors and whole-file hashes. It is storage
preparation evidence, not catalog Active, a readable committed user tail, a Kafka
acknowledgement or Arcstream readiness. L3 validates all matching partition receipts
before its atomic topic Active transaction and subsequent serving/epoch gates.
Post-durability owner-publication failure fences recovery; no successful receipt
is invented and no persisted object is undone to manufacture a clean refusal.

## Rejected alternatives and acceptance

A public constructor with `durable: true` only renames the volatile-witness bug.
A public unsafe constructor moves this same authority violation into every
caller. A generic injected authority callback cannot demonstrate commit ordering.
A temporary production intent database/file would compete with the agreed SQLite
catalog and turn an MVP shortcut into another recovery subsystem. A test-only
issuer that constructs grants without real persistence fails the L2 acceptance
gate. All are rejected.

Required evidence includes unforgeable construction boundaries, current/foreign
root-runtime-owner/config/epoch negatives, malformed/missing/foreign persisted
intent rejection, issuing and preparation barrier faults/lost replies, process
restart restore, exact-intent no-reuse, independent close/reopen byte/hash checks,
bounded pressure/cancellation/drain and confirmed physical cleanup accounting.
Review the actual issuer/preparer implementation and publication failure paths
before activation; this proposal is not completion evidence.
