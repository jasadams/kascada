# KAS-16 qualification creation intent name delta

Independent read-only review, 2026-10-04. No blocker found in the qualification
name/authority delta. KAS-15 historical evidence is unchanged; this note reviews
the later test-only generalization for multiple partitions sharing one broker
root, not a new production catalog issuer.

Source checkpoint `src/storage/creation.rs` SHA-256:
`05f61676a47517f9876f8ebc0a7be01150b1a22b1d7f6645505c08251be230f0`.

IntentNames preclaims its actual sizeof(Self) Native representation before I/O
and fills two fixed 128-byte arrays. Final names are 104 bytes, temporaries 108:
fixed prefix, cluster 32 lowercase hex digits, topic 32 digits, index 8 big-endian
hex digits and fixed suffix. The encoding is injective for validated PartitionId;
no caller filename, formatting allocation, slash or NUL is introduced. All loops
are fixed in length. The default NAME constant is only the historical fixture
identity's derived path, not a second issuer path.

The broker/directory/operation and revisions remain exact fields in the 272-byte
intent body. Same-partition foreign identity/revision/operation cannot overwrite
the canonical intent: NewGeneration publication refuses an existing destination,
and reopening compares the decoded full intent against the expected value before
issuance. Draft validation still binds exact live owner/root identity and catalog
lifecycle. Persist, read and recovery derive the same partition key and preserve
independent CPU digest, exact file identity/link checks, actual file/directory
barriers and physical accounting. CreationGrant is still opaque and production
issuance remains absent; all generalized issuance code is cfg(test).

Independent creation tests passed 8/8 on GNU polling and 8/8 on native, including
actual process restore, linked/corrupt/foreign intent refusal and pre-I/O pressure
refusal. A first independent multi-owner fairness run still failed with
Io(Admission(Exhausted)); the coordinator was notified. That integration fixture
is not claimed as passing evidence by this names review. A stale module comment
claiming one intent per entire root/runtime was also identified for correction.

The coordinator corrected the stale comment and formatted the same fixed-name
implementation. After bounded task retirement was integrated, the unchanged
name/authority seam passed the two-owner FIFO fixture independently on both GNU
backends. The initial resource refusal above remains recorded as a prerequisite
finding, resolved by actual task joins rather than relaxed creation authority.
