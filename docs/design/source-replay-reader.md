# Bounded original-source reader — KAS-18

Proposed private composition; not an authority issuer.

A reader borrows canonical StoredFile custody and a private ReplayWorkspace.
It never opens a second descriptor/ledger pair for an already owned inode, and
never restores serving state. Source identity and exclusive read-only custody
are caller prerequisites; snapshot/name/catalog qualification remains separate.

Read the fixed160-byte segment header then one32-byte frame header and its
bounded immutable payload at a time through existing rooted IO. Preclaim a
paid reader/control representation, and charge each actual input allocation
and all simultaneous CPU/proof references before dispatch. No whole-log read.
Existing CPU ValidateNative in Stored mode supplies the summary bound to that
exact immutable payload. A separate private check verifies Stored mode, accepted
owner/scope, configured limits and exact immutable input/range; Producer checking
remains unchanged. FramingScan supplies header, CRC, rolling CRC, ordinal,
position and global sequence validation in64KiB turns. Commands use the sole
PartitionCommand codec. ReplayWorkspace supplies semantic group staging,
chronological producer/epoch application and bounded persistent shifts.

First source must be generation1/base0/predecessor0 and match independently
bound origin epoch/time. The reader keeps the same mutable workspace borrow across every source.
A later source uses only its private previous terminal, matching identity, C,
epoch and generation predecessor; there is no constructor accepting a different
workspace and copied terminal scalars. First construction requires an empty
Ready projection. This binds the complete producer history lineage as well as C. Framing and semantic projections must agree
after every group. A next-boundary API first returns the actually inspected header boundary,
then only complete seal boundaries and
a Ready-only borrowed workspace view, allowing checkpoint comparison at the
exact SourcePosition before advancing. EOF requires exact observed length,
zero unsealed frames and exact declared terminal C/sequence/end for Sealed
sources. Header-only successor can be inspected without granting Active rights.

Failure is sticky for the reader; cancellation abandons any collecting/applying
group. Original file/disk custody remains with caller and is not refunded.
Actual admitted IO/CPU operations retain their own funded inputs and descriptor
pins until retirement. Private terminal facts remain inside the funded reader and cannot be paired
with a different workspace. They supply no ResumePreparing or source-chain
authority. Closing may refuse a new read/CPU admission; already dispatched
operations drain under their own custody, and failure produces no full terminal.
Fresh-process inode accounting/import and current named-state/assignment
qualification still precede mutation. No phase reset, fabricated epoch grant,
checkpoint seed or alternate append/commit path is added.

Evidence: actual multiroll files in both codecs, compare all intermediate
checkpoint boundaries, reject repaired Native/command/seal discrepancies,
wrong predecessor/length/identity/partial tails; both IO backends plus real
cancellation/pressure/Closing/joins. Full source-chain integration and constrained
qualification remain required before KAS-18 completion.
