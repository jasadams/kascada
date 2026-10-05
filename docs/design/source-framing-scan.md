# Incremental source framing qualification — KAS-18/KAS-19

Status: read-only codec prerequisite. No recovery or mutation authority.

The recovery source verifier needs one allocation-free framing scanner, composed
with the existing Native validator and deterministic reducers. It reuses
SegmentHeader, FrameHeader, FrameChecksum and CommitSeal rather than introducing
another wire parser. The caller owns and charges immutable input and scanner
storage; future I/O/CPU integration must fund that custody before admission.

Start from an identity-bound segment header and an explicit predecessor framing
anchor (generation, C, global group sequence and terminal epoch). The initial
segment has no predecessor and starts C/sequence at zero. Across rolls, ordinal
and physical cursor reset to 0/160; global sequence and C continue. The successor
header must match the predecessor generation/C/epoch. Anchors describe checked
framing only; callers cannot use them as committed-source proofs.

Consume one exact complete frame at the next physical position. A borrowed frame
scan pins its immutable payload, copies parsed header/initial checksum state and
mutably borrows the scanner until CRC work and acceptance finish. Dropping an
unfinished scan or a begin/step/finish error permanently invalidates the scanner.
End-of-file length comparison is observational and does not mutate it. No forward
magic search or silent skipping.
Beginning a frame performs fixed header decoding/CRC/rolling work (at most 60
hashed bytes); incremental payload work counts both frame CRC and group rolling
CRC against the caller's byte quantum. Each step hashes at most 64 KiB total.

Only a fully checked seal advances the last framing boundary. Require exact
previous end, first ordinal, frame count, previous C, next sequence, physical seal
end and rolling CRC; reject backward epochs. Data-frame Native CRC, offsets,
record shapes, commands/companions, producer state and epoch semantics still need
the existing validators/reducers. End-of-file reports complete unsealed frames
separately; it authorizes neither truncation nor adoption. Missing partial-frame
bytes must be classified by the eventual strict reader, never passed as valid.

Use actual independently qualified multiroll journals for continuity tests, plus
repaired frame checksums around corrupted seal fields, original data corruption,
wrong predecessor/offset/ordinal and dropped unfinished work. Independent review
must cover limited claims and byte bounds. This kernel is excluded from Serving
and cannot mint ResumePreparing until the complete source/reducer and custody
proofs are implemented.
