//! Allocation-free framing checks; neither replay nor committed-source authority.
use super::{CodecError as E, Result, envelope::*};

/// Framing continuity only. Durable authority and semantic replay are separate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FramingAnchor {
    pub generation: u64,
    pub c: i64,
    pub group_sequence: u64,
    pub leader_epoch: i32,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FramingEnd {
    pub anchor: FramingAnchor,
    pub last_seal_end: u64,
    pub unsealed_frames: u32,
}
#[derive(Clone)]
pub struct FramingScan {
    header: SegmentHeader,
    boundary: FramingEnd,
    position: u64,
    ordinal: u64,
    first_ordinal: u64,
    count: u32,
    rolling: u32,
    failed: bool,
    provisional_sequence: bool,
}
pub struct FrameScan<'s, 'p> {
    scan: &'s mut FramingScan,
    header: FrameHeader,
    payload: &'p [u8],
    checksum: Option<FrameChecksum>,
    cursor: usize,
    accepted: bool,
    broken: bool,
}
impl FramingScan {
    pub fn new(
        bytes: &[u8],
        identity: StorageIdentity,
        predecessor: Option<FramingAnchor>,
    ) -> Result<Self> {
        let header = SegmentHeader::decode_for(bytes, identity)?;
        let sequence = match predecessor {
            Some(p)
                if p.generation != 0
                    && p.group_sequence != 0
                    && p.generation == header.predecessor_generation
                    && p.c == header.base_offset
                    && p.leader_epoch == header.leader_epoch =>
            {
                p.group_sequence
            }
            None if header.predecessor_generation == 0 && header.base_offset == 0 => 0,
            _ => return Err(E::Semantics),
        };
        Ok(Self {
            header,
            boundary: FramingEnd {
                anchor: FramingAnchor {
                    generation: header.generation,
                    c: header.base_offset,
                    group_sequence: sequence,
                    leader_epoch: header.leader_epoch,
                },
                last_seal_end: SEGMENT_LEN as u64,
                unsealed_frames: 0,
            },
            position: SEGMENT_LEN as u64,
            ordinal: 0,
            first_ordinal: 0,
            count: 0,
            rolling: 0,
            failed: false,
            provisional_sequence: false,
        })
    }
    /// Structural retained-prefix entry. The first sequence is provisional;
    /// caller must match downstream inventory and required checkpoint anchors
    /// before using any result. This never fabricates a predecessor capability.
    pub(crate) fn retained(bytes: &[u8], identity: StorageIdentity) -> Result<Self> {
        let header = SegmentHeader::decode_for(bytes, identity)?;
        if header.generation <= 1 || header.predecessor_generation == 0 {
            return Err(E::Semantics);
        }
        Ok(Self {
            header,
            boundary: FramingEnd {
                anchor: FramingAnchor {
                    generation: header.generation,
                    c: header.base_offset,
                    group_sequence: 0,
                    leader_epoch: header.leader_epoch,
                },
                last_seal_end: SEGMENT_LEN as u64,
                unsealed_frames: 0,
            },
            position: SEGMENT_LEN as u64,
            ordinal: 0,
            first_ordinal: 0,
            count: 0,
            rolling: 0,
            failed: false,
            provisional_sequence: true,
        })
    }
    /// Validate continuity before classifying a short final payload. This is
    /// observational: no missing bytes can advance framing or qualify a seal.
    pub(crate) fn next_header(
        &self,
        physical_offset: u64,
        encoded: &[u8; FRAME_LEN],
        max_payload: u64,
    ) -> Result<FrameHeader> {
        if self.failed {
            return Err(E::Semantics);
        }
        let header = FrameHeader::decode(encoded, max_payload)?;
        if physical_offset != self.position || header.ordinal != self.ordinal {
            return Err(E::Order);
        }
        self.position
            .checked_add(FRAME_LEN as u64)
            .and_then(|n| n.checked_add(header.payload_length))
            .ok_or(E::Overflow)?;
        self.ordinal.checked_add(1).ok_or(E::Overflow)?;
        Ok(header)
    }
    /// Fixed header work; immutable payload remains borrowed until acceptance.
    pub fn frame<'s, 'p>(
        &'s mut self,
        physical_offset: u64,
        encoded: &[u8; FRAME_LEN],
        payload: &'p [u8],
        max_payload: u64,
    ) -> Result<FrameScan<'s, 'p>> {
        if self.failed {
            return Err(E::Semantics);
        }
        self.failed = true; // Every failed begin or unfinished borrow is terminal.
        let header = FrameHeader::decode(encoded, max_payload)?;
        if physical_offset != self.position || header.ordinal != self.ordinal {
            return Err(E::Order);
        }
        if u64::try_from(payload.len()).map_err(|_| E::Overflow)? != header.payload_length {
            return Err(E::Length);
        }
        self.position
            .checked_add(FRAME_LEN as u64)
            .and_then(|n| n.checked_add(header.payload_length))
            .ok_or(E::Overflow)?;
        self.ordinal.checked_add(1).ok_or(E::Overflow)?;
        let checksum = FrameChecksum::new(encoded, max_payload)?;
        if header.kind != FrameKind::CommitSeal {
            self.rolling = crc32c::crc32c_append(self.rolling, encoded);
        }
        Ok(FrameScan {
            scan: self,
            header,
            payload,
            checksum: Some(checksum),
            cursor: 0,
            accepted: false,
            broken: false,
        })
    }
    /// Complete unsealed frames are reported, never adopted or truncated here.
    pub fn end_at(&self, physical_length: u64) -> Result<FramingEnd> {
        if self.failed {
            return Err(E::Semantics);
        }
        if physical_length != self.position {
            return Err(if physical_length < self.position {
                E::Length
            } else {
                E::Truncated
            });
        }
        Ok(FramingEnd {
            unsealed_frames: self.count,
            ..self.boundary
        })
    }
    pub fn header(&self) -> SegmentHeader {
        self.header
    }
}
impl FrameScan<'_, '_> {
    /// Total payload hashing, including both CRCs, never exceeds byte_budget/64KiB.
    pub fn step(&mut self, byte_budget: usize) -> Result<bool> {
        if self.broken {
            return Err(E::Semantics);
        }
        let result = self.step_payload(byte_budget);
        if result.is_err() {
            self.broken = true;
        }
        result
    }
    fn step_payload(&mut self, byte_budget: usize) -> Result<bool> {
        let multiplier = if self.header.kind == FrameKind::CommitSeal {
            1
        } else {
            2
        };
        let quantum = byte_budget.min(WORK_BYTES) / multiplier;
        if quantum == 0 {
            return Err(E::Pressure);
        }
        let end = self.cursor + quantum.min(self.payload.len() - self.cursor);
        let done = self
            .checksum
            .as_mut()
            .ok_or(E::Semantics)?
            .step(self.payload, quantum)?;
        if multiplier == 2 {
            self.scan.rolling =
                crc32c::crc32c_append(self.scan.rolling, &self.payload[self.cursor..end]);
        }
        self.cursor = end;
        Ok(done)
    }
    pub fn finish(mut self) -> Result<Option<CommitSeal>> {
        if self.broken {
            return Err(E::Semantics);
        }
        let crc = self.checksum.take().ok_or(E::Semantics)?.finish()?;
        if crc != self.header.checksum {
            return Err(E::Checksum);
        }
        let end = self
            .scan
            .position
            .checked_add(FRAME_LEN as u64)
            .and_then(|n| n.checked_add(self.header.payload_length))
            .ok_or(E::Overflow)?;
        let ordinal = self.scan.ordinal.checked_add(1).ok_or(E::Overflow)?;
        let seal = if self.header.kind == FrameKind::CommitSeal {
            let seal = CommitSeal::decode(self.payload)?;
            let old = self.scan.boundary;
            if self.scan.count == 0
                || seal.previous_seal_end != old.last_seal_end
                || seal.first_frame_ordinal != self.scan.first_ordinal
                || seal.data_frame_count != self.scan.count
                || seal.previous_c != old.anchor.c
                || (!self.scan.provisional_sequence
                    && old.anchor.group_sequence.checked_add(1) != Some(seal.group_sequence))
                || seal.seal_end != end
                || seal.rolling_group_crc != self.scan.rolling
                || seal.leader_epoch < old.anchor.leader_epoch
            {
                return Err(E::Semantics);
            }
            self.scan.boundary = FramingEnd {
                anchor: FramingAnchor {
                    generation: self.scan.header.generation,
                    c: seal.next_c,
                    group_sequence: seal.group_sequence,
                    leader_epoch: seal.leader_epoch,
                },
                last_seal_end: end,
                unsealed_frames: 0,
            };
            self.scan.provisional_sequence = false;
            self.scan.count = 0;
            self.scan.first_ordinal = ordinal;
            self.scan.rolling = 0;
            Some(seal)
        } else {
            self.scan.count = self.scan.count.checked_add(1).ok_or(E::Overflow)?;
            None
        };
        self.scan.position = end;
        self.scan.ordinal = ordinal;
        self.scan.failed = false;
        self.accepted = true;
        Ok(seal)
    }
}

#[cfg(test)]
mod tests;
impl Drop for FrameScan<'_, '_> {
    fn drop(&mut self) {
        if !self.accepted {
            self.scan.failed = true;
        }
    }
}
