//! KAS-4 v1 fixed storage envelopes. Payload work is explicitly incremental.
use super::{CodecError as E, Reader, Result, Writer};
use crate::identity::{BrokerUuid, ClusterId, DirectoryId, PartitionId, TopicId};
use sha2::{Digest, Sha256};

pub const SEGMENT_LEN: usize = 160;
pub const FRAME_LEN: usize = 32;
pub const SEAL_LEN: usize = 72;
pub const SNAPSHOT_LEN: usize = 112;
pub const WORK_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageIdentity {
    pub partition: PartitionId,
    pub broker: BrokerUuid,
    pub directory: DirectoryId,
}
impl StorageIdentity {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        let cluster =
            ClusterId::from_bytes(r.take(16)?.try_into().unwrap()).map_err(|_| E::Identity)?;
        let topic =
            TopicId::from_bytes(r.take(16)?.try_into().unwrap()).map_err(|_| E::Identity)?;
        let broker =
            BrokerUuid::from_bytes(r.take(16)?.try_into().unwrap()).map_err(|_| E::Identity)?;
        let directory =
            DirectoryId::from_bytes(r.take(16)?.try_into().unwrap()).map_err(|_| E::Identity)?;
        let partition = PartitionId::new(cluster, topic, r.i32()?).map_err(|_| E::Identity)?;
        Ok(Self {
            partition,
            broker,
            directory,
        })
    }
    fn write(self, w: &mut Writer<'_>) -> Result<()> {
        w.put(self.partition.cluster().as_bytes())?;
        w.put(self.partition.topic().as_bytes())?;
        w.put(self.broker.as_bytes())?;
        w.put(self.directory.as_bytes())?;
        w.i32(self.partition.index())
    }
}
fn zero(bytes: &[u8]) -> Result<()> {
    if bytes.iter().any(|b| *b != 0) {
        Err(E::Reserved)
    } else {
        Ok(())
    }
}
fn prefix(r: &mut Reader<'_>, magic: &[u8], length: u16) -> Result<()> {
    if r.take(magic.len())? != magic {
        return Err(E::Magic);
    }
    if r.u16()? != 1 {
        return Err(E::Version);
    }
    if r.u16()? != length {
        return Err(E::Length);
    }
    if r.u32()? != 0 {
        return Err(E::Flags);
    }
    Ok(())
}
fn exact(bytes: &[u8], n: usize) -> Result<()> {
    match bytes.len().cmp(&n) {
        std::cmp::Ordering::Less => Err(E::Truncated),
        std::cmp::Ordering::Greater => Err(E::Trailing),
        std::cmp::Ordering::Equal => Ok(()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentHeader {
    pub identity: StorageIdentity,
    pub leader_epoch: i32,
    pub generation: u64,
    pub base_offset: i64,
    pub predecessor_generation: u64,
    pub predecessor_c: i64,
}
impl SegmentHeader {
    /// Structural validity alone is insufficient: bind to the authoritative root.
    pub fn decode_for(bytes: &[u8], expected: StorageIdentity) -> Result<Self> {
        let value = Self::decode(bytes)?;
        if value.identity != expected {
            return Err(E::Identity);
        }
        Ok(value)
    }
    pub fn validate(self) -> Result<()> {
        if self.leader_epoch < 0
            || self.generation == 0
            || self.base_offset < 0
            || self.predecessor_c != self.base_offset
            || (self.predecessor_generation != 0 && self.predecessor_generation >= self.generation)
            || (self.predecessor_generation == 0 && self.base_offset != 0)
        {
            return Err(E::Semantics);
        }
        Ok(())
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        exact(bytes, SEGMENT_LEN)?;
        if crc32c::crc32c(&bytes[..156]) != u32::from_le_bytes(bytes[156..].try_into().unwrap()) {
            return Err(E::Checksum);
        }
        let mut r = Reader::new(bytes);
        prefix(&mut r, b"KASCLOG1", 160)?;
        let identity = StorageIdentity::read(&mut r)?;
        let value = Self {
            identity,
            leader_epoch: r.i32()?,
            generation: r.u64()?,
            base_offset: r.i64()?,
            predecessor_generation: r.u64()?,
            predecessor_c: r.i64()?,
        };
        zero(r.take(36)?)?;
        r.u32()?;
        r.finish()?;
        value.validate()?;
        Ok(value)
    }
    pub fn encode(self, out: &mut [u8; SEGMENT_LEN]) -> Result<()> {
        self.validate()?;
        let mut w = Writer::new(out);
        w.put(b"KASCLOG1")?;
        w.u16(1)?;
        w.u16(160)?;
        w.u32(0)?;
        self.identity.write(&mut w)?;
        w.i32(self.leader_epoch)?;
        w.u64(self.generation)?;
        w.i64(self.base_offset)?;
        w.u64(self.predecessor_generation)?;
        w.i64(self.predecessor_c)?;
        w.put(&[0; 36])?;
        let crc = crc32c::crc32c(&out[..156]);
        out[156..].copy_from_slice(&crc.to_le_bytes());
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum FrameKind {
    Native = 1,
    PartitionCommand = 2,
    CommitSeal = 3,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    pub kind: FrameKind,
    pub payload_length: u64,
    pub ordinal: u64,
    pub checksum: u32,
}
impl FrameHeader {
    pub fn decode(bytes: &[u8], max_payload: u64) -> Result<Self> {
        exact(bytes, FRAME_LEN)?;
        let mut r = Reader::new(bytes);
        if r.take(4)? != b"KFR1" {
            return Err(E::Magic);
        }
        let kind = match r.u16()? {
            1 => FrameKind::Native,
            2 => FrameKind::PartitionCommand,
            3 => FrameKind::CommitSeal,
            _ => return Err(E::Semantics),
        };
        if r.u16()? != 1 {
            return Err(E::Version);
        }
        let value = Self {
            kind,
            payload_length: r.u64()?,
            ordinal: r.u64()?,
            checksum: r.u32()?,
        };
        zero(r.take(4)?)?;
        value.validate(max_payload)?;
        Ok(value)
    }
    fn validate(self, max_payload: u64) -> Result<()> {
        if self.payload_length == 0 || self.payload_length > max_payload {
            return Err(E::Length);
        }
        match self.kind {
            FrameKind::CommitSeal if self.payload_length != 72 => Err(E::Length),
            FrameKind::PartitionCommand if !matches!(self.payload_length, 24 | 40 | 48) => {
                Err(E::Length)
            }
            FrameKind::Native if self.payload_length < 61 => Err(E::Length),
            _ => Ok(()),
        }
    }
    /// CRC is obtained through FrameChecksum before publication.
    pub fn encode(self, out: &mut [u8; FRAME_LEN], max_payload: u64) -> Result<()> {
        self.validate(max_payload)?;
        let mut w = Writer::new(out);
        w.put(b"KFR1")?;
        w.u16(self.kind as u16)?;
        w.u16(1)?;
        w.u64(self.payload_length)?;
        w.u64(self.ordinal)?;
        w.u32(self.checksum)?;
        w.u32(0)
    }
}

/// Header+payload CRC, excluding only the stored CRC field. Caller retains the
/// same immutable input across steps; the future owner checks ordinal/group state.
pub struct FrameChecksum {
    crc: u32,
    cursor: usize,
    length: usize,
}
impl FrameChecksum {
    pub fn new(header: &[u8; FRAME_LEN], max_payload: u64) -> Result<Self> {
        let parsed = FrameHeader::decode(header, max_payload)?;
        let length = usize::try_from(parsed.payload_length).map_err(|_| E::Overflow)?;
        let crc = crc32c::crc32c_append(crc32c::crc32c(&header[..24]), &header[28..]);
        Ok(Self {
            crc,
            cursor: 0,
            length,
        })
    }
    pub fn step(&mut self, payload: &[u8], budget: usize) -> Result<bool> {
        exact(payload, self.length)?;
        let n = budget.min(WORK_BYTES).min(self.length - self.cursor);
        if n == 0 && self.cursor < self.length {
            return Err(E::Pressure);
        }
        self.crc = crc32c::crc32c_append(self.crc, &payload[self.cursor..self.cursor + n]);
        self.cursor += n;
        Ok(self.cursor == self.length)
    }
    pub fn finish(self) -> Result<u32> {
        if self.cursor != self.length {
            Err(E::Truncated)
        } else {
            Ok(self.crc)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitSeal {
    pub group_sequence: u64,
    pub previous_seal_end: u64,
    pub first_frame_ordinal: u64,
    pub data_frame_count: u32,
    pub previous_c: i64,
    pub next_c: i64,
    pub seal_end: u64,
    pub leader_epoch: i32,
    pub rolling_group_crc: u32,
}
impl CommitSeal {
    pub fn validate(self) -> Result<()> {
        if self.group_sequence == 0
            || self.data_frame_count == 0
            || self.previous_c < 0
            || self.next_c < self.previous_c
            || self.previous_seal_end < 160
            || self.seal_end <= self.previous_seal_end
            || self.leader_epoch < 0
        {
            return Err(E::Semantics);
        }
        self.first_frame_ordinal
            .checked_add(u64::from(self.data_frame_count))
            .ok_or(E::Overflow)?;
        let minimum = self
            .previous_seal_end
            .checked_add(
                u64::from(self.data_frame_count)
                    .checked_mul(56)
                    .ok_or(E::Overflow)?,
            )
            .and_then(|n| n.checked_add(104))
            .ok_or(E::Overflow)?;
        if self.seal_end < minimum {
            return Err(E::Semantics);
        }
        Ok(())
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        exact(bytes, SEAL_LEN)?;
        let mut r = Reader::new(bytes);
        let group_sequence = r.u64()?;
        let previous_seal_end = r.u64()?;
        let first_frame_ordinal = r.u64()?;
        let data_frame_count = r.u32()?;
        zero(r.take(4)?)?;
        let previous_c = r.i64()?;
        let next_c = r.i64()?;
        let seal_end = r.u64()?;
        let leader_epoch = r.i32()?;
        zero(r.take(4)?)?;
        let rolling_group_crc = r.u32()?;
        zero(r.take(4)?)?;
        let value = Self {
            group_sequence,
            previous_seal_end,
            first_frame_ordinal,
            data_frame_count,
            previous_c,
            next_c,
            seal_end,
            leader_epoch,
            rolling_group_crc,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn encode(self, out: &mut [u8; SEAL_LEN]) -> Result<()> {
        self.validate()?;
        let mut w = Writer::new(out);
        w.u64(self.group_sequence)?;
        w.u64(self.previous_seal_end)?;
        w.u64(self.first_frame_ordinal)?;
        w.u32(self.data_frame_count)?;
        w.u32(0)?;
        w.i64(self.previous_c)?;
        w.i64(self.next_c)?;
        w.u64(self.seal_end)?;
        w.i32(self.leader_epoch)?;
        w.u32(0)?;
        w.u32(self.rolling_group_crc)?;
        w.u32(0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotKind {
    State,
    Checkpoint,
    Index,
}
impl SnapshotKind {
    fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::State => b"KASCSTA1",
            Self::Checkpoint => b"KASCCKP1",
            Self::Index => b"KASCIDX1",
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotHeader {
    pub kind: SnapshotKind,
    pub identity: StorageIdentity,
    pub revision: u64,
    pub payload_length: u64,
    pub payload_crc: u32,
}
impl SnapshotHeader {
    pub fn decode_for(
        bytes: &[u8],
        max_payload: u64,
        expected: StorageIdentity,
        kind: SnapshotKind,
    ) -> Result<Self> {
        let value = Self::decode(bytes, max_payload)?;
        if value.identity != expected || value.kind != kind {
            return Err(E::Identity);
        }
        Ok(value)
    }
    pub fn decode(bytes: &[u8], max_payload: u64) -> Result<Self> {
        exact(bytes, SNAPSHOT_LEN)?;
        if crc32c::crc32c(&bytes[..108]) != u32::from_le_bytes(bytes[108..].try_into().unwrap()) {
            return Err(E::Checksum);
        }
        let kind = match &bytes[..8] {
            b"KASCSTA1" => SnapshotKind::State,
            b"KASCCKP1" => SnapshotKind::Checkpoint,
            b"KASCIDX1" => SnapshotKind::Index,
            _ => return Err(E::Magic),
        };
        let mut r = Reader::new(bytes);
        prefix(&mut r, kind.magic(), 112)?;
        let identity = StorageIdentity::read(&mut r)?;
        zero(r.take(4)?)?;
        let value = Self {
            kind,
            identity,
            revision: r.u64()?,
            payload_length: r.u64()?,
            payload_crc: r.u32()?,
        };
        if value.revision == 0 {
            return Err(E::Semantics);
        }
        if value.payload_length > max_payload {
            return Err(E::Length);
        }
        Ok(value)
    }
    pub fn encode(self, out: &mut [u8; SNAPSHOT_LEN], max_payload: u64) -> Result<()> {
        if self.revision == 0 {
            return Err(E::Semantics);
        }
        if self.payload_length > max_payload {
            return Err(E::Length);
        }
        let mut w = Writer::new(out);
        w.put(self.kind.magic())?;
        w.u16(1)?;
        w.u16(112)?;
        w.u32(0)?;
        self.identity.write(&mut w)?;
        w.u32(0)?;
        w.u64(self.revision)?;
        w.u64(self.payload_length)?;
        w.u32(self.payload_crc)?;
        let crc = crc32c::crc32c(&out[..108]);
        out[108..].copy_from_slice(&crc.to_le_bytes());
        Ok(())
    }
}

/// SHA256/CRC32C with no allocation and at most 64KiB processed per step.
/// Full-file SHA includes header and payload; a reference cannot authorize a
/// file until identity, schema and catalog authority have also been validated.
pub struct PayloadDigest {
    sha: Sha256,
    crc: u32,
    cursor: usize,
    length: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Digests {
    pub sha256: [u8; 32],
    pub crc32c: u32,
}
impl PayloadDigest {
    pub fn new(length: usize) -> Self {
        Self {
            sha: Sha256::new(),
            crc: 0,
            cursor: 0,
            length,
        }
    }
    pub fn step(&mut self, bytes: &[u8], budget: usize) -> Result<bool> {
        exact(bytes, self.length)?;
        // SHA and CRC each scan the bytes: charge both passes to the quantum.
        let n = (budget.min(WORK_BYTES) / 2).min(self.length - self.cursor);
        if n == 0 && self.cursor < self.length {
            return Err(E::Pressure);
        }
        let chunk = &bytes[self.cursor..self.cursor + n];
        self.sha.update(chunk);
        self.crc = crc32c::crc32c_append(self.crc, chunk);
        self.cursor += n;
        Ok(self.cursor == self.length)
    }
    pub fn position(&self) -> usize {
        self.cursor
    }
    pub fn finish(self) -> Result<Digests> {
        if self.cursor != self.length {
            return Err(E::Truncated);
        }
        Ok(Digests {
            sha256: self.sha.finalize().into(),
            crc32c: self.crc,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionCommand {
    EpochStart {
        leader_epoch: i32,
        start_offset: i64,
        catalog_revision: u64,
    },
    ProducerExpire {
        producer_id: i64,
        expected_epoch: i16,
        expected_last_offset: i64,
        expected_activity_revision: u64,
        expiration_broker_time_ms: i64,
    },
    ProducerActivity {
        producer_id: i64,
        epoch: i16,
        batch_base_offset: i64,
        batch_last_offset: i64,
        activity_revision: u64,
        assigned_broker_time_ms: i64,
    },
}
impl PartitionCommand {
    pub fn encoded_len(self) -> usize {
        match self {
            Self::EpochStart { .. } => 24,
            Self::ProducerExpire { .. } => 40,
            Self::ProducerActivity { .. } => 48,
        }
    }
    pub fn validate(self) -> Result<()> {
        let valid = match self {
            Self::EpochStart {
                leader_epoch,
                start_offset,
                catalog_revision,
            } => leader_epoch >= 0 && start_offset >= 0 && catalog_revision != 0,
            Self::ProducerExpire {
                producer_id,
                expected_epoch,
                expected_last_offset,
                expected_activity_revision,
                ..
            } => {
                producer_id >= 0
                    && expected_epoch >= 0
                    && expected_last_offset >= 0
                    && expected_activity_revision != 0
            }
            Self::ProducerActivity {
                producer_id,
                epoch,
                batch_base_offset,
                batch_last_offset,
                activity_revision,
                ..
            } => {
                producer_id >= 0
                    && epoch >= 0
                    && batch_base_offset >= 0
                    && batch_last_offset >= batch_base_offset
                    && activity_revision != 0
            }
        };
        if valid { Ok(()) } else { Err(E::Semantics) }
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Reader::new(bytes);
        let kind = r.u16()?;
        if r.u16()? != 1 {
            return Err(E::Version);
        }
        let value = match kind {
            1 => Self::EpochStart {
                leader_epoch: r.i32()?,
                start_offset: r.i64()?,
                catalog_revision: r.u64()?,
            },
            2 => {
                let producer_id = r.i64()?;
                let expected_epoch = r.i16()?;
                zero(r.take(2)?)?;
                Self::ProducerExpire {
                    producer_id,
                    expected_epoch,
                    expected_last_offset: r.i64()?,
                    expected_activity_revision: r.u64()?,
                    expiration_broker_time_ms: r.i64()?,
                }
            }
            3 => {
                let producer_id = r.i64()?;
                let epoch = r.i16()?;
                zero(r.take(2)?)?;
                Self::ProducerActivity {
                    producer_id,
                    epoch,
                    batch_base_offset: r.i64()?,
                    batch_last_offset: r.i64()?,
                    activity_revision: r.u64()?,
                    assigned_broker_time_ms: r.i64()?,
                }
            }
            _ => return Err(E::UnknownRequired),
        };
        r.finish()?;
        value.validate()?;
        Ok(value)
    }
    pub fn encode(self, out: &mut [u8]) -> Result<usize> {
        self.validate()?;
        if out.len() < self.encoded_len() {
            return Err(E::Length);
        }
        let mut w = Writer::new(out);
        w.u16(match self {
            Self::EpochStart { .. } => 1,
            Self::ProducerExpire { .. } => 2,
            Self::ProducerActivity { .. } => 3,
        })?;
        w.u16(1)?;
        match self {
            Self::EpochStart {
                leader_epoch,
                start_offset,
                catalog_revision,
            } => {
                w.i32(leader_epoch)?;
                w.i64(start_offset)?;
                w.u64(catalog_revision)?;
            }
            Self::ProducerExpire {
                producer_id,
                expected_epoch,
                expected_last_offset,
                expected_activity_revision,
                expiration_broker_time_ms,
            } => {
                w.i64(producer_id)?;
                w.i16(expected_epoch)?;
                w.u16(0)?;
                w.i64(expected_last_offset)?;
                w.u64(expected_activity_revision)?;
                w.i64(expiration_broker_time_ms)?;
            }
            Self::ProducerActivity {
                producer_id,
                epoch,
                batch_base_offset,
                batch_last_offset,
                activity_revision,
                assigned_broker_time_ms,
            } => {
                w.i64(producer_id)?;
                w.i16(epoch)?;
                w.u16(0)?;
                w.i64(batch_base_offset)?;
                w.i64(batch_last_offset)?;
                w.u64(activity_revision)?;
                w.i64(assigned_broker_time_ms)?;
            }
        };
        w.finish()
    }
}
