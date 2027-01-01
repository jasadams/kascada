//! Kafka record batches (message format v2).
//!
//! The broker stores batches exactly as clients send them. It only reads the
//! fixed batch header and rewrites two fields on append: the base offset and the
//! partition leader epoch. Neither is covered by the batch CRC, so the client's
//! checksum stays valid.

use anyhow::{Result, bail};

/// Size of the fixed v2 batch header, up to and including the record count.
pub const HEADER_LEN: usize = 61;
/// Bytes before the `batch_length` field ends: base offset (8) + length (4).
pub const LOG_OVERHEAD: usize = 12;

const BASE_OFFSET: usize = 0;
const BATCH_LENGTH: usize = 8;
const LEADER_EPOCH: usize = 12;
const MAGIC: usize = 16;
const CRC: usize = 17;
const ATTRIBUTES: usize = 21;
const LAST_OFFSET_DELTA: usize = 23;
const BASE_TIMESTAMP: usize = 27;
const MAX_TIMESTAMP: usize = 35;
const PRODUCER_ID: usize = 43;
const PRODUCER_EPOCH: usize = 51;
const BASE_SEQUENCE: usize = 53;
const RECORD_COUNT: usize = 57;

const TRANSACTIONAL_FLAG: i16 = 0x10;
const CONTROL_FLAG: i16 = 0x20;

/// The header fields of one record batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchHeader {
    pub base_offset: i64,
    /// Total size of the batch in bytes, including the 12-byte log overhead.
    pub size: usize,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub base_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub record_count: i32,
}

impl BatchHeader {
    pub fn last_offset(&self) -> i64 {
        self.base_offset + self.last_offset_delta as i64
    }

    pub fn is_transactional(&self) -> bool {
        self.attributes & TRANSACTIONAL_FLAG != 0
    }

    pub fn is_control(&self) -> bool {
        self.attributes & CONTROL_FLAG != 0
    }

    /// The last sequence number in this batch, wrapping at `i32::MAX` like Kafka.
    pub fn last_sequence(&self) -> i32 {
        if self.base_sequence < 0 {
            return -1;
        }
        let last = self.base_sequence as i64 + self.last_offset_delta as i64;
        if last > i32::MAX as i64 {
            (last - i32::MAX as i64 - 1) as i32
        } else {
            last as i32
        }
    }
}

fn i16_at(b: &[u8], at: usize) -> i16 {
    i16::from_be_bytes(b[at..at + 2].try_into().unwrap())
}
fn i32_at(b: &[u8], at: usize) -> i32 {
    i32::from_be_bytes(b[at..at + 4].try_into().unwrap())
}
fn i64_at(b: &[u8], at: usize) -> i64 {
    i64::from_be_bytes(b[at..at + 8].try_into().unwrap())
}

/// Parse a batch header from the start of `bytes` without checking the CRC.
/// `bytes` must hold at least [`HEADER_LEN`] bytes.
pub fn parse_header(bytes: &[u8]) -> Result<BatchHeader> {
    if bytes.len() < HEADER_LEN {
        bail!("record batch header truncated ({} bytes)", bytes.len());
    }
    let batch_length = i32_at(bytes, BATCH_LENGTH);
    if batch_length < (HEADER_LEN - LOG_OVERHEAD) as i32 {
        bail!("record batch length {batch_length} is too small");
    }
    let magic = bytes[MAGIC] as i8;
    if magic != 2 {
        bail!("unsupported record batch magic {magic}; only format v2 is supported");
    }
    let last_offset_delta = i32_at(bytes, LAST_OFFSET_DELTA);
    if last_offset_delta < 0 {
        bail!("negative last offset delta {last_offset_delta}");
    }
    Ok(BatchHeader {
        base_offset: i64_at(bytes, BASE_OFFSET),
        size: LOG_OVERHEAD + batch_length as usize,
        attributes: i16_at(bytes, ATTRIBUTES),
        last_offset_delta,
        base_timestamp: i64_at(bytes, BASE_TIMESTAMP),
        max_timestamp: i64_at(bytes, MAX_TIMESTAMP),
        producer_id: i64_at(bytes, PRODUCER_ID),
        producer_epoch: i16_at(bytes, PRODUCER_EPOCH),
        base_sequence: i32_at(bytes, BASE_SEQUENCE),
        record_count: i32_at(bytes, RECORD_COUNT),
    })
}

/// Check the CRC-32C of a complete batch.
pub fn crc_matches(batch: &[u8]) -> bool {
    let stored = u32::from_be_bytes(batch[CRC..CRC + 4].try_into().unwrap());
    crc32c::crc32c(&batch[ATTRIBUTES..]) == stored
}

/// Split produce request records into validated batches.
///
/// Every batch must be complete, use format v2 and carry a valid CRC.
pub fn split_and_validate(records: &[u8]) -> Result<Vec<(BatchHeader, std::ops::Range<usize>)>> {
    let mut batches = Vec::new();
    let mut at = 0;
    while at < records.len() {
        let header = parse_header(&records[at..])?;
        let end = at + header.size;
        if end > records.len() {
            bail!("record batch extends past the end of the request");
        }
        if !crc_matches(&records[at..end]) {
            bail!("record batch CRC mismatch");
        }
        // Codecs 0-4: none, gzip, snappy, lz4, zstd.
        if header.attributes & 0x07 > 4 {
            bail!("unknown compression codec {}", header.attributes & 0x07);
        }
        if header.record_count != header.last_offset_delta + 1 {
            bail!(
                "record count {} does not match last offset delta {}",
                header.record_count,
                header.last_offset_delta
            );
        }
        batches.push((header, at..end));
        at = end;
    }
    if batches.is_empty() {
        bail!("produce request contained no record batches");
    }
    Ok(batches)
}

/// The control batch that ends a transaction, as Kafka writes it. The caller assigns its offset.
pub fn marker(producer_id: i64, epoch: i16, commit: bool, timestamp: i64) -> Vec<u8> {
    // One record. Its key is a version (0) and the type (0 abort, 1 commit); its value
    // is a version (0) and the coordinator epoch (0).
    let mut record = *b"\x20\0\0\0\x08\0\0\0\0\x0c\0\0\0\0\0\0\0";
    record[8] = u8::from(commit);
    let mut b = vec![0u8; HEADER_LEN];
    b.extend_from_slice(&record);
    let length = (b.len() - LOG_OVERHEAD) as i32;
    b[BATCH_LENGTH..BATCH_LENGTH + 4].copy_from_slice(&length.to_be_bytes());
    b[MAGIC] = 2;
    b[ATTRIBUTES..ATTRIBUTES + 2].copy_from_slice(&(TRANSACTIONAL_FLAG | CONTROL_FLAG).to_be_bytes());
    b[BASE_TIMESTAMP..BASE_TIMESTAMP + 8].copy_from_slice(&timestamp.to_be_bytes());
    b[MAX_TIMESTAMP..MAX_TIMESTAMP + 8].copy_from_slice(&timestamp.to_be_bytes());
    b[PRODUCER_ID..PRODUCER_ID + 8].copy_from_slice(&producer_id.to_be_bytes());
    b[PRODUCER_EPOCH..PRODUCER_EPOCH + 2].copy_from_slice(&epoch.to_be_bytes());
    b[BASE_SEQUENCE..BASE_SEQUENCE + 4].copy_from_slice(&(-1i32).to_be_bytes());
    b[RECORD_COUNT..RECORD_COUNT + 4].copy_from_slice(&1i32.to_be_bytes());
    let crc = crc32c::crc32c(&b[ATTRIBUTES..]);
    b[CRC..CRC + 4].copy_from_slice(&crc.to_be_bytes());
    b
}

/// Whether a marker built by [`marker`] commits its transaction.
pub fn marker_commits(batch: &[u8]) -> bool {
    // The type is the last byte of the key, 8 bytes into the record.
    batch[HEADER_LEN + 8] == 1
}

/// Assign the broker's base offset and leader epoch to a batch in place.
pub fn assign(batch: &mut [u8], base_offset: i64, leader_epoch: i32) {
    batch[BASE_OFFSET..BASE_OFFSET + 8].copy_from_slice(&base_offset.to_be_bytes());
    batch[LEADER_EPOCH..LEADER_EPOCH + 4].copy_from_slice(&leader_epoch.to_be_bytes());
}

#[cfg(test)]
pub mod test_support {
    /// Build a minimal valid v2 batch with `count` empty records.
    pub fn batch(count: i32, timestamp: i64, producer_id: i64, epoch: i16, sequence: i32) -> Vec<u8> {
        let mut records = Vec::new();
        for i in 0..count {
            // Record: length, attributes, timestamp delta, offset delta, key, value, headers.
            let body = [0u8, 0, zigzag(i as i64), zigzag(-1), zigzag(-1), 0];
            records.push(zigzag(body.len() as i64));
            records.extend_from_slice(&body);
        }
        let mut b = Vec::new();
        b.extend_from_slice(&0i64.to_be_bytes());
        let length = (super::HEADER_LEN - super::LOG_OVERHEAD + records.len()) as i32;
        b.extend_from_slice(&length.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes());
        b.push(2);
        b.extend_from_slice(&0u32.to_be_bytes());
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&(count - 1).to_be_bytes());
        b.extend_from_slice(&timestamp.to_be_bytes());
        b.extend_from_slice(&timestamp.to_be_bytes());
        b.extend_from_slice(&producer_id.to_be_bytes());
        b.extend_from_slice(&epoch.to_be_bytes());
        b.extend_from_slice(&sequence.to_be_bytes());
        b.extend_from_slice(&count.to_be_bytes());
        b.extend_from_slice(&records);
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        b
    }

    /// Mark a batch as part of a transaction.
    pub fn transactional(mut b: Vec<u8>) -> Vec<u8> {
        b[22] |= super::TRANSACTIONAL_FLAG as u8;
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        b
    }

    fn zigzag(v: i64) -> u8 {
        let z = ((v << 1) ^ (v >> 63)) as u64;
        assert!(z < 128, "test helper only encodes single-byte varints");
        z as u8
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::batch;
    use super::*;

    #[test]
    fn parses_and_validates_a_batch() {
        let b = batch(3, 1_000, 7, 1, 10);
        let parsed = split_and_validate(&b).unwrap();
        assert_eq!(parsed.len(), 1);
        let h = parsed[0].0;
        assert_eq!(h.size, b.len());
        assert_eq!(h.last_offset_delta, 2);
        assert_eq!(h.record_count, 3);
        assert_eq!(h.producer_id, 7);
        assert_eq!(h.producer_epoch, 1);
        assert_eq!(h.base_sequence, 10);
        assert_eq!(h.last_sequence(), 12);
        assert_eq!(h.max_timestamp, 1_000);
    }

    #[test]
    fn assigning_offsets_keeps_the_crc_valid() {
        let mut b = batch(2, 5, -1, -1, -1);
        assign(&mut b, 42, 3);
        assert!(crc_matches(&b));
        let h = parse_header(&b).unwrap();
        assert_eq!(h.base_offset, 42);
        assert_eq!(h.last_offset(), 43);
    }

    #[test]
    fn rejects_corruption_and_truncation() {
        let mut b = batch(1, 5, -1, -1, -1);
        let last = b.len() - 1;
        b[last] ^= 0xff;
        assert!(split_and_validate(&b).is_err());
        let b = batch(1, 5, -1, -1, -1);
        assert!(split_and_validate(&b[..b.len() - 1]).is_err());
        let mut unknown_codec = batch(1, 5, -1, -1, -1);
        unknown_codec[22] |= 0x07;
        let crc = crc32c::crc32c(&unknown_codec[21..]);
        unknown_codec[17..21].copy_from_slice(&crc.to_be_bytes());
        assert!(split_and_validate(&unknown_codec).is_err());
        assert!(split_and_validate(&[]).is_err());
    }

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    /// Markers written by Apache Kafka 4.4.0.
    #[test]
    fn markers_match_kafkas_bytes() {
        let commit = hex(concat!(
            "0000000000000001000000420000000002d26e1826003000000000",
            "000001a2d385c5b8000001a2d385c5b800000000000000220000ffffffff00000001",
            "2000000008000000010c00000000000000",
        ));
        let abort = hex(concat!(
            "000000000000000300000042000000000294d3388d003000000000",
            "000001a2d385c5dc000001a2d385c5dc00000000000000220000ffffffff00000001",
            "2000000008000000000c00000000000000",
        ));
        for (kafka, offset, timestamp, commits) in [(commit, 1, 0x1a2d385c5b8, true), (abort, 3, 0x1a2d385c5dc, false)]
        {
            let mut ours = marker(34, 0, commits, timestamp);
            assign(&mut ours, offset, 0);
            assert_eq!(ours, kafka);
            assert_eq!(marker_commits(&kafka), commits);
            let header = split_and_validate(&kafka).unwrap()[0].0;
            assert!(header.is_transactional() && header.is_control());
        }
    }

    #[test]
    fn sequence_wraps_like_kafka() {
        let mut h = parse_header(&batch(3, 0, 1, 0, i32::MAX - 1)).unwrap();
        assert_eq!(h.last_sequence(), 0);
        h.base_sequence = -1;
        assert_eq!(h.last_sequence(), -1);
    }
}
