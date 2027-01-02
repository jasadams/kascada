//! Kafka record batches (message format v2).
//!
//! The broker stores batches exactly as clients send them. On append it only reads the
//! fixed batch header and rewrites two fields: the base offset and the partition
//! leader epoch. Neither is covered by the batch CRC, so the client's checksum stays
//! valid. Compaction writes a batch again, see [`rewrite`].

use crate::records;
use anyhow::{Context, Result, bail};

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
const LOG_APPEND_TIME_FLAG: i16 = 0x08;
const DELETE_HORIZON_FLAG: i16 = 0x40;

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

    /// When this batch's deletes may go, if compaction has stored a time for that.
    pub fn delete_horizon(&self) -> Option<i64> {
        (self.attributes & DELETE_HORIZON_FLAG != 0).then_some(self.base_timestamp)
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
    seal(&mut b);
    b
}

/// Whether a marker commits its transaction. One that has a time for deletes to go holds
/// its record at another place than one built by [`marker`].
pub fn marker_commits(batch: &[u8]) -> Result<bool> {
    let unpacked = records::unpack(batch)?;
    let count = parse_header(batch)?.record_count;
    let records = records::split(&unpacked, 0, count)?;
    // The key is a version and then the type.
    match records.first().and_then(|r| r.key) {
        Some([_, _, 0, 0]) => Ok(false),
        Some([_, _, 0, 1]) => Ok(true),
        key => bail!("not a commit or abort marker: key {key:?}"),
    }
}

/// Write a batch again with only the records `keep` wants, as compaction does. `None`
/// when it wants none. A batch that loses nothing comes back byte for byte.
///
/// The records that stay are copied as they are, and the codec, the first and last
/// offset, the producer and the sequence numbers stay. The base timestamp stays too, even
/// when the first record goes, where Kafka moves it: a record's time is the same either way.
///
/// `delete_horizon` is the time for deletes to go. It is stored, in Kafka's format, if the
/// batch has none yet and a record without a value stays, or the batch is a marker. Give it
/// for a marker only when nothing of its transaction is left.
pub fn rewrite(
    batch: &[u8],
    delete_horizon: Option<i64>,
    mut keep: impl FnMut(&Record) -> bool,
) -> Result<Option<Vec<u8>>> {
    let header = parse_header(batch)?;
    if header.size != batch.len() {
        bail!("record batch of {} bytes says it has {}", batch.len(), header.size);
    }
    if !crc_matches(batch) {
        bail!("record batch CRC mismatch");
    }
    let unpacked = records::unpack(batch)?;
    let all = records::split(&unpacked, header.base_offset, header.record_count)?;
    let count = all.len();
    let kept: Vec<Record> = all.into_iter().filter(|r| keep(r)).collect();
    if kept.is_empty() {
        return Ok(None);
    }
    let has_horizon = header.attributes & DELETE_HORIZON_FLAG != 0;
    let horizon = delete_horizon.filter(|_| !has_horizon && (header.is_control() || kept.iter().any(|r| !r.has_value)));
    if kept.len() == count && horizon.is_none() {
        return Ok(Some(batch.to_vec()));
    }

    // A record's time is the base timestamp and its difference, so the differences move
    // against the base timestamp.
    let base_timestamp = horizon.unwrap_or(header.base_timestamp);
    let shift = header.base_timestamp.wrapping_sub(base_timestamp);
    let mut records = Vec::new();
    for record in &kept {
        record.write(record.timestamp_delta().wrapping_add(shift), &mut records);
    }
    // With LogAppendTime the newest time is the time of every record, and stays.
    let max_timestamp = if header.attributes & LOG_APPEND_TIME_FLAG != 0 {
        header.max_timestamp
    } else {
        let times = kept
            .iter()
            .map(|r| header.base_timestamp.wrapping_add(r.timestamp_delta()));
        times.max().unwrap_or(header.max_timestamp)
    };
    let attributes = header.attributes | if horizon.is_some() { DELETE_HORIZON_FLAG } else { 0 };

    let mut out = batch[..HEADER_LEN].to_vec();
    out.extend_from_slice(&records::pack(records, attributes)?);
    let length = i32::try_from(out.len() - LOG_OVERHEAD).context("rewritten batch is too large")?;
    out[BATCH_LENGTH..BATCH_LENGTH + 4].copy_from_slice(&length.to_be_bytes());
    out[ATTRIBUTES..ATTRIBUTES + 2].copy_from_slice(&attributes.to_be_bytes());
    out[BASE_TIMESTAMP..BASE_TIMESTAMP + 8].copy_from_slice(&base_timestamp.to_be_bytes());
    out[MAX_TIMESTAMP..MAX_TIMESTAMP + 8].copy_from_slice(&max_timestamp.to_be_bytes());
    out[RECORD_COUNT..RECORD_COUNT + 4].copy_from_slice(&(kept.len() as i32).to_be_bytes());
    seal(&mut out);
    Ok(Some(out))
}

/// Write a batch's checksum over its contents.
fn seal(batch: &mut [u8]) {
    let crc = crc32c::crc32c(&batch[ATTRIBUTES..]);
    batch[CRC..CRC + 4].copy_from_slice(&crc.to_be_bytes());
}

pub use crate::records::Record;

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
    use crate::compacted;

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

    /// Every field of the header but the base timestamp, the length and the checksum,
    /// which the comments below are about.
    const SAME_AS_KAFKA: [std::ops::Range<usize>; 3] = [0..8, 12..17, 21..27];
    const SAME_AS_KAFKA_AFTER_TIMES: std::ops::Range<usize> = 35..HEADER_LEN;

    /// What a client reads of a record: its offset, time, key and value.
    type Seen = (i64, i64, Option<bytes::Bytes>, Option<bytes::Bytes>);

    fn seen(batch: &[u8]) -> Vec<Seen> {
        let header = parse_header(batch).unwrap();
        let appended = header.attributes & 0x08 != 0;
        compacted::decode(batch)
            .into_iter()
            .map(|r| {
                // With LogAppendTime every record has the batch's newest time.
                let time = if appended { header.max_timestamp } else { r.timestamp };
                (r.offset, time, r.key, r.value)
            })
            .collect()
    }

    /// Each record's bytes from its offset on: offset, key, value and headers.
    fn after_times(batch: &[u8]) -> Vec<Vec<u8>> {
        let unpacked = crate::records::unpack(batch).unwrap();
        crate::records::split(&unpacked, 0, parse_header(batch).unwrap().record_count)
            .unwrap()
            .iter()
            .map(|r| r.rest().to_vec())
            .collect()
    }

    fn compare_with_kafka(input: &str, output: &str) {
        let after = compacted::batches(output);
        let mut compared = 0;
        for (i, before) in compacted::batches(input).iter().enumerate() {
            let what = format!("{input}, batch {i}");
            let kafka = compacted::counterpart(before, &after);
            let ours = compacted::rewrite_as(before, kafka);
            let (Some(ours), Some(kafka)) = (&ours, kafka) else {
                assert_eq!(ours.as_deref(), kafka, "{what}");
                continue;
            };
            compared += 1;
            if kafka == before {
                assert_eq!(ours, before, "{what}: a batch that loses nothing changed");
                continue;
            }
            for range in SAME_AS_KAFKA.into_iter().chain([SAME_AS_KAFKA_AFTER_TIMES]) {
                assert_eq!(
                    ours[range.clone()],
                    kafka[range.clone()],
                    "{what}: header bytes {range:?}"
                );
            }
            let header = parse_header(ours).unwrap();
            assert_eq!(header.size, ours.len(), "{what}");
            assert!(crc_matches(ours), "{what}");
            // The base timestamp is Kafka's where a time for deletes is stored. Elsewhere
            // it stays, because the records that stay are copied as they are. Kafka makes
            // it the first kept record's time when the first record goes, which no client
            // can tell: a record's time is the same either way.
            let stored = !compacted::has_delete_horizon(before) && compacted::has_delete_horizon(kafka);
            let expected = if stored { kafka } else { before.as_slice() };
            assert_eq!(
                header.base_timestamp,
                parse_header(expected).unwrap().base_timestamp,
                "{what}"
            );
            assert_eq!(seen(ours), seen(kafka), "{what}");
            assert_eq!(after_times(ours), after_times(kafka), "{what}");
        }
        assert!(compared > 0, "{input}: nothing compared");
    }

    #[test]
    fn rewrites_batches_as_kafka_does() {
        for name in compacted::DATA {
            compare_with_kafka(&format!("{name}.produced"), &format!("{name}.compacted"));
            compare_with_kafka(&format!("{name}.compacted"), &format!("{name}.compacted-again"));
        }
        compare_with_kafka("transactions.produced", "transactions.compacted");
    }

    /// With LogAppendTime the newest time is the time of every record, whatever base
    /// timestamp and difference say.
    #[test]
    fn the_newest_time_stays_with_log_append_time() {
        for before in compacted::batches("append-time.produced") {
            let header = parse_header(&before).unwrap();
            let first = header.base_offset;
            let Some(after) = rewrite(&before, Some(1), |r| r.offset == first).unwrap() else {
                panic!("the first record went");
            };
            assert_eq!(parse_header(&after).unwrap().max_timestamp, header.max_timestamp);
        }
    }

    /// The differences are negative when the time to go is after the records, and
    /// positive when it is before them.
    #[test]
    fn a_time_for_deletes_keeps_every_records_time() {
        for name in compacted::DATA.into_iter().filter(|n| *n != "append-time") {
            for before in compacted::batches(&format!("{name}.produced")) {
                for horizon in [0, i64::from(u32::MAX), 4_000_000_000_000] {
                    let after = rewrite(&before, Some(horizon), |_| true).unwrap().unwrap();
                    let has_delete = seen(&before).iter().any(|r| r.3.is_none());
                    assert_eq!(compacted::has_delete_horizon(&after), has_delete);
                    if has_delete {
                        assert_eq!(parse_header(&after).unwrap().base_timestamp, horizon);
                    } else {
                        assert_eq!(after, before);
                    }
                    assert_eq!(seen(&after), seen(&before), "{name} {horizon}");
                    assert_eq!(after_times(&after), after_times(&before), "{name} {horizon}");
                }
            }
        }
    }

    #[test]
    fn no_record_kept_gives_no_batch() {
        for before in compacted::batches("none.produced") {
            assert_eq!(rewrite(&before, Some(1), |_| false).unwrap(), None);
        }
    }

    #[test]
    fn a_damaged_batch_is_never_rewritten() {
        for name in ["none.produced", "zstd.produced", "transactions.compacted"] {
            for before in compacted::batches(name) {
                // The base offset and the leader epoch are the broker's, outside the checksum.
                for at in (BATCH_LENGTH..LEADER_EPOCH).chain(MAGIC..before.len()) {
                    let mut damaged = before.clone();
                    damaged[at] ^= 0x01;
                    assert!(rewrite(&damaged, None, |_| true).is_err(), "{name}, byte {at}");
                }
                assert!(rewrite(&before[..before.len() - 1], None, |_| true).is_err());
                assert!(rewrite(&before[..HEADER_LEN - 1], None, |_| true).is_err());
            }
        }
    }

    /// A batch whose checksum is right over records that cannot be read.
    #[test]
    fn records_that_cannot_be_read_are_an_error() {
        let good = batch(3, 1_000, -1, -1, -1);
        let sealed = |mut b: Vec<u8>| {
            let length = (b.len() - LOG_OVERHEAD) as i32;
            b[BATCH_LENGTH..BATCH_LENGTH + 4].copy_from_slice(&length.to_be_bytes());
            let crc = crc32c::crc32c(&b[ATTRIBUTES..]);
            b[CRC..CRC + 4].copy_from_slice(&crc.to_be_bytes());
            b
        };
        assert!(rewrite(&sealed(good.clone()), None, |_| true).is_ok());
        let changed = |at: usize, value: u8| {
            let mut b = good.clone();
            b[at] = value;
            sealed(b)
        };
        let mut cases = vec![
            // Fewer and more records than the header counts.
            changed(RECORD_COUNT + 3, 2),
            changed(RECORD_COUNT + 3, 4),
            changed(RECORD_COUNT, 0xff),
            // A record longer than what is left, of negative length, and shorter than its parts.
            changed(HEADER_LEN, 0x7e),
            changed(HEADER_LEN, 0x01),
            changed(HEADER_LEN, 0x0a),
            // A key longer than the record.
            changed(HEADER_LEN + 4, 0x40),
        ];
        // A record cut short, and a number that never ends.
        cases.push(sealed(good[..good.len() - 1].to_vec()));
        cases.push(sealed([&good[..HEADER_LEN], &[0xff; 20]].concat()));
        // One record, given as the bytes after its length: attributes, timestamp
        // difference, offset difference, key, value, headers.
        let one = |body: &[u8]| {
            let mut b = good[..HEADER_LEN].to_vec();
            b[RECORD_COUNT..].copy_from_slice(&1i32.to_be_bytes());
            b.push(2 * body.len() as u8);
            b.extend_from_slice(body);
            sealed(b)
        };
        assert!(rewrite(&one(&[0, 0, 0, 1, 1, 0]), None, |_| true).is_ok());
        // A byte after the headers.
        cases.push(one(&[0, 0, 0, 1, 1, 0, 0]));
        // A number of more than 64 bits.
        cases.push(one(&[&[0][..], &[0x80; 10], &[0, 1, 1, 0]].concat()));
        // A header with no name.
        cases.push(one(&[0, 0, 0, 1, 1, 2, 1, 1]));
        // Fewer than no records.
        let mut none = good[..HEADER_LEN].to_vec();
        none[RECORD_COUNT..].copy_from_slice(&(-1i32).to_be_bytes());
        cases.push(sealed(none));
        for name in ["gzip", "snappy", "lz4", "zstd"] {
            // Not compressed in the way the attributes say.
            let mut b = compacted::batches(&format!("{name}.produced"))[0].clone();
            b[HEADER_LEN..].fill(0x55);
            cases.push(sealed(b));
        }
        for (i, case) in cases.iter().enumerate() {
            assert!(rewrite(case, None, |_| true).is_err(), "case {i}");
        }
    }

    /// Kafka's markers with a time to go, which are three bytes longer.
    #[test]
    fn reads_markers_that_have_a_time_to_go() {
        let markers: Vec<_> = compacted::batches("transactions.compacted")
            .into_iter()
            .filter(|b| parse_header(b).unwrap().is_control() && compacted::has_delete_horizon(b))
            .collect();
        let commits: Vec<bool> = markers.iter().map(|m| marker_commits(m).unwrap()).collect();
        assert_eq!(commits, [true, false]);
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
            assert_eq!(marker_commits(&kafka).unwrap(), commits);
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
