//! Decoding individual records, needed only for timestamp lookups.

use anyhow::Result;
use kafka_protocol::records::RecordBatchDecoder;

/// The offset and timestamp of every record in one batch.
pub fn timestamps(batch: &[u8]) -> Result<Vec<(i64, i64)>> {
    let mut buf = bytes::Bytes::copy_from_slice(batch);
    let set = RecordBatchDecoder::decode(&mut buf)?;
    Ok(set.records.iter().map(|r| (r.offset, r.timestamp)).collect())
}
