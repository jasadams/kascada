//! The batches in `tests/fixtures/compaction`: what Apache Kafka was given and what it
//! wrote when it compacted them.

#![allow(dead_code)] // Each test target uses its own part of it.

use bytes::Bytes;
use kafka_protocol::records::{Compression, Record, RecordBatchDecoder};
use std::io::Read;

pub const DATA: [&str; 6] = ["none", "gzip", "snappy", "lz4", "zstd", "append-time"];

const DELETE_HORIZON_FLAG: u8 = 0x40;

/// The batches of one file.
pub fn batches(name: &str) -> Vec<Vec<u8>> {
    let path = format!("{}/tests/fixtures/compaction/{name}", env!("CARGO_MANIFEST_DIR"));
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let mut at = 0;
    let mut batches = Vec::new();
    while at < bytes.len() {
        let size = kascada::batch::parse_header(&bytes[at..]).unwrap().size;
        batches.push(bytes[at..at + size].to_vec());
        at += size;
    }
    batches
}

/// The batch that starts where `batch` does, if it is still there.
pub fn counterpart<'a>(batch: &[u8], others: &'a [Vec<u8>]) -> Option<&'a [u8]> {
    others.iter().find(|b| b[..8] == batch[..8]).map(Vec::as_slice)
}

pub fn has_delete_horizon(batch: &[u8]) -> bool {
    batch[22] & DELETE_HORIZON_FLAG != 0
}

/// The records of a batch as the protocol crate reads them, which is not how the broker does.
pub fn decode(batch: &[u8]) -> Vec<Record> {
    let mut buf = Bytes::copy_from_slice(batch);
    RecordBatchDecoder::decode_with_custom_compression(&mut buf, Some(decompress))
        .unwrap()
        .records
}

fn decompress(compressed: &mut Bytes, compression: Compression) -> anyhow::Result<Bytes> {
    use kafka_protocol::compression::{Decompressor, Gzip, Snappy};
    let mut out = Vec::new();
    match compression {
        Compression::None => return Ok(std::mem::take(compressed)),
        Compression::Gzip => return Gzip::decompress(compressed, |b| Ok(std::mem::take(b))),
        Compression::Snappy => return Snappy::decompress(compressed, |b| Ok(std::mem::take(b))),
        Compression::Lz4 => {
            lz4_flex::frame::FrameDecoder::new(compressed.as_ref()).read_to_end(&mut out)?;
        }
        Compression::Zstd => {
            ruzstd::decoding::StreamingDecoder::new(compressed.as_ref())?.read_to_end(&mut out)?;
        }
    }
    Ok(Bytes::from(out))
}

/// Rewrite `input` so that it keeps what Kafka kept, and stores the time for deletes to
/// go where Kafka stored one.
pub fn rewrite_as(input: &[u8], kafka: Option<&[u8]>) -> Option<Vec<u8>> {
    let kept: Vec<i64> = kafka.map_or_else(Vec::new, |k| decode(k).iter().map(|r| r.offset).collect());
    let new_horizon = kafka
        .filter(|k| has_delete_horizon(k) && !has_delete_horizon(input))
        .map(|k| i64::from_be_bytes(k[27..35].try_into().unwrap()));
    // A marker is given a time only when nothing of its transaction is left. For other
    // batches any time will do: it is stored only if a delete is left and there is none.
    let control = kascada::batch::parse_header(input).unwrap().is_control();
    let horizon = new_horizon.or((!control).then_some(42));
    kascada::batch::rewrite(input, horizon, |r| kept.contains(&r.offset)).unwrap()
}
