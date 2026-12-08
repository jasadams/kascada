//! Decoding individual records, needed only for timestamp lookups.
//!
//! Every compression codec is decoded in pure Rust: gzip and snappy by the
//! protocol crate, LZ4 by `lz4_flex` and zstd by `ruzstd`.

use anyhow::{Context, Result};
use bytes::{Buf, Bytes};
use kafka_protocol::compression::{Decompressor, Gzip, Snappy};
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use std::io::Read;

/// The offset and timestamp of every record in one batch.
pub fn timestamps(batch: &[u8]) -> Result<Vec<(i64, i64)>> {
    let mut buf = Bytes::copy_from_slice(batch);
    let set = RecordBatchDecoder::decode_with_custom_compression(&mut buf, Some(decompress))?;
    Ok(set.records.iter().map(|r| (r.offset, r.timestamp)).collect())
}

fn decompress(compressed: &mut Bytes, compression: Compression) -> Result<Bytes> {
    let take = |b: &mut Bytes| Ok(b.copy_to_bytes(b.remaining()));
    match compression {
        Compression::None => take(compressed),
        Compression::Gzip => Gzip::decompress(compressed, take),
        Compression::Snappy => Snappy::decompress(compressed, take),
        Compression::Lz4 => {
            // Kafka uses the LZ4 frame format.
            let mut out = Vec::new();
            lz4_flex::frame::FrameDecoder::new(compressed.as_ref())
                .read_to_end(&mut out)
                .context("decompress LZ4 batch")?;
            Ok(Bytes::from(out))
        }
        Compression::Zstd => {
            // A batch may hold several concatenated zstd frames.
            let mut out = Vec::new();
            let mut input: &[u8] = compressed.as_ref();
            while !input.is_empty() {
                let mut decoder = ruzstd::decoding::StreamingDecoder::new(&mut input)
                    .map_err(|e| anyhow::anyhow!("decompress zstd batch: {e}"))?;
                decoder.read_to_end(&mut out).context("decompress zstd batch")?;
            }
            Ok(Bytes::from(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;
    use kafka_protocol::records::{Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
    use std::io::Write;

    fn records() -> Vec<Record> {
        (0..20)
            .map(|i| Record {
                transactional: false,
                control: false,
                partition_leader_epoch: 0,
                producer_id: -1,
                producer_epoch: -1,
                timestamp_type: TimestampType::Creation,
                offset: i,
                // The encoder groups records into one batch while offset - sequence is constant.
                sequence: i as i32,
                timestamp: 1_000 + i * 10,
                key: None,
                value: Some(Bytes::from(vec![b'v'; 200])),
                headers: Default::default(),
                delete_horizon: false,
            })
            .collect()
    }

    /// Encode a batch. The protocol crate compresses gzip and snappy itself;
    /// LZ4 and zstd use the same pure-Rust crates the broker decodes with.
    fn encoded(compression: Compression) -> Vec<u8> {
        let mut buf = BytesMut::new();
        let options = RecordEncodeOptions {
            version: 2,
            compression,
        };
        let compress = |input: &mut BytesMut, out: &mut BytesMut, c: Compression| -> Result<()> {
            match c {
                Compression::Lz4 => {
                    let mut e = lz4_flex::frame::FrameEncoder::new(Vec::new());
                    e.write_all(input)?;
                    out.extend_from_slice(&e.finish()?);
                }
                Compression::Zstd => out.extend_from_slice(&ruzstd::encoding::compress_to_vec(
                    &input[..],
                    ruzstd::encoding::CompressionLevel::Fastest,
                )),
                _ => unreachable!(),
            }
            Ok(())
        };
        let records = records();
        match compression {
            Compression::Lz4 | Compression::Zstd => {
                RecordBatchEncoder::encode_with_custom_compression(&mut buf, records.iter(), &options, Some(compress))
            }
            _ => RecordBatchEncoder::encode(&mut buf, records.iter(), &options),
        }
        .unwrap();
        buf.to_vec()
    }

    #[test]
    fn decodes_every_compression_codec() {
        for c in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let ts = timestamps(&encoded(c)).unwrap();
            assert_eq!(ts.len(), 20, "{c:?}");
            assert_eq!(ts[5], (5, 1_050), "{c:?}");
        }
    }
}
