//! Individual records, needed to look up timestamps and to rewrite batches.
//!
//! Every compression codec is coded in pure Rust: gzip and snappy by the
//! protocol crate, LZ4 by `lz4_flex` and zstd by `ruzstd`.

use crate::batch::HEADER_LEN;
use anyhow::{Context, Result, bail};
use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::compression::{Compressor, Decompressor, Gzip, Snappy};
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use std::io::{Read, Write};

/// The byte of a batch whose low bits name its codec.
const CODEC_BYTE: usize = 22;

/// One record of a batch.
pub struct Record<'a> {
    pub offset: i64,
    pub key: Option<&'a [u8]>,
    /// A record with a key and no value is a delete.
    pub has_value: bool,
    /// The record as it is in the batch, its length included.
    raw: &'a [u8],
    attributes: u8,
    timestamp_delta: i64,
    /// What follows the timestamp difference: offset difference, key, value and headers.
    rest: &'a [u8],
}

impl Record<'_> {
    pub(crate) fn timestamp_delta(&self) -> i64 {
        self.timestamp_delta
    }

    #[cfg(test)]
    pub(crate) fn rest(&self) -> &[u8] {
        self.rest
    }

    /// Append the record with another timestamp difference, and nothing else changed.
    pub(crate) fn write(&self, timestamp_delta: i64, out: &mut Vec<u8>) {
        if timestamp_delta == self.timestamp_delta {
            out.extend_from_slice(self.raw);
            return;
        }
        let mut delta = Vec::with_capacity(10);
        write_varint(timestamp_delta, &mut delta);
        write_varint((1 + delta.len() + self.rest.len()) as i64, out);
        out.push(self.attributes);
        out.extend_from_slice(&delta);
        out.extend_from_slice(self.rest);
    }
}

/// The records of a batch, decompressed.
pub fn unpack(batch: &[u8]) -> Result<Bytes> {
    let codec = match batch[CODEC_BYTE] & 0x07 {
        0 => Compression::None,
        1 => Compression::Gzip,
        2 => Compression::Snappy,
        3 => Compression::Lz4,
        4 => Compression::Zstd,
        other => bail!("unknown compression codec {other}"),
    };
    decompress(&mut Bytes::copy_from_slice(&batch[HEADER_LEN..]), codec)
}

/// Compress records with the codec named in a batch's attributes.
pub fn pack(records: Vec<u8>, attributes: i16) -> Result<Vec<u8>> {
    let mut out = BytesMut::new();
    let put = |b: &mut BytesMut| {
        b.extend_from_slice(&records);
        Ok(())
    };
    Ok(match attributes & 0x07 {
        0 => records,
        1 => {
            Gzip::compress(&mut out, put)?;
            out.into()
        }
        2 => {
            Snappy::compress(&mut out, put)?;
            out.into()
        }
        3 => {
            // Kafka's clients cannot read blocks that depend on each other.
            let frame = lz4_flex::frame::FrameInfo::new()
                .block_mode(lz4_flex::frame::BlockMode::Independent)
                .block_size(lz4_flex::frame::BlockSize::Max64KB);
            let mut encoder = lz4_flex::frame::FrameEncoder::with_frame_info(frame, Vec::new());
            encoder.write_all(&records).context("compress LZ4 batch")?;
            encoder.finish().context("compress LZ4 batch")?
        }
        4 => ruzstd::encoding::compress_to_vec(&records[..], ruzstd::encoding::CompressionLevel::Fastest),
        other => bail!("unknown compression codec {other}"),
    })
}

/// Read the `count` records that `records` must hold, and nothing else.
pub fn split(mut records: &[u8], base_offset: i64, count: i32) -> Result<Vec<Record<'_>>> {
    let mut out = Vec::new();
    for _ in 0..count {
        out.push(next(&mut records, base_offset)?);
    }
    if count < 0 || !records.is_empty() {
        bail!("batch does not hold the {count} records it counts");
    }
    Ok(out)
}

/// What a look for records without a key found.
#[derive(Debug, PartialEq, Eq)]
pub enum Keys {
    /// The places in the batch of the records that have none.
    Without(Vec<i32>),
    /// The batch does not hold the number of records it counts.
    WrongCount,
}

/// Look through `records`, which are a batch's and unpacked, for ones without a key.
pub fn keys(mut records: &[u8], count: i32) -> Result<Keys> {
    let mut without = Vec::new();
    let mut found = 0;
    while !records.is_empty() {
        if next(&mut records, 0)?.key.is_none() {
            without.push(found);
        }
        found += 1;
    }
    Ok(if found == count {
        Keys::Without(without)
    } else {
        Keys::WrongCount
    })
}

/// Read one record off the front of `records`.
fn next<'a>(records: &mut &'a [u8], base_offset: i64) -> Result<Record<'a>> {
    let start = *records;
    let mut body = read_slice(records)?.context("record of negative length")?;
    let raw = &start[..start.len() - records.len()];
    let attributes = *body.split_off_first().context("record too short")?;
    let timestamp_delta = read_varint(&mut body)?;
    let rest = body;
    let offset = base_offset.wrapping_add(read_varint(&mut body)?);
    let key = read_slice(&mut body)?;
    let has_value = read_slice(&mut body)?.is_some();
    for _ in 0..read_varint(&mut body)? {
        read_slice(&mut body)?.context("header without a name")?;
        read_slice(&mut body)?;
    }
    if !body.is_empty() {
        bail!("record is longer than its parts");
    }
    Ok(Record {
        offset,
        key,
        has_value,
        raw,
        attributes,
        timestamp_delta,
        rest,
    })
}

/// A length and that many bytes. A length of -1 means there are none.
fn read_slice<'a>(from: &mut &'a [u8]) -> Result<Option<&'a [u8]>> {
    let length = read_varint(from)?;
    if length == -1 {
        return Ok(None);
    }
    let (slice, rest) = usize::try_from(length)
        .ok()
        .and_then(|n| from.split_at_checked(n))
        .context("record reaches past its end")?;
    *from = rest;
    Ok(Some(slice))
}

/// Kafka's zigzag varint, of 32 or 64 bits.
fn read_varint(from: &mut &[u8]) -> Result<i64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *from.split_off_first().context("record cut short")?;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok((value >> 1) as i64 ^ -((value & 1) as i64));
        }
    }
    bail!("number in a record is too long")
}

fn write_varint(value: i64, out: &mut Vec<u8>) {
    let mut left = ((value << 1) ^ (value >> 63)) as u64;
    while left >= 0x80 {
        out.push(left as u8 | 0x80);
        left >>= 7;
    }
    out.push(left as u8);
}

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
