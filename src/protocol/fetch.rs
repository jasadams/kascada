//! Fetch11 fixed-capacity borrowed decoder and exact response encoder.
use super::codec::{Error, Reader, Writer};
pub(crate) const PARTITIONS: usize = 128;
#[derive(Clone, Copy)]
pub(crate) struct Partition<'a> {
    pub topic: &'a str,
    pub index: i32,
    pub epoch: i32,
    pub offset: i64,
    pub max_bytes: i32,
}
pub(crate) struct Fetch<'a> {
    pub correlation: i32,
    pub wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub id: i32,
    pub epoch: i32,
    pub invalid: bool,
    pub partitions: [Option<Partition<'a>>; PARTITIONS],
    pub forgotten: [Option<(&'a str, i32)>; PARTITIONS],
    pub count: usize,
}
impl<'a> Fetch<'a> {
    pub fn decode(input: &'a [u8], max_topics: usize) -> Result<Self, Error> {
        let mut r = Reader { input, at: 0 };
        if (r.i16()?, r.i16()?) != (1, 11) {
            return Err(Error::Unsupported);
        }
        let correlation = r.i32()?;
        r.string(true)?;
        let replica = r.i32()?;
        let wait_ms = r.i32()?;
        let min_bytes = r.i32()?;
        let max_bytes = r.i32()?;
        let isolation = r.take(1)?[0];
        let id = r.i32()?;
        let epoch = r.i32()?;
        let mut result = Self {
            correlation,
            wait_ms,
            min_bytes,
            max_bytes,
            id,
            epoch,
            invalid: replica != -1
                || wait_ms < 0
                || min_bytes < 0
                || max_bytes < 0
                || isolation > 1
                || id < 0
                || epoch < -1,
            partitions: [None; PARTITIONS],
            forgotten: [None; PARTITIONS],
            count: 0,
        };
        let topics = bounded_count(&mut r, max_topics.min(PARTITIONS), 6)?;
        for _ in 0..topics {
            let topic = r.string(false)?.unwrap();
            let count = bounded_count(&mut r, PARTITIONS - result.count, 28)?;
            for _ in 0..count {
                let index = r.i32()?;
                let epoch = r.i32()?;
                let offset = i64::from_be_bytes(r.take(8)?.try_into().unwrap());
                r.take(8)?; // follower log start, not consumer's seek offset
                let max_bytes = r.i32()?;
                result.invalid |= topic.is_empty()
                    || topic.len() > 249
                    || index < 0
                    || epoch < -1
                    || max_bytes < 0
                    || result.partitions[..result.count]
                        .iter()
                        .flatten()
                        .any(|p| p.topic == topic && p.index == index);
                result.partitions[result.count] = Some(Partition {
                    topic,
                    index,
                    epoch,
                    offset,
                    max_bytes,
                });
                result.count += 1;
            }
        }
        let topics = bounded_count(&mut r, max_topics.min(PARTITIONS), 6)?;
        let mut at = 0;
        for _ in 0..topics {
            let topic = r.string(false)?.unwrap();
            let count = bounded_count(&mut r, PARTITIONS - at, 4)?;
            for _ in 0..count {
                let index = r.i32()?;
                result.invalid |= topic.is_empty() || topic.len() > 249 || index < 0;
                result.forgotten[at] = Some((topic, index));
                at += 1;
            }
        }
        r.string(false)?; // rack is irrelevant to single-replica ownership
        if r.at != input.len() {
            return Err(Error::Invalid);
        }
        Ok(result)
    }
}
fn bounded_count(r: &mut Reader<'_>, max: usize, item: usize) -> Result<usize, Error> {
    let n = usize::try_from(r.i32()?).map_err(|_| Error::Invalid)?;
    if n > max || n > r.input.len().saturating_sub(r.at) / item {
        return Err(Error::Invalid);
    }
    Ok(n)
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Metadata {
    pub error: i16,
    pub hw: i64,
    pub l: i64,
}
impl Metadata {
    pub const fn refusal(error: i16) -> Self {
        Self {
            error,
            hw: -1,
            l: -1,
        }
    }
}
pub(crate) struct ResultPartition<'a> {
    pub topic: &'a str,
    pub index: i32,
    pub metadata: Metadata,
    pub records: &'a [u8],
    pub include: bool,
}
pub(crate) fn encode(
    correlation: i32,
    error: i16,
    id: i32,
    results: &[ResultPartition<'_>],
    output: Option<&mut [u8]>,
) -> Result<usize, Error> {
    encode_inner(correlation, error, id, results, output, None)
}
pub(crate) fn encode_headers(
    correlation: i32,
    error: i16,
    id: i32,
    results: &[ResultPartition<'_>],
    output: &mut [u8],
    locations: &mut [usize; PARTITIONS],
) -> Result<usize, Error> {
    encode_inner(
        correlation,
        error,
        id,
        results,
        Some(output),
        Some(locations),
    )
}
fn encode_inner(
    correlation: i32,
    error: i16,
    id: i32,
    results: &[ResultPartition<'_>],
    output: Option<&mut [u8]>,
    mut locations: Option<&mut [usize; PARTITIONS]>,
) -> Result<usize, Error> {
    let mut w = Writer { output, at: 0 };
    w.i32(0)?;
    w.i32(correlation)?;
    w.i32(0)?;
    w.i16(error)?;
    w.i32(id)?;
    // Group by first topic appearance without reordering partitions within topics.
    let topics = results
        .iter()
        .enumerate()
        .filter(|(i, p)| {
            p.include
                && !results[..*i]
                    .iter()
                    .any(|q| q.include && q.topic == p.topic)
        })
        .count();
    w.i32(topics as i32)?;
    for (i, p) in results.iter().enumerate() {
        if !p.include || results[..i].iter().any(|q| q.include && q.topic == p.topic) {
            continue;
        }
        w.string(p.topic)?;
        w.i32(
            results
                .iter()
                .filter(|q| q.include && q.topic == p.topic)
                .count() as i32,
        )?;
        for (j, q) in results
            .iter()
            .enumerate()
            .filter(|(_, q)| q.include && q.topic == p.topic)
        {
            w.i32(q.index)?;
            w.i16(q.metadata.error)?;
            w.bytes(&q.metadata.hw.to_be_bytes())?;
            w.bytes(&q.metadata.hw.to_be_bytes())?; // supported nontransactional LSO
            w.bytes(&q.metadata.l.to_be_bytes())?;
            w.i32(0)?; // no aborted transactions
            w.i32(-1)?; // no alternate replica
            w.i32(i32::try_from(q.records.len()).map_err(|_| Error::Invalid)?)?;
            if let Some(locations) = locations.as_mut() {
                locations[j] = w.at;
                let output = w.output.take();
                w.bytes(q.records)?;
                w.output = output;
            } else {
                w.bytes(q.records)?;
            }
        }
    }
    let length = i32::try_from(w.at - 4).map_err(|_| Error::Invalid)?;
    if let Some(out) = w.output {
        out[..4].copy_from_slice(&length.to_be_bytes());
    }
    Ok(w.at)
}
