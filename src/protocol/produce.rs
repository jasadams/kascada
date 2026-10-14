//! Produce7 borrows a funded immutable frame; no payload copies or decompression.
use super::codec::{Error, Reader, Writer};
pub(crate) const PARTITIONS: usize = 128;
#[derive(Clone, Copy)]
pub(crate) struct Partition<'a> {
    pub topic: &'a str,
    pub index: i32,
    pub start: usize,
    pub end: usize,
}
pub(crate) struct Produce<'a> {
    pub correlation: i32,
    pub acks: i16,
    pub timeout: u32,
    pub transactional: bool,
    pub partitions: [Option<Partition<'a>>; PARTITIONS],
    pub count: usize,
}
impl<'a> Produce<'a> {
    pub fn decode(input: &'a [u8], max_topics: usize) -> Result<Self, Error> {
        let mut r = Reader { input, at: 0 };
        if r.i16()? != 0 || r.i16()? != 7 {
            return Err(Error::Unsupported);
        }
        let correlation = r.i32()?;
        r.string(true)?;
        let transactional = r.string(true)?.is_some();
        let acks = r.i16()?;
        let timeout = u32::try_from(r.i32()?).map_err(|_| Error::Invalid)?;
        let topics = usize::try_from(r.i32()?).map_err(|_| Error::Invalid)?;
        if topics == 0
            || topics > max_topics
            || topics > PARTITIONS
            || topics > input.len().saturating_sub(r.at) / 6
        {
            return Err(Error::Invalid);
        }
        let mut result = Self {
            correlation,
            acks,
            timeout,
            transactional,
            partitions: [None; PARTITIONS],
            count: 0,
        };
        for _ in 0..topics {
            let topic = r.string(false)?.unwrap();
            if topic.len() > 249 {
                return Err(Error::Invalid);
            }
            // Repeated topic blocks/destinations have ambiguous ordering. Refuse framing.
            if result.partitions[..result.count]
                .iter()
                .flatten()
                .any(|p| p.topic == topic)
            {
                return Err(Error::Invalid);
            }
            let partitions = usize::try_from(r.i32()?).map_err(|_| Error::Invalid)?;
            if partitions == 0
                || partitions > PARTITIONS - result.count
                || partitions > input.len().saturating_sub(r.at) / 8
            {
                return Err(Error::Invalid);
            }
            let first = result.count;
            for _ in 0..partitions {
                let index = r.i32()?;
                if result.partitions[first..result.count]
                    .iter()
                    .flatten()
                    .any(|p| p.index == index)
                {
                    return Err(Error::Invalid);
                }
                let size = r.i32()?;
                // Null/empty record sets are decoded partition refusals, not successful appends.
                let size = if size == -1 {
                    0
                } else {
                    usize::try_from(size).map_err(|_| Error::Invalid)?
                };
                let start = r.at;
                r.take(size)?;
                result.partitions[result.count] = Some(Partition {
                    topic,
                    index,
                    start,
                    end: r.at,
                });
                result.count += 1;
            }
        }
        if r.at != input.len() {
            return Err(Error::Invalid);
        }
        Ok(result)
    }
    pub fn encode(
        &self,
        results: &[(i16, i64); PARTITIONS],
        output: Option<&mut [u8]>,
    ) -> Result<usize, Error> {
        let mut w = Writer { output, at: 0 };
        w.i32(0)?;
        w.i32(self.correlation)?;
        let topics = self.partitions[..self.count]
            .iter()
            .flatten()
            .enumerate()
            .filter(|(i, p)| *i == 0 || self.partitions[*i - 1].unwrap().topic != p.topic)
            .count();
        w.i32(topics as i32)?;
        let mut at = 0;
        while at < self.count {
            let topic = self.partitions[at].unwrap().topic;
            let end = (at..self.count)
                .find(|&i| self.partitions[i].unwrap().topic != topic)
                .unwrap_or(self.count);
            w.string(topic)?;
            w.i32((end - at) as i32)?;
            for (index, result) in results.iter().enumerate().take(end).skip(at) {
                w.i32(self.partitions[index].unwrap().index)?;
                w.i16(result.0)?;
                w.bytes(&result.1.to_be_bytes())?;
                w.bytes(&(-1i64).to_be_bytes())?; // CreateTime: no broker append timestamp.
                w.bytes(&0i64.to_be_bytes())?; // No user-log retention; truthful L=0.
            }
            at = end;
        }
        w.i32(0)?;
        let length = i32::try_from(w.at - 4).map_err(|_| Error::Invalid)?;
        if let Some(output) = w.output {
            output[..4].copy_from_slice(&length.to_be_bytes());
        }
        Ok(w.at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request(batch: &[u8], partitions: usize) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend(0i16.to_be_bytes());
        b.extend(7i16.to_be_bytes());
        b.extend(42i32.to_be_bytes());
        b.extend((-1i16).to_be_bytes());
        b.extend((-1i16).to_be_bytes());
        b.extend((-1i16).to_be_bytes());
        b.extend(1000i32.to_be_bytes());
        b.extend(1i32.to_be_bytes());
        b.extend(1i16.to_be_bytes());
        b.push(b't');
        b.extend((partitions as i32).to_be_bytes());
        for p in 0..partitions {
            b.extend((p as i32).to_be_bytes());
            b.extend((batch.len() as i32).to_be_bytes());
            b.extend(batch);
        }
        b
    }
    #[test]
    fn bounded_borrowed_native_and_exact_response() {
        let bytes = request(
            include_bytes!("../../tools/codec-fixtures/vectors/java-lz4.batch"),
            2,
        );
        let p = Produce::decode(&bytes, 10).unwrap();
        assert_eq!(
            (p.acks, p.timeout, p.count, p.transactional),
            (-1, 1000, 2, false)
        );
        let range = p.partitions[0].unwrap();
        assert_eq!(
            &bytes[range.start..range.end],
            include_bytes!("../../tools/codec-fixtures/vectors/java-lz4.batch")
        );
        let mut results = [(0, -1); PARTITIONS];
        results[0] = (0, 12);
        results[1] = (10, -1);
        let mut out = vec![0; p.encode(&results, None).unwrap()];
        p.encode(&results, Some(&mut out)).unwrap();
        let mut expected = Vec::new();
        expected.extend(79i32.to_be_bytes());
        expected.extend(42i32.to_be_bytes());
        expected.extend(1i32.to_be_bytes());
        expected.extend(1i16.to_be_bytes());
        expected.push(b't');
        expected.extend(2i32.to_be_bytes());
        for (index, code, base) in [(0i32, 0i16, 12i64), (1, 10, -1)] {
            expected.extend(index.to_be_bytes());
            expected.extend(code.to_be_bytes());
            expected.extend(base.to_be_bytes());
            expected.extend((-1i64).to_be_bytes());
            expected.extend(0i64.to_be_bytes());
        }
        expected.extend(0i32.to_be_bytes());
        assert_eq!(out, expected);
        for end in 0..bytes.len() {
            assert!(Produce::decode(&bytes[..end], 10).is_err(), "{end}");
        }
        let mut trailing = bytes;
        trailing.push(0);
        assert!(Produce::decode(&trailing, 10).is_err());
    }
    #[test]
    fn count_caps_duplicate_destinations_and_ack_modes() {
        assert!(Produce::decode(&request(&[], PARTITIONS), 1).is_ok());
        assert!(Produce::decode(&request(&[], PARTITIONS + 1), 1).is_err());
        let mut bytes = request(&[], 2);
        let n = bytes.len();
        bytes[n - 8..n - 4].copy_from_slice(&0i32.to_be_bytes());
        assert!(Produce::decode(&bytes, 1).is_err());
        for acks in [-2i16, -1, 0, 1, 2] {
            let mut bytes = request(&[], 1);
            bytes[12..14].copy_from_slice(&acks.to_be_bytes());
            assert_eq!(Produce::decode(&bytes, 1).unwrap().acks, acks);
        }
    }
}
