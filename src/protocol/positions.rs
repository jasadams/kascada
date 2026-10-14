//! Bounded borrowed ListOffsets4 and OffsetForLeaderEpoch3 codecs.
use super::codec::{Error, Reader, Writer};
use crate::storage::append::{CommittedPosition, PositionQuery};
pub(crate) const PARTITIONS: usize = 128;
#[derive(Clone, Copy)]
pub(crate) struct Partition<'a> {
    pub topic: &'a str,
    pub index: i32,
    pub current_epoch: i32,
    pub query: PositionQuery,
    pub invalid: bool,
}
#[derive(Clone, Copy)]
pub(crate) struct Topic<'a> {
    name: &'a str,
    first: usize,
    end: usize,
}
pub(crate) struct Positions<'a> {
    pub key: i16,
    pub correlation: i32,
    #[cfg(test)]
    pub client: Option<&'a str>,
    pub invalid: bool,
    topics: [Option<Topic<'a>>; PARTITIONS],
    topic_count: usize,
    pub partitions: [Option<Partition<'a>>; PARTITIONS],
    pub count: usize,
}
#[derive(Clone, Copy)]
pub(crate) struct ResultPosition {
    pub error: i16,
    pub position: CommittedPosition,
}
impl ResultPosition {
    pub fn refusal(error: i16) -> Self {
        Self {
            error,
            position: CommittedPosition {
                offset: -1,
                timestamp: -1,
                epoch: -1,
            },
        }
    }
}
impl<'a> Positions<'a> {
    pub fn decode(input: &'a [u8], max_topics: usize) -> Result<Self, Error> {
        let mut r = Reader { input, at: 0 };
        let key = r.i16()?;
        let version = r.i16()?;
        if !matches!((key, version), (2, 4) | (23, 3)) {
            return Err(Error::Unsupported);
        }
        let correlation = r.i32()?;
        let _client = r.string(true)?;
        let replica = r.i32()?;
        let isolation = if key == 2 { r.take(1)?[0] } else { 0 };
        let invalid = replica != -1 || !matches!(isolation, 0 | 1);
        let topics = usize::try_from(r.i32()?).map_err(|_| Error::Invalid)?;
        if topics > max_topics
            || topics > PARTITIONS
            || topics > input.len().saturating_sub(r.at) / 6
        {
            return Err(Error::Invalid);
        }
        let mut result = Self {
            key,
            correlation,
            #[cfg(test)]
            client: _client,
            invalid,
            topics: [None; PARTITIONS],
            topic_count: topics,
            partitions: [None; PARTITIONS],
            count: 0,
        };
        for block in 0..topics {
            let topic = r.string(false)?.unwrap();
            let invalid_topic = topic.is_empty() || topic.len() > 249;
            let count = usize::try_from(r.i32()?).map_err(|_| Error::Invalid)?;
            if count > PARTITIONS - result.count
                || count > input.len().saturating_sub(r.at) / if key == 2 { 16 } else { 12 }
            {
                return Err(Error::Invalid);
            }
            let first = result.count;
            for _ in 0..count {
                let index = r.i32()?;
                let current_epoch = r.i32()?;
                let mut invalid = invalid_topic;
                let query = if key == 23 {
                    PositionQuery::Epoch(r.i32()?)
                } else {
                    match i64::from_be_bytes(r.take(8)?.try_into().unwrap()) {
                        -2 => PositionQuery::Earliest,
                        -1 => PositionQuery::Latest,
                        t if t >= 0 => PositionQuery::Timestamp(t),
                        _ => {
                            invalid = true;
                            PositionQuery::Latest
                        }
                    }
                };
                // Kafka ListOffsets flags every occurrence of a duplicated
                // TopicPartition, including across repeated topic blocks.
                if key == 2 && !invalid_topic {
                    for prior in result.partitions[..result.count].iter_mut().flatten() {
                        if prior.topic == topic && prior.index == index {
                            prior.invalid = true;
                            invalid = true;
                        }
                    }
                }
                result.partitions[result.count] = Some(Partition {
                    topic,
                    index,
                    current_epoch,
                    query,
                    invalid,
                });
                result.count += 1;
            }
            result.topics[block] = Some(Topic {
                name: topic,
                first,
                end: result.count,
            });
        }
        if r.at != input.len() {
            return Err(Error::Invalid);
        }
        Ok(result)
    }
    pub fn encode(
        &self,
        results: &[ResultPosition; PARTITIONS],
        output: Option<&mut [u8]>,
    ) -> Result<usize, Error> {
        let mut w = Writer { output, at: 0 };
        w.i32(0)?;
        w.i32(self.correlation)?;
        w.i32(0)?; // throttle_time_ms
        w.i32(self.topic_count as i32)?;
        for topic in self.topics[..self.topic_count].iter().flatten() {
            w.string(topic.name)?;
            w.i32((topic.end - topic.first) as i32)?;
            for (i, result) in results.iter().enumerate().take(topic.end).skip(topic.first) {
                if self.key == 23 {
                    w.i16(result.error)?;
                }
                w.i32(self.partitions[i].unwrap().index)?;
                if self.key == 2 {
                    w.i16(result.error)?;
                    w.bytes(&result.position.timestamp.to_be_bytes())?;
                    w.bytes(&result.position.offset.to_be_bytes())?;
                    w.i32(result.position.epoch)?;
                } else {
                    w.i32(result.position.epoch)?;
                    w.bytes(&result.position.offset.to_be_bytes())?;
                }
            }
        }
        let length = i32::try_from(w.at - 4).map_err(|_| Error::Invalid)?;
        if let Some(out) = w.output {
            out[..4].copy_from_slice(&length.to_be_bytes());
        }
        Ok(w.at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bytes(key: i16, n: i32) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend(key.to_be_bytes());
        b.extend((if key == 2 { 4i16 } else { 3 }).to_be_bytes());
        b.extend(9i32.to_be_bytes());
        b.extend((-1i16).to_be_bytes());
        b.extend((-1i32).to_be_bytes());
        if key == 2 {
            b.push(1);
        }
        b.extend(1i32.to_be_bytes());
        b.extend(1i16.to_be_bytes());
        b.push(b't');
        b.extend(n.to_be_bytes());
        for i in 0..n {
            b.extend(i.to_be_bytes());
            b.extend((-1i32).to_be_bytes());
            if key == 2 {
                b.extend(1000i64.to_be_bytes());
            } else {
                b.extend(0i32.to_be_bytes());
            }
        }
        b
    }
    #[test]
    fn position_codec_bounded_exact_and_primary_response_oracle() {
        for key in [2, 23] {
            let b = bytes(key, 2);
            let request = Positions::decode(&b, 1).unwrap();
            assert_eq!(request.count, 2);
            for end in 0..b.len() {
                assert!(Positions::decode(&b[..end], 1).is_err(), "{key}/{end}");
            }
            let mut extra = b.clone();
            extra.push(0);
            assert!(Positions::decode(&extra, 1).is_err());
            assert!(Positions::decode(&b, 0).is_err());
            assert!(Positions::decode(&bytes(key, 129), 1).is_err());
            let mut dup = b.clone();
            let stride = if key == 2 { 16 } else { 12 };
            let at = dup.len() - stride;
            dup[at..at + 4].copy_from_slice(&0i32.to_be_bytes());
            let duplicated = Positions::decode(&dup, 1).unwrap();
            assert!(
                duplicated.partitions[..2]
                    .iter()
                    .flatten()
                    .all(|p| p.invalid == (key == 2))
            );
            let mut results = [ResultPosition::refusal(3); PARTITIONS];
            results[0] = ResultPosition {
                error: 0,
                position: CommittedPosition {
                    offset: 12,
                    timestamp: 1010,
                    epoch: 4,
                },
            };
            let mut out = vec![0; request.encode(&results, None).unwrap()];
            request.encode(&results, Some(&mut out)).unwrap();
            let mut expected = Vec::new();
            let payload = if key == 2 { 71i32 } else { 55 };
            expected.extend(payload.to_be_bytes());
            expected.extend(9i32.to_be_bytes());
            expected.extend(0i32.to_be_bytes());
            expected.extend(1i32.to_be_bytes());
            expected.extend(1i16.to_be_bytes());
            expected.push(b't');
            expected.extend(2i32.to_be_bytes());
            for (index, code, timestamp, offset, epoch) in
                [(0i32, 0i16, 1010i64, 12i64, 4i32), (1, 3, -1, -1, -1)]
            {
                if key == 23 {
                    expected.extend(code.to_be_bytes());
                }
                expected.extend(index.to_be_bytes());
                if key == 2 {
                    expected.extend(code.to_be_bytes());
                    expected.extend(timestamp.to_be_bytes());
                    expected.extend(offset.to_be_bytes());
                    expected.extend(epoch.to_be_bytes());
                } else {
                    expected.extend(epoch.to_be_bytes());
                    expected.extend(offset.to_be_bytes());
                }
            }
            assert_eq!(out, expected);
        }
    }
    fn grouped(key: i16, groups: &[(&str, &[(i32, i64)])]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend(key.to_be_bytes());
        b.extend((if key == 2 { 4i16 } else { 3 }).to_be_bytes());
        b.extend(9i32.to_be_bytes());
        b.extend((-1i16).to_be_bytes());
        b.extend((-1i32).to_be_bytes());
        if key == 2 {
            b.push(0);
        }
        b.extend((groups.len() as i32).to_be_bytes());
        for (name, partitions) in groups {
            b.extend((name.len() as i16).to_be_bytes());
            b.extend(name.as_bytes());
            b.extend((partitions.len() as i32).to_be_bytes());
            for (index, value) in *partitions {
                b.extend(index.to_be_bytes());
                b.extend((-1i32).to_be_bytes());
                if key == 2 {
                    b.extend(value.to_be_bytes());
                } else {
                    b.extend((*value as i32).to_be_bytes());
                }
            }
        }
        b
    }
    #[test]
    fn position_semantics_preserve_empty_groups_and_independent_partition_errors() {
        let b = grouped(
            2,
            &[
                ("empty", &[]),
                ("t", &[(0, -3), (1, -1)]),
                ("t", &[(2, 1000)]),
            ],
        );
        let request = Positions::decode(&b, 3).unwrap();
        assert!(!request.invalid);
        assert_eq!(
            request.partitions[..3]
                .iter()
                .flatten()
                .map(|p| p.invalid)
                .collect::<Vec<_>>(),
            [true, false, false]
        );
        assert_eq!(request.topic_count, 3);
        assert_eq!(
            (
                request.topics[0].unwrap().first,
                request.topics[0].unwrap().end
            ),
            (0, 0)
        );
        let mut results = [ResultPosition::refusal(42); PARTITIONS];
        results[1] = ResultPosition {
            error: 0,
            position: CommittedPosition {
                timestamp: -1,
                offset: 12,
                epoch: 4,
            },
        };
        results[2] = ResultPosition {
            error: 0,
            position: CommittedPosition {
                timestamp: 1000,
                offset: 0,
                epoch: 4,
            },
        };
        let mut out = vec![0; request.encode(&results, None).unwrap()];
        request.encode(&results, Some(&mut out)).unwrap();
        let mut expected = Vec::new();
        expected.extend(115i32.to_be_bytes());
        expected.extend(9i32.to_be_bytes());
        expected.extend(0i32.to_be_bytes());
        expected.extend(3i32.to_be_bytes());
        for (topic, rows) in [
            ("empty", &[][..]),
            (
                "t",
                &[(0i32, 42i16, -1i64, -1i64, -1i32), (1, 0, -1, 12, 4)][..],
            ),
            ("t", &[(2, 0, 1000, 0, 4)][..]),
        ] {
            expected.extend((topic.len() as i16).to_be_bytes());
            expected.extend(topic.as_bytes());
            expected.extend((rows.len() as i32).to_be_bytes());
            for (index, error, timestamp, offset, epoch) in rows {
                expected.extend(index.to_be_bytes());
                expected.extend(error.to_be_bytes());
                expected.extend(timestamp.to_be_bytes());
                expected.extend(offset.to_be_bytes());
                expected.extend(epoch.to_be_bytes());
            }
        }
        assert_eq!(out, expected);
        for key in [2, 23] {
            let empty = grouped(key, &[("a", &[]), ("b", &[])]);
            let request = Positions::decode(&empty, 2).unwrap();
            assert_eq!(request.count, 0);
            let mut out = vec![0; request.encode(&results, None).unwrap()];
            request.encode(&results, Some(&mut out)).unwrap();
            assert_eq!(
                &out[12..],
                &[0, 0, 0, 2, 0, 1, b'a', 0, 0, 0, 0, 0, 1, b'b', 0, 0, 0, 0]
            );
            let no_topics = grouped(key, &[]);
            let request = Positions::decode(&no_topics, 0).unwrap();
            assert_eq!(request.encode(&results, None).unwrap(), 16);
        }
    }
    #[test]
    fn position_duplicates_mark_every_occurrence_without_rejecting_valid_siblings() {
        for groups in [
            vec![("t", &[(0, -1), (0, -1), (1, -1)][..])],
            vec![
                ("t", &[(0, -1), (1, -1)][..]),
                ("t", &[(0, -1), (2, -1)][..]),
                ("empty", &[][..]),
            ],
        ] {
            let bytes = grouped(2, &groups);
            let request = Positions::decode(&bytes, 3).unwrap();
            assert!(!request.invalid);
            for partition in request.partitions[..request.count].iter().flatten() {
                assert_eq!(partition.invalid, partition.index == 0);
            }
        }
        let bytes = grouped(2, &[("t", &[(0, -1)]), ("t", &[(1, -1)])]);
        let request = Positions::decode(&bytes, 2).unwrap();
        assert!(request.partitions[..2].iter().flatten().all(|p| !p.invalid));
        let groups = vec![("t", &[][..]); 128];
        assert!(Positions::decode(&grouped(2, &groups), 128).is_ok());
        let groups = vec![("t", &[][..]); 129];
        assert!(Positions::decode(&grouped(2, &groups), 129).is_err());
    }
}
