//! Idempotent producer support: producer ID allocation and per-partition
//! sequence tracking, following Kafka's rules.

use crate::batch::BatchHeader;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// How many recent batches per producer are remembered for duplicate detection.
/// Matches Kafka's limit of five in-flight requests per idempotent connection.
const CACHED_BATCHES: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct CachedBatch {
    first_seq: i32,
    last_seq: i32,
    base_offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ProducerEntry {
    epoch: i16,
    batches: VecDeque<CachedBatch>,
    last_timestamp: i64,
    /// The time in the producer's last batch or marker, for DescribeProducers.
    /// Snapshots from before it was kept have none.
    #[serde(default = "unknown_time")]
    record_timestamp: i64,
    /// Whether a marker has been written for this producer.
    #[serde(default)]
    marked: bool,
}

fn unknown_time() -> i64 {
    -1
}

/// What DescribeProducers says of one producer of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveProducer {
    pub producer_id: i64,
    pub epoch: i16,
    /// -1 when it has written only a marker at this epoch.
    pub last_sequence: i32,
    pub last_timestamp: i64,
    /// The coordinator epoch of its last marker, which is always 0 here, or -1.
    pub coordinator_epoch: i32,
    /// Where its open transaction starts, or -1.
    pub transaction_start_offset: i64,
}

/// The outcome of checking an idempotent batch against producer state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerCheck {
    Accept,
    Duplicate {
        base_offset: i64,
    },
    OutOfOrder,
    FencedEpoch,
    /// A transactional batch from a producer that is not registered at its epoch, or
    /// a plain batch from one whose transaction is open.
    NotRegistered,
}

/// A transaction that was aborted and wrote data to this partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortedTransaction {
    pub producer_id: i64,
    pub first_offset: i64,
    marker_offset: i64,
    /// The last stable offset once the marker was written. Every transaction that
    /// ends later starts at or after it.
    last_stable_offset: i64,
}

impl AbortedTransaction {
    /// Offset of its abort marker.
    pub fn marker_offset(&self) -> i64 {
        self.marker_offset
    }
}

/// Producer state for one partition.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerStates {
    producers: HashMap<i64, ProducerEntry>,
    /// Where each producer's open transaction starts.
    open: HashMap<i64, i64>,
    /// In the order their markers were written.
    aborted: Vec<AbortedTransaction>,
    /// The epoch at which each producer may write transactionally. Not saved: the
    /// coordinator registers its open transactions again at start.
    #[serde(skip)]
    registered: HashMap<i64, i16>,
}

impl ProducerStates {
    pub fn check(&self, batch: &BatchHeader) -> ProducerCheck {
        let entry = self.producers.get(&batch.producer_id);
        if entry.is_some_and(|e| batch.producer_epoch < e.epoch) {
            return ProducerCheck::FencedEpoch;
        }
        // A plain record would belong to no transaction and survive an abort.
        if !batch.is_transactional() && self.open.contains_key(&batch.producer_id) {
            return ProducerCheck::NotRegistered;
        }
        // Before the duplicate check: Kafka refuses a resent batch once its transaction has ended.
        if batch.is_transactional() {
            match self.registered.get(&batch.producer_id) {
                Some(&epoch) if batch.producer_epoch == epoch => {}
                Some(&epoch) if batch.producer_epoch < epoch => return ProducerCheck::FencedEpoch,
                _ => return ProducerCheck::NotRegistered,
            }
        }
        let Some(entry) = entry else {
            return ProducerCheck::Accept;
        };
        if batch.producer_epoch > entry.epoch {
            // A new epoch must start its sequence again from zero.
            return if batch.base_sequence == 0 {
                ProducerCheck::Accept
            } else {
                ProducerCheck::OutOfOrder
            };
        }
        let last_seq = batch.last_sequence();
        if let Some(dup) = entry
            .batches
            .iter()
            .find(|b| b.first_seq == batch.base_sequence && b.last_seq == last_seq)
        {
            return ProducerCheck::Duplicate {
                base_offset: dup.base_offset,
            };
        }
        let expected = match entry.batches.back() {
            Some(b) if b.last_seq == i32::MAX => 0,
            Some(b) => b.last_seq + 1,
            None => return ProducerCheck::Accept,
        };
        if batch.base_sequence == expected {
            ProducerCheck::Accept
        } else {
            ProducerCheck::OutOfOrder
        }
    }

    /// Let `producer_id` write transactionally at `epoch` until a marker ends it.
    pub fn register(&mut self, producer_id: i64, epoch: i16) {
        self.registered.insert(producer_id, epoch);
    }

    /// Record a batch of records that has been written to the log at `batch.base_offset`.
    pub fn apply(&mut self, batch: &BatchHeader, now: i64) {
        if batch.producer_id < 0 {
            return;
        }
        if batch.is_transactional() {
            self.open.entry(batch.producer_id).or_insert(batch.base_offset);
        }
        let entry = self.entry(batch, now);
        entry.batches.push_back(CachedBatch {
            first_seq: batch.base_sequence,
            last_seq: batch.last_sequence(),
            base_offset: batch.base_offset,
        });
        if entry.batches.len() > CACHED_BATCHES {
            entry.batches.pop_front();
        }
    }

    /// Record a commit or abort marker that has been written to the log.
    /// A marker has no sequence number, so it is not one of the recent batches.
    pub fn apply_marker(&mut self, marker: &BatchHeader, commit: bool, now: i64) {
        self.registered.remove(&marker.producer_id);
        // Takes the marker's epoch, which locks out an older one.
        self.entry(marker, now).marked = true;
        if let Some(first_offset) = self.open.remove(&marker.producer_id)
            && !commit
        {
            let last_stable_offset = self.last_stable_offset(marker.base_offset + 1);
            self.aborted.push(AbortedTransaction {
                producer_id: marker.producer_id,
                first_offset,
                marker_offset: marker.base_offset,
                last_stable_offset,
            });
        }
    }

    /// The producer's entry, moved to the epoch of `batch`.
    fn entry(&mut self, batch: &BatchHeader, now: i64) -> &mut ProducerEntry {
        let entry = self
            .producers
            .entry(batch.producer_id)
            .or_insert_with(|| ProducerEntry {
                epoch: batch.producer_epoch,
                batches: VecDeque::new(),
                last_timestamp: now,
                record_timestamp: batch.max_timestamp,
                marked: false,
            });
        if batch.producer_epoch != entry.epoch {
            entry.epoch = batch.producer_epoch;
            entry.batches.clear();
        }
        entry.last_timestamp = now;
        entry.record_timestamp = batch.max_timestamp;
        entry
    }

    /// Every producer with state in this partition, by producer ID. One that is only
    /// registered, with nothing written, is not among them.
    pub fn active(&self) -> Vec<ActiveProducer> {
        let mut active: Vec<_> = self
            .producers
            .iter()
            .map(|(&producer_id, e)| ActiveProducer {
                producer_id,
                epoch: e.epoch,
                last_sequence: e.batches.back().map_or(-1, |b| b.last_seq),
                last_timestamp: e.record_timestamp,
                coordinator_epoch: if e.marked { 0 } else { -1 },
                transaction_start_offset: self.open.get(&producer_id).copied().unwrap_or(-1),
            })
            .collect();
        active.sort_by_key(|p| p.producer_id);
        active
    }

    /// The start of the oldest open transaction, or `high_watermark` when none is open.
    pub fn last_stable_offset(&self, high_watermark: i64) -> i64 {
        self.open.values().copied().min().unwrap_or(high_watermark)
    }

    /// The producers that have a transaction open.
    pub fn open_producers(&self) -> impl Iterator<Item = i64> + '_ {
        self.open.keys().copied()
    }

    /// Whether any aborted transaction ended at or after `offset`.
    pub fn has_aborted_from(&self, offset: i64) -> bool {
        self.aborted.last().is_some_and(|a| a.marker_offset >= offset)
    }

    /// The aborted transactions that may have records in the offsets `from..to`.
    pub fn aborted(&self, from: i64, to: i64) -> Vec<AbortedTransaction> {
        let first = self.aborted.partition_point(|a| a.marker_offset < from);
        let mut found = Vec::new();
        for a in &self.aborted[first..] {
            if a.first_offset < to {
                found.push(*a);
            }
            if a.last_stable_offset >= to {
                break;
            }
        }
        found
    }

    /// Forget aborted transactions whose markers lie before `offset`, the log's start
    /// or how far compaction got: none of their records is left.
    pub fn forget_aborted_before(&mut self, offset: i64) {
        let gone = self.aborted.partition_point(|a| a.marker_offset < offset);
        self.aborted.drain(..gone);
    }

    /// Forget producers that have not written for `expiration_ms`.
    pub fn expire(&mut self, now: i64, expiration_ms: i64) {
        self.producers.retain(|id, e| {
            self.registered.contains_key(id) || self.open.contains_key(id) || now - e.last_timestamp <= expiration_ms
        });
    }

    pub fn epoch(&self, producer_id: i64) -> Option<i16> {
        self.producers.get(&producer_id).map(|e| e.epoch)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        let context = "decode producer snapshot";
        let value: serde_json::Value = serde_json::from_slice(data).context(context)?;
        // 0.1.1 saved only the map of producers, whose keys are all numbers.
        if value.get("producers").is_some() {
            serde_json::from_value(value).context(context)
        } else {
            Ok(ProducerStates {
                producers: serde_json::from_value(value).context(context)?,
                ..ProducerStates::default()
            })
        }
    }
}

/// Hands out producer IDs that are never reused, persisted across restarts.
pub struct ProducerIdAllocator {
    path: PathBuf,
    next: Mutex<i64>,
    /// Why the last allocation could not be saved. The next one that is clears it.
    write_error: Mutex<Option<String>>,
}

impl ProducerIdAllocator {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join("next-producer-id");
        let next = match std::fs::read_to_string(&path) {
            Ok(s) => s.trim().parse().context("parse next-producer-id")?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        Ok(ProducerIdAllocator {
            path,
            next: Mutex::new(next),
            write_error: Mutex::new(None),
        })
    }

    /// Allocate a new producer ID. The next value is persisted before the ID is returned.
    pub fn allocate(&self) -> Result<i64> {
        let mut next = self.next.lock().unwrap();
        let id = *next;
        let saved = crate::log::write_atomically(&self.path, (id + 1).to_string().as_bytes());
        *self.write_error.lock().unwrap() = saved.as_ref().err().map(|e| format!("{e:#}"));
        saved?;
        *next = id + 1;
        Ok(id)
    }

    /// The I/O error that made the last allocation fail, if it did.
    pub fn write_error(&self) -> Option<String> {
        self.write_error.lock().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{parse_header, test_support::batch};

    fn header(pid: i64, epoch: i16, seq: i32, count: i32, base_offset: i64) -> BatchHeader {
        let mut h = parse_header(&batch(count, 0, pid, epoch, seq)).unwrap();
        h.base_offset = base_offset;
        h
    }

    #[test]
    fn follows_kafka_sequence_rules() {
        let mut s = ProducerStates::default();
        let first = header(1, 0, 0, 2, 100);
        assert_eq!(s.check(&first), ProducerCheck::Accept);
        s.apply(&first, 0);
        // Retried batch is a duplicate and reports its original offset.
        assert_eq!(s.check(&first), ProducerCheck::Duplicate { base_offset: 100 });
        // Gap in sequence.
        assert_eq!(s.check(&header(1, 0, 5, 1, 0)), ProducerCheck::OutOfOrder);
        // Next in sequence.
        assert_eq!(s.check(&header(1, 0, 2, 1, 0)), ProducerCheck::Accept);
        // Old epoch is fenced; new epoch must restart at zero.
        s.apply(&header(1, 1, 0, 1, 102), 0);
        assert_eq!(s.check(&header(1, 0, 3, 1, 0)), ProducerCheck::FencedEpoch);
        assert_eq!(s.check(&header(1, 2, 4, 1, 0)), ProducerCheck::OutOfOrder);
        assert_eq!(s.check(&header(1, 2, 0, 1, 0)), ProducerCheck::Accept);
    }

    #[test]
    fn snapshots_round_trip_and_expire() {
        let mut s = ProducerStates::default();
        s.apply(&header(1, 0, 0, 1, 0), 1_000);
        s.apply(&header(2, 0, 0, 1, 1), 5_000);
        let restored = ProducerStates::from_bytes(&s.to_bytes().unwrap()).unwrap();
        assert_eq!(restored, s);
        s.expire(6_000, 2_000);
        assert_eq!(s.epoch(1), None);
        assert_eq!(s.epoch(2), Some(0));
    }

    #[test]
    fn producer_ids_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let a = ProducerIdAllocator::open(dir.path()).unwrap();
        assert_eq!(a.allocate().unwrap(), 0);
        assert_eq!(a.allocate().unwrap(), 1);
        let b = ProducerIdAllocator::open(dir.path()).unwrap();
        assert_eq!(b.allocate().unwrap(), 2);
    }
}
