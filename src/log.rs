//! A partition's append-only log, stored as segment files.
//!
//! Each segment is a file named after its first offset (`00000000000000000042.log`)
//! that holds record batches back to back, exactly as Kafka writes them. When a
//! segment is sealed the broker writes a sparse offset index beside it
//! (`.index`) and a snapshot of idempotent-producer state (`.producers`).
//! On startup sealed segments load from their index; the active segment is
//! rescanned and any torn tail left by a crash is truncated.

use crate::batch::{self, BatchHeader};
use crate::producer::{ProducerCheck, ProducerStates};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Settings that control one partition log.
#[derive(Debug, Clone, PartialEq)]
pub struct LogConfig {
    pub segment_bytes: u64,
    pub segment_ms: i64,
    /// Delete sealed segments whose newest record is older than this. -1 keeps forever.
    pub retention_ms: i64,
    /// Delete the oldest sealed segments while the log is larger than this. -1 is unlimited.
    pub retention_bytes: i64,
    pub max_message_bytes: usize,
    /// fsync every append before acknowledging it.
    pub fsync: bool,
    pub producer_expiration_ms: i64,
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            segment_bytes: 128 * 1024 * 1024,
            segment_ms: 7 * 24 * 3600 * 1000,
            retention_ms: 7 * 24 * 3600 * 1000,
            retention_bytes: -1,
            max_message_bytes: 1_048_588,
            fsync: true,
            producer_expiration_ms: 24 * 3600 * 1000,
        }
    }
}

const INDEX_INTERVAL_BYTES: u64 = 4096;
const INDEX_MAGIC: &[u8; 8] = b"KASIDX01";

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IndexEntry {
    offset: i64,
    position: u64,
}

struct Segment {
    base_offset: i64,
    path: PathBuf,
    file: Arc<File>,
    size: u64,
    index: Vec<IndexEntry>,
    bytes_since_index: u64,
    max_timestamp: i64,
    created_ms: i64,
}

impl Segment {
    fn index_path(&self) -> PathBuf {
        self.path.with_extension("index")
    }

    fn record(&mut self, header: &BatchHeader, position: u64) {
        if self.index.is_empty() || self.bytes_since_index >= INDEX_INTERVAL_BYTES {
            self.index.push(IndexEntry {
                offset: header.base_offset,
                position,
            });
            self.bytes_since_index = 0;
        }
        self.bytes_since_index += header.size as u64;
        self.max_timestamp = self.max_timestamp.max(header.max_timestamp);
    }

    /// Position of the last indexed batch starting at or before `offset`.
    fn lookup(&self, offset: i64) -> u64 {
        match self.index.partition_point(|e| e.offset <= offset) {
            0 => 0,
            n => self.index[n - 1].position,
        }
    }

    fn write_index(&self) -> Result<()> {
        let mut out = Vec::with_capacity(32 + self.index.len() * 16);
        out.extend_from_slice(INDEX_MAGIC);
        out.extend_from_slice(&self.size.to_be_bytes());
        out.extend_from_slice(&self.max_timestamp.to_be_bytes());
        for e in &self.index {
            out.extend_from_slice(&e.offset.to_be_bytes());
            out.extend_from_slice(&e.position.to_be_bytes());
        }
        write_atomically(&self.index_path(), &out)
    }

    /// Load the persisted index if it matches the segment file.
    fn load_index(&mut self) -> bool {
        let Ok(data) = fs::read(self.index_path()) else {
            return false;
        };
        if data.len() < 24 || &data[..8] != INDEX_MAGIC || (data.len() - 24) % 16 != 0 {
            return false;
        }
        let size = u64::from_be_bytes(data[8..16].try_into().unwrap());
        if size != self.size {
            return false;
        }
        self.max_timestamp = i64::from_be_bytes(data[16..24].try_into().unwrap());
        self.index = data[24..]
            .as_chunks::<16>()
            .0
            .iter()
            .map(|c| IndexEntry {
                offset: i64::from_be_bytes(c[..8].try_into().unwrap()),
                position: u64::from_be_bytes(c[8..].try_into().unwrap()),
            })
            .collect();
        true
    }
}

/// Result of a successful append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Appended {
    pub base_offset: i64,
    pub log_start_offset: i64,
}

#[derive(Debug)]
pub enum AppendError {
    OutOfOrderSequence,
    InvalidProducerEpoch,
    MessageTooLarge,
    Io(anyhow::Error),
}

/// Bytes read from the log for a fetch.
#[derive(Debug, Default)]
pub struct ReadResult {
    pub records: Bytes,
}

/// Errors when reading at an offset.
#[derive(Debug, PartialEq, Eq)]
pub enum ReadError {
    OffsetOutOfRange,
}

pub struct PartitionLog {
    dir: PathBuf,
    config: LogConfig,
    segments: Vec<Segment>,
    next_offset: i64,
    producers: ProducerStates,
    /// Set after a write or fsync error; no further appends are accepted.
    failed: Option<String>,
    /// Set when the topic is deleted; no further appends are accepted.
    closed: bool,
}

impl PartitionLog {
    /// Open or create the log in `dir`, recovering after a crash if needed.
    pub fn open(dir: &Path, config: LogConfig) -> Result<Self> {
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let mut bases: Vec<i64> = fs::read_dir(dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let name = e.file_name().into_string().ok()?;
                name.strip_suffix(".log")?.parse().ok()
            })
            .collect();
        bases.sort_unstable();
        let new_partition = bases.is_empty();
        if new_partition {
            bases.push(0);
        }
        let last = bases.len() - 1;
        let mut segments = Vec::with_capacity(bases.len());
        for (i, base) in bases.iter().enumerate() {
            let path = segment_path(dir, *base);
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .append(true)
                .open(&path)
                .with_context(|| format!("open {}", path.display()))?;
            let size = file.metadata()?.len();
            let mut seg = Segment {
                base_offset: *base,
                path,
                file: Arc::new(file),
                size,
                index: Vec::new(),
                bytes_since_index: 0,
                max_timestamp: -1,
                created_ms: now_ms(),
            };
            if i < last {
                if !seg.load_index() {
                    scan_segment(&mut seg, false)?;
                    seg.write_index()?;
                }
            } else {
                scan_segment(&mut seg, true)?;
            }
            segments.push(seg);
        }
        if new_partition {
            // Make the new directory and first segment file survive a power loss.
            sync_dir(dir)?;
            if let Some(parent) = dir.parent() {
                sync_dir(parent)?;
            }
        }
        let active = segments.last().unwrap();
        let next_offset = match active.index.is_empty() {
            true => active.base_offset,
            false => last_batch(active)?.map_or(active.base_offset, |h| h.last_offset() + 1),
        };
        let mut log = PartitionLog {
            dir: dir.to_path_buf(),
            config,
            segments,
            next_offset,
            producers: ProducerStates::default(),
            failed: None,
            closed: false,
        };
        log.recover_producers()?;
        Ok(log)
    }

    pub fn log_start_offset(&self) -> i64 {
        self.segments[0].base_offset
    }

    pub fn log_end_offset(&self) -> i64 {
        self.next_offset
    }

    pub fn config(&self) -> &LogConfig {
        &self.config
    }

    pub fn set_config(&mut self, config: LogConfig) {
        self.config = config;
    }

    /// Append validated batches from a produce request.
    pub fn append(
        &mut self,
        records: &[u8],
        batches: &[(BatchHeader, std::ops::Range<usize>)],
    ) -> Result<Appended, AppendError> {
        if self.closed {
            return Err(AppendError::Io(anyhow::anyhow!("the topic was deleted")));
        }
        if let Some(e) = &self.failed {
            return Err(AppendError::Io(anyhow::anyhow!(
                "log is unwritable after an earlier I/O error ({e}); restart to recover"
            )));
        }
        for (header, _) in batches {
            if header.size > self.config.max_message_bytes {
                return Err(AppendError::MessageTooLarge);
            }
        }
        // Idempotent producers: reject bad sequences, return the original offset for duplicates.
        // Kafka clients send at most one batch per partition per request when idempotent.
        if batches.iter().any(|(h, _)| h.producer_id >= 0) {
            let [(header, _)] = batches else {
                return Err(AppendError::OutOfOrderSequence);
            };
            match self.producers.check(header) {
                ProducerCheck::Duplicate { base_offset } => {
                    return Ok(Appended {
                        base_offset,
                        log_start_offset: self.log_start_offset(),
                    });
                }
                ProducerCheck::OutOfOrder => return Err(AppendError::OutOfOrderSequence),
                ProducerCheck::FencedEpoch => return Err(AppendError::InvalidProducerEpoch),
                ProducerCheck::Accept => {}
            }
        }

        let total: usize = batches.iter().map(|(h, _)| h.size).sum();
        if let Err(e) = self.maybe_roll(total as u64) {
            self.failed = Some(format!("{e:#}"));
            return Err(AppendError::Io(e));
        }

        let mut out = Vec::with_capacity(total);
        let mut assigned = Vec::with_capacity(batches.len());
        let mut offset = self.next_offset;
        for (header, range) in batches {
            let start = out.len();
            out.extend_from_slice(&records[range.clone()]);
            batch::assign(&mut out[start..], offset, 0);
            let mut h = *header;
            h.base_offset = offset;
            assigned.push((h, start as u64));
            offset = h.last_offset() + 1;
        }

        let fsync = self.config.fsync;
        let seg = self.segments.last_mut().unwrap();
        let mut file: &File = &seg.file;
        if let Err(e) = file
            .write_all(&out)
            .and_then(|_| if fsync { file.sync_data() } else { Ok(()) })
        {
            // After a failed write or fsync the file contents are unknown. Stop writing;
            // a restart rescans the active segment and truncates anything incomplete.
            self.failed = Some(e.to_string());
            return Err(AppendError::Io(anyhow::anyhow!(
                "write to {} failed: {e}",
                seg.path.display()
            )));
        }
        let base = seg.size;
        for (h, rel) in &assigned {
            seg.record(h, base + rel);
        }
        seg.size += out.len() as u64;
        let base_offset = self.next_offset;
        self.next_offset = offset;
        let now = now_ms();
        for (h, _) in &assigned {
            self.producers.apply(h, now);
        }
        Ok(Appended {
            base_offset,
            log_start_offset: self.log_start_offset(),
        })
    }

    fn maybe_roll(&mut self, incoming: u64) -> Result<()> {
        let active = self.segments.last().unwrap();
        let too_big = active.size > 0 && active.size + incoming > self.config.segment_bytes;
        let too_old = active.size > 0 && now_ms() - active.created_ms > self.config.segment_ms;
        if too_big || too_old { self.roll() } else { Ok(()) }
    }

    /// Seal the active segment and start a new one at the log end offset.
    pub fn roll(&mut self) -> Result<()> {
        let active = self.segments.last().unwrap();
        active.file.sync_all()?;
        active.write_index()?;
        self.producers.expire(now_ms(), self.config.producer_expiration_ms);
        let snapshot = self.dir.join(format!("{:020}.producers", self.next_offset));
        write_atomically(&snapshot, &self.producers.to_bytes()?)?;
        let path = segment_path(&self.dir, self.next_offset);
        let file = OpenOptions::new().create(true).read(true).append(true).open(&path)?;
        sync_dir(&self.dir)?;
        self.segments.push(Segment {
            base_offset: self.next_offset,
            path,
            file: Arc::new(file),
            size: 0,
            index: Vec::new(),
            bytes_since_index: 0,
            max_timestamp: -1,
            created_ms: now_ms(),
        });
        self.prune_snapshots()?;
        Ok(())
    }

    /// Plan a read of up to `max_bytes` starting at the batch that contains `offset`.
    /// With `allow_oversized_first`, the first batch is returned whole even if it
    /// exceeds `max_bytes`; Kafka allows that only for the first batch of a response.
    pub fn read_plan(&self, offset: i64, max_bytes: usize, allow_oversized_first: bool) -> Result<ReadPlan, ReadError> {
        if offset < self.log_start_offset() || offset > self.next_offset {
            return Err(ReadError::OffsetOutOfRange);
        }
        let i = self.segments.partition_point(|s| s.base_offset <= offset) - 1;
        let seg = &self.segments[i];
        Ok(ReadPlan {
            file: seg.file.clone(),
            start: seg.lookup(offset),
            end: seg.size,
            offset,
            max_bytes,
            allow_oversized_first,
        })
    }

    /// Delete sealed segments that are past retention. Returns how many were removed.
    pub fn enforce_retention(&mut self, now: i64) -> Result<usize> {
        // A closed log's directory may already belong to a recreated topic.
        if self.closed || self.failed.is_some() {
            return Ok(0);
        }
        let mut removed = 0;
        let mut total = self.size();
        while self.segments.len() > 1 {
            let oldest = &self.segments[0];
            let expired = self.config.retention_ms >= 0
                && oldest.max_timestamp >= 0
                && oldest.max_timestamp < now - self.config.retention_ms;
            // Like Kafka, only delete a segment if what remains still meets the limit.
            let oversized =
                self.config.retention_bytes >= 0 && total - oldest.size >= self.config.retention_bytes as u64;
            if !(expired || oversized) {
                break;
            }
            let seg = self.segments.remove(0);
            total -= seg.size;
            fs::remove_file(&seg.path)?;
            let _ = fs::remove_file(seg.index_path());
            removed += 1;
        }
        if removed > 0 {
            self.prune_snapshots()?;
        }
        Ok(removed)
    }

    /// Capture what a timestamp lookup needs, so the scan runs without the lock.
    pub fn timestamp_plan(&self) -> TimestampPlan {
        TimestampPlan {
            segments: self
                .segments
                .iter()
                .map(|s| (s.file.clone(), s.size, s.max_timestamp))
                .collect(),
        }
    }

    /// Stop accepting appends because the topic was deleted.
    pub fn close(&mut self) {
        self.closed = true;
    }

    /// The I/O error that stopped this log from accepting appends, if there was one.
    pub fn write_error(&self) -> Option<&str> {
        if self.closed { None } else { self.failed.as_deref() }
    }

    /// Bytes in all segment files.
    pub fn size(&self) -> u64 {
        self.segments.iter().map(|s| s.size).sum()
    }

    /// Make sure everything written is on disk.
    pub fn flush(&self) -> Result<()> {
        self.segments.last().unwrap().file.sync_all()?;
        Ok(())
    }

    /// Remove every file belonging to this log.
    pub fn delete(self) -> Result<()> {
        fs::remove_dir_all(&self.dir)?;
        Ok(())
    }

    pub fn producer_epoch(&self, producer_id: i64) -> Option<i16> {
        self.producers.epoch(producer_id)
    }

    fn recover_producers(&mut self) -> Result<()> {
        // Use the newest snapshot that lines up with a segment boundary we still have.
        let mut snapshots: Vec<i64> = fs::read_dir(&self.dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                e.file_name()
                    .into_string()
                    .ok()?
                    .strip_suffix(".producers")?
                    .parse()
                    .ok()
            })
            .filter(|o| self.segments.iter().any(|s| s.base_offset == *o))
            .collect();
        snapshots.sort_unstable();
        let from = match snapshots.last() {
            Some(offset) => {
                let data = fs::read(self.dir.join(format!("{offset:020}.producers")))?;
                self.producers = ProducerStates::from_bytes(&data)?;
                *offset
            }
            None => self.log_start_offset(),
        };
        let now = now_ms();
        for seg in self.segments.iter().filter(|s| s.base_offset >= from) {
            let mut pos = 0;
            while pos < seg.size {
                let header = read_header(&seg.file, pos)?;
                self.producers.apply(&header, now);
                pos += header.size as u64;
            }
        }
        Ok(())
    }

    /// Keep only the two newest producer snapshots.
    fn prune_snapshots(&self) -> Result<()> {
        let mut snapshots: Vec<i64> = fs::read_dir(&self.dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                e.file_name()
                    .into_string()
                    .ok()?
                    .strip_suffix(".producers")?
                    .parse()
                    .ok()
            })
            .collect();
        snapshots.sort_unstable();
        let n = snapshots.len();
        for offset in snapshots.into_iter().take(n.saturating_sub(2)) {
            fs::remove_file(self.dir.join(format!("{offset:020}.producers")))?;
        }
        Ok(())
    }
}

/// A timestamp lookup captured under the partition lock, performed without it.
pub struct TimestampPlan {
    segments: Vec<(Arc<File>, u64, i64)>,
}

impl TimestampPlan {
    /// Find the first offset whose record timestamp is at or after `timestamp`.
    pub fn find(&self, timestamp: i64) -> Result<Option<(i64, i64)>> {
        for (file, size, max_timestamp) in &self.segments {
            if *max_timestamp < timestamp {
                continue;
            }
            let mut pos = 0;
            while pos < *size {
                let header = read_header(file, pos)?;
                if header.max_timestamp >= timestamp {
                    let mut batch = vec![0u8; header.size];
                    file.read_exact_at(&mut batch, pos)?;
                    for (offset, ts) in crate::records::timestamps(&batch)? {
                        if ts >= timestamp {
                            return Ok(Some((offset, ts)));
                        }
                    }
                }
                pos += header.size as u64;
            }
        }
        Ok(None)
    }
}

/// A read decided under the partition lock, performed without it.
pub struct ReadPlan {
    file: Arc<File>,
    start: u64,
    end: u64,
    offset: i64,
    max_bytes: usize,
    allow_oversized_first: bool,
}

impl ReadPlan {
    pub fn execute(self) -> Result<ReadResult> {
        let mut pos = self.start;
        // Skip batches that end before the requested offset.
        while pos < self.end {
            let header = read_header(&self.file, pos)?;
            if header.last_offset() >= self.offset {
                break;
            }
            pos += header.size as u64;
        }
        if pos >= self.end {
            return Ok(ReadResult::default());
        }
        let available = (self.end - pos) as usize;
        let first = read_header(&self.file, pos)?.size;
        if first > self.max_bytes && !self.allow_oversized_first {
            return Ok(ReadResult::default());
        }
        let want = available.min(self.max_bytes.max(first));
        let mut buf = vec![0u8; want];
        self.file.read_exact_at(&mut buf, pos)?;
        // Return only whole batches.
        let mut cut = 0;
        while cut + batch::HEADER_LEN <= buf.len() {
            let h = batch::parse_header(&buf[cut..])?;
            if cut + h.size > buf.len() {
                break;
            }
            cut += h.size;
        }
        buf.truncate(cut);
        Ok(ReadResult {
            records: Bytes::from(buf),
        })
    }
}

fn segment_path(dir: &Path, base: i64) -> PathBuf {
    dir.join(format!("{base:020}.log"))
}

fn read_header(file: &File, pos: u64) -> Result<BatchHeader> {
    let mut buf = [0u8; batch::HEADER_LEN];
    file.read_exact_at(&mut buf, pos)?;
    batch::parse_header(&buf)
}

fn last_batch(seg: &Segment) -> Result<Option<BatchHeader>> {
    let mut pos = seg.index.last().map_or(0, |e| e.position);
    let mut last = None;
    while pos < seg.size {
        let h = read_header(&seg.file, pos)?;
        pos += h.size as u64;
        last = Some(h);
    }
    Ok(last)
}

/// Rebuild a segment's index by reading every batch. With `truncate`, cut off a
/// torn or corrupt tail (only allowed for the active segment).
fn scan_segment(seg: &mut Segment, truncate: bool) -> Result<()> {
    let mut pos = 0u64;
    let mut expected_offset = seg.base_offset;
    let mut buf = Vec::new();
    while pos < seg.size {
        let valid = (|| -> Result<BatchHeader> {
            if seg.size - pos < batch::HEADER_LEN as u64 {
                bail!("truncated header");
            }
            let h = read_header(&seg.file, pos)?;
            if pos + h.size as u64 > seg.size {
                bail!("truncated batch");
            }
            if h.base_offset != expected_offset {
                bail!("offset {} where {} was expected", h.base_offset, expected_offset);
            }
            buf.resize(h.size, 0);
            seg.file.read_exact_at(&mut buf, pos)?;
            if !batch::crc_matches(&buf) {
                bail!("CRC mismatch");
            }
            Ok(h)
        })();
        match valid {
            Ok(h) => {
                seg.record(&h, pos);
                expected_offset = h.last_offset() + 1;
                pos += h.size as u64;
            }
            Err(e) if truncate => {
                tracing::warn!(
                    segment = %seg.path.display(),
                    position = pos,
                    discarded = seg.size - pos,
                    "truncating invalid log tail: {e}"
                );
                seg.file.set_len(pos)?;
                seg.file.sync_all()?;
                seg.size = pos;
            }
            Err(e) => bail!("corrupt sealed segment {}: {e}", seg.path.display()),
        }
    }
    Ok(())
}

/// Write a file by writing a temporary file, syncing it and renaming it into place.
pub fn write_atomically(path: &Path, data: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = File::create(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        sync_dir(dir)?;
    }
    Ok(())
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::test_support::batch;

    fn config() -> LogConfig {
        LogConfig {
            segment_bytes: 300,
            ..LogConfig::default()
        }
    }

    fn append(log: &mut PartitionLog, records: Vec<u8>) -> Result<Appended, AppendError> {
        let batches = batch::split_and_validate(&records).unwrap();
        log.append(&records, &batches)
    }

    fn read_all(log: &PartitionLog, from: i64) -> Vec<BatchHeader> {
        let mut out = Vec::new();
        let mut offset = from;
        loop {
            let read = log.read_plan(offset, 1 << 20, true).unwrap().execute().unwrap();
            if read.records.is_empty() {
                return out;
            }
            let batches = batch::split_and_validate(&read.records).unwrap();
            for (h, _) in batches {
                offset = h.last_offset() + 1;
                out.push(h);
            }
        }
    }

    #[test]
    fn appends_roll_segments_and_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), config()).unwrap();
        for i in 0..20 {
            let a = append(&mut log, batch(3, 1_000 + i, -1, -1, -1)).unwrap();
            assert_eq!(a.base_offset, i * 3);
        }
        assert_eq!(log.log_end_offset(), 60);
        assert!(log.segments.len() > 3, "small segments should have rolled");
        let before = read_all(&log, 0);
        assert_eq!(before.len(), 20);
        // Reading from the middle of a batch returns that whole batch.
        assert_eq!(read_all(&log, 31)[0].base_offset, 30);
        drop(log);

        let log = PartitionLog::open(dir.path(), config()).unwrap();
        assert_eq!(log.log_end_offset(), 60);
        assert_eq!(read_all(&log, 0), before);
        assert_eq!(log.read_plan(61, 100, true).err(), Some(ReadError::OffsetOutOfRange));
        assert!(read_all(&log, 60).is_empty());
    }

    #[test]
    fn torn_tail_is_truncated_on_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        append(&mut log, batch(2, 1, -1, -1, -1)).unwrap();
        append(&mut log, batch(2, 2, -1, -1, -1)).unwrap();
        drop(log);
        // A crash left half of a third batch behind.
        let half = batch(2, 3, -1, -1, -1);
        let path = dir.path().join(format!("{:020}.log", 0));
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&half[..half.len() / 2]).unwrap();
        drop(f);

        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        assert_eq!(log.log_end_offset(), 4);
        assert_eq!(append(&mut log, batch(1, 4, -1, -1, -1)).unwrap().base_offset, 4);
        assert_eq!(read_all(&log, 0).len(), 3);
    }

    #[test]
    fn idempotent_state_survives_restart_across_rolls() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), config()).unwrap();
        for seq in 0..10 {
            append(&mut log, batch(1, 0, 7, 0, seq)).unwrap();
        }
        drop(log);
        let mut log = PartitionLog::open(dir.path(), config()).unwrap();
        // A retry of the last batch is recognised as a duplicate after restart.
        let dup = append(&mut log, batch(1, 0, 7, 0, 9)).unwrap();
        assert_eq!(dup.base_offset, 9);
        assert_eq!(log.log_end_offset(), 10);
        assert!(matches!(
            append(&mut log, batch(1, 0, 7, 0, 12)),
            Err(AppendError::OutOfOrderSequence)
        ));
        assert_eq!(append(&mut log, batch(1, 0, 7, 0, 10)).unwrap().base_offset, 10);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_write_stops_appends_and_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        append(&mut log, batch(1, 1, -1, -1, -1)).unwrap();
        assert_eq!(log.write_error(), None);
        // /dev/full fails every write with ENOSPC.
        let full = OpenOptions::new().append(true).open("/dev/full").unwrap();
        let file = std::mem::replace(&mut log.segments[0].file, Arc::new(full));
        assert!(append(&mut log, batch(1, 2, -1, -1, -1)).is_err());
        log.segments[0].file = file;
        assert!(append(&mut log, batch(1, 3, -1, -1, -1)).is_err());
        assert!(log.write_error().unwrap().contains("No space left on device"));
        log.close();
        assert_eq!(log.write_error(), None, "a deleted topic is not a failed write");
    }

    #[test]
    fn retention_deletes_old_sealed_segments() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(
            dir.path(),
            LogConfig {
                retention_ms: 1_000,
                ..config()
            },
        )
        .unwrap();
        for i in 0..10 {
            // Old records first, then recent ones.
            let ts = if i < 5 { 10 } else { 100_000 };
            append(&mut log, batch(3, ts, -1, -1, -1)).unwrap();
        }
        let removed = log.enforce_retention(50_000).unwrap();
        assert!(removed > 0);
        assert!(log.log_start_offset() > 0);
        assert_eq!(log.read_plan(0, 100, true).err(), Some(ReadError::OffsetOutOfRange));
        let start = log.log_start_offset();
        drop(log);
        let log = PartitionLog::open(dir.path(), config()).unwrap();
        assert_eq!(log.log_start_offset(), start);
        assert_eq!(log.log_end_offset(), 30);
    }

    #[test]
    fn finds_offsets_by_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), config()).unwrap();
        for i in 0..10 {
            append(&mut log, batch(1, i * 100, -1, -1, -1)).unwrap();
        }
        let plan = log.timestamp_plan();
        assert_eq!(plan.find(450).unwrap(), Some((5, 500)));
        assert_eq!(plan.find(0).unwrap(), Some((0, 0)));
        assert_eq!(plan.find(10_000).unwrap(), None);
    }

    #[test]
    fn oversized_batches_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(
            dir.path(),
            LogConfig {
                max_message_bytes: 70,
                ..LogConfig::default()
            },
        )
        .unwrap();
        assert!(matches!(
            append(&mut log, batch(5, 0, -1, -1, -1)),
            Err(AppendError::MessageTooLarge)
        ));
        assert_eq!(log.log_end_offset(), 0);
    }

    #[test]
    fn retention_bytes_keeps_the_limit_like_kafka() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), config()).unwrap();
        for _ in 0..4 {
            append(&mut log, batch(3, 0, -1, -1, -1)).unwrap();
        }
        log.roll().unwrap();
        let sealed: u64 = log.segments.iter().map(|s| s.size).sum();
        // Exactly the sealed size: deleting it would leave less than the limit, so keep it.
        log.config.retention_bytes = sealed as i64;
        log.config.retention_ms = -1;
        assert_eq!(log.enforce_retention(now_ms()).unwrap(), 0);
        append(&mut log, batch(3, 0, -1, -1, -1)).unwrap();
        // Keep what the two newest segments hold: the oldest goes, the next one stays.
        log.config.retention_bytes = (log.segments[1].size + log.segments[2].size) as i64;
        assert_eq!(log.enforce_retention(now_ms()).unwrap(), 1);
    }

    #[test]
    fn only_the_first_batch_of_a_response_may_exceed_max_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        let b = batch(3, 0, -1, -1, -1);
        let size = b.len();
        append(&mut log, b).unwrap();
        append(&mut log, batch(3, 0, -1, -1, -1)).unwrap();
        let oversized = log.read_plan(0, 10, true).unwrap().execute().unwrap();
        assert_eq!(oversized.records.len(), size);
        assert!(
            log.read_plan(0, 10, false)
                .unwrap()
                .execute()
                .unwrap()
                .records
                .is_empty()
        );
        let both = log.read_plan(0, 2 * size, false).unwrap().execute().unwrap();
        assert_eq!(both.records.len(), 2 * size);
    }

    #[test]
    fn closed_log_refuses_appends() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        log.close();
        assert_eq!(log.write_error(), None, "a deleted topic is not a failed write");
        assert!(matches!(
            append(&mut log, batch(1, 0, -1, -1, -1)),
            Err(AppendError::Io(_))
        ));
    }
}
