//! A partition's append-only log, stored as segment files.
//!
//! Each segment is a file named after its first offset (`00000000000000000042.log`)
//! that holds record batches back to back, exactly as Kafka writes them. When a
//! segment is sealed the broker writes a sparse offset index beside it
//! (`.index`) and a snapshot of idempotent-producer state (`.producers`).
//! On startup sealed segments load from their index; the active segment is
//! rescanned and any torn tail left by a crash is truncated.
//!
//! Offsets rise through the log but may skip: a sealed segment can have lost
//! records anywhere, or all of them.

mod compact;
pub(crate) mod files;

pub use compact::{Pass, compact, due};

use crate::batch::{self, BatchHeader};
use crate::handlers::REQUEST_LOG;
use crate::producer::{AbortedTransaction, ActiveProducer, ProducerCheck, ProducerStates};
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
    /// Whether the latest record of every key is kept: `cleanup.policy` has `compact`.
    pub compact: bool,
    /// Whether old segments are deleted: `cleanup.policy` has `delete`.
    pub delete: bool,
    /// How long a delete stays readable after compaction first reaches it.
    pub delete_retention_ms: i64,
    /// A partition is compacted when more than this share of it is not yet compacted.
    pub min_cleanable_dirty_ratio: f64,
    /// Records younger than this are not compacted.
    pub min_compaction_lag_ms: i64,
    /// A record older than this makes its partition due, and seals the segment it is in.
    pub max_compaction_lag_ms: i64,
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
            compact: false,
            delete: true,
            delete_retention_ms: 24 * 3600 * 1000,
            min_cleanable_dirty_ratio: 0.5,
            min_compaction_lag_ms: 0,
            max_compaction_lag_ms: i64::MAX,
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
    /// The offset after the last batch here, or `base_offset` when there is none.
    end_offset: i64,
    index: Vec<IndexEntry>,
    bytes_since_index: u64,
    max_timestamp: i64,
    created_ms: i64,
    /// The newest time in the first batch. `None` when there is no batch, and for a
    /// sealed segment that was loaded with its index.
    first_timestamp: Option<i64>,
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
        if position == 0 {
            self.first_timestamp = Some(header.max_timestamp);
        }
        self.max_timestamp = self.max_timestamp.max(header.max_timestamp);
        self.end_offset = header.last_offset() + 1;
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
    /// A transactional batch from a producer that is not registered here.
    InvalidTxnState,
    /// The topic was deleted.
    Closed,
    Io(anyhow::Error),
}

/// Bytes read from the log for a fetch.
#[derive(Debug, Default)]
pub struct ReadResult {
    pub records: Bytes,
    /// The offset after the last batch in `records`.
    pub end_offset: i64,
    /// The aborted transactions that may have records in a committed read.
    pub aborted: Vec<AbortedTransaction>,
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
    cleaner: compact::Cleaner,
}

impl PartitionLog {
    /// Open or create the log in `dir`, recovering after a crash if needed.
    pub fn open(dir: &Path, config: LogConfig) -> Result<Self> {
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        compact::recover(dir).with_context(|| format!("recover compaction in {}", dir.display()))?;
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
                end_offset: *base,
                index: Vec::new(),
                bytes_since_index: 0,
                max_timestamp: -1,
                created_ms: now_ms(),
                first_timestamp: None,
            };
            match bases.get(i + 1) {
                Some(&next) if seg.load_index() => {
                    seg.end_offset = indexed_end(&seg, next)
                        .with_context(|| format!("corrupt sealed segment {}", seg.path.display()))?;
                }
                Some(&next) => {
                    scan_segment(&mut seg, Some(next))?;
                    seg.write_index()?;
                }
                None => scan_segment(&mut seg, None)?,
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
        let next_offset = segments.last().unwrap().end_offset;
        let mut log = PartitionLog {
            dir: dir.to_path_buf(),
            config,
            segments,
            next_offset,
            producers: ProducerStates::default(),
            failed: None,
            closed: false,
            cleaner: compact::Cleaner::default(),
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
        self.check_writable()?;
        for (header, _) in batches {
            if header.size > self.config.max_message_bytes {
                return Err(AppendError::MessageTooLarge);
            }
        }
        // Idempotent producers: reject bad sequences, return the original offset for duplicates.
        // Kafka clients send at most one batch per partition per request when idempotent.
        if batches.iter().any(|(h, _)| h.producer_id >= 0 || h.is_transactional()) {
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
                ProducerCheck::NotRegistered => return Err(AppendError::InvalidTxnState),
                ProducerCheck::Accept => {}
            }
        }

        let total: usize = batches.iter().map(|(h, _)| h.size).sum();
        let newest = batches.iter().map(|(h, _)| h.max_timestamp).max().unwrap_or(-1);
        self.maybe_roll(total as u64, newest)?;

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

        let base_offset = self.next_offset;
        self.write(&out, &assigned, self.config.fsync)?;
        for (h, _) in &assigned {
            tracing::debug!(
                target: REQUEST_LOG,
                log = ?self.dir.file_name(),
                producer = h.producer_id,
                epoch = h.producer_epoch,
                base = h.base_offset,
                last = h.last_offset(),
                transactional = h.is_transactional(),
                "appended"
            );
        }
        let now = now_ms();
        for (h, _) in &assigned {
            self.producers.apply(h, now);
        }
        Ok(Appended {
            base_offset,
            log_start_offset: self.log_start_offset(),
        })
    }

    /// Let `producer_id` write transactionally at `epoch` until its marker is written.
    pub fn register_producer(&mut self, producer_id: i64, epoch: i16) {
        self.producers.register(producer_id, epoch);
    }

    /// End a producer's transaction with a commit or abort marker and return the
    /// marker's offset. It is synced even when `fsync` is off.
    pub fn write_marker(&mut self, producer_id: i64, epoch: i16, commit: bool) -> Result<i64, AppendError> {
        self.check_writable()?;
        let now = now_ms();
        let mut out = batch::marker(producer_id, epoch, commit, now);
        self.maybe_roll(out.len() as u64, now)?;
        let offset = self.next_offset;
        batch::assign(&mut out, offset, 0);
        let header = batch::parse_header(&out).map_err(AppendError::Io)?;
        self.write(&out, &[(header, 0)], true)?;
        tracing::debug!(target: REQUEST_LOG, log = ?self.dir.file_name(), producer = producer_id, epoch, commit, offset, "marker");
        self.producers.apply_marker(&header, commit, now);
        Ok(offset)
    }

    /// Where the oldest open transaction starts, or the log end when none is open.
    pub fn last_stable_offset(&self) -> i64 {
        self.producers.last_stable_offset(self.next_offset)
    }

    /// The producers that have a transaction open in this partition.
    pub fn open_transactions(&self) -> impl Iterator<Item = i64> + '_ {
        self.producers.open_producers()
    }

    /// Make the next write fail, as a broken disk would.
    #[cfg(test)]
    pub(crate) fn break_writes(&mut self) {
        let segment = self.segments.last_mut().unwrap();
        segment.file = Arc::new(File::open(&segment.path).unwrap());
    }

    /// Make writes fail as on a full disk. Linux has `/dev/full` for this.
    #[cfg(test)]
    pub(crate) fn fill_disk(&mut self) {
        let full = OpenOptions::new().append(true).open("/dev/full").unwrap();
        self.segments.last_mut().unwrap().file = Arc::new(full);
    }

    fn check_writable(&self) -> Result<(), AppendError> {
        if self.closed {
            return Err(AppendError::Closed);
        }
        match &self.failed {
            Some(e) => Err(AppendError::Io(anyhow::anyhow!(
                "log is unwritable after an earlier I/O error ({e}); restart to recover"
            ))),
            None => Ok(()),
        }
    }

    /// Write batches whose offsets are assigned to the active segment. Each comes with
    /// its position in `out`.
    fn write(&mut self, out: &[u8], batches: &[(BatchHeader, u64)], sync: bool) -> Result<(), AppendError> {
        let seg = self.segments.last_mut().unwrap();
        let mut file: &File = &seg.file;
        if let Err(e) = file
            .write_all(out)
            .and_then(|_| if sync { file.sync_data() } else { Ok(()) })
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
        for (h, rel) in batches {
            seg.record(h, base + rel);
            self.next_offset = h.last_offset() + 1;
        }
        seg.size += out.len() as u64;
        Ok(())
    }

    /// Seal the segment being written if `incoming` bytes, the newest of them of
    /// `newest`, are not to go into it.
    fn maybe_roll(&mut self, incoming: u64, newest: i64) -> Result<(), AppendError> {
        let active = self.segments.last().unwrap();
        let too_big = active.size > 0 && active.size + incoming > self.config.segment_bytes;
        let too_old = active.size > 0 && now_ms() - active.created_ms > self.config.segment_ms;
        // By the times of the records, as Kafka does it, so that a restart does not begin
        // the wait again and old records do not seal a segment at every write. A first
        // batch without a time counts from when the segment was opened.
        let lagged = self.config.compact
            && active.first_timestamp.is_some_and(|first| {
                let age = if first >= 0 {
                    newest.saturating_sub(first)
                } else {
                    now_ms() - active.created_ms
                };
                age > self.config.max_compaction_lag_ms
            });
        if (too_big || too_old || lagged)
            && let Err(e) = self.roll()
        {
            self.failed = Some(format!("{e:#}"));
            return Err(AppendError::Io(e));
        }
        Ok(())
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
            end_offset: self.next_offset,
            index: Vec::new(),
            bytes_since_index: 0,
            max_timestamp: -1,
            created_ms: now_ms(),
            first_timestamp: None,
        });
        self.prune_snapshots()?;
        Ok(())
    }

    /// Plan a read of up to `max_bytes` starting at the batch that contains `offset`.
    /// With `allow_oversized_first`, the first batch is returned whole even if it
    /// exceeds `max_bytes`; Kafka allows that only for the first batch of a response.
    /// A `committed` read stops at the last stable offset.
    pub fn read_plan(
        &self,
        offset: i64,
        max_bytes: usize,
        allow_oversized_first: bool,
        committed: bool,
    ) -> Result<ReadPlan, ReadError> {
        if offset < self.log_start_offset() || offset > self.next_offset {
            return Err(ReadError::OffsetOutOfRange);
        }
        let i = self.segments.partition_point(|s| s.base_offset <= offset) - 1;
        // That segment may hold nothing from `offset` on; then the next one that has
        // something does.
        let seg = self.segments[i..]
            .iter()
            .find(|s| s.size > 0 && s.end_offset > offset)
            .unwrap_or(&self.segments[i]);
        let upto = if committed {
            self.last_stable_offset()
        } else {
            self.next_offset
        };
        // Taken with the files, so that the two are of one moment: compaction removes
        // records, and then the entries that name them. Below the last stable offset
        // every abort has its entry, and a read stays in this segment.
        let aborted = if committed && self.producers.has_aborted_from(offset) {
            self.producers.aborted(offset, upto.min(seg.end_offset))
        } else {
            Vec::new()
        };
        Ok(ReadPlan {
            file: seg.file.clone(),
            start: seg.lookup(offset),
            end: seg.size,
            offset,
            upto,
            aborted,
            max_bytes,
            allow_oversized_first,
        })
    }

    /// How many segments, from the start of the log, may be compacted at `now`.
    fn cleanable(&self, now: i64) -> usize {
        let mut sealed = self.segments.len() - 1;
        // Never the last sealed one while the segment being written is empty: a reader
        // could then never reach the end.
        if self.segments[sealed].size == 0 {
            sealed = sealed.saturating_sub(1);
        }
        // Only what lies wholly before the oldest open transaction. One that opens later
        // writes after all of it.
        let stable = self.last_stable_offset();
        while sealed > 0 && self.segments[sealed].base_offset > stable {
            sealed -= 1;
        }
        if self.config.min_compaction_lag_ms > 0 {
            let youngest = now.saturating_sub(self.config.min_compaction_lag_ms);
            let young = self.segments[..sealed].iter().position(|s| s.max_timestamp > youngest);
            sealed = young.unwrap_or(sealed);
        }
        sealed
    }

    /// Delete sealed segments that are past retention. Returns how many were removed.
    pub fn enforce_retention(&mut self, now: i64) -> Result<usize> {
        // A closed log's directory may already belong to a recreated topic.
        if !self.config.delete || self.closed || self.failed.is_some() {
            return Ok(0);
        }
        let mut removed = 0;
        let mut total = self.size();
        // What an open transaction wrote, and everything after it, stays.
        let last_stable = self.last_stable_offset();
        // A segment with nothing left in it has no age of its own. It goes with the next
        // one that is deleted: alone, it would move the start of the log although
        // nothing had expired.
        let mut empty = 0;
        // A swap that is not finished names files from here on.
        let keeps_from = self.cleaner.keeps_from().unwrap_or(i64::MAX);
        while self.segments.len() > empty + 1
            && self.segments[empty + 1].base_offset <= last_stable
            && self.segments[empty].base_offset < keeps_from
        {
            let oldest = &self.segments[empty];
            if oldest.size == 0 {
                empty += 1;
                continue;
            }
            let expired = self.config.retention_ms >= 0
                && oldest.max_timestamp >= 0
                && oldest.max_timestamp < now - self.config.retention_ms;
            // Like Kafka, only delete a segment if what remains still meets the limit.
            let oversized =
                self.config.retention_bytes >= 0 && total - oldest.size >= self.config.retention_bytes as u64;
            if !(expired || oversized) {
                break;
            }
            total -= oldest.size;
            for seg in self.segments.drain(..=empty) {
                fs::remove_file(&seg.path)?;
                let _ = fs::remove_file(seg.index_path());
                removed += 1;
            }
            empty = 0;
        }
        if removed > 0 {
            self.producers.forget_aborted_before(self.log_start_offset());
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

    /// The producers that have written here, for DescribeProducers.
    pub fn active_producers(&self) -> Vec<ActiveProducer> {
        self.producers.active()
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
        // In a compacted partition older snapshots and the log no longer tell the whole
        // story. The one of the segment being written is made before it, so a crash
        // cannot leave it out.
        let active = self.segments.last().unwrap().base_offset;
        if active > 0 && !snapshots.contains(&active) && self.dir.join(compact::PROGRESS).try_exists()? {
            bail!(
                "producer snapshot {} is missing, and this compacted partition cannot be read without it",
                self.dir.join(format!("{active:020}.producers")).display()
            );
        }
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
                if header.is_control() {
                    let mut marker = vec![0u8; header.size];
                    seg.file.read_exact_at(&mut marker, pos)?;
                    self.producers
                        .apply_marker(&header, batch::marker_commits(&marker)?, now);
                } else {
                    self.producers.apply(&header, now);
                }
                pos += header.size as u64;
            }
        }
        // A snapshot can be older than the last retention run or compaction pass.
        let compacted = compact::read_progress(&self.dir)?.unwrap_or(0);
        self.producers
            .forget_aborted_before(compacted.max(self.log_start_offset()));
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
    /// Batches from this offset on are left out.
    upto: i64,
    /// Those that may have records before `upto` in this segment.
    aborted: Vec<AbortedTransaction>,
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
        if pos >= self.end || self.offset >= self.upto {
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
        let mut end_offset = self.offset;
        while cut + batch::HEADER_LEN <= buf.len() {
            let h = batch::parse_header(&buf[cut..])?;
            if cut + h.size > buf.len() || h.base_offset >= self.upto {
                break;
            }
            cut += h.size;
            end_offset = h.last_offset() + 1;
        }
        buf.truncate(cut);
        let mut aborted = self.aborted;
        aborted.retain(|a| a.first_offset < end_offset);
        Ok(ReadResult {
            records: Bytes::from(buf),
            end_offset,
            aborted,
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

/// Where a sealed segment with a loaded index ends, from the batches after the last
/// index entry.
fn indexed_end(seg: &Segment, next_base: i64) -> Result<i64> {
    let (mut pos, mut end) = seg
        .index
        .last()
        .map_or((0, seg.base_offset), |e| (e.position, e.offset));
    while pos < seg.size {
        let h = read_header(&seg.file, pos)?;
        check_sealed_offsets(&h, end, next_base)?;
        end = h.last_offset() + 1;
        pos += h.size as u64;
    }
    Ok(end)
}

/// A sealed segment may skip offsets, as long as they rise and stay below the next
/// segment. The checksum of a batch does not cover its first offset.
fn check_sealed_offsets(h: &BatchHeader, end: i64, next_base: i64) -> Result<()> {
    if h.base_offset < end {
        bail!("offset {} where {end} or later was expected", h.base_offset);
    }
    // The first test keeps `last_offset` from overflowing.
    if h.base_offset >= next_base || h.last_offset() >= next_base {
        bail!("offset {} reaches the next segment, at {next_base}", h.base_offset);
    }
    Ok(())
}

/// Rebuild a segment's index by reading every batch. `next_base` is where the
/// following segment starts. The segment being written, which has none following, has
/// no gaps, and a torn or corrupt tail of it is cut off.
fn scan_segment(seg: &mut Segment, next_base: Option<i64>) -> Result<()> {
    let mut pos = 0u64;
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
            // `end_offset` is where the batches read so far end.
            match next_base {
                Some(next) => check_sealed_offsets(&h, seg.end_offset, next)?,
                None if h.base_offset != seg.end_offset => {
                    bail!("offset {} where {} was expected", h.base_offset, seg.end_offset);
                }
                None => {}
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
                pos += h.size as u64;
            }
            Err(e) if next_base.is_none() => {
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
    let f = files::create(&tmp)?;
    files::write_at(&f, data, 0)?;
    files::sync(&f)?;
    files::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        files::sync_dir(dir)?;
    }
    Ok(())
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    files::sync_dir(dir)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::test_support::{batch, transactional};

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
            let read = log.read_plan(offset, 1 << 20, true, false).unwrap().execute().unwrap();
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
        assert_eq!(
            log.read_plan(61, 100, true, false).err(),
            Some(ReadError::OffsetOutOfRange)
        );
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

    /// The number of segments after writing a record at each of `times` to a compacted
    /// log with a maximum lag of 100.
    fn segments_after(config: LogConfig, times: &[i64]) -> Vec<usize> {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), config).unwrap();
        times
            .iter()
            .map(|&time| {
                append(&mut log, batch(1, time, -1, -1, -1)).unwrap();
                log.segments.len()
            })
            .collect()
    }

    fn lagging() -> LogConfig {
        LogConfig {
            compact: true,
            max_compaction_lag_ms: 100,
            ..LogConfig::default()
        }
    }

    #[test]
    fn the_maximum_lag_seals_by_the_times_of_the_records() {
        // The age is from the segment's first record, and has to be above the lag. Old
        // records do not seal a segment at every write, and an older one never does.
        assert_eq!(
            segments_after(lagging(), &[1_000, 1_050, 1_100, 1_101, 1_102]),
            [1, 1, 1, 2, 2]
        );
        assert_eq!(segments_after(lagging(), &[1_000, 10, 20, 1_090]), [1, 1, 1, 1]);
        // A record without a time is no older than any other.
        assert_eq!(segments_after(lagging(), &[1_000, -1]), [1, 1]);
        // Only a compacted log.
        let plain = LogConfig {
            compact: false,
            ..lagging()
        };
        assert_eq!(segments_after(plain, &[1_000, 5_000]), [1, 1]);
    }

    /// As Kafka does, a segment whose first record has no time counts from when it was
    /// opened.
    #[test]
    fn a_segment_that_starts_with_a_record_without_a_time_is_sealed_by_the_clock() {
        let dir = tempfile::tempdir().unwrap();
        let hour = 3_600_000;
        let config = LogConfig {
            max_compaction_lag_ms: hour,
            ..lagging()
        };
        let mut log = PartitionLog::open(dir.path(), config).unwrap();
        append(&mut log, batch(1, -1, -1, -1, -1)).unwrap();
        append(&mut log, batch(1, now_ms(), -1, -1, -1)).unwrap();
        assert_eq!(log.segments.len(), 1);
        // As if it had been opened over an hour ago.
        log.segments[0].created_ms -= hour + 1;
        append(&mut log, batch(1, now_ms(), -1, -1, -1)).unwrap();
        assert_eq!(log.segments.len(), 2);
    }

    #[test]
    fn a_restart_does_not_begin_the_wait_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), lagging()).unwrap();
        append(&mut log, batch(1, 1_000, -1, -1, -1)).unwrap();
        drop(log);
        let mut log = PartitionLog::open(dir.path(), lagging()).unwrap();
        log.write_marker(1, 0, true).unwrap();
        assert_eq!(log.segments.len(), 2, "a marker is a write too");
    }

    #[test]
    fn retention_is_for_the_delete_policy() {
        for (compact, delete, removed) in [(false, true, 1), (true, true, 1), (true, false, 0), (false, false, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let config = LogConfig {
                compact,
                delete,
                retention_ms: 0,
                retention_bytes: 0,
                ..LogConfig::default()
            };
            let mut log = PartitionLog::open(dir.path(), config).unwrap();
            append(&mut log, batch(1, 10, -1, -1, -1)).unwrap();
            log.roll().unwrap();
            assert_eq!(log.enforce_retention(now_ms()).unwrap(), removed, "{compact} {delete}");
        }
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
        assert_eq!(
            log.read_plan(0, 100, true, false).err(),
            Some(ReadError::OffsetOutOfRange)
        );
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
        let oversized = log.read_plan(0, 10, true, false).unwrap().execute().unwrap();
        assert_eq!(oversized.records.len(), size);
        assert!(
            log.read_plan(0, 10, false, false)
                .unwrap()
                .execute()
                .unwrap()
                .records
                .is_empty()
        );
        let both = log.read_plan(0, 2 * size, false, false).unwrap().execute().unwrap();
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
            Err(AppendError::Closed)
        ));
        assert!(matches!(log.write_marker(1, 0, true), Err(AppendError::Closed)));
    }

    // Transactions.

    /// A transactional batch of `count` records from `producer_id`.
    fn txn(count: i32, producer_id: i64, epoch: i16, sequence: i32) -> Vec<u8> {
        transactional(batch(count, 1_000, producer_id, epoch, sequence))
    }

    fn copy_of(dir: &Path) -> tempfile::TempDir {
        let copy = tempfile::tempdir().unwrap();
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), copy.path().join(entry.file_name())).unwrap();
        }
        copy
    }

    /// Run `check` on the log as it is, on a copy reopened from its segments alone,
    /// and on a copy reopened from a snapshot of the producer state.
    fn live_and_reopened(log: &mut PartitionLog, check: impl Fn(&mut PartitionLog)) {
        let replayed = copy_of(&log.dir);
        for entry in fs::read_dir(replayed.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "producers") {
                fs::remove_file(path).unwrap();
            }
        }
        let snapshot = copy_of(&log.dir);
        let mut rolled = PartitionLog::open(snapshot.path(), log.config.clone()).unwrap();
        // Registrations are not saved; a snapshot made here holds what the live log's would.
        rolled.roll().unwrap();
        drop(rolled);
        let mut replayed = PartitionLog::open(replayed.path(), log.config.clone()).unwrap();
        let mut rolled = PartitionLog::open(snapshot.path(), log.config.clone()).unwrap();
        check(&mut replayed);
        check(&mut rolled);
        check(log);
    }

    /// Base offsets of the batches a committed reader gets from `from`, and the
    /// aborted transactions that come with them.
    fn read_committed(log: &PartitionLog, from: i64, max_bytes: usize) -> (Vec<i64>, Vec<(i64, i64)>) {
        let read = log.read_plan(from, max_bytes, true, true).unwrap().execute().unwrap();
        if read.records.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let offsets = batch::split_and_validate(&read.records)
            .unwrap()
            .iter()
            .map(|(h, _)| h.base_offset)
            .collect();
        (
            offsets,
            read.aborted.iter().map(|a| (a.producer_id, a.first_offset)).collect(),
        )
    }

    #[test]
    fn only_a_registered_producer_writes_transactionally_at_its_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        assert!(matches!(
            append(&mut log, txn(1, 7, 1, 0)),
            Err(AppendError::InvalidTxnState)
        ));
        log.register_producer(7, 1);
        assert!(matches!(
            append(&mut log, txn(1, 7, 0, 0)),
            Err(AppendError::InvalidProducerEpoch)
        ));
        assert!(matches!(
            append(&mut log, txn(1, 7, 2, 0)),
            Err(AppendError::InvalidTxnState)
        ));
        assert!(matches!(
            append(&mut log, txn(1, 8, 1, 0)),
            Err(AppendError::InvalidTxnState)
        ));
        assert!(matches!(
            append(&mut log, txn(1, -1, -1, -1)),
            Err(AppendError::InvalidTxnState)
        ));
        assert_eq!(log.log_end_offset(), 0);
        assert_eq!(append(&mut log, txn(2, 7, 1, 0)).unwrap().base_offset, 0);
        // A resend while the transaction is open is recognised.
        assert_eq!(append(&mut log, txn(2, 7, 1, 0)).unwrap().base_offset, 0);
        assert_eq!(log.log_end_offset(), 2);

        // A restart forgets the registration until the coordinator repeats it.
        live_and_reopened(&mut log, |log| {
            log.register_producer(7, 1);
            assert_eq!(append(log, txn(2, 7, 1, 0)).unwrap().base_offset, 0);
            assert_eq!(append(log, txn(1, 7, 1, 2)).unwrap().base_offset, 2);
        });
        drop(log);
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        assert!(matches!(
            append(&mut log, txn(1, 7, 1, 3)),
            Err(AppendError::InvalidTxnState)
        ));
    }

    #[test]
    fn committed_readers_stop_at_the_oldest_open_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        append(&mut log, batch(1, 0, -1, -1, -1)).unwrap();
        assert_eq!(log.last_stable_offset(), 1);
        log.register_producer(7, 0);
        log.register_producer(8, 0);
        append(&mut log, txn(1, 7, 0, 0)).unwrap(); // 1
        append(&mut log, txn(1, 8, 0, 0)).unwrap(); // 2
        append(&mut log, txn(1, 7, 0, 1)).unwrap(); // 3
        append(&mut log, batch(1, 0, -1, -1, -1)).unwrap(); // 4
        live_and_reopened(&mut log, |log| {
            assert_eq!(log.last_stable_offset(), 1);
            assert_eq!(read_committed(log, 0, 1 << 20), (vec![0], vec![]));
            for from in [1, 3, 5] {
                assert_eq!(read_committed(log, from, 1 << 20), (vec![], vec![]));
            }
            assert_eq!(read_all(log, 0).len(), 5);
        });
        // The newer transaction ends first, so the older one still holds readers back.
        log.write_marker(8, 0, true).unwrap(); // 5
        live_and_reopened(&mut log, |log| assert_eq!(log.last_stable_offset(), 1));
        log.write_marker(7, 0, true).unwrap(); // 6
        live_and_reopened(&mut log, |log| {
            assert_eq!(log.last_stable_offset(), 7);
            assert_eq!(read_committed(log, 0, 1 << 20), ((0..7).collect(), vec![]));
        });
    }

    #[test]
    fn a_marker_ends_the_registration_and_keeps_the_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        log.register_producer(7, 0);
        append(&mut log, txn(1, 7, 0, 0)).unwrap(); // 0
        // More markers than there are remembered batches.
        for offset in 1..=6 {
            assert_eq!(log.write_marker(7, 0, true).unwrap(), offset);
        }
        live_and_reopened(&mut log, |log| {
            // Kafka refuses a resent batch once its transaction has ended.
            assert!(matches!(
                append(log, txn(1, 7, 0, 0)),
                Err(AppendError::InvalidTxnState)
            ));
            assert!(matches!(
                append(log, txn(1, 7, 0, 1)),
                Err(AppendError::InvalidTxnState)
            ));
            log.register_producer(7, 0);
            assert_eq!(append(log, txn(1, 7, 0, 0)).unwrap().base_offset, 0);
            assert_eq!(append(log, txn(1, 7, 0, 1)).unwrap().base_offset, 7);
        });
    }

    #[test]
    fn a_marker_with_a_higher_epoch_locks_the_old_producer_out() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        log.register_producer(7, 0);
        append(&mut log, txn(1, 7, 0, 0)).unwrap();
        log.write_marker(7, 1, false).unwrap();
        // One that had been added to the transaction but never wrote.
        log.register_producer(8, 0);
        log.write_marker(8, 1, false).unwrap();
        live_and_reopened(&mut log, |log| {
            for producer in [7, 8] {
                for records in [txn(1, producer, 0, 1), batch(1, 0, producer, 0, 1)] {
                    assert!(matches!(append(log, records), Err(AppendError::InvalidProducerEpoch)));
                }
                log.register_producer(producer, 1);
                append(log, txn(1, producer, 1, 0)).unwrap();
            }
        });
    }

    #[test]
    fn what_is_said_of_a_producer_survives_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        append(&mut log, batch(1, 1_000, 6, 0, 0)).unwrap(); // 0, idempotent only
        log.register_producer(7, 0);
        append(&mut log, txn(1, 7, 0, 0)).unwrap(); // 1
        log.write_marker(7, 0, true).unwrap(); // 2
        log.register_producer(7, 0);
        append(&mut log, txn(1, 7, 0, 1)).unwrap(); // 3
        let before = log.active_producers();
        assert_eq!(
            before
                .iter()
                .map(|p| (p.coordinator_epoch, p.transaction_start_offset))
                .collect::<Vec<_>>(),
            [(-1, -1), (0, 3)]
        );
        assert_eq!(before[0].last_timestamp, 1_000);
        live_and_reopened(&mut log, |log| assert_eq!(log.active_producers(), before));
    }

    #[test]
    fn only_an_abort_of_written_data_is_listed() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), config()).unwrap();
        append(&mut log, batch(1, 0, -1, -1, -1)).unwrap(); // 0
        log.register_producer(7, 0);
        append(&mut log, txn(2, 7, 0, 0)).unwrap(); // 1, 2
        append(&mut log, txn(1, 7, 0, 2)).unwrap(); // 3
        log.write_marker(7, 0, false).unwrap(); // 4
        // A second copy, as after a crash, and an abort of nothing.
        log.write_marker(7, 0, false).unwrap(); // 5
        log.write_marker(9, 0, false).unwrap(); // 6
        log.register_producer(7, 0);
        append(&mut log, txn(1, 7, 0, 3)).unwrap(); // 7
        log.write_marker(7, 0, true).unwrap(); // 8
        live_and_reopened(&mut log, |log| {
            assert_eq!(log.last_stable_offset(), 9);
            assert_eq!(log.producers.aborted(0, 9).len(), 1);
            assert_eq!(read_committed(log, 0, 1 << 20).1, vec![(7, 1)]);
            assert_eq!(read_committed(log, 3, 1 << 20).1, vec![(7, 1)]);
            assert_eq!(read_committed(log, 4, 1 << 20).1, vec![(7, 1)]);
            assert_eq!(read_committed(log, 5, 1 << 20).1, vec![]);
        });
    }

    #[test]
    fn a_read_lists_only_the_aborted_transactions_it_may_hold() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        let first = txn(1, 1, 0, 0);
        let size = first.len();
        log.register_producer(1, 0);
        log.register_producer(2, 0);
        append(&mut log, first).unwrap(); // 0
        append(&mut log, txn(1, 2, 0, 0)).unwrap(); // 1
        log.write_marker(1, 0, false).unwrap(); // 2
        log.write_marker(2, 0, false).unwrap(); // 3
        log.register_producer(3, 0);
        append(&mut log, txn(1, 3, 0, 0)).unwrap(); // 4
        log.write_marker(3, 0, false).unwrap(); // 5
        live_and_reopened(&mut log, |log| {
            // One batch: the second transaction starts after it.
            assert_eq!(read_committed(log, 0, size), (vec![0], vec![(1, 0)]));
            // Two: it is in the read although its marker is not.
            assert_eq!(read_committed(log, 0, 2 * size), (vec![0, 1], vec![(1, 0), (2, 1)]));
            assert_eq!(read_committed(log, 0, 1 << 20).1, vec![(1, 0), (2, 1), (3, 4)]);
            assert_eq!(read_committed(log, 3, 1 << 20).1, vec![(2, 1), (3, 4)]);
        });
    }

    #[test]
    fn a_later_transaction_that_aborts_first_is_not_listed_for_an_earlier_read() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        let first = txn(1, 1, 0, 0);
        let size = first.len();
        log.register_producer(1, 0);
        log.register_producer(2, 0);
        append(&mut log, first).unwrap(); // 0
        append(&mut log, txn(1, 2, 0, 0)).unwrap(); // 1
        log.write_marker(2, 0, false).unwrap(); // 2
        log.write_marker(1, 0, false).unwrap(); // 3
        live_and_reopened(&mut log, |log| {
            assert_eq!(read_committed(log, 0, size), (vec![0], vec![(1, 0)]));
        });
    }

    #[test]
    fn a_marker_is_written_and_synced_whatever_the_settings_say() {
        let dir = tempfile::tempdir().unwrap();
        let settings = LogConfig {
            fsync: false,
            max_message_bytes: 1,
            ..LogConfig::default()
        };
        let mut log = PartitionLog::open(dir.path(), settings).unwrap();
        log.write_marker(7, 0, true).unwrap();
        // /dev/null takes writes and refuses to sync.
        let null = OpenOptions::new().append(true).open("/dev/null").unwrap();
        log.segments[0].file = Arc::new(null);
        log.config.max_message_bytes = 1 << 20;
        append(&mut log, batch(1, 0, -1, -1, -1)).unwrap();
        assert!(matches!(log.write_marker(7, 0, true), Err(AppendError::Io(_))));
        assert!(log.write_error().is_some());
    }

    /// A read takes the list with its files. It is the one that asking for what the
    /// read returned gives.
    #[test]
    fn a_read_lists_the_transactions_of_what_it_returns() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), config()).unwrap();
        for producer in 1..=5 {
            log.register_producer(producer, 0);
        }
        let mut sequences = [0; 6];
        let mut send = |log: &mut PartitionLog, producer: i64| {
            log.register_producer(producer, 0);
            append(log, txn(1, producer, 0, sequences[producer as usize])).unwrap();
            sequences[producer as usize] += 1;
        };
        // One transaction that spans all of it, and short ones that overlap.
        send(&mut log, 1);
        for round in 0..6 {
            send(&mut log, 2);
            send(&mut log, 3);
            log.write_marker(2, 0, round % 2 == 0).unwrap();
            send(&mut log, 4);
            log.write_marker(3, 0, false).unwrap();
            append(&mut log, batch(1, 0, -1, -1, -1)).unwrap();
            log.write_marker(4, 0, false).unwrap();
        }
        log.write_marker(1, 0, false).unwrap();
        send(&mut log, 5);
        send(&mut log, 2);
        log.write_marker(2, 0, false).unwrap();
        assert!(log.segments.len() > 5);
        let mut listed = 0;
        for from in 0..=log.log_end_offset() {
            for max_bytes in [1, 100, 250, 1 << 20] {
                for committed in [false, true] {
                    let read = log.read_plan(from, max_bytes, true, committed).unwrap();
                    let read = read.execute().unwrap();
                    let expected = if committed && log.producers.has_aborted_from(from) {
                        log.producers.aborted(from, read.end_offset)
                    } else {
                        Vec::new()
                    };
                    assert_eq!(read.aborted, expected, "from {from}, {max_bytes} bytes");
                    listed += read.aborted.len();
                }
            }
        }
        assert!(listed > 100, "{listed}");
    }

    #[test]
    fn retention_keeps_what_an_open_transaction_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let settings = LogConfig {
            retention_ms: 1_000,
            ..config()
        };
        let mut log = PartitionLog::open(dir.path(), settings).unwrap();
        for _ in 0..4 {
            append(&mut log, batch(3, 10, -1, -1, -1)).unwrap();
        }
        log.register_producer(7, 0);
        let first = append(&mut log, txn(3, 7, 0, 0)).unwrap().base_offset;
        for _ in 0..8 {
            append(&mut log, batch(3, 10, -1, -1, -1)).unwrap();
        }
        let later = now_ms() + 10_000;
        live_and_reopened(&mut log, |log| {
            assert!(log.enforce_retention(later).unwrap() > 0);
            assert!(log.log_start_offset() > 0 && log.log_start_offset() <= first);
            assert_eq!(log.last_stable_offset(), first);
            assert_eq!(log.enforce_retention(later).unwrap(), 0);
        });
        log.write_marker(7, 0, false).unwrap();
        // A snapshot that still lists the abort, then retention takes its marker.
        log.roll().unwrap();
        assert!(log.enforce_retention(later).unwrap() > 0);
        assert_eq!(log.log_start_offset(), log.log_end_offset());
        live_and_reopened(&mut log, |log| {
            assert!(!log.producers.has_aborted_from(0));
        });
    }

    #[test]
    fn an_aborted_transaction_outlives_the_start_of_its_data() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(
            dir.path(),
            LogConfig {
                retention_ms: -1,
                ..config()
            },
        )
        .unwrap();
        log.register_producer(7, 0);
        for seq in 0..12 {
            append(&mut log, txn(1, 7, 0, seq)).unwrap();
        }
        log.write_marker(7, 0, false).unwrap();
        log.config.retention_bytes = log.segments.last().unwrap().size as i64 + 100;
        assert!(log.enforce_retention(now_ms()).unwrap() > 0);
        let start = log.log_start_offset();
        assert!(start > 0 && start < 12);
        assert_eq!(read_committed(&log, start, 1 << 20).1, vec![(7, 0)]);
        drop(log);
        let log = PartitionLog::open(dir.path(), config()).unwrap();
        assert_eq!(read_committed(&log, start, 1 << 20).1, vec![(7, 0)]);
        drop(log);
        // Without a snapshot the transaction is known from what is left of it.
        for entry in fs::read_dir(dir.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "producers") {
                fs::remove_file(path).unwrap();
            }
        }
        let log = PartitionLog::open(dir.path(), config()).unwrap();
        assert_eq!(read_committed(&log, start, 1 << 20).1, vec![(7, start)]);
    }

    #[test]
    fn a_registered_producer_is_not_expired() {
        let dir = tempfile::tempdir().unwrap();
        let settings = LogConfig {
            producer_expiration_ms: -1,
            ..LogConfig::default()
        };
        let mut log = PartitionLog::open(dir.path(), settings).unwrap();
        // Producers with earlier writes; 7 is then registered and 8 is not.
        for producer in [7, 8] {
            log.register_producer(producer, 0);
            append(&mut log, txn(1, producer, 0, 0)).unwrap();
            log.write_marker(producer, 0, true).unwrap();
        }
        log.register_producer(7, 0);
        // 9 has an open transaction.
        log.register_producer(9, 0);
        append(&mut log, txn(1, 9, 0, 0)).unwrap();
        log.roll().unwrap();
        assert_eq!(log.producer_epoch(7), Some(0));
        assert_eq!(log.producer_epoch(8), None);
        assert_eq!(log.producer_epoch(9), Some(0));
        assert!(matches!(
            append(&mut log, txn(1, 7, 0, 5)),
            Err(AppendError::OutOfOrderSequence)
        ));
        drop(log);
        let log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        assert_eq!(log.last_stable_offset(), 4);
    }

    // Gaps. Compaction will leave them; here they are made by taking whole batches
    // out of segment files.

    /// Write segments of three batches of three records, each batch stamped with its
    /// offset times 100, then keep only the batches `keep` names. Returns those offsets.
    /// `segments` counts the sealed ones; the segment being written gets three batches too.
    fn gapped(dir: &Path, segments: i64, keep: &[i64]) -> Vec<i64> {
        let mut log = PartitionLog::open(dir, LogConfig::default()).unwrap();
        for i in 0..=segments {
            if i > 0 {
                log.roll().unwrap();
            }
            for _ in 0..3 {
                let at = log.log_end_offset();
                append(&mut log, batch(3, at * 100, -1, -1, -1)).unwrap();
            }
        }
        drop(log);
        cut(dir, keep);
        keep.to_vec()
    }

    /// Take every batch `keep` does not name out of the segment files, and remove the
    /// indexes, which no longer match.
    fn cut(dir: &Path, keep: &[i64]) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            match path.extension().and_then(|e| e.to_str()) {
                Some("log") => {
                    let data = fs::read(&path).unwrap();
                    let mut left = Vec::new();
                    let mut at = 0;
                    while at < data.len() {
                        let h = batch::parse_header(&data[at..]).unwrap();
                        if keep.contains(&h.base_offset) {
                            left.extend_from_slice(&data[at..at + h.size]);
                        }
                        at += h.size;
                    }
                    fs::write(&path, left).unwrap();
                }
                Some("index") => fs::remove_file(path).unwrap(),
                _ => {}
            }
        }
    }

    /// Run `check` on a log whose indexes are built from the segments, and again on
    /// one that loads those indexes.
    fn built_and_loaded(dir: &Path, check: impl Fn(&PartitionLog)) {
        for _ in 0..2 {
            check(&PartitionLog::open(dir, LogConfig::default()).unwrap());
        }
    }

    /// Gaps at the end of segment 0, the start of 9 and the middle of 18; segments 27
    /// and 36 are empty. 45 and on are the segment being written.
    const KEPT: [i64; 9] = [0, 3, 12, 15, 18, 24, 45, 48, 51];

    #[test]
    fn a_read_goes_across_every_gap_to_the_end() {
        let dir = tempfile::tempdir().unwrap();
        let kept = gapped(dir.path(), 5, &KEPT);
        built_and_loaded(dir.path(), |log| {
            assert_eq!(log.log_start_offset(), 0);
            assert_eq!(log.log_end_offset(), 54);
            for from in 0..=54 {
                let got: Vec<i64> = read_all(log, from).iter().map(|h| h.base_offset).collect();
                let left: Vec<i64> = kept.iter().copied().filter(|base| base + 2 >= from).collect();
                assert_eq!(got, left, "from {from}");
            }
        });
    }

    #[test]
    fn a_time_lookup_goes_across_every_gap() {
        let dir = tempfile::tempdir().unwrap();
        let kept = gapped(dir.path(), 5, &KEPT);
        built_and_loaded(dir.path(), |log| {
            let plan = log.timestamp_plan();
            for at in 0..=54 {
                let first = kept.iter().find(|&&base| base >= at).map(|&base| (base, base * 100));
                assert_eq!(plan.find(at * 100).unwrap(), first, "at {at}");
            }
        });
    }

    #[test]
    fn a_log_whose_first_segments_are_empty_is_read_from_its_start() {
        let dir = tempfile::tempdir().unwrap();
        gapped(dir.path(), 3, &[21, 27]);
        built_and_loaded(dir.path(), |log| {
            assert_eq!(log.log_start_offset(), 0);
            let got: Vec<i64> = read_all(log, 0).iter().map(|h| h.base_offset).collect();
            assert_eq!(got, [21, 27]);
            assert_eq!(log.timestamp_plan().find(0).unwrap(), Some((21, 2_100)));
        });
    }

    #[test]
    fn a_log_that_ends_in_a_gap_keeps_its_end() {
        let dir = tempfile::tempdir().unwrap();
        // The last sealed segment has lost its last batches; the one being written is empty.
        gapped(dir.path(), 1, &[0, 3, 6, 9]);
        fs::write(segment_path(dir.path(), 18), b"").unwrap();
        cut(dir.path(), &[0, 3, 6, 9]);
        built_and_loaded(dir.path(), |log| {
            assert_eq!(log.log_end_offset(), 18);
            assert_eq!(read_all(log, 9).len(), 1);
            // Nothing is left to give until the next write.
            assert!(read_all(log, 12).is_empty());
            assert!(read_all(log, 18).is_empty());
        });
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        assert_eq!(append(&mut log, batch(1, 0, -1, -1, -1)).unwrap().base_offset, 18);
        assert_eq!(read_all(&log, 12)[0].base_offset, 18);
    }

    #[test]
    fn a_committed_reader_in_a_gap_is_told_of_the_aborted_transaction_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        append(&mut log, batch(1, 0, -1, -1, -1)).unwrap(); // 0
        append(&mut log, batch(1, 0, -1, -1, -1)).unwrap(); // 1
        log.roll().unwrap();
        log.register_producer(7, 0);
        append(&mut log, txn(1, 7, 0, 0)).unwrap(); // 2
        log.write_marker(7, 0, false).unwrap(); // 3
        log.roll().unwrap();
        drop(log);
        cut(dir.path(), &[0, 2, 3]);
        let log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        assert_eq!(read_committed(&log, 1, 1 << 20), (vec![2, 3], vec![(7, 2)]));
    }

    /// Open a log of two sealed segments, at 0 and 9, after `damage` has changed the
    /// first one's batches, and return why it was refused.
    fn refused(damage: impl Fn(&mut Vec<Vec<u8>>)) -> String {
        let dir = tempfile::tempdir().unwrap();
        gapped(dir.path(), 2, &(0..9).map(|i| i * 3).collect::<Vec<_>>());
        let path = segment_path(dir.path(), 0);
        let data = fs::read(&path).unwrap();
        let mut batches: Vec<Vec<u8>> = data.chunks(data.len() / 3).map(<[u8]>::to_vec).collect();
        damage(&mut batches);
        fs::write(&path, batches.concat()).unwrap();
        match PartitionLog::open(dir.path(), LogConfig::default()) {
            Ok(_) => panic!("a damaged segment was accepted"),
            Err(e) => format!("{e:#}"),
        }
    }

    #[test]
    fn a_damaged_sealed_segment_is_still_refused() {
        // Offsets that do not rise: a batch twice, and one that starts inside the last.
        assert!(refused(|b| b[2] = b[1].clone()).contains("offset 3"));
        assert!(refused(|b| batch::assign(&mut b[2], 5, 0)).contains("offset 5"));
        assert!(refused(|b| batch::assign(&mut b[0], -1, 0)).contains("offset -1"));
        // Offsets the next segment holds: starting there, and reaching into it.
        assert!(refused(|b| batch::assign(&mut b[2], 9, 0)).contains("offset 9"));
        assert!(refused(|b| batch::assign(&mut b[2], 7, 0)).contains("offset 7"));
        assert!(refused(|b| batch::assign(&mut b[2], i64::MAX, 0)).contains("offset"));
        assert!(refused(|b| *b[1].last_mut().unwrap() ^= 0xff).contains("CRC mismatch"));
        assert!(refused(|b| b[2].truncate(70)).contains("truncated batch"));
        assert!(refused(|b| b[2].truncate(20)).contains("truncated header"));
    }

    #[test]
    fn a_damaged_offset_is_refused_when_the_index_is_kept() {
        // The checksum does not cover a batch's first offset, and the start takes
        // where an indexed segment ends from it.
        for offset in [2, 7, i64::MAX] {
            let dir = tempfile::tempdir().unwrap();
            gapped(dir.path(), 1, &[0, 3, 6, 9, 12, 15]);
            drop(PartitionLog::open(dir.path(), LogConfig::default()).unwrap());
            let path = segment_path(dir.path(), 0);
            let mut data = fs::read(&path).unwrap();
            let last = data.len() / 3 * 2;
            batch::assign(&mut data[last..], offset, 0);
            fs::write(&path, data).unwrap();
            assert!(path.with_extension("index").exists());
            let refused = PartitionLog::open(dir.path(), LogConfig::default()).err();
            let refused = format!("{:#}", refused.expect("a damaged segment was accepted"));
            assert!(refused.contains("corrupt sealed segment"), "{offset}: {refused}");
        }
    }

    #[test]
    fn a_gap_in_the_segment_being_written_is_cut_off_as_before() {
        let dir = tempfile::tempdir().unwrap();
        gapped(dir.path(), 0, &[0, 6]);
        let log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        assert_eq!(log.log_end_offset(), 3);
        assert_eq!(read_all(&log, 0).len(), 1);
    }

    #[test]
    fn retention_takes_an_empty_segment_only_with_the_one_after_it() {
        let dir = tempfile::tempdir().unwrap();
        // Segment 0 is empty, 9 holds old records, 18 is empty and 27 holds new ones.
        gapped(dir.path(), 4, &[9, 27, 36]);
        let settings = LogConfig {
            retention_ms: 1_000,
            ..LogConfig::default()
        };
        let mut log = PartitionLog::open(dir.path(), settings).unwrap();
        // Nothing has expired, so the start stays.
        assert_eq!(log.enforce_retention(1_000).unwrap(), 0);
        assert_eq!(log.log_start_offset(), 0);
        // Segment 9 has: it goes with the empty one before it. The one after it stays.
        assert_eq!(log.enforce_retention(2_000).unwrap(), 2);
        assert_eq!(log.log_start_offset(), 18);
        assert_eq!(log.enforce_retention(4_000).unwrap(), 2);
        assert_eq!(log.log_start_offset(), 36);
    }

    #[test]
    fn retention_by_size_does_not_move_past_an_empty_segment_alone() {
        let dir = tempfile::tempdir().unwrap();
        gapped(dir.path(), 2, &[9, 18]);
        let mut log = PartitionLog::open(dir.path(), LogConfig::default()).unwrap();
        log.config.retention_ms = -1;
        // Deleting segment 9 would leave less than the limit, so it and segment 0 stay.
        log.config.retention_bytes = log.size() as i64;
        assert_eq!(log.enforce_retention(now_ms()).unwrap(), 0);
        log.config.retention_bytes = log.segments.last().unwrap().size as i64;
        assert_eq!(log.enforce_retention(now_ms()).unwrap(), 2);
        assert_eq!(log.log_start_offset(), 18);
    }
}
