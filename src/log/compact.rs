//! Compaction keeps the latest record of every key (docs/compaction.md).
//!
//! A pass finds the latest offset of each key, copies what stays of the sealed segments,
//! and puts each copy in place of its originals in eight steps that a start undoes or
//! finishes. The partition's lock is taken for each step, and every file a step creates,
//! renames or removes is handled under it after checking that the topic is still there.
//! Only the copy is written without it.

use super::{PartitionLog, Segment, files, segment_path, write_atomically};
use crate::batch::{self, BatchHeader};
use crate::producer::AbortedTransaction;
use crate::records;
use anyhow::{Context, Result, anyhow};
use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::hash::BuildHasher;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The file that says how far compaction got. A partition that has it may have lost
/// records, so it is written before the first swap.
pub(super) const PROGRESS: &str = "compacted";

/// The map of keys is 128 MB of 24 bytes each.
const SLOTS: usize = 128 * 1024 * 1024 / 24;

/// How a pass ended, when nothing failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pass {
    /// The log is compacted up to `upto`.
    Done { upto: i64 },
    /// There is no sealed segment that may be compacted.
    Nothing,
    /// It was told to stop.
    Stopped,
    /// The topic was deleted.
    Deleted,
    /// Retention removed a segment that was being copied.
    Overtaken,
    /// The log takes no writes after an I/O error.
    Unwritable,
}

/// What a partition remembers between passes.
#[derive(Default)]
pub(super) struct Cleaner {
    /// Held for a pass, so that there is one at a time.
    pass: Arc<Mutex<()>>,
    /// A swap that is not finished. Nothing else is compacted before it is.
    swap: Option<Swap>,
    /// Why a batch could not be compacted. Nothing is until the next start.
    unreadable: Option<String>,
}

impl Cleaner {
    /// The first offset that retention must leave alone, because a swap names files
    /// from there on.
    pub(super) fn keeps_from(&self) -> Option<i64> {
        self.swap.as_ref().filter(|s| s.stage != Stage::Copying).map(|s| s.base)
    }
}

struct Swap {
    /// The first original, whose name the copy takes.
    base: i64,
    /// The other originals.
    others: Vec<i64>,
    stage: Stage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// There is no list, so only the copy is to be removed.
    Copying,
    /// There may be a list. The originals are in use.
    Listed,
    /// The copy is in use, and the swap can only go forward.
    Renamed,
}

/// Why a pass ended early without a failure.
#[derive(Debug)]
struct Ended(Pass);

/// A batch that cannot be compacted.
#[derive(Debug)]
struct Unreadable(String);

impl std::fmt::Display for Ended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the pass ended: {:?}", self.0)
    }
}

impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Ended {}
impl std::error::Error for Unreadable {}

/// Log a step. In a crash test the process may be killed here.
fn reached(step: &str, dir: &Path, base: i64) {
    tracing::debug!(log = ?dir.file_name(), segment = base, "compaction: {step}");
    #[cfg(test)]
    crate::kill_test::reached(step);
}

/// The log under its lock, unless its topic was deleted.
fn open(log: &Mutex<PartitionLog>) -> Result<MutexGuard<'_, PartitionLog>> {
    #[cfg(test)]
    files::fault::tell(files::fault::Event::Lock);
    let log = log.lock().unwrap();
    if log.closed {
        return Err(Ended(Pass::Deleted).into());
    }
    Ok(log)
}

/// Whether a pass is due for a partition, and if so the share of what may be compacted
/// that no pass has compacted yet. It reads no more than the first batch header of a
/// segment under the lock.
///
/// Only what may be compacted counts, or a partition would be due again and again with
/// nothing to do. A partition with a swap to finish is due whatever the share: until it
/// is finished retention leaves those segments alone.
pub fn due(log: &Mutex<PartitionLog>, now: i64) -> Result<Option<f64>> {
    // The progress is read before the lock. Only passes store it, and the caller is the
    // one that runs them.
    let dir = log.lock().unwrap().dir.clone();
    let stored = read_progress(&dir)?;
    let log = log.lock().unwrap();
    if log.closed || log.failed.is_some() || log.cleaner.unreadable.is_some() {
        return Ok(None);
    }
    let cleaned_to = stored.unwrap_or(0).max(log.log_start_offset());
    let max_lag = log.config.max_compaction_lag_ms;
    let (mut clean, mut dirty, mut lagged) = (0, 0, false);
    for segment in &log.segments[..log.cleanable(now)] {
        if segment.end_offset <= cleaned_to {
            clean += segment.size;
            continue;
        }
        dirty += segment.size;
        if !lagged && max_lag < i64::MAX && segment.size > 0 {
            let first = match segment.first_timestamp {
                Some(time) => time,
                None => header_at(&segment.file, segment.size, 0)?.max_timestamp,
            };
            // As in Kafka, a segment whose first record has no time is never overdue.
            lagged = first > 0 && now.saturating_sub(first) > max_lag;
        }
    }
    let share = if dirty == 0 {
        0.0
    } else {
        dirty as f64 / (clean + dirty) as f64
    };
    let enough = dirty > 0 && (share > log.config.min_cleanable_dirty_ratio || lagged);
    Ok((enough || log.cleaner.swap.is_some()).then_some(share))
}

/// Compact what may be compacted of a partition. A `now` past a delete's time lets it
/// go, and `stop` ends the pass between two batches.
pub fn compact(log: &Mutex<PartitionLog>, now: i64, stop: &AtomicBool) -> Result<Pass> {
    run(log, now, stop, SLOTS)
}

fn run(log: &Mutex<PartitionLog>, now: i64, stop: &AtomicBool, slots: usize) -> Result<Pass> {
    let one = log.lock().unwrap().cleaner.pass.clone();
    let _one = one.lock().unwrap_or_else(PoisonError::into_inner);
    let e = match pass(log, now, stop, slots) {
        Ok(how) => return Ok(how),
        Err(e) => e,
    };
    // Nothing is logged here. The caller tries again at every round, and logs a
    // failure once.
    if let Some(&Ended(how)) = e.downcast_ref::<Ended>() {
        // Nothing has been swapped, or the topic is gone.
        abandon(log).context("undoing the swap failed, and is tried again")?;
        return Ok(how);
    }
    if e.is::<Unreadable>() {
        log.lock().unwrap().cleaner.unreadable = Some(format!("{e:#}"));
    }
    match abandon(log) {
        Ok(()) => Err(e),
        Err(again) => Err(e.context(format!("undoing the swap failed too, and is tried again: {again:#}"))),
    }
}

/// Undo a swap that has not got as far as the rename. From then on it waits for the
/// next pass, which goes forward.
fn abandon(log: &Mutex<PartitionLog>) -> Result<()> {
    let mut log = log.lock().unwrap();
    if log.closed {
        log.cleaner.swap = None;
    }
    match log.cleaner.swap.as_ref().map(|s| s.stage) {
        Some(Stage::Copying | Stage::Listed) => undo(&mut log),
        Some(Stage::Renamed) | None => Ok(()),
    }
}

/// One sealed segment as a pass found it.
struct Source {
    base: i64,
    end_offset: i64,
    file: Arc<File>,
    size: u64,
}

struct Plan {
    dir: PathBuf,
    /// The segments that may be compacted.
    sources: Vec<Source>,
    /// Where the first segment that may not be compacted starts.
    boundary: i64,
    /// The aborted transactions that may have records in `sources`.
    aborted: Aborted,
    /// How far earlier passes got.
    cleaned_to: i64,
    segment_bytes: u64,
    delete_retention_ms: i64,
}

/// Where each producer's aborted transactions lie: their first offset and that of
/// their marker, in the order of the markers.
#[derive(Default)]
struct Aborted(HashMap<i64, Vec<(i64, i64)>>);

impl Aborted {
    fn new(transactions: &[AbortedTransaction]) -> Aborted {
        let mut by_producer: HashMap<i64, Vec<(i64, i64)>> = HashMap::new();
        for a in transactions {
            let found = by_producer.entry(a.producer_id).or_default();
            found.push((a.first_offset, a.marker_offset()));
        }
        Aborted(by_producer)
    }

    /// Whether the batch is of an aborted transaction. A producer has one transaction
    /// open in a partition at a time, so every transactional batch it wrote from the
    /// first offset of one up to its marker belongs to it.
    fn holds(&self, batch: &BatchHeader) -> bool {
        let Some(found) = self.0.get(&batch.producer_id).filter(|_| batch.is_transactional()) else {
            return false;
        };
        let next = found.partition_point(|&(_, marker)| marker < batch.base_offset);
        found.get(next).is_some_and(|&(first, _)| first <= batch.base_offset)
    }
}

fn plan(log: &Mutex<PartitionLog>, now: i64) -> Result<Plan> {
    let mut log = open(log)?;
    if log.failed.is_some() {
        return Err(Ended(Pass::Unwritable).into());
    }
    if let Some(why) = &log.cleaner.unreadable {
        return Err(Unreadable(why.clone()).into());
    }
    let stored = read_progress(&log.dir)?;
    let cleaned_to = stored.unwrap_or(0).max(log.log_start_offset());
    // Nothing of these is left. A start drops them too, and so does the end of a pass,
    // unless the sync after storing the progress failed. No marker may go while its
    // transaction is listed.
    log.producers.forget_aborted_before(cleaned_to);
    let sealed = log.cleanable(now);
    let boundary = log.segments[sealed].base_offset;
    let aborted = log.producers.aborted(log.log_start_offset(), boundary.max(cleaned_to));
    let mut plan = Plan {
        dir: log.dir.clone(),
        sources: log.segments[..sealed]
            .iter()
            .map(|s| Source {
                base: s.base_offset,
                end_offset: s.end_offset,
                file: s.file.clone(),
                size: s.size,
            })
            .collect(),
        boundary,
        aborted: Aborted::default(),
        cleaned_to,
        segment_bytes: log.config.segment_bytes,
        delete_retention_ms: log.config.delete_retention_ms,
    };
    // Only the copy of the list is made under the lock.
    drop(log);
    plan.aborted = Aborted::new(&aborted);
    Ok(plan)
}

pub(super) fn read_progress(dir: &Path) -> Result<Option<i64>> {
    let path = dir.join(PROGRESS);
    let Some(data) = files::read(&path)? else {
        return Ok(None);
    };
    let offset = String::from_utf8(data).ok().and_then(|s| s.parse().ok());
    offset.with_context(|| format!("corrupt {}", path.display())).map(Some)
}

fn store_progress(log: &PartitionLog, offset: i64) -> Result<()> {
    write_atomically(&log.dir.join(PROGRESS), offset.to_string().as_bytes())
}

/// A pass that is cut short ends with an [`Ended`].
fn pass(log: &Mutex<PartitionLog>, now: i64, stop: &AtomicBool, slots: usize) -> Result<Pass> {
    // First what an earlier pass left unfinished.
    {
        let mut locked = open(log)?;
        match locked.cleaner.swap.as_ref().map(|s| s.stage) {
            Some(Stage::Copying | Stage::Listed) => undo(&mut locked)?,
            Some(Stage::Renamed) => {
                drop(locked);
                finish(log)?;
            }
            None => {}
        }
    }
    let mut plan = plan(log, now)?;
    if plan.sources.is_empty() {
        return Ok(Pass::Nothing);
    }
    let (latest, upto) = map(&plan, stop, slots)?;
    let keep = Keep {
        latest,
        upto,
        now,
        horizon: now.saturating_add(plan.delete_retention_ms),
        aborted: std::mem::take(&mut plan.aborted),
        cleaned_to: plan.cleaned_to,
        stop,
    };
    // The producers that have a record in the copies since their last marker.
    let mut writing = HashSet::new();

    // Each group gives up its files once it is swapped, so that their room is freed and
    // the pass needs room for one copy only.
    let mut sources = std::mem::take(&mut plan.sources);
    sources.truncate(sources.partition_point(|s| s.base < upto));
    while !sources.is_empty() {
        check_stop(stop)?;
        let (copy, taken) = write_copy(log, &plan, &keep, &mut writing, &sources)?;
        let originals: Vec<Source> = sources.drain(..taken).collect();
        swap(log, &plan, &originals, copy)?;
    }
    let mut locked = open(log)?;
    store_progress(&locked, upto)?;
    reached("CompactStored", &plan.dir, upto);
    // Their markers are passed, so none of their records is left.
    locked.producers.forget_aborted_before(upto);
    Ok(Pass::Done { upto })
}

fn check_stop(stop: &AtomicBool) -> Result<()> {
    if stop.load(Ordering::SeqCst) {
        return Err(Ended(Pass::Stopped).into());
    }
    Ok(())
}

fn header_at(file: &File, size: u64, position: u64) -> Result<BatchHeader> {
    let damaged = |why: String| Unreadable(format!("batch at byte {position} of a segment: {why}"));
    if size - position < batch::HEADER_LEN as u64 {
        return Err(damaged("truncated header".into()).into());
    }
    let mut bytes = [0u8; batch::HEADER_LEN];
    files::read_at(file, &mut bytes, position)?;
    let header = batch::parse_header(&bytes).map_err(|e| damaged(format!("{e:#}")))?;
    if header.size as u64 > size - position {
        return Err(damaged("truncated batch".into()).into());
    }
    Ok(header)
}

/// A whole batch whose checksum is right.
fn batch_at(file: &File, size: u64, position: u64) -> Result<(BatchHeader, Vec<u8>)> {
    let header = header_at(file, size, position)?;
    let mut data = vec![0u8; header.size];
    files::read_at(file, &mut data, position)?;
    if !batch::crc_matches(&data) {
        return Err(Unreadable(format!("CRC mismatch in the batch at offset {}", header.base_offset)).into());
    }
    Ok((header, data))
}

/// The latest offset of each key, by a 128-bit hash of the key: a table with no room
/// to grow.
struct Latest {
    /// Two halves of the hash, and the offset plus one. All zeros is a free slot.
    slots: Vec<[u64; 3]>,
    used: usize,
    hashers: [RandomState; 2],
}

impl Latest {
    fn new(slots: usize) -> Latest {
        Latest {
            slots: vec![[0; 3]; slots],
            used: 0,
            hashers: [RandomState::new(), RandomState::new()],
        }
    }

    /// The slot that holds `key`, or the free one where it would go.
    fn slot(&self, key: &[u8]) -> (usize, [u64; 2]) {
        let hash = [self.hashers[0].hash_one(key), self.hashers[1].hash_one(key)];
        let mut at = (hash[0] % self.slots.len() as u64) as usize;
        while self.slots[at][2] != 0 && self.slots[at][..2] != hash {
            at = (at + 1) % self.slots.len();
        }
        (at, hash)
    }

    /// Whether there was room.
    fn insert(&mut self, key: &[u8], offset: i64) -> bool {
        let (at, hash) = self.slot(key);
        if self.slots[at][2] == 0 {
            // A table that is nearly full is slow to search.
            if self.used >= self.slots.len() * 9 / 10 {
                return false;
            }
            self.used += 1;
        }
        self.slots[at] = [hash[0], hash[1], offset as u64 + 1];
        true
    }

    fn get(&self, key: &[u8]) -> Option<i64> {
        let (at, _) = self.slot(key);
        self.slots[at][2].checked_sub(1).map(|offset| offset as i64)
    }
}

/// Read what no pass has compacted yet. Markers and the records of aborted
/// transactions are the latest of no key. Returns the latest offsets, and where the pass
/// ends: at the last whole batch whose keys fitted.
fn map(plan: &Plan, stop: &AtomicBool, slots: usize) -> Result<(Latest, i64)> {
    let mut latest = Latest::new(slots);
    let mut mapped = None;
    for source in plan.sources.iter().filter(|s| s.end_offset > plan.cleaned_to) {
        let mut position = 0;
        while position < source.size {
            check_stop(stop)?;
            let header = header_at(&source.file, source.size, position)?;
            if header.last_offset() >= plan.cleaned_to {
                let (_, data) = batch_at(&source.file, source.size, position)?;
                if header.is_control() || plan.aborted.holds(&header) {
                    mapped = Some(header.last_offset() + 1);
                    position += header.size as u64;
                    continue;
                }
                let unreadable = |e| Unreadable(format!("batch at offset {}: {e:#}", header.base_offset));
                let unpacked = records::unpack(&data).map_err(unreadable)?;
                for record in records::split(&unpacked, header.base_offset, header.record_count).map_err(unreadable)? {
                    let Some(key) = record.key else { continue };
                    if !latest.insert(key, record.offset) {
                        // What this batch has added stays: a key it holds twice is
                        // kept here, so its older records may go.
                        let upto = mapped.ok_or_else(|| {
                            Unreadable(format!(
                                "the batch at offset {} has more keys than the map holds",
                                header.base_offset
                            ))
                        })?;
                        return Ok((latest, upto));
                    }
                }
                mapped = Some(header.last_offset() + 1);
            }
            position += header.size as u64;
        }
    }
    Ok((latest, plan.boundary.max(plan.cleaned_to)))
}

/// What a pass keeps.
struct Keep<'a> {
    latest: Latest,
    /// Batches from this offset on are copied as they are.
    upto: i64,
    now: i64,
    /// The time to go that a delete or a marker gets.
    horizon: i64,
    aborted: Aborted,
    /// How far earlier passes got.
    cleaned_to: i64,
    stop: &'a AtomicBool,
}

impl Keep<'_> {
    /// The batch as it goes into a copy, or `None` when nothing of it stays. `writing`
    /// is kept up to date, and decides on commit markers.
    fn batch(&self, header: &BatchHeader, data: Vec<u8>, writing: &mut HashSet<i64>) -> Result<Option<Vec<u8>>> {
        if header.base_offset >= self.upto {
            return Ok(Some(data));
        }
        let unreadable = |e| Unreadable(format!("batch at offset {}: {e:#}", header.base_offset));
        let expired = header.delete_horizon().is_some_and(|time| time < self.now);
        if header.is_control() {
            let commit = batch::marker_commits(&data).map_err(unreadable)?;
            let has_records = writing.remove(&header.producer_id);
            if commit && has_records {
                // Without it, its transaction would be taken for open.
                return Ok(Some(data));
            }
            // An abort marker also ends what a reader drops, so it stays as long as the
            // transaction may be listed.
            if expired && (commit || header.base_offset < self.cleaned_to) {
                return Ok(None);
            }
            return Ok(batch::rewrite(&data, Some(self.horizon), |_| true).map_err(unreadable)?);
        }
        if self.aborted.holds(header) {
            return Ok(None);
        }
        let kept = batch::rewrite(&data, Some(self.horizon), |record| {
            // A record without a key is never dropped.
            record.key.is_none_or(|key| {
                self.latest.get(key).is_none_or(|latest| latest <= record.offset) && (record.has_value || !expired)
            })
        })
        .map_err(unreadable)?;
        if kept.is_some() && header.is_transactional() {
            writing.insert(header.producer_id);
        }
        Ok(kept)
    }

    /// Append what stays of `source` to `copy`. `false` when the next batch would take
    /// the copy past `limit`.
    fn copy(&self, source: &Source, copy: &mut Segment, limit: u64, writing: &mut HashSet<i64>) -> Result<bool> {
        let mut position = 0;
        while position < source.size {
            check_stop(self.stop)?;
            let (header, data) = batch_at(&source.file, source.size, position)?;
            if let Some(data) = self.batch(&header, data, writing)? {
                if copy.size + data.len() as u64 > limit {
                    return Ok(false);
                }
                files::write_at(&copy.file, &data, copy.size)?;
                copy.record(&batch::parse_header(&data)?, copy.size);
                copy.size += data.len() as u64;
            }
            position += header.size as u64;
        }
        Ok(true)
    }
}

fn copy_path(dir: &Path, base: i64) -> PathBuf {
    segment_path(dir, base).with_extension("cleaned")
}

fn list_path(dir: &Path, base: i64) -> PathBuf {
    segment_path(dir, base).with_extension("replaces")
}

/// Step 1: write and sync the copy of the first of `sources`, and of as many after it
/// as fit in one segment with it. Returns the copy and how many it took.
fn write_copy(
    log: &Mutex<PartitionLog>,
    plan: &Plan,
    keep: &Keep,
    writing: &mut HashSet<i64>,
    sources: &[Source],
) -> Result<(Segment, usize)> {
    let base = sources[0].base;
    let file = {
        let mut log = open(log)?;
        log.cleaner.swap = Some(Swap {
            base,
            others: Vec::new(),
            stage: Stage::Copying,
        });
        files::create(&copy_path(&plan.dir, base))?
    };
    let mut copy = Segment {
        base_offset: base,
        path: segment_path(&plan.dir, base),
        file: Arc::new(file),
        size: 0,
        end_offset: base,
        index: Vec::new(),
        bytes_since_index: 0,
        max_timestamp: -1,
        created_ms: super::now_ms(),
        first_timestamp: None,
    };
    // One segment is copied whole, however large its copy.
    keep.copy(&sources[0], &mut copy, u64::MAX, writing)?;
    let mut taken = 1;
    while let Some(next) = sources.get(taken) {
        let before = (
            copy.size,
            copy.end_offset,
            copy.index.len(),
            copy.bytes_since_index,
            copy.max_timestamp,
        );
        let writing_before = writing.clone();
        if !keep.copy(next, &mut copy, plan.segment_bytes, writing)? {
            // It is read again for the next copy.
            *writing = writing_before;
            let entries;
            (
                copy.size,
                copy.end_offset,
                entries,
                copy.bytes_since_index,
                copy.max_timestamp,
            ) = before;
            copy.index.truncate(entries);
            files::set_len(&copy.file, copy.size)?;
            break;
        }
        taken += 1;
    }
    files::sync(&copy.file)?;
    let _open = open(log)?;
    files::sync_dir(&plan.dir)?;
    reached("CompactCopied", &plan.dir, base);
    Ok((copy, taken))
}

/// Steps 2 to 7: put `copy` in place of `originals`.
fn swap(log: &Mutex<PartitionLog>, plan: &Plan, originals: &[Source], copy: Segment) -> Result<()> {
    let base = copy.base_offset;
    {
        let log = open(log)?;
        // From the first swap on, the partition counts as compacted.
        if read_progress(&plan.dir)?.is_none() {
            store_progress(&log, plan.cleaned_to)?;
        }
    }
    {
        let mut log = open(log)?;
        let at = log.segments.partition_point(|s| s.base_offset < base);
        let there = log
            .segments
            .get(at..at + originals.len())
            .is_some_and(|found| found.iter().zip(originals).all(|(s, o)| Arc::ptr_eq(&s.file, &o.file)));
        if !there {
            return Err(Ended(Pass::Overtaken).into());
        }
        let others: Vec<i64> = originals[1..].iter().map(|o| o.base).collect();
        let list = serde_json::to_vec(&others)?;
        log.cleaner.swap = Some(Swap {
            base,
            others,
            stage: Stage::Listed,
        });
        write_atomically(&list_path(&plan.dir, base), &list)?;
        reached("CompactListed", &plan.dir, base);
    }
    let replaced: Vec<Segment> = {
        let mut log = open(log)?;
        files::remove(&copy.index_path())?;
        files::sync_dir(&plan.dir)?;
        reached("CompactIndexRemoved", &plan.dir, base);
        files::rename(&copy_path(&plan.dir, base), &copy.path)?;
        let at = log.segments.partition_point(|s| s.base_offset < base);
        let replaced = log.segments.splice(at..at + originals.len(), [copy]).collect();
        let swap = log.cleaner.swap.as_mut().context("no swap")?;
        swap.stage = Stage::Renamed;
        files::sync_dir(&plan.dir)?;
        reached("CompactRenamed", &plan.dir, base);
        replaced
    };
    // Closing the old files, which frees their blocks, is not done under the lock.
    drop(replaced);
    finish(log)
}

/// Steps 5 to 7, once the copy is in use. Each may be done again.
fn finish(log: &Mutex<PartitionLog>) -> Result<()> {
    let (dir, base, others) = {
        let log = open(log)?;
        let swap = log.cleaner.swap.as_ref().ok_or_else(|| anyhow!("no swap"))?;
        (log.dir.clone(), swap.base, swap.others.clone())
    };
    {
        let _open = open(log)?;
        // The rename must be durable before anything it replaced goes.
        files::sync_dir(&dir)?;
        remove_originals(&dir, &others)?;
        reached("CompactOriginalsRemoved", &dir, base);
    }
    {
        let _open = open(log)?;
        files::remove(&list_path(&dir, base))?;
        files::sync_dir(&dir)?;
        reached("CompactListRemoved", &dir, base);
    }
    let mut log = open(log)?;
    write_index_of(&log, base)?;
    log.cleaner.swap = None;
    reached("CompactIndexWritten", &dir, base);
    Ok(())
}

fn remove_originals(dir: &Path, bases: &[i64]) -> Result<()> {
    for &base in bases {
        let path = segment_path(dir, base);
        files::remove(&path)?;
        files::remove(&path.with_extension("index"))?;
    }
    files::sync_dir(dir)?;
    Ok(())
}

/// Write the index of the sealed segment at `base`, if retention has left it.
fn write_index_of(log: &PartitionLog, base: i64) -> Result<()> {
    match log.segments.iter().find(|s| s.base_offset == base) {
        Some(segment) => segment.write_index(),
        None => Ok(()),
    }
}

/// Undo a swap that has not got as far as the rename, as a start does. The list goes
/// first: a copy without a list is removed, but a list without a copy means that the
/// rename happened.
fn undo(log: &mut PartitionLog) -> Result<()> {
    let Some(swap) = &log.cleaner.swap else {
        return Ok(());
    };
    let (base, listed) = (swap.base, swap.stage == Stage::Listed);
    if listed {
        files::remove(&list_path(&log.dir, base))?;
        files::sync_dir(&log.dir)?;
    }
    files::remove(&copy_path(&log.dir, base))?;
    files::sync_dir(&log.dir)?;
    // The swap is undone now. An index that cannot be written, as on a full disk, must
    // not hold retention back: a start builds it again.
    log.cleaner.swap = None;
    if listed {
        write_index_of(log, base)?;
    }
    reached("CompactUndone", &log.dir, base);
    Ok(())
}

/// Undo or finish the swap that a crash left, before any segment is opened.
pub(super) fn recover(dir: &Path) -> Result<()> {
    let names = files::names(dir)?;
    let base_of = |name: &str, extension: &str| name.strip_suffix(extension)?.parse::<i64>().ok();
    // The crash may have left the rename of a copy, or the removal of a list, not yet
    // on disk. Nothing is removed on the strength of it before it is.
    if names
        .iter()
        .any(|n| base_of(n, ".replaces").is_some() || base_of(n, ".cleaned").is_some())
    {
        files::sync_dir(dir)?;
    }
    for base in names.iter().filter_map(|n| base_of(n, ".replaces")) {
        let list = list_path(dir, base);
        // Without the copy, the rename happened.
        if !names.iter().any(|n| base_of(n, ".cleaned") == Some(base)) {
            let data = files::read(&list)?.context("the list is gone")?;
            let others: Vec<i64> =
                serde_json::from_slice(&data).with_context(|| format!("corrupt {}", list.display()))?;
            remove_originals(dir, &others)?;
            reached("RecoverOriginalsRemoved", dir, base);
        }
        files::remove(&list)?;
        files::sync_dir(dir)?;
        reached("RecoverListRemoved", dir, base);
    }
    for base in names.iter().filter_map(|n| base_of(n, ".cleaned")) {
        files::remove(&copy_path(dir, base))?;
        files::sync_dir(dir)?;
        reached("RecoverCopyRemoved", dir, base);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
