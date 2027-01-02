use super::*;
use crate::compact_kill_test::{Entry, batch_of, check, entries_of, shown, split};
use crate::log::files::fault::{self, Event};
use crate::log::{AppendError, Appended, LogConfig, ReadResult};
use crate::topics::TopicRegistry;
use crate::wire::Pid;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;

/// The time of the first pass of most tests, and one after every delete's time.
const FIRST: i64 = 10_000;
const LATER: i64 = 20_000;

fn config() -> LogConfig {
    LogConfig {
        segment_bytes: 400,
        delete_retention_ms: 1_000,
        retention_ms: -1,
        ..LogConfig::default()
    }
}

/// A record to write: a key, empty for none, and a value, `None` for a delete.
type Written<'a> = (&'a str, Option<&'a str>);

/// A log and a plain copy of everything written to it.
struct Model {
    dir: tempfile::TempDir,
    log: Arc<Mutex<PartitionLog>>,
    written: Vec<Entry>,
    /// The offset after the last batch written, marker or not.
    end_written: i64,
    /// The offsets of the records of aborted transactions.
    aborted: HashSet<i64>,
    /// The offsets of each producer's open transaction.
    open: HashMap<i64, Vec<i64>>,
    /// Each transactional producer's epoch and next sequence number.
    producers: HashMap<i64, (i16, i32)>,
}

impl Model {
    fn new() -> Model {
        let dir = tempfile::tempdir().unwrap();
        let log = PartitionLog::open(dir.path(), config()).unwrap();
        Model {
            dir,
            log: Arc::new(Mutex::new(log)),
            written: Vec::new(),
            end_written: 0,
            aborted: HashSet::new(),
            open: HashMap::new(),
            producers: HashMap::new(),
        }
    }

    /// The same log in a directory of its own.
    fn copy(&self) -> Model {
        let dir = copy_of(self.dir.path());
        let log = PartitionLog::open(dir.path(), config()).unwrap();
        Model {
            dir,
            log: Arc::new(Mutex::new(log)),
            written: self.written.clone(),
            end_written: self.end_written,
            aborted: self.aborted.clone(),
            open: self.open.clone(),
            producers: self.producers.clone(),
        }
    }

    fn reopen(&mut self) {
        // Nothing of the old one is used again.
        self.log = Arc::new(Mutex::new(PartitionLog::open(self.dir.path(), config()).unwrap()));
    }

    fn lock(&self) -> MutexGuard<'_, PartitionLog> {
        self.log.lock().unwrap()
    }

    fn append(&mut self, records: &[Written]) -> i64 {
        self.append_as(records, None, 0).unwrap().base_offset
    }

    fn append_as(
        &mut self,
        records: &[Written],
        producer: Option<(Pid, i32)>,
        codec: i16,
    ) -> Result<Appended, AppendError> {
        let end = self.lock().log_end_offset();
        let entries = entries_at(end, records);
        let data = batch_of(&entries, producer, codec);
        let batches = batch::split_and_validate(&data).unwrap();
        let appended = self.lock().append(&data, &batches)?;
        if appended.base_offset == end {
            self.end_written = end + entries.len() as i64;
            self.written.extend(entries);
        }
        Ok(appended)
    }

    /// Write a batch in `producer`'s transaction, which it opens if none is.
    fn send(&mut self, producer: i64, records: &[Written]) -> i64 {
        let (epoch, sequence) = *self.producers.entry(producer).or_default();
        let end = self.end();
        let entries = entries_at(end, records);
        let pid = Pid { id: producer, epoch };
        let data = batch::test_support::transactional(batch_of(&entries, Some((pid, sequence)), 0).to_vec());
        let batches = batch::split_and_validate(&data).unwrap();
        let mut log = self.lock();
        log.register_producer(producer, epoch);
        log.append(&data, &batches).unwrap();
        drop(log);
        self.open
            .entry(producer)
            .or_default()
            .extend(entries.iter().map(|e| e.offset));
        self.producers
            .insert(producer, (epoch, sequence + entries.len() as i32));
        self.end_written = end + entries.len() as i64;
        self.written.extend(entries);
        end
    }

    /// End `producer`'s transaction and return the marker's offset.
    fn end_transaction(&mut self, producer: i64, commit: bool) -> i64 {
        let (epoch, _) = self.producers[&producer];
        let at = self.lock().write_marker(producer, epoch, commit).unwrap();
        let records = self.open.remove(&producer).unwrap_or_default();
        if !commit {
            self.aborted.extend(records);
        }
        self.end_written = at + 1;
        at
    }

    fn commit(&mut self, producer: i64) -> i64 {
        self.end_transaction(producer, true)
    }

    fn abort(&mut self, producer: i64) -> i64 {
        self.end_transaction(producer, false)
    }

    /// A new epoch of `producer`, which starts its sequence again.
    fn next_epoch(&mut self, producer: i64) {
        let epoch = self.producers[&producer].0;
        self.producers.insert(producer, (epoch + 1, 0));
    }

    /// What a committed reader gets from `offset` to the end.
    fn committed(&self, offset: i64) -> Vec<Entry> {
        committed(&self.lock(), offset)
    }

    /// The markers the log holds: offset, whether it commits and whether it has a time.
    fn markers(&self) -> Vec<(i64, bool, bool)> {
        let start = self.lock().log_start_offset();
        let mut found = Vec::new();
        for (header, data) in batches(&self.lock(), start) {
            if header.is_control() {
                let commit = batch::marker_commits(&data).unwrap();
                found.push((header.base_offset, commit, header.delete_horizon().is_some()));
            }
        }
        found
    }

    /// The first offsets of the aborted transactions the log lists.
    fn listed(&self) -> Vec<i64> {
        let log = self.lock();
        let all = log.producers.aborted(0, i64::MAX);
        all.iter().map(|a| a.first_offset).collect()
    }

    /// Values of `key` that a reader gets, committed or not.
    fn values(&self, key: &str, committed: bool) -> Vec<Option<String>> {
        let read = if committed { self.committed(0) } else { self.read(0) };
        read.into_iter()
            .filter(|e| e.key.as_deref() == Some(key))
            .map(|e| e.value)
            .collect()
    }

    fn roll(&self) {
        self.lock().roll().unwrap();
    }

    fn compact(&self, now: i64) -> Result<Pass> {
        compact(&self.log, now, &AtomicBool::new(false))
    }

    fn end(&self) -> i64 {
        self.lock().log_end_offset()
    }

    /// What a reader gets from `offset` to the end.
    fn read(&self, offset: i64) -> Vec<Entry> {
        read(&self.lock(), offset)
    }

    /// The log reads what a compacted log may, from its start to its end.
    fn check(&self) {
        let (start, end, stable) = {
            let log = self.lock();
            (log.log_start_offset(), log.log_end_offset(), log.last_stable_offset())
        };
        let bounds = (start, end);
        let expected = (0, self.end_written);
        let read = self.read(start);
        check(&self.written, &self.aborted, false, &read, bounds, expected).unwrap();
        // A committed reader's log ends at the last stable offset.
        let decided: Vec<Entry> = self.written.iter().filter(|e| e.offset < stable).cloned().collect();
        check(&decided, &self.aborted, true, &self.committed(start), bounds, expected).unwrap();
    }

    /// What a start makes of the files is what the log holds in memory, with the
    /// indexes as they are and with each one built again from its segment.
    fn check_against_a_start(&self) {
        let of = |log: &PartitionLog| -> Vec<_> {
            log.segments
                .iter()
                .map(|s| (s.base_offset, s.size, s.end_offset, s.max_timestamp, s.index.clone()))
                .collect()
        };
        let live = self.lock();
        for keep_indexes in [true, false] {
            let dir = copy_of(self.dir.path());
            if !keep_indexes {
                for entry in std::fs::read_dir(dir.path()).unwrap() {
                    let path = entry.unwrap().path();
                    if path.extension().is_some_and(|e| e == "index") {
                        std::fs::remove_file(path).unwrap();
                    }
                }
            }
            let started = PartitionLog::open(dir.path(), config()).unwrap();
            assert_eq!(of(&live), of(&started), "segments, indexes kept: {keep_indexes}");
            assert_eq!(live.log_end_offset(), started.log_end_offset());
            assert_eq!(live.last_stable_offset(), started.last_stable_offset());
            assert_eq!(live.active_producers(), started.active_producers());
            assert_eq!(
                live.producers.aborted(0, i64::MAX),
                started.producers.aborted(0, i64::MAX),
                "aborted list"
            );
        }
    }

    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        std::fs::read_dir(self.dir.path())
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (e.file_name().into_string().unwrap(), std::fs::read(e.path()).unwrap())
            })
            .collect()
    }

    /// No swap has left a file.
    fn no_swap_left(&self) {
        let left: Vec<String> = self
            .files()
            .into_keys()
            .filter(|n| n.ends_with(".cleaned") || n.ends_with(".replaces"))
            .collect();
        assert_eq!(left, Vec::<String>::new());
        assert!(self.lock().cleaner.swap.is_none());
    }

    fn progress(&self) -> Option<i64> {
        read_progress(self.dir.path()).unwrap()
    }

    fn bases(&self) -> Vec<i64> {
        self.lock().segments.iter().map(|s| s.base_offset).collect()
    }
}

fn copy_of(dir: &Path) -> tempfile::TempDir {
    let copy = tempfile::tempdir().unwrap();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), copy.path().join(entry.file_name())).unwrap();
    }
    copy
}

fn entries_at(offset: i64, records: &[Written]) -> Vec<Entry> {
    records
        .iter()
        .enumerate()
        .map(|(i, (key, value))| Entry {
            offset: offset + i as i64,
            time: 100 + offset + i as i64,
            key: (!key.is_empty()).then(|| key.to_string()),
            value: value.map(str::to_string),
        })
        .collect()
}

/// Every batch from `offset` to the end.
fn batches(log: &PartitionLog, mut offset: i64) -> Vec<(BatchHeader, Vec<u8>)> {
    let mut out = Vec::new();
    loop {
        let read = log.read_plan(offset, 1 << 20, true, false).unwrap().execute().unwrap();
        if read.records.is_empty() {
            return out;
        }
        out.extend(split(&read.records));
        offset = read.end_offset;
    }
}

fn read(log: &PartitionLog, offset: i64) -> Vec<Entry> {
    let all = batches(log, offset);
    all.iter()
        .filter(|(header, _)| !header.is_control())
        .flat_map(|(_, data)| entries_of(data))
        .collect()
}

/// What a committed reader is shown of one read.
fn seen(read: &ReadResult) -> Vec<Entry> {
    let aborted: Vec<_> = read.aborted.iter().map(|a| (a.producer_id, a.first_offset)).collect();
    shown(&read.records, &aborted)
}

fn committed(log: &PartitionLog, mut offset: i64) -> Vec<Entry> {
    let mut out = Vec::new();
    loop {
        let read = log.read_plan(offset, 1 << 20, true, true).unwrap().execute().unwrap();
        if read.records.is_empty() {
            return out;
        }
        out.extend(seen(&read));
        offset = read.end_offset;
    }
}

/// Keys written again and again, keys written once, deletes, records without a key and
/// an empty segment's worth of one key, over several segments, with transactions that
/// commit and abort among them.
fn sample() -> Model {
    let mut model = Model::new();
    model.append(&[("gone", Some("first")), ("often-0", Some("first"))]);
    for i in 0..12 {
        let often = format!("often-{}", i % 3);
        let once = format!("once-{i}");
        let value = format!("value-{i}");
        model.append(&[(&often, Some(&value)), (&once, Some("kept"))]);
        if i % 4 == 1 {
            model.send(7, &[(&often, Some("committed"))]);
            model.send(8, &[(&often, Some("aborted")), (&once, Some("aborted"))]);
            model.commit(7);
            model.abort(8);
        }
        if i == 5 {
            model.append(&[("gone", None), ("", Some("without a key"))]);
        }
    }
    model.roll();
    for i in 12..16 {
        let often = format!("often-{}", i % 3);
        model.append(&[(&often, Some("newer"))]);
    }
    model.roll();
    model.append(&[("often-0", Some("latest"))]);
    model
}

#[test]
fn a_pass_keeps_the_latest_of_every_key() {
    let model = sample();
    assert!(model.bases().len() > 5);
    let written = model.written.len();
    let upto = *model.bases().last().unwrap();
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Done { upto });
    model.check();
    let left = model.read(0);
    assert!(left.len() < written - 10);
    // The delete is still there, and nothing older of its key.
    let gone: Vec<&Entry> = left.iter().filter(|e| e.key.as_deref() == Some("gone")).collect();
    assert_eq!(gone.len(), 1);
    assert_eq!(gone[0].value, None);
    assert!(left.iter().any(|e| e.key.is_none()));
    assert_eq!(model.progress(), Some(upto));
    model.no_swap_left();
    model.check_against_a_start();
}

#[test]
fn reads_from_every_offset_and_time_cross_the_gaps() {
    let model = sample();
    model.compact(FIRST).unwrap();
    let left = model.read(0);
    // A time lookup finds a marker too, which has the time it was written.
    let all: Vec<Entry> = batches(&model.lock(), 0)
        .iter()
        .flat_map(|(_, data)| entries_of(data))
        .collect();
    for from in 0..=model.end() {
        let got = model.read(from);
        // The batch that holds the offset comes whole.
        let first = got.first().map_or(i64::MAX, |e| e.offset);
        assert!(
            got.iter()
                .filter(|e| e.offset >= from)
                .eq(left.iter().filter(|e| e.offset >= from)),
            "{from}"
        );
        assert!(first >= from - 2, "{from}");
        let plan = model.lock().timestamp_plan();
        let expected = all.iter().find(|e| e.time >= 100 + from).map(|e| (e.offset, e.time));
        assert_eq!(plan.find(100 + from).unwrap(), expected, "time of {from}");
    }
}

#[test]
fn every_codec_is_compacted() {
    let mut model = Model::new();
    for round in 0..3 {
        for codec in 0..5 {
            let value = format!("round-{round}");
            let own = format!("codec-{codec}");
            model
                .append_as(&[("shared", Some(&value)), (&own, Some(&value))], None, codec)
                .unwrap();
        }
    }
    model.roll();
    model.append(&[("other", Some("1"))]);
    model.compact(FIRST).unwrap();
    model.check();
    assert_eq!(
        model.read(0).len(),
        7,
        "the latest of each codec's key, of the shared one and the last"
    );
    model.check_against_a_start();
}

#[test]
fn an_empty_key_is_a_key_and_no_key_is_always_kept() {
    let mut model = Model::new();
    for value in [Some("old"), None] {
        // An empty key, and a record with no key.
        let end = model.end();
        let entry = |offset, key: Option<&str>| Entry {
            offset,
            time: 100,
            key: key.map(str::to_string),
            value: value.map(str::to_string),
        };
        let mut entries = vec![entry(end, Some("")), entry(end + 1, None)];
        let data = batch_of(&entries, None, 0);
        let batches = batch::split_and_validate(&data).unwrap();
        model.lock().append(&data, &batches).unwrap();
        model.written.append(&mut entries);
    }
    model.roll();
    model.append(&[("x", Some("1"))]);
    model.compact(FIRST).unwrap();
    model.compact(LATER).unwrap();
    model.check();
    // The delete of the empty key has gone with its older value.
    let offsets: Vec<i64> = model.read(0).iter().map(|e| e.offset).collect();
    assert_eq!(offsets, [1, 3, 4]);
}

#[test]
fn never_the_last_sealed_segment_while_the_one_being_written_is_empty() {
    let mut model = Model::new();
    for value in ["1", "2"] {
        model.append(&[("a", Some(value))]);
        model.roll();
    }
    model.append(&[("a", Some("3"))]);
    model.roll();
    // Segment 2 is the last sealed one, and stays although a later pass could take
    // the records before it.
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Done { upto: 2 });
    assert_eq!(model.read(2).len(), 1);
    model.check();
    model.append(&[("a", Some("4"))]);
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Done { upto: 3 });
    let values: Vec<_> = model.read(0).into_iter().map(|e| e.value.unwrap()).collect();
    assert_eq!(values, ["3", "4"]);
    model.check();
}

#[test]
fn there_is_nothing_to_do_without_a_sealed_segment() {
    let mut model = Model::new();
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Nothing);
    model.append(&[("a", Some("1"))]);
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Nothing);
    model.roll();
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Nothing);
    assert_eq!(model.progress(), None);
}

#[test]
fn a_delete_stays_for_its_time_and_then_goes() {
    let mut model = Model::new();
    model.append(&[("a", Some("1")), ("b", Some("1"))]);
    model.roll();
    model.append(&[("a", None)]);
    model.roll();
    model.append(&[("c", Some("1"))]);
    let of_a = |model: &Model| -> Vec<Option<String>> {
        let read = model.read(0);
        read.into_iter()
            .filter(|e| e.key.as_deref() == Some("a"))
            .map(|e| e.value)
            .collect()
    };
    model.compact(FIRST).unwrap();
    assert_eq!(of_a(&model), [None]);
    // Its time is a second after the pass that first reached it, also after a restart.
    model.compact(FIRST + 999).unwrap();
    model.reopen();
    model.compact(FIRST + 1_000).unwrap();
    assert_eq!(of_a(&model), [None]);
    model.check();
    model.compact(FIRST + 1_001).unwrap();
    assert_eq!(of_a(&model), Vec::<Option<String>>::new());
    model.check();
    model.check_against_a_start();
}

#[test]
fn small_segments_become_one() {
    let mut model = Model::new();
    for i in 0..20 {
        model.append(&[("a", Some(&format!("{i}")))]);
        model.roll();
    }
    model.append(&[("a", Some("last"))]);
    assert_eq!(model.bases().len(), 21);
    model.compact(FIRST).unwrap();
    // One record is left of the sealed segments, which are one.
    assert_eq!(model.bases(), [0, 20]);
    assert_eq!(model.lock().log_start_offset(), 0);
    assert_eq!(model.read(0).len(), 2);
    model.check();
    model.check_against_a_start();
    model.reopen();
    assert_eq!(model.read(7).len(), 2);
    // It stays so.
    model.compact(FIRST).unwrap();
    assert_eq!(model.bases(), [0, 20]);
}

#[test]
fn a_segment_with_nothing_left_stays_when_it_cannot_be_merged() {
    let mut model = Model::new();
    model.append(&[("a", Some("old"))]);
    model.roll();
    // Larger than a segment may be, so nothing is merged with it.
    let large = "x".repeat(500);
    model.append(&[("b", Some(&large))]);
    model.roll();
    model.append(&[("a", Some("new"))]);
    model.roll();
    model.append(&[("c", Some("1"))]);
    model.compact(FIRST).unwrap();
    assert_eq!(model.bases(), [0, 1, 2, 3]);
    assert_eq!(model.lock().segments[0].size, 0);
    assert_eq!(model.lock().log_start_offset(), 0);
    assert_eq!(model.read(0).len(), 3);
    model.check();
    model.check_against_a_start();
    model.reopen();
    assert_eq!(model.read(0).len(), 3);
    model.compact(FIRST).unwrap();
    assert_eq!(model.bases(), [0, 1, 2, 3]);
    model.check();
}

#[test]
fn a_segment_that_stops_fitting_part_way_is_taken_out_of_the_copy_again() {
    let mut model = Model::new();
    let value = "x".repeat(70);
    model.append(&[("a", Some(&value))]);
    model.append(&[("b", Some(&value))]);
    model.roll();
    // Its first batch fits beside the two above, and its second does not.
    model.append(&[("c", Some("1"))]);
    model.append(&[("d", Some(&value))]);
    model.roll();
    model.append(&[("e", Some("1"))]);
    model.compact(FIRST).unwrap();
    assert_eq!(model.bases(), [0, 2, 4]);
    let on_disk = std::fs::metadata(segment_path(model.dir.path(), 0)).unwrap().len();
    assert_eq!(on_disk, model.lock().segments[0].size);
    // Nor does it keep the newest time of what was taken out: the newest left is that
    // of `b`, at offset 1.
    assert_eq!(model.lock().segments[0].max_timestamp, 101);
    model.check();
    model.check_against_a_start();
}

#[test]
fn merged_copies_keep_within_a_segment() {
    let mut model = Model::new();
    for i in 0..20 {
        let key = format!("key-{i}");
        model.append(&[(&key, Some("value"))]);
        model.roll();
    }
    model.append(&[("last", Some("1"))]);
    model.compact(FIRST).unwrap();
    let sizes: Vec<u64> = model.lock().segments.iter().map(|s| s.size).collect();
    assert!(sizes.len() > 3 && sizes.len() < 12, "{sizes:?}");
    assert!(sizes.iter().all(|&s| s <= config().segment_bytes), "{sizes:?}");
    // Each is full: the next one's records would not have fitted.
    let one = sizes.iter().sum::<u64>() / 21;
    assert!(
        sizes[..sizes.len() - 2]
            .iter()
            .all(|&s| s + one > config().segment_bytes),
        "{sizes:?}"
    );
    assert_eq!(model.read(0).len(), 21);
    model.check();
    model.check_against_a_start();
}

#[test]
fn a_pass_that_runs_out_of_room_for_keys_leaves_the_rest_to_the_next() {
    let model = sample();
    let end = *model.bases().last().unwrap();
    let mut passes = 0;
    let mut upto = 0;
    while upto < end {
        let Pass::Done { upto: next } = run(&model.log, FIRST, &AtomicBool::new(false), 8).unwrap() else {
            panic!("pass {passes} did not finish");
        };
        assert!(next > upto, "no progress at {upto}");
        upto = next;
        assert_eq!(model.progress(), Some(upto));
        model.check();
        model.check_against_a_start();
        passes += 1;
    }
    assert!(passes > 2, "{passes}");
}

/// The next pass starts inside a segment, and must read the rest of it: a delete there
/// that no pass has read would leave the older values of its key, go at its time, and
/// so bring the key back.
#[test]
fn a_delete_after_where_a_pass_ended_inside_a_segment_is_not_lost() {
    let mut model = Model::new();
    model.append(&[("k", Some("old"))]);
    model.append(&[("a", Some("1")), ("b", Some("1"))]);
    model.append(&[("c", Some("1"))]);
    model.append(&[("k", None)]);
    model.roll();
    model.append(&[("d", Some("1"))]);
    // A map of four slots is full with three keys.
    let first = run(&model.log, FIRST, &AtomicBool::new(false), 4).unwrap();
    assert_eq!(first, Pass::Done { upto: 3 });
    assert_eq!(model.bases(), [0, 5]);

    let of_k = |model: &Model| -> Vec<Option<String>> {
        let read = model.read(0).into_iter();
        read.filter(|e| e.key.as_deref() == Some("k"))
            .map(|e| e.value)
            .collect()
    };
    model.compact(FIRST).unwrap();
    assert_eq!(of_k(&model), [None]);
    model.compact(LATER).unwrap();
    assert_eq!(of_k(&model), Vec::<Option<String>>::new());
    model.check();
}

#[test]
fn a_batch_with_more_keys_than_the_map_holds_stops_compaction_until_a_restart() {
    let mut model = Model::new();
    model.append(&[("a", Some("1")), ("b", Some("1")), ("c", Some("1")), ("d", Some("1"))]);
    model.roll();
    model.append(&[("a", Some("2"))]);
    let before = model.files();
    let error = run(&model.log, FIRST, &AtomicBool::new(false), 3).unwrap_err();
    assert!(
        format!("{error:#}").contains("more keys than the map holds"),
        "{error:#}"
    );
    assert_eq!(model.files(), before);
    assert!(model.compact(FIRST).is_err(), "not until a restart");
    model.reopen();
    model.compact(FIRST).unwrap();
    model.check();
}

/// The batches of the log from `offset` on, as they are in the files.
fn batches_from(model: &Model, offset: i64) -> Vec<u8> {
    let log = model.lock();
    let read = log.read_plan(offset, 1 << 20, true, false).unwrap();
    read.execute().unwrap().records.to_vec()
}

#[test]
fn what_follows_the_end_of_a_pass_is_copied_as_it_is() {
    let mut model = Model::new();
    model.append(&[("a", Some("1")), ("b", Some("1"))]);
    model.append(&[("c", None), ("d", Some("1"))]);
    model.append(&[("a", Some("2")), ("c", None)]);
    model.roll();
    model.append(&[("e", Some("1"))]);
    let after = batches_from(&model, 2);
    // Room for the keys of the first batch only.
    let pass = run(&model.log, FIRST, &AtomicBool::new(false), 3).unwrap();
    assert_eq!(pass, Pass::Done { upto: 2 });
    assert_eq!(batches_from(&model, 2), after);
    model.check();
}

/// Change the checksum of the first batch of the segment at `base`: the records still
/// read as they were, and the batch is damaged.
fn damage(model: &Model, base: i64) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(segment_path(model.dir.path(), base))
        .unwrap();
    std::os::unix::fs::FileExt::write_all_at(&file, &[0xee; 4], 17).unwrap();
}

#[test]
fn a_damaged_batch_stops_compaction_and_is_never_dropped() {
    let model = sample();
    let second = model.bases()[1];
    damage(&model, second);
    let before = model.files();
    for _ in 0..2 {
        let error = model.compact(FIRST).unwrap_err();
        assert!(format!("{error:#}").contains("CRC mismatch"), "{error:#}");
        assert_eq!(model.files(), before);
    }
    // The next start reads the index of a sealed segment, not its batches, so the next
    // pass finds it again.
    let mut model = model;
    model.reopen();
    assert!(model.compact(FIRST).is_err());
    assert_eq!(model.files(), before);
}

/// Found when the keys are read, before any swap that would trust what it holds.
#[test]
fn a_damaged_batch_in_the_last_segment_stops_the_pass_before_its_first_swap() {
    let model = due();
    let bases = model.bases();
    damage(&model, bases[bases.len() - 2]);
    let before = model.files();
    assert!(model.compact(LATER).is_err());
    assert_eq!(model.files(), before);
}

#[test]
fn a_damaged_batch_past_the_end_of_a_pass_is_not_copied() {
    let mut model = Model::new();
    model.append(&[("a", Some("1")), ("b", Some("1"))]);
    model.append(&[("c", Some("1")), ("d", Some("1"))]);
    model.append(&[("e", Some("1"))]);
    model.roll();
    model.append(&[("f", Some("1"))]);
    // Room for the keys of the first batch only. The map stops in the second, and the
    // damage is in the third, which the copy would take as it is.
    let path = segment_path(model.dir.path(), 0);
    let data = std::fs::read(&path).unwrap();
    let mut third = 0;
    for _ in 0..2 {
        third += batch::parse_header(&data[third..]).unwrap().size;
    }
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&file, &[0xee; 4], third as u64 + 17).unwrap();
    let before = model.files();
    assert!(run(&model.log, FIRST, &AtomicBool::new(false), 3).is_err());
    assert_eq!(model.files(), before);
}

#[test]
fn a_damaged_batch_in_a_part_compacted_before_is_found() {
    let mut model = sample();
    model.compact(FIRST).unwrap();
    // Something new, so that the damaged part is only copied.
    model.roll();
    model.append(&[("often-1", Some("again"))]);
    let first = model.bases()[0];
    assert!(model.lock().segments[0].size > 0);
    damage(&model, first);
    let before = model.files();
    let error = model.compact(FIRST).unwrap_err();
    assert!(format!("{error:#}").contains("CRC mismatch"), "{error:#}");
    assert_eq!(model.files(), before);
    assert!(model.compact(FIRST).is_err());
}

// Transactions.

/// `on` rolls, and then writes a record of its own, so that what is before is sealed
/// and may be compacted.
fn seal(model: &mut Model, filler: &str) {
    model.roll();
    model.append(&[(filler, Some("filler"))]);
}

#[test]
fn aborted_records_go_and_do_not_count_as_the_latest() {
    let mut model = Model::new();
    model.append(&[("a", Some("before")), ("b", Some("before"))]);
    // Aborted: keys that have an older value, one that has none, and no key at all.
    model.send(
        7,
        &[("a", Some("aborted")), ("only", Some("aborted")), ("", Some("aborted"))],
    );
    model.send(7, &[("b", None)]);
    model.abort(7);
    model.send(8, &[("", Some("committed"))]);
    model.commit(8);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    let left: Vec<(Option<String>, Option<String>)> = model.read(0).into_iter().map(|e| (e.key, e.value)).collect();
    let s = |s: &str| Some(s.to_string());
    assert_eq!(
        left,
        [
            (s("a"), s("before")),
            (s("b"), s("before")),
            (None, s("committed")),
            (s("x"), s("filler"))
        ]
    );
    model.check();
    model.check_against_a_start();
}

/// A producer's committed records lie before the markers of the transactions it
/// aborts later, and are no part of them.
#[test]
fn what_a_producer_committed_stays_when_it_aborts_afterwards() {
    let mut model = Model::new();
    model.send(7, &[("mine", Some("committed")), ("", Some("committed"))]);
    model.commit(7);
    model.send(7, &[("other", Some("aborted")), ("mine", Some("aborted"))]);
    model.abort(7);
    // Between two aborted ones, so the right one of several is asked.
    model.send(7, &[("between", Some("committed"))]);
    model.commit(7);
    model.send(7, &[("between", Some("aborted")), ("last", Some("aborted"))]);
    model.abort(7);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    let s = |s: &str| Some(s.to_string());
    let left = [
        (s("mine"), s("committed")),
        (None, s("committed")),
        (s("between"), s("committed")),
        (s("x"), s("filler")),
    ];
    for read in [model.read(0), model.committed(0)] {
        let found: Vec<_> = read.into_iter().map(|e| (e.key, e.value)).collect();
        assert_eq!(found, left);
    }
    model.check();
    model.check_against_a_start();
}

/// A marker's record has a key too, which says whether it commits. It is not a key of
/// anyone's data.
#[test]
fn a_markers_key_is_not_the_latest_of_a_record_with_the_same_bytes() {
    let key = "\0\0\0\u{1}";
    let mut model = Model::new();
    model.append(&[(key, Some("mine"))]);
    model.send(7, &[("a", Some("1"))]);
    model.commit(7);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    assert_eq!(model.values(key, true), [Some("mine".to_string())]);
    model.check();
}

#[test]
fn nothing_from_the_first_record_of_an_open_transaction_is_compacted() {
    let mut model = Model::new();
    model.append(&[("a", Some("1"))]);
    model.append(&[("a", Some("2"))]);
    model.roll();
    // The first record of the open transaction is in a sealed segment, and the latest
    // record of `a` is after it.
    let first = model.send(7, &[("a", Some("open"))]);
    model.roll();
    model.append(&[("a", Some("3"))]);
    model.roll();
    model.append(&[("x", Some("1"))]);
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Done { upto: first });
    assert_eq!(
        model.values("a", false),
        ["2", "open", "3"].map(|v| Some(v.to_string()))
    );
    model.check();
    model.check_against_a_start();
    // A transaction that opens right where the compacted part ends changes nothing
    // before it, and one after the stored progress stops the next pass there.
    assert_eq!(model.compact(LATER).unwrap(), Pass::Done { upto: first });
    model.check();
    model.commit(7);
    seal(&mut model, "y");
    model.roll();
    let later = model.send(8, &[("a", Some("also open"))]);
    seal(&mut model, "z");
    assert_eq!(model.compact(LATER).unwrap(), Pass::Done { upto: later });
    assert_eq!(
        model.values("a", false),
        ["3", "also open"].map(|v| Some(v.to_string()))
    );
    model.check();
    model.abort(8);
    seal(&mut model, "w");
    model.compact(LATER).unwrap();
    assert_eq!(model.values("a", false), [Some("3".to_string())]);
    model.check();
    model.check_against_a_start();
}

/// A transaction that begins with the log holds everything back.
#[test]
fn an_open_transaction_at_the_start_leaves_nothing_to_do() {
    let mut model = Model::new();
    model.send(7, &[("a", Some("1"))]);
    model.roll();
    model.append(&[("a", Some("2"))]);
    seal(&mut model, "x");
    let before = model.files();
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Nothing);
    assert_eq!(model.files(), before);
}

/// What DescribeProducers, ListTransactions and readers are told of transactions is the
/// same before a pass, after it and after a start. Every marker of the finished ones goes.
#[test]
fn a_pass_changes_nothing_of_what_is_said_of_producers() {
    let mut model = Model::new();
    for producer in [7, 8] {
        model.send(producer, &[("a", Some("1"))]);
    }
    model.commit(7);
    model.abort(8);
    model.append(&[("a", Some("2"))]);
    seal(&mut model, "x");
    let open = model.send(9, &[("a", Some("open"))]);
    seal(&mut model, "y");
    let said = |model: &Model| {
        let log = model.lock();
        let mut open: Vec<i64> = log.open_transactions().collect();
        open.sort_unstable();
        (
            log.active_producers(),
            open,
            log.last_stable_offset(),
            log.log_end_offset(),
        )
    };
    let before = said(&model);
    assert_eq!((before.1.as_slice(), before.2), ([9].as_slice(), open));
    for now in [FIRST, LATER, 2 * LATER] {
        model.compact(now).unwrap();
        assert_eq!(said(&model), before, "after the pass at {now}");
        model.check_against_a_start();
    }
    assert_eq!(model.markers(), []);
    model.reopen();
    assert_eq!(said(&model), before, "after a start");
}

#[test]
fn a_commit_marker_stays_while_a_record_of_its_transaction_does_and_then_goes() {
    let mut model = Model::new();
    model.send(7, &[("k", Some("old"))]);
    let first = model.commit(7);
    model.send(8, &[("j", Some("1"))]);
    let second = model.commit(8);
    model.append(&[("k", Some("new"))]);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    // The record of the first has gone, so its marker gets a time. That of the second
    // is left, so its marker gets none.
    assert_eq!(model.markers(), [(first, true, true), (second, true, false)]);
    model.check();
    model.compact(FIRST + 1_000).unwrap();
    assert_eq!(model.markers(), [(first, true, true), (second, true, false)]);
    model.compact(LATER).unwrap();
    assert_eq!(model.markers(), [(second, true, false)]);
    model.check();
    // The record of the second goes too, and then its marker.
    model.append(&[("j", Some("2"))]);
    seal(&mut model, "y");
    model.compact(LATER).unwrap();
    assert_eq!(model.markers(), [(second, true, true)]);
    model.compact(2 * LATER).unwrap();
    assert_eq!(model.markers(), []);
    model.check();
    model.check_against_a_start();
}

/// The same producer, its next epoch, and two producers whose transactions overlap.
#[test]
fn each_marker_is_judged_by_its_own_transaction() {
    let mut model = Model::new();
    model.send(7, &[("a", Some("kept"))]);
    let first = model.commit(7);
    model.send(7, &[("b", Some("old"))]);
    let second = model.commit(7);
    model.next_epoch(7);
    model.send(7, &[("c", Some("old"))]);
    let third = model.commit(7);
    // Overlapping: 8 is aborted and 9 is committed, and 9 keeps a record.
    model.send(8, &[("d", Some("aborted"))]);
    model.send(9, &[("e", Some("kept"))]);
    let aborted = model.abort(8);
    let committed = model.commit(9);
    model.append(&[("b", Some("new")), ("c", Some("new"))]);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    assert_eq!(
        model.markers(),
        [
            (first, true, false),
            (second, true, true),
            (third, true, true),
            (aborted, false, true),
            (committed, true, false)
        ]
    );
    model.compact(LATER).unwrap();
    assert_eq!(model.markers(), [(first, true, false), (committed, true, false)]);
    model.check();
    model.check_against_a_start();
}

/// A segment that does not fit a copy is taken out of it and read again for the next
/// one. Its marker must be judged the same the second time.
#[test]
fn a_marker_read_again_for_the_next_copy_is_judged_the_same() {
    let mut model = Model::new();
    let large = "x".repeat(200);
    model.send(7, &[("a", Some(&large))]);
    model.roll();
    let marker = model.commit(7);
    model.append(&[("b", Some(&large))]);
    model.roll();
    model.append(&[("c", Some("1"))]);
    model.compact(FIRST).unwrap();
    assert_eq!(model.bases().len(), 3, "the two were not meant to merge");
    assert_eq!(model.markers(), [(marker, true, false)]);
    model.compact(LATER).unwrap();
    assert_eq!(model.markers(), [(marker, true, false)]);
    model.check();
}

/// The map is full part way through a transaction. The marker is left alone, and the
/// next pass judges it by records an earlier one compacted.
#[test]
fn a_pass_that_ends_inside_a_transaction_leaves_its_marker_alone() {
    let mut model = Model::new();
    model.send(7, &[("k", Some("1"))]);
    model.send(7, &[("m", Some("1"))]);
    let marker = model.commit(7);
    seal(&mut model, "x");
    // A map of two slots holds one key.
    let first = run(&model.log, FIRST, &AtomicBool::new(false), 2).unwrap();
    assert_eq!(first, Pass::Done { upto: 1 });
    assert_eq!(model.markers(), [(marker, true, false)]);
    model.check();
    model.compact(FIRST).unwrap();
    assert_eq!(model.markers(), [(marker, true, false)]);
    model.check();
    model.check_against_a_start();
}

#[test]
fn a_pass_that_ends_inside_an_aborted_transaction_keeps_it_listed() {
    let mut model = Model::new();
    let first = model.send(7, &[("k", Some("aborted"))]);
    model.append(&[("p", Some("1"))]);
    let second = model.append(&[("q", Some("1"))]);
    model.send(7, &[("m", Some("aborted"))]);
    let marker = model.abort(7);
    model.send(7, &[("n", Some("committed"))]);
    model.commit(7);
    seal(&mut model, "x");
    let pass = run(&model.log, FIRST, &AtomicBool::new(false), 2).unwrap();
    assert_eq!(pass, Pass::Done { upto: second });
    assert_eq!(model.listed(), [first]);
    assert!(model.read(0).iter().any(|e| e.key.as_deref() == Some("m")));
    model.check();
    model.check_against_a_start();
    model.compact(LATER).unwrap();
    assert_eq!(model.listed(), Vec::<i64>::new());
    // Its marker was not before the progress that pass started with.
    assert!(model.markers().iter().any(|m| m.0 == marker));
    model.check();
    model.compact(2 * LATER).unwrap();
    assert!(!model.markers().iter().any(|m| m.0 == marker));
    model.check();
    model.check_against_a_start();
}

#[test]
fn an_abort_marker_goes_only_in_a_pass_that_started_past_it() {
    let mut model = Model::new();
    model.send(7, &[("a", Some("aborted"))]);
    let marker = model.abort(7);
    seal(&mut model, "x");
    // The first pass to reach it gives it its time.
    model.compact(FIRST).unwrap();
    assert_eq!(model.markers(), [(marker, false, true)]);
    model.compact(FIRST + 1_000).unwrap();
    assert_eq!(model.markers(), [(marker, false, true)]);
    model.compact(LATER).unwrap();
    assert_eq!(model.markers(), []);
    model.check();
}

#[test]
fn the_aborted_list_is_trimmed_once_the_progress_is_past_a_marker() {
    let mut model = Model::new();
    for round in 0..8 {
        model.send(7, &[("a", Some("aborted"))]);
        model.abort(7);
        model.send(7, &[("a", Some("committed"))]);
        model.commit(7);
        seal(&mut model, "x");
        model.compact((round + 1) * LATER).unwrap();
        assert_eq!(model.listed(), Vec::<i64>::new(), "round {round}");
        model.check();
    }
    // One whose marker is in the part not compacted stays listed.
    let first = model.send(7, &[("a", Some("aborted"))]);
    model.abort(7);
    model.compact(10 * LATER).unwrap();
    assert_eq!(model.listed(), [first]);
    model.check();
    model.check_against_a_start();
}

/// The snapshot a start reads was made when the segment being written was opened, and
/// lists transactions that compaction has dealt with since.
#[test]
fn a_start_drops_what_an_old_snapshot_lists_and_compaction_has_passed() {
    let mut model = Model::new();
    model.send(7, &[("a", Some("aborted"))]);
    model.abort(7);
    // The same producer commits right after: an entry that outlives its marker hides it.
    model.send(7, &[("b", Some("committed"))]);
    model.commit(7);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    model.compact(LATER).unwrap();
    assert!(model.markers().iter().all(|m| m.1), "the abort marker has gone");
    model.reopen();
    assert_eq!(model.values("b", true), [Some("committed".to_string())]);
    assert_eq!(model.listed(), Vec::<i64>::new());
    model.check();
}

/// Make the progress impossible to store while `run` runs, as a full disk would after
/// the swaps.
fn without_storing_progress(model: &Model, run: impl FnOnce()) {
    let blocked = model.dir.path().join("compacted.tmp");
    std::fs::create_dir(&blocked).unwrap();
    run();
    std::fs::remove_dir(&blocked).unwrap();
}

/// A log compacted once, so that it has a stored progress, with a transaction after
/// it that is aborted, and then one of the same producer that commits.
fn aborted_after_the_progress() -> (Model, i64) {
    let mut model = Model::new();
    model.append(&[("z", Some("1"))]);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    model.send(7, &[("a", Some("aborted"))]);
    let marker = model.abort(7);
    model.send(7, &[("b", Some("committed"))]);
    model.commit(7);
    seal(&mut model, "y");
    (model, marker)
}

#[test]
fn an_abort_marker_outlives_passes_that_could_not_store_their_progress() {
    let (mut model, marker) = aborted_after_the_progress();
    let progress = model.progress();
    without_storing_progress(&model, || {
        assert!(model.compact(FIRST).is_err());
        assert!(model.compact(LATER).is_err());
    });
    assert_eq!(model.progress(), progress);
    assert!(model.markers().iter().any(|m| m.0 == marker));
    model.check();
    model.reopen();
    assert_eq!(model.values("b", true), [Some("committed".to_string())]);
    model.check();
    model.compact(2 * LATER).unwrap();
    model.compact(4 * LATER).unwrap();
    assert!(!model.markers().iter().any(|m| m.0 == marker));
    model.check();
    model.check_against_a_start();
}

#[test]
fn a_commit_marker_given_its_time_by_a_pass_that_failed_is_still_right() {
    let mut model = Model::new();
    // So that there is a stored progress already.
    model.append(&[("z", Some("1"))]);
    seal(&mut model, "x");
    model.compact(FIRST).unwrap();
    model.send(7, &[("k", Some("old"))]);
    let first = model.commit(7);
    model.send(8, &[("j", Some("1"))]);
    let second = model.commit(8);
    model.append(&[("k", Some("new"))]);
    seal(&mut model, "y");
    without_storing_progress(&model, || assert!(model.compact(FIRST).is_err()));
    assert_eq!(model.markers(), [(first, true, true), (second, true, false)]);
    model.check();
    model.reopen();
    model.compact(LATER).unwrap();
    assert_eq!(model.markers(), [(second, true, false)]);
    model.check();
    model.check_against_a_start();
}

/// A log whose pass renamed the progress into place and then failed to sync the folder,
/// so that the list still holds what the stored progress has passed.
fn untrimmed() -> (Model, i64) {
    let (model, marker) = aborted_after_the_progress();
    // Count the file operations of a pass: its last is the sync of the progress.
    let operations = {
        let copy = model.copy();
        let count = Rc::new(Cell::new(0));
        let seen = count.clone();
        fault::watch(move |event| {
            if matches!(event, Event::Operation(_)) {
                seen.set(seen.get() + 1);
            }
        });
        copy.compact(LATER).unwrap();
        fault::unwatch();
        count.get()
    };
    assert!(failing_at(&model, operations, false).unwrap().is_err());
    assert!(model.progress() > Some(marker));
    assert!(!model.listed().is_empty());
    (model, marker)
}

/// The next pass takes the progress for stored and removes a marker before it, so the
/// list must say the same first.
#[test]
fn a_list_not_trimmed_after_the_progress_is_trimmed_before_the_next_pass() {
    let (mut model, marker) = untrimmed();
    // Also while the pass runs, once the marker has gone from the files.
    let log = model.log.clone();
    fault::watch(move |event| {
        if event == Event::Lock {
            let found = committed(&log.lock().unwrap(), 0);
            assert!(found.iter().any(|e| e.key.as_deref() == Some("b")), "{found:?}");
        }
    });
    model.compact(2 * LATER).unwrap();
    fault::unwatch();
    assert!(!model.markers().iter().any(|m| m.0 == marker));
    assert_eq!(model.listed(), Vec::<i64>::new());
    model.check();
    model.reopen();
    model.check();
}

/// A pass that ends at once has trimmed the list too, as a start does.
#[test]
fn a_pass_that_is_stopped_at_once_leaves_the_list_as_a_start_does() {
    let (model, _) = untrimmed();
    let stop = AtomicBool::new(true);
    assert_eq!(compact(&model.log, LATER, &stop).unwrap(), Pass::Stopped);
    assert_eq!(model.listed(), Vec::<i64>::new());
    model.check_against_a_start();
    model.check();
}

/// A fetch plans under the lock and reads without it. Whole passes between the two,
/// with their trims, must not show it a record of an aborted transaction.
#[test]
fn a_fetch_planned_before_passes_shows_no_aborted_record() {
    let mut model = Model::new();
    model.send(7, &[("a", Some("aborted"))]);
    model.abort(7);
    model.send(7, &[("b", Some("committed"))]);
    model.commit(7);
    seal(&mut model, "x");
    let planned = model.lock().read_plan(0, 1 << 20, true, true).unwrap();
    model.compact(FIRST).unwrap();
    model.compact(LATER).unwrap();
    assert_eq!(model.listed(), Vec::<i64>::new());
    let read = planned.execute().unwrap();
    let keys: Vec<_> = seen(&read).into_iter().map(|e| e.key).collect();
    assert_eq!(keys, [Some("b".to_string())]);
}

#[test]
fn a_producers_duplicates_are_known_after_its_last_batch_is_gone() {
    let mut model = Model::new();
    let producer = Pid { id: 7, epoch: 0 };
    for sequence in 0..4 {
        model
            .append_as(&[("a", Some("mine"))], Some((producer, sequence)), 0)
            .unwrap();
    }
    model.append(&[("a", Some("theirs"))]);
    model.roll();
    model.append(&[("b", Some("1"))]);
    model.compact(FIRST).unwrap();
    assert!(model.read(0).iter().all(|e| e.value.as_deref() != Some("mine")));
    model.reopen();
    let end = model.end();
    let again = model.append_as(&[("a", Some("mine"))], Some((producer, 3)), 0).unwrap();
    assert_eq!((again.base_offset, model.end()), (3, end));
    assert!(matches!(
        model.append_as(&[("a", Some("mine"))], Some((producer, 9)), 0),
        Err(AppendError::OutOfOrderSequence)
    ));
    model.check_against_a_start();
}

#[test]
fn a_compacted_partition_needs_the_snapshot_of_the_segment_being_written() {
    let model = sample();
    let active = *model.bases().last().unwrap();
    let snapshot = |dir: &Path| dir.join(format!("{active:020}.producers"));
    // A partition that was never compacted tells the whole story without it.
    let plain = copy_of(model.dir.path());
    std::fs::remove_file(snapshot(plain.path())).unwrap();
    PartitionLog::open(plain.path(), config()).unwrap();

    model.compact(FIRST).unwrap();
    let compacted = copy_of(model.dir.path());
    std::fs::remove_file(snapshot(compacted.path())).unwrap();
    // An older snapshot is still there, and does not do.
    assert!(
        std::fs::read_dir(compacted.path()).unwrap().any(|e| e
            .unwrap()
            .path()
            .extension()
            .is_some_and(|e| e == "producers"))
    );
    let error = PartitionLog::open(compacted.path(), config()).err().unwrap();
    assert!(
        format!("{error:#}").contains(&format!("{active:020}.producers")),
        "{error:#}"
    );
}

#[test]
fn a_partition_counts_as_compacted_from_its_first_swap() {
    let model = sample();
    let failed = Rc::new(Cell::new(false));
    // Fail the first rename of a copy, which is after the progress is stored.
    let seen = failed.clone();
    let dir = model.dir.path().to_path_buf();
    fault::watch(move |event| {
        if matches!(event, Event::Operation(_))
            && !seen.get()
            && std::fs::read_dir(&dir)
                .unwrap()
                .any(|e| e.unwrap().path().extension().is_some_and(|e| e == "replaces"))
        {
            seen.set(true);
            fault::fail_at(1, true);
        }
    });
    assert!(model.compact(FIRST).is_err());
    fault::unwatch();
    fault::clear();
    assert!(failed.get());
    assert_eq!(model.progress(), Some(0));
    model.check();
}

#[test]
fn a_log_that_takes_no_writes_or_has_no_topic_is_left_alone() {
    let model = sample();
    let files = model.files();
    model.lock().failed = Some("broken".into());
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Unwritable);
    assert_eq!(model.files(), files);
    model.lock().close();
    assert_eq!(model.compact(FIRST).unwrap(), Pass::Deleted);
    assert_eq!(model.files(), files);
}

// Failures.

/// A log that a pass has something to do in: deletes whose time has passed, older
/// records behind them, and swaps that each merge several segments.
fn due() -> Model {
    let mut model = Model::new();
    let old = Some("a value that the next ones make old");
    // A transaction whose records are all superseded, and an aborted one: the pass
    // under test removes both markers.
    model.send(7, &[("a", old)]);
    model.commit(7);
    model.send(8, &[("deleted", old)]);
    model.abort(8);
    model.append(&[("deleted", old), ("a", old)]);
    model.roll();
    model.append(&[("kept-1", Some("1")), ("a", old)]);
    model.roll();
    model.append(&[("deleted", None), ("a", Some("newer"))]);
    model.roll();
    model.append(&[("c", Some("1"))]);
    model.compact(FIRST).unwrap();
    // A large record ends the first group, and small ones after it make a second.
    let large = "x".repeat(300);
    model.append(&[("large", Some(&large))]);
    model.roll();
    model.append(&[("kept-2", Some("1")), ("a", old)]);
    // Aborted in what the pass reads for the first time, and one that commits.
    model.send(8, &[("a", Some("aborted")), ("kept-2", Some("aborted"))]);
    model.send(7, &[("in-a-transaction", Some("1"))]);
    model.abort(8);
    model.commit(7);
    model.roll();
    model.append(&[("kept-3", Some("1")), ("a", Some("newest"))]);
    model.roll();
    model.append(&[("c", Some("2"))]);
    // Two swaps of several segments each, and segments lost to both.
    let before = model.bases();
    let done = model.copy();
    done.compact(LATER).unwrap();
    let after = done.bases();
    let merging = after
        .windows(2)
        .filter(|w| before.iter().filter(|&&b| b >= w[0] && b < w[1]).count() > 1)
        .count();
    assert!(merging >= 2, "{before:?} became {after:?}");
    let markers = |m: &Model| m.markers().len();
    assert!(
        markers(&done) < markers(&model) && !done.listed().iter().any(|f| model.listed().contains(f)),
        "the pass drops no marker and no entry"
    );
    model
}

/// Run a pass in which the `n`-th file operation fails. `None` when the pass makes
/// fewer than `n`.
fn failing_at(model: &Model, n: usize, persistent: bool) -> Option<Result<Pass>> {
    fault::fail_at(n, persistent);
    let result = model.compact(LATER);
    fault::clear().then_some(result)
}

/// After a failure the log still serves reads and writes, a start at that point would
/// read the same, and a later pass finishes the work.
fn recovers(model: &mut Model) {
    model.check();
    let started = model.copy();
    started.check();
    started.no_swap_left();
    model.append(&[("after", Some("the failure"))]);
    assert!(matches!(model.compact(LATER), Ok(Pass::Done { .. })));
    model.check();
    model.no_swap_left();
    model.check_against_a_start();
}

/// The failures are shared out between this many tests, which run side by side.
const PARTS: usize = 3;

fn every_failure(persistent: bool, part: usize) {
    let template = due();
    for n in (part + 1..).step_by(PARTS) {
        let mut model = template.copy();
        let Some(result) = failing_at(&model, n, persistent) else {
            assert!(n > 60, "only {n} operations");
            return;
        };
        assert!(result.is_err(), "operation {n} failed unnoticed: {result:?}");
        recovers(&mut model);
    }
}

#[test]
fn every_file_operation_of_a_pass_can_fail_1() {
    every_failure(false, 0);
}

#[test]
fn every_file_operation_of_a_pass_can_fail_2() {
    every_failure(false, 1);
}

#[test]
fn every_file_operation_of_a_pass_can_fail_3() {
    every_failure(false, 2);
}

/// As on a full disk: the undo fails too.
#[test]
fn every_file_operation_of_a_pass_can_fail_and_go_on_failing_1() {
    every_failure(true, 0);
}

#[test]
fn every_file_operation_of_a_pass_can_fail_and_go_on_failing_2() {
    every_failure(true, 1);
}

#[test]
fn every_file_operation_of_a_pass_can_fail_and_go_on_failing_3() {
    every_failure(true, 2);
}

/// Logs left by a pass that could not undo or finish its swap, each once: many
/// failures leave the same files.
fn unfinished(template: &Model, stage: Stage) -> Vec<(usize, Model)> {
    let mut found = Vec::new();
    let mut left_before = Vec::new();
    for n in 1.. {
        let model = template.copy();
        if failing_at(&model, n, true).is_none() {
            break;
        }
        let left = model.lock().cleaner.swap.as_ref().map(|s| s.stage);
        if left == Some(stage) && !left_before.contains(&model.files()) {
            left_before.push(model.files());
            found.push((n, model));
        }
    }
    assert!(!found.is_empty(), "no failure leaves a swap {stage:?}");
    found
}

fn can_fail_and_is_tried_again(stage: Stage) {
    for (n, mut model) in unfinished(&due(), stage) {
        // Fail each of the first operations of the next pass, which undo or finish
        // it, as often as it takes: nothing else is compacted meanwhile.
        for m in 1..=4 {
            let result = failing_at(&model, m, true).expect("the swap needs that many");
            assert!(result.is_err(), "{n} {m}");
            assert!(model.lock().cleaner.swap.is_some(), "{n} {m}: nothing left to do");
            model.check();
            // A crash here would leave what a start can make sense of.
            model.copy().check();
        }
        let result = failing_at(&model, 1, false).unwrap();
        assert!(result.is_err(), "{n}");
        model.check();
        recovers(&mut model);
    }
}

#[test]
fn undoing_a_swap_can_fail_and_is_tried_again() {
    can_fail_and_is_tried_again(Stage::Listed);
}

#[test]
fn finishing_a_swap_can_fail_and_is_tried_again() {
    can_fail_and_is_tried_again(Stage::Renamed);
}

#[test]
fn an_unfinished_swap_comes_before_anything_else() {
    for (n, model) in unfinished(&due(), Stage::Renamed) {
        // A second copy next to the list of a finished swap would be taken, by a
        // start, for a swap to undo.
        let made_copy = Rc::new(Cell::new(false));
        let seen = made_copy.clone();
        let dir = model.dir.path().to_path_buf();
        fault::watch(move |_| {
            let names: Vec<String> = std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            let lists = names.iter().filter(|n| n.ends_with(".replaces")).count();
            let copies = names.iter().filter(|n| n.ends_with(".cleaned")).count();
            seen.set(seen.get() || (lists > 0 && copies > 0));
        });
        let result = failing_at(&model, 1, true).unwrap();
        fault::unwatch();
        assert!(result.is_err(), "{n}");
        assert!(!made_copy.get(), "{n}");
        model.check();
    }
}

/// Every way a start can find a swap, and every file operation of that start failing.
fn a_start_that_fails(part: usize) {
    let template = due();
    let mut states = Vec::new();
    for n in 1.. {
        let model = template.copy();
        if failing_at(&model, n, true).is_none() {
            break;
        }
        let files = model.files();
        let swapping = |name: &String| name.ends_with(".cleaned") || name.ends_with(".replaces");
        // Each state of the files once, in one of the parts.
        if !files.keys().any(swapping) || states.contains(&files) {
            continue;
        }
        states.push(files);
        if states.len() % PARTS != part {
            continue;
        }
        for m in 1.. {
            let dir = copy_of(model.dir.path());
            fault::fail_at(m, false);
            let opened = PartitionLog::open(dir.path(), config()).map(drop);
            if !fault::clear() {
                opened.unwrap();
                break;
            }
            assert!(
                opened.is_err(),
                "state {n}: operation {m} of the start failed unnoticed"
            );
            let mut after = model.copy();
            after.dir = dir;
            after.reopen();
            after.check();
            after.no_swap_left();
            assert!(matches!(after.compact(LATER), Ok(Pass::Done { .. })));
            after.check();
        }
    }
    println!("{} states", states.len());
    assert!(states.len() > 5, "{}", states.len());
}

#[test]
fn a_start_that_fails_to_recover_says_so_and_can_be_made_again_1() {
    a_start_that_fails(0);
}

#[test]
fn a_start_that_fails_to_recover_says_so_and_can_be_made_again_2() {
    a_start_that_fails(1);
}

#[test]
fn a_start_that_fails_to_recover_says_so_and_can_be_made_again_3() {
    a_start_that_fails(2);
}

/// The old index of the first original would fit a copy of the same size, with the
/// newest time of the original. It goes before the rename.
#[test]
fn a_copy_as_large_as_its_original_does_not_take_its_index() {
    let mut model = Model::new();
    let value = "x".repeat(120);
    let put = |model: &mut Model, key: &str| model.append(&[(key, Some(&value))]);
    put(&mut model, "a");
    put(&mut model, "b");
    model.roll();
    put(&mut model, "c");
    model.roll();
    put(&mut model, "a");
    put(&mut model, "d");
    model.roll();
    put(&mut model, "e");
    let size = model.lock().segments[0].size;
    let done = model.copy();
    done.compact(FIRST).unwrap();
    assert_eq!(done.lock().segments[0].size, size, "the sizes are no longer the same");

    for (n, model) in unfinished(&model, Stage::Renamed) {
        let dir = copy_of(model.dir.path());
        let started = PartitionLog::open(dir.path(), config()).unwrap();
        // Record `c`, at offset 2, is the newest of the copy.
        assert_eq!(started.timestamp_plan().find(102).unwrap(), Some((2, 102)), "{n}");
    }
}

/// A crash may leave a change to the folder that is not on disk yet: the rename of a
/// copy, or the removal of a list. A start makes it durable before it removes anything
/// because of it.
#[test]
fn a_start_syncs_the_folder_before_it_removes_anything_for_a_swap() {
    let mut with_files = 0;
    for stage in [Stage::Listed, Stage::Renamed] {
        for (n, model) in unfinished(&due(), stage) {
            // A swap that failed after its list was removed leaves nothing to act on.
            if !model
                .files()
                .keys()
                .any(|name| name.ends_with(".cleaned") || name.ends_with(".replaces"))
            {
                continue;
            }
            with_files += 1;
            let dir = copy_of(model.dir.path());
            let operations = Rc::new(RefCell::new(Vec::new()));
            let seen = operations.clone();
            fault::watch(move |event| {
                if let Event::Operation(kind) = event {
                    seen.borrow_mut().push(kind);
                }
            });
            PartitionLog::open(dir.path(), config()).unwrap();
            fault::unwatch();
            let operations = operations.borrow();
            let first = operations.iter().find(|&&kind| kind == "sync_dir" || kind == "remove");
            assert_eq!(first, Some(&"sync_dir"), "{stage:?} {n}: {operations:?}");
        }
    }
    assert!(with_files > 3, "{with_files}");
}

/// The rename may not be on disk, when it was the sync after it that failed. The pass
/// that goes on with the swap makes it durable before it removes what it replaced.
#[test]
fn finishing_a_swap_syncs_the_folder_before_it_removes_the_originals() {
    let mut with_originals = 0;
    for (n, model) in unfinished(&due(), Stage::Renamed) {
        let others = model.lock().cleaner.swap.as_ref().unwrap().others.clone();
        if !others.iter().any(|&base| segment_path(model.dir.path(), base).exists()) {
            continue;
        }
        with_originals += 1;
        let operations = Rc::new(RefCell::new(Vec::new()));
        let seen = operations.clone();
        fault::watch(move |event| {
            if let Event::Operation(kind) = event {
                seen.borrow_mut().push(kind);
            }
        });
        model.compact(LATER).unwrap();
        fault::unwatch();
        let operations = operations.borrow();
        let first = operations.iter().find(|&&kind| kind == "sync_dir" || kind == "remove");
        assert_eq!(first, Some(&"sync_dir"), "{n}: {operations:?}");
    }
    assert!(with_originals > 1, "{with_originals}");
}

// What goes on beside a pass.

/// Run a pass and call `at` once, before the `n`-th time a step takes the lock.
/// `None` when the pass takes it fewer times.
fn before_lock(model: &Model, n: usize, at: impl FnOnce() + 'static) -> Option<Result<Pass>> {
    let count = Rc::new(Cell::new(0));
    let at = RefCell::new(Some(at));
    let seen = count.clone();
    fault::watch(move |event| {
        if event == Event::Lock {
            seen.set(seen.get() + 1);
            if seen.get() == n
                && let Some(at) = at.take()
            {
                at();
            }
        }
    });
    let result = model.compact(LATER);
    fault::unwatch();
    (count.get() >= n).then_some(result)
}

#[test]
fn a_topic_deleted_and_made_again_during_a_pass_is_not_written_into() {
    let mut deleted = 0;
    for n in 1.. {
        let dir = tempfile::tempdir().unwrap();
        let registry = Arc::new(TopicRegistry::open(dir.path(), config()).unwrap());
        let topic = registry.create("t", 1, BTreeMap::new()).unwrap().unwrap();
        let partition = topic.partitions[0].clone();
        let append = |partition: &crate::topics::Partition, value: &str| {
            let entry = Entry {
                offset: 0,
                time: 100,
                key: Some("a".into()),
                value: Some(value.into()),
            };
            let data = batch_of(&[entry], None, 0);
            let batches = batch::split_and_validate(&data).unwrap();
            partition.log.lock().unwrap().append(&data, &batches).unwrap();
        };
        for value in ["1", "2", "3"] {
            append(&partition, value);
            partition.log.lock().unwrap().roll().unwrap();
        }
        append(&partition, "4");
        let count = Rc::new(Cell::new(0));
        let seen = count.clone();
        let again = registry.clone();
        let recreated = Rc::new(RefCell::new(None));
        let keep = recreated.clone();
        fault::watch(move |event| {
            if event == Event::Lock {
                seen.set(seen.get() + 1);
                if seen.get() == n {
                    again.delete("t").unwrap();
                    *keep.borrow_mut() = Some(again.create("t", 1, BTreeMap::new()).unwrap().unwrap());
                }
            }
        });
        let result = partition.compact(LATER, &AtomicBool::new(false));
        fault::unwatch();
        if count.get() < n {
            assert!(matches!(result, Ok(Pass::Done { .. })), "{result:?}");
            break;
        }
        assert_eq!(result.unwrap(), Pass::Deleted, "lock {n}");
        deleted += 1;
        let names: Vec<String> = std::fs::read_dir(dir.path().join("t-0"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, [format!("{:020}.log", 0)], "lock {n}");
        let new = recreated.borrow_mut().take().unwrap();
        assert_eq!(new.partitions[0].log.lock().unwrap().log_end_offset(), 0);
    }
    assert!(deleted > 8, "{deleted}");
}

/// The stop is told at each file operation in turn, shared out as the failures are.
fn a_pass_told_to_stop(part: usize) {
    let template = due();
    let mut stopped = 0;
    let mut after_a_swap = 0;
    for n in (part + 1..).step_by(PARTS) {
        let model = template.copy();
        let stop = Arc::new(AtomicBool::new(false));
        let tell = stop.clone();
        let count = Rc::new(Cell::new(0));
        let seen = count.clone();
        fault::watch(move |event| {
            if matches!(event, Event::Operation(_)) {
                seen.set(seen.get() + 1);
                if seen.get() == n {
                    tell.store(true, Ordering::SeqCst);
                }
            }
        });
        let before = model.files();
        let result = compact(&model.log, LATER, &stop).unwrap();
        fault::unwatch();
        if count.get() < n {
            break;
        }
        model.no_swap_left();
        model.check();
        if result == Pass::Stopped {
            stopped += 1;
            after_a_swap += usize::from(model.files() != before);
            model.check_against_a_start();
            assert!(matches!(model.compact(LATER), Ok(Pass::Done { .. })), "{n}");
            model.check();
        }
    }
    assert!(stopped > 3 && after_a_swap > 0, "{stopped} {after_a_swap}");
}

#[test]
fn a_pass_told_to_stop_ends_between_two_batches_and_a_later_one_finishes_1() {
    a_pass_told_to_stop(0);
}

#[test]
fn a_pass_told_to_stop_ends_between_two_batches_and_a_later_one_finishes_2() {
    a_pass_told_to_stop(1);
}

#[test]
fn a_pass_told_to_stop_ends_between_two_batches_and_a_later_one_finishes_3() {
    a_pass_told_to_stop(2);
}

/// A transaction that opens during a pass writes after everything the pass compacts,
/// also when its segment is sealed before the pass is done.
#[test]
fn a_transaction_that_opens_during_a_pass_changes_nothing_of_it() {
    let template = due();
    let mut opened = 0;
    for n in 1.. {
        let mut model = template.copy();
        let log = model.log.clone();
        let end = model.end();
        let during = entries_at(end, &[("a", Some("during"))]);
        let data = batch_of(&during, Some((Pid { id: 9, epoch: 0 }, 0)), 0);
        let data = batch::test_support::transactional(data.to_vec());
        // So that the segment of the open transaction is sealed and not the last one
        // before an empty segment.
        let after = entries_at(end + 1, &[("b", Some("after"))]);
        let plain = batch_of(&after, None, 0);
        let Some(result) = before_lock(&model, n, move || {
            let mut log = log.lock().unwrap();
            log.register_producer(9, 0);
            let batches = batch::split_and_validate(&data).unwrap();
            log.append(&data, &batches).unwrap();
            log.roll().unwrap();
            let batches = batch::split_and_validate(&plain).unwrap();
            log.append(&plain, &batches).unwrap();
        }) else {
            break;
        };
        assert!(matches!(result, Ok(Pass::Done { .. })), "lock {n}: {result:?}");
        opened += 1;
        model.written.extend(during);
        model.written.extend(after);
        model.end_written = end + 2;
        assert_eq!(model.lock().last_stable_offset(), end);
        model.check();
        model.check_against_a_start();
    }
    assert!(opened > 8, "{opened}");
}

#[test]
fn a_pass_told_to_stop_before_it_begins_reads_no_batch() {
    let model = sample();
    let reads = Rc::new(Cell::new(0));
    let seen = reads.clone();
    fault::watch(move |event| {
        if event == Event::Operation("read") {
            seen.set(seen.get() + 1);
        }
    });
    let result = compact(&model.log, FIRST, &AtomicBool::new(true)).unwrap();
    fault::unwatch();
    assert_eq!(result, Pass::Stopped);
    // How far earlier passes got, and nothing of the segments.
    assert_eq!(reads.get(), 1);
}

#[test]
fn a_swap_that_cannot_be_undone_when_a_pass_is_told_to_stop_is_an_error() {
    let mut model = due();
    let stop = Arc::new(AtomicBool::new(false));
    let told = stop.clone();
    // Stop once the copy is there, and fail the removal that undoes it.
    fault::watch(move |event| match event {
        Event::Operation("create") => told.store(true, Ordering::SeqCst),
        Event::Operation("remove") => fault::fail_at(1, false),
        _ => {}
    });
    let result = compact(&model.log, LATER, &stop);
    fault::unwatch();
    assert!(fault::clear(), "nothing failed");
    let error = format!("{:#}", result.unwrap_err());
    assert!(error.starts_with("undoing the swap failed"), "{error}");
    recovers(&mut model);
}

#[test]
fn a_reader_reads_on_while_files_are_swapped() {
    let model = sample();
    let before = model.read(0);
    // Planned on the old files.
    let (reading, by_time) = {
        let log = model.lock();
        (log.read_plan(0, 1 << 20, true, false).unwrap(), log.timestamp_plan())
    };
    let log = model.log.clone();
    let written = model.written.clone();
    let aborted = model.aborted.clone();
    let end = model.end();
    let reads = Rc::new(Cell::new(0));
    let seen = reads.clone();
    fault::watch(move |event| {
        if event == Event::Lock {
            let found = read(&log.lock().unwrap(), 0);
            check(&written, &aborted, false, &found, (0, end), (0, end)).unwrap();
            seen.set(seen.get() + 1);
        }
    });
    model.compact(LATER).unwrap();
    fault::unwatch();
    assert!(reads.get() > 8);
    let old = reading.execute().unwrap();
    assert!(!old.records.is_empty());
    assert_eq!(batch::parse_header(&old.records).unwrap().base_offset, before[0].offset);
    assert_eq!(by_time.find(0).unwrap(), Some((before[0].offset, before[0].time)));
}

#[test]
fn readers_and_writers_on_other_threads_go_on_during_passes() {
    let mut model = sample();
    let stop = Arc::new(AtomicBool::new(false));
    let reader = {
        let (log, stop) = (model.log.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut reads = 0;
            while !stop.load(Ordering::SeqCst) {
                let found = read(&log.lock().unwrap(), 0);
                // Rises, and never older than what was there.
                assert!(found.windows(2).all(|w| w[0].offset < w[1].offset));
                reads += 1;
            }
            reads
        })
    };
    let compacting = {
        let (log, stop) = (model.log.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                compact(&log, LATER, &AtomicBool::new(false)).unwrap();
            }
        })
    };
    for i in 0..100 {
        let key = format!("often-{}", i % 5);
        model.append(&[(&key, Some(&format!("{i}")))]);
    }
    stop.store(true, Ordering::SeqCst);
    assert!(reader.join().unwrap() > 0);
    compacting.join().unwrap();
    model.compact(LATER).unwrap();
    model.check();
    model.check_against_a_start();
}

/// A file that has been replaced is closed at once, so that it frees its room: a copy
/// needs room for one segment, not for all of them.
#[test]
fn what_a_swap_replaced_is_not_held_until_the_pass_ends() {
    let model = due();
    let originals: Vec<_> = model.lock().segments.iter().map(|s| Arc::downgrade(&s.file)).collect();
    let replaced = originals.len() - 2;
    let held = Rc::new(RefCell::new(Vec::new()));
    let seen = held.clone();
    fault::watch(move |event| {
        if event == Event::Lock {
            let alive = originals[..replaced].iter().filter(|f| f.upgrade().is_some()).count();
            seen.borrow_mut().push(alive);
        }
    });
    model.compact(LATER).unwrap();
    fault::unwatch();
    // Fewer as the swaps go, and none when the progress is stored.
    let held = held.borrow();
    assert_eq!(held.first(), Some(&replaced), "{held:?}");
    assert_eq!(held.last(), Some(&0), "{held:?}");
}

#[test]
fn one_pass_at_a_time() {
    let model = sample();
    let second = Rc::new(RefCell::new(None));
    let (keep, log) = (second.clone(), model.log.clone());
    before_lock(&model, 3, move || {
        let other = std::thread::spawn(move || compact(&log, LATER, &AtomicBool::new(false)));
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!other.is_finished(), "a second pass ran beside the first");
        *keep.borrow_mut() = Some(other);
    })
    .unwrap()
    .unwrap();
    second.borrow_mut().take().unwrap().join().unwrap().unwrap();
    model.check();
}

/// Retention deletes all but the segment being written, if it may.
fn expire_all(log: &Mutex<PartitionLog>) -> usize {
    let mut log = log.lock().unwrap();
    log.set_config(LogConfig {
        retention_ms: 1,
        ..config()
    });
    let removed = log.enforce_retention(super::super::now_ms()).unwrap();
    log.set_config(config());
    removed
}

/// After retention, what is left from the new start is still right.
fn check_from_the_start(model: &Model) {
    let (start, end, stable) = {
        let log = model.lock();
        (log.log_start_offset(), log.log_end_offset(), log.last_stable_offset())
    };
    let left = || model.written.iter().filter(|e| e.offset >= start).cloned();
    let (written, bounds): (Vec<Entry>, _) = (left().collect(), (start, end));
    check(&written, &model.aborted, false, &model.read(start), bounds, bounds).unwrap();
    let decided: Vec<Entry> = left().filter(|e| e.offset < stable).collect();
    check(&decided, &model.aborted, true, &model.committed(start), bounds, bounds).unwrap();
}

#[test]
fn retention_between_two_steps_ends_the_pass_or_leaves_the_swap_alone() {
    let mut overtaken = 0;
    for n in 1.. {
        let model = sample();
        let log = model.log.clone();
        let Some(result) = before_lock(&model, n, move || {
            expire_all(&log);
        }) else {
            break;
        };
        overtaken += usize::from(result.as_ref().is_ok_and(|p| *p == Pass::Overtaken));
        assert!(result.is_ok(), "lock {n}: {result:?}");
        model.no_swap_left();
        check_from_the_start(&model);
        model.check_against_a_start();
    }
    assert!(overtaken > 0);
}

#[test]
fn retention_leaves_the_files_of_an_unfinished_swap() {
    let template = due();
    for stage in [Stage::Listed, Stage::Renamed] {
        for (n, mut model) in unfinished(&template, stage) {
            let kept = model.lock().cleaner.swap.as_ref().unwrap().base;
            expire_all(&model.log);
            assert!(model.lock().log_start_offset() <= kept, "{stage:?} {n}");
            assert!(model.bases().contains(&kept), "{stage:?} {n}");
            model.compact(LATER).unwrap();
            model.no_swap_left();
            check_from_the_start(&model);
            model.reopen();
            check_from_the_start(&model);
        }
    }
}

// When a pass is due.

/// Change how `model`'s log decides what is due.
fn set(model: &Model, change: impl Fn(&mut LogConfig)) {
    let mut log = model.lock();
    let mut config = log.config().clone();
    change(&mut config);
    log.set_config(config);
}

fn due_at(model: &Model, now: i64) -> Option<f64> {
    super::due(&model.log, now).unwrap()
}

/// Two sealed segments of one record each, made at 100 and 101, and one record in the
/// segment being written.
fn two_sealed() -> Model {
    let mut model = Model::new();
    for value in ["1", "2"] {
        model.append(&[("a", Some(value))]);
        model.roll();
    }
    model.append(&[("b", Some("1"))]);
    model
}

#[test]
fn a_partition_is_due_when_more_than_the_ratio_of_it_waits() {
    let mut model = two_sealed();
    let ratio = |model: &Model, ratio| set(model, |c| c.min_cleanable_dirty_ratio = ratio);
    // All of it waits.
    assert_eq!(due_at(&model, FIRST), Some(1.0));
    for never in [1.0, f64::NAN] {
        ratio(&model, never);
        assert_eq!(due_at(&model, FIRST), None, "{never}");
    }
    ratio(&model, 0.0);
    model.compact(FIRST).unwrap();
    assert_eq!(due_at(&model, FIRST), None, "nothing waits");
    // More of it: the share that waits is what has not been compacted.
    model.append(&[("c", Some("1"))]);
    model.roll();
    model.append(&[("d", Some("1"))]);
    let share = due_at(&model, FIRST).unwrap();
    assert!(share > 0.0 && share < 1.0, "{share}");
    ratio(&model, share);
    assert_eq!(due_at(&model, FIRST), None, "it has to be above the ratio");
    ratio(&model, share - 0.01);
    assert_eq!(due_at(&model, FIRST), Some(share));
}

#[test]
fn only_what_may_be_compacted_makes_a_partition_due() {
    // The segment being written.
    let mut model = Model::new();
    set(&model, |c| c.min_cleanable_dirty_ratio = 0.0);
    model.append(&[("a", Some("1"))]);
    model.append(&[("a", Some("2"))]);
    assert_eq!(due_at(&model, LATER), None);
    // Records younger than the minimum lag: the newest of the first segment is from 100.
    let model = two_sealed();
    set(&model, |c| c.min_compaction_lag_ms = 50);
    assert_eq!(due_at(&model, 149), None);
    assert!(due_at(&model, 150).is_some());
    // From an open transaction on.
    let mut model = Model::new();
    model.send(7, &[("a", Some("1"))]);
    model.roll();
    model.append(&[("a", Some("2"))]);
    model.roll();
    model.append(&[("a", Some("3"))]);
    assert_eq!(due_at(&model, LATER), None);
    model.commit(7);
    assert!(due_at(&model, LATER).is_some());
}

#[test]
fn a_partition_with_an_old_enough_record_is_due_whatever_the_share() {
    let mut model = two_sealed();
    set(&model, |c| {
        c.min_cleanable_dirty_ratio = 1.0;
        c.max_compaction_lag_ms = 500;
    });
    // The oldest record is from 100.
    assert_eq!(due_at(&model, 600), None);
    assert!(due_at(&model, 601).is_some());
    // A segment loaded with its index has its first batch read for the time.
    model.reopen();
    set(&model, |c| {
        c.min_cleanable_dirty_ratio = 1.0;
        c.max_compaction_lag_ms = 500;
    });
    assert_eq!(due_at(&model, 600), None);
    assert!(due_at(&model, 601).is_some());
    model.compact(601).unwrap();
    assert_eq!(due_at(&model, LATER), None, "what is compacted is not waiting");
}

#[test]
fn a_log_that_takes_no_writes_or_is_gone_is_not_due() {
    let model = two_sealed();
    assert!(due_at(&model, FIRST).is_some());
    model.lock().close();
    assert_eq!(due_at(&model, FIRST), None);
    let model = two_sealed();
    model.lock().break_writes();
    assert!(model.lock().write_marker(1, 0, true).is_err());
    assert_eq!(due_at(&model, FIRST), None);
}

#[test]
fn a_swap_undone_without_its_index_does_not_hold_retention_back() {
    let model = due();
    let first = model.bases()[0];
    let index = model.dir.path().join(format!("{first:020}.index"));
    let dir = model.dir.path().to_path_buf();
    let (at, mut failed) = (index.clone(), false);
    // At the rename of the first copy over its original: fail it, and put a directory
    // where undoing the swap writes the index again.
    fault::watch(move |event| {
        let has = |extension: &str| {
            std::fs::read_dir(&dir)
                .unwrap()
                .any(|f| f.unwrap().path().extension().is_some_and(|e| e == extension))
        };
        if !failed && event == Event::Operation("rename") && has("replaces") && !at.exists() {
            failed = true;
            std::fs::create_dir(&at).unwrap();
            fault::fail_at(1, false);
        }
    });
    let result = model.compact(LATER);
    fault::unwatch();
    assert!(fault::clear(), "nothing failed");
    let error = format!("{:#}", result.unwrap_err());
    assert!(error.contains("undoing the swap failed too"), "{error}");
    // As a full disk leaves it: no index.
    std::fs::remove_dir(&index).unwrap();
    let started = model.copy();
    let before = model.read(0);
    // No pass has run again.
    assert!(expire_all(&model.log) > 0, "retention is held back");
    model.no_swap_left();

    assert!(started.dir.path().join(index.file_name().unwrap()).is_file());
    assert_eq!(started.read(0), before);
    started.check();
    check_from_the_start(&model);
}
