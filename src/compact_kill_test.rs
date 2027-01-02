//! A broker whose background task compacts again and again is killed with SIGKILL, at
//! each step of a swap, during the recovery at a start, and at random, while one producer
//! writes. In most runs another writes the same keys in transactions that commit and
//! abort. That one is a process of its own and is killed too. In the end the log must agree with a plain copy
//! of everything that was acknowledged: the latest committed value of every key is
//! there, no older value is read after a newer one, a deleted key has not come back, a
//! committed reader sees no aborted record, offsets and times are as they were, and the
//! log starts and ends where it did. librdkafka and the wire client both read it at the
//! end, and a committed reader reads it all along, between the kills.
//!
//! The processes and the crash points are those of `kill_test`. The producer is
//! idempotent and sends a batch again until it is answered, so every record it writes
//! was acknowledged. The transactional one writes down each record it was answered for,
//! and each transaction it committed. A record it was not answered for is of a
//! transaction it never committed, and says so in its value.

use crate::batch::{self, BatchHeader};
use crate::crash_logs::{self, CrashDir};
use crate::kill_test::Process;
use crate::log::{now_ms, write_atomically};
use crate::records;
use crate::wire::{Client, NO_PID, Pid, error_name};
use crate::{BrokerConfig, Listener};
use bytes::{Bytes, BytesMut};
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

const TOPIC: &str = "compacted";
/// How many records are written before the first broker that compacts starts, so that
/// its first swaps merge several segments.
const BEFORE_THE_FIRST_PASS: i64 = 90;
/// How often the broker compacts when it is to be killed at a step of a swap.
const AT_A_STEP: u64 = 500;
/// And when it is killed at random: as often as it can, so that a kill finds it at it.
const AT_RANDOM: u64 = 3;

/// One record, as it was acknowledged or read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub offset: i64,
    pub time: i64,
    pub key: Option<String>,
    /// `None` is a delete.
    pub value: Option<String>,
}

/// What a compacted log may read, given everything that was written to it. `aborted`
/// holds the offsets of the records of aborted transactions: a `committed` reader sees
/// none of them, and another may see them until they are compacted away.
pub(crate) fn check(
    written: &[Entry],
    aborted: &HashSet<i64>,
    committed: bool,
    read: &[Entry],
    bounds: (i64, i64),
    expected: (i64, i64),
) -> Result<(), String> {
    if bounds != expected {
        return Err(format!("the log runs from {bounds:?}, not {expected:?}"));
    }
    let by_offset: HashMap<i64, &Entry> = written.iter().map(|e| (e.offset, e)).collect();
    let mut last = -1;
    for entry in read {
        if entry.offset <= last {
            return Err(format!("offset {} is read after {last}", entry.offset));
        }
        last = entry.offset;
        if by_offset.get(&entry.offset) != Some(&entry) {
            return Err(format!("{entry:?} was never written so"));
        }
        if committed && aborted.contains(&entry.offset) {
            return Err(format!("an aborted record is shown: {entry:?}"));
        }
    }
    let stays = || written.iter().filter(|e| !aborted.contains(&e.offset));
    let latest: BTreeMap<&str, &Entry> = stays().filter_map(|e| e.key.as_deref().map(|k| (k, e))).collect();
    for (key, latest) in latest {
        let found: Vec<&Entry> = read
            .iter()
            .filter(|e| e.key.as_deref() == Some(key) && !aborted.contains(&e.offset))
            .collect();
        let there = found.iter().any(|e| e.offset == latest.offset);
        if latest.value.is_some() && !there {
            return Err(format!("the latest value of {key} is gone: {latest:?}"));
        }
        if latest.value.is_none() && !there && !found.is_empty() {
            return Err(format!("the deleted key {key} has come back: {found:?}"));
        }
    }
    for entry in stays().filter(|e| e.key.is_none()) {
        if !read.contains(entry) {
            return Err(format!("a record without a key is gone: {entry:?}"));
        }
    }
    Ok(())
}

/// The records of a data batch.
pub(crate) fn entries_of(data: &[u8]) -> Vec<Entry> {
    let text = |b: Bytes| String::from_utf8(b.to_vec()).unwrap();
    crate::compacted::decode(data)
        .into_iter()
        .map(|r| Entry {
            offset: r.offset,
            time: r.timestamp,
            key: r.key.map(text),
            value: r.value.map(text),
        })
        .collect()
}

/// The batches of what one read returned.
pub(crate) fn split(mut records: &[u8]) -> Vec<(BatchHeader, Vec<u8>)> {
    let mut out = Vec::new();
    while !records.is_empty() {
        let header = batch::parse_header(records).unwrap();
        let (one, rest) = records.split_at(header.size);
        out.push((header, one.to_vec()));
        records = rest;
    }
    out
}

/// What the Java client shows a reader of one answer to a fetch: it drops what a listed
/// producer wrote from the listed offset on, until its abort marker. `aborted` holds the
/// producer ID and first offset of each, and is empty for a reader of everything.
pub(crate) fn shown(records: &[u8], aborted: &[(i64, i64)]) -> Vec<Entry> {
    let mut aborted: Vec<_> = aborted.iter().map(|&(producer, first)| (first, producer)).collect();
    aborted.sort_unstable();
    let mut next = aborted.into_iter().peekable();
    let mut dropping = HashSet::new();
    let mut out = Vec::new();
    for (header, data) in split(records) {
        while let Some((_, producer)) = next.next_if(|a| a.0 <= header.last_offset()) {
            dropping.insert(producer);
        }
        if header.is_control() {
            if !batch::marker_commits(&data).unwrap() {
                dropping.remove(&header.producer_id);
            }
        } else if !(header.is_transactional() && dropping.contains(&header.producer_id)) {
            out.extend(entries_of(&data));
        }
    }
    out
}

/// A batch of `entries`, which have no offsets yet, from `producer` or from none.
pub(crate) fn batch_of(entries: &[Entry], producer: Option<(Pid, i32)>, codec: i16) -> Bytes {
    let records: Vec<Record> = entries
        .iter()
        .enumerate()
        .map(|(i, e)| Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: producer.map_or(-1, |p| p.0.id),
            producer_epoch: producer.map_or(-1, |p| p.0.epoch),
            timestamp_type: TimestampType::Creation,
            offset: i as i64,
            // The encoder keeps records in one batch while offset minus sequence stays.
            sequence: producer.map_or(-1, |p| p.1) + i as i32,
            timestamp: e.time,
            key: e.key.clone().map(Bytes::from),
            value: e.value.clone().map(Bytes::from),
            headers: Default::default(),
            delete_horizon: false,
        })
        .collect();
    let mut plain = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut plain, records.iter(), &options).unwrap();
    // Compress as the broker does, which has every codec.
    let mut out = plain[..batch::HEADER_LEN].to_vec();
    out.extend_from_slice(&records::pack(plain[batch::HEADER_LEN..].to_vec(), codec).unwrap());
    let length = (out.len() - batch::LOG_OVERHEAD) as i32;
    out[8..12].copy_from_slice(&length.to_be_bytes());
    out[21..23].copy_from_slice(&codec.to_be_bytes());
    let crc = crc32c::crc32c(&out[21..]);
    out[17..21].copy_from_slice(&crc.to_be_bytes());
    let header: BatchHeader = batch::parse_header(&out).unwrap();
    assert_eq!(header.record_count as usize, entries.len());
    Bytes::from(out)
}

#[test]
fn the_check_notices_what_is_wrong() {
    let entry = |offset, key: &str, value: Option<&str>| Entry {
        offset,
        time: 100 + offset,
        key: (!key.is_empty()).then(|| key.into()),
        value: value.map(Into::into),
    };
    let written = [
        entry(0, "a", Some("1")),
        entry(1, "b", Some("1")),
        entry(2, "", Some("no key")),
        entry(3, "a", Some("2")),
        entry(4, "b", None),
        entry(5, "c", Some("1")),
    ];
    let bounds = (0, 6);
    let read = |offsets: &[usize]| -> Vec<Entry> { offsets.iter().map(|&i| written[i].clone()).collect() };
    let none = HashSet::new();
    let good = |read: &[Entry]| check(&written, &none, true, read, bounds, bounds);
    // Not compacted, compacted, and compacted after the delete's time.
    good(&read(&[0, 1, 2, 3, 4, 5])).unwrap();
    good(&read(&[2, 3, 4, 5])).unwrap();
    good(&read(&[2, 3, 5])).unwrap();

    let moved = |change: fn(&mut Entry)| {
        let mut entries = read(&[2, 3, 4, 5]);
        change(&mut entries[1]);
        entries
    };
    for (what, bad) in [
        ("the latest value lost", read(&[2, 4, 5])),
        ("an older value left instead of the latest", read(&[0, 2, 4, 5])),
        ("an older value after a newer one", read(&[2, 3, 0, 4, 5])),
        ("a record twice", read(&[2, 3, 3, 4, 5])),
        ("a deleted key back", read(&[1, 2, 3, 5])),
        ("a record without a key gone", read(&[3, 4, 5])),
        ("another offset", moved(|e| e.offset = 2)),
        ("another time", moved(|e| e.time += 1)),
        ("another value", moved(|e| e.value = Some("3".into()))),
    ] {
        assert!(good(&bad).is_err(), "{what}");
    }
    let all = read(&[2, 3, 4, 5]);
    assert!(
        check(&written, &none, true, &all, (1, 6), bounds).is_err(),
        "another start"
    );
    assert!(
        check(&written, &none, true, &all, (0, 5), bounds).is_err(),
        "another end"
    );

    // The same log when the transactions of offsets 3 and 2 were aborted.
    let aborted = HashSet::from([2, 3]);
    let committed = |read: &[Entry]| check(&written, &aborted, true, read, bounds, bounds);
    let uncommitted = |read: &[Entry]| check(&written, &aborted, false, read, bounds, bounds);
    // Compacted: the record of `a` before the aborted one is its latest.
    committed(&read(&[0, 4, 5])).unwrap();
    uncommitted(&read(&[0, 2, 3, 4, 5])).unwrap();
    uncommitted(&read(&[0, 4, 5])).unwrap();
    for (what, bad) in [
        ("an aborted record shown", read(&[0, 3, 4, 5])),
        ("an aborted record without a key shown", read(&[0, 2, 4, 5])),
        ("a committed record lost for an aborted one", read(&[4, 5])),
        ("a committed record missing", read(&[0, 4])),
        ("an old value back", read(&[0, 1, 5])),
    ] {
        assert!(committed(&bad).is_err(), "{what}");
    }
    assert!(
        uncommitted(&read(&[3, 4, 5])).is_err(),
        "a committed record lost for an aborted one"
    );
}

fn config(dir: &Path) -> BrokerConfig {
    let listener: Listener = "127.0.0.1:0=127.0.0.1:0".parse().unwrap();
    let mut config = BrokerConfig::new(dir.join("data"), vec![listener]);
    // A few batches to a segment, and deletes that go soon.
    config.log.segment_bytes = 600;
    config.log.delete_retention_ms = 50;
    config.log.retention_ms = -1;
    // Only the brokers that are killed compact.
    config.compaction_check_interval = Duration::from_secs(3600);
    config
}

const TRANSACTIONAL_ID: &str = "compacting";
/// Every this many transactions, one is aborted on purpose.
const ABORT_EVERY: u64 = 3;

/// What the transactional client writes down as it goes.
#[derive(Serialize, Deserialize)]
enum Line {
    Wrote { transaction: u64, entries: Vec<Entry> },
    Committed(u64),
}

/// A transaction whose records are all written down, and whose commit may or may not
/// have happened.
#[derive(Serialize, Deserialize)]
struct Pending {
    transaction: u64,
    producer_id: i64,
    epoch: i16,
}

fn journal(dir: &Path, line: &Line) {
    let mut data = serde_json::to_vec(line).unwrap();
    data.push(b'\n');
    let file = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(dir.join("journal"));
    file.unwrap().write_all(&data).unwrap();
}

/// A number no transaction has had, so that a record tells which one it is of.
fn next_transaction(dir: &Path) -> u64 {
    let path = dir.join("transaction");
    let last = std::fs::read_to_string(&path).map_or(0, |s| s.parse().unwrap());
    write_atomically(&path, (last + 1u64).to_string().as_bytes()).unwrap();
    last + 1
}

/// The records of one batch of `transaction`, with keys the other producer writes too.
fn transaction_batch(transaction: u64, batch: u64) -> Vec<Entry> {
    let time = now_ms();
    (0..2)
        .map(|i| {
            let at = transaction * 7 + batch * 2 + i;
            let key = match i {
                0 => Some(format!("often-{}", at % 4)),
                // A key that one committed transaction writes, and after it only one
                // that aborts: were that one taken for its latest, the value would go.
                _ if batch == 0 && transaction % ABORT_EVERY == ABORT_EVERY - 1 => {
                    Some(format!("guarded-{transaction}"))
                }
                _ if batch == 0 && transaction.is_multiple_of(ABORT_EVERY) => {
                    Some(format!("guarded-{}", transaction - 1))
                }
                _ => Some(format!("seldom-{}", at % 13)),
            };
            let delete = i == 1 && key.is_some() && transaction.is_multiple_of(7);
            Entry {
                offset: 0,
                time,
                key,
                value: (!delete).then(|| format!("in-{transaction}-{batch}-{i}")),
            }
        })
        .collect()
}

/// Write in transactions until the file `stop` appears.
pub(crate) async fn transactor(dir: &Path) {
    let address = std::fs::read_to_string(dir.join("address")).unwrap();
    let mut client = Client::connect(&address).await;
    // First the commit a crash may have interrupted, with no InitProducerId before it.
    let waiting = dir.join("pending");
    if let Ok(data) = std::fs::read(&waiting) {
        let pending: Pending = serde_json::from_slice(&data).unwrap();
        let pid = Pid {
            id: pending.producer_id,
            epoch: pending.epoch,
        };
        let code = client.end(3, TRANSACTIONAL_ID, pid, true).await;
        assert_eq!(error_name(code), "OK");
        journal(dir, &Line::Committed(pending.transaction));
        std::fs::remove_file(&waiting).unwrap();
    }
    // This aborts the transaction a kill left open.
    let (code, pid) = client.init(4, TRANSACTIONAL_ID, 60_000, NO_PID).await;
    assert_eq!(error_name(code), "OK");
    let mut sequence = 0;
    while !dir.join("stop").exists() {
        let transaction = next_transaction(dir);
        assert_eq!(client.add(3, TRANSACTIONAL_ID, pid, TOPIC, &[0]).await, 0);
        for batch in 0..1 + transaction % 3 {
            let mut entries = transaction_batch(transaction, batch);
            let codec = (transaction % 5) as i16;
            let records = batch_of(&entries, Some((pid, sequence)), codec).to_vec();
            let records = Bytes::from(batch::test_support::transactional(records));
            let (code, base) = client.produce(9, Some(TRANSACTIONAL_ID), TOPIC, 0, records).await;
            assert_eq!(error_name(code), "OK");
            for (i, entry) in entries.iter_mut().enumerate() {
                entry.offset = base + i as i64;
            }
            sequence += entries.len() as i32;
            journal(dir, &Line::Wrote { transaction, entries });
        }
        if transaction.is_multiple_of(ABORT_EVERY) {
            let code = client.end(3, TRANSACTIONAL_ID, pid, false).await;
            assert_eq!(error_name(code), "OK");
            continue;
        }
        let pending = Pending {
            transaction,
            producer_id: pid.id,
            epoch: pid.epoch,
        };
        write_atomically(&waiting, &serde_json::to_vec(&pending).unwrap()).unwrap();
        let code = client.end(3, TRANSACTIONAL_ID, pid, true).await;
        assert_eq!(error_name(code), "OK");
        journal(dir, &Line::Committed(transaction));
        std::fs::remove_file(&waiting).unwrap();
    }
}

/// The broker of these tests. Its own task compacts, as often as the file `interval`
/// says.
pub(crate) async fn broker(dir: &Path) {
    let interval = std::fs::read_to_string(dir.join("interval")).unwrap();
    let mut config = config(dir);
    config.compaction_check_interval = Duration::from_millis(interval.parse().unwrap());
    let running = crate::start(config).await.unwrap();
    let address = running.local_addrs()[0].to_string();
    write_atomically(&dir.join("address"), address.as_bytes()).unwrap();
    std::future::pending::<()>().await;
}

/// The broker process, and the producer that writes to it from this one.
struct Load {
    dir: CrashDir,
    broker: Process,
    /// What to tell the brokers that start after a kill, in turn.
    next_kills: Vec<&'static str>,
    kills: usize,
    /// Whether a kill left the list of a swap that merges segments.
    merging_swap_left: bool,
    client: Option<Client>,
    /// The transactional client, in the runs that have one.
    transactor: Option<Process>,
    /// How many brokers had died when the transactional client started.
    transactor_start: usize,
    transactor_kills: usize,
    producer: Pid,
    sequence: i32,
    batches: i64,
    written: Vec<Entry>,
    /// Everything a committed reader was shown while brokers and clients died.
    seen: BTreeMap<i64, Entry>,
}

/// One batch, of keys that are written again and again, deletes, and now and then a
/// key written once or a record without a key. Most records are soon superseded, so
/// that the copies of several segments fit into one.
fn next_batch(n: i64) -> Vec<Entry> {
    let time = now_ms();
    (0..3)
        .map(|i| {
            let at = n * 3 + i;
            let key = match i {
                0 => Some(format!("often-{}", at % 4)),
                1 => Some(format!("seldom-{}", n % 13)),
                _ if n % 5 == 0 => Some(format!("fifth-{}", n % 7)),
                _ if n % 4 == 1 => Some(format!("once-{at}")),
                _ => Some(format!("often-{}", (at + 1) % 4)),
            };
            // The seldom written keys are deleted on some of their turns.
            let delete = i == 1 && n % 3 == 0;
            Entry {
                offset: 0,
                time,
                key,
                value: (!delete).then(|| format!("value-{at}")),
            }
        })
        .collect()
}

fn start_broker(dir: &Path, kill_at: Option<&str>) -> Process {
    let address = dir.join("address");
    let _ = std::fs::remove_file(&address);
    let mut broker = Process::start("compact-broker", dir, kill_at);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !address.exists() {
        // It may be told to die while it recovers, before it is ready.
        if broker.ended().is_some() {
            break;
        }
        assert!(Instant::now() < deadline, "no broker");
        std::thread::sleep(Duration::from_millis(5));
    }
    broker
}

impl Load {
    /// `kills` are the steps at which the brokers die, one after another, and `interval`
    /// is how often they compact.
    async fn start(kills: &[&'static str], interval: u64, transactions: bool) -> Load {
        let dir = CrashDir::new();
        std::fs::write(dir.path().join("interval"), interval.to_string()).unwrap();
        let mut written = Vec::new();
        let (mut sequence, mut batches) = (0, 0);
        let producer = {
            let running = crate::start(config(dir.path())).await.unwrap();
            let mut client = Client::connect(running.local_addrs()[0]).await;
            let settings = [
                ("cleanup.policy", Some("compact")),
                ("min.cleanable.dirty.ratio", Some("0.01")),
            ];
            let created = client.create_with(7, TOPIC, &settings, false).await;
            assert_eq!(error_name(created.error_code), "OK");
            let producer = client.init_idempotent().await;
            while (written.len() as i64) < BEFORE_THE_FIRST_PASS {
                let mut entries = next_batch(batches);
                let records = batch_of(&entries, Some((producer, sequence)), 0);
                let (code, base) = client.produce(9, None, TOPIC, 0, records).await;
                assert_eq!(error_name(code), "OK");
                for (i, entry) in entries.iter_mut().enumerate() {
                    entry.offset = base + i as i64;
                }
                sequence += entries.len() as i32;
                batches += 1;
                written.append(&mut entries);
            }
            running.shutdown().await;
            producer
        };
        let mut next_kills = kills.to_vec();
        let first = (!next_kills.is_empty()).then(|| next_kills.remove(0));
        let broker = start_broker(dir.path(), first);
        let transactor = transactions.then(|| Process::start("compact-transactor", dir.path(), None));
        Load {
            dir,
            broker,
            next_kills,
            kills: 0,
            merging_swap_left: false,
            client: None,
            transactor,
            transactor_start: 0,
            transactor_kills: 0,
            producer,
            sequence,
            batches,
            written,
            seen: BTreeMap::new(),
        }
    }

    /// Start again whatever has been killed, and the transactional client when it has
    /// lost its broker.
    fn revive(&mut self) {
        self.revive_broker();
        let Some(killed) = self.transactor.as_mut().and_then(Process::ended) else {
            return;
        };
        if !killed && self.transactor_start == self.kills {
            // The broker may be on its way down.
            std::thread::sleep(Duration::from_millis(200));
            assert!(self.broker.ended().is_some(), "the transactional client failed");
            self.revive_broker();
        }
        self.transactor_kills += usize::from(killed);
        self.transactor_start = self.kills;
        self.transactor = Some(Process::start("compact-transactor", self.dir.path(), None));
    }

    fn revive_broker(&mut self) {
        while let Some(killed) = self.broker.ended() {
            assert!(killed, "the broker failed");
            self.kills += 1;
            self.client = None;
            let partition = self.dir.path().join("data").join(format!("{TOPIC}-0"));
            for file in std::fs::read_dir(partition).unwrap() {
                let path = file.unwrap().path();
                if path.extension().is_some_and(|e| e == "replaces") {
                    self.merging_swap_left |= std::fs::read(path).unwrap() != b"[]";
                }
            }
            let next = (!self.next_kills.is_empty()).then(|| self.next_kills.remove(0));
            self.broker = start_broker(self.dir.path(), next);
        }
    }

    async fn client(&mut self) -> Option<&mut Client> {
        if self.client.is_none() {
            let address = std::fs::read_to_string(self.dir.path().join("address")).ok()?;
            self.client = Client::try_connect(&address).await.ok();
        }
        self.client.as_mut()
    }

    /// Write one batch, over as many brokers as it takes.
    async fn write(&mut self) {
        let mut entries = next_batch(self.batches);
        let records = batch_of(&entries, Some((self.producer, self.sequence)), 0);
        let deadline = Instant::now() + Duration::from_secs(120);
        let base = loop {
            assert!(Instant::now() < deadline, "no answer");
            self.revive();
            let answer = match self.client().await {
                Some(client) => client.try_produce(9, None, TOPIC, 0, records.clone()).await,
                None => None,
            };
            match answer {
                Some((code, base)) => {
                    assert_eq!(error_name(code), "OK");
                    break base;
                }
                None => {
                    self.client = None;
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        };
        for (i, entry) in entries.iter_mut().enumerate() {
            entry.offset = base + i as i64;
        }
        // A batch sent again keeps the offset it was first given.
        assert!(
            self.written.last().is_none_or(|last| last.offset < base),
            "written twice"
        );
        self.written.append(&mut entries);
        self.sequence += 3;
        self.batches += 1;
        if self.batches % 5 == 0 {
            self.read_along().await;
        }
    }

    /// Read what is committed, unless the broker dies on the way.
    async fn read_along(&mut self) {
        let Some(client) = self.client().await else { return };
        let Some(read) = wire_read(client, 1).await else {
            self.client = None;
            return;
        };
        for entry in read {
            let first = self.seen.entry(entry.offset).or_insert_with(|| entry.clone());
            assert_eq!(*first, entry, "an offset has changed");
        }
    }

    /// How many transactions the transactional client has started.
    fn transactions(&self) -> u64 {
        std::fs::read_to_string(self.dir.path().join("transaction")).map_or(0, |s| s.parse().unwrap())
    }

    /// Let the transactional client end the transaction it is in.
    fn stop_transactor(&mut self) {
        if self.transactor.is_none() {
            return;
        }
        std::fs::write(self.dir.path().join("stop"), b"").unwrap();
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            match self.transactor.as_mut().unwrap().0.try_wait().unwrap() {
                Some(status) if status.success() && !self.dir.path().join("pending").exists() => return,
                Some(_) => self.revive(),
                None => {}
            }
            assert!(Instant::now() < deadline, "did not stop");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Check what readers see after one more start.
    async fn finish(mut self) {
        self.revive();
        assert_eq!(self.next_kills, Vec::<&str>::new(), "a kill never happened");
        self.stop_transactor();
        drop(self.broker);
        let broker = start_broker(self.dir.path(), None);
        let address = std::fs::read_to_string(self.dir.path().join("address")).unwrap();
        let end = Client::connect(&address).await.list_offset(2, TOPIC, 0, -1, 0).await.1;
        drop(broker);

        // Everything acknowledged, and which of it was aborted.
        let mut written = self.written.clone();
        let mut committed = HashSet::new();
        let mut in_transactions = Vec::new();
        let transactions = self.transactor.is_some();
        for line in std::fs::read_to_string(self.dir.path().join("journal"))
            .unwrap_or_default()
            .lines()
        {
            match serde_json::from_str(line).unwrap() {
                Line::Wrote { transaction, entries } => in_transactions.push((transaction, entries)),
                Line::Committed(transaction) => {
                    committed.insert(transaction);
                }
            }
        }
        let mut aborted = HashSet::new();
        for (transaction, entries) in &in_transactions {
            if !committed.contains(transaction) {
                aborted.extend(entries.iter().map(|e| e.offset));
            }
            written.extend(entries.iter().cloned());
        }
        assert!(
            !transactions || committed.len() > 5 && !aborted.is_empty(),
            "{}",
            committed.len()
        );
        // No pass of the brokers that were killed failed.
        assert!(!crash_logs::read(self.dir.path(), "compact-broker").contains("compaction failed"));

        // A broker that does not compact, so that every reader sees the same log, and one
        // more aborted record that is there to be seen.
        let running = crate::start(config(self.dir.path())).await.unwrap();
        let address = running.local_addrs()[0].to_string();
        let mut client = Client::connect(&address).await;
        let mut end_of_log = end;
        if transactions {
            let late = [Entry {
                offset: end,
                time: now_ms(),
                key: Some("often-0".into()),
                value: Some("in-0-late".into()),
            }];
            let (code, pid) = client.init(4, "late", 60_000, NO_PID).await;
            assert_eq!(error_name(code), "OK");
            assert_eq!(client.add(3, "late", pid, TOPIC, &[0]).await, 0);
            let records = batch::test_support::transactional(batch_of(&late, Some((pid, 0)), 0).to_vec());
            let (code, base) = client.produce(9, Some("late"), TOPIC, 0, records.into()).await;
            assert_eq!((error_name(code), base), ("OK".into(), end));
            assert_eq!(client.end(3, "late", pid, false).await, 0);
            client.await_stable(TOPIC, 0, end + 2).await;
            aborted.insert(end);
            written.extend(late);
            end_of_log = end + 2;
        }
        written.sort_by_key(|e| e.offset);
        let bounds = (0, end_of_log);

        let librdkafka = |isolation: &'static str| {
            let address = address.clone();
            tokio::task::spawn_blocking(move || read(&address, isolation))
        };
        let (read_committed, committed_bounds) = librdkafka("read_committed").await.unwrap();
        let (read_uncommitted, uncommitted_bounds) = librdkafka("read_uncommitted").await.unwrap();
        assert_eq!((committed_bounds, uncommitted_bounds), (bounds, bounds));
        assert_eq!(wire_read(&mut client, 1).await.unwrap(), read_committed, "committed");
        assert_eq!(
            wire_read(&mut client, 0).await.unwrap(),
            read_uncommitted,
            "uncommitted"
        );

        check(&written, &aborted, true, &read_committed, bounds, bounds).unwrap();
        // A reader of everything may also see what the transactional client was killed
        // before it was answered for, which it never committed.
        let acknowledged: HashSet<i64> = written.iter().map(|e| e.offset).collect();
        let everything: Vec<Entry> = read_uncommitted
            .into_iter()
            .filter(|e| {
                let never_committed = e
                    .value
                    .as_deref()
                    .and_then(|v| v.strip_prefix("in-")?.split('-').next()?.parse().ok())
                    .is_some_and(|t: u64| !committed.contains(&t));
                acknowledged.contains(&e.offset) || !never_committed
            })
            .collect();
        check(&written, &aborted, false, &everything, bounds, bounds).unwrap();
        // While the log changed, a committed reader was shown only what was committed.
        let by_offset: HashMap<i64, &Entry> = written.iter().map(|e| (e.offset, e)).collect();
        assert!(!self.seen.is_empty(), "nothing was read along");
        for entry in self.seen.values() {
            assert_eq!(by_offset.get(&entry.offset), Some(&entry), "never written so");
            assert!(
                !aborted.contains(&entry.offset),
                "an aborted record was shown: {entry:?}"
            );
        }
        // The check does notice an aborted record that is shown.
        if transactions {
            let noticed = check(&written, &aborted, true, &everything, bounds, bounds);
            assert!(noticed.unwrap_err().contains("aborted record is shown"));
        }
        // Compaction did its part, on aborted records too.
        assert!(everything.len() < written.len(), "nothing was compacted");
        let left: HashSet<i64> = everything.iter().map(|e| e.offset).collect();
        assert!(
            !transactions || aborted.iter().any(|o| !left.contains(o)),
            "no aborted record went"
        );
        running.shutdown().await;
    }
}

/// Everything in the partition as the wire client reads it, with the Java client's rule
/// for aborted transactions. Isolation level 1 reads committed records only.
async fn wire_read(client: &mut Client, isolation: i8) -> Option<Vec<Entry>> {
    let mut out = Vec::new();
    let mut offset = 0;
    loop {
        let answer = client.fetch_partition(11, TOPIC, 0, offset, isolation).await?;
        let records = answer.records.unwrap_or_default();
        let Some((last, _)) = split(&records).pop() else {
            return Some(out);
        };
        let aborted = answer.aborted_transactions.iter().flatten();
        let aborted: Vec<_> = aborted.map(|a| (a.producer_id.0, a.first_offset)).collect();
        out.extend(shown(&records, &aborted));
        offset = last.last_offset() + 1;
    }
}

/// Everything in the partition as librdkafka reads it, and where the log starts and ends.
fn read(address: &str, isolation: &str) -> (Vec<Entry>, (i64, i64)) {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", address)
        .set("group.id", "reader")
        .set("isolation.level", isolation)
        .set("check.crcs", "true")
        .set("enable.partition.eof", "true")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(TOPIC, 0, Offset::Beginning).unwrap();
    consumer.assign(&assignment).unwrap();
    let bounds = consumer.fetch_watermarks(TOPIC, 0, Duration::from_secs(30)).unwrap();
    let mut entries = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        assert!(Instant::now() < deadline, "no end of the partition");
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => entries.push(Entry {
                offset: m.offset(),
                time: m.timestamp().to_millis().unwrap(),
                key: m.key().map(text),
                value: m.payload().map(text),
            }),
            Some(Err(KafkaError::PartitionEOF(_))) => return (entries, bounds),
            Some(Err(e)) => panic!("{e}"),
            None => {}
        }
    }
}

const BATCHES: i64 = 60;
const TRANSACTIONS: u64 = 20;

/// Let the brokers die at `kills`, in turn, while writing, and check the log.
async fn killed_at(kills: &[&'static str]) {
    let mut load = Load::start(kills, AT_A_STEP, true).await;
    let deadline = Instant::now() + Duration::from_secs(120);
    let enough = load.batches + BATCHES;
    while load.batches < enough || load.kills < kills.len() || load.transactions() < TRANSACTIONS {
        assert!(Instant::now() < deadline, "no kill at {kills:?}, {} made", load.kills);
        load.write().await;
    }
    // A swap of one segment has nothing to lose by being taken for finished.
    let listed = ["CompactListed:", "CompactIndexRemoved:", "CompactRenamed:"];
    if listed.iter().any(|step| kills[0].starts_with(step)) {
        assert!(load.merging_swap_left, "the kill left no merging swap");
    }
    load.finish().await;
}

#[tokio::test]
async fn killed_after_the_copy() {
    killed_at(&["CompactCopied:1"]).await;
}

#[tokio::test]
async fn killed_after_the_list() {
    killed_at(&["CompactListed:1"]).await;
}

#[tokio::test]
async fn killed_after_the_index_is_removed() {
    killed_at(&["CompactIndexRemoved:1"]).await;
}

#[tokio::test]
async fn killed_after_the_rename() {
    killed_at(&["CompactRenamed:1"]).await;
}

#[tokio::test]
async fn killed_after_the_originals_are_removed() {
    killed_at(&["CompactOriginalsRemoved:1"]).await;
}

#[tokio::test]
async fn killed_after_the_list_is_removed() {
    killed_at(&["CompactListRemoved:1"]).await;
}

#[tokio::test]
async fn killed_after_the_index_is_written() {
    killed_at(&["CompactIndexWritten:1"]).await;
}

#[tokio::test]
async fn killed_after_the_progress_is_stored() {
    killed_at(&["CompactStored:1"]).await;
}

#[tokio::test]
async fn killed_again_while_the_copy_is_removed() {
    killed_at(&["CompactCopied:1", "RecoverCopyRemoved:1"]).await;
}

/// With the list still there, the copy goes only after it.
#[tokio::test]
async fn killed_while_the_copy_of_a_listed_swap_is_removed() {
    killed_at(&["CompactListed:1", "RecoverCopyRemoved:1"]).await;
}

#[tokio::test]
async fn killed_again_while_an_unfinished_swap_is_undone() {
    killed_at(&["CompactListed:1", "RecoverListRemoved:1"]).await;
}

#[tokio::test]
async fn killed_twice_while_an_unfinished_swap_is_undone() {
    killed_at(&["CompactIndexRemoved:1", "RecoverListRemoved:1", "RecoverCopyRemoved:1"]).await;
}

#[tokio::test]
async fn killed_again_while_a_swap_is_finished() {
    killed_at(&["CompactRenamed:1", "RecoverOriginalsRemoved:1", "RecoverListRemoved:1"]).await;
}

#[tokio::test]
async fn killed_at_random_while_writing() {
    killed_at_random(false).await;
}

#[tokio::test]
async fn killed_at_random_while_writing_with_transactions() {
    killed_at_random(true).await;
}

async fn killed_at_random(transactions: bool) {
    let seed = match std::env::var("KASCADA_TEST_SEED") {
        Ok(seed) => seed.parse().unwrap(),
        Err(_) => now_ms() as u64,
    };
    println!("repeat with KASCADA_TEST_SEED={seed}");
    let mut state = seed | 1;
    // Xorshift.
    let mut random = move |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let mut load = Load::start(&[], AT_RANDOM, transactions).await;
    for _ in 0..30 {
        // The broker, or the transactional client, which is a process of its own.
        let pid = match (&load.transactor, random(3)) {
            (Some(transactor), 1..) => transactor.0.id(),
            _ => load.broker.0.id(),
        }
        .to_string();
        let wait = Duration::from_millis(random(150));
        let killer = std::thread::spawn(move || {
            std::thread::sleep(wait);
            Command::new("kill").args(["-KILL", &pid]).status().unwrap();
        });
        while !killer.is_finished() {
            load.write().await;
        }
        // Let it be seen to have died before the next is chosen.
        std::thread::sleep(Duration::from_millis(20));
        load.revive();
    }
    assert!(load.kills > 0, "seed {seed}: nothing was killed");
    assert!(
        !transactions || load.transactor_kills > 0,
        "seed {seed}: the transactional client was never killed"
    );
    let started = load.transactions();
    for _ in 0..BATCHES {
        load.write().await;
    }
    while transactions && load.transactions() < started + TRANSACTIONS {
        load.write().await;
    }
    println!(
        "seed {seed}: {} broker and {} transactional client kills, {} plain records, {} transactions",
        load.kills,
        load.transactor_kills,
        load.written.len(),
        load.transactions()
    );
    load.finish().await;
}
