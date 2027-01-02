//! A broker that compacts again and again is killed with SIGKILL, at each step of a
//! swap, during the recovery at a start, and at random, while a producer writes. In the
//! end the log must agree with a plain copy of everything that was acknowledged: the
//! latest value of every key is there, no older value is read after a newer one, a
//! deleted key has not come back, offsets and times are as they were, and the log starts
//! and ends where it did.
//!
//! The processes and the crash points are those of `kill_test`. The producer is
//! idempotent and sends a batch again until it is answered, so every record in the log
//! was acknowledged.

use crate::batch::{self, BatchHeader};
use crate::crash_logs::CrashDir;
use crate::kill_test::Process;
use crate::log::{now_ms, write_atomically};
use crate::records;
use crate::wire::{Client, Pid, error_name};
use crate::{BrokerConfig, Listener};
use bytes::{Bytes, BytesMut};
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

const TOPIC: &str = "compacted";
/// The broker does not compact before this many records, so that its first swaps
/// merge several segments.
const FIRST_PASS_AT: i64 = 90;

/// One record, as it was acknowledged or read.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    config
}

/// The broker of these tests, which compacts all the time.
pub(crate) async fn broker(dir: &Path) {
    let running = crate::start(config(dir)).await.unwrap();
    let broker = running.broker.clone();
    std::thread::spawn(move || {
        let partition = broker.topics.partition(TOPIC, 0).expect("the topic was made");
        while partition.log.lock().unwrap().log_end_offset() < FIRST_PASS_AT {
            std::thread::sleep(Duration::from_millis(3));
        }
        loop {
            if let Err(e) = partition.compact(now_ms(), &AtomicBool::new(false)) {
                tracing::error!("a pass failed: {e:#}");
                std::process::exit(2);
            }
            std::thread::sleep(Duration::from_millis(3));
        }
    });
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
    producer: Pid,
    sequence: i32,
    batches: i64,
    written: Vec<Entry>,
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
    /// `kills` are the steps at which the brokers die, one after another.
    async fn start(kills: &[&'static str]) -> Load {
        let dir = CrashDir::new();
        let producer = {
            let running = crate::start(config(dir.path())).await.unwrap();
            let mut client = Client::connect(running.local_addrs()[0]).await;
            client.create_topic(TOPIC, 1).await;
            let producer = client.init_idempotent().await;
            running.shutdown().await;
            producer
        };
        let mut next_kills = kills.to_vec();
        let first = (!next_kills.is_empty()).then(|| next_kills.remove(0));
        let broker = start_broker(dir.path(), first);
        Load {
            dir,
            broker,
            next_kills,
            kills: 0,
            merging_swap_left: false,
            client: None,
            producer,
            sequence: 0,
            batches: 0,
            written: Vec::new(),
        }
    }

    /// Start the broker again if it has been killed.
    fn revive(&mut self) {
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

    /// One batch, of keys that are written again and again, deletes, and now and then a
    /// key written once or a record without a key. Most records are soon superseded, so
    /// that the copies of several segments fit into one.
    fn next_batch(&self) -> Vec<Entry> {
        let n = self.batches;
        let time = now_ms();
        (0..3)
            .map(|i| {
                let at = n * 3 + i;
                let key = match i {
                    0 => Some(format!("often-{}", at % 4)),
                    1 => Some(format!("seldom-{}", n % 13)),
                    _ if n % 5 == 0 => None,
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

    /// Write one batch, over as many brokers as it takes.
    async fn write(&mut self) {
        let mut entries = self.next_batch();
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
    }

    /// Check what a reader sees after one more start.
    async fn finish(mut self) {
        self.revive();
        assert_eq!(self.next_kills, Vec::<&str>::new(), "a kill never happened");
        drop(self.broker);
        let broker = start_broker(self.dir.path(), None);
        let address = std::fs::read_to_string(self.dir.path().join("address")).unwrap();
        let (read, bounds) = tokio::task::spawn_blocking(move || read(&address)).await.unwrap();
        let end = self.written.last().unwrap().offset + 1;
        check(&self.written, &HashSet::new(), true, &read, bounds, (0, end)).unwrap();
        assert!(read.len() < self.written.len(), "nothing was compacted");
        drop(broker);
    }
}

/// Everything in the partition as librdkafka reads it, and where the log starts and ends.
fn read(address: &str) -> (Vec<Entry>, (i64, i64)) {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", address)
        .set("group.id", "reader")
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

/// Let the brokers die at `kills`, in turn, while writing, and check the log.
async fn killed_at(kills: &[&'static str]) {
    let mut load = Load::start(kills).await;
    let deadline = Instant::now() + Duration::from_secs(120);
    while load.batches < BATCHES || load.kills < kills.len() {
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
    let mut load = Load::start(&[]).await;
    for _ in 0..30 {
        let pid = load.broker.0.id().to_string();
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
    for _ in 0..BATCHES {
        load.write().await;
    }
    println!("seed {seed}: {} kills, {} records", load.kills, load.written.len());
    load.finish().await;
}
