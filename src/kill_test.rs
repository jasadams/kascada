//! Numbered records are copied to three partitions in transactions while the producer
//! and the broker are killed with SIGKILL, at random moments and at each step of a
//! commit. A committed reader must end with every record of every committed transaction
//! once, in order, and nothing else.
//!
//! The broker and the producer are processes of their own: this test binary started
//! again to run [`child`]. The broker is a real one with the crash points of the tests,
//! where it can be told to kill itself. The producer saves its progress as the design's
//! "What Koral can rely on" says, and after a crash learns from the broker's answer
//! whether its last transaction was committed.

use crate::log::write_atomically;
use crate::wire::{Client, NO_PID, Pid, error_name, record_batch};
use crate::{BrokerConfig, Listener};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub(crate) const PARTITIONS: i32 = 3;
/// Records in one transaction.
const RECORDS: u64 = 6;
/// Every this many transactions, one is aborted on purpose.
const ABORT_EVERY: u64 = 4;
pub(crate) const TOPIC: &str = "copied";

/// Which part a child plays, and what it is told.
pub(crate) const ROLE: &str = "KASCADA_TEST_ROLE";
pub(crate) const DIR: &str = "KASCADA_TEST_DIR";
/// `NAME:n`: kill this process the n-th time it reaches the crash point `NAME`.
pub(crate) const KILL_AT: &str = "KASCADA_TEST_KILL_AT";

/// A crash point was reached. Kills this process if it was told to.
pub fn reached(step: &str) {
    static TOLD: OnceLock<Option<(String, AtomicUsize)>> = OnceLock::new();
    let told = TOLD.get_or_init(|| {
        let told = std::env::var(KILL_AT).ok()?;
        let (name, nth) = told.split_once(':')?;
        Some((name.to_string(), AtomicUsize::new(nth.parse().ok()?)))
    });
    if let Some((name, left)) = told
        && name == step
        && left.fetch_sub(1, Ordering::SeqCst) == 1
    {
        let pid = std::process::id().to_string();
        Command::new("kill").args(["-KILL", &pid]).status().unwrap();
        loop {
            std::thread::park();
        }
    }
}

#[test]
#[ignore = "the kill tests run this as a process of its own"]
fn child() {
    let dir = PathBuf::from(std::env::var(DIR).expect("only the kill tests run this"));
    // Never outlive a parent that was itself killed.
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(300));
        std::process::exit(1);
    });
    let runtime = tokio::runtime::Runtime::new().unwrap();
    match std::env::var(ROLE).as_deref() {
        Ok("broker") => runtime.block_on(broker(&dir)),
        Ok("producer") => runtime.block_on(producer(&dir)),
        Ok("group-broker") => runtime.block_on(crate::group_kill_test::broker(&dir)),
        Ok("processor") => crate::group_kill_test::processor(&dir),
        role => panic!("unknown role {role:?}"),
    }
}

fn config(dir: &Path) -> BrokerConfig {
    let listener: Listener = "127.0.0.1:0=127.0.0.1:0".parse().unwrap();
    BrokerConfig::new(dir.join("data"), vec![listener])
}

async fn broker(dir: &Path) {
    let running = crate::start(config(dir)).await.unwrap();
    let address = running.local_addrs()[0].to_string();
    write_atomically(&dir.join("address"), address.as_bytes()).unwrap();
    std::future::pending::<()>().await;
}

/// What the producer saves, as a job saves a checkpoint.
#[derive(Default, Serialize, Deserialize)]
struct Saved {
    /// Records below this number are committed.
    done: u64,
    /// Which of the two transactional IDs the next transaction uses.
    slot: u8,
    /// Transactions started, to abort some of them.
    started: u64,
    /// A transaction whose records are all written, and whose commit may or may not
    /// have happened.
    pending: Option<Pending>,
}

#[derive(Serialize, Deserialize)]
struct Pending {
    producer_id: i64,
    epoch: i16,
    end: u64,
}

fn load(dir: &Path) -> Saved {
    match std::fs::read(dir.join("saved")) {
        Ok(data) => serde_json::from_slice(&data).unwrap(),
        Err(_) => Saved::default(),
    }
}

fn save(dir: &Path, saved: &Saved) {
    write_atomically(&dir.join("saved"), &serde_json::to_vec(saved).unwrap()).unwrap();
}

/// Copy records in transactions until the file `stop` appears.
async fn producer(dir: &Path) {
    let address = std::fs::read_to_string(dir.join("address")).unwrap();
    let mut client = Client::connect(&address).await;
    let mut saved = load(dir);
    let id = |slot: u8| format!("copier-{slot}");

    // First the commit a crash may have interrupted, with no InitProducerId before it.
    if let Some(pending) = saved.pending.take() {
        let pid = Pid {
            id: pending.producer_id,
            epoch: pending.epoch,
        };
        let code = client.end(3, &id(saved.slot), pid, true).await;
        // Anything else means the records are lost. Nothing here runs long enough for
        // the transaction to time out, so the broker must never have dropped it.
        assert_eq!(error_name(code), "OK");
        saved.done = pending.end;
        saved.slot ^= 1;
        save(dir, &saved);
    }

    while !dir.join("stop").exists() {
        let id = id(saved.slot);
        let (code, pid) = client.init(4, &id, 60_000, NO_PID).await;
        assert_eq!(error_name(code), "OK");
        saved.started += 1;
        let abort = saved.started.is_multiple_of(ABORT_EVERY);
        save(dir, &saved);
        let all: Vec<i32> = (0..PARTITIONS).collect();
        assert_eq!(client.add(3, &id, pid, TOPIC, &all).await, 0);
        let mut sequences = [0; PARTITIONS as usize];
        for n in saved.done..saved.done + RECORDS {
            let partition = (n % PARTITIONS as u64) as usize;
            // An aborted record says so, so that a reader who sees one is found out.
            let value = if abort { format!("aborted {n}") } else { n.to_string() };
            let records = record_batch(pid, sequences[partition], true, &value);
            let (code, _) = client.produce(9, Some(&id), TOPIC, partition as i32, records).await;
            assert_eq!(error_name(code), "OK");
            sequences[partition] += 1;
            reached("Written");
        }
        if abort {
            assert_eq!(client.end(3, &id, pid, false).await, 0);
            continue;
        }
        saved.pending = Some(Pending {
            producer_id: pid.id,
            epoch: pid.epoch,
            end: saved.done + RECORDS,
        });
        save(dir, &saved);
        reached("Saved");
        let mut commit = kafka_protocol::messages::EndTxnRequest::default();
        commit.transactional_id = kafka_protocol::messages::TransactionalId(crate::wire::string(&id));
        commit.producer_id = kafka_protocol::messages::ProducerId(pid.id);
        commit.producer_epoch = pid.epoch;
        commit.committed = true;
        client.write(3, commit).await.unwrap();
        reached("Sent");
        let answer = client.read::<kafka_protocol::messages::EndTxnRequest>(3).await;
        assert_eq!(error_name(answer.expect("no answer").error_code), "OK");
        reached("Answered");
        saved.pending = None;
        saved.done += RECORDS;
        saved.slot ^= 1;
        save(dir, &saved);
    }
}

/// A child process, killed with SIGKILL when dropped.
pub(crate) struct Process(pub(crate) Child);

impl Process {
    pub(crate) fn start(role: &str, dir: &Path, kill_at: Option<&str>) -> Process {
        Process::start_named(role, dir, kill_at, &[], role)
    }

    /// With `env` set too, and its errors in the log `name`.
    pub(crate) fn start_named(
        role: &str,
        dir: &Path,
        kill_at: Option<&str>,
        env: &[(&str, &str)],
        name: &str,
    ) -> Process {
        // A restarted process adds to its log.
        let log = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(dir.join(format!("{name}.log")))
            .unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["kill_test::child", "--exact", "--ignored", "--nocapture"])
            .env(ROLE, role)
            .env(DIR, dir)
            .envs(env.iter().copied())
            .env_remove(KILL_AT)
            .stdout(Stdio::null())
            .stderr(log);
        if let Some(kill_at) = kill_at {
            command.env(KILL_AT, kill_at);
        }
        Process(command.spawn().unwrap())
    }

    /// Whether it has ended, and if so whether SIGKILL ended it.
    pub(crate) fn ended(&mut self) -> Option<bool> {
        use std::os::unix::process::ExitStatusExt;
        let status = self.0.try_wait().unwrap()?;
        Some(status.signal() == Some(9))
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start_broker(dir: &Path, kill_at: Option<&str>) -> Process {
    let address = dir.join("address");
    let _ = std::fs::remove_file(&address);
    let mut broker = Process::start("broker", dir, kill_at);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !address.exists() {
        // It may be told to die while it recovers, before it is ready.
        if broker.ended().is_some() {
            return broker;
        }
        assert!(Instant::now() < deadline, "no broker: {}", log(dir, "broker"));
        std::thread::sleep(Duration::from_millis(5));
    }
    broker
}

pub(crate) fn log(dir: &Path, role: &str) -> String {
    std::fs::read_to_string(dir.join(format!("{role}.log"))).unwrap_or_default()
}

/// The running broker and producer over one data directory.
struct Copy {
    dir: tempfile::TempDir,
    broker: Process,
    producer: Process,
    broker_kills: usize,
    producer_kills: usize,
}

impl Copy {
    async fn start(broker_kill_at: Option<&str>, producer_kill_at: Option<&str>) -> Copy {
        let dir = tempfile::tempdir().unwrap();
        {
            let running = crate::start(config(dir.path())).await.unwrap();
            let mut client = Client::connect(running.local_addrs()[0]).await;
            client.create_topic(TOPIC, PARTITIONS).await;
            running.shutdown().await;
        }
        let broker = start_broker(dir.path(), broker_kill_at);
        let producer = Process::start("producer", dir.path(), producer_kill_at);
        Copy {
            dir,
            broker,
            producer,
            broker_kills: 0,
            producer_kills: 0,
        }
    }

    /// Restart whatever was killed. A process that ends in any other way is a failure,
    /// except a producer whose broker went away.
    fn revive(&mut self) {
        let dir = self.dir.path().to_path_buf();
        let dir = dir.as_path();
        let broker = self.broker.ended();
        let mut producer = self.producer.ended();
        if producer == Some(false) {
            // The broker may be on its way down.
            std::thread::sleep(Duration::from_millis(200));
            assert!(
                self.broker.ended().is_some(),
                "the producer failed: {}",
                log(dir, "producer")
            );
        }
        if let Some(killed) = self.broker.ended() {
            assert!(killed, "the broker failed: {}", log(dir, "broker"));
            self.broker_kills += 1;
            producer = self.producer.ended().or(Some(false));
            self.broker = start_broker(dir, None);
        } else {
            assert_eq!(broker, None);
        }
        if let Some(killed) = producer {
            self.producer_kills += usize::from(killed);
            self.producer = Process::start("producer", dir, None);
        }
    }

    fn done(&self) -> u64 {
        load(self.dir.path()).done
    }

    /// Wait until this many records are committed, reviving what dies on the way.
    fn run_until(&mut self, done: u64) {
        let deadline = Instant::now() + Duration::from_secs(120);
        while self.done() < done {
            assert!(
                Instant::now() < deadline,
                "stuck at {}: {}",
                self.done(),
                log(self.dir.path(), "producer")
            );
            self.revive();
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Let the producer finish the transaction it is in, then check what readers see.
    async fn finish(mut self) {
        let dir = self.dir.path().to_path_buf();
        let dir = dir.as_path();
        std::fs::write(dir.join("stop"), b"").unwrap();
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            match self.producer.0.try_wait().unwrap() {
                Some(status) if status.success() && load(dir).pending.is_none() => break,
                Some(_) => self.revive(),
                None => {}
            }
            assert!(Instant::now() < deadline, "did not stop: {}", log(dir, "producer"));
            std::thread::sleep(Duration::from_millis(10));
        }
        let total = load(dir).done;
        drop(self.producer);
        drop(self.broker);
        let running = crate::start(config(self.dir.path())).await.unwrap();
        let address = running.local_addrs()[0].to_string();
        let reader = |isolation: &'static str| {
            let address = address.clone();
            tokio::task::spawn_blocking(move || read(&address, isolation))
        };
        let committed = reader("read_committed").await.unwrap();
        check(&committed, total).unwrap();
        // The aborted transactions did write: a reader of everything sees what is wrong.
        let everything = reader("read_uncommitted").await.unwrap();
        assert!(check(&everything, total).is_err(), "nothing was ever aborted");
        running.shutdown().await;
    }
}

/// The values of each partition as librdkafka reads them.
pub(crate) fn read(address: &str, isolation: &str) -> Vec<Vec<String>> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", address)
        .set("group.id", isolation)
        .set("isolation.level", isolation)
        .set("enable.partition.eof", "true")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    for partition in 0..PARTITIONS {
        assignment
            .add_partition_offset(TOPIC, partition, Offset::Beginning)
            .unwrap();
    }
    consumer.assign(&assignment).unwrap();
    let mut values = vec![Vec::new(); PARTITIONS as usize];
    let mut ended = std::collections::HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    while ended.len() < values.len() {
        assert!(Instant::now() < deadline, "no end of the partitions");
        match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => {
                let value = String::from_utf8(m.payload().unwrap().to_vec()).unwrap();
                values[m.partition() as usize].push(value);
            }
            Some(Err(KafkaError::PartitionEOF(partition))) => {
                ended.insert(partition);
            }
            Some(Err(e)) => panic!("{e}"),
            None => {}
        }
    }
    values
}

/// Every number below `total` once, in order, in its partition, and nothing else.
pub(crate) fn check(partitions: &[Vec<String>], total: u64) -> Result<(), String> {
    for (partition, values) in partitions.iter().enumerate() {
        let expected: Vec<String> = (0..total)
            .filter(|n| n % partitions.len() as u64 == partition as u64)
            .map(|n| n.to_string())
            .collect();
        if *values != expected {
            let at = values.iter().zip(&expected).take_while(|(a, b)| a == b).count();
            return Err(format!(
                "partition {partition}, record {at}: expected {:?}, read {:?}",
                expected.get(at),
                values.get(at)
            ));
        }
    }
    Ok(())
}

#[test]
fn the_check_notices_what_is_wrong() {
    let good = || -> Vec<Vec<String>> {
        [["0", "3", "6"], ["1", "4", "7"], ["2", "5", "8"]]
            .iter()
            .map(|p| p.iter().map(|v| v.to_string()).collect())
            .collect()
    };
    check(&good(), 9).unwrap();
    let mut lost = good();
    lost[1].remove(1);
    let mut lost_last = good();
    lost_last[2].pop();
    let mut repeated = good();
    repeated[0].insert(1, "0".into());
    let mut reordered = good();
    reordered[2].swap(0, 1);
    let mut aborted = good();
    aborted[1].insert(2, "aborted 7".into());
    for (name, bad) in [
        ("lost", lost),
        ("the last one lost", lost_last),
        ("repeated", repeated),
        ("out of order", reordered),
        ("aborted", aborted),
    ] {
        assert!(check(&bad, 9).is_err(), "{name}");
    }
}

/// Kill one process at one step of the third transaction or so, and carry on.
async fn killed_at(broker_kill_at: Option<&str>, producer_kill_at: Option<&str>) {
    let mut copy = Copy::start(broker_kill_at, producer_kill_at).await;
    copy.run_until(RECORDS * 8);
    let kills = (copy.broker_kills, copy.producer_kills);
    let expected = (
        usize::from(broker_kill_at.is_some()),
        usize::from(producer_kill_at.is_some()),
    );
    // A producer is restarted with its broker, which is not a kill of its own.
    assert_eq!(kills, expected, "the process never reached its step");
    copy.finish().await;
}

#[tokio::test]
async fn the_broker_is_killed_after_init_producer_id() {
    killed_at(Some("Initialised:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_partitions_are_added() {
    killed_at(Some("Added:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_with_a_commit_it_has_not_decided() {
    killed_at(Some("Ending:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_the_decision() {
    killed_at(Some("Decided:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_between_two_markers() {
    // Three partitions to a transaction: the second marker of the third one.
    killed_at(Some("MarkerWritten:8"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_every_marker() {
    killed_at(Some("Marked:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_completion() {
    killed_at(Some("Completed:3"), None).await;
}

#[tokio::test]
async fn the_producer_is_killed_while_it_writes() {
    killed_at(None, Some("Written:15")).await;
}

#[tokio::test]
async fn the_producer_is_killed_before_its_commit() {
    killed_at(None, Some("Saved:3")).await;
}

#[tokio::test]
async fn the_producer_is_killed_before_the_answer_to_its_commit() {
    killed_at(None, Some("Sent:3")).await;
}

#[tokio::test]
async fn the_producer_is_killed_after_the_answer_to_its_commit() {
    killed_at(None, Some("Answered:3")).await;
}

#[tokio::test]
async fn the_broker_and_the_producer_are_killed_at_random() {
    let seed = match std::env::var("KASCADA_TEST_SEED") {
        Ok(seed) => seed.parse().unwrap(),
        Err(_) => std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64,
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
    let mut copy = Copy::start(None, None).await;
    for _ in 0..40 {
        let wait = Instant::now() + Duration::from_millis(random(400));
        while Instant::now() < wait {
            copy.revive();
            std::thread::sleep(Duration::from_millis(2));
        }
        match random(3) {
            0 => copy.broker.0.kill().unwrap(),
            _ => copy.producer.0.kill().unwrap(),
        }
        // Let it be seen to have died before the next is chosen.
        std::thread::sleep(Duration::from_millis(20));
        copy.revive();
    }
    assert!(
        copy.broker_kills > 0 && copy.producer_kills > 0,
        "seed {seed}: nothing was killed"
    );
    // Both still work.
    let done = copy.done();
    copy.run_until(done + RECORDS * 4);
    println!(
        "seed {seed}: {} broker and {} producer kills, {} records committed",
        copy.broker_kills,
        copy.producer_kills,
        copy.done()
    );
    copy.finish().await;
}
