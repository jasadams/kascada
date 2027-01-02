//! A read-process-write program in librdkafka: two processors in one consumer group copy
//! numbered records from one topic to another, and commit their positions in the same
//! transaction as the copies. The processors and the broker are killed with SIGKILL, at
//! random moments and at each step, and a processor or a broker that comes back carries
//! on. A committed reader must end with every record once, in order in its partition,
//! and the group's positions must be at the end of the input.
//!
//! The processes and the crash points are those of `kill_test`, which also shows that
//! its check notices a record lost, repeated or out of order. The broker keeps its port,
//! so the clients live through its restarts.

use crate::crash_logs::{self, CrashDir};
use crate::kill_test::{PARTITIONS, Process, TOPIC, check, reached, read};
use crate::log::write_atomically;
use crate::wire::{Client, Member, NO_PID, error_name, record_batch};
use crate::{BrokerConfig, Listener};
use rdkafka::client::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const INPUT: &str = "input";
const GROUP: &str = "copiers";
/// Which of the two processors a process is.
const NAME: &str = "KASCADA_TEST_PROCESSOR";
/// Records in one transaction, at most.
const BATCH: usize = 4;
const WAIT: Duration = Duration::from_secs(30);

fn config(dir: &Path) -> BrokerConfig {
    let port = std::fs::read_to_string(dir.join("port")).unwrap();
    let listener: Listener = format!("127.0.0.1:{port}").parse().unwrap();
    let mut config = BrokerConfig::new(dir.join("data"), vec![listener]);
    config.groups.initial_rebalance_delay = Duration::ZERO;
    // A killed processor is not waited for long.
    config.groups.min_session_timeout = Duration::from_millis(500);
    config
}

pub(crate) async fn broker(dir: &Path) {
    let _running = crate::start(config(dir)).await.unwrap();
    write_atomically(&dir.join("ready"), b"").unwrap();
    std::future::pending::<()>().await;
}

/// Notes that the group took partitions away, so that a batch read before that is dropped.
struct Revoked(AtomicBool);

impl ClientContext for Revoked {
    /// What librdkafka does on its own is often what explains a failure.
    fn log(&self, _: RDKafkaLogLevel, facility: &str, message: &str) {
        tracing::debug!("librdkafka {facility} {message}");
    }
}

impl ConsumerContext for Revoked {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, _: &Rebalance<'_>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Call again while the client says to.
fn retried<T>(mut call: impl FnMut() -> KafkaResult<T>) -> KafkaResult<T> {
    let deadline = Instant::now() + WAIT * 2;
    loop {
        match call() {
            Err(KafkaError::Transaction(e)) if e.is_retriable() && Instant::now() < deadline => {}
            answer => return answer,
        }
    }
}

pub(crate) fn processor(dir: &Path) {
    let address = format!("127.0.0.1:{}", std::fs::read_to_string(dir.join("port")).unwrap());
    let name = std::env::var(NAME).unwrap();
    // Without "none", librdkafka 2.16 forgets the only broker when that restarts, and can
    // then wait for the group's coordinator without asking anyone who it is.
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &address)
        // So that the broker's log says which processor asked.
        .set("client.id", format!("copier-{name}"))
        .set("metadata.recovery.strategy", "none");
    let producer: BaseProducer = client
        .clone()
        .set("transactional.id", format!("copier-{name}"))
        .set("transaction.timeout.ms", "10000")
        .create()
        .unwrap();
    // This aborts what the processor of this name left open before it was killed.
    retried(|| producer.init_transactions(WAIT)).unwrap();
    let consumer: BaseConsumer<Revoked> = client
        .set("group.id", GROUP)
        // There is always a position, so being asked to look one up is a failure.
        .set("auto.offset.reset", "error")
        .set("enable.auto.commit", "false")
        .set("session.timeout.ms", "1500")
        .set("heartbeat.interval.ms", "100")
        .set("debug", "consumer,cgrp,topic,fetch")
        .set_log_level(RDKafkaLogLevel::Debug)
        .create_with_context(Revoked(AtomicBool::new(false)))
        .unwrap();
    consumer.subscribe(&[INPUT]).unwrap();

    while !dir.join("stop").exists() {
        // (partition, offset, value) of one batch.
        let mut batch: Vec<(i32, i64, Vec<u8>)> = Vec::new();
        consumer.context().0.store(false, Ordering::SeqCst);
        while batch.len() < BATCH {
            let wait = Duration::from_millis(if batch.is_empty() { 100 } else { 5 });
            let polled = consumer.poll(wait);
            // What was read before belongs to whoever has the partitions now.
            if consumer.context().0.swap(false, Ordering::SeqCst) {
                batch.clear();
            }
            match polled {
                Some(Ok(m)) => batch.push((m.partition(), m.offset(), m.payload().unwrap().to_vec())),
                Some(Err(e @ KafkaError::MessageConsumption(RDKafkaErrorCode::AutoOffsetReset))) => {
                    panic!("a partition had no position: {e}")
                }
                // The broker being away is no reason to stop.
                Some(Err(e)) => tracing::debug!("poll: {e}"),
                None => break,
            }
        }
        if batch.is_empty() {
            continue;
        }
        // For the log of a failed run.
        let first = (batch[0].0, batch[0].1);
        tracing::debug!("copying {} records from {first:?}", batch.len());
        reached("Read");
        copy_batch(&producer, &consumer, &batch);
    }
}

/// One transaction: the copies of a batch and the positions after it. If it is aborted,
/// the consumer goes back to the group's positions.
fn copy_batch(producer: &BaseProducer, consumer: &BaseConsumer<Revoked>, batch: &[(i32, i64, Vec<u8>)]) {
    // The first offset of each partition, and the one after the last.
    let mut span: BTreeMap<i32, (i64, i64)> = BTreeMap::new();
    for (partition, offset, _) in batch {
        span.entry(*partition).or_insert((*offset, 0)).1 = offset + 1;
    }
    let mut positions = TopicPartitionList::new();
    for (partition, (_, next)) in &span {
        positions
            .add_partition_offset(INPUT, *partition, Offset::Offset(*next))
            .unwrap();
    }
    let result = (|| {
        retried(|| producer.begin_transaction())?;
        for (partition, _, value) in batch {
            let record = BaseRecord::<(), [u8]>::to(TOPIC).partition(*partition).payload(value);
            producer.send(record).map_err(|(e, _)| e)?;
        }
        producer.flush(WAIT)?;
        reached("Produced");
        let group = consumer.group_metadata().expect("no group metadata");
        retried(|| producer.send_offsets_to_transaction(&positions, &group, WAIT))?;
        reached("OffsetsSent");
        retried(|| producer.commit_transaction(WAIT))
    })();
    match result {
        Ok(()) => {
            tracing::debug!("committed {span:?}");
            reached("Committed");
        }
        Err(KafkaError::Transaction(e)) if e.txn_requires_abort() => {
            tracing::debug!("aborting: {e}");
            retried(|| producer.abort_transaction(WAIT)).unwrap();
            rewind(consumer);
        }
        // A rebalance, a restart or a lost answer must never end a producer.
        Err(e) => panic!("the transaction failed for good: {e}"),
    }
}

/// Go back to where the group is. Where the aborted batch began is not good enough: its
/// partition may have gone to the other processor and come back, further on.
fn rewind(consumer: &BaseConsumer<Revoked>) {
    let committed = loop {
        match consumer.committed(WAIT) {
            Ok(committed) => break committed,
            Err(e) => tracing::debug!("committed: {e}"),
        }
    };
    for at in committed.elements() {
        // A partition that is not being read yet starts from the group's position.
        if let Err(e) = consumer.seek(at.topic(), at.partition(), at.offset(), WAIT) {
            tracing::debug!("seek {}: {e}", at.partition());
        }
    }
}

/// The broker and the two processors over one data directory.
struct Pipeline {
    dir: CrashDir,
    address: String,
    broker: Process,
    processors: [Process; 2],
    /// Records in the input.
    records: u64,
    /// Asks for the group's positions. Kept, as a connection for every question would
    /// use up the machine's ports.
    asking: Option<Client>,
    broker_kills: usize,
    processor_kills: usize,
}

fn start_broker(dir: &Path, kill_at: Option<&str>) -> Process {
    let ready = dir.join("ready");
    let _ = std::fs::remove_file(&ready);
    let mut broker = Process::start("group-broker", dir, kill_at);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ready.exists() && broker.ended().is_none() {
        assert!(Instant::now() < deadline, "no broker");
        std::thread::sleep(Duration::from_millis(5));
    }
    broker
}

fn start_processor(dir: &Path, n: usize, kill_at: Option<&str>) -> Process {
    Process::start_named(
        "processor",
        dir,
        kill_at,
        &[(NAME, &n.to_string())],
        &format!("processor-{n}"),
    )
}

impl Pipeline {
    async fn start(records: u64, broker_kill_at: Option<&str>, processor_kill_at: Option<&str>) -> Pipeline {
        let dir = CrashDir::new();
        // A port that was free a moment ago.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        std::fs::write(dir.path().join("port"), port.to_string()).unwrap();
        {
            let running = crate::start(config(dir.path())).await.unwrap();
            let mut client = Client::connect(running.local_addrs()[0]).await;
            client.create_topic(INPUT, PARTITIONS).await;
            client.create_topic(TOPIC, PARTITIONS).await;
            for n in 0..records {
                let partition = (n % PARTITIONS as u64) as i32;
                let batch = record_batch(NO_PID, -1, false, &n.to_string());
                let (code, _) = client.produce(9, None, INPUT, partition, batch).await;
                assert_eq!(error_name(code), "OK");
            }
            // The group starts with a position on every partition, so that a processor
            // never has one to look up. librdkafka 2.16 can apply the answer to such a
            // look-up after the partition has gone to the other processor and come back:
            // it goes back to the start while reading, and copies records twice. Seen
            // when a ListOffsets answer came late; see KAS-103.
            for partition in 0..PARTITIONS {
                let code = client.commit_offset(GROUP, &Member::none(), INPUT, partition, 0).await;
                assert_eq!(error_name(code), "OK");
            }
            running.shutdown().await;
        }
        let broker = start_broker(dir.path(), broker_kill_at);
        let processors = [
            start_processor(dir.path(), 0, processor_kill_at),
            start_processor(dir.path(), 1, processor_kill_at),
        ];
        Pipeline {
            dir,
            address: format!("127.0.0.1:{port}"),
            broker,
            processors,
            records,
            asking: None,
            broker_kills: 0,
            processor_kills: 0,
        }
    }

    /// Restart whatever was killed. A process that ends in any other way is a failure.
    fn revive(&mut self) {
        let dir = self.dir.path().to_path_buf();
        if let Some(killed) = self.broker.ended() {
            assert!(killed, "the broker failed");
            self.broker_kills += 1;
            self.broker = start_broker(&dir, None);
        }
        for n in 0..self.processors.len() {
            if let Some(killed) = self.processors[n].ended() {
                assert!(killed, "processor {n} failed");
                self.processor_kills += 1;
                self.processors[n] = start_processor(&dir, n, None);
            }
        }
    }

    fn broker_must_run(&mut self) {
        assert!(self.broker.ended().is_none(), "the broker ended");
    }

    /// The input records the group's positions are past, when the broker can say and
    /// none of them waits for a transaction.
    async fn done(&mut self) -> Option<u64> {
        // One that fails is not put back.
        let mut client = match self.asking.take() {
            Some(client) => client,
            None => Client::try_connect(&self.address).await.ok()?,
        };
        let mut request = kafka_protocol::messages::OffsetFetchRequest::default();
        request.group_id = kafka_protocol::messages::GroupId(crate::wire::string(GROUP));
        request.require_stable = true;
        request.topics = None;
        let answer = tokio::time::timeout(Duration::from_secs(5), client.try_send(7, request))
            .await
            .ok()??;
        self.asking = Some(client);
        let mut done = 0;
        for partition in answer.topics.iter().flat_map(|t| &t.partitions) {
            if partition.error_code != 0 {
                return None;
            }
            done += partition.committed_offset as u64;
        }
        Some(done)
    }

    /// Carry on until the positions are past `records`, reviving what dies on the way.
    async fn run_until(&mut self, records: u64) {
        let deadline = Instant::now() + Duration::from_secs(120);
        while self.done().await.is_none_or(|done| done < records) {
            assert!(Instant::now() < deadline, "stuck, {} broker kills", self.broker_kills);
            self.revive();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Copy what is left, then check what a committed reader sees.
    async fn finish(mut self) {
        self.run_until(self.records).await;
        // Each finishes the transaction it is in, which leaves nothing open.
        std::fs::write(self.dir.path().join("stop"), b"").unwrap();
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            self.broker_must_run();
            let ended = self.processors.each_mut().map(|p| p.0.try_wait().unwrap());
            if ended.iter().all(|status| status.is_some_and(|s| s.success())) {
                break;
            }
            assert!(
                Instant::now() < deadline && ended.iter().flatten().all(|s| s.success()),
                "did not stop"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let address = self.address.clone();
        let committed = tokio::task::spawn_blocking(move || read(&address, "read_committed"))
            .await
            .unwrap();
        check(&committed, self.records).unwrap_or_else(|e| panic!("{e}"));
        // A position that goes back means records are read again, and by chance the
        // output can still be right.
        let broker = crash_logs::read(self.dir.path(), "group-broker");
        assert!(
            !broker.contains("lowered=true"),
            "a transaction wrote a position lower than the one stored"
        );
        assert_eq!(self.done().await, Some(self.records));
    }
}

const RECORDS: u64 = 60;

/// Kill the broker, or a processor, the n-th time it reaches a step, and carry on.
async fn killed_at(broker_kill_at: Option<&str>, processor_kill_at: Option<&str>) {
    let mut pipeline = Pipeline::start(RECORDS, broker_kill_at, processor_kill_at).await;
    pipeline.run_until(RECORDS).await;
    // A process told to die does so before the input is copied.
    pipeline.revive();
    assert_eq!(
        pipeline.broker_kills,
        usize::from(broker_kill_at.is_some()),
        "the broker"
    );
    // Both processors are told, as one of them may copy too little to reach the step.
    assert_eq!(
        pipeline.processor_kills > 0,
        processor_kill_at.is_some(),
        "the processors"
    );
    pipeline.finish().await;
}

#[tokio::test]
async fn the_broker_is_killed_after_partitions_are_added() {
    killed_at(Some("Added:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_a_group_is_added() {
    // A transaction adds its partitions first, then its group.
    killed_at(Some("Added:4"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_the_decision_with_offsets_waiting() {
    killed_at(Some("Decided:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_every_marker_with_offsets_waiting() {
    killed_at(Some("Marked:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_before_the_offsets_are_written() {
    killed_at(Some("WritingOffsets:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_the_offsets_are_written() {
    killed_at(Some("OffsetsWritten:3"), None).await;
}

#[tokio::test]
async fn the_broker_is_killed_after_a_transaction_with_offsets_completes() {
    killed_at(Some("Completed:3"), None).await;
}

#[tokio::test]
async fn a_processor_is_killed_after_it_has_read() {
    killed_at(None, Some("Read:3")).await;
}

#[tokio::test]
async fn a_processor_is_killed_after_it_has_written() {
    killed_at(None, Some("Produced:3")).await;
}

#[tokio::test]
async fn a_processor_is_killed_with_its_offsets_waiting() {
    killed_at(None, Some("OffsetsSent:3")).await;
}

#[tokio::test]
async fn a_processor_is_killed_after_its_commit() {
    killed_at(None, Some("Committed:3")).await;
}

#[tokio::test]
async fn processors_and_the_broker_are_killed_at_random() {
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
    let mut pipeline = Pipeline::start(600, None, None).await;
    for kill in 0..16 {
        let wait = Instant::now() + Duration::from_millis(random(1_500));
        while Instant::now() < wait {
            pipeline.revive();
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // The broker, then a processor, then any, so that both are killed in every run.
        match if kill < 2 { kill } else { random(3) } {
            0 => pipeline.broker.0.kill().unwrap(),
            n => pipeline.processors[n as usize - 1].0.kill().unwrap(),
        }
        // Let it be seen to have died before the next is chosen.
        tokio::time::sleep(Duration::from_millis(20)).await;
        pipeline.revive();
    }
    assert!(
        pipeline.broker_kills > 0 && pipeline.processor_kills > 0,
        "seed {seed}: nothing was killed"
    );
    let copied = pipeline.done().await;
    println!(
        "seed {seed}: {} broker and {} processor kills, {copied:?} records copied at the last",
        pipeline.broker_kills, pipeline.processor_kills
    );
    pipeline.finish().await;
}
