//! Unchanged clients read rewritten batches from Kascada as they read the batches Apache
//! Kafka wrote when it compacted the same ones.

mod support;

use bytes::{Bytes, BytesMut};
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use kascada::{BrokerConfig, Listener, RunningBroker};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Headers, Message};
use rdkafka::{Offset, TopicPartitionList};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::time::Duration;
use support::compacted::{self, DATA, batches, counterpart};

/// Two topics of which a client must read the same records from the second as from the
/// first, as far as `keeps` wants their offsets.
struct Pair {
    name: String,
    kafka: Vec<Vec<u8>>,
    ours: Vec<Vec<u8>>,
    keeps: fn(i64) -> bool,
}

impl Pair {
    fn topics(&self) -> [(String, &[Vec<u8>]); 2] {
        [
            (format!("kafka-{}", self.name), &self.kafka),
            (format!("ours-{}", self.name), &self.ours),
        ]
    }
}

/// Rewrite `input` as Kafka did. Kafka's file also holds batches written afterwards, which
/// are left out.
fn like_kafka(input: &[Vec<u8>], output: &str) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let output = batches(output);
    let mut kafka = Vec::new();
    let mut ours = Vec::new();
    for batch in input {
        let theirs = counterpart(batch, &output);
        kafka.extend(theirs.map(<[u8]>::to_vec));
        ours.extend(compacted::rewrite_as(batch, theirs));
    }
    (kafka, ours)
}

/// Every codec, compacted once and then again.
fn data_pairs() -> Vec<Pair> {
    let mut pairs = Vec::new();
    for name in DATA {
        let (kafka, ours) = like_kafka(&batches(&format!("{name}.produced")), &format!("{name}.compacted"));
        // Our own rewrite is rewritten, not Kafka's.
        let (kafka_again, ours_again) = like_kafka(&ours, &format!("{name}.compacted-again"));
        pairs.push(Pair {
            name: name.to_string(),
            kafka,
            ours,
            keeps: |_| true,
        });
        pairs.push(Pair {
            name: format!("{name}-again"),
            kafka: kafka_again,
            ours: ours_again,
            keeps: |_| true,
        });
    }
    pairs
}

/// Transactions as Kafka wrote them, and the same with a time to go in every marker.
fn marker_pair() -> Pair {
    let kafka = batches("transactions.produced");
    let ours = kafka
        .iter()
        .map(|b| {
            let control = kascada::batch::parse_header(b).unwrap().is_control();
            let horizon = control.then_some(4_000_000_000_000);
            let rewritten = kascada::batch::rewrite(b, horizon, |_| true).unwrap().unwrap();
            assert_eq!(compacted::has_delete_horizon(&rewritten), control);
            rewritten
        })
        .collect();
    Pair {
        name: "transactions".to_string(),
        kafka,
        ours,
        keeps: |_| true,
    }
}

const LARGE_RECORDS: i64 = 3_000;

/// One batch of several hundred kilobytes, which every codec cuts into several blocks.
/// Every seventh record is a delete.
fn large_batch(compression: Compression) -> Vec<u8> {
    // Digits that repeat too little for the compressed batch to be small.
    let mut state = 1u64;
    let mut digits = || {
        state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        format!("{:016x}", state)
    };
    let records: Vec<Record> = (0..LARGE_RECORDS)
        .map(|i| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: i,
            // The encoder keeps one batch while offset minus sequence stays the same.
            sequence: i as i32,
            timestamp: 1_000_000 + i,
            key: Some(Bytes::from(format!("key-{i}"))),
            value: (i % 7 != 0).then(|| Bytes::from((0..12).map(|_| digits()).collect::<String>())),
            headers: Default::default(),
        })
        .collect();
    // The protocol crate compresses gzip and snappy itself.
    let compress = |input: &mut BytesMut, out: &mut BytesMut, c: Compression| -> anyhow::Result<()> {
        match c {
            Compression::Lz4 => {
                let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
                encoder.write_all(input)?;
                out.extend_from_slice(&encoder.finish()?);
            }
            Compression::Zstd => out.extend_from_slice(&ruzstd::encoding::compress_to_vec(
                &input[..],
                ruzstd::encoding::CompressionLevel::Fastest,
            )),
            _ => unreachable!(),
        }
        Ok(())
    };
    let mut batch = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression,
    };
    match compression {
        Compression::Lz4 | Compression::Zstd => {
            RecordBatchEncoder::encode_with_custom_compression(&mut batch, &records, &options, Some(compress))
        }
        _ => RecordBatchEncoder::encode(&mut batch, &records, &options),
    }
    .unwrap();
    batch.to_vec()
}

/// A large batch in every codec, and the same without a third of its records and with a
/// time for deletes. The first topic holds the batch as it was.
fn large_pairs() -> Vec<Pair> {
    let keeps: fn(i64) -> bool = |offset| offset % 3 != 1;
    [
        ("none", Compression::None),
        ("gzip", Compression::Gzip),
        ("snappy", Compression::Snappy),
        ("lz4", Compression::Lz4),
        ("zstd", Compression::Zstd),
    ]
    .map(|(name, compression)| {
        let batch = large_batch(compression);
        let ours = kascada::batch::rewrite(&batch, Some(4_000_000_000_000), |r| keeps(r.offset))
            .unwrap()
            .unwrap();
        assert!(compacted::has_delete_horizon(&ours), "{name}");
        // Several blocks of 64 KB even as it is written.
        assert!(ours.len() > 200_000, "{name}: {} bytes", ours.len());
        Pair {
            name: format!("large-{name}"),
            kafka: vec![batch],
            ours: vec![ours],
            keeps,
        }
    })
    .into()
}

fn all_pairs() -> Vec<Pair> {
    let mut pairs = data_pairs();
    pairs.push(marker_pair());
    pairs.extend(large_pairs());
    pairs
}

/// What a committed reader of the transactions sees: `z` was aborted.
const COMMITTED: [i64; 9] = [0, 1, 2, 3, 5, 6, 10, 11, 12];

async fn start(dir: &Path) -> (RunningBroker, String) {
    let listener = "127.0.0.1:0=127.0.0.1:0".parse::<Listener>().unwrap();
    let broker = kascada::start(BrokerConfig::new(dir.to_path_buf(), vec![listener]))
        .await
        .unwrap();
    let address = broker.local_addrs()[0].to_string();
    (broker, address)
}

/// A broker whose topics hold exactly these batches.
async fn serving(dir: &Path, pairs: &[Pair]) -> (RunningBroker, String) {
    let (broker, address) = start(dir).await;
    let admin: AdminClient<DefaultClientContext> =
        ClientConfig::new().set("bootstrap.servers", &address).create().unwrap();
    let names: Vec<String> = pairs.iter().flat_map(|p| p.topics().map(|(name, _)| name)).collect();
    let topics: Vec<NewTopic> = names
        .iter()
        .map(|name| NewTopic::new(name, 1, TopicReplication::Fixed(1)))
        .collect();
    for result in admin.create_topics(&topics, &AdminOptions::new()).await.unwrap() {
        result.unwrap();
    }
    broker.shutdown().await;
    for (topic, batches) in pairs.iter().flat_map(Pair::topics) {
        let segment = dir.join(format!("{topic}-0")).join(format!("{:020}.log", 0));
        std::fs::write(segment, batches.concat()).unwrap();
    }
    start(dir).await
}

/// Each record as librdkafka reads it, up to the end of the partition.
fn read(address: &str, topic: &str, isolation: &str) -> Vec<(i64, String)> {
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
    assignment.add_partition_offset(topic, 0, Offset::Beginning).unwrap();
    consumer.assign(&assignment).unwrap();
    let mut records = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        assert!(std::time::Instant::now() < deadline, "no end of {topic}: {records:?}");
        match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => {
                let headers: Vec<_> = m
                    .headers()
                    .map(|h| (0..h.count()).map(|i| h.get(i)).map(|h| (h.key, h.value)).collect())
                    .unwrap_or_else(Vec::new);
                let record = format!("{:?} {:?} {:?} {headers:?}", m.timestamp(), m.key(), m.payload());
                records.push((m.offset(), record));
            }
            Some(Err(KafkaError::PartitionEOF(_))) => return records,
            Some(Err(e)) => panic!("{topic}: {e}"),
            None => {}
        }
    }
}

/// How many records a client must read from the second topic.
fn kept_records(pair: &Pair) -> usize {
    let data = pair
        .kafka
        .iter()
        .filter(|b| !kascada::batch::parse_header(b).unwrap().is_control());
    let records = data.flat_map(|b| compacted::decode(b));
    records.filter(|r| (pair.keeps)(r.offset)).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn librdkafka_reads_rewritten_batches() {
    let dir = tempfile::tempdir().unwrap();
    let pairs = all_pairs();
    let (broker, address) = serving(dir.path(), &pairs).await;
    // A consumer takes about a second to close, so the pairs are read side by side.
    std::thread::scope(|scope| {
        for pair in &pairs {
            let address = &address;
            scope.spawn(move || {
                let [(kafka, _), (ours, _)] = pair.topics();
                let mut expected = read(address, &kafka, "read_uncommitted");
                expected.retain(|r| (pair.keeps)(r.0));
                assert_eq!(expected.len(), kept_records(pair), "{kafka}");
                assert_eq!(read(address, &ours, "read_uncommitted"), expected, "{ours}");
            });
        }
    });
    // The broker tells commit from abort by reading the markers when it starts.
    for topic in ["kafka-transactions", "ours-transactions"] {
        let offsets: Vec<i64> = read(&address, topic, "read_committed").iter().map(|r| r.0).collect();
        assert_eq!(offsets, COMMITTED, "{topic}");
    }
    broker.shutdown().await;
}

/// The lines of ci/RewrittenBatches.java, without the topic.
fn read_with_java(address: &str, isolation: &str, topics: &[String]) -> Vec<Vec<String>> {
    let classpath = std::env::var("KAFKA_CLASSPATH").expect("KAFKA_CLASSPATH, Apache Kafka's libs/*");
    let java = std::env::var("JAVA_HOME").map_or("java".to_string(), |home| format!("{home}/bin/java"));
    let out = Command::new(java)
        .args(["-cp", &classpath, "ci/RewrittenBatches.java", address, isolation])
        .args(topics)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stderr(std::process::Stdio::inherit())
        .output()
        .unwrap();
    assert!(out.status.success(), "the Java client failed");
    let out = String::from_utf8(out.stdout).unwrap();
    topics
        .iter()
        .map(|t| {
            let lines = out.lines().filter_map(|l| l.strip_prefix(&format!("{t}\t")));
            lines.map(str::to_string).collect()
        })
        .collect()
}

/// The offset a line of ci/RewrittenBatches.java begins with.
fn offset_of(line: &str) -> i64 {
    line.split('\t').next().unwrap().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Java client: ci/java-client-test.sh runs it"]
async fn the_java_client_reads_rewritten_batches() {
    let dir = tempfile::tempdir().unwrap();
    let pairs = all_pairs();
    let (broker, address) = serving(dir.path(), &pairs).await;
    let topics: Vec<String> = pairs.iter().flat_map(|p| p.topics().map(|(name, _)| name)).collect();
    let read = read_with_java(&address, "read_uncommitted", &topics);
    for (pair, read) in pairs.iter().zip(read.chunks(2)) {
        let mut expected = read[0].clone();
        expected.retain(|line| (pair.keeps)(offset_of(line)));
        assert_eq!(expected.len(), kept_records(pair), "kafka-{}", pair.name);
        assert_eq!(read[1], expected, "ours-{}", pair.name);
    }
    let topics = ["kafka-transactions", "ours-transactions"].map(str::to_string);
    for read in read_with_java(&address, "read_committed", &topics) {
        let offsets: Vec<i64> = read.iter().map(|l| offset_of(l)).collect();
        assert_eq!(offsets, COMMITTED);
    }
    broker.shutdown().await;
}
