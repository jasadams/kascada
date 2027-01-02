//! End-to-end tests with librdkafka, the client Arcstream's Rust services and FlareDB use.

mod support;

use bytes::{Bytes, BytesMut};
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use kascada::groups::GroupConfig;
use kascada::{BrokerConfig, Listener, RunningBroker};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::time::Duration;
use support::serve::{LOGGED, serve};

async fn start(dir: &Path) -> (RunningBroker, String) {
    start_advertising(dir, "127.0.0.1:0").await
}

async fn start_advertising(dir: &Path, advertised: &str) -> (RunningBroker, String) {
    let mut config = BrokerConfig::new(
        dir.to_path_buf(),
        vec![format!("127.0.0.1:0={advertised}").parse::<Listener>().unwrap()],
    );
    config.groups = GroupConfig {
        initial_rebalance_delay: Duration::ZERO,
        ..GroupConfig::default()
    };
    config.compaction_check_interval = Duration::from_millis(200);
    let broker = kascada::start(config).await.unwrap();
    let addr = broker.local_addrs()[0].to_string();
    (broker, addr)
}

fn producer(addr: &str, extra: &[(&str, &str)]) -> FutureProducer {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", addr).set("message.timeout.ms", "10000");
    for (k, v) in extra {
        c.set(*k, *v);
    }
    c.create().unwrap()
}

fn consumer<C: rdkafka::config::FromClientConfig>(addr: &str, group: &str, extra: &[(&str, &str)]) -> C {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", addr)
        .set("group.id", group)
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("session.timeout.ms", "6000")
        .set("heartbeat.interval.ms", "500");
    for (k, v) in extra {
        c.set(*k, *v);
    }
    c.create().unwrap()
}

fn admin(addr: &str) -> AdminClient<DefaultClientContext> {
    ClientConfig::new().set("bootstrap.servers", addr).create().unwrap()
}

async fn create_topic(addr: &str, name: &str, partitions: i32, configs: &[(&str, &str)]) {
    let mut topic = NewTopic::new(name, partitions, TopicReplication::Fixed(1));
    for (k, v) in configs {
        topic = topic.set(k, v);
    }
    let results = admin(addr).create_topics([&topic], &AdminOptions::new()).await.unwrap();
    assert!(results[0].is_ok(), "create {name}: {:?}", results[0]);
}

async fn send(p: &FutureProducer, topic: &str, partition: Option<i32>, key: &str, value: &str, ts: i64) -> (i32, i64) {
    let mut record = FutureRecord::to(topic)
        .key(key)
        .payload(value)
        .timestamp(ts)
        .headers(OwnedHeaders::new().insert(Header {
            key: "h",
            value: Some(key),
        }));
    if let Some(p) = partition {
        record = record.partition(p);
    }
    let delivery = p.send(record, Duration::from_secs(10)).await.unwrap();
    (delivery.partition, delivery.offset)
}

/// Read every message from the start of each partition via manual assignment.
fn read_all(addr: &str, topic: &str, partitions: i32, expected: usize) -> Vec<(i32, i64, String, String, i64)> {
    let c: BaseConsumer = consumer(addr, "reader", &[]);
    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition_offset(topic, p, Offset::Beginning).unwrap();
    }
    c.assign(&tpl).unwrap();
    let mut out = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while out.len() < expected && std::time::Instant::now() < deadline {
        if let Some(m) = c.poll(Duration::from_millis(200)) {
            let m = m.unwrap();
            out.push((
                m.partition(),
                m.offset(),
                String::from_utf8(m.key().unwrap().to_vec()).unwrap(),
                String::from_utf8(m.payload().unwrap().to_vec()).unwrap(),
                m.timestamp().to_millis().unwrap(),
            ));
            let header = m.headers().unwrap().get(0);
            assert_eq!(header.key, "h");
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn produce_and_consume_compressed_batches_with_keys_and_timestamps() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "events", 3, &[]).await;
    // The settings Arcstream's event producer uses in backfill mode.
    let p = producer(
        &addr,
        &[
            ("compression.type", "lz4"),
            ("linger.ms", "100"),
            ("batch.size", "1000000"),
        ],
    );
    let mut sent = Vec::new();
    let mut futures = Vec::new();
    for i in 0..300 {
        let key = format!("tenant-{}", i % 5);
        let value = format!("event-{i}");
        let ts = 1_700_000_000_000 + i;
        sent.push((key.clone(), value.clone(), ts));
        let p = p.clone();
        futures.push(tokio::spawn(
            async move { send(&p, "events", None, &key, &value, ts).await },
        ));
    }
    for f in futures {
        f.await.unwrap();
    }
    let mut got = read_all(&addr, "events", 3, 300);
    assert_eq!(got.len(), 300);
    // Same key, same partition; per-partition order preserved.
    let mut partition_of = BTreeMap::new();
    for (p, _, key, _, _) in &got {
        assert_eq!(*partition_of.entry(key.clone()).or_insert(*p), *p);
    }
    got.sort_by_key(|g| g.3.trim_start_matches("event-").parse::<i64>().unwrap());
    for ((_, _, key, value, ts), (skey, svalue, sts)) in got.iter().zip(&sent) {
        assert_eq!((key, value, ts), (skey, svalue, sts));
    }
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn data_and_committed_offsets_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "durable", 2, &[]).await;
    let p = producer(&addr, &[("acks", "all")]);
    for i in 0..50 {
        send(
            &p,
            "durable",
            Some(i % 2),
            &format!("k{i}"),
            &format!("v{i}"),
            1_000 + i as i64,
        )
        .await;
    }
    drop(p);
    // A consumer that assigns partitions itself (as Flink does) commits offsets.
    let c: BaseConsumer = consumer(&addr, "flink-like", &[]);
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("durable", 0, Offset::Offset(10)).unwrap();
    tpl.add_partition_offset("durable", 1, Offset::Offset(20)).unwrap();
    c.commit(&tpl, CommitMode::Sync).unwrap();
    drop(c);
    broker.shutdown().await;

    let (broker, addr) = start(dir.path()).await;
    assert_eq!(read_all(&addr, "durable", 2, 50).len(), 50);
    let c: BaseConsumer = consumer(&addr, "flink-like", &[]);
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition("durable", 0);
    tpl.add_partition("durable", 1);
    let committed = c.committed_offsets(tpl, Duration::from_secs(10)).unwrap();
    assert_eq!(
        committed.find_partition("durable", 0).unwrap().offset(),
        Offset::Offset(10)
    );
    assert_eq!(
        committed.find_partition("durable", 1).unwrap().offset(),
        Offset::Offset(20)
    );
    // New messages continue the offsets.
    let p = producer(&addr, &[]);
    let (_, offset) = send(&p, "durable", Some(0), "k", "after-restart", 5_000).await;
    assert_eq!(offset, 25);
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn consumer_group_shares_partitions_and_resumes_from_commits() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "shared", 4, &[]).await;
    let p = producer(&addr, &[]);
    for i in 0..40 {
        send(&p, "shared", Some(i % 4), "k", &format!("v{i}"), 1_000).await;
    }

    let a: StreamConsumer = consumer(&addr, "query-api-events", &[]);
    a.subscribe(&["shared"]).unwrap();
    let b: StreamConsumer = consumer(&addr, "query-api-events", &[]);
    b.subscribe(&["shared"]).unwrap();

    // Both members consume until every message is seen, committing each one.
    let mut seen = HashSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while seen.len() < 40 && tokio::time::Instant::now() < deadline {
        let next = tokio::select! {
            m = a.recv() => (m, &a),
            m = b.recv() => (m, &b),
            _ = tokio::time::sleep(Duration::from_millis(200)) => continue,
        };
        let (m, c) = next;
        let m = m.unwrap();
        seen.insert((m.partition(), m.offset()));
        c.commit_message(&m, CommitMode::Sync).unwrap();
    }
    assert_eq!(seen.len(), 40);
    // Assignments are disjoint and cover every partition.
    let pa: HashSet<i32> = a
        .assignment()
        .unwrap()
        .elements()
        .iter()
        .map(|e| e.partition())
        .collect();
    let pb: HashSet<i32> = b
        .assignment()
        .unwrap()
        .elements()
        .iter()
        .map(|e| e.partition())
        .collect();
    assert!(pa.is_disjoint(&pb), "{pa:?} and {pb:?} overlap");
    assert_eq!(pa.len() + pb.len(), 4);
    drop(a);
    drop(b);
    broker.shutdown().await;

    // After a restart a new member picks up where the group left off.
    let (broker, addr) = start(dir.path()).await;
    let p = producer(&addr, &[]);
    for i in 0..4 {
        send(&p, "shared", Some(i), "k", "new", 2_000).await;
    }
    let c: StreamConsumer = consumer(&addr, "query-api-events", &[]);
    c.subscribe(&["shared"]).unwrap();
    let mut fresh = Vec::new();
    while fresh.len() < 4 {
        let m = tokio::time::timeout(Duration::from_secs(30), c.recv())
            .await
            .unwrap()
            .unwrap();
        fresh.push(String::from_utf8(m.payload().unwrap().to_vec()).unwrap());
    }
    assert!(fresh.iter().all(|v| v == "new"), "re-read old messages: {fresh:?}");
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idempotent_producer_writes_each_message_once_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "idem", 1, &[]).await;
    let p = producer(&addr, &[("enable.idempotence", "true"), ("linger.ms", "5")]);
    let futures: Vec<_> = (0..500)
        .map(|i| {
            let p = p.clone();
            tokio::spawn(async move { send(&p, "idem", Some(0), "k", &format!("{i}"), 1_000).await })
        })
        .collect();
    for f in futures {
        f.await.unwrap();
    }
    p.flush(Duration::from_secs(10)).unwrap();
    let got = read_all(&addr, "idem", 1, 500);
    assert_eq!(got.len(), 500);
    let offsets: Vec<i64> = got.iter().map(|g| g.1).collect();
    assert_eq!(offsets, (0..500).collect::<Vec<_>>());
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topics_are_auto_created_and_administered() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    // Producing to an unknown topic creates it, as Redpanda's dev mode does.
    let p = producer(&addr, &[]);
    let (partition, offset) = send(&p, "raw-events", None, "k", "v", 1).await;
    assert_eq!((partition, offset), (0, 0));

    let a = admin(&addr);
    let unsupported = NewTopic::new("unsupported", 1, TopicReplication::Fixed(1)).set("min.insync.replicas", "2");
    let r = a.create_topics([&unsupported], &AdminOptions::new()).await.unwrap();
    assert!(r[0].is_err(), "a setting must be refused, not ignored");
    let replicated = NewTopic::new("replicated", 1, TopicReplication::Fixed(3));
    assert!(a.create_topics([&replicated], &AdminOptions::new()).await.unwrap()[0].is_err());
    create_topic(&addr, "short", 2, &[("retention.ms", "60000")]).await;
    let dup = NewTopic::new("short", 2, TopicReplication::Fixed(1));
    assert!(a.create_topics([&dup], &AdminOptions::new()).await.unwrap()[0].is_err());

    let md = p.client().fetch_metadata(None, Duration::from_secs(5)).unwrap();
    let mut names: Vec<&str> = md.topics().iter().map(|t| t.name()).collect();
    names.sort();
    assert_eq!(names, ["raw-events", "short"]);
    assert_eq!(
        md.topics()
            .iter()
            .find(|t| t.name() == "short")
            .unwrap()
            .partitions()
            .len(),
        2
    );

    let deleted = a.delete_topics(&["short"], &AdminOptions::new()).await.unwrap();
    assert!(deleted[0].is_ok());
    // Consumers do not ask for auto-creation, so the deleted topic stays gone.
    let c: BaseConsumer = consumer(&addr, "inspect", &[]);
    let md = c.fetch_metadata(Some("short"), Duration::from_secs(5)).unwrap();
    assert_eq!(
        md.topics()[0].error(),
        Some(rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART)
    );
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_reads_a_recreated_topic_from_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    let p = producer(&addr, &[]);

    // Read `count` messages as group "readers", committing each one.
    let consume = async |count: usize| {
        let c: StreamConsumer = consumer(&addr, "readers", &[]);
        c.subscribe(&["phoenix"]).unwrap();
        let mut values = Vec::new();
        while values.len() < count {
            let m = tokio::time::timeout(Duration::from_secs(30), c.recv())
                .await
                .unwrap()
                .unwrap();
            values.push(String::from_utf8(m.payload().unwrap().to_vec()).unwrap());
            c.commit_message(&m, CommitMode::Sync).unwrap();
        }
        values
    };

    create_topic(&addr, "phoenix", 1, &[]).await;
    for i in 0..5 {
        send(&p, "phoenix", Some(0), "k", &format!("old-{i}"), 1_000).await;
    }
    assert_eq!(consume(5).await, ["old-0", "old-1", "old-2", "old-3", "old-4"]);

    let deleted = admin(&addr)
        .delete_topics(&["phoenix"], &AdminOptions::new())
        .await
        .unwrap();
    assert!(deleted[0].is_ok());
    create_topic(&addr, "phoenix", 1, &[]).await;
    // More messages than the old position, so a consumer that kept it would skip some.
    let p = producer(&addr, &[]);
    for i in 0..8 {
        send(&p, "phoenix", Some(0), "k", &format!("new-{i}"), 2_000).await;
    }
    assert_eq!(consume(2).await, ["new-0", "new-1"]);
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn groups_that_only_commit_offsets_are_listed_until_their_topic_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "assigned", 1, &[]).await;
    // A consumer that assigns partitions itself (as Flink does) commits offsets without joining.
    let c: BaseConsumer = consumer(&addr, "flink-like", &[]);
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("assigned", 0, Offset::Offset(3)).unwrap();
    c.commit(&tpl, CommitMode::Sync).unwrap();

    // (name, protocol type, state) of every group the client can list.
    let groups = || -> Vec<(String, String, String)> {
        let inspect: BaseConsumer = consumer(&addr, "inspect", &[]);
        let list = inspect.fetch_group_list(None, Duration::from_secs(10)).unwrap();
        list.groups()
            .iter()
            .map(|g| (g.name().into(), g.protocol_type().into(), g.state().into()))
            .collect()
    };
    assert_eq!(groups(), [("flink-like".into(), String::new(), "Empty".into())]);

    let deleted = admin(&addr)
        .delete_topics(&["assigned"], &AdminOptions::new())
        .await
        .unwrap();
    assert!(deleted[0].is_ok());
    assert_eq!(groups(), []);
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn offsets_can_be_looked_up_by_time_and_watermarks() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "timed", 1, &[]).await;
    let p = producer(&addr, &[]);
    for i in 0..10 {
        send(&p, "timed", Some(0), "k", "v", 10_000 + i * 1_000).await;
    }
    let c: BaseConsumer = consumer(&addr, "lookup", &[]);
    let (low, high) = c.fetch_watermarks("timed", 0, Duration::from_secs(5)).unwrap();
    assert_eq!((low, high), (0, 10));
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("timed", 0, Offset::Offset(14_500)).unwrap();
    let found = c.offsets_for_times(tpl, Duration::from_secs(5)).unwrap();
    assert_eq!(found.find_partition("timed", 0).unwrap().offset(), Offset::Offset(5));
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamp_lookups_work_inside_every_compression_codec() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    for codec in ["gzip", "snappy", "lz4", "zstd"] {
        let topic = format!("ts-{codec}");
        create_topic(&addr, &topic, 1, &[]).await;
        // A long linger puts all ten records in one compressed batch.
        let p = producer(&addr, &[("compression.type", codec), ("linger.ms", "500")]);
        // Queue in timestamp order without waiting, so they share one batch.
        let deliveries: Vec<_> = (0..10)
            .map(|i| {
                p.send_result(
                    FutureRecord::to(&topic)
                        .partition(0)
                        .key("k")
                        .payload("value")
                        .timestamp(10_000 + i * 1_000)
                        .headers(OwnedHeaders::new().insert(Header {
                            key: "h",
                            value: Some("k"),
                        })),
                )
                .unwrap()
            })
            .collect();
        for d in deliveries {
            d.await.unwrap().unwrap();
        }
        let c: BaseConsumer = consumer(&addr, "lookup", &[]);
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, 0, Offset::Offset(14_500)).unwrap();
        let found = c.offsets_for_times(tpl, Duration::from_secs(5)).unwrap();
        assert_eq!(
            found.find_partition(&topic, 0).unwrap().offset(),
            Offset::Offset(5),
            "{codec}"
        );
        assert_eq!(read_all(&addr, &topic, 1, 10).len(), 10, "{codec}");
    }
    broker.shutdown().await;
}

/// The transactions are written through the broker's own types, so that an open one
/// can be left in the middle of the others.
#[tokio::test(flavor = "multi_thread")]
async fn a_committed_reader_skips_aborted_and_open_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "txn", 1, &[]).await;
    let partition = broker.broker.topics.partition("txn", 0).unwrap();
    // Producer ID, value, and how its transaction ends after that record.
    let script = [
        (1, "committed-1", None),
        (2, "aborted-1", None),
        (1, "committed-2", Some((1, true))),
        (2, "aborted-2", Some((2, false))),
        (2, "committed-3", Some((2, true))),
        (3, "open", None),
    ];
    let mut sequences = BTreeMap::new();
    for (producer_id, value, end) in script {
        let sequence = sequences.entry(producer_id).or_insert(0);
        let record = Record {
            transactional: true,
            control: false,
            partition_leader_epoch: 0,
            producer_id,
            producer_epoch: 0,
            timestamp_type: TimestampType::Creation,
            offset: 0,
            sequence: *sequence,
            timestamp: 1_000,
            key: None,
            value: Some(Bytes::from(value)),
            headers: Default::default(),
            delete_horizon: false,
        };
        *sequence += 1;
        let mut records = BytesMut::new();
        let options = RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        };
        RecordBatchEncoder::encode(&mut records, [&record], &options).unwrap();
        let batches = kascada::batch::split_and_validate(&records).unwrap();
        {
            let mut log = partition.log.lock().unwrap();
            log.register_producer(producer_id, 0);
            log.append(&records, &batches).unwrap();
        }
        if let Some((producer_id, commit)) = end {
            partition.write_marker(producer_id, 0, commit).unwrap();
        }
    }

    for (isolation, expected) in [
        ("read_committed", vec!["committed-1", "committed-2", "committed-3"]),
        (
            "read_uncommitted",
            vec![
                "committed-1",
                "aborted-1",
                "committed-2",
                "aborted-2",
                "committed-3",
                "open",
            ],
        ),
    ] {
        let c: BaseConsumer = consumer(
            &addr,
            isolation,
            &[("isolation.level", isolation), ("enable.partition.eof", "true")],
        );
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("txn", 0, Offset::Beginning).unwrap();
        c.assign(&tpl).unwrap();
        let mut got = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            assert!(std::time::Instant::now() < deadline, "no end of partition: {got:?}");
            match c.poll(Duration::from_millis(200)) {
                Some(Ok(m)) => got.push(String::from_utf8(m.payload().unwrap().to_vec()).unwrap()),
                Some(Err(KafkaError::PartitionEOF(_))) => break,
                Some(Err(e)) => panic!("{e}"),
                None => {}
            }
        }
        assert_eq!(got, expected, "{isolation}");
    }
    broker.shutdown().await;
}

/// Every record of partitions 0 and 1 as a reader at this isolation level sees them,
/// those of partition 0 first and each partition's in the order read.
fn read_to_end(addr: &str, topic: &str, isolation: &str) -> Vec<String> {
    let c: BaseConsumer = consumer(
        addr,
        isolation,
        &[("isolation.level", isolation), ("enable.partition.eof", "true")],
    );
    let mut tpl = TopicPartitionList::new();
    for p in 0..2 {
        tpl.add_partition_offset(topic, p, Offset::Beginning).unwrap();
    }
    c.assign(&tpl).unwrap();
    let mut got = Vec::new();
    let mut ended = HashSet::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while ended.len() < 2 {
        assert!(std::time::Instant::now() < deadline, "no end of partition: {got:?}");
        match c.poll(Duration::from_millis(200)) {
            Some(Ok(m)) => got.push((m.partition(), String::from_utf8(m.payload().unwrap().to_vec()).unwrap())),
            Some(Err(KafkaError::PartitionEOF(p))) => {
                ended.insert(p);
            }
            Some(Err(e)) => panic!("{e}"),
            None => {}
        }
    }
    got.sort_by_key(|(partition, _)| *partition);
    got.into_iter().map(|(_, value)| value).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transactional_producer_commits_and_aborts() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    create_topic(&addr, "t", 2, &[]).await;
    let p = producer(&addr, &[("transactional.id", "librdkafka")]);
    let timeout = Duration::from_secs(20);
    p.init_transactions(timeout).unwrap();
    let write = async |prefix: &str| {
        for partition in 0..2 {
            let value = format!("{prefix}-{partition}");
            send(&p, "t", Some(partition), "k", &value, 1_700_000_000_000).await;
        }
    };
    for (prefix, commit) in [("first", true), ("dropped", false), ("second", true)] {
        p.begin_transaction().unwrap();
        write(prefix).await;
        if commit {
            p.commit_transaction(timeout).unwrap();
        } else {
            p.abort_transaction(timeout).unwrap();
        }
    }
    p.begin_transaction().unwrap();
    write("open").await;

    let committed = ["first-0", "second-0", "first-1", "second-1"];
    assert_eq!(read_to_end(&addr, "t", "read_committed"), committed);
    let all = [
        "first-0",
        "dropped-0",
        "second-0",
        "open-0",
        "first-1",
        "dropped-1",
        "second-1",
        "open-1",
    ];
    assert_eq!(read_to_end(&addr, "t", "read_uncommitted"), all);

    // Consumer offsets inside a transaction: they count once it commits.
    let reader: BaseConsumer = consumer(&addr, "in-a-transaction", &[]);
    reader.subscribe(&["t"]).unwrap();
    let group = loop {
        reader.poll(Duration::from_millis(100));
        if reader.assignment().unwrap().count() == 2 {
            break reader.group_metadata().unwrap();
        }
    };
    let position = |offset| {
        let mut offsets = TopicPartitionList::new();
        offsets.add_partition_offset("t", 0, Offset::Offset(offset)).unwrap();
        offsets
    };
    let committed = || {
        let all = reader.committed(timeout).unwrap();
        all.find_partition("t", 0).unwrap().offset()
    };
    p.send_offsets_to_transaction(&position(1), &group, timeout).unwrap();
    p.commit_transaction(timeout).unwrap();
    assert_eq!(committed(), Offset::Offset(1));
    p.begin_transaction().unwrap();
    p.send_offsets_to_transaction(&position(2), &group, timeout).unwrap();
    p.abort_transaction(timeout).unwrap();
    assert_eq!(committed(), Offset::Offset(1));
    broker.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_carries_on_after_the_broker_is_killed() {
    let mut broker = serve(&[], &LOGGED).await;
    let addr = broker.address.clone();
    let timeout = Duration::from_secs(30);
    for (topic, commit) in [("committed", true), ("aborted", false)] {
        create_topic(&addr, topic, 2, &[]).await;
        let p = producer(&addr, &[("transactional.id", topic)]);
        p.init_transactions(timeout).unwrap();
        p.begin_transaction().unwrap();
        let write = async |prefix: &str| {
            for partition in 0..2 {
                let value = format!("{prefix}-{partition}");
                send(&p, topic, Some(partition), "k", &value, 1_700_000_000_000).await;
            }
        };
        write("before").await;
        broker.kill_and_restart().await;
        // The same producer, which knows nothing of a new start.
        write("after").await;
        if commit {
            p.commit_transaction(timeout).unwrap();
        } else {
            p.abort_transaction(timeout).unwrap();
        }
        let all = ["before-0", "after-0", "before-1", "after-1"];
        assert_eq!(read_to_end(&addr, topic, "read_uncommitted"), all, "{topic}");
        let seen: &[&str] = if commit { &all } else { &[] };
        assert_eq!(read_to_end(&addr, topic, "read_committed"), seen, "{topic}");
    }
}

/// A partition is given up while the client still waits to hear where it starts, then given
/// back with a committed offset. The late answer must not move it.
/// The cause and how to avoid it are in docs/client-problems.md.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails because of a fault in librdkafka 2.16.0: run it after updating rdkafka"]
async fn a_late_starting_offset_does_not_repeat_records() {
    a_late_starting_offset("earliest").await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails because of a fault in librdkafka 2.16.0: run it after updating rdkafka"]
async fn a_late_starting_offset_does_not_skip_records() {
    a_late_starting_offset("latest").await;
}

async fn a_late_starting_offset(reset: &'static str) {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (_broker, broker_addr) = start_advertising(dir.path(), &addr).await;
    let is_held = support::relay::hold_first_list_offsets(listener, broker_addr);

    create_topic(&addr, "t", 1, &[]).await;
    let p = producer(&addr, &[]);
    for n in 0..20 {
        send(&p, "t", Some(0), "k", &n.to_string(), 1).await;
    }
    let received = tokio::task::spawn_blocking(move || {
        // Small fetches, so that the client hasn't read everything when the answer comes.
        let small = ("fetch.message.max.bytes", "100");
        let c: BaseConsumer = consumer(&addr, "g", &[("auto.offset.reset", reset), small]);
        let mut partition = TopicPartitionList::new();
        partition.add_partition("t", 0);
        c.assign(&partition).unwrap();
        is_held.recv_timeout(Duration::from_secs(10)).unwrap();
        c.unassign().unwrap();

        let mut ten = TopicPartitionList::new();
        ten.add_partition_offset("t", 0, Offset::Offset(10)).unwrap();
        c.commit(&ten, CommitMode::Sync).unwrap();
        c.assign(&partition).unwrap();
        let mut received = Vec::new();
        while let Some(m) = c.poll(Duration::from_secs(5)) {
            received.push(m.unwrap().offset());
        }
        received
    })
    .await
    .unwrap();
    assert_eq!(received, (10..20).collect::<Vec<i64>>());
}

/// One record of a compacted topic: offset, key, value (none for a delete) and time.
type Latest = (i64, String, Option<String>, i64);

fn record(offset: i64, key: &str, value: Option<&str>, time: i64) -> Latest {
    (offset, key.into(), value.map(Into::into), time)
}

/// Everything from `offset` to the end, as librdkafka reads it at this isolation level.
fn read_from(addr: &str, topic: &str, offset: Offset, isolation: &str) -> Vec<Latest> {
    let c: BaseConsumer = consumer(
        addr,
        "compacted-reader",
        &[
            ("enable.partition.eof", "true"),
            ("check.crcs", "true"),
            ("isolation.level", isolation),
        ],
    );
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(topic, 0, offset).unwrap();
    c.assign(&assignment).unwrap();
    let mut out = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        assert!(std::time::Instant::now() < deadline, "no end of {topic}");
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        match c.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => out.push((
                m.offset(),
                text(m.key().unwrap()),
                m.payload().map(text),
                m.timestamp().to_millis().unwrap(),
            )),
            Some(Err(KafkaError::PartitionEOF(_))) => return out,
            Some(Err(e)) => panic!("{e}"),
            None => {}
        }
    }
}

async fn settles(addr: &str, topic: &str, isolation: &'static str, expected: &[Latest]) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let (a, t) = (addr.to_string(), topic.to_string());
        let got = tokio::task::spawn_blocking(move || read_from(&a, &t, Offset::Beginning, isolation))
            .await
            .unwrap();
        if got == expected {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{topic} {isolation}: {got:?}, not {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Queue a record, so that those queued together go in one batch.
fn queue(p: &FutureProducer, topic: &str, key: &str, value: Option<&str>, time: i64) {
    let mut record: FutureRecord<str, str> = FutureRecord::to(topic).partition(0).key(key).timestamp(time);
    if let Some(value) = value {
        record = record.payload(value);
    }
    // The flush that follows reports what fails.
    drop(p.send_result(record).map_err(|(e, _)| e).unwrap());
}

/// The codecs of the batches in a partition's segment files.
fn codecs_in(dir: &Path) -> HashSet<i16> {
    let mut codecs = HashSet::new();
    for file in std::fs::read_dir(dir).unwrap() {
        let path = file.unwrap().path();
        if path.extension().is_none_or(|e| e != "log") {
            continue;
        }
        let bytes = std::fs::read(path).unwrap();
        let mut at = 0;
        while at < bytes.len() {
            let header = kascada::batch::parse_header(&bytes[at..]).unwrap();
            if !header.is_control() {
                codecs.insert(header.attributes & 7);
            }
            at += header.size;
        }
    }
    codecs
}

#[tokio::test(flavor = "multi_thread")]
async fn a_compacted_topic_is_written_deleted_and_read_in_every_codec() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, addr) = start(dir.path()).await;
    let mut topics = Vec::new();
    for (number, codec) in ["none", "gzip", "snappy", "lz4", "zstd"].into_iter().enumerate() {
        topics.push((number as i16, codec, format!("compacted-{codec}")));
    }
    let started = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let t = started - 10_000;
    // The codecs are written and read side by side.
    let runs = topics.into_iter().map(|(number, codec, topic)| {
        let (addr, data) = (addr.clone(), dir.path().to_path_buf());
        tokio::spawn(async move {
            let settings = [
                ("cleanup.policy", "compact"),
                ("segment.ms", "1000"),
                ("min.cleanable.dirty.ratio", "0.01"),
            ];
            create_topic(&addr, &topic, 1, &settings).await;
            let p = producer(&addr, &[("compression.type", codec), ("linger.ms", "100")]);
            let value = |v: &str| format!("{v}-{}", "x".repeat(100));
            queue(&p, &topic, "a", Some(&value("1")), t); // 0
            queue(&p, &topic, "b", Some(&value("1")), t + 100); // 1
            queue(&p, &topic, "a", Some(&value("2")), t + 200); // 2
            queue(&p, &topic, "gone", Some(&value("1")), t + 300); // 3
            queue(&p, &topic, "gone", None, t + 400); // 4
            queue(&p, &topic, "b", Some(&value("2")), t + 500); // 5
            p.flush(Duration::from_secs(30)).unwrap();

            // A committed transaction and an aborted one: 6 and 7, and the marker 8;
            // 9 and 10, and the marker 11.
            let x = producer(
                &addr,
                &[
                    ("compression.type", codec),
                    ("linger.ms", "100"),
                    ("transactional.id", &topic),
                ],
            );
            x.init_transactions(Duration::from_secs(30)).unwrap();
            x.begin_transaction().unwrap();
            queue(&x, &topic, "c", Some(&value("committed")), t + 600);
            queue(&x, &topic, "d", Some(&value("committed")), t + 700);
            x.commit_transaction(Duration::from_secs(30)).unwrap();
            x.begin_transaction().unwrap();
            queue(&x, &topic, "c", Some(&value("aborted")), t + 800);
            queue(&x, &topic, "only-aborted", Some(&value("aborted")), t + 900);
            x.flush(Duration::from_secs(30)).unwrap();
            x.abort_transaction(Duration::from_secs(30)).unwrap();

            // Seal what was written.
            tokio::time::sleep(Duration::from_millis(1200)).await;
            queue(&p, &topic, "roll", Some("r"), started); // 12
            p.flush(Duration::from_secs(30)).unwrap();

            let left = [
                record(2, "a", Some(&value("2")), t + 200),
                record(4, "gone", None, t + 400),
                record(5, "b", Some(&value("2")), t + 500),
                record(6, "c", Some(&value("committed")), t + 600),
                record(7, "d", Some(&value("committed")), t + 700),
                record(12, "roll", Some("r"), started),
            ];
            for isolation in ["read_committed", "read_uncommitted"] {
                settles(&addr, &topic, isolation, &left).await;
                // From an offset that is gone, and from one in the middle of the log.
                for (from, first) in [(0, 0), (1, 0), (3, 1), (8, 5)] {
                    let (a, n) = (addr.clone(), topic.clone());
                    let got = tokio::task::spawn_blocking(move || read_from(&a, &n, Offset::Offset(from), isolation))
                        .await
                        .unwrap();
                    assert_eq!(got, left[first..], "{topic} {isolation} from {from}");
                }
            }
            // By time: the first record left at or after it.
            let c: BaseConsumer = consumer(&addr, "compacted-times", &[]);
            // A marker has the time it was written, and counts, as in Kafka.
            for (time, offset) in [(t, 2), (t + 250, 4), (t + 500, 5), (t + 800, 8)] {
                let mut ask = TopicPartitionList::new();
                ask.add_partition_offset(&topic, 0, Offset::Offset(time)).unwrap();
                let found = c.offsets_for_times(ask, Duration::from_secs(30)).unwrap();
                assert_eq!(
                    found.find_partition(&topic, 0).unwrap().offset(),
                    Offset::Offset(offset),
                    "{topic} at {time}"
                );
            }
            // The records are still in the codec they came in.
            assert!(
                codecs_in(&data.join(format!("{topic}-0"))).contains(&number),
                "{topic} is not stored as {codec}"
            );
        })
    });
    for run in runs.collect::<Vec<_>>() {
        run.await.unwrap();
    }
    broker.shutdown().await;
}
