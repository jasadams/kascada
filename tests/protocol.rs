//! Wire-level tests at specific API versions, which real clients may not negotiate.

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::describe_log_dirs_request::DescribableLogDirTopic;
use kafka_protocol::messages::describe_log_dirs_response::DescribeLogDirsResult;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use kascada::{BrokerConfig, Listener, RunningBroker};
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct Client {
    stream: TcpStream,
    correlation: i32,
}

impl Client {
    async fn connect(broker: &RunningBroker) -> Client {
        Client {
            stream: TcpStream::connect(broker.local_addrs()[0]).await.unwrap(),
            correlation: 0,
        }
    }

    async fn send<R: Request>(&mut self, version: i16, request: R) -> R::Response {
        self.correlation += 1;
        let mut header = RequestHeader::default();
        header.request_api_key = R::KEY;
        header.request_api_version = version;
        header.correlation_id = self.correlation;
        header.client_id = Some(StrBytes::from_static_str("protocol-test"));
        let mut buf = BytesMut::new();
        header.encode(&mut buf, R::header_version(version)).unwrap();
        request.encode(&mut buf, version).unwrap();
        self.stream.write_i32(buf.len() as i32).await.unwrap();
        self.stream.write_all(&buf).await.unwrap();
        let len = self.stream.read_i32().await.expect("broker closed the connection");
        let mut body = vec![0u8; len as usize];
        self.stream.read_exact(&mut body).await.unwrap();
        let mut body = Bytes::from(body);
        let header = ResponseHeader::decode(&mut body, R::Response::header_version(version)).unwrap();
        assert_eq!(header.correlation_id, self.correlation);
        R::Response::decode(&mut body, version).unwrap()
    }
}

async fn start() -> (RunningBroker, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let broker = kascada::start(config(dir.path())).await.unwrap();
    (broker, dir)
}

fn config(dir: &Path) -> BrokerConfig {
    let listener: Listener = "127.0.0.1:0=127.0.0.1:0".parse().unwrap();
    BrokerConfig::new(dir.to_path_buf(), vec![listener])
}

fn name(s: &'static str) -> TopicName {
    TopicName(StrBytes::from_static_str(s))
}

async fn create(client: &mut Client, topic: &'static str, partitions: i32) {
    let mut t = CreatableTopic::default();
    t.name = name(topic);
    t.num_partitions = partitions;
    t.replication_factor = 1;
    let mut req = CreateTopicsRequest::default();
    req.topics.push(t);
    req.timeout_ms = 5000;
    let resp = client.send(5, req).await;
    assert_eq!(resp.topics[0].error_code, 0);
}

fn batch(value_bytes: usize) -> Bytes {
    let record = Record {
        transactional: false,
        control: false,
        partition_leader_epoch: 0,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: -1,
        timestamp: 1_000,
        key: None,
        value: Some(Bytes::from(vec![b'x'; value_bytes])),
        headers: Default::default(),
        delete_horizon: false,
    };
    let mut buf = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut buf, [&record], &options).unwrap();
    buf.freeze()
}

async fn produce(client: &mut Client, topic: &'static str, partition: i32, records: Bytes) {
    assert_eq!(try_produce(client, topic, partition, records).await, 0);
}

/// Produce and return the partition's error code.
async fn try_produce(client: &mut Client, topic: &'static str, partition: i32, records: Bytes) -> i16 {
    let mut p = PartitionProduceData::default();
    p.index = partition;
    p.records = Some(records);
    let mut t = TopicProduceData::default();
    t.name = name(topic);
    t.partition_data.push(p);
    let mut req = ProduceRequest::default();
    req.acks = -1;
    req.timeout_ms = 5000;
    req.topic_data.push(t);
    let resp = client.send(9, req).await;
    resp.responses[0].partition_responses[0].error_code
}

#[tokio::test]
async fn list_offsets_answers_at_every_advertised_version() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(&broker).await;
    create(&mut client, "lo", 1).await;
    produce(&mut client, "lo", 0, batch(10)).await;
    let (_, min, max) = *kascada::SUPPORTED_APIS
        .iter()
        .find(|(k, _, _)| *k == ApiKey::ListOffsets)
        .unwrap();
    for version in min..=max {
        let mut p = ListOffsetsPartition::default();
        p.partition_index = 0;
        p.timestamp = -1;
        p.current_leader_epoch = -1;
        let mut t = ListOffsetsTopic::default();
        t.name = name("lo");
        t.partitions.push(p);
        let mut req = ListOffsetsRequest::default();
        req.replica_id = BrokerId(-1);
        req.topics.push(t);
        let resp = client.send(version, req).await;
        let p = &resp.topics[0].partitions[0];
        assert_eq!((p.error_code, p.offset), (0, 1), "ListOffsets v{version}");
    }
    broker.shutdown().await;
}

#[tokio::test]
async fn fetch_respects_the_response_byte_limit_across_partitions() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(&broker).await;
    create(&mut client, "limits", 2).await;
    produce(&mut client, "limits", 0, batch(500)).await;
    produce(&mut client, "limits", 1, batch(500)).await;
    let mut t = FetchTopic::default();
    t.topic = name("limits");
    for partition in 0..2 {
        let mut p = FetchPartition::default();
        p.partition = partition;
        p.fetch_offset = 0;
        p.current_leader_epoch = -1;
        p.partition_max_bytes = 1 << 20;
        t.partitions.push(p);
    }
    let mut req = FetchRequest::default();
    req.replica_id = BrokerId(-1);
    req.max_wait_ms = 0;
    req.min_bytes = 1;
    req.max_bytes = 100;
    req.session_epoch = -1;
    req.topics.push(t);
    let resp = client.send(12, req).await;
    let parts = &resp.responses[0].partitions;
    // The first batch may exceed the limit so consumers can make progress; nothing more may.
    assert!(parts[0].records.as_ref().is_some_and(|r| r.len() > 100));
    assert!(parts[1].records.as_ref().is_none_or(|r| r.is_empty()));
    broker.shutdown().await;
}

#[tokio::test]
async fn a_batch_that_cannot_be_decoded_fails_only_its_partition() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(&broker).await;
    create(&mut client, "garbled", 1).await;
    // A well-formed batch header that claims LZ4 but holds garbage. The CRC is valid,
    // so the broker stores it as it stores every batch, without decompressing.
    let mut b = batch(10).to_vec();
    b[22] = (b[22] & !0x07) | 3;
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    produce(&mut client, "garbled", 0, Bytes::from(b)).await;

    let lookup = |ts: i64| {
        let mut p = ListOffsetsPartition::default();
        p.partition_index = 0;
        p.timestamp = ts;
        p.current_leader_epoch = -1;
        let mut t = ListOffsetsTopic::default();
        t.name = name("garbled");
        t.partitions.push(p);
        let mut req = ListOffsetsRequest::default();
        req.replica_id = BrokerId(-1);
        req.topics.push(t);
        req
    };
    let resp = client.send(6, lookup(0)).await;
    assert_eq!(resp.topics[0].partitions[0].error_code, 56, "KAFKA_STORAGE_ERROR");
    // The connection is still usable.
    let resp = client.send(6, lookup(-1)).await;
    assert_eq!(
        (
            resp.topics[0].partitions[0].error_code,
            resp.topics[0].partitions[0].offset
        ),
        (0, 1)
    );
    broker.shutdown().await;
}

/// Run `kascada probe` against a broker, as the container health check does.
/// Returns whether it exited 0, and everything it printed.
async fn probe(broker: &RunningBroker) -> (bool, String) {
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_kascada"))
        .args(["probe", &broker.local_addrs()[0].to_string()])
        .output()
        .await
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (out.status.success(), String::from_utf8(text).unwrap())
}

async fn describe_log_dirs(
    client: &mut Client,
    version: i16,
    topics: Option<Vec<DescribableLogDirTopic>>,
) -> DescribeLogDirsResult {
    let mut req = DescribeLogDirsRequest::default();
    req.topics = topics;
    let mut resp = client.send(version, req).await;
    assert_eq!((resp.error_code, resp.results.len()), (0, 1));
    resp.results.remove(0)
}

#[tokio::test]
async fn the_probe_fails_while_a_partition_cannot_be_written() {
    let root = tempfile::tempdir().unwrap();
    let mut config = config(root.path());
    config.log.segment_bytes = 200;
    let broker = kascada::start(config.clone()).await.unwrap();
    let mut client = Client::connect(&broker).await;
    create(&mut client, "ok", 1).await;
    create(&mut client, "bad", 2).await;
    produce(&mut client, "bad", 1, batch(100)).await;
    let (healthy, output) = probe(&broker).await;
    assert!(healthy, "{output}");

    // With its directory gone the partition cannot start its next segment file.
    let dir = root.path().join("bad-1");
    let moved = root.path().join("moved");
    std::fs::rename(&dir, &moved).unwrap();
    assert_ne!(try_produce(&mut client, "bad", 1, batch(100)).await, 0);
    std::fs::rename(&moved, &dir).unwrap();

    // The partition refuses writes until a restart, even though the cause is gone.
    assert_ne!(try_produce(&mut client, "bad", 1, batch(100)).await, 0);
    let (healthy, output) = probe(&broker).await;
    assert!(!healthy, "{output}");
    assert!(output.contains("bad-1: "), "{output}");
    assert!(output.contains("No such file or directory"), "{output}");
    assert!(!output.contains("ok-0") && !output.contains("bad-0"), "{output}");
    assert_eq!(describe_log_dirs(&mut client, 1, None).await.error_code, 56);
    produce(&mut client, "ok", 0, batch(10)).await;

    broker.shutdown().await;
    let broker = kascada::start(config).await.unwrap();
    let mut client = Client::connect(&broker).await;
    produce(&mut client, "bad", 1, batch(100)).await;
    let (healthy, output) = probe(&broker).await;
    assert!(healthy, "{output}");
    broker.shutdown().await;
}

#[tokio::test]
async fn the_probe_fails_while_offsets_cannot_be_committed() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let broker = kascada::start(config(&data)).await.unwrap();
    let mut client = Client::connect(&broker).await;
    create(&mut client, "t", 1).await;

    // Enough entries to make the journal rewrite itself, while its directory is missing.
    let mut topic = OffsetCommitRequestTopic::default();
    topic.name = name("t");
    topic.partitions = vec![OffsetCommitRequestPartition::default(); 10_100];
    let mut req = OffsetCommitRequest::default();
    req.group_id = GroupId(StrBytes::from_static_str("g"));
    req.generation_id_or_member_epoch = -1;
    req.topics.push(topic);
    let moved = root.path().join("moved");
    std::fs::rename(&data, &moved).unwrap();
    client.send(6, req.clone()).await;
    std::fs::rename(&moved, &data).unwrap();

    req.topics[0].partitions.truncate(1);
    let resp = client.send(6, req.clone()).await;
    assert_ne!(resp.topics[0].partitions[0].error_code, 0);
    let (healthy, output) = probe(&broker).await;
    assert!(!healthy, "{output}");
    assert!(output.contains("offsets.journal: "), "{output}");
    assert!(output.contains("No such file or directory"), "{output}");

    broker.shutdown().await;
    let broker = kascada::start(config(&data)).await.unwrap();
    let mut client = Client::connect(&broker).await;
    let resp = client.send(6, req).await;
    assert_eq!(resp.topics[0].partitions[0].error_code, 0);
    let (healthy, output) = probe(&broker).await;
    assert!(healthy, "{output}");
    broker.shutdown().await;
}

#[tokio::test]
async fn the_probe_fails_while_topics_or_producer_ids_cannot_be_saved() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let broker = kascada::start(config(&data)).await.unwrap();
    let moved = root.path().join("moved");

    let mut producer_id = InitProducerIdRequest::default();
    producer_id.transactional_id = None;

    // The broker drops the connection when it cannot save a producer ID.
    std::fs::rename(&data, &moved).unwrap();
    let mut client = Client::connect(&broker).await;
    let request = producer_id.clone();
    let failed = tokio::spawn(async move { client.send(4, request).await }).await;
    assert!(failed.is_err());
    let (healthy, output) = probe(&broker).await;
    assert!(!healthy, "{output}");
    assert!(
        output.contains("next-producer-id: No such file or directory"),
        "{output}"
    );

    // These recover without a restart: the next one that succeeds clears the error.
    std::fs::rename(&moved, &data).unwrap();
    let mut client = Client::connect(&broker).await;
    assert_eq!(client.send(4, producer_id).await.error_code, 0);
    let (healthy, output) = probe(&broker).await;
    assert!(healthy, "{output}");

    // A directory where topics.json's temporary copy goes makes saving the topic list fail.
    let blocker = data.join("topics.tmp");
    std::fs::create_dir(&blocker).unwrap();
    let failed = tokio::spawn(async move { create(&mut client, "t", 1).await }).await;
    assert!(failed.is_err());
    let (healthy, output) = probe(&broker).await;
    assert!(!healthy, "{output}");
    assert!(output.contains("topics.json: "), "{output}");

    std::fs::remove_dir(&blocker).unwrap();
    let mut client = Client::connect(&broker).await;
    create(&mut client, "t", 1).await;
    let (healthy, output) = probe(&broker).await;
    assert!(healthy, "{output}");
    broker.shutdown().await;
}

#[tokio::test]
async fn deleting_a_topic_does_not_fail_the_probe() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(&broker).await;
    create(&mut client, "gone", 1).await;
    produce(&mut client, "gone", 0, batch(10)).await;
    let mut req = DeleteTopicsRequest::default();
    req.topic_names.push(name("gone"));
    req.timeout_ms = 5000;
    assert_eq!(client.send(5, req).await.responses[0].error_code, 0);
    let (healthy, output) = probe(&broker).await;
    assert!(healthy, "{output}");
    broker.shutdown().await;
}

#[tokio::test]
async fn describe_log_dirs_reports_partition_sizes_at_every_advertised_version() {
    let (broker, dir) = start().await;
    let mut client = Client::connect(&broker).await;
    create(&mut client, "a", 2).await;
    create(&mut client, "b", 1).await;
    let records = batch(10);
    let size = records.len() as i64;
    produce(&mut client, "a", 1, records).await;
    let (_, min, max) = *kascada::SUPPORTED_APIS
        .iter()
        .find(|(k, _, _)| *k == ApiKey::DescribeLogDirs)
        .unwrap();
    for version in min..=max {
        let sizes = |r: &DescribeLogDirsResult| -> Vec<(String, i32, i64)> {
            r.topics
                .iter()
                .flat_map(|t| {
                    t.partitions
                        .iter()
                        .map(|p| (t.name.0.to_string(), p.partition_index, p.partition_size))
                })
                .collect()
        };
        let all = describe_log_dirs(&mut client, version, None).await;
        assert_eq!(all.error_code, 0);
        assert_eq!(all.log_dir.to_string(), dir.path().to_string_lossy());
        assert_eq!(
            sizes(&all),
            [("a".into(), 0, 0), ("a".into(), 1, size), ("b".into(), 0, 0)],
            "v{version}"
        );
        // Unknown topics and partitions are left out, as Kafka does.
        let mut a = DescribableLogDirTopic::default();
        a.topic = name("a");
        a.partitions = vec![1, 7];
        let mut unknown = DescribableLogDirTopic::default();
        unknown.topic = name("unknown");
        unknown.partitions = vec![0];
        let some = describe_log_dirs(&mut client, version, Some(vec![a, unknown])).await;
        assert_eq!(sizes(&some), [("a".into(), 1, size)], "v{version}");
    }
    broker.shutdown().await;
}
