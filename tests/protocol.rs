//! Wire-level tests at specific API versions, which real clients may not negotiate.

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use kascada::{BrokerConfig, Listener, RunningBroker};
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
    let listener: Listener = "127.0.0.1:0=127.0.0.1:0".parse().unwrap();
    let broker = kascada::start(BrokerConfig::new(dir.path().to_path_buf(), vec![listener]))
        .await
        .unwrap();
    (broker, dir)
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
    assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);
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
