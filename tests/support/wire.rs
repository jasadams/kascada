//! A small Kafka wire client for tests, which asks at whatever version a test needs.
//! It talks to any broker, so the same questions can be put to Kascada and to Apache Kafka.

#![allow(dead_code)] // Each test target uses its own part of it.

use bytes::{Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::fetch_response;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, ToSocketAddrs};

/// How long to wait for a broker to finish something it does after answering.
pub const PATIENCE: Duration = Duration::from_secs(60);

pub struct Client {
    pub stream: TcpStream,
    correlation: i32,
}

/// The producer ID and epoch a broker gave out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pid {
    pub id: i64,
    pub epoch: i16,
}

pub const NO_PID: Pid = Pid { id: -1, epoch: -1 };

/// One batch a fetch returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fetched {
    pub offset: i64,
    pub bytes: usize,
    pub marker: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Fetch {
    pub batches: Vec<Fetched>,
    pub last_stable_offset: i64,
    /// Producer ID and first offset of each.
    pub aborted: Vec<(i64, i64)>,
}

pub fn string(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

pub fn topic_name(s: &str) -> TopicName {
    TopicName(string(s))
}

/// The name Kafka's protocol gives an error code.
pub fn error_name(code: i16) -> String {
    match code {
        0 => "OK".into(),
        _ => match ResponseError::try_from_code(code) {
            Some(e) => format!("{e:?}"),
            None => code.to_string(),
        },
    }
}

/// A key, a value and a time. No value is a delete.
pub type Keyed<'a> = (Option<&'a str>, Option<&'a str>, i64);

/// A batch of several records with keys, as a producer builds it.
pub fn keyed_batch(pid: Pid, sequence: i32, transactional: bool, codec: Compression, records: &[Keyed]) -> Bytes {
    let records: Vec<Record> = records
        .iter()
        .enumerate()
        .map(|(i, &(key, value, timestamp))| Record {
            transactional,
            control: false,
            partition_leader_epoch: 0,
            producer_id: pid.id,
            producer_epoch: pid.epoch,
            timestamp_type: TimestampType::Creation,
            offset: i as i64,
            // The encoder keeps records in one batch while offset minus sequence stays.
            sequence: sequence + i as i32,
            timestamp,
            key: key.map(|k| Bytes::from(k.to_string())),
            value: value.map(|v| Bytes::from(v.to_string())),
            headers: Default::default(),
            delete_horizon: false,
        })
        .collect();
    let mut out = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: codec,
    };
    let compress = |input: &mut BytesMut, out: &mut BytesMut, codec: Compression| -> anyhow::Result<()> {
        match codec {
            Compression::Lz4 => {
                let frame = lz4_flex::frame::FrameInfo::new().block_mode(lz4_flex::frame::BlockMode::Independent);
                let mut encoder = lz4_flex::frame::FrameEncoder::with_frame_info(frame, Vec::new());
                std::io::Write::write_all(&mut encoder, input)?;
                out.extend_from_slice(&encoder.finish()?);
            }
            _ => out.extend_from_slice(&ruzstd::encoding::compress_to_vec(
                &input[..],
                ruzstd::encoding::CompressionLevel::Fastest,
            )),
        }
        Ok(())
    };
    match codec {
        Compression::Lz4 | Compression::Zstd => {
            RecordBatchEncoder::encode_with_custom_compression(&mut out, records.iter(), &options, Some(compress))
        }
        _ => RecordBatchEncoder::encode(&mut out, records.iter(), &options),
    }
    .unwrap();
    out.freeze()
}

/// A batch of one record, as a producer builds it. `value` is its value.
pub fn record_batch(pid: Pid, sequence: i32, transactional: bool, value: &str) -> Bytes {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    record_batch_at(pid, sequence, transactional, value, now.as_millis() as i64)
}

/// The same, made at `timestamp`.
pub fn record_batch_at(pid: Pid, sequence: i32, transactional: bool, value: &str, timestamp: i64) -> Bytes {
    let record = Record {
        transactional,
        control: false,
        partition_leader_epoch: 0,
        producer_id: pid.id,
        producer_epoch: pid.epoch,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence,
        timestamp,
        key: None,
        value: Some(Bytes::from(value.to_string())),
        headers: Default::default(),
        delete_horizon: false,
    };
    let mut records = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut records, [&record], &options).unwrap();
    records.freeze()
}

impl Client {
    pub async fn connect(addr: impl ToSocketAddrs) -> Client {
        Client::try_connect(addr).await.expect("cannot connect")
    }

    pub async fn try_connect(addr: impl ToSocketAddrs) -> std::io::Result<Client> {
        Ok(Client {
            stream: TcpStream::connect(addr).await?,
            correlation: 0,
        })
    }

    pub async fn send<R: Request>(&mut self, version: i16, request: R) -> R::Response {
        self.try_send(version, request)
            .await
            .expect("broker closed the connection")
    }

    /// `None` when the broker closed the connection instead of answering.
    pub async fn try_send<R: Request>(&mut self, version: i16, request: R) -> Option<R::Response> {
        self.write(version, request).await.ok()?;
        self.read::<R>(version).await
    }

    pub async fn write<R: Request>(&mut self, version: i16, request: R) -> std::io::Result<()> {
        self.correlation += 1;
        let mut header = RequestHeader::default();
        header.request_api_key = R::KEY;
        header.request_api_version = version;
        header.correlation_id = self.correlation;
        header.client_id = Some(StrBytes::from_static_str("protocol-test"));
        let mut buf = BytesMut::new();
        header.encode(&mut buf, R::header_version(version)).unwrap();
        request.encode(&mut buf, version).unwrap();
        let mut frame = (buf.len() as i32).to_be_bytes().to_vec();
        frame.extend_from_slice(&buf);
        self.stream.write_all(&frame).await
    }

    pub async fn read<R: Request>(&mut self, version: i16) -> Option<R::Response> {
        let len = self.stream.read_i32().await.ok()?;
        let mut body = vec![0u8; len as usize];
        self.stream.read_exact(&mut body).await.ok()?;
        let mut body = Bytes::from(body);
        let header = ResponseHeader::decode(&mut body, R::Response::header_version(version)).unwrap();
        assert_eq!(header.correlation_id, self.correlation);
        Some(R::Response::decode(&mut body, version).unwrap())
    }

    /// Create a topic and wait until it takes requests.
    pub async fn create_topic(&mut self, topic: &str, partitions: i32) {
        let mut t = CreatableTopic::default();
        t.name = topic_name(topic);
        t.num_partitions = partitions;
        t.replication_factor = 1;
        let mut req = CreateTopicsRequest::default();
        req.topics.push(t);
        req.timeout_ms = 5000;
        let resp = self.send(5, req).await;
        assert_eq!(error_name(resp.topics[0].error_code), "OK", "create {topic}");
        let deadline = std::time::Instant::now() + PATIENCE;
        for partition in 0..partitions {
            while self.list_offset(2, topic, partition, -1, 0).await.0 != 0 {
                assert!(std::time::Instant::now() < deadline, "{topic}-{partition} never came");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    /// Create a topic of one partition with these settings, or with `validate_only`
    /// ask whether it could be, and return the answer.
    pub async fn create_with(
        &mut self,
        version: i16,
        topic: &str,
        configs: &[(&str, Option<&str>)],
        validate_only: bool,
    ) -> create_topics_response::CreatableTopicResult {
        let mut t = CreatableTopic::default();
        t.name = topic_name(topic);
        t.num_partitions = 1;
        t.replication_factor = 1;
        for (name, value) in configs {
            let mut config = create_topics_request::CreatableTopicConfig::default();
            config.name = string(name);
            config.value = value.map(string);
            t.configs.push(config);
        }
        let mut req = CreateTopicsRequest::default();
        req.topics.push(t);
        req.timeout_ms = 5000;
        req.validate_only = validate_only;
        let created = self.send(version, req).await.topics.remove(0);
        if created.error_code == 0 && !validate_only {
            let deadline = std::time::Instant::now() + PATIENCE;
            while self.list_offset(2, topic, 0, -1, 0).await.0 != 0 {
                assert!(std::time::Instant::now() < deadline, "{topic} never came");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        created
    }

    /// Produce to several partitions at once. `None` when the broker closed the
    /// connection instead of answering. With `acks` 0 there is no answer to read.
    pub async fn produce_to(
        &mut self,
        version: i16,
        acks: i16,
        transactional_id: Option<&str>,
        records: &[(&str, i32, Bytes)],
    ) -> Option<ProduceResponse> {
        let mut req = ProduceRequest::default();
        req.transactional_id = transactional_id.map(|id| TransactionalId(string(id)));
        req.acks = acks;
        req.timeout_ms = 30_000;
        for (topic, partition, records) in records {
            let mut p = PartitionProduceData::default();
            p.index = *partition;
            p.records = Some(records.clone());
            let mut t = TopicProduceData::default();
            t.name = topic_name(topic);
            t.partition_data.push(p);
            req.topic_data.push(t);
        }
        if acks == 0 {
            self.write(version, req).await.unwrap();
            return None;
        }
        self.try_send(version, req).await
    }

    pub async fn delete_topic(&mut self, topic: &str) {
        let mut req = DeleteTopicsRequest::default();
        req.topic_names.push(topic_name(topic));
        req.timeout_ms = 5000;
        let resp = self.send(5, req).await;
        assert_eq!(error_name(resp.responses[0].error_code), "OK", "delete {topic}");
    }

    /// The error code and node ID of the coordinator of a key. Key type 1 is a
    /// transactional ID.
    pub async fn find_coordinator(&mut self, version: i16, key: &str, key_type: i8) -> (i16, i32) {
        let mut req = FindCoordinatorRequest::default();
        req.key_type = key_type;
        if version >= 4 {
            req.coordinator_keys = vec![string(key)];
            let resp = self.send(version, req).await;
            (resp.coordinators[0].error_code, resp.coordinators[0].node_id.0)
        } else {
            req.key = string(key);
            let resp = self.send(version, req).await;
            (resp.error_code, resp.node_id.0)
        }
    }

    /// Wait until the broker can coordinate this transactional ID. Apache Kafka sets its
    /// transaction log up at the first such question.
    pub async fn await_coordinator(&mut self, id: &str) {
        let deadline = std::time::Instant::now() + PATIENCE;
        loop {
            let (code, _) = self.find_coordinator(4, id, 1).await;
            if code == 0 {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{}", error_name(code));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// One InitProducerId request, answered as it is.
    pub async fn init_once(&mut self, version: i16, id: &str, timeout_ms: i32, named: Pid) -> (i16, Pid) {
        let mut req = InitProducerIdRequest::default();
        req.transactional_id = Some(TransactionalId(string(id)));
        req.transaction_timeout_ms = timeout_ms;
        if version >= 3 {
            req.producer_id = ProducerId(named.id);
            req.producer_epoch = named.epoch;
        }
        let resp = self.send(version, req).await;
        let pid = Pid {
            id: resp.producer_id.0,
            epoch: resp.producer_epoch,
        };
        (resp.error_code, pid)
    }

    /// InitProducerId, asked again while the broker says to.
    pub async fn init(&mut self, version: i16, id: &str, timeout_ms: i32, named: Pid) -> (i16, Pid) {
        retry(async || {
            let answer = self.init_once(version, id, timeout_ms, named).await;
            (answer.0, answer)
        })
        .await
    }

    /// A producer ID for a producer that is idempotent and not transactional.
    pub async fn init_idempotent(&mut self) -> Pid {
        let mut req = InitProducerIdRequest::default();
        req.transactional_id = None;
        req.producer_id = ProducerId(-1);
        req.producer_epoch = -1;
        let resp = self.send(4, req).await;
        assert_eq!(error_name(resp.error_code), "OK");
        Pid {
            id: resp.producer_id.0,
            epoch: resp.producer_epoch,
        }
    }

    /// An idempotent producer's ID, asked for again while a new broker's coordinator
    /// is still loading.
    pub async fn init_idempotent_when_ready(&mut self) -> Pid {
        retry(async || {
            let resp = self.send(4, InitProducerIdRequest::default()).await;
            let pid = Pid {
                id: resp.producer_id.0,
                epoch: resp.producer_epoch,
            };
            (resp.error_code, pid)
        })
        .await
    }

    /// The error code of each partition, in the order asked.
    pub async fn add_once(
        &mut self,
        version: i16,
        id: &str,
        pid: Pid,
        topics: &[(&str, &[i32])],
    ) -> Vec<(String, i32, i16)> {
        let mut req = AddPartitionsToTxnRequest::default();
        req.v3_and_below_transactional_id = TransactionalId(string(id));
        req.v3_and_below_producer_id = ProducerId(pid.id);
        req.v3_and_below_producer_epoch = pid.epoch;
        for (topic, partitions) in topics {
            let mut t = AddPartitionsToTxnTopic::default();
            t.name = topic_name(topic);
            t.partitions = partitions.to_vec();
            req.v3_and_below_topics.push(t);
        }
        let resp = self.send(version, req).await;
        resp.results_by_topic_v3_and_below
            .iter()
            .flat_map(|t| {
                t.results_by_partition
                    .iter()
                    .map(|p| (t.name.0.to_string(), p.partition_index, p.partition_error_code))
            })
            .collect()
    }

    /// Add one topic's partitions, asking again while the broker says to.
    pub async fn add(&mut self, version: i16, id: &str, pid: Pid, topic: &str, partitions: &[i32]) -> i16 {
        retry(async || {
            let answers = self.add_once(version, id, pid, &[(topic, partitions)]).await;
            assert_eq!(answers.len(), partitions.len());
            assert!(answers.iter().all(|a| a.2 == answers[0].2), "{answers:?}");
            (answers[0].2, answers[0].2)
        })
        .await
    }

    /// Produce one partition's records, and return its error code and base offset.
    pub async fn produce(
        &mut self,
        version: i16,
        transactional_id: Option<&str>,
        topic: &str,
        partition: i32,
        records: Bytes,
    ) -> (i16, i64) {
        self.try_produce(version, transactional_id, topic, partition, records)
            .await
            .expect("broker closed the connection")
    }

    /// The same, or `None` when the broker closed the connection instead of answering.
    pub async fn try_produce(
        &mut self,
        version: i16,
        transactional_id: Option<&str>,
        topic: &str,
        partition: i32,
        records: Bytes,
    ) -> Option<(i16, i64)> {
        let mut p = PartitionProduceData::default();
        p.index = partition;
        p.records = Some(records);
        let mut t = TopicProduceData::default();
        t.name = topic_name(topic);
        t.partition_data.push(p);
        let mut req = ProduceRequest::default();
        req.transactional_id = transactional_id.map(|id| TransactionalId(string(id)));
        req.acks = -1;
        req.timeout_ms = 30_000;
        req.topic_data.push(t);
        let resp = self.try_send(version, req).await?;
        let p = &resp.responses[0].partition_responses[0];
        Some((p.error_code, p.base_offset))
    }

    pub async fn end_once(&mut self, version: i16, id: &str, pid: Pid, commit: bool) -> i16 {
        let mut req = EndTxnRequest::default();
        req.transactional_id = TransactionalId(string(id));
        req.producer_id = ProducerId(pid.id);
        req.producer_epoch = pid.epoch;
        req.committed = commit;
        self.send(version, req).await.error_code
    }

    /// EndTxn, asked again while the broker says to.
    pub async fn end(&mut self, version: i16, id: &str, pid: Pid, commit: bool) -> i16 {
        retry(async || {
            let code = self.end_once(version, id, pid, commit).await;
            (code, code)
        })
        .await
    }

    /// The error code and offset for a timestamp; -1 asks for the end. An isolation
    /// level exists from version 2.
    pub async fn list_offset(
        &mut self,
        version: i16,
        topic: &str,
        partition: i32,
        timestamp: i64,
        isolation: i8,
    ) -> (i16, i64) {
        let mut p = ListOffsetsPartition::default();
        p.partition_index = partition;
        p.timestamp = timestamp;
        p.current_leader_epoch = -1;
        let mut t = ListOffsetsTopic::default();
        t.name = topic_name(topic);
        t.partitions.push(p);
        let mut req = ListOffsetsRequest::default();
        req.replica_id = BrokerId(-1);
        req.isolation_level = isolation;
        req.topics.push(t);
        let resp = self.send(version, req).await;
        let p = &resp.topics[0].partitions[0];
        (p.error_code, p.offset)
    }

    /// Fetch one partition from `offset` without waiting. Both brokers must know the
    /// topic by name, so this stays below version 13.
    pub async fn fetch_partition(
        &mut self,
        version: i16,
        topic: &str,
        partition: i32,
        offset: i64,
        isolation: i8,
    ) -> Option<fetch_response::PartitionData> {
        let mut p = FetchPartition::default();
        p.partition = partition;
        p.fetch_offset = offset;
        p.current_leader_epoch = -1;
        p.partition_max_bytes = 1 << 20;
        let mut t = FetchTopic::default();
        t.topic = topic_name(topic);
        t.partitions.push(p);
        let mut req = FetchRequest::default();
        req.replica_id = BrokerId(-1);
        req.max_bytes = 1 << 20;
        req.session_epoch = -1;
        req.isolation_level = isolation;
        req.topics.push(t);
        // `None` when the broker closed the connection instead of answering.
        let mut resp = self.try_send(version, req).await?;
        let p = resp.responses.remove(0).partitions.remove(0);
        assert_eq!(error_name(p.error_code), "OK");
        Some(p)
    }

    /// The batches of one fetch.
    pub async fn fetch(&mut self, version: i16, topic: &str, partition: i32, offset: i64, isolation: i8) -> Fetch {
        let answer = self.fetch_partition(version, topic, partition, offset, isolation).await;
        let p = answer.expect("broker closed the connection");
        let records = p.records.clone().unwrap_or_default();
        let mut batches = Vec::new();
        let mut at = 0;
        while at < records.len() {
            let h = kascada::batch::parse_header(&records[at..]).unwrap();
            batches.push(Fetched {
                offset: h.base_offset,
                bytes: h.size,
                marker: h.is_control(),
            });
            at += h.size;
        }
        Fetch {
            batches,
            last_stable_offset: p.last_stable_offset,
            aborted: p
                .aborted_transactions
                .iter()
                .flatten()
                .map(|a| (a.producer_id.0, a.first_offset))
                .collect(),
        }
    }

    /// Wait until the last stable offset of a partition reaches `offset`, which a broker
    /// that answers before its markers are written does a little after its answer.
    pub async fn await_stable(&mut self, topic: &str, partition: i32, offset: i64) {
        let deadline = std::time::Instant::now() + PATIENCE;
        loop {
            let (code, end) = self.list_offset(2, topic, partition, -1, 1).await;
            assert_eq!(error_name(code), "OK");
            if end >= offset {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{topic}-{partition} stayed at {end}, short of {offset}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// What ListTransactions may filter on. A version before 1 carries no duration, and one
/// before 2 no pattern.
#[derive(Debug, Clone)]
pub struct Filters {
    pub states: Vec<String>,
    pub producer_ids: Vec<i64>,
    pub duration_ms: i64,
    pub pattern: Option<String>,
}

impl Default for Filters {
    fn default() -> Filters {
        Filters {
            states: Vec::new(),
            producer_ids: Vec::new(),
            duration_ms: -1,
            pattern: None,
        }
    }
}

#[derive(Debug)]
pub struct Listing {
    pub error: i16,
    pub unknown_states: Vec<String>,
    /// Transactional ID, producer ID and state of each, sorted.
    pub transactions: Vec<(String, i64, String)>,
}

#[derive(Debug)]
pub struct Description {
    pub id: String,
    pub error: i16,
    pub state: String,
    pub timeout_ms: i32,
    pub started_ms: i64,
    pub pid: Pid,
    /// Each topic's partitions, sorted.
    pub topics: Vec<(String, Vec<i32>)>,
}

#[derive(Debug)]
pub struct ActiveProducer {
    pub producer_id: i64,
    pub epoch: i32,
    pub last_sequence: i32,
    pub last_timestamp: i64,
    pub coordinator_epoch: i32,
    pub txn_start_offset: i64,
}

#[derive(Debug)]
pub struct PartitionProducers {
    pub topic: String,
    pub partition: i32,
    pub error: i16,
    pub message: Option<String>,
    /// Sorted by producer ID.
    pub producers: Vec<ActiveProducer>,
}

impl Client {
    pub async fn list_transactions(&mut self, version: i16, filters: &Filters) -> Listing {
        let mut req = ListTransactionsRequest::default();
        req.state_filters = filters.states.iter().map(|s| string(s)).collect();
        req.producer_id_filters = filters.producer_ids.iter().map(|id| ProducerId(*id)).collect();
        if version >= 1 {
            req.duration_filter = filters.duration_ms;
        }
        if version >= 2 {
            req.transactional_id_pattern = filters.pattern.as_deref().map(string);
        }
        let resp = self.send(version, req).await;
        let mut transactions: Vec<_> = resp
            .transaction_states
            .iter()
            .map(|t| {
                (
                    t.transactional_id.0.to_string(),
                    t.producer_id.0,
                    t.transaction_state.to_string(),
                )
            })
            .collect();
        transactions.sort();
        Listing {
            error: resp.error_code,
            unknown_states: resp.unknown_state_filters.iter().map(|s| s.to_string()).collect(),
            transactions,
        }
    }

    pub async fn describe_transactions(&mut self, ids: &[&str]) -> Vec<Description> {
        let mut req = DescribeTransactionsRequest::default();
        req.transactional_ids = ids.iter().map(|id| TransactionalId(string(id))).collect();
        let resp = self.send(0, req).await;
        resp.transaction_states
            .iter()
            .map(|t| {
                let mut topics: Vec<(String, Vec<i32>)> = t
                    .topics
                    .iter()
                    .map(|t| {
                        let mut partitions = t.partitions.clone();
                        partitions.sort();
                        (t.topic.0.to_string(), partitions)
                    })
                    .collect();
                topics.sort();
                Description {
                    id: t.transactional_id.0.to_string(),
                    error: t.error_code,
                    state: t.transaction_state.to_string(),
                    timeout_ms: t.transaction_timeout_ms,
                    started_ms: t.transaction_start_time_ms,
                    pid: Pid {
                        id: t.producer_id.0,
                        epoch: t.producer_epoch,
                    },
                    topics,
                }
            })
            .collect()
    }

    pub async fn describe_producers(&mut self, topics: &[(&str, &[i32])]) -> Vec<PartitionProducers> {
        let mut req = DescribeProducersRequest::default();
        for (topic, partitions) in topics {
            let mut t = describe_producers_request::TopicRequest::default();
            t.name = topic_name(topic);
            t.partition_indexes = partitions.to_vec();
            req.topics.push(t);
        }
        let resp = self.send(0, req).await;
        resp.topics
            .iter()
            .flat_map(|t| {
                t.partitions.iter().map(|p| {
                    let mut producers: Vec<_> = p
                        .active_producers
                        .iter()
                        .map(|a| ActiveProducer {
                            producer_id: a.producer_id.0,
                            epoch: a.producer_epoch,
                            last_sequence: a.last_sequence,
                            last_timestamp: a.last_timestamp,
                            coordinator_epoch: a.coordinator_epoch,
                            txn_start_offset: a.current_txn_start_offset,
                        })
                        .collect();
                    producers.sort_by_key(|a| a.producer_id);
                    PartitionProducers {
                        topic: t.name.0.to_string(),
                        partition: p.partition_index,
                        error: p.error_code,
                        message: p.error_message.as_ref().map(|m| m.to_string()),
                        producers,
                    }
                })
            })
            .collect()
    }
}

/// Ask until the answer is not one a client retries.
async fn retry<T>(mut ask: impl AsyncFnMut() -> (i16, T)) -> T {
    let deadline = std::time::Instant::now() + PATIENCE;
    loop {
        let (code, answer) = ask().await;
        let again = [
            ResponseError::CoordinatorLoadInProgress,
            ResponseError::CoordinatorNotAvailable,
            ResponseError::NotCoordinator,
            ResponseError::ConcurrentTransactions,
        ];
        if !again.iter().any(|e| e.code() == code) {
            return answer;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{} for too long",
            error_name(code)
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

// Consumer groups and their offsets, in and out of transactions.

/// Who commits: a member of a group and its generation.
#[derive(Debug, Clone)]
pub struct Member {
    pub id: String,
    pub generation: i32,
}

impl Member {
    /// What Java sends when the program names no member.
    pub fn none() -> Member {
        Member {
            id: String::new(),
            generation: -1,
        }
    }
}

/// One partition in an OffsetFetch answer. An offset of -1 is none.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub code: i16,
}

impl Client {
    /// Wait until the broker can coordinate this group.
    pub async fn await_group_coordinator(&mut self, group: &str) {
        let deadline = std::time::Instant::now() + PATIENCE;
        loop {
            let (code, _) = self.find_coordinator(4, group, 0).await;
            if code == 0 && self.offsets(7, group, None, false).await.0 == 0 {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "no coordinator for {group}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// One JoinGroup request, version 4: its answer has an error code, a generation
    /// and the member ID to use.
    pub fn join_request(group: &str, member_id: &str) -> JoinGroupRequest {
        let mut protocol = JoinGroupRequestProtocol::default();
        protocol.name = string("range");
        protocol.metadata = Bytes::from_static(b"m");
        let mut req = JoinGroupRequest::default();
        req.group_id = GroupId(string(group));
        req.session_timeout_ms = 30_000;
        req.rebalance_timeout_ms = 30_000;
        req.member_id = string(member_id);
        req.protocol_type = string("consumer");
        req.protocols.push(protocol);
        req
    }

    /// Join a group that nobody else is in, and take its assignment.
    pub async fn join(&mut self, group: &str) -> Member {
        let first = self.send(4, Client::join_request(group, "")).await;
        let id = first.member_id.to_string();
        let joined = self.send(4, Client::join_request(group, &id)).await;
        assert_eq!(error_name(joined.error_code), "OK", "join {group}");
        let member = Member {
            id,
            generation: joined.generation_id,
        };
        self.sync(group, &member).await;
        member
    }

    pub async fn sync(&mut self, group: &str, member: &Member) {
        let mut assignment = SyncGroupRequestAssignment::default();
        assignment.member_id = string(&member.id);
        assignment.assignment = Bytes::from_static(b"a");
        let mut req = SyncGroupRequest::default();
        req.group_id = GroupId(string(group));
        req.generation_id = member.generation;
        req.member_id = string(&member.id);
        req.assignments.push(assignment);
        assert_eq!(error_name(self.send(2, req).await.error_code), "OK", "sync {group}");
    }

    pub async fn leave(&mut self, group: &str, member: &Member) {
        let mut req = LeaveGroupRequest::default();
        req.group_id = GroupId(string(group));
        req.member_id = string(&member.id);
        assert_eq!(error_name(self.send(2, req).await.error_code), "OK", "leave {group}");
    }

    /// One AddOffsetsToTxn request.
    pub async fn add_offsets_once(&mut self, version: i16, id: &str, pid: Pid, group: &str) -> i16 {
        let mut req = AddOffsetsToTxnRequest::default();
        req.transactional_id = TransactionalId(string(id));
        req.producer_id = ProducerId(pid.id);
        req.producer_epoch = pid.epoch;
        req.group_id = GroupId(string(group));
        self.send(version, req).await.error_code
    }

    /// AddOffsetsToTxn, asked again while the broker says to.
    pub async fn add_offsets(&mut self, version: i16, id: &str, pid: Pid, group: &str) -> i16 {
        retry(async || {
            let code = self.add_offsets_once(version, id, pid, group).await;
            (code, code)
        })
        .await
    }

    /// TxnOffsetCommit of these (topic, partition, offset), asked again while the
    /// broker says to. Returns each partition's error code, in the order asked.
    /// Versions before 3 carry no member.
    pub async fn txn_commit(
        &mut self,
        version: i16,
        id: &str,
        pid: Pid,
        group: &str,
        member: &Member,
        offsets: &[(&str, i32, i64)],
    ) -> Vec<i16> {
        let mut req = TxnOffsetCommitRequest::default();
        req.transactional_id = TransactionalId(string(id));
        req.producer_id = ProducerId(pid.id);
        req.producer_epoch = pid.epoch;
        req.group_id = GroupId(string(group));
        if version >= 3 {
            req.member_id = string(&member.id);
            req.generation_id = member.generation;
        }
        for &(topic, partition, offset) in offsets {
            let mut p = TxnOffsetCommitRequestPartition::default();
            p.partition_index = partition;
            p.committed_offset = offset;
            let mut t = TxnOffsetCommitRequestTopic::default();
            t.name = topic_name(topic);
            t.partitions.push(p);
            req.topics.push(t);
        }
        retry(async || {
            let resp = self.send(version, req.clone()).await;
            let codes: Vec<i16> = resp
                .topics
                .iter()
                .flat_map(|t| t.partitions.iter().map(|p| p.error_code))
                .collect();
            (codes[0], codes)
        })
        .await
    }

    /// An ordinary OffsetCommit by a consumer that assigns partitions itself, or by a
    /// member. Returns the partition's error code.
    pub async fn commit_offset(
        &mut self,
        group: &str,
        member: &Member,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> i16 {
        let mut p = OffsetCommitRequestPartition::default();
        p.partition_index = partition;
        p.committed_offset = offset;
        let mut t = OffsetCommitRequestTopic::default();
        t.name = topic_name(topic);
        t.partitions.push(p);
        let mut req = OffsetCommitRequest::default();
        req.group_id = GroupId(string(group));
        req.member_id = string(&member.id);
        req.generation_id_or_member_epoch = member.generation;
        req.topics.push(t);
        self.send(6, req).await.topics[0].partitions[0].error_code
    }

    /// OffsetFetch: the request's error code (version 2 and later) and the partitions,
    /// sorted. No list of partitions asks for all the group has.
    pub async fn offsets(
        &mut self,
        version: i16,
        group: &str,
        asked: Option<&[(&str, i32)]>,
        require_stable: bool,
    ) -> (i16, Vec<Position>) {
        let mut req = OffsetFetchRequest::default();
        req.group_id = GroupId(string(group));
        req.require_stable = require_stable;
        req.topics = asked.map(|asked| {
            asked
                .iter()
                .map(|&(topic, partition)| {
                    let mut t = OffsetFetchRequestTopic::default();
                    t.name = topic_name(topic);
                    t.partition_indexes = vec![partition];
                    t
                })
                .collect()
        });
        let resp = self.send(version, req).await;
        let mut positions: Vec<Position> = resp
            .topics
            .iter()
            .flat_map(|t| {
                t.partitions.iter().map(|p| Position {
                    topic: t.name.0.to_string(),
                    partition: p.partition_index,
                    offset: p.committed_offset,
                    code: p.error_code,
                })
            })
            .collect();
        positions.sort();
        (resp.error_code, positions)
    }
}
