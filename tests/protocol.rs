//! Wire-level tests at specific API versions, which real clients may not negotiate.

mod support;

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::describe_log_dirs_request::DescribableLogDirTopic;
use kafka_protocol::messages::describe_log_dirs_response::DescribeLogDirsResult;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use kascada::{BrokerConfig, Listener, RunningBroker};
use std::path::Path;
use std::time::Duration;
use support::serve::serve;
use support::wire::{Client, NO_PID, Pid, error_name, record_batch};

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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;

    fail_offsets_journal(&mut client, &root, &data).await;

    let req = commit_request("g", "t", 0);
    let resp = client.send(6, req.clone()).await;
    assert_ne!(resp.topics[0].partitions[0].error_code, 0);
    let (healthy, output) = probe(&broker).await;
    assert!(!healthy, "{output}");
    assert!(output.contains("offsets.journal: "), "{output}");
    assert!(output.contains("No such file or directory"), "{output}");

    broker.shutdown().await;
    let broker = kascada::start(config(&data)).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    let (healthy, output) = probe(&broker).await;
    assert!(healthy, "{output}");
    broker.shutdown().await;
}

#[tokio::test]
async fn deleting_a_topic_does_not_fail_the_probe() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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
    let mut client = Client::connect(broker.local_addrs()[0]).await;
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

fn group_id(group: &'static str) -> GroupId {
    GroupId(StrBytes::from_static_str(group))
}

/// A commit for partition 0 from a consumer that assigns partitions itself.
fn commit_request(group: &'static str, topic: &'static str, offset: i64) -> OffsetCommitRequest {
    let mut p = OffsetCommitRequestPartition::default();
    p.partition_index = 0;
    p.committed_offset = offset;
    let mut t = OffsetCommitRequestTopic::default();
    t.name = name(topic);
    t.partitions.push(p);
    let mut req = OffsetCommitRequest::default();
    req.group_id = group_id(group);
    req.generation_id_or_member_epoch = -1;
    req.topics.push(t);
    req
}

async fn commit(client: &mut Client, group: &'static str, topic: &'static str, offset: i64) {
    let resp = client.send(6, commit_request(group, topic, offset)).await;
    assert_eq!(resp.topics[0].partitions[0].error_code, 0);
}

/// Commit enough entries to make the journal rewrite itself while its directory, `data`
/// under `root`, is missing. The journal then refuses every write until a restart.
async fn fail_offsets_journal(client: &mut Client, root: &tempfile::TempDir, data: &Path) {
    let mut req = commit_request("g", "t", 0);
    req.topics[0].partitions = vec![req.topics[0].partitions[0].clone(); 10_100];
    let moved = root.path().join("moved");
    std::fs::rename(data, &moved).unwrap();
    client.send(6, req).await;
    std::fs::rename(&moved, data).unwrap();
}

/// The committed offset of partition 0, asked for by topic name. -1 means none.
async fn committed(client: &mut Client, group: &'static str, topic: &'static str) -> i64 {
    let mut t = OffsetFetchRequestTopic::default();
    t.name = name(topic);
    t.partition_indexes = vec![0];
    let mut req = OffsetFetchRequest::default();
    req.group_id = group_id(group);
    req.topics = Some(vec![t]);
    client.send(5, req).await.topics[0].partitions[0].committed_offset
}

/// Every way of reading committed offsets must show that the group has none.
async fn assert_nothing_committed(client: &mut Client, group: &'static str, topic: &'static str) {
    assert_eq!(committed(client, group, topic).await, -1, "OffsetFetch by name");
    let mut req = OffsetFetchRequest::default();
    req.group_id = group_id(group);
    req.topics = None;
    let all = client.send(5, req).await;
    assert!(all.topics.is_empty(), "OffsetFetch of all topics: {:?}", all.topics);
    let mut req = DescribeGroupsRequest::default();
    req.groups.push(group_id(group));
    let described = client.send(5, req).await;
    assert_eq!(described.groups[0].group_state.as_str(), "Dead", "DescribeGroups");
    let listed = list_groups(client, 4, &[]).await;
    assert!(listed.iter().all(|(id, _, _)| id != group), "ListGroups: {listed:?}");
}

/// Every listed group as (ID, protocol type, state), in ID order.
async fn list_groups(client: &mut Client, version: i16, states: &[&'static str]) -> Vec<(String, String, String)> {
    let mut req = ListGroupsRequest::default();
    req.states_filter = states.iter().map(|s| StrBytes::from_static_str(s)).collect();
    let resp = client.send(version, req).await;
    assert_eq!(resp.error_code, 0);
    let mut groups: Vec<_> = resp
        .groups
        .iter()
        .map(|g| {
            (
                g.group_id.0.to_string(),
                g.protocol_type.to_string(),
                g.group_state.to_string(),
            )
        })
        .collect();
    groups.sort();
    groups
}

fn delete_request(topics: &[&'static str]) -> DeleteTopicsRequest {
    let mut req = DeleteTopicsRequest::default();
    req.topic_names = topics.iter().map(|t| name(t)).collect();
    req.timeout_ms = 5000;
    req
}

fn delete_errors(response: &DeleteTopicsResponse) -> Vec<i16> {
    response.responses.iter().map(|r| r.error_code).collect()
}

#[tokio::test]
async fn a_recreated_topic_has_no_offsets_after_a_delete_with_a_failed_journal() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let broker = kascada::start(config(&data)).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    commit(&mut client, "g", "t", 5).await;

    fail_offsets_journal(&mut client, &root, &data).await;
    let refused = client.send(6, commit_request("g", "t", 6)).await;
    assert_ne!(
        refused.topics[0].partitions[0].error_code, 0,
        "the journal must have failed"
    );

    let deleted = client.try_send(5, delete_request(&["t"])).await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    assert_nothing_committed(&mut client, "g", "t").await;

    broker.shutdown().await;
    let broker = kascada::start(config(&data)).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    assert_nothing_committed(&mut client, "g", "t").await;
    // The topic was deleted, so the client is told so: the leftovers cannot be used.
    assert_eq!(delete_errors(&deleted.expect("no response to DeleteTopics")), [0]);
    broker.shutdown().await;
}

#[tokio::test]
async fn a_recreated_topic_has_no_offsets_after_its_files_could_not_be_removed() {
    let (broker, dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    commit(&mut client, "g", "t", 5).await;

    // A file in place of the partition's directory cannot be removed as one.
    let partition = dir.path().join("t-0");
    std::fs::remove_dir_all(&partition).unwrap();
    std::fs::write(&partition, b"").unwrap();
    client.try_send(5, delete_request(&["t"])).await;
    std::fs::remove_file(&partition).unwrap();

    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    assert_nothing_committed(&mut client, "g", "t").await;
    broker.shutdown().await;
    let broker = kascada::start(config(dir.path())).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    assert_nothing_committed(&mut client, "g", "t").await;
    broker.shutdown().await;
}

#[tokio::test]
async fn a_recreated_topic_has_no_offsets_after_a_stop_part_way_through_a_delete() {
    let (broker, dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    create(&mut client, "kept", 1).await;
    commit(&mut client, "g", "t", 5).await;
    commit(&mut client, "keeper", "kept", 7).await;

    // Only the first step of DeleteTopics: the broker stops before the offsets are removed.
    assert!(broker.broker.topics.delete("t").is_ok());
    broker.shutdown().await;

    let broker = kascada::start(config(dir.path())).await.unwrap();
    let journal = std::fs::read_to_string(dir.path().join("offsets.journal")).unwrap();
    assert!(!journal.contains(r#""topic":"t""#), "leftovers kept: {journal}");
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    assert_nothing_committed(&mut client, "g", "t").await;
    assert_eq!(committed(&mut client, "keeper", "kept").await, 7);
    broker.shutdown().await;
}

#[test]
fn a_commit_written_after_its_topic_was_deleted_does_not_reach_the_new_topic() {
    // One blocking thread, so the test can hold back the journal write of a commit
    // that has already passed the "topic exists" check.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (broker, _dir) = start().await;
        let mut client = Client::connect(broker.local_addrs()[0]).await;
        create(&mut client, "t", 1).await;

        let (release, held) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || held.recv());
        client.write(6, commit_request("g", "t", 5)).await.unwrap();
        // Let the broker read the request and queue its write.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(broker.broker.topics.delete("t").is_ok());
        assert!(broker.broker.topics.create("t", 1, Default::default()).unwrap().is_ok());
        release.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        let resp = client.read::<OffsetCommitRequest>(6).await.unwrap();
        assert_eq!(resp.topics[0].partitions[0].error_code, 0);

        assert_nothing_committed(&mut client, "g", "t").await;
        broker.shutdown().await;
    });
}

#[tokio::test]
async fn offsets_journalled_without_a_topic_id_are_kept_for_the_current_topic_only() {
    let (broker, dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    broker.shutdown().await;

    // The journal as written before offsets recorded their topic's ID.
    let line = |topic: &str| {
        format!(
            r#"[{{"group":"g-{topic}","topic":"{topic}","partition":0,"value":{{"offset":5,"leader_epoch":-1,"metadata":"m","commit_timestamp":1}}}}]"#
        )
    };
    std::fs::write(
        dir.path().join("offsets.journal"),
        format!("{}\n{}\n", line("t"), line("gone")),
    )
    .unwrap();

    let broker = kascada::start(config(dir.path())).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    assert_eq!(committed(&mut client, "g-t", "t").await, 5);
    // A topic created later is not the one a leftover was made for.
    create(&mut client, "gone", 1).await;
    assert_nothing_committed(&mut client, "g-gone", "gone").await;
    broker.shutdown().await;

    // The kept offset now belongs to this topic, not to the next one with its name.
    let broker = kascada::start(config(dir.path())).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    assert_eq!(committed(&mut client, "g-t", "t").await, 5);
    assert!(broker.broker.topics.delete("t").is_ok());
    create(&mut client, "t", 1).await;
    assert_nothing_committed(&mut client, "g-t", "t").await;
    broker.shutdown().await;

    // Starting rewrites the journal, which must keep each offset's topic ID.
    let broker = kascada::start(config(dir.path())).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    assert_nothing_committed(&mut client, "g-t", "t").await;
    broker.shutdown().await;
}

#[tokio::test]
async fn a_topic_that_cannot_be_deleted_fails_alone_and_keeps_the_connection() {
    let (broker, dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    for topic in ["a", "bad", "c"] {
        create(&mut client, topic, 1).await;
    }
    commit(&mut client, "g", "a", 5).await;

    // The topic list cannot be saved, so no topic is deleted.
    let blocker = dir.path().join("topics.tmp");
    std::fs::create_dir(&blocker).unwrap();
    let resp = client
        .try_send(5, delete_request(&["a", "c"]))
        .await
        .expect("connection dropped");
    assert_eq!(delete_errors(&resp), [56, 56], "KAFKA_STORAGE_ERROR");
    assert_eq!(committed(&mut client, "g", "a").await, 5);
    std::fs::remove_dir(&blocker).unwrap();

    // One topic's files cannot be removed; the others are still deleted.
    let partition = dir.path().join("bad-0");
    std::fs::remove_dir_all(&partition).unwrap();
    std::fs::write(&partition, b"").unwrap();
    let resp = client
        .try_send(5, delete_request(&["a", "bad", "c", "unknown"]))
        .await
        .expect("connection dropped");
    assert_eq!(delete_errors(&resp), [0, 56, 0, 3]);
    let names: Vec<_> = resp
        .responses
        .iter()
        .map(|r| r.name.as_ref().unwrap().0.to_string())
        .collect();
    assert_eq!(names, ["a", "bad", "c", "unknown"]);
    assert_nothing_committed(&mut client, "g", "a").await;
    broker.shutdown().await;
}

#[tokio::test]
async fn groups_with_only_committed_offsets_are_listed_as_empty() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "t", 1).await;
    create(&mut client, "other", 1).await;
    // Two topics for one group, which must still be listed once.
    commit(&mut client, "offsets-only", "t", 5).await;
    commit(&mut client, "offsets-only", "other", 5).await;
    commit(&mut client, "joining", "t", 5).await;

    // This group now has a member too, so it is listed as the live group it is.
    let mut protocol = JoinGroupRequestProtocol::default();
    protocol.name = StrBytes::from_static_str("range");
    let mut join = JoinGroupRequest::default();
    join.group_id = group_id("joining");
    join.protocol_type = StrBytes::from_static_str("consumer");
    join.protocols.push(protocol);
    join.session_timeout_ms = 30_000;
    let mut member = Client::connect(broker.local_addrs()[0]).await;
    member.write(0, join).await.unwrap();
    // The broker answers only when the rebalance delay is over, so watch for the member here.
    let joined = async {
        while !list_groups(&mut client, 4, &[])
            .await
            .iter()
            .any(|(_, _, state)| state == "PreparingRebalance")
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), joined)
        .await
        .expect("the member never joined");

    let row = |id: &str, protocol_type: &str, state: &str| (id.into(), protocol_type.into(), state.into());
    let (_, min, max) = *kascada::SUPPORTED_APIS
        .iter()
        .find(|(k, _, _)| *k == ApiKey::ListGroups)
        .unwrap();
    for version in min..=max {
        // Group states are in the response from v4.
        let state = |s: &'static str| if version >= 4 { s } else { "" };
        assert_eq!(
            list_groups(&mut client, version, &[]).await,
            [
                row("joining", "consumer", state("PreparingRebalance")),
                row("offsets-only", "", state("Empty"))
            ],
            "v{version}"
        );
    }
    // The filter exists from v4. Kafka ignores the case of the names in it.
    for empty in ["Empty", "empty"] {
        assert_eq!(
            list_groups(&mut client, 4, &[empty]).await,
            [row("offsets-only", "", "Empty")]
        );
    }
    assert_eq!(
        list_groups(&mut client, 4, &["PreparingRebalance"]).await,
        [row("joining", "consumer", "PreparingRebalance")]
    );
    assert!(list_groups(&mut client, 4, &["Stable"]).await.is_empty());

    // The group stays listed while any topic it has offsets for exists.
    assert_eq!(delete_errors(&client.send(5, delete_request(&["t"])).await), [0]);
    assert_eq!(
        list_groups(&mut client, 4, &["Empty"]).await,
        [row("offsets-only", "", "Empty")]
    );
    assert_eq!(delete_errors(&client.send(5, delete_request(&["other"])).await), [0]);
    assert!(list_groups(&mut client, 4, &["Empty"]).await.is_empty());
    broker.shutdown().await;
}

// Transactions. These write through the broker's own types.

/// Register `producer_id` with the partition and append one transactional record.
fn write_in_transaction(broker: &RunningBroker, topic: &str, producer_id: i64, sequence: i32) {
    let partition = broker.broker.topics.partition(topic, 0).unwrap();
    let record = Record {
        transactional: true,
        control: false,
        partition_leader_epoch: 0,
        producer_id,
        producer_epoch: 0,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence,
        timestamp: 2_000,
        key: None,
        value: Some(Bytes::from_static(b"transactional")),
        headers: Default::default(),
        delete_horizon: false,
    };
    let mut records = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut records, [&record], &options).unwrap();
    let batches = kascada::batch::split_and_validate(&records).unwrap();
    let mut log = partition.log.lock().unwrap();
    log.register_producer(producer_id, 0);
    log.append(&records, &batches).unwrap();
    partition.high_watermark.send_replace(log.log_end_offset());
}

fn end_transaction(broker: &RunningBroker, topic: &str, producer_id: i64, commit: bool) {
    let partition = broker.broker.topics.partition(topic, 0).unwrap();
    partition.write_marker(producer_id, 0, commit).unwrap();
}

fn fetch_request(topic: &'static str, offset: i64, isolation_level: i8, max_wait_ms: i32) -> FetchRequest {
    let mut p = FetchPartition::default();
    p.partition = 0;
    p.fetch_offset = offset;
    p.current_leader_epoch = -1;
    p.partition_max_bytes = 1 << 20;
    let mut t = FetchTopic::default();
    t.topic = name(topic);
    t.partitions.push(p);
    let mut req = FetchRequest::default();
    req.replica_id = BrokerId(-1);
    req.max_wait_ms = max_wait_ms;
    req.min_bytes = 1;
    req.max_bytes = 1 << 20;
    req.session_epoch = -1;
    req.isolation_level = isolation_level;
    req.topics.push(t);
    req
}

/// The offsets a fetch returned, its last stable offset and its aborted transactions.
async fn fetched(client: &mut Client, req: FetchRequest) -> (Vec<i64>, i64, Vec<(i64, i64)>) {
    let resp = client.send(12, req).await;
    let p = &resp.responses[0].partitions[0];
    assert_eq!(p.error_code, 0);
    let offsets = match &p.records {
        Some(records) if !records.is_empty() => kascada::batch::split_and_validate(records)
            .unwrap()
            .iter()
            .map(|(h, _)| h.base_offset)
            .collect(),
        _ => Vec::new(),
    };
    let aborted = p.aborted_transactions.iter().flatten();
    let aborted = aborted.map(|a| (a.producer_id.0, a.first_offset)).collect();
    (offsets, p.last_stable_offset, aborted)
}

async fn list_offset(client: &mut Client, topic: &'static str, timestamp: i64, isolation_level: i8) -> i64 {
    let mut p = ListOffsetsPartition::default();
    p.partition_index = 0;
    p.timestamp = timestamp;
    p.current_leader_epoch = -1;
    let mut t = ListOffsetsTopic::default();
    t.name = name(topic);
    t.partitions.push(p);
    let mut req = ListOffsetsRequest::default();
    req.replica_id = BrokerId(-1);
    req.isolation_level = isolation_level;
    req.topics.push(t);
    let resp = client.send(6, req).await;
    assert_eq!(resp.topics[0].partitions[0].error_code, 0);
    resp.topics[0].partitions[0].offset
}

#[tokio::test]
async fn fetch_and_list_offsets_respect_the_isolation_level() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "iso", 1).await;
    produce(&mut client, "iso", 0, batch(10)).await; // 0, at time 1000
    write_in_transaction(&broker, "iso", 5, 0); // 1, at time 2000
    produce(&mut client, "iso", 0, batch(10)).await; // 2

    for (isolation, offsets, end, at_2000) in [(0, vec![0, 1, 2], 3, 1), (1, vec![0], 1, -1)] {
        let got = fetched(&mut client, fetch_request("iso", 0, isolation, 0)).await;
        assert_eq!(got, (offsets, 1, vec![]), "isolation level {isolation}");
        assert_eq!(list_offset(&mut client, "iso", -1, isolation).await, end);
        assert_eq!(list_offset(&mut client, "iso", -2, isolation).await, 0);
        assert_eq!(list_offset(&mut client, "iso", 2_000, isolation).await, at_2000);
        assert_eq!(list_offset(&mut client, "iso", 500, isolation).await, 0);
    }

    end_transaction(&broker, "iso", 5, false); // 3
    // Later than every record and earlier than the marker, which counts as one, as in Kafka.
    for isolation in [0, 1] {
        assert_eq!(list_offset(&mut client, "iso", 3_000, isolation).await, 3);
    }
    let got = fetched(&mut client, fetch_request("iso", 0, 1, 0)).await;
    assert_eq!(got, (vec![0, 1, 2, 3], 4, vec![(5, 1)]));
    let got = fetched(&mut client, fetch_request("iso", 0, 0, 0)).await;
    assert_eq!(got, (vec![0, 1, 2, 3], 4, vec![]));
    assert_eq!(list_offset(&mut client, "iso", -1, 1).await, 4);
    assert_eq!(list_offset(&mut client, "iso", 2_000, 1).await, 1);
    broker.shutdown().await;
}

#[tokio::test]
async fn a_marker_wakes_a_waiting_committed_fetch() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    create(&mut client, "wake", 1).await;
    write_in_transaction(&broker, "wake", 5, 0);

    client.write(12, fetch_request("wake", 0, 1, 60_000)).await.unwrap();
    // It waits: there is nothing committed to give it.
    let early = tokio::time::timeout(Duration::from_millis(300), client.stream.peek(&mut [0])).await;
    assert!(early.is_err(), "answered before the transaction ended");
    end_transaction(&broker, "wake", 5, true);
    let resp = tokio::time::timeout(Duration::from_secs(10), client.read::<FetchRequest>(12))
        .await
        .expect("the marker did not wake the fetch")
        .unwrap();
    assert!(
        resp.responses[0].partitions[0]
            .records
            .as_ref()
            .is_some_and(|r| !r.is_empty())
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn a_data_directory_written_by_0_1_1_opens() {
    let root = tempfile::tempdir().unwrap();
    // Written by 0.1.1: six records from an idempotent producer in three segments,
    // and a group that committed offset 4.
    copy_dir(Path::new("tests/fixtures/data-0.1.1"), root.path());
    let broker = kascada::start(config(root.path())).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    assert_eq!(list_offset(&mut client, "old", -1, 1).await, 6);
    let got = fetched(&mut client, fetch_request("old", 0, 1, 0)).await;
    assert_eq!(got, (vec![0, 1], 6, vec![]));
    assert_eq!(committed(&mut client, "old-group", "old").await, 4);

    // The producer's sequence was read from the old snapshot and the segment after it.
    let partition = broker.broker.topics.partition("old", 0).unwrap();
    assert_eq!(partition.log.lock().unwrap().producer_epoch(0), Some(0));
    write_in_transaction(&broker, "old", 0, 6);
    end_transaction(&broker, "old", 0, false);
    assert_eq!(list_offset(&mut client, "old", -1, 1).await, 8);
    broker.shutdown().await;
}

/// No code makes gaps yet, so make them in the files of a stopped broker: take the
/// batches at `offsets` out of a segment and remove its index.
fn cut_out(data: &Path, topic: &str, segment: i64, offsets: &[i64]) {
    let path = data.join(format!("{topic}-0/{segment:020}.log"));
    let bytes = std::fs::read(&path).unwrap();
    let mut left = Vec::new();
    for (header, range) in kascada::batch::split_and_validate(&bytes).unwrap() {
        if !offsets.contains(&header.base_offset) {
            left.extend_from_slice(&bytes[range]);
        }
    }
    std::fs::write(&path, left).unwrap();
    let _ = std::fs::remove_file(path.with_extension("index"));
}

#[tokio::test]
async fn a_waiting_fetch_in_a_gap_is_answered_at_once() {
    let (broker, dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    // The records are stamped long ago, so keep them for ever.
    let mut keep = CreatableTopicConfig::default();
    keep.name = StrBytes::from_static_str("retention.ms");
    keep.value = Some(StrBytes::from_static_str("-1"));
    let mut topic = CreatableTopic::default();
    topic.name = name("gaps");
    topic.num_partitions = 1;
    topic.replication_factor = 1;
    topic.configs.push(keep);
    let mut req = CreateTopicsRequest::default();
    req.topics.push(topic);
    req.timeout_ms = 5000;
    assert_eq!(client.send(5, req).await.topics[0].error_code, 0);
    // Three segments of two one-record batches.
    for segment in 0..3 {
        if segment > 0 {
            let partition = broker.broker.topics.partition("gaps", 0).unwrap();
            partition.log.lock().unwrap().roll().unwrap();
        }
        for _ in 0..2 {
            produce(&mut client, "gaps", 0, batch(10)).await;
        }
    }
    broker.shutdown().await;
    // The end of the first segment and all of the second.
    cut_out(dir.path(), "gaps", 0, &[1]);
    cut_out(dir.path(), "gaps", 2, &[2, 3]);

    let broker = kascada::start(config(dir.path())).await.unwrap();
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    for isolation in [0, 1] {
        let request = fetch_request("gaps", 1, isolation, 60_000);
        let got = tokio::time::timeout(Duration::from_secs(10), fetched(&mut client, request))
            .await
            .expect("the fetch waited although there is a later record");
        assert_eq!(got.0, [4, 5], "isolation level {isolation}");
    }
    assert_eq!(list_offset(&mut client, "gaps", -1, 0).await, 6);
    broker.shutdown().await;
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[tokio::test]
async fn only_the_transaction_requests_that_work_are_offered() {
    let (broker, _dir) = start().await;
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    let offered = client.send(3, ApiVersionsRequest::default()).await;
    let range = |key: ApiKey| {
        let found = offered.api_keys.iter().find(|a| a.api_key == key as i16);
        found.map(|a| (a.min_version, a.max_version))
    };
    assert_eq!(range(ApiKey::AddPartitionsToTxn), Some((0, 3)));
    assert_eq!(range(ApiKey::EndTxn), Some((0, 3)));
    assert_eq!(range(ApiKey::AddOffsetsToTxn), Some((0, 3)));
    assert_eq!(range(ApiKey::TxnOffsetCommit), Some((0, 3)));
    // Versions of the second transaction protocol are not offered, and asked all the
    // same, the broker hangs up rather than pretend.
    let mut add = AddOffsetsToTxnRequest::default();
    add.group_id = group_id("g");
    assert!(client.try_send(4, add).await.is_none());
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    assert!(client.try_send(4, TxnOffsetCommitRequest::default()).await.is_none());

    // Only groups and transactional IDs have a coordinator here.
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    let (code, _) = client.find_coordinator(4, "share", 2).await;
    assert_eq!(error_name(code), "InvalidRequest");
    broker.shutdown().await;
}

/// A connection with a new transactional producer and partition 0 of `t` added.
async fn transaction(broker: &RunningBroker) -> (Client, Pid) {
    let mut client = Client::connect(broker.local_addrs()[0]).await;
    client.create_topic("t", 1).await;
    let (code, pid) = client.init(4, "id", 60_000, NO_PID).await;
    assert_eq!(code, 0, "{}", error_name(code));
    assert_eq!(client.add(3, "id", pid, "t", &[0]).await, 0);
    (client, pid)
}

#[tokio::test]
async fn a_commit_is_answered_only_once_it_can_be_read() {
    let (broker, _dir) = start().await;
    let (mut client, pid) = transaction(&broker).await;
    let records = record_batch(pid, 0, true, "x");
    assert_eq!(client.produce(9, Some("id"), "t", 0, records).await, (0, 0));
    assert_eq!(client.end(3, "id", pid, true).await, 0);
    // No waiting: the marker was written before the answer.
    let got = client.fetch(12, "t", 0, 0, 1).await;
    assert_eq!((got.batches.len(), got.last_stable_offset), (2, 2));
    broker.shutdown().await;
}

#[tokio::test]
async fn a_client_cannot_write_a_marker() {
    let (broker, _dir) = start().await;
    let (mut client, pid) = transaction(&broker).await;
    let mut marker = kascada::batch::marker(pid.id, pid.epoch, true, 1_000);
    let (code, _) = client.produce(9, Some("id"), "t", 0, Bytes::from(marker.clone())).await;
    assert_eq!(error_name(code), "InvalidRecord");
    // Nor one that does not say it is part of a transaction.
    marker[22] &= !0x10;
    let crc = crc32c::crc32c(&marker[21..]);
    marker[17..21].copy_from_slice(&crc.to_be_bytes());
    let (code, _) = client.produce(9, Some("id"), "t", 0, Bytes::from(marker)).await;
    assert_eq!(error_name(code), "InvalidRecord");
    assert_eq!(client.list_offset(6, "t", 0, -1, 0).await, (0, 0));
    broker.shutdown().await;
}

#[tokio::test]
async fn the_longest_transaction_timeout_is_a_setting() {
    for (args, env) in [
        (&["--transaction-max-timeout-ms", "1000"][..], &[][..]),
        (&[], &[("KASCADA_TRANSACTION_MAX_TIMEOUT_MS", "1000")]),
    ] {
        let broker = serve(args, env).await;
        let mut client = Client::connect(&broker.address).await;
        let (code, _) = client.init(4, "id", 1_001, NO_PID).await;
        assert_eq!(error_name(code), "InvalidTransactionTimeout", "{args:?} {env:?}");
        assert_eq!(client.init(4, "id", 1_000, NO_PID).await.0, 0);
    }
}

#[tokio::test]
async fn the_time_an_unused_transactional_id_is_kept_is_a_setting() {
    // Both at once: the broker looks for unused IDs every 10 seconds.
    let flag = serve(&["--transactional-id-expiration-ms", "1"], &[]).await;
    let env = serve(&[], &[("KASCADA_TRANSACTIONAL_ID_EXPIRATION_MS", "1")]).await;
    for broker in [&flag, &env] {
        let mut client = Client::connect(&broker.address).await;
        let (code, pid) = client.init(4, "id", 1_000, NO_PID).await;
        assert_eq!(code, 0, "{}", error_name(code));
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        // A commit with nothing open, until the ID is no longer known.
        loop {
            let code = client.end(3, "id", pid, true).await;
            if error_name(code) == "InvalidProducerIdMapping" {
                break;
            }
            assert_eq!(error_name(code), "InvalidTxnState");
            assert!(std::time::Instant::now() < deadline, "never forgotten");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

#[test]
fn a_transaction_setting_below_one_is_refused() {
    for setting in ["--transaction-max-timeout-ms", "--transactional-id-expiration-ms"] {
        for value in ["0", "-1"] {
            let dir = tempfile::tempdir().unwrap();
            let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_kascada"))
                .args(["serve", "--listener", "127.0.0.1:0", "--data-dir"])
                .arg(dir.path())
                .arg(format!("{setting}={value}"))
                .stderr(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if std::time::Instant::now() > deadline {
                    child.kill().unwrap();
                    panic!("kascada started with {setting}={value}");
                }
                std::thread::sleep(Duration::from_millis(20));
            };
            assert!(!status.success(), "{setting}={value}");
        }
    }
}
