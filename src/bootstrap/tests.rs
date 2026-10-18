use super::*;
use crate::{
    catalog::{CatalogIdentity, TopicConfig},
    config::BrokerConfig,
    identity::{BrokerUuid, ClusterId, DirectoryId, TopicId},
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::sync::atomic::{AtomicU64, Ordering};
const WAIT: Duration = Duration::from_secs(30);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let p = std::env::temp_dir().join(format!(
            "kascada-bootstrap-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn definition(&self, format: bool, boot: u8) -> Definition {
        let i = CatalogIdentity {
            cluster: ClusterId::new(11).unwrap(),
            broker: BrokerUuid::new(22).unwrap(),
            broker_id: 9,
            directory: DirectoryId::new(33).unwrap(),
        };
        let topic = |name: &str, id, op| TopicDefinition {
            name: name.into(),
            id: TopicId::new(id).unwrap(),
            partitions: 2,
            config: TopicConfig {
                max_message_bytes: 1048576,
                retention_ms: -1,
                retention_bytes: None,
                segment_bytes: 16777216,
                segment_ms: 3600000,
            },
            operation: [op; 16],
            broker_time: 100,
        };
        let internal = topic("deployment-coordinators", 44, 1);
        Definition {
            root: self.0.clone(),
            open: if format {
                OpenMode::Format {
                    identity: i,
                    internal_topic: internal.clone(),
                }
            } else {
                OpenMode::Existing { identity: i }
            },
            internal_topic: internal.id,
            topics: vec![internal, topic("deployment-events", 55, 2)],
            listeners: vec![Listener {
                name: "outside".into(),
                bind: "127.0.0.1:19092".parse().unwrap(),
                advertised_host: "broker.test".into(),
                advertised_port: 9092,
            }],
            boot_operation: [boot; 16],
        }
    }
    fn start(&self, format: bool, boot: u8) -> Result<Broker, WorkerError> {
        Broker::start(workers(), self.definition(format, boot), WAIT)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn workers() -> ValidatedWorkers {
    let raw = BrokerConfig {
        shards: 2,
        ..BrokerConfig::default()
    };
    let config = raw.validate().unwrap();
    let driver = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap()
}
fn shutdown(mut broker: Broker) {
    let report = broker.shutdown(WAIT).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    for pool in Pool::ALL {
        assert_eq!(
            broker.foundation().memory().pool(pool).used(),
            Capacity::ZERO,
            "{pool:?}"
        );
    }
    for count in crate::resources::Count::ALL {
        assert_eq!(
            broker.foundation().counts().budget(count).used(),
            Capacity::ZERO,
            "{count:?}"
        );
    }
}
#[test]
fn two_owner_format_restart_and_listener_inputs() {
    let f = Fixture::new();
    let b = f.start(true, 10).unwrap();
    let first = b.serving().clone();
    let excluded = match f.start(false, 11) {
        Err(_) => true,
        Ok(other) => {
            shutdown(other);
            false
        }
    };
    shutdown(b);
    assert!(excluded, "root custody retained while owners run");
    assert_eq!(first.partitions, 4);
    assert_eq!(first.catalog.incarnation, 2);
    assert_eq!(first.listeners[0].advertised_host, "broker.test");
    assert_eq!(first.owner_partitions, [2, 2]);
    let b = f.start(false, 12).unwrap();
    let second = b.serving().clone();
    shutdown(b);
    assert_eq!(second.catalog.incarnation, 3);
    let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
    let (active,ready,epoch):(u64,u64,i32)=conn.query_row("SELECT (SELECT count(*) FROM topics WHERE active=1),(SELECT count(*) FROM partitions WHERE ready_boot=3),(SELECT min(assigned_epoch) FROM partitions)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!((active, ready, epoch), (2, 4, 1));
}
#[test]
fn missing_active_storage_never_recreates_empty_files() {
    let f = Fixture::new();
    shutdown(f.start(true, 10).unwrap());
    let directory =
        f.0.join("topic-00000000000000000000000000000037-partition-0000000000");
    let state = directory.join("partition.state");
    std::fs::remove_file(&state).unwrap();
    assert!(f.start(false, 11).is_err());
    assert!(!state.exists());
    assert!(directory.join("segment-0000000000000001.log").exists());
}
#[test]
fn deployment_uuid_config_and_layout_conflicts_fail_readiness() {
    let f = Fixture::new();
    shutdown(f.start(true, 10).unwrap());
    for mutation in 0..3 {
        let mut d = f.definition(false, 11 + mutation);
        match mutation {
            0 => d.topics[1].id = TopicId::new(99).unwrap(),
            1 => d.topics[1].config.segment_ms += 1,
            _ => d.topics[1].partitions = 1,
        }
        assert!(Broker::start(workers(), d, WAIT).is_err());
    }
}
#[test]
fn listener_inputs_refuse_invalid_advertisement_before_format() {
    let f = Fixture::new();
    let mut d = f.definition(true, 10);
    d.listeners[0].advertised_port = 0;
    assert!(Broker::start(workers(), d, WAIT).is_err());
    assert_eq!(std::fs::read_dir(&f.0).unwrap().count(), 0);
}

// Test-only helper marker. A real process kill follows a committed boundary;
// no environment switch enables fault hooks in the installed executable.
pub(super) async fn pause(ctx: &ShardContext, stage: &str) -> Result<(), WorkerError> {
    if std::env::var("KASCADA_BOOTSTRAP_PAUSE").as_deref() != Ok(stage) {
        return Ok(());
    }
    struct Marker(PathBuf);
    impl compio::driver::Dispatchable for Marker {
        fn run(self: Box<Self>) {
            std::fs::write(&self.0, b"committed boundary").unwrap();
        }
    }
    let marker =
        std::env::var_os("KASCADA_BOOTSTRAP_MARKER").ok_or_else(|| error("missing marker"))?;
    ctx.file_helpers()
        .dispatch(Marker(PathBuf::from(marker)))
        .map_err(|_| error("marker helper pressure"))?;
    std::future::pending::<()>().await;
    Ok(())
}
#[test]
fn bootstrap_process_child() {
    let Some(path) = std::env::var_os("KASCADA_BOOTSTRAP_CHILD_ROOT") else {
        return;
    };
    let f = Fixture(PathBuf::from(path));
    let b = f.start(true, 10).unwrap();
    shutdown(b);
    // Parent owns the fixture across process termination/restart.
    std::mem::forget(f);
}
#[test]
fn process_kills_resume_exact_preparing_prepared_active_epoch_ready_and_serving() {
    use std::{
        process::{Command, Stdio},
        thread,
        time::Instant,
    };
    for stage in [
        "preparing",
        "prepared",
        "active",
        "epoch",
        "ready",
        "serving",
    ] {
        let f = Fixture::new();
        let marker = f.0.with_extension("marker");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "bootstrap::tests::bootstrap_process_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("KASCADA_BOOTSTRAP_CHILD_ROOT", &f.0)
            .env("KASCADA_BOOTSTRAP_PAUSE", stage)
            .env("KASCADA_BOOTSTRAP_MARKER", &marker)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + WAIT;
        while !marker.exists() && Instant::now() < deadline {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("{stage}: child exited {status}");
            }
            thread::sleep(Duration::from_millis(5));
        }
        let reached = marker.exists();
        child.kill().unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            reached,
            "{stage}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        std::fs::remove_file(marker).unwrap();
        let b = f
            .start(false, 12)
            .unwrap_or_else(|e| panic!("{stage}: {e}"));
        let serving = b.serving().clone();
        shutdown(b);
        assert_eq!(serving.catalog.incarnation, 3, "{stage}");
        assert_eq!(serving.owner_partitions, [2, 2], "{stage}");
        let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
        let mut stmt = conn
            .prepare("SELECT id,operation,broker_time,created_boot FROM topics ORDER BY id")
            .unwrap();
        let actual: Vec<(Vec<u8>, Vec<u8>, i64, u64)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            actual[0],
            (
                TopicId::new(44).unwrap().as_bytes().to_vec(),
                vec![1; 16],
                100,
                1
            ),
            "{stage}"
        );
        assert_eq!(actual[1].0, TopicId::new(55).unwrap().as_bytes().to_vec());
        assert_eq!(actual[1].1, vec![2; 16]);
        assert_eq!(actual[1].2, 100);
        assert_eq!(actual[1].3, 2);
    }
}
#[test]
fn active_uuid_checkpoint_epoch_and_schema_damage_stay_offline() {
    for mutation in 0..7 {
        let f = Fixture::new();
        shutdown(f.start(true, 10).unwrap());
        let directory =
            f.0.join("topic-00000000000000000000000000000037-partition-0000000000");
        match mutation {
            0 => {
                let file = directory.join("segment-0000000000000001.log");
                let mut bytes = std::fs::read(&file).unwrap();
                bytes[48] ^= 1;
                std::fs::write(file, bytes).unwrap();
            }
            1 => {
                let file = directory.join("checkpoint-0000000000000002");
                let mut bytes = std::fs::read(&file).unwrap();
                let last = bytes.len() - 1;
                bytes[last] ^= 1;
                std::fs::write(file, bytes).unwrap();
            }
            2 => {
                let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
                conn.execute(
                    "UPDATE partitions SET assigned_epoch=2 WHERE topic=?1 AND idx=0",
                    [TopicId::new(55).unwrap().as_bytes()],
                )
                .unwrap(); // A legitimate epoch gap can recover; corrupt exact persisted creation epoch instead.
                conn.execute_batch("PRAGMA ignore_check_constraints=ON; UPDATE partitions SET creation_epoch=9 WHERE idx=0;").unwrap();
            }
            3 => {
                let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
                conn.pragma_update(None, "user_version", 1).unwrap();
            }
            4 => {
                let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
                let mut receipt: Vec<u8> = conn
                    .query_row(
                        "SELECT receipt FROM prepared WHERE topic=?1 AND idx=0",
                        [TopicId::new(55).unwrap().as_bytes()],
                        |r| r.get(0),
                    )
                    .unwrap();
                receipt[319] ^= 1;
                conn.execute(
                    "UPDATE prepared SET receipt=?1 WHERE topic=?2 AND idx=0",
                    rusqlite::params![receipt, TopicId::new(55).unwrap().as_bytes()],
                )
                .unwrap();
            }
            5 => {
                let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
                conn.execute("UPDATE partitions SET ready_boot=0 WHERE idx=0", [])
                    .unwrap();
            }
            _ => {
                let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
                conn.execute(
                    "UPDATE partitions SET assigned_epoch=2147483647 WHERE idx=0",
                    [],
                )
                .unwrap();
            }
        }
        assert!(f.start(false, 11).is_err(), "mutation {mutation}");
    }
}

pub(super) async fn native_fixture(
    ctx: &ShardContext,
    handle: &crate::storage::append::AppendHandle,
    binding: &crate::routing::Binding,
    recovered: bool,
) -> Result<(), WorkerError> {
    readback_tests::maintenance(ctx, handle, binding)?;
    produce_tests::producer_retry_tests::history_maintenance(ctx, handle, binding)?;
    produce_tests::producer_retry_tests::lifecycle_maintenance(ctx, handle, binding)?;
    if std::env::var("KASCADA_BOOTSTRAP_NATIVE_SOURCE").as_deref() != Ok("yes")
        || binding.partition.topic() != TopicId::new(55).unwrap()
        || binding.partition.index() != 0
    {
        return Ok(());
    }
    let bytes = include_bytes!("../../tools/codec-fixtures/vectors/librdkafka-lz4.batch");
    if recovered {
        let read = handle.readback(1).map_err(error)?.await.map_err(error)?;
        if read.c != 3
            || read.base_offset != Some(0)
            || read.last_offset != Some(2)
            || read
                .native()
                .ok_or_else(|| error("missing committed native"))?[61..]
                != bytes[61..]
        {
            return Err(error("restarted committed native mismatch"));
        }
    } else {
        let mut input =
            crate::buffer::OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                .map_err(error)?;
        input.as_mut_slice().copy_from_slice(bytes);
        let input = input
            .try_share(ctx.memory().pool(Pool::Ingress))
            .map_err(|(_, e)| error(e))?;
        let proof = handle
            .validate_native(input, 0..bytes.len())
            .map_err(|(_, _, e)| error(e))?
            .await
            .into_value(ctx)
            .map_err(error)?;
        let crate::cpu::CpuValue::Native(Ok(proof)) = proof else {
            return Err(error("native fixture proof"));
        };
        let receipt = handle
            .submit(proof, binding.clone(), std::time::Instant::now() + WAIT)
            .map_err(|(_, e)| error(e))?
            .await
            .map_err(|e| error(e.error))?;
        if (
            receipt.base_offset,
            receipt.last_offset,
            receipt.leader_epoch,
        ) != (0, 2, 0)
        {
            return Err(error("native fixture receipt"));
        }
    }
    Ok(())
}
#[test]
fn native_restart_process_child() {
    let Some(path) = std::env::var_os("KASCADA_BOOTSTRAP_NATIVE_ROOT") else {
        return;
    };
    let f = Fixture(PathBuf::from(path));
    let format = std::env::var("KASCADA_BOOTSTRAP_NATIVE_MODE").as_deref() == Ok("format");
    let b = f.start(format, if format { 10 } else { 12 }).unwrap();
    shutdown(b);
    std::mem::forget(f);
}
#[test]
fn real_lz4_committed_native_survives_new_epoch_at_nonempty_c() {
    use std::process::Command;
    let f = Fixture::new();
    for mode in ["format", "existing"] {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "bootstrap::tests::native_restart_process_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("KASCADA_BOOTSTRAP_NATIVE_ROOT", &f.0)
            .env("KASCADA_BOOTSTRAP_NATIVE_MODE", mode)
            .env("KASCADA_BOOTSTRAP_NATIVE_SOURCE", "yes")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
    let epoch: i32 = conn
        .query_row(
            "SELECT assigned_epoch FROM partitions WHERE topic=?1 AND idx=0",
            [TopicId::new(55).unwrap().as_bytes()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(epoch, 1);
}

fn discovery_header(key: i16, version: i16, correlation: i32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend(key.to_be_bytes());
    body.extend(version.to_be_bytes());
    body.extend(correlation.to_be_bytes());
    body.extend((-1i16).to_be_bytes());
    body
}
fn discovery_wire(body: &[u8]) -> Vec<u8> {
    let mut wire = (body.len() as i32).to_be_bytes().to_vec();
    wire.extend(body);
    wire
}
fn discovery_reply(stream: &mut std::net::TcpStream) -> Vec<u8> {
    use std::io::Read;
    let mut prefix = [0; 4];
    stream.read_exact(&mut prefix).unwrap();
    let size = i32::from_be_bytes(prefix);
    assert!((4..65536).contains(&size));
    let mut body = vec![0; size as usize];
    stream.read_exact(&mut body).unwrap();
    body
}
fn discovery_connect(port: u16) -> std::net::TcpStream {
    let stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
}
#[test]
fn kafka_discovery_real_transport_two_listeners_pipeline_and_disconnect() {
    use std::io::{Read, Write};
    let f = Fixture::new();
    let first = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let second = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let ports = [
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    ];
    drop(first);
    drop(second);
    let mut d = f.definition(true, 10);
    d.listeners = ports
        .iter()
        .enumerate()
        .map(|(i, &port)| Listener {
            name: format!("listener-{i}"),
            bind: format!("127.0.0.1:{port}").parse().unwrap(),
            advertised_host: if i == 0 { "127.0.0.1" } else { "localhost" }.into(),
            advertised_port: port,
        })
        .collect();
    let broker = Broker::serve(workers(), d, WAIT).unwrap();
    assert_eq!(broker.serving().owner_partitions, [2, 2]);
    for (listener, &port) in ports.iter().enumerate() {
        let mut stream = discovery_connect(port);
        let mut api = discovery_header(18, 3, 1);
        api.extend([0, 2, b'x', 2, b'1', 0]);
        let mut metadata = discovery_header(3, 8, 2);
        metadata.extend((-1i32).to_be_bytes());
        metadata.extend([1, 0, 0]);
        // Both requests are pipelined before any response is read; fragments cover
        // prefix/body boundaries without changing the wire bytes.
        let mut pipeline = discovery_wire(&api);
        pipeline.extend(discovery_wire(&metadata));
        for fragment in pipeline.chunks(3) {
            stream.write_all(fragment).unwrap();
        }
        let response = discovery_reply(&mut stream);
        // Independent ApiVersions3 schema/profile oracle: header0 correlation,
        // error, compact ten-entry array, entry tags, throttle and body tags.
        // discovery_reply reads precisely the declared frame payload length.
        let mut expected = Vec::new();
        expected.extend(1i32.to_be_bytes());
        expected.extend(0i16.to_be_bytes());
        expected.push(11); // ten approved entries + compact-array sentinel
        for (key, minimum, maximum) in [
            (3i16, 8i16, 9i16),
            (18, 0, 3),
            (0, 7, 7),
            (22, 3, 3),
            (2, 4, 4),
            (23, 3, 3),
            (1, 11, 11),
            (10, 2, 3),
            (8, 8, 8),
            (9, 7, 7),
        ] {
            expected.extend(key.to_be_bytes());
            expected.extend(minimum.to_be_bytes());
            expected.extend(maximum.to_be_bytes());
            expected.push(0); // entry tagged fields
        }
        expected.extend(0i32.to_be_bytes()); // throttle
        expected.push(0); // body tagged fields, no flexible response header
        assert_eq!(expected.len(), 82); // 4 + 2 + 1 + 10*7 + 4 + 1
        assert_eq!(response, expected);
        let response = discovery_reply(&mut stream);
        let mut at = 0;
        fn i32_at(bytes: &[u8], at: &mut usize) -> i32 {
            let value = i32::from_be_bytes(bytes[*at..*at + 4].try_into().unwrap());
            *at += 4;
            value
        }
        fn i16_at(bytes: &[u8], at: &mut usize) -> i16 {
            let value = i16::from_be_bytes(bytes[*at..*at + 2].try_into().unwrap());
            *at += 2;
            value
        }
        fn string_at<'a>(bytes: &'a [u8], at: &mut usize) -> &'a str {
            let size = i16_at(bytes, at) as usize;
            let s = std::str::from_utf8(&bytes[*at..*at + size]).unwrap();
            *at += size;
            s
        }
        assert_eq!(i32_at(&response, &mut at), 2);
        assert_eq!(i32_at(&response, &mut at), 0);
        assert_eq!(i32_at(&response, &mut at), 1);
        assert_eq!(i32_at(&response, &mut at), 9);
        assert_eq!(
            string_at(&response, &mut at),
            if listener == 0 {
                "127.0.0.1"
            } else {
                "localhost"
            }
        );
        assert_eq!(i32_at(&response, &mut at), i32::from(port));
        assert_eq!(i16_at(&response, &mut at), -1);
        assert_eq!(
            string_at(&response, &mut at),
            "0000000000000000000000000000000b"
        );
        assert_eq!(i32_at(&response, &mut at), 9);
        assert_eq!(i32_at(&response, &mut at), 2);
        for topic in ["deployment-coordinators", "deployment-events"] {
            assert_eq!(i16_at(&response, &mut at), 0);
            assert_eq!(string_at(&response, &mut at), topic);
            assert_eq!(response[at], u8::from(topic == "deployment-coordinators"));
            at += 1;
            assert_eq!(i32_at(&response, &mut at), 2);
            for partition in 0..2 {
                assert_eq!(i16_at(&response, &mut at), 0);
                assert_eq!(i32_at(&response, &mut at), partition);
                assert_eq!(i32_at(&response, &mut at), 9);
                assert_eq!(i32_at(&response, &mut at), 0);
                assert_eq!(i32_at(&response, &mut at), 1);
                assert_eq!(i32_at(&response, &mut at), 9);
                assert_eq!(i32_at(&response, &mut at), 1);
                assert_eq!(i32_at(&response, &mut at), 9);
                assert_eq!(i32_at(&response, &mut at), 0);
            }
            assert_eq!(i32_at(&response, &mut at), i32::MIN);
        }
        assert_eq!(i32_at(&response, &mut at), i32::MIN);
        assert_eq!(at, response.len());
        // Explicit unknown and invalid names never fabricate topic/partition success.
        for (name, error) in [("absent", 3i16), ("bad/name", 17i16)] {
            let mut body = discovery_header(3, 8, 3);
            body.extend(1i32.to_be_bytes());
            body.extend((name.len() as i16).to_be_bytes());
            body.extend(name.as_bytes());
            body.extend([1, 0, 0]);
            stream.write_all(&discovery_wire(&body)).unwrap();
            let r = discovery_reply(&mut stream);
            let mut at = 8;
            assert_eq!(i32_at(&r, &mut at), 1);
            i32_at(&r, &mut at);
            string_at(&r, &mut at);
            i32_at(&r, &mut at);
            i16_at(&r, &mut at);
            string_at(&r, &mut at);
            i32_at(&r, &mut at);
            assert_eq!(i32_at(&r, &mut at), 1);
            assert_eq!(i16_at(&r, &mut at), error);
            assert_eq!(string_at(&r, &mut at), name);
            at += 1;
            assert_eq!(i32_at(&r, &mut at), 0);
        }
        drop(stream);
        for body in [
            discovery_header(0, 7, 4),
            {
                let mut b = api.clone();
                b.push(0);
                b
            },
            {
                let mut b = discovery_header(3, 8, 5);
                b.extend(i32::MAX.to_be_bytes());
                b.extend([0, 0, 0]);
                b
            },
        ] {
            let mut stream = discovery_connect(port);
            stream.write_all(&discovery_wire(&body)).unwrap();
            assert_eq!(stream.read(&mut [0; 1]).unwrap(), 0);
        }
        let mut truncated = discovery_connect(port);
        truncated.write_all(&[0, 0, 0, 20, 0, 18]).unwrap();
        truncated.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(truncated.read(&mut [0; 1]).unwrap(), 0);
    }
    // An idle partial prefix remains bounded and graceful close retires its I/O,
    // task, socket, request count and ingress leases.
    let mut partial = discovery_connect(ports[0]);
    partial.write_all(&[0, 0]).unwrap();
    shutdown(broker);
    let terminal = partial.read(&mut [0; 1]);
    assert!(
        matches!(terminal, Ok(0))
            || terminal.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset)
    );
}

#[test]
fn kafka_discovery_connection_quota_stops_accept_and_releases_after_disconnect() {
    use std::io::{Read, Write};
    let f = Fixture::new();
    let bound = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = bound.local_addr().unwrap().port();
    drop(bound);
    let mut d = f.definition(true, 10);
    d.listeners[0].bind = format!("127.0.0.1:{port}").parse().unwrap();
    d.listeners[0].advertised_host = "127.0.0.1".into();
    d.listeners[0].advertised_port = port;
    let mut raw = BrokerConfig {
        shards: 2,
        ..BrokerConfig::default()
    };
    raw.limits.connections = 2;
    let config = raw.validate().unwrap();
    let options = WorkerOptions {
        driver: DriverMode::Polling,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let broker = Broker::serve(options, d, WAIT).unwrap();
    let mut first = discovery_connect(port);
    first.write_all(&[0]).unwrap();
    let mut second = discovery_connect(port);
    second.write_all(&[0]).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while broker
        .foundation()
        .counts()
        .budget(crate::resources::Count::Requests)
        .used()
        .items
        != 2
    {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        broker
            .foundation()
            .counts()
            .budget(crate::resources::Count::Connections)
            .used()
            .items,
        2
    );
    let mut third = discovery_connect(port);
    third
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let body = discovery_header(18, 0, 45);
    third.write_all(&discovery_wire(&body)).unwrap();
    assert!(third.read(&mut [0; 1]).is_err_and(|e| matches!(
        e.kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    )));
    assert_eq!(
        broker
            .foundation()
            .counts()
            .budget(crate::resources::Count::Requests)
            .used()
            .items,
        2
    );
    drop(first);
    third
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(&discovery_reply(&mut third)[..4], &45i32.to_be_bytes());
    drop(second);
    drop(third);
    shutdown(broker);
}

#[test]
fn kafka_discovery_slow_reader_pipelines_keep_one_admitted_response() {
    use std::io::Write;
    let f = Fixture::new();
    let bound = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = bound.local_addr().unwrap().port();
    drop(bound);
    let mut d = f.definition(true, 10);
    d.topics[1].name = "x".repeat(249);
    d.listeners[0].bind = format!("127.0.0.1:{port}").parse().unwrap();
    d.listeners[0].advertised_host = "127.0.0.1".into();
    d.listeners[0].advertised_port = port;
    let broker = Broker::serve(workers(), d, WAIT).unwrap();
    let mut peer = discovery_connect(port);
    peer.set_write_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    // Shrink the peer receive buffer to force real TCP write pressure.
    use std::os::fd::AsRawFd;
    let bytes = 1024i32;
    // SAFETY: valid live socket and correctly sized immutable integer pointer.
    assert_eq!(
        unsafe {
            libc::setsockopt(
                peer.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&bytes as *const i32).cast(),
                std::mem::size_of_val(&bytes) as libc::socklen_t,
            )
        },
        0
    );
    let mut body = discovery_header(3, 8, 55);
    body.extend(64i32.to_be_bytes());
    for _ in 0..64 {
        body.extend(249i16.to_be_bytes());
        body.extend("x".repeat(249).as_bytes());
    }
    body.extend([0, 0, 0]);
    let wire = discovery_wire(&body);
    let mut blocked = false;
    for _ in 0..512 {
        match peer.write_all(&wire) {
            Ok(()) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                blocked = true;
                break;
            }
            Err(e) => panic!("unexpected client write failure: {e}"),
        }
    }
    assert!(blocked, "real pipeline must encounter TCP backpressure");
    // One response and one borrowed request remain funded; pipeline bytes remain
    // in bounded kernel socket queues, not an unbounded broker request queue.
    assert!(
        broker
            .foundation()
            .counts()
            .budget(crate::resources::Count::Requests)
            .used()
            .items
            <= 1
    );
    assert!(
        broker
            .foundation()
            .memory()
            .pool(Pool::Response)
            .used()
            .bytes
            < 65536
    );
    assert!(
        broker
            .foundation()
            .memory()
            .pool(Pool::Ingress)
            .used()
            .bytes
            < 131072
    );
    drop(peer);
    shutdown(broker);
}

#[test]
fn kafka_discovery_bind_failure_refuses_promptly_and_releases_root() {
    let f = Fixture::new();
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let second = occupied.local_addr().unwrap().port();
    let first_socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let first = first_socket.local_addr().unwrap().port();
    drop(first_socket);
    let listeners = || {
        [first, second]
            .iter()
            .enumerate()
            .map(|(i, &port)| Listener {
                name: format!("listener-{i}"),
                bind: format!("127.0.0.1:{port}").parse().unwrap(),
                advertised_host: "127.0.0.1".into(),
                advertised_port: port,
            })
            .collect()
    };
    let mut d = f.definition(true, 10);
    d.listeners = listeners();
    let started = std::time::Instant::now();
    assert!(Broker::serve(workers(), d, WAIT).is_err());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "second bind error must publish rather than wait30s startup timeout"
    );
    assert!(
        std::net::TcpStream::connect(("127.0.0.1", first)).is_err(),
        "first bound socket cannot remain externally activated after second bind refusal"
    );
    drop(occupied);
    let mut d = f.definition(false, 11);
    d.listeners = listeners();
    shutdown(Broker::serve(workers(), d, WAIT).unwrap());
}

#[test]
fn kafka_discovery_partition_availability_and_authorization_fields_are_exact() {
    use crate::{
        identity::{AssignmentGeneration, ConfigVersion, LeaderEpoch, PartitionId},
        protocol::{Discovery, Metadata, Topic, codec},
        routing::Binding,
    };
    let f = Fixture::new();
    let broker = f.start(true, 10).unwrap();
    let topic = TopicId::new(55).unwrap();
    let cluster = ClusterId::new(11).unwrap();
    // Isolated codec oracle: these bindings authorize no operation and do not
    // stand in for the production owner/discovery compatibility checks above.
    let snapshot_credit = broker
        .foundation()
        .memory()
        .pool(Pool::Catalog)
        .try_reserve(Capacity::new(4096, 1))
        .unwrap();
    let snapshot = Discovery {
        coordinator_buckets: 1,
        coordinator_mapping_version: 1,
        fetch: crate::protocol::fetch_session::Cache::new(
            broker.foundation().memory().pool(Pool::Response),
            1,
        )
        .unwrap(),
        broker: 9,
        cluster: "0000000000000000000000000000000b".into(),
        topics: vec![Topic {
            name: "isolated-codec".into(),
            id: topic,
            internal: false,
            route_start: 0,
            routes: (0..2)
                .map(|index| Binding {
                    partition: PartitionId::new(cluster, topic, index).unwrap(),
                    owner: broker.foundation().token(index as usize).unwrap(),
                    assignment: AssignmentGeneration::new(1).unwrap(),
                    config: ConfigVersion::new(1).unwrap(),
                    epoch: LeaderEpoch::new(7).unwrap(),
                })
                .collect(),
        }],
        _credit: snapshot_credit,
    };
    let mut body = discovery_header(3, 8, 99);
    body.extend((-1i32).to_be_bytes());
    body.extend([0, 1, 1]);
    let request = codec::decode(&body, 64).unwrap();
    let endpoint = &broker.serving().listeners[0];
    let mut metadata = Metadata {
        discovery: &snapshot,
        listener: endpoint,
        availability: None,
    };
    let capacity = codec::encode(request, Some(&metadata), None).unwrap();
    let available = [false, true];
    metadata.availability = Some(&available);
    assert_eq!(
        codec::encode(request, Some(&metadata), None).unwrap(),
        capacity
    );
    let mut wire = vec![0; capacity];
    codec::encode(request, Some(&metadata), Some(&mut wire)).unwrap();
    let name_at = wire
        .windows(14)
        .position(|w| w == b"isolated-codec")
        .unwrap();
    let first = name_at + 14 + 1 + 4;
    assert_eq!(&wire[first..first + 2], &5i16.to_be_bytes());
    assert_eq!(&wire[first + 6..first + 10], &(-1i32).to_be_bytes());
    assert_eq!(&wire[first + 22..first + 26], &0i32.to_be_bytes());
    assert_eq!(&wire[first + 26..first + 30], &1i32.to_be_bytes());
    assert_eq!(&wire[first + 34..first + 36], &0i16.to_be_bytes());
    assert_eq!(&wire[capacity - 8..capacity - 4], &0x0df8i32.to_be_bytes());
    assert_eq!(&wire[capacity - 4..], &0x1fa0i32.to_be_bytes());
    drop(snapshot);
    shutdown(broker);
}

#[path = "produce_tests.rs"]
pub(super) mod produce_tests;

#[path = "readback_tests.rs"]
pub(super) mod readback_tests;

#[path = "coordinator_tests.rs"]
pub(super) mod coordinator_tests;
