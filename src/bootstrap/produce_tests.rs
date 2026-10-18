use super::*;
use std::{thread, time::Instant};
// Included in bootstrap::tests to reuse the existing isolated broker/transport fixture.
fn produce_wire_request(
    correlation: i32,
    acks: i16,
    timeout: i32,
    records: &[(i32, &[u8])],
) -> Vec<u8> {
    let mut body = discovery_header(0, 7, correlation);
    body.extend((-1i16).to_be_bytes());
    body.extend(acks.to_be_bytes());
    body.extend(timeout.to_be_bytes());
    body.extend(1i32.to_be_bytes());
    let topic = b"deployment-events";
    body.extend((topic.len() as i16).to_be_bytes());
    body.extend(topic);
    body.extend((records.len() as i32).to_be_bytes());
    for (partition, batch) in records {
        body.extend(partition.to_be_bytes());
        body.extend((batch.len() as i32).to_be_bytes());
        body.extend(*batch);
    }
    discovery_wire(&body)
}
fn produce_results(stream: &mut std::net::TcpStream, correlation: i32) -> Vec<(i32, i16, i64)> {
    let b = discovery_reply(stream);
    assert_eq!(i32::from_be_bytes(b[..4].try_into().unwrap()), correlation);
    assert_eq!(i32::from_be_bytes(b[4..8].try_into().unwrap()), 1);
    let length = i16::from_be_bytes(b[8..10].try_into().unwrap()) as usize;
    assert_eq!(&b[10..10 + length], b"deployment-events");
    let mut at = 10 + length;
    let count = i32::from_be_bytes(b[at..at + 4].try_into().unwrap()) as usize;
    at += 4;
    let mut out = Vec::new();
    for _ in 0..count {
        let index = i32::from_be_bytes(b[at..at + 4].try_into().unwrap());
        let code = i16::from_be_bytes(b[at + 4..at + 6].try_into().unwrap());
        let offset = i64::from_be_bytes(b[at + 6..at + 14].try_into().unwrap());
        assert_eq!(
            i64::from_be_bytes(b[at + 14..at + 22].try_into().unwrap()),
            -1
        );
        assert_eq!(
            i64::from_be_bytes(b[at + 22..at + 30].try_into().unwrap()),
            0
        );
        out.push((index, code, offset));
        at += 30;
    }
    assert_eq!(&b[at..], &0i32.to_be_bytes());
    out
}
pub(super) struct ProduceBroker(Option<Broker>, (u64, u64));
impl ProduceBroker {
    pub(super) fn serve(workers: ValidatedWorkers, definition: Definition) -> Self {
        use std::os::unix::fs::MetadataExt;
        let stat = std::fs::metadata(&definition.root).unwrap();
        let root = (stat.dev(), stat.ino());
        Self(
            Some(Broker::serve(workers, definition, WAIT).unwrap()),
            root,
        )
    }
}
impl std::ops::Deref for ProduceBroker {
    type Target = Broker;
    fn deref(&self) -> &Broker {
        self.0.as_ref().unwrap()
    }
}
impl Drop for ProduceBroker {
    fn drop(&mut self) {
        if self.0.is_some()
            && let Some(f) = PRODUCE_SYNC
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            && f.root == self.1
        {
            if let Some(gate) = &f.gate {
                gate.release();
            }
            if let Some(gate) = &f.namespace {
                gate.release();
            }
        }
        if let Some(mut broker) = self.0.take()
            && let Err(error) = broker.shutdown(WAIT)
        {
            eprintln!("produce test cleanup: {error}");
        }
    }
}
pub(super) fn produce_shutdown(mut broker: ProduceBroker) {
    shutdown(broker.0.take().unwrap());
}
fn produce_definition(f: &Fixture, format: bool, boot: u8) -> Definition {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut d = f.definition(format, boot);
    d.listeners = vec![Listener {
        name: "produce".into(),
        bind: format!("127.0.0.1:{port}").parse().unwrap(),
        advertised_host: "127.0.0.1".into(),
        advertised_port: port,
    }];
    d
}
#[test]
fn kafka_produce_real_wire_two_owner_none_lz4_offsets_refusals_and_restart() {
    use std::io::Write;
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    assert_eq!(broker.serving().owner_partitions, [2, 2]);
    let mut stream = discovery_connect(port);
    let batches: [&[u8]; 4] = [
        include_bytes!("../../tests/fixtures/kas-56/java-none.batch"),
        include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch"),
        include_bytes!("../../tools/codec-fixtures/vectors/librdkafka-none.batch"),
        include_bytes!("../../tools/codec-fixtures/vectors/librdkafka-lz4.batch"),
    ];
    let mut next = 0;
    for (i, batch) in batches.iter().enumerate() {
        let acks = if i % 2 == 0 { 1 } else { -1 };
        stream
            .write_all(&produce_wire_request(
                i as i32,
                acks,
                5000,
                &[(0, batch), (1, batch)],
            ))
            .unwrap();
        assert_eq!(
            produce_results(&mut stream, i as i32),
            vec![(0, 0, next), (1, 0, next)]
        );
        next += i64::from(i32::from_be_bytes(batch[23..27].try_into().unwrap())) + 1;
    }
    let mut corrupt = batches[0].to_vec();
    corrupt[17] ^= 1;
    let mut pid = batches[0].to_vec();
    pid[43..51].copy_from_slice(&42i64.to_be_bytes());
    pid[51..53].copy_from_slice(&0i16.to_be_bytes());
    pid[53..57].copy_from_slice(&0i32.to_be_bytes());
    let checksum = crc32c::crc32c(&pid[21..]);
    pid[17..21].copy_from_slice(&checksum.to_be_bytes());
    let mut control = batches[0].to_vec();
    control[22] |= 0x20;
    let oversize = vec![0u8; 1048577];
    for (i, (bad, expected)) in [
        (corrupt.as_slice(), 2),
        (pid.as_slice(), 59),
        (control.as_slice(), 43),
        (oversize.as_slice(), 10),
    ]
    .into_iter()
    .enumerate()
    {
        stream
            .write_all(&produce_wire_request(
                20 + i as i32,
                -1,
                5000,
                &[(0, bad), (1, batches[0])],
            ))
            .unwrap();
        let result = produce_results(&mut stream, 20 + i as i32);
        assert_eq!(result[0], (0, expected, -1));
        assert_eq!(result[1], (1, 0, next + (i as i64) * 3));
    }
    stream
        .write_all(&produce_wire_request(30, 1, 0, &[(0, batches[0])]))
        .unwrap();
    assert_eq!(produce_results(&mut stream, 30), vec![(0, 7, -1)]);
    stream
        .write_all(&produce_wire_request(31, 1, 5000, &[(0, batches[0])]))
        .unwrap();
    assert_eq!(produce_results(&mut stream, 31), vec![(0, 0, next)]);
    drop(stream);
    produce_shutdown(broker);
    let d = produce_definition(&f, false, 12);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut stream = discovery_connect(port);
    stream
        .write_all(&produce_wire_request(
            32,
            -1,
            5000,
            &[(0, batches[0]), (1, batches[0])],
        ))
        .unwrap();
    assert_eq!(
        produce_results(&mut stream, 32),
        vec![(0, 0, next + 3), (1, 0, next + 12)]
    );
    drop(stream);
    produce_shutdown(broker);
}
#[test]
fn kafka_produce_acks_zero_preserves_order_and_rejects_without_response() {
    use std::io::{Read, Write};
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let batch = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    let mut stream = discovery_connect(port);
    let mut pipe = produce_wire_request(40, 0, 5000, &[(0, batch)]);
    pipe.extend(discovery_wire(&discovery_header(18, 0, 41)));
    stream.write_all(&pipe).unwrap();
    let response = discovery_reply(&mut stream);
    assert_eq!(&response[..4], &41i32.to_be_bytes());
    stream
        .write_all(&produce_wire_request(42, 1, 5000, &[(0, batch)]))
        .unwrap();
    assert_eq!(produce_results(&mut stream, 42), vec![(0, 0, 3)]);
    let mut bad = batch.to_vec();
    bad[17] ^= 1;
    stream
        .write_all(&produce_wire_request(43, 0, 5000, &[(0, &bad)]))
        .unwrap();
    let mut byte = [0];
    let read = stream.read(&mut byte);
    assert!(matches!(read, Ok(0)) || read.is_err());
    drop(stream);
    produce_shutdown(broker);
}

// One finite external test-control cell, matched to an isolated physical root.
// It never carries partition data/state and is absent from production binaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::bootstrap) enum ProduceHoldStage {
    Enospc,
    Sync,
    Write,
    Validation,
    Namespace,
    CheckpointFault(u8),
    RollFault(u8),
}
struct ProduceSyncFixture {
    stage: ProduceHoldStage,
    root: (u64, u64),
    gate: Option<crate::io::append_parts::qualification::SyncGate>,
    namespace: Option<crate::io::publication::FixturePublicationGate>,
}
static PRODUCE_SYNC: std::sync::Mutex<Option<ProduceSyncFixture>> = std::sync::Mutex::new(None);
static PRODUCE_SYNC_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
pub(in crate::bootstrap) fn produce_sync_fixture(
    ctx: &ShardContext,
    prepared: &crate::storage::PreparedPartition,
) -> Result<
    Option<(
        ProduceHoldStage,
        crate::io::append_parts::qualification::SyncGate,
    )>,
    WorkerError,
> {
    let root = prepared.root_identity();
    let binding = prepared.owner().binding();
    let mut cell = PRODUCE_SYNC.lock().unwrap_or_else(|e| e.into_inner());
    let Some(f) = cell.as_mut() else {
        return Ok(None);
    };
    if f.root != (root.device(), root.inode())
        || binding.partition.topic() != TopicId::new(55).unwrap()
        || binding.partition.index() != 0
    {
        return Ok(None);
    }
    if matches!(
        f.stage,
        ProduceHoldStage::Namespace
            | ProduceHoldStage::CheckpointFault(_)
            | ProduceHoldStage::RollFault(_)
    ) {
        return Ok(None);
    }
    let gate = crate::io::append_parts::qualification::SyncGate::prepare(ctx).map_err(error)?;
    f.gate = Some(gate.try_clone().map_err(error)?);
    if f.stage == ProduceHoldStage::Write {
        gate.hold_before_write();
    }
    Ok(Some((f.stage, gate)))
}
pub(in crate::bootstrap) fn produce_namespace_fixture(
    prepared: &crate::storage::PreparedPartition,
) -> Option<crate::io::publication::FixturePublicationGate> {
    let root = prepared.root_identity();
    let binding = prepared.owner().binding();
    let mut cell = PRODUCE_SYNC.lock().unwrap_or_else(|e| e.into_inner());
    let f = cell.as_mut()?;
    if f.stage != ProduceHoldStage::Namespace
        || f.root != (root.device(), root.inode())
        || binding.partition.topic() != TopicId::new(55).unwrap()
        || binding.partition.index() != 0
    {
        return None;
    }
    let gate = crate::io::publication::FixturePublicationGate::new();
    f.namespace = Some(gate.clone());
    Some(gate)
}
pub(in crate::bootstrap) fn produce_publication_fixture(
    prepared: &crate::storage::PreparedPartition,
) -> Option<ProduceHoldStage> {
    let root = prepared.root_identity();
    let binding = prepared.owner().binding();
    let cell = PRODUCE_SYNC.lock().unwrap_or_else(|e| e.into_inner());
    let f = cell.as_ref()?;
    if f.root != (root.device(), root.inode())
        || binding.partition.topic() != TopicId::new(55).unwrap()
        || binding.partition.index() != 0
    {
        return None;
    }
    matches!(
        f.stage,
        ProduceHoldStage::CheckpointFault(_) | ProduceHoldStage::RollFault(_)
    )
    .then_some(f.stage)
}
pub(super) struct ProduceSyncControl;
impl ProduceSyncControl {
    fn install(f: &Fixture) -> Self {
        Self::install_stage(f, ProduceHoldStage::Sync)
    }
    pub(super) fn install_stage(f: &Fixture, stage: ProduceHoldStage) -> Self {
        use std::os::unix::fs::MetadataExt;
        let stat = std::fs::metadata(&f.0).unwrap();
        *PRODUCE_SYNC.lock().unwrap_or_else(|e| e.into_inner()) = Some(ProduceSyncFixture {
            stage,
            root: (stat.dev(), stat.ino()),
            gate: None,
            namespace: None,
        });
        Self
    }
    fn entered(&self) -> bool {
        let cell = PRODUCE_SYNC.lock().unwrap_or_else(|e| e.into_inner());
        let f = cell.as_ref().unwrap();
        if let Some(gate) = &f.namespace {
            gate.entered()
        } else {
            f.gate.as_ref().unwrap().is_entered()
        }
    }
    pub(super) fn release(&self) {
        let cell = PRODUCE_SYNC.lock().unwrap_or_else(|e| e.into_inner());
        let f = cell.as_ref().unwrap();
        if let Some(gate) = &f.namespace {
            gate.release();
        } else {
            f.gate.as_ref().unwrap().release();
        }
    }
    pub(super) fn failure_code(&self) -> Option<i32> {
        PRODUCE_SYNC
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|f| f.gate.as_ref())
            .and_then(|gate| gate.failure_code())
    }
    fn retire(&self) {
        PRODUCE_SYNC
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}
impl Drop for ProduceSyncControl {
    fn drop(&mut self) {
        if let Some(f) = PRODUCE_SYNC
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            if let Some(gate) = f.gate {
                gate.release();
            }
            if let Some(gate) = f.namespace {
                gate.release();
            }
        }
    }
}
fn produce_wait_gate(control: &ProduceSyncControl) {
    let deadline = Instant::now() + WAIT;
    while !control.entered() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(control.entered(), "actual segment sync hold entered");
}
#[test]
fn kafka_produce_real_sync_no_early_ack_all_modes_two_owner_progress_and_retirement() {
    use std::io::{Read, Write};
    let _serial = PRODUCE_SYNC_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    for (stage, acks) in [ProduceHoldStage::Sync, ProduceHoldStage::Write]
        .into_iter()
        .flat_map(|stage| [0i16, 1, -1].map(|acks| (stage, acks)))
    {
        let f = Fixture::new();
        let control = ProduceSyncControl::install_stage(&f, stage);
        let d = produce_definition(&f, true, 10);
        let port = d.listeners[0].advertised_port;
        let broker = ProduceBroker::serve(workers(), d);
        let batch = include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch");
        let mut stream = discovery_connect(port);
        let mut wire = produce_wire_request(50, acks, 5000, &[(0, batch)]);
        if acks == 0 {
            wire.extend(discovery_wire(&discovery_header(18, 0, 51)));
        }
        stream.write_all(&wire).unwrap();
        produce_wait_gate(&control);
        stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let mut one = [0];
        let outcome = stream.read(&mut one);
        assert!(
            matches!(outcome,Err(ref e) if matches!(e.kind(),std::io::ErrorKind::WouldBlock|std::io::ErrorKind::TimedOut)),
            "early wire success {outcome:?}"
        );
        assert!(
            broker
                .foundation()
                .counts()
                .budget(crate::resources::Count::Requests)
                .used()
                .items
                >= 1
        );
        let mut other = discovery_connect(port);
        other
            .write_all(&produce_wire_request(52, -1, 5000, &[(1, batch)]))
            .unwrap();
        assert_eq!(produce_results(&mut other, 52), vec![(1, 0, 0)]);
        control.release();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        if acks == 0 {
            assert_eq!(&discovery_reply(&mut stream)[..4], &51i32.to_be_bytes());
        } else {
            assert_eq!(produce_results(&mut stream, 50), vec![(0, 0, 0)]);
        }
        drop(stream);
        drop(other);
        control.retire();
        produce_shutdown(broker);
    }
}
#[test]
fn kafka_produce_real_timeout_then_lost_reply_preserves_admitted_append_and_credits() {
    use std::io::Write;
    let _serial = PRODUCE_SYNC_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let f = Fixture::new();
    let control = ProduceSyncControl::install(&f);
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let batch = include_bytes!("../../tools/codec-fixtures/vectors/librdkafka-lz4.batch");
    let mut stream = discovery_connect(port);
    stream
        .write_all(&produce_wire_request(
            60,
            -1,
            200,
            &[(0, batch), (1, batch)],
        ))
        .unwrap();
    produce_wait_gate(&control);
    assert_eq!(
        produce_results(&mut stream, 60),
        vec![(0, 7, -1), (1, 0, 0)]
    );
    assert!(
        broker
            .foundation()
            .counts()
            .budget(crate::resources::Count::Requests)
            .used()
            .items
            >= 1,
        "timeout reply cannot refund accepted request custody"
    );
    drop(stream);
    control.release();
    control.retire();
    let mut stream = discovery_connect(port);
    stream
        .write_all(&produce_wire_request(61, -1, 5000, &[(0, batch)]))
        .unwrap();
    assert_eq!(
        produce_results(&mut stream, 61),
        vec![(0, 0, 3)],
        "unknown first result was committed"
    );
    drop(stream);
    produce_shutdown(broker);
    let d = produce_definition(&f, false, 12);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut stream = discovery_connect(port);
    stream
        .write_all(&produce_wire_request(62, -1, 5000, &[(0, batch)]))
        .unwrap();
    assert_eq!(produce_results(&mut stream, 62), vec![(0, 0, 6)]);
    drop(stream);
    produce_shutdown(broker);
}

// Required explicit inputs are validated on the test thread before any broker
// or tracked shard/helper obligation exists. CI prepares these exact hashes.
pub(super) fn pinned_java_classpath() -> String {
    use sha2::{Digest, Sha256};
    let value = std::env::var("KASCADA_KAFKA_CLIENT_CLASSPATH").expect("set KASCADA_KAFKA_CLIENT_CLASSPATH from tools/produce/prepare_java.py --output DIRECTORY; real Java qualification is required");
    let mut paths = std::env::split_paths(&value);
    for line in include_str!("../../tools/produce/java-artifacts.sha256").lines() {
        let (digest, artifact) = line.split_once(' ').expect("pinned artifact manifest");
        let name = std::path::Path::new(artifact).file_name().unwrap();
        let path = paths
            .next()
            .expect("all three pinned Java dependencies required");
        assert_eq!(path.file_name().unwrap(), name);
        assert!(
            std::fs::metadata(&path)
                .expect("required pinned Java dependency unavailable")
                .len()
                <= 16 * 1024 * 1024
        );
        let bytes = std::fs::read(&path).expect("required pinned Java dependency unreadable");
        assert_eq!(
            Sha256::digest(&bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
            digest,
            "pinned Java dependency hash mismatch"
        );
    }
    assert!(
        paths.next().is_none(),
        "only the three pinned client dependencies permitted"
    );
    let java = std::process::Command::new("java")
        .arg("-version")
        .output()
        .expect("required Java runtime unavailable before broker startup");
    assert!(
        java.status.success(),
        "required Java runtime refused startup"
    );
    value
}
#[test]
fn kafka_produce_real_java_default_budget_diagnosis() {
    let classpath = pinned_java_classpath();
    let f = Fixture::new();
    let mut d = produce_definition(&f, true, 10);
    d.topics[1].name = "produce-events".into();
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut failures = Vec::new();
    for codec in ["none", "lz4"] {
        for acks in ["1", "all"] {
            let output = std::process::Command::new("java")
                .args(["-cp", classpath.as_str()])
                .arg(repo.join("tools/produce/Produce.java"))
                .args([format!("127.0.0.1:{port}"), codec.into(), acks.into()])
                .output()
                .unwrap();
            eprintln!(
                "real Java {codec}/{acks} exit={} stdout={} stderr={}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            if !output.status.success()
                || String::from_utf8_lossy(&output.stdout)
                    .lines()
                    .filter(|l| l.starts_with("ACK "))
                    .count()
                    != 6
            {
                failures.push((codec, acks, output.status));
            }
        }
    }
    produce_shutdown(broker);
    assert!(failures.is_empty(), "{failures:?}");
}

#[test]
fn kafka_produce_delayed_first_validation_preserves_same_partition_order_across_connections() {
    use std::io::{Read, Write};
    let _serial = PRODUCE_SYNC_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    for same_connection in [true, false] {
        let f = Fixture::new();
        let control = ProduceSyncControl::install_stage(&f, ProduceHoldStage::Validation);
        let d = produce_definition(&f, true, 10);
        let port = d.listeners[0].advertised_port;
        let broker = ProduceBroker::serve(workers(), d);
        let batch = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
        let mut first = discovery_connect(port);
        first
            .write_all(&produce_wire_request(90, 1, 5000, &[(0, batch)]))
            .unwrap();
        produce_wait_gate(&control);
        let mut second = if same_connection {
            first.try_clone().unwrap()
        } else {
            discovery_connect(port)
        };
        second
            .write_all(&produce_wire_request(91, -1, 5000, &[(0, batch)]))
            .unwrap();
        first
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let mut one = [0];
        assert!(
            matches!(first.read(&mut one), Err(ref e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut))
        );
        if !same_connection {
            second
                .set_read_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            assert!(
                matches!(second.read(&mut one), Err(ref e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut))
            );
        }
        assert!(
            broker
                .foundation()
                .counts()
                .budget(crate::resources::Count::Requests)
                .used()
                .items
                >= if same_connection { 1 } else { 2 }
        );
        let mut other_owner = discovery_connect(port);
        other_owner
            .write_all(&produce_wire_request(92, -1, 5000, &[(1, batch)]))
            .unwrap();
        assert_eq!(produce_results(&mut other_owner, 92), vec![(1, 0, 0)]);
        control.release();
        first
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        second
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        assert_eq!(produce_results(&mut first, 90), vec![(0, 0, 0)]);
        assert_eq!(produce_results(&mut second, 91), vec![(0, 0, 3)]);
        drop(first);
        drop(second);
        drop(other_owner);
        control.retire();
        produce_shutdown(broker);
    }
}

#[test]
fn kafka_produce_natural_roll_namespace_barrier_withholds_next_ack_until_real_directory_sync() {
    use std::io::{Read, Write};
    let _serial = PRODUCE_SYNC_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let f = Fixture::new();
    let large = include_bytes!("../../tests/fixtures/kas-56/java-large.batch");
    use sha2::{Digest, Sha256};
    assert_eq!(
        Sha256::digest(large)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
        "f039f3c25504bede47828d475c7a95433484b673a969d0061f1a2201a5d569e0"
    );
    let control = ProduceSyncControl::install_stage(&f, ProduceHoldStage::Namespace);
    let mut raw = BrokerConfig {
        shards: 2,
        ..BrokerConfig::default()
    };
    raw.topic.segment_bytes = 1048576;
    let config = raw.validate().unwrap();
    let mode = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    let options = WorkerOptions {
        driver: mode,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let mut d = produce_definition(&f, true, 10);
    for topic in &mut d.topics {
        topic.config.segment_bytes = 1048576;
    }
    if let OpenMode::Format { internal_topic, .. } = &mut d.open {
        internal_topic.config.segment_bytes = 1048576;
    }
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(options, d);
    let mut stream = discovery_connect(port);
    stream
        .write_all(&produce_wire_request(100, -1, 5000, &[(0, large)]))
        .unwrap();
    assert_eq!(produce_results(&mut stream, 100), vec![(0, 0, 0)]);
    produce_wait_gate(&control);
    let batch = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    stream
        .write_all(&produce_wire_request(101, -1, 5000, &[(0, batch)]))
        .unwrap();
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut one = [0];
    assert!(
        matches!(stream.read(&mut one), Err(ref e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)),
        "namespace barrier cannot be acknowledged early"
    );
    let mut other = discovery_connect(port);
    other
        .write_all(&produce_wire_request(102, 1, 5000, &[(1, batch)]))
        .unwrap();
    assert_eq!(produce_results(&mut other, 102), vec![(1, 0, 0)]);
    control.release();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(produce_results(&mut stream, 101), vec![(0, 0, 1)]);
    drop(stream);
    drop(other);
    control.retire();
    produce_shutdown(broker);
}

#[test]
fn kafka_produce_invalid_required_acks_refuse_all_partitions_and_preserve_same_connection_offsets()
{
    use std::io::Write;
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let batch = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    let mut stream = discovery_connect(port);
    for (correlation, acks) in [(110, 2), (111, -2)] {
        stream
            .write_all(&produce_wire_request(
                correlation,
                acks,
                5000,
                &[(0, batch), (1, batch)],
            ))
            .unwrap();
        assert_eq!(
            produce_results(&mut stream, correlation),
            vec![(0, 21, -1), (1, 21, -1)]
        );
        assert_eq!(
            broker
                .foundation()
                .counts()
                .budget(crate::resources::Count::ValidationJobs)
                .used()
                .items,
            0
        );
    }
    stream
        .write_all(&produce_wire_request(
            112,
            -1,
            5000,
            &[(0, batch), (1, batch)],
        ))
        .unwrap();
    assert_eq!(
        produce_results(&mut stream, 112),
        vec![(0, 0, 0), (1, 0, 0)]
    );
    stream
        .write_all(&produce_wire_request(
            113,
            1,
            5000,
            &[(0, batch), (1, batch)],
        ))
        .unwrap();
    assert_eq!(
        produce_results(&mut stream, 113),
        vec![(0, 0, 3), (1, 0, 3)]
    );
    drop(stream);
    produce_shutdown(broker);
}

#[test]
fn kafka_produce_unrelated_broker_cleanup_cannot_release_another_physical_roots_hold() {
    use std::io::{Read, Write};
    let _serial = PRODUCE_SYNC_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let target = Fixture::new();
    let control = ProduceSyncControl::install(&target);
    let definition = produce_definition(&target, true, 10);
    let port = definition.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), definition);
    let batch = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    let mut stream = discovery_connect(port);
    stream
        .write_all(&produce_wire_request(120, 1, 5000, &[(0, batch)]))
        .unwrap();
    produce_wait_gate(&control);
    let unrelated = Fixture::new();
    produce_shutdown(ProduceBroker::serve(
        workers(),
        produce_definition(&unrelated, true, 10),
    ));
    drop(ProduceBroker::serve(
        workers(),
        produce_definition(&unrelated, false, 12),
    ));
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut one = [0];
    assert!(
        matches!(stream.read(&mut one), Err(ref e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)),
        "unrelated normal/Drop cleanup released a foreign physical-root gate"
    );
    control.release();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(produce_results(&mut stream, 120), vec![(0, 0, 0)]);
    drop(stream);
    control.retire();
    produce_shutdown(broker);
}

#[path = "position_tests.rs"]
pub(in crate::bootstrap) mod position_tests;

#[path = "fetch_tests.rs"]
pub(in crate::bootstrap) mod fetch_tests;

#[path = "metadata_tests.rs"]
pub(in crate::bootstrap) mod metadata_tests;

#[path = "producer_id_tests.rs"]
mod producer_id_tests;

#[path = "producer_retry_tests.rs"]
pub(super) mod producer_retry_tests;
