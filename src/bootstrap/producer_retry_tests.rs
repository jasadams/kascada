//! Actual catalog authority, canonical append and independent Kafka wire oracles.
use super::producer_id_tests::{allocate, request};
use super::*;
use std::io::{Read, Write};

fn batch(pid: i64, epoch: i16, sequence: i32) -> Vec<u8> {
    let mut b = include_bytes!("../../tests/fixtures/kas-56/java-none.batch").to_vec();
    b[43..51].copy_from_slice(&pid.to_be_bytes());
    b[51..53].copy_from_slice(&epoch.to_be_bytes());
    b[53..57].copy_from_slice(&sequence.to_be_bytes());
    crc(&mut b);
    b
}
fn crc(b: &mut [u8]) {
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
}
fn send(port: u16, partition: i32, b: &[u8]) -> (i32, i16, i64) {
    let mut s = discovery_connect(port);
    s.write_all(&produce_wire_request(601, -1, 5000, &[(partition, b)]))
        .unwrap();
    produce_results(&mut s, 601)[0]
}
fn issued(port: u16) -> i64 {
    let (code, pid, epoch) = allocate(port, &request(-1, -1, None, 60000));
    assert_eq!((code, epoch), (0, 0));
    pid
}
// Reconcile every actual native batch; offsets, bytes, CRC and identity are
// independently asserted, including the unmodified record bytes after retries.
pub(super) fn records(port: u16, partition: i32, expected: &[Vec<u8>]) {
    let (hw, bytes) = fetch_tests::producer_records(port, partition);
    let mut at = 0;
    let mut offset = 0i64;
    for original in expected {
        let size = i32::from_be_bytes(bytes[at + 8..at + 12].try_into().unwrap()) as usize + 12;
        let stored = &bytes[at..at + size];
        assert_eq!(i64::from_be_bytes(stored[..8].try_into().unwrap()), offset);
        assert_eq!(
            crc32c::crc32c(&stored[21..]),
            u32::from_be_bytes(stored[17..21].try_into().unwrap())
        );
        assert_eq!(&stored[43..], &original[43..]);
        assert_eq!(&stored[21..35], &original[21..35]);
        offset += i64::from(i32::from_be_bytes(stored[23..27].try_into().unwrap())) + 1;
        at += size;
    }
    assert_eq!(at, bytes.len(), "a retry appended another batch");
    assert_eq!(hw, offset);
}

#[test]
fn producer_retry_five_original_ranges_changed_content_conflicts_wrap_and_restart() {
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let pid = issued(port);
    let originals: Vec<_> = (0..5).map(|n| batch(pid, 0, n * 3)).collect();
    for (n, b) in originals.iter().enumerate() {
        for partition in 0..2 {
            assert_eq!(send(port, partition, b), (partition, 0, n as i64 * 3));
        }
    }
    for n in (0..5).rev() {
        for partition in 0..2 {
            assert_eq!(
                send(port, partition, &originals[n]),
                (partition, 0, n as i64 * 3)
            );
        }
    }
    let mut changed = originals[0].clone();
    let at = changed.windows(5).position(|s| s == b"first").unwrap();
    changed[at..at + 5].copy_from_slice(b"other");
    crc(&mut changed);
    assert_eq!(send(port, 0, &changed), (0, 0, 0));
    for partition in 0..2 {
        records(port, partition, &originals);
    }
    produce_shutdown(broker);

    let d = produce_definition(&f, false, 12);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    for (n, original) in originals.iter().enumerate() {
        assert_eq!(send(port, 0, original), (0, 0, n as i64 * 3));
    }
    let mut partition0 = originals.clone();
    let next = batch(pid, 0, 15);
    assert_eq!(send(port, 0, &next), (0, 0, 15));
    partition0.push(next.clone());
    for seq in [0, 1, 19] {
        assert_eq!(send(port, 0, &batch(pid, 0, seq)), (0, 45, -1));
    }
    assert_eq!(send(port, 0, &batch(pid, 1, 3)), (0, 45, -1));
    let higher = batch(pid, 1, 0);
    assert_eq!(send(port, 0, &higher), (0, 0, 18));
    partition0.push(higher);
    assert_eq!(send(port, 0, &batch(pid, 0, 18)), (0, 47, -1));
    assert_eq!(send(port, 0, &batch(pid + 1, 0, 0)), (0, 59, -1));
    // Epoch state is partition-owned, so the other owner still accepts epoch0.
    assert_eq!(send(port, 1, &next), (1, 0, 15));
    let mut partition1 = originals;
    partition1.push(next);
    let wrap_pid = issued(port);
    let wrap = batch(wrap_pid, 0, i32::MAX - 1);
    assert_eq!(send(port, 0, &wrap), (0, 0, 21));
    assert_eq!(send(port, 0, &wrap), (0, 0, 21));
    partition0.push(wrap);
    let after_wrap = batch(wrap_pid, 0, 1);
    assert_eq!(send(port, 0, &after_wrap), (0, 0, 24));
    partition0.push(after_wrap);
    records(port, 0, &partition0);
    records(port, 1, &partition1);
    produce_shutdown(broker);
}

#[test]
fn producer_retry_pending_lost_interest_and_higher_epoch_wait_for_actual_commit() {
    let _serial = PRODUCE_SYNC_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let f = Fixture::new();
    let control = ProduceSyncControl::install(&f);
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let pid = issued(port);
    let first = batch(pid, 0, 0);
    let higher = batch(pid, 1, 0);
    let stale = batch(pid, 0, 3);
    let mut original = discovery_connect(port);
    original
        .write_all(&produce_wire_request(610, -1, 5000, &[(0, &first)]))
        .unwrap();
    produce_wait_gate(&control);
    let mut retries = discovery_connect(port);
    let mut pipeline = produce_wire_request(611, -1, 5000, &[(0, &first)]);
    pipeline.extend(produce_wire_request(612, -1, 5000, &[(0, &higher)]));
    pipeline.extend(produce_wire_request(613, -1, 5000, &[(0, &stale)]));
    retries.write_all(&pipeline).unwrap();
    retries
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let result = retries.read(&mut [0]);
    assert!(
        matches!(result, Err(ref e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)),
        "early retry success {result:?}"
    );
    assert_eq!(fetch_tests::producer_records(port, 0), (0, vec![]));
    assert_eq!(send(port, 1, &first), (1, 0, 0));
    drop(original); // Actual TCP interest loss cannot undo the admitted original.
    control.release();
    retries
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(produce_results(&mut retries, 611), vec![(0, 0, 0)]);
    assert_eq!(produce_results(&mut retries, 612), vec![(0, 0, 3)]);
    assert_eq!(produce_results(&mut retries, 613), vec![(0, 47, -1)]);
    assert_eq!(send(port, 0, &first), (0, 47, -1));
    records(port, 0, &[first.clone(), higher]);
    records(port, 1, &[first]);
    drop(retries);
    control.retire();
    produce_shutdown(broker);
}

#[path = "producer_retry_relay.rs"]
mod relay;

#[test]
fn producer_retry_real_java_defaults_five_lost_replies_reconnect_and_epoch_fencing() {
    use std::io::BufRead;
    use std::process::{Command, Stdio};
    let classpath = pinned_java_classpath();
    let f = Fixture::new();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut d = produce_definition(&f, true, 10);
    let backend = d.listeners[0].bind.port();
    d.listeners[0].advertised_port = listener.local_addr().unwrap().port();
    let broker = ProduceBroker::serve(workers(), d);
    let relay = relay::Relay::start(listener, backend);
    // Kill/reap even if a wire assertion fails while Java waits for a command.
    struct Java(std::process::Child, Option<thread::JoinHandle<()>>);
    impl Drop for Java {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            if let Some(reader) = self.1.take() {
                let _ = reader.join();
            }
        }
    }
    let mut java = Java(
        Command::new("java")
            .args(["--class-path", &classpath])
            .arg(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tools/produce/RetryProducer.java"),
            )
            .arg(format!("127.0.0.1:{}", relay.port))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
        None,
    );
    let stdout = java.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(32);
    java.1 = Some(thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            if tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    }));
    let mut acknowledgements = Vec::new();
    loop {
        let line = rx
            .recv_timeout(Duration::from_secs(60))
            .expect("Java producer reached next bounded phase");
        if line == "READY" {
            break;
        }
        assert!(line.starts_with("ACK "), "{line}");
        acknowledgements.push(line);
    }
    assert_eq!(acknowledgements.len(), 12);
    let (pid, mut first, mut second) = {
        let state = relay.state.lock().unwrap();
        assert!(state.connections >= 2, "actual retry reconnect");
        assert!((5..=10).contains(&state.lost.len()));
        for key in &state.lost {
            assert!(
                state.seen.iter().any(|v| v.key == *key && v.attempts >= 2),
                "lost reply not actually retried: {key:?}"
            );
        }
        assert_eq!(state.seen.len(), 12);
        let pid = state.seen[0].key.pid;
        assert!(
            state
                .seen
                .iter()
                .all(|v| v.key.pid == pid && v.key.epoch == 0)
        );
        let mut p0: Vec<_> = state
            .seen
            .iter()
            .filter(|v| v.key.partition == 0)
            .cloned()
            .collect();
        let mut p1: Vec<_> = state
            .seen
            .iter()
            .filter(|v| v.key.partition == 1)
            .cloned()
            .collect();
        p0.sort_by_key(|v| v.base);
        p1.sort_by_key(|v| v.base);
        (
            pid,
            p0.into_iter().map(|v| v.batch).collect::<Vec<_>>(),
            p1.into_iter().map(|v| v.batch).collect::<Vec<_>>(),
        )
    };
    records(backend, 0, &first);
    records(backend, 1, &second);
    let higher = batch(pid, 1, 0);
    assert_eq!(send(backend, 0, &higher), (0, 0, 6));
    first.push(higher);
    java.0.stdin.take().unwrap().write_all(b"FENCE\n").unwrap();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(40)).unwrap(),
        "FENCED InvalidProducerEpochException"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = java.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "Java producer close exceeded bounded wait"
        );
        thread::sleep(Duration::from_millis(2));
    };
    let mut stderr = String::new();
    java.0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(status.success(), "{status}: {stderr}");
    java.1.take().unwrap().join().unwrap();
    records(backend, 0, &first);
    // Fencing one owner cannot fence the same producer on the other partition.
    let other = batch(pid, 0, 6);
    assert_eq!(send(backend, 1, &other), (1, 0, 6));
    second.push(other);
    records(backend, 1, &second);
    drop(relay);
    produce_shutdown(broker);
}
