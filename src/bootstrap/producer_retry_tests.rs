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
    java_defaults(JavaScenario::LostReplies);
}

#[test]
fn producer_retry_real_java_defaults_lost_replies_checkpoint_roll_sigkill_recovery() {
    java_defaults(JavaScenario::Recovery);
}

#[test]
fn producer_retry_real_java_defaults_pending_duplicate_waits_for_actual_sync() {
    java_defaults(JavaScenario::Pending);
}

#[test]
fn producer_retry_real_java_defaults_client_sequence_wrap_and_lost_replies() {
    java_defaults(JavaScenario::Wrap);
}

#[derive(PartialEq)]
enum JavaScenario {
    LostReplies,
    Recovery,
    Pending,
    Wrap,
}

fn java_defaults(scenario: JavaScenario) {
    let crash = scenario == JavaScenario::Recovery;
    let pending = scenario == JavaScenario::Pending;
    let wrap = scenario == JavaScenario::Wrap;
    let _serial = pending.then(|| {
        PRODUCE_SYNC_SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    });
    use std::io::BufRead;
    use std::process::{Command, Stdio};
    let classpath = pinned_java_classpath();
    let f = Fixture::new();
    let control = pending.then(|| ProduceSyncControl::install(&f));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let advertised = listener.local_addr().unwrap().port();
    let mut child = crash.then(|| QualificationBroker::start(&f, advertised));
    let mut d = produce_definition(&f, true, 10);
    let backend = child
        .as_ref()
        .map_or(d.listeners[0].bind.port(), |c| c.port);
    d.listeners[0].advertised_port = advertised;
    let mut broker = (!crash).then(|| ProduceBroker::serve(workers(), d));
    let relay = if crash {
        relay::Relay::start_with_pause(listener, backend, true)
    } else if pending {
        relay::Relay::start_with_fault(listener, backend, false, true)
    } else {
        relay::Relay::start(listener, backend)
    };
    if crash {
        use std::os::unix::fs::MetadataExt;
        if let Ok(metadata) = std::fs::metadata(&f.0) {
            relay.state.lock().unwrap().witness_root = Some((metadata.dev(), metadata.ino()));
        }
    }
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
            .arg(if wrap {
                "wrap"
            } else if pending {
                "pending"
            } else {
                "normal"
            })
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
    if let Some(control) = control.as_ref() {
        produce_wait_gate(control);
        let deadline = Instant::now() + WAIT;
        while !relay.state.lock().unwrap().pending_partition0_retry {
            assert!(
                Instant::now() < deadline,
                "actual Java reconnect pending retry"
            );
            thread::sleep(Duration::from_millis(2));
        }
        // The automatic retry carries the original native bytes and sequence;
        // neither its receipt nor partition0 visibility may precede actual sync.
        let deadline = Instant::now() + Duration::from_millis(100);
        while Instant::now() < deadline {
            if let Ok(line) = rx.recv_timeout(Duration::from_millis(5)) {
                assert!(line.starts_with("ACK 1 "), "early partition0 ACK: {line}");
                acknowledgements.push(line);
            }
        }
        assert_eq!(fetch_tests::producer_records(backend, 0), (0, vec![]));
        assert!(
            !relay
                .state
                .lock()
                .unwrap()
                .seen
                .iter()
                .any(|v| v.key.partition == 0)
        );
        control.release();
    }
    if let Some(child) = child.as_mut() {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let state = relay.state.lock().unwrap();
            if state.fault_ready {
                break;
            }
            drop(state);
            assert!(
                Instant::now() < deadline,
                "five real committed lost replies"
            );
            thread::sleep(Duration::from_millis(2));
        }
        let expected: Vec<_> = relay
            .state
            .lock()
            .unwrap()
            .seen
            .iter()
            .filter(|v| v.key.partition == 0)
            .map(|v| (v.key.pid, v.key.sequence, v.base))
            .collect();
        assert!(!expected.is_empty());
        let originals: Vec<_> = relay
            .state
            .lock()
            .unwrap()
            .seen
            .iter()
            .filter(|v| v.key.partition == 0)
            .map(|v| v.batch.clone())
            .collect();
        records(backend, 0, &originals);
        child.checkpoint_and_kill(&f, &expected);
        let mut recovered = lifecycle_definition(&f, false, 12);
        recovered.listeners[0].bind.set_port(backend);
        recovered.listeners[0].advertised_port = advertised;
        broker = Some(ProduceBroker::serve(lifecycle_workers(false), recovered));
        records(backend, 0, &originals);
        // An allocation actually committed by Java must stay burned on reboot.
        assert!(issued(backend) > expected[0].0);
        relay.state.lock().unwrap().release = true;
    }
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
        if pending {
            assert_eq!(
                state.lost.len(),
                1,
                "one admitted original; four lost before admission"
            );
            assert!(state.pending_partition0_retry);
        } else {
            assert!((5..=10).contains(&state.lost.len()));
        }
        for key in &state.lost {
            assert!(
                state.seen.iter().any(|v| v.key == *key && v.attempts >= 2),
                "lost reply not actually retried: {key:?}"
            );
        }
        assert_eq!(state.seen.len(), 12);
        if wrap {
            for partition in 0..2 {
                let mut rows: Vec<_> = state
                    .seen
                    .iter()
                    .filter(|v| v.key.partition == partition)
                    .collect();
                rows.sort_by_key(|v| v.base);
                assert_eq!(
                    rows.iter().map(|v| v.key.sequence).collect::<Vec<_>>(),
                    vec![i32::MAX - 1, i32::MAX, 0, 1, 2, 3],
                    "actual Java sequence wrap"
                );
            }
        }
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
    let other = batch(pid, 0, if wrap { 4 } else { 6 });
    assert_eq!(send(backend, 1, &other), (1, 0, 6));
    second.push(other);
    records(backend, 1, &second);
    drop(relay);
    if let Some(control) = control {
        control.retire();
    }
    produce_shutdown(broker.unwrap());
}

// Exact child processes and reader tasks are reaped even when an assertion fails.
struct QualificationBroker {
    child: std::process::Child,
    reader: Option<thread::JoinHandle<()>>,
    lines: std::sync::mpsc::Receiver<String>,
    port: u16,
}
impl QualificationBroker {
    fn start(f: &Fixture, advertised: u16) -> Self {
        use std::{
            io::BufRead,
            process::{Command, Stdio},
        };
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "bootstrap::tests::produce_tests::producer_retry_tests::producer_lifecycle_child_entrypoint", "--ignored", "--nocapture"])
            .env("KASCADA_PRODUCER_LIFECYCLE_ROOT", &f.0)
            .env("KASCADA_PRODUCER_QUALIFICATION_ADVERTISED", advertised.to_string())
            .env("KASCADA_PRODUCER_QUALIFICATION_WITNESS", "1")
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
            .spawn().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = std::sync::mpsc::sync_channel(2);
        let reader = thread::spawn(move || {
            for line in std::io::BufReader::new(stdout).lines() {
                let line = line.unwrap();
                if line.starts_with("LIFECYCLE_") && tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut result = Self {
            child,
            reader: Some(reader),
            lines,
            port: 0,
        };
        result.port = result
            .lines
            .recv_timeout(WAIT)
            .unwrap()
            .strip_prefix("LIFECYCLE_READY ")
            .unwrap()
            .parse()
            .unwrap();
        result
    }
    fn checkpoint_and_kill(&mut self, f: &Fixture, expected: &[(i64, i32, i64)]) {
        let directory =
            f.0.join("topic-00000000000000000000000000000037-partition-0000000000");
        let started = Instant::now();
        let deadline = started + WAIT;
        let mut attempts = 0u64;
        // Same WAIT and active>1 oracle; retain the last actual failure evidence.
        loop {
            attempts += 1;
            let output = std::process::Command::new("python3").args(["-c",
                "import sys,json,hashlib;sys.path.insert(0,'tools');import publication_oracle as o;r=open(sys.argv[1],'rb').read();v=o.state_snapshot(r);print(json.dumps(dict(view=v,sha256=hashlib.sha256(r).hexdigest()),sort_keys=True),flush=True);assert v['state']['active']>1"])
                .arg(directory.join("partition.state")).output().unwrap();
            if output.status.success() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "actual age roll: elapsed={:?} attempts={attempts} segment_ms=1000 path={:?} child_pid={} child_status={:?} oracle_status={} stdout={} stderr={}",
                started.elapsed(),
                directory.join("partition.state"),
                self.child.id(),
                self.child.try_wait(),
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            thread::sleep(Duration::from_millis(10));
        }
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"checkpoint\n")
            .unwrap();
        assert_eq!(
            self.lines.recv_timeout(WAIT).unwrap(),
            "LIFECYCLE_CHECKPOINT"
        );
        // Independent Python format decoders read the state-referenced immutable
        // checkpoint, exact retained receipts and broker activity revision.
        let rows = expected
            .iter()
            .map(|(pid, seq, base)| format!("[{pid},{seq},{base}]"))
            .collect::<Vec<_>>()
            .join(",");
        let output = std::process::Command::new("python3").args(["-c",
            "import sys,json,pathlib;sys.path.insert(0,'tools');import storage_oracle as o,publication_oracle as p;r=pathlib.Path(sys.argv[1]);s=p.state_snapshot((r/'partition.state').read_bytes())['state'];assert s['active']>1 and s['checkpoint_generation']>2;c=o.snapshot((r/('checkpoint-%016x'%s['checkpoint_generation'])).read_bytes())['checkpoint'];e=json.loads(sys.argv[2]);assert c['c']==len(e);assert len(c['producers'])==1;x=c['producers'][0];assert x['pid']==e[0][0] and x['epoch']==0 and x['activity']==len(e) and x['time']>0;assert [(v['first_sequence'],v['last_sequence'],v['base_offset'],v['last_offset']) for v in x['retries']]==[(v[1],v[1],v[2],v[2]) for v in e];print('Java exact retry/activity checkpoint oracle passed')"])
            .arg(directory).arg(format!("[{rows}]")).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        self.child.kill().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(self.child.wait().unwrap().signal(), Some(9));
        self.reader.take().unwrap().join().unwrap();
    }
}
impl Drop for QualificationBroker {
    fn drop(&mut self) {
        // Failure-only host handshake on the existing bounded stdout receiver.
        // Missing acknowledgement/capture is unknown; original failure survives.
        if thread::panicking() && self.reader.is_some() && matches!(self.child.try_wait(), Ok(None))
        {
            let requested = self
                .child
                .stdin
                .as_mut()
                .is_some_and(|input| input.write_all(b"witness\n").is_ok());
            if requested {
                let deadline = Instant::now() + Duration::from_secs(2);
                for _ in 0..2 {
                    let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    match self.lines.recv_timeout(remaining) {
                        Ok(line) if line == "LIFECYCLE_WITNESS_DONE" => break,
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

static HISTORY_COMMAND: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

pub(crate) fn history_maintenance(
    ctx: &ShardContext,
    handle: &crate::storage::append::AppendHandle,
    binding: &crate::routing::Binding,
) -> Result<(), WorkerError> {
    if std::env::var_os("KASCADA_SEGMENT_HISTORY_ROOT").is_none()
        || binding.partition.topic() != TopicId::new(55).unwrap()
        || binding.partition.index() != 0
    {
        return Ok(());
    }
    let handle = handle.try_clone().map_err(error)?;
    let task_ctx = ctx.clone();
    ctx.spawn(async move {
        while !task_ctx.is_closing() {
            let command = HISTORY_COMMAND.swap(0, Ordering::AcqRel);
            if command != 0 {
                let mut completed = false;
                for _ in 0..64 {
                    let result = match command {
                        1 => handle
                            .checkpoint([74; 16])
                            .map_err(error)?
                            .await
                            .map(|_| ()),
                        2 => handle.roll([75; 16]).map_err(error)?.await.map(|_| ()),
                        3 => handle
                            .checkpoint([76; 16])
                            .map_err(error)?
                            .await
                            .map(|_| ()),
                        4 => handle.roll([77; 16]).map_err(error)?.await.map(|_| ()),
                        _ => return Err(error("unknown history command")),
                    };
                    match result {
                        Ok(()) => {
                            completed = true;
                            break;
                        }
                        Err(crate::storage::append::AppendError::Pressure) => {
                            compio::time::sleep(Duration::from_millis(10)).await
                        }
                        Err(e) => return Err(error(e)),
                    }
                }
                if !completed {
                    return Err(error("history maintenance pressure did not retire"));
                }
                println!(
                    "HISTORY_DONE {command} {}",
                    handle.frontiers().group_sequence
                );
                std::io::stdout().flush().map_err(error)?;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    })
    .map_err(error)
}

#[test]
#[ignore]
fn segment_history_child_entrypoint() {
    let root = std::env::var_os("KASCADA_SEGMENT_HISTORY_ROOT").expect("parent root");
    let f = std::mem::ManuallyDrop::new(Fixture(root.into()));
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let _broker = ProduceBroker::serve(workers(), d);
    println!("HISTORY_READY {port}");
    std::io::stdout().flush().unwrap();
    use std::io::BufRead;
    for line in std::io::stdin().lock().lines() {
        let command: u8 = line.unwrap().parse().unwrap();
        assert!((1..=4).contains(&command));
        HISTORY_COMMAND.store(command, Ordering::Release);
    }
    panic!("parent must SIGKILL the exact broker process");
}

fn history_batch(pid: i64, sequence: i32, timestamp: i64) -> Vec<u8> {
    let mut b = batch(pid, 0, sequence);
    // Record timestamp deltas are unchanged: [0,-5,10]. Move only the native
    // base/max timestamps and repair its independently checked CRC.
    b[27..35].copy_from_slice(&timestamp.to_be_bytes());
    b[35..43].copy_from_slice(&(timestamp + 10).to_be_bytes());
    crc(&mut b);
    b
}

#[test]
fn segment_history_245_separate_commits_old_five_receipts_timestamps_checkpoint_roll_sigkill() {
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
        sync::mpsc,
        thread,
    };
    struct Child(std::process::Child, Option<thread::JoinHandle<()>>);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            if let Some(reader) = self.1.take() {
                let _ = reader.join();
            }
        }
    }
    let f = Fixture::new();
    let mut child = Child(Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "bootstrap::tests::produce_tests::producer_retry_tests::segment_history_child_entrypoint", "--ignored", "--nocapture"])
        .env("KASCADA_SEGMENT_HISTORY_ROOT", &f.0)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).spawn().unwrap(), None);
    let output = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::sync_channel(8);
    child.1 = Some(thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            let line = line.unwrap();
            if line.starts_with("HISTORY_") {
                tx.send(line).unwrap();
            }
        }
    }));
    let ready = rx.recv_timeout(WAIT).unwrap();
    let port = ready
        .strip_prefix("HISTORY_READY ")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let pid = issued(port);
    let noise = issued(port);
    let originals: Vec<_> = (0..5).map(|n| history_batch(pid, n * 3, 2000)).collect();
    let mut committed = Vec::new();
    for (n, b) in originals.iter().enumerate() {
        assert_eq!(send(port, 0, b), (0, 0, n as i64 * 3));
        committed.push(b.clone());
    }
    // Every send awaits its own actual response before the next request. This
    // crosses128 distinct commit groups, not128 records in fewer groups.
    for n in 0..160 {
        let b = history_batch(noise, n * 3, 1000);
        assert_eq!(send(port, 0, &b), (0, 0, i64::from((n + 5) * 3)));
        committed.push(b);
    }
    for (n, b) in originals.iter().enumerate().rev() {
        assert_eq!(send(port, 0, b), (0, 0, n as i64 * 3));
    }
    let mut positions = discovery_connect(port);
    assert_eq!(
        super::position_tests::query(&mut positions, 2, 0, -1, 2001),
        (0, 2010, 2, 0)
    );
    let maintenance = |child: &mut Child, command: u8, expected_sequence: u64| {
        writeln!(child.0.stdin.as_mut().unwrap(), "{command}").unwrap();
        assert_eq!(
            rx.recv_timeout(WAIT).unwrap(),
            format!("HISTORY_DONE {command} {expected_sequence}")
        );
    };
    maintenance(&mut child, 1, 166); // checkpoint before rolling
    maintenance(&mut child, 2, 166);
    // New segment has higher timestamps followed by regressing timestamps.
    for n in 160..240 {
        let b = history_batch(noise, n * 3, if n == 160 { 3000 } else { 1000 });
        assert_eq!(send(port, 0, &b), (0, 0, i64::from((n + 5) * 3)));
        committed.push(b);
    }
    assert_eq!(
        super::position_tests::query(&mut positions, 2, 0, -1, 2500),
        (0, 3000, 495, 0)
    );
    assert_eq!(
        super::position_tests::query(&mut positions, 2, 0, -1, 3500),
        (0, -1, -1, -1)
    );
    maintenance(&mut child, 3, 246); // checkpoint after rolling
    maintenance(&mut child, 4, 246); // header-only active successor
    for (n, b) in originals.iter().enumerate() {
        assert_eq!(send(port, 0, b), (0, 0, n as i64 * 3));
    }
    records(port, 0, &committed);
    // Independent on-disk snapshot/reference and retained native count oracle.
    let directory =
        f.0.join("topic-00000000000000000000000000000037-partition-0000000000");
    let oracle = Command::new("python3").args(["-c", r#"
import sys,pathlib
sys.path.insert(0,'tools');import storage_oracle as o;import publication_oracle as p
root=pathlib.Path(sys.argv[1]);s=p.state_snapshot((root/'partition.state').read_bytes())['state']
c=o.snapshot((root/('checkpoint-%016x'%s['checkpoint_generation'])).read_bytes())['checkpoint']
assert c['c']==735 and c['sequence']==246 and len(c['producers'])==2, c
producer=next(x for x in c['producers'] if x['pid']==int(sys.argv[2]))
assert producer['epoch']==0 and producer['activity']==5 and len(producer['retries'])==5, producer
assert len(s['inventory'])==3 and s['inventory'][-1]['base']==735, s
assert (root/('segment-%016x.log'%s['active'])).stat().st_size==160
print('245 separate committed groups, exact five old receipts, two checkpoints, three segments, header-only successor')
"#]).arg(&directory).arg(pid.to_string()).output().unwrap();
    assert!(
        oracle.status.success(),
        "{}",
        String::from_utf8_lossy(&oracle.stderr)
    );
    child.0.kill().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
    child.1.take().unwrap().join().unwrap();
    drop(positions);
    let d = produce_definition(&f, false, 12);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    for (n, b) in originals.iter().enumerate().rev() {
        assert_eq!(send(port, 0, b), (0, 0, n as i64 * 3));
    }
    let mut positions = discovery_connect(port);
    assert_eq!(
        super::position_tests::query(&mut positions, 2, 0, -1, 2001),
        (0, 2010, 2, 0)
    );
    assert_eq!(
        super::position_tests::query(&mut positions, 2, 0, -1, 2500),
        (0, 3000, 495, 0)
    );
    assert_eq!(
        super::position_tests::query(&mut positions, 2, 0, -1, -2),
        (0, -1, 0, 0)
    );
    assert_eq!(
        super::position_tests::query(&mut positions, 2, 0, -1, -1),
        (0, -1, 735, 1)
    );
    records(port, 0, &committed);
    let next = history_batch(noise, 720, 4000);
    assert_eq!(send(port, 0, &next), (0, 0, 735));
    committed.push(next);
    records(port, 0, &committed);
    produce_shutdown(broker);
}

static LIFECYCLE_CHECKPOINT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(crate) fn lifecycle_maintenance(
    ctx: &ShardContext,
    handle: &crate::storage::append::AppendHandle,
    binding: &crate::routing::Binding,
) -> Result<(), WorkerError> {
    if std::env::var_os("KASCADA_PRODUCER_LIFECYCLE_ROOT").is_none()
        || binding.partition.topic() != TopicId::new(55).unwrap()
        || binding.partition.index() != 0
    {
        return Ok(());
    }
    let handle = handle.try_clone().map_err(error)?;
    let task_ctx = ctx.clone();
    ctx.spawn(async move {
        while !task_ctx.is_closing() {
            if LIFECYCLE_CHECKPOINT.swap(false, Ordering::AcqRel) {
                for _ in 0..32 {
                    match handle.checkpoint([61; 16]).map_err(error)?.await {
                        Ok(_) => {
                            println!("LIFECYCLE_CHECKPOINT");
                            std::io::stdout().flush().map_err(error)?;
                            return Ok(());
                        }
                        Err(crate::storage::append::AppendError::Pressure) => {
                            compio::time::sleep(Duration::from_millis(10)).await
                        }
                        Err(e) => return Err(error(e)),
                    }
                }
                return Err(error("lifecycle checkpoint pressure did not retire"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    })
    .map_err(error)
}

fn lifecycle_workers(expire: bool) -> crate::worker_config::ValidatedWorkers {
    let mut raw = BrokerConfig {
        shards: 2,
        ..BrokerConfig::default()
    };
    raw.topic.segment_ms = 1000;
    if expire {
        raw.topic.producer_expiration_ms = 100;
    }
    let config = raw.validate().unwrap();
    WorkerOptions {
        driver: if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        },
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap()
}
fn lifecycle_definition(f: &Fixture, format: bool, boot: u8) -> Definition {
    let mut d = produce_definition(f, format, boot);
    for topic in &mut d.topics {
        topic.config.segment_ms = 1000;
    }
    if let OpenMode::Format { internal_topic, .. } = &mut d.open {
        internal_topic.config.segment_ms = 1000;
    }
    d
}

// Invoked only by the exact subprocess command in the parent below.
#[test]
#[ignore]
fn producer_lifecycle_child_entrypoint() {
    let root = std::env::var_os("KASCADA_PRODUCER_LIFECYCLE_ROOT").expect("parent root");
    let f = std::mem::ManuallyDrop::new(Fixture(root.into()));
    let mut d = lifecycle_definition(&f, true, 10);
    let port = d.listeners[0].bind.port();
    if let Ok(advertised) = std::env::var("KASCADA_PRODUCER_QUALIFICATION_ADVERTISED") {
        d.listeners[0].advertised_port = advertised.parse().unwrap();
    }
    let witness_selected = std::env::var_os("KASCADA_PRODUCER_QUALIFICATION_WITNESS").is_some();
    let witness = if witness_selected {
        ProduceSyncControl::install_lifecycle_witness(&f)
    } else {
        None
    };
    let _broker = ProduceBroker::serve(
        lifecycle_workers(std::env::var_os("KASCADA_PRODUCER_LIFECYCLE_EXPIRE").is_some()),
        d,
    );
    println!("LIFECYCLE_READY {port}");
    std::io::stdout().flush().unwrap();
    // Only this explicitly selected child accepts the diagnostic command. Host
    // emission never runs on a shard and uses the existing pipes/tasks only.
    if witness_selected {
        use std::io::BufRead as _;
        let mut checkpoint = false;
        let mut dumped = false;
        for _ in 0..3 {
            let mut input = String::new();
            if !matches!(std::io::stdin().lock().take(32).read_line(&mut input), Ok(n) if n > 0) {
                break;
            }
            match input.as_str() {
                "checkpoint\n" if !checkpoint => {
                    checkpoint = true;
                    LIFECYCLE_CHECKPOINT.store(true, Ordering::Release);
                }
                "witness\n" if !dumped => {
                    dumped = true;
                    if let Some(witness) = witness.as_ref() {
                        witness.dump_failures();
                    }
                    let _ = std::io::stdout().write_all(LIFECYCLE_WITNESS_ACK);
                    let _ = std::io::stdout().flush();
                }
                _ => break,
            }
        }
        panic!("parent must SIGKILL the broker");
    }
    // Parent owns the process lifetime and kills/reaps this exact child.
    let mut input = String::new();
    std::io::stdin().read_line(&mut input).unwrap();
    assert_eq!(input, "checkpoint\n");
    LIFECYCLE_CHECKPOINT.store(true, Ordering::Release);
    input.clear();
    std::io::stdin().read_line(&mut input).unwrap();
    panic!("parent must SIGKILL the broker");
}

#[test]
fn producer_lifecycle_process_kill_checkpoint_roll_retry_and_committed_expiry() {
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
        sync::mpsc,
        thread,
        time::Instant,
    };
    struct Child(std::process::Child, Option<thread::JoinHandle<()>>);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            if let Some(reader) = self.1.take() {
                let _ = reader.join();
            }
        }
    }
    for expire in [false, true] {
        let f = Fixture::new();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command.args([
            "--exact",
            "bootstrap::tests::produce_tests::producer_retry_tests::producer_lifecycle_child_entrypoint",
            "--ignored", "--nocapture",
        ]).env("KASCADA_PRODUCER_LIFECYCLE_ROOT", &f.0)
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit());
        if expire {
            command.env("KASCADA_PRODUCER_LIFECYCLE_EXPIRE", "1");
        }
        let mut child = Child(command.spawn().unwrap(), None);
        let output = child.0.stdout.take().unwrap();
        let (tx, rx) = mpsc::sync_channel(2);
        let reader = thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let line = line.unwrap();
                if line.starts_with("LIFECYCLE_") {
                    tx.send(line).unwrap();
                }
            }
        });
        child.1 = Some(reader);
        let ready = rx.recv_timeout(WAIT).unwrap();
        let port = ready
            .strip_prefix("LIFECYCLE_READY ")
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let pid = issued(port);
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let count = if expire { 1 } else { 5 };
        let mut originals = Vec::new();
        for n in 0..count {
            let b = batch(pid, 2, n * 3);
            if n + 1 < count {
                assert_eq!(send(port, 0, &b), (0, 0, i64::from(n * 3)));
            }
            originals.push(b);
        }
        // The final reply is deliberately not read on this connection. Fetch
        // independently witnesses commit before killing the receiving process.
        let mut lost = discovery_connect(port);
        lost.write_all(&produce_wire_request(
            609,
            -1,
            5000,
            &[(0, originals.last().unwrap())],
        ))
        .unwrap();
        let committed_deadline = Instant::now() + WAIT;
        while fetch_tests::producer_records(port, 0).0 != i64::from(count * 3) {
            assert!(
                Instant::now() < committed_deadline,
                "lost-reply batch did not commit"
            );
            thread::sleep(Duration::from_millis(1));
        }
        records(port, 0, &originals);
        let directory =
            f.0.join("topic-00000000000000000000000000000037-partition-0000000000");
        let deadline = Instant::now() + WAIT;
        // Natural roll first, then an actual actor checkpoint of the recovered
        // source boundary (natural rolling intentionally keeps the prior snapshot).
        loop {
            let output = Command::new("python3").args(["-c",
                "import sys;sys.path.insert(0,'tools');import publication_oracle as o;s=o.state_snapshot(open(sys.argv[1],'rb').read())['state'];assert s['active']>1"])
                .arg(directory.join("partition.state")).output().unwrap();
            if output.status.success() {
                break;
            }
            assert!(Instant::now() < deadline, "natural roll never completed");
            thread::sleep(Duration::from_millis(10));
        }
        child
            .0
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"checkpoint\n")
            .unwrap();
        assert_eq!(rx.recv_timeout(WAIT).unwrap(), "LIFECYCLE_CHECKPOINT");
        let checkpoint = loop {
            let file = std::fs::read_dir(&directory)
                .unwrap()
                .filter_map(Result::ok)
                .find(|e| {
                    e.file_name().to_string_lossy().starts_with("checkpoint-")
                        && e.file_name() != "checkpoint-0000000000000002"
                });
            if let Some(file) = file {
                break file.path();
            }
            assert!(
                Instant::now() < deadline,
                "natural roll never published checkpoint"
            );
            thread::sleep(Duration::from_millis(10));
        };
        // Independent format oracle checks complete retry and activity state in
        // the real immutable checkpoint; an empty expiry snapshot cannot be
        // substituted for the retained-state case.
        let oracle = Command::new("python3").args(["-c",
            "import sys;sys.path.insert(0,'tools');import storage_oracle as o;c=o.snapshot(open(sys.argv[1],'rb').read())['checkpoint'];p=c['producers'];expired=sys.argv[2]=='true';assert len(p)==(0 if expired else 1);assert c['c']==(3 if expired else 15);assert expired or (p[0]['pid']==int(sys.argv[3]) and p[0]['epoch']==2 and p[0]['activity']==5 and len(p[0]['retries'])==5 and int(sys.argv[4])<=p[0]['time']<=int(sys.argv[5]));print('checkpoint lifecycle oracle passed')"])
            .arg(&checkpoint).arg(expire.to_string()).arg(pid.to_string()).arg(before.to_string())
            .arg(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis().to_string())
            .output().unwrap();
        assert!(
            oracle.status.success(),
            "{}",
            String::from_utf8_lossy(&oracle.stderr)
        );
        // Wait for final state reference/roll publication before the crash. The
        // checkpoint filename alone does not authorize recovery.
        let state = directory.join("partition.state");
        loop {
            let output = Command::new("python3").args(["-c",
                "import sys;sys.path.insert(0,'tools');import publication_oracle as o;s=o.state_snapshot(open(sys.argv[1],'rb').read())['state'];assert s['checkpoint_generation']>2 and s['active']>1"])
                .arg(&state).output().unwrap();
            if output.status.success() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "roll state never referenced checkpoint: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            thread::sleep(Duration::from_millis(10));
        }
        child.0.kill().unwrap();
        let status = child.0.wait().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9));
        child.1.take().unwrap().join().unwrap();
        drop(lost);
        let d = lifecycle_definition(&f, false, 12);
        let port = d.listeners[0].advertised_port;
        let broker = ProduceBroker::serve(lifecycle_workers(expire), d);
        if expire {
            // Issued but intentionally absent partition state initializes again;
            // expiry does not revoke catalog authority or retain dedupe forever.
            assert_eq!(send(port, 0, &originals[0]), (0, 0, 3));
            originals.push(originals[0].clone());
        } else {
            for (n, b) in originals.iter().enumerate().rev() {
                assert_eq!(send(port, 0, b), (0, 0, n as i64 * 3));
            }
            assert_eq!(send(port, 0, &batch(pid, 1, 15)), (0, 47, -1));
        }
        assert_eq!(send(port, 0, &batch(pid + 1000, 0, 0)), (0, 59, -1));
        records(port, 0, &originals);
        produce_shutdown(broker);
    }
}
