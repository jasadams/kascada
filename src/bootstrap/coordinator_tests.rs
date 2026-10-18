//! Independent literal Kafka framing over actual two-owner production bootstrap.
use super::produce_tests::{ProduceBroker, produce_shutdown};
use super::*;
use std::io::Write;
fn varint(output: &mut Vec<u8>, mut n: usize) {
    loop {
        let byte = (n & 127) as u8;
        n >>= 7;
        output.push(byte | if n != 0 { 128 } else { 0 });
        if n == 0 {
            break;
        }
    }
}
fn text(output: &mut Vec<u8>, value: &str) {
    varint(output, value.len() + 1);
    output.extend(value.as_bytes());
}
fn header(key: i16, version: i16) -> Vec<u8> {
    let mut out = discovery_header(key, version, 640);
    if (key, version) != (10, 2) {
        out.push(0);
    }
    out
}
fn commit(
    group: &str,
    generation: i32,
    member: &str,
    instance: Option<&str>,
    parts: &[(i32, i64, i32, Option<&str>)],
) -> Vec<u8> {
    let mut out = header(8, 8);
    text(&mut out, group);
    out.extend(generation.to_be_bytes());
    text(&mut out, member);
    if let Some(instance) = instance {
        text(&mut out, instance);
    } else {
        out.push(0);
    }
    out.push(2);
    text(&mut out, "deployment-events");
    varint(&mut out, parts.len() + 1);
    for &(index, offset, epoch, metadata) in parts {
        out.extend(index.to_be_bytes());
        out.extend(offset.to_be_bytes());
        out.extend(epoch.to_be_bytes());
        if let Some(metadata) = metadata {
            text(&mut out, metadata);
        } else {
            out.push(0);
        }
        out.push(0);
    }
    out.extend([0, 0]);
    discovery_wire(&out)
}
fn fetch(group: &str, selection: Option<&[i32]>, stable: bool) -> Vec<u8> {
    let mut out = header(9, 7);
    text(&mut out, group);
    match selection {
        None => out.push(0),
        Some([]) => out.push(1),
        Some(parts) => {
            out.push(2);
            text(&mut out, "deployment-events");
            varint(&mut out, parts.len() + 1);
            for index in parts {
                out.extend(index.to_be_bytes());
            }
            out.push(0);
        }
    }
    out.extend([u8::from(stable), 0]);
    discovery_wire(&out)
}
struct Reader<'a>(&'a [u8], usize);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let start = self.1;
        self.1 += n;
        &self.0[start..self.1]
    }
    fn byte(&mut self) -> u8 {
        self.take(1)[0]
    }
    fn i16(&mut self) -> i16 {
        i16::from_be_bytes(self.take(2).try_into().unwrap())
    }
    fn i32(&mut self) -> i32 {
        i32::from_be_bytes(self.take(4).try_into().unwrap())
    }
    fn i64(&mut self) -> i64 {
        i64::from_be_bytes(self.take(8).try_into().unwrap())
    }
    fn vi(&mut self) -> usize {
        let mut n = 0;
        for shift in (0..35).step_by(7) {
            let b = self.byte();
            n |= usize::from(b & 127) << shift;
            if b < 128 {
                return n;
            }
        }
        panic!("varint");
    }
    fn text(&mut self) -> Option<&'a str> {
        let n = self.vi();
        if n == 0 {
            None
        } else {
            Some(std::str::from_utf8(self.take(n - 1)).unwrap())
        }
    }
    fn end(&self) {
        assert_eq!(self.1, self.0.len(), "exact response framing");
    }
}
fn call(port: u16, request: &[u8]) -> Vec<u8> {
    let mut socket = discovery_connect(port);
    socket.write_all(request).unwrap();
    discovery_reply(&mut socket)
}
fn commit_result(port: u16, request: &[u8]) -> Vec<(i32, i16)> {
    let bytes = call(port, request);
    let mut r = Reader(&bytes, 0);
    assert_eq!(r.i32(), 640);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i32(), 0);
    assert_eq!(r.vi(), 2);
    assert_eq!(r.text(), Some("deployment-events"));
    let count = r.vi() - 1;
    let mut out = Vec::new();
    for _ in 0..count {
        out.push((r.i32(), r.i16()));
        assert_eq!(r.byte(), 0);
    }
    assert_eq!(r.byte(), 0);
    assert_eq!(r.byte(), 0);
    r.end();
    out
}
#[derive(Debug, PartialEq, Eq)]
struct Offset {
    index: i32,
    offset: i64,
    epoch: i32,
    metadata: Option<String>,
    error: i16,
}
fn fetch_result(port: u16, request: &[u8]) -> Vec<Offset> {
    let bytes = call(port, request);
    let mut r = Reader(&bytes, 0);
    assert_eq!(r.i32(), 640);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i32(), 0);
    let topics = r.vi() - 1;
    let mut out = Vec::new();
    for _ in 0..topics {
        assert_eq!(r.text(), Some("deployment-events"));
        let count = r.vi() - 1;
        for _ in 0..count {
            let index = r.i32();
            let offset = r.i64();
            let epoch = r.i32();
            let metadata = r.text().map(str::to_owned);
            let error = r.i16();
            assert_eq!(r.byte(), 0);
            out.push(Offset {
                index,
                offset,
                epoch,
                metadata,
                error,
            });
        }
        assert_eq!(r.byte(), 0);
    }
    assert_eq!(r.i16(), 0);
    assert_eq!(r.byte(), 0);
    r.end();
    out
}
fn definition(f: &Fixture, format: bool, boot: u8) -> Definition {
    let mut definition = f.definition(format, boot);
    definition.listeners = (0..2)
        .map(|index| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            drop(listener);
            Listener {
                name: format!("offset-{index}"),
                bind: format!("127.0.0.1:{port}").parse().unwrap(),
                advertised_host: if index == 0 { "127.0.0.1" } else { "localhost" }.into(),
                advertised_port: port,
            }
        })
        .collect();
    definition
}
#[test]
fn coordinator_two_buckets_two_owners_listener_discovery_and_catalog_restart() {
    let f = Fixture::new();
    for (round, (format, boot)) in [(true, 10), (false, 12)].into_iter().enumerate() {
        let definition = definition(&f, format, boot);
        let listeners = definition.listeners.clone();
        let broker = ProduceBroker::serve(workers(), definition);
        assert_eq!(broker.serving().owner_partitions, [2, 2]);
        for listener in listeners {
            for version in [2, 3] {
                for group in ["", "é"] {
                    // SHA256 v1 bucket0 and bucket1, independently pinned.
                    let mut request = header(10, version);
                    if version == 2 {
                        request.extend((group.len() as i16).to_be_bytes());
                        request.extend(group.as_bytes());
                    } else {
                        text(&mut request, group);
                    }
                    request.push(0);
                    if version == 3 {
                        request.push(0);
                    }
                    let response = call(listener.advertised_port, &discovery_wire(&request));
                    let mut r = Reader(&response, 0);
                    assert_eq!(r.i32(), 640);
                    if version == 3 {
                        assert_eq!(r.byte(), 0);
                    }
                    assert_eq!(r.i32(), 0);
                    assert_eq!(r.i16(), 0);
                    if version == 3 {
                        assert_eq!(r.text(), None);
                    } else {
                        assert_eq!(r.i16(), -1);
                    }
                    assert_eq!(r.i32(), 9);
                    let host = if version == 3 {
                        r.text().unwrap()
                    } else {
                        let n = r.i16() as usize;
                        std::str::from_utf8(r.take(n)).unwrap()
                    };
                    assert_eq!(host, listener.advertised_host);
                    assert_eq!(r.i32(), i32::from(listener.advertised_port));
                    if version == 3 {
                        assert_eq!(r.byte(), 0);
                    }
                    r.end();
                }
            }
            for group in ["", "é"] {
                if round == 0 {
                    assert_eq!(
                        commit_result(
                            listener.advertised_port,
                            &commit(
                                group,
                                -1,
                                "not-a-joined-member",
                                None,
                                &[(1, 41, -1, Some("")), (0, 21, 7, None)]
                            )
                        ),
                        vec![(1, 0), (0, 0)]
                    );
                }
                assert_eq!(
                    fetch_result(listener.advertised_port, &fetch(group, Some(&[1, 0]), true)),
                    vec![
                        Offset {
                            index: 1,
                            offset: 41,
                            epoch: -1,
                            metadata: Some("".into()),
                            error: 0
                        },
                        Offset {
                            index: 0,
                            offset: 21,
                            epoch: 7,
                            metadata: None,
                            error: 0
                        }
                    ]
                );
            }
        }
        produce_shutdown(broker);
    }
}
#[test]
fn coordinator_mixed_duplicate_backward_metadata_and_missing_semantics() {
    let f = Fixture::new();
    let definition = definition(&f, true, 10);
    let port = definition.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), definition);
    assert_eq!(
        fetch_result(port, &fetch("missing", Some(&[0]), false)),
        vec![Offset {
            index: 0,
            offset: -1,
            epoch: -1,
            metadata: Some("".into()),
            error: 0
        }]
    );
    assert_eq!(
        commit_result(
            port,
            &commit(
                "a",
                -1,
                "",
                None,
                &[(0, 50, 1, Some("first")), (1, 70, 2, Some("second"))]
            )
        ),
        vec![(0, 0), (1, 0)]
    );
    assert_eq!(
        commit_result(
            port,
            &commit(
                "a",
                -1,
                "",
                None,
                &[
                    (0, 51, 1, None),
                    (0, 52, 1, Some("")),
                    (1, 12, 3, Some("backward")),
                    (9, 99, -1, None)
                ]
            )
        ),
        vec![(0, 42), (0, 42), (1, 0), (9, 3)]
    );
    assert_eq!(
        commit_result(
            port,
            &commit("a", -1, "", None, &[(0, 51, -2, None), (1, 11, 1, None)])
        ),
        vec![(0, 42), (1, 0)]
    );
    let non_ascii = "é".repeat(2049); //2049 UTF16 units;4098 UTF8 stored bytes.
    assert_eq!(
        commit_result(
            port,
            &commit(
                "a",
                -1,
                "",
                None,
                &[(0, 5, -1, Some(&non_ascii)), (1, 8, 4, None)]
            )
        ),
        vec![(0, 12), (1, 0)]
    );
    let semantic = "x".repeat(4097);
    assert_eq!(
        commit_result(
            port,
            &commit(
                "a",
                -1,
                "",
                None,
                &[(0, 6, -1, Some(&semantic)), (1, 7, 5, Some(""))]
            )
        ),
        vec![(0, 12), (1, 0)]
    );
    assert_eq!(
        commit_result(port, &commit("a", 3, "unknown", None, &[(0, 99, 1, None)])),
        vec![(0, 25)]
    );
    assert_eq!(
        commit_result(
            port,
            &commit("missing", 3, "unknown", None, &[(0, 99, 1, None)])
        ),
        vec![(0, 22)]
    );
    assert_eq!(
        commit_result(
            port,
            &commit("a", -1, "", Some("static"), &[(0, 99, 1, None)])
        ),
        vec![(0, 35)]
    );
    assert_eq!(
        fetch_result(port, &fetch("a", None, false)),
        vec![
            Offset {
                index: 0,
                offset: 50,
                epoch: 1,
                metadata: Some("first".into()),
                error: 0
            },
            Offset {
                index: 1,
                offset: 7,
                epoch: 5,
                metadata: Some("".into()),
                error: 0
            }
        ]
    );
    assert!(fetch_result(port, &fetch("a", Some(&[]), true)).is_empty());
    produce_shutdown(broker);
}

fn oracle(f: &Fixture, expected: &str) {
    let path = f.0.join("assigned-expected.json");
    std::fs::write(&path, expected).unwrap();
    let output = std::process::Command::new("python3")
        .arg(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tools/consume/assigned_offsets_oracle.py"),
        )
        .arg(&f.0)
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!("{}", String::from_utf8_lossy(&output.stdout));
}
#[test]
fn coordinator_real_java_assigned_async_checkpoint_commit_fetch_catalog_restart_and_disk_oracle() {
    let _serial = HOLD_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let classpath = super::produce_tests::pinned_java_classpath();
    let f = Fixture::new();
    let temporary = Fixture::new();
    let captures = std::env::var_os("KASCADA_KAS64_WIRE_EVIDENCE")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| temporary.0.clone());
    let mut traces = Vec::new();
    for (format, boot) in [(true, 10), (false, 12)] {
        let control = format.then(|| Control::install(&f));
        let mut definition = definition(&f, format, boot);
        let mut observer = wire_observer::Observer::start(
            definition.listeners[0].bind.port(),
            &captures.join(format!("boot{boot}")),
        );
        definition.listeners[0].advertised_port = observer.port;
        let port = observer.port;
        let broker = ProduceBroker::serve(workers(), definition);
        for group in ["a", "é"] {
            for &mode in if format {
                &["commit"][..]
            } else {
                &["fetch", "commit"][..]
            } {
                use std::io::BufRead;
                let mut child = std::process::Command::new("java")
                    .arg("--class-path")
                    .arg(&classpath)
                    .arg(
                        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                            .join("tools/consume/AssignedOffsets.java"),
                    )
                    .arg(format!("127.0.0.1:{port}"))
                    .arg(group)
                    .arg(mode)
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap();
                let stdout = child.stdout.take().unwrap();
                let (send, receive) = std::sync::mpsc::sync_channel(16);
                let reader = std::thread::spawn(move || {
                    for line in std::io::BufReader::new(stdout).lines() {
                        if send.send(line.unwrap()).is_err() {
                            break;
                        }
                    }
                });
                let end = std::time::Instant::now() + Duration::from_secs(30);
                let mut lines = Vec::new();
                if mode == "commit" {
                    let submitted = receive.recv_timeout(Duration::from_secs(10)).unwrap();
                    assert_eq!(submitted, "COMMIT_SUBMITTED");
                    lines.push(submitted);
                    if group == "a"
                        && let Some(held) = control.as_ref()
                    {
                        held.wait(); // Actual canonical source sync, not a client-side delay.
                        assert!(
                            matches!(
                                receive.recv_timeout(Duration::from_millis(50)),
                                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                            ),
                            "no success callback before durable sync"
                        );
                        held.release();
                    }
                }
                loop {
                    let line = receive
                        .recv_timeout(end.saturating_duration_since(std::time::Instant::now()))
                        .expect("bounded Java callback/fetch completion");
                    let complete = line.contains("ASSIGNED_OFFSETS_OK");
                    lines.push(line);
                    if complete {
                        break;
                    }
                }
                if mode == "commit" {
                    assert!(lines.iter().any(|line| line == "COMMIT_CALLBACK_OK"));
                }
                let output = child.wait_with_output().unwrap();
                reader.join().unwrap();
                assert!(
                    output.status.success(),
                    "{lines:?}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
        drop(control);
        produce_shutdown(broker);
        observer.finish();
        observer.pin_authority(&f.0); // After actual close, before the next catalog boot.
        traces.push(observer.path.clone());
    }
    let paths = traces
        .iter()
        .map(|path| format!("{:?}", path.to_str().unwrap()))
        .collect::<Vec<_>>()
        .join(",");
    oracle(&f, &format!("{{\"wire\":[{paths}]}}"));
}
#[path = "coordinator_wire_tests.rs"]
mod wire_observer;

struct Hold {
    root: (u64, u64),
    gate: Option<crate::io::append_parts::qualification::SyncGate>,
}
static HOLD: std::sync::Mutex<Option<Hold>> = std::sync::Mutex::new(None);
static HOLD_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
struct Control;
impl Control {
    fn install(f: &Fixture) -> Self {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(&f.0).unwrap();
        *HOLD.lock().unwrap() = Some(Hold {
            root: (metadata.dev(), metadata.ino()),
            gate: None,
        });
        Self
    }
    fn entered(&self) -> bool {
        HOLD.lock()
            .unwrap()
            .as_ref()
            .and_then(|h| h.gate.as_ref())
            .is_some_and(|g| g.is_entered())
    }
    fn wait(&self) {
        let end = std::time::Instant::now() + Duration::from_secs(10);
        while !self.entered() && std::time::Instant::now() < end {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            self.entered(),
            "actual coordinator segment sync boundary reached"
        );
    }
    fn release(&self) {
        if let Some(gate) = HOLD.lock().unwrap().as_ref().and_then(|h| h.gate.as_ref()) {
            gate.release();
        }
    }
    fn fail(&self) {
        HOLD.lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .gate
            .as_ref()
            .unwrap()
            .inject_sync_error(libc::EIO);
    }
    fn failure(&self) -> Option<i32> {
        HOLD.lock()
            .unwrap()
            .as_ref()
            .and_then(|h| h.gate.as_ref())
            .and_then(|g| g.failure_code())
    }
    fn retire(&self) {
        if let Some(h) = HOLD.lock().unwrap().take()
            && let Some(g) = h.gate
        {
            g.release();
        }
    }
}
impl Drop for Control {
    fn drop(&mut self) {
        self.retire();
    }
}
pub(in crate::bootstrap) fn sync_fixture(
    ctx: &ShardContext,
    prepared: &crate::storage::PreparedPartition,
) -> Result<Option<crate::io::append_parts::qualification::SyncGate>, WorkerError> {
    let mut hold = HOLD.lock().unwrap();
    let Some(hold) = hold.as_mut() else {
        return Ok(None);
    };
    let root = prepared.root_identity();
    if hold.root != (root.device(), root.inode())
        || prepared.owner().identity().partition.topic() != TopicId::new(44).unwrap()
        || prepared.owner().identity().partition.index() != 0
    {
        return Ok(None);
    }
    let gate = crate::io::append_parts::qualification::SyncGate::prepare(ctx).map_err(error)?;
    hold.gate = Some(gate.try_clone().map_err(error)?);
    Ok(Some(gate))
}
#[test]
fn coordinator_actual_sync_pending_absent_keys_read_progress_lost_reply_and_restart() {
    use std::io::Read;
    let _serial = HOLD_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let f = Fixture::new();
    let control = Control::install(&f);
    let d = definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut socket = discovery_connect(port);
    socket
        .write_all(&commit("a", -1, "", None, &[(0, 88, 6, Some("accepted"))]))
        .unwrap();
    control.wait();
    socket
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let mut byte = [0];
    let result = socket.read(&mut byte);
    assert!(
        result.is_err_and(|e| matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        )),
        "no wire acknowledgement before actual sync"
    );
    assert_eq!(
        fetch_result(port, &fetch("a", Some(&[0]), false)),
        vec![Offset {
            index: 0,
            offset: -1,
            epoch: -1,
            metadata: Some("".into()),
            error: 0
        }]
    );
    assert_eq!(
        fetch_result(port, &fetch("a", Some(&[0]), true)),
        vec![Offset {
            index: 0,
            offset: -1,
            epoch: -1,
            metadata: Some("".into()),
            error: 88
        }]
    );
    assert_eq!(
        commit_result(port, &commit("é", -1, "", None, &[(1, 19, -1, None)])),
        vec![(1, 0)],
        "independent owner progresses"
    );
    drop(socket);
    control.release();
    let end = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let actual = fetch_result(port, &fetch("a", Some(&[0]), false));
        if actual[0].offset == 88 {
            break;
        }
        assert!(
            std::time::Instant::now() < end,
            "accepted lost-interest operation must finish"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    control.retire();
    produce_shutdown(broker);
    oracle(
        &f,
        r#"[{"group":"a","partition":0,"offset":88,"epoch":6,"metadata":"accepted","version":1},
        {"group":"é","partition":1,"offset":19,"epoch":-1,"metadata":null,"version":1}]"#,
    );
    let d = definition(&f, false, 12);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    assert_eq!(
        fetch_result(port, &fetch("a", Some(&[0]), true))[0].offset,
        88
    );
    produce_shutdown(broker);
}
#[test]
fn coordinator_actual_sync_unknown_never_acknowledges_success_or_speculative_visibility() {
    use std::io::Read;
    let _serial = HOLD_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let f = Fixture::new();
    let control = Control::install(&f);
    let d = definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let mut broker = Broker::serve(workers(), d, WAIT).unwrap();
    control.fail();
    let mut socket = discovery_connect(port);
    socket
        .write_all(&commit("a", -1, "", None, &[(0, 91, -1, None)]))
        .unwrap();
    control.wait();
    assert_eq!(
        fetch_result(port, &fetch("a", Some(&[0]), false))[0].offset,
        -1
    );
    control.release();
    let mut size = [0; 4];
    let transport = socket.read_exact(&mut size);
    if let Err(error) = transport {
        let kind = error.kind();
        assert!(
            matches!(
                kind,
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
            ),
            "only an actual closed transport is allowed, not timeout: {kind:?}"
        );
    } else {
        let length = i32::from_be_bytes(size) as usize;
        assert!(length < 1024);
        let mut bytes = vec![0; length];
        socket.read_exact(&mut bytes).unwrap();
        let mut r = Reader(&bytes, 0);
        assert_eq!(r.i32(), 640);
        assert_eq!(r.byte(), 0);
        r.i32();
        assert_eq!(r.vi(), 2);
        r.text();
        assert_eq!(r.vi(), 2);
        assert_eq!(r.i32(), 0);
        assert_eq!(
            r.i16(),
            15,
            "unknown completion is coordinator unavailable, never success"
        );
    }
    assert_eq!(
        control.failure(),
        Some(libc::EIO),
        "actual injected synchronization-result failure reached"
    );
    drop(socket);
    assert_eq!(
        commit_result(port, &commit("a", -1, "", None, &[(0, 92, -1, None)])),
        vec![(0, 15)],
        "offline owner does not automatically retry or acknowledge another mutation"
    );
    let response = call(port, &fetch("a", Some(&[0]), false));
    let mut r = Reader(&response, 0);
    assert_eq!(r.i32(), 640);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i32(), 0);
    assert_eq!(r.vi(), 2);
    assert_eq!(r.text(), Some("deployment-events"));
    assert_eq!(r.vi(), 2);
    assert_eq!(r.i32(), 0);
    assert_eq!(r.i64(), -1);
    assert_eq!(r.i32(), -1);
    assert_eq!(r.text(), Some(""));
    assert_eq!(r.i16(), 15);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i16(), 15);
    assert_eq!(r.byte(), 0);
    r.end();
    assert_eq!(
        commit_result(port, &commit("é", -1, "", None, &[(1, 19, -1, None)])),
        vec![(1, 0)],
        "unrelated canonical owner remains serviceable"
    );
    assert_eq!(control.failure(), Some(libc::EIO));
    control.retire();
    let report = broker.shutdown(WAIT).unwrap();
    assert!(
        report.failure.is_none(),
        "actor-local offline is consumed, not a supervisor failure: {:?}",
        report.failure
    );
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
fn coordinator_count_pressure_refuses_then_same_generation_retries_without_speculative_offset() {
    let f = Fixture::new();
    let d = definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let counts = broker
        .foundation()
        .counts()
        .budget(crate::resources::Count::Offsets);
    let held = counts
        .try_reserve(Capacity::new(0, counts.limit().items - counts.used().items))
        .unwrap();
    let result = commit_result(port, &commit("a", -1, "", None, &[(0, 31, 1, None)]));
    assert_eq!(
        counts.used(),
        counts.limit(),
        "the offset count branch is exhausted"
    );
    assert_eq!(result, vec![(0, 14)]);
    assert_eq!(
        fetch_result(port, &fetch("a", Some(&[0]), true)),
        vec![Offset {
            index: 0,
            offset: -1,
            epoch: -1,
            metadata: Some("".into()),
            error: 0
        }]
    );
    assert_eq!(
        counts.used(),
        counts.limit(),
        "refusal retains no additional count"
    );
    drop(held);
    assert_eq!(
        commit_result(port, &commit("a", -1, "", None, &[(0, 31, 1, None)])),
        vec![(0, 0)]
    );
    assert_eq!(
        fetch_result(port, &fetch("a", Some(&[0]), true))[0].offset,
        31
    );
    produce_shutdown(broker);
    oracle(
        &f,
        r#"[{"group":"a","partition":0,"offset":31,"epoch":1,"metadata":null,"version":1}]"#,
    );
}
#[test]
fn coordinator_shutdown_drains_an_actually_admitted_lane_and_releases_all_custody() {
    let _serial = HOLD_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let f = Fixture::new();
    let control = Control::install(&f);
    let d = definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let mut broker = Broker::serve(workers(), d, WAIT).unwrap();
    let mut socket = discovery_connect(port);
    socket
        .write_all(&commit("a", -1, "", None, &[(0, 73, 1, Some("drained"))]))
        .unwrap();
    control.wait();
    drop(socket);
    let release = std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(50));
        Control.release();
    });
    let report = broker.shutdown(WAIT).unwrap();
    release.join().unwrap();
    control.retire();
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
    oracle(
        &f,
        r#"[{"group":"a","partition":0,"offset":73,"epoch":1,"metadata":"drained","version":1}]"#,
    );
}
#[test]
fn coordinator_shared_prefix_topic_records_many_partitions_preserve_atomic_order_and_duplicates() {
    let f = Fixture::new();
    let mut d = definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let topic = d
        .topics
        .iter_mut()
        .find(|t| t.id == TopicId::new(55).unwrap())
        .unwrap();
    topic.name = format!("{}x", "a".repeat(248));
    topic.partitions = 2;
    let name = topic.name.clone();
    let mut broker = Broker::serve(workers(), d, WAIT).unwrap();
    let mut body = header(8, 8);
    text(&mut body, "a");
    body.extend((-1i32).to_be_bytes());
    text(&mut body, "");
    body.push(0);
    body.push(3);
    for (begin, end) in [(50i32, 100i32), (0, 50)] {
        text(&mut body, &name);
        vi_topic_parts(&mut body, begin, end);
        body.push(0);
    }
    body.push(0);
    let bytes = call(port, &discovery_wire(&body));
    let mut r = Reader(&bytes, 0);
    assert_eq!(r.i32(), 640);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i32(), 0);
    assert_eq!(r.vi(), 3);
    for (begin, end) in [(50i32, 100i32), (0, 50)] {
        assert_eq!(r.text(), Some(name.as_str()));
        assert_eq!(r.vi(), 51);
        for index in (begin..end).rev() {
            assert_eq!(r.i32(), index);
            assert_eq!(r.i16(), if index < 2 { 0 } else { 3 });
            assert_eq!(r.byte(), 0);
        }
        assert_eq!(r.byte(), 0);
    }
    assert_eq!(r.byte(), 0);
    r.end();
    // Large duplicate work uses repeated wire records, not hundreds of opened
    // physical partitions. Every occurrence is rejected and cannot add history.
    let mut duplicate = header(8, 8);
    text(&mut duplicate, "a");
    duplicate.extend((-1i32).to_be_bytes());
    text(&mut duplicate, "");
    duplicate.push(0);
    varint(&mut duplicate, 65);
    for _ in 0..64 {
        text(&mut duplicate, &name);
        vi_topic_parts(&mut duplicate, 0, 16);
        duplicate.push(0);
    }
    duplicate.push(0);
    let response = call(port, &discovery_wire(&duplicate));
    let mut r = Reader(&response, 0);
    assert_eq!(r.i32(), 640);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i32(), 0);
    assert_eq!(r.vi(), 65);
    for _ in 0..64 {
        assert_eq!(r.text(), Some(name.as_str()));
        assert_eq!(r.vi(), 17);
        for index in (0..16).rev() {
            assert_eq!(r.i32(), index);
            assert_eq!(r.i16(), 42);
            assert_eq!(r.byte(), 0);
        }
        assert_eq!(r.byte(), 0);
    }
    assert_eq!(r.byte(), 0);
    r.end();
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
    let expected = (0..2).map(|index| format!("{{\"group\":\"a\",\"partition\":{index},\"offset\":{},\"epoch\":-1,\"metadata\":\"\",\"version\":1}}", index+1)).collect::<Vec<_>>().join(",");
    oracle(&f, &format!("[{expected}]"));
}
fn vi_topic_parts(body: &mut Vec<u8>, begin: i32, end: i32) {
    varint(body, (end - begin + 1) as usize);
    for index in (begin..end).rev() {
        body.extend(index.to_be_bytes());
        body.extend((i64::from(index) + 1).to_be_bytes());
        body.extend((-1i32).to_be_bytes());
        body.extend([1, 0]);
    }
}

#[test]
fn coordinator_configured_metadata_limit_cannot_exceed_frozen_field_profile() {
    let f = Fixture::new();
    let d = definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let mut raw = BrokerConfig {
        shards: 2,
        ..BrokerConfig::default()
    };
    raw.limits.offset_metadata_bytes = 8192;
    let config = raw.validate().unwrap();
    let driver = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    let options = WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let broker = ProduceBroker::serve(options, d);
    let metadata = "é".repeat(2500);
    assert_eq!(metadata.encode_utf16().count(), 2500);
    assert_eq!(metadata.len(), 5000);
    assert_eq!(
        commit_result(
            port,
            &commit(
                "a",
                -1,
                "",
                None,
                &[(0, 17, 3, Some(&metadata)), (1, 29, -1, Some("valid"))]
            )
        ),
        vec![(0, 12), (1, 0)]
    );
    assert_eq!(
        fetch_result(port, &fetch("a", Some(&[0, 1]), true)),
        vec![
            Offset {
                index: 0,
                offset: -1,
                epoch: -1,
                metadata: Some("".into()),
                error: 0
            },
            Offset {
                index: 1,
                offset: 29,
                epoch: -1,
                metadata: Some("valid".into()),
                error: 0
            }
        ]
    );
    produce_shutdown(broker);
    oracle(
        &f,
        r#"[{"group":"a","partition":1,"offset":29,"epoch":-1,"metadata":"valid","version":1}]"#,
    );
}
