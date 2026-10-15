//! Independent wire oracle: no production Fetch encoder/decoder is used here.
use super::*;
use std::io::Write;
#[derive(Default)]
struct Params {
    correlation: i32,
    id: i32,
    epoch: i32,
    offset: i64,
    bytes: i32,
    partition_bytes: Option<i32>,
    min: i32,
    wait: i32,
    partitions: Vec<i32>,
    forget: Vec<i32>,
    leader: i32,
}
fn request(p: &Params) -> Vec<u8> {
    let mut b = discovery_header(
        1,
        11,
        if p.correlation == 0 {
            501
        } else {
            p.correlation
        },
    );
    for n in [-1, p.wait, p.min, p.bytes] {
        b.extend(n.to_be_bytes());
    }
    b.push(1);
    b.extend(p.id.to_be_bytes());
    b.extend(p.epoch.to_be_bytes());
    b.extend(i32::from(!p.partitions.is_empty()).to_be_bytes());
    if !p.partitions.is_empty() {
        b.extend(17i16.to_be_bytes());
        b.extend(b"deployment-events");
        b.extend((p.partitions.len() as i32).to_be_bytes());
        for index in &p.partitions {
            b.extend(index.to_be_bytes());
            b.extend(p.leader.to_be_bytes());
            b.extend(p.offset.to_be_bytes());
            b.extend((-1i64).to_be_bytes());
            b.extend(p.partition_bytes.unwrap_or(p.bytes).to_be_bytes());
        }
    }
    b.extend(i32::from(!p.forget.is_empty()).to_be_bytes());
    if !p.forget.is_empty() {
        b.extend(17i16.to_be_bytes());
        b.extend(b"deployment-events");
        b.extend((p.forget.len() as i32).to_be_bytes());
        for i in &p.forget {
            b.extend(i.to_be_bytes());
        }
    }
    b.extend(0i16.to_be_bytes());
    discovery_wire(&b)
}
struct Read<'a>(&'a [u8], usize);
impl<'a> Read<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let at = self.1;
        self.1 += n;
        &self.0[at..self.1]
    }
    fn i32(&mut self) -> i32 {
        i32::from_be_bytes(self.take(4).try_into().unwrap())
    }
    fn i16(&mut self) -> i16 {
        i16::from_be_bytes(self.take(2).try_into().unwrap())
    }
    fn i64(&mut self) -> i64 {
        i64::from_be_bytes(self.take(8).try_into().unwrap())
    }
}
#[derive(Debug)]
struct Part {
    index: i32,
    error: i16,
    hw: i64,
    l: i64,
    records: Vec<u8>,
}
fn fetch(stream: &mut std::net::TcpStream, p: &Params) -> (i16, i32, Vec<Part>) {
    stream.write_all(&request(p)).unwrap();
    // Fetch can return a legal oversized first batch. The discovery oracle's
    // 64KiB cap applies to control replies, not these native record payloads.
    use std::io::Read as _;
    let mut prefix = [0; 4];
    stream.read_exact(&mut prefix).unwrap();
    let size = i32::from_be_bytes(prefix);
    assert!(
        (4..=1_114_112).contains(&size),
        "bounded Fetch fixture reply"
    );
    let mut b = vec![0; size as usize];
    stream.read_exact(&mut b).unwrap();
    let mut r = Read(&b, 0);
    assert_eq!(
        r.i32(),
        if p.correlation == 0 {
            501
        } else {
            p.correlation
        }
    );
    assert_eq!(r.i32(), 0);
    let error = r.i16();
    let id = r.i32();
    let topics = r.i32();
    let mut parts = Vec::new();
    for _ in 0..topics {
        let n = r.i16() as usize;
        assert_eq!(r.take(n), b"deployment-events");
        for _ in 0..r.i32() {
            let index = r.i32();
            let error = r.i16();
            let hw = r.i64();
            assert_eq!(r.i64(), hw);
            let l = r.i64();
            assert_eq!(r.i32(), 0);
            assert_eq!(r.i32(), -1);
            let n = r.i32() as usize;
            let records = r.take(n).to_vec();
            parts.push(Part {
                index,
                error,
                hw,
                l,
                records,
            });
        }
    }
    assert_eq!(r.1, b.len());
    (error, id, parts)
}
fn append(stream: &mut std::net::TcpStream, partition: i32, batch: &[u8]) {
    stream
        .write_all(&produce_wire_request(500, 1, 5000, &[(partition, batch)]))
        .unwrap();
    assert_eq!(produce_results(stream, 500)[0].1, 0);
}
#[test]
fn kafka_fetch_wire_bytes_waits_sessions_reconnect_fairness_errors() {
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let mut raw = BrokerConfig {
        shards: 2,
        ..BrokerConfig::default()
    };
    raw.limits.fetch_sessions = 1;
    raw.limits.fetch_idle_ms = 300;
    let config = raw.validate().unwrap();
    let driver = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    let configured_workers = WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(configured_workers, d);
    let mut stream = discovery_connect(port);
    let none = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    let lz4 = include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch");
    for partition in [0, 1] {
        append(&mut stream, partition, none);
        append(&mut stream, partition, lz4);
    }
    let mut p = Params {
        epoch: -1,
        leader: -1,
        bytes: 100000,
        partitions: vec![0, 1],
        ..Params::default()
    };
    let (error, id, parts) = fetch(&mut stream, &p);
    assert_eq!((error, id), (0, 0));
    assert_eq!(parts.len(), 2);
    for part in &parts {
        assert_eq!((part.error, part.hw, part.l), (0, 6, 0));
        assert_eq!(part.records.len(), none.len() + lz4.len());
        assert_eq!(&part.records[61..none.len()], &none[61..]);
        assert_eq!(&part.records[none.len() + 61..], &lz4[61..]);
    }
    p.partition_bytes = Some(none.len() as i32);
    let (_, _, limited) = fetch(&mut stream, &p);
    assert!(limited.iter().all(|part| part.records.len() == none.len()));
    p.partition_bytes = None;
    p.bytes = 1;
    let (_, _, parts) = fetch(&mut stream, &p);
    assert_eq!(parts[0].records.len(), none.len());
    assert!(parts[1].records.is_empty());
    p.epoch = 0;
    let (_, session, parts) = fetch(&mut stream, &p);
    assert!(session > 0);
    assert!(!parts[0].records.is_empty());
    drop(stream);
    let mut stream = discovery_connect(port);
    p.id = session;
    p.epoch = 1;
    p.partitions.clear();
    let (_, same, parts) = fetch(&mut stream, &p);
    assert_eq!(same, session);
    assert_eq!(parts[0].index, 1);
    assert!(!parts[0].records.is_empty());
    p.epoch = 3;
    assert_eq!(fetch(&mut stream, &p).0, 71);
    p.epoch = 2;
    p.bytes = 100000;
    p.offset = 6;
    p.partitions = vec![0, 1];
    let (_, _, parts) = fetch(&mut stream, &p);
    assert!(parts.is_empty());
    p.epoch = 3;
    p.forget = vec![1];
    p.partitions = vec![0];
    p.offset = 1;
    let (_, _, parts) = fetch(&mut stream, &p);
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].records.len(), none.len() + lz4.len());
    p.epoch = -1;
    p.partitions = vec![0];
    p.offset = 6;
    p.forget.clear();
    assert_eq!(fetch(&mut stream, &p).1, 0);
    p.epoch = 4;
    p.partitions.clear();
    assert_eq!(fetch(&mut stream, &p).0, 70);
    p.id = 0;
    p.epoch = 0;
    p.partitions = vec![0];
    let (_, session, _) = fetch(&mut stream, &p);
    p.id = 0;
    let (_, replacement, _) = fetch(&mut stream, &p);
    assert_ne!(replacement, session);
    p.id = session;
    p.epoch = 1;
    p.partitions.clear();
    assert_eq!(fetch(&mut stream, &p).0, 70);
    p.id = replacement;
    thread::sleep(Duration::from_millis(350));
    assert_eq!(fetch(&mut stream, &p).0, 70);
    p.id = 0;
    p.epoch = -1;
    p.partitions = vec![0];
    p.offset = 7;
    assert_eq!(fetch(&mut stream, &p).2[0].error, 1);
    p.offset = 6;
    p.leader = 1;
    assert_eq!(fetch(&mut stream, &p).2[0].error, 75);
    p.leader = -1;
    p.wait = 70;
    p.min = 1;
    let before = Instant::now();
    let (_, _, parts) = fetch(&mut stream, &p);
    assert!(before.elapsed() >= Duration::from_millis(60));
    assert!(parts[0].records.is_empty());
    p.min = 0;
    let before = Instant::now();
    fetch(&mut stream, &p);
    assert!(before.elapsed() < Duration::from_millis(60));
    drop(stream);
    produce_shutdown(broker);
}
#[test]
fn kafka_fetch_actual_pinned_java_seek_poll_preservation() {
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut stream = discovery_connect(port);
    append(
        &mut stream,
        0,
        include_bytes!("../../tests/fixtures/kas-56/java-none.batch"),
    );
    append(
        &mut stream,
        0,
        include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch"),
    );
    drop(stream);
    let out = std::process::Command::new("java")
        .arg("--class-path")
        .arg(pinned_java_classpath())
        .arg(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tools/fetch/Fetch.java"))
        .arg(format!("127.0.0.1:{port}"))
        .output()
        .unwrap();
    println!("{}", String::from_utf8_lossy(&out.stdout));
    assert!(
        out.status.success(),
        "Java Fetch: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout)
            .matches("FETCH_OK")
            .count(),
        2
    );
    produce_shutdown(broker);
}
#[test]
fn kafka_fetch_cancellation_tombstone_and_reset_generation_unit() {
    use crate::protocol::fetch::Fetch;
    use crate::protocol::fetch_session::Cache;
    use std::future::Future;
    let (tx, rx) = mpsc::sync_channel(2);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let tx = tx.clone();
        async move {
            let (sender, mut receiver) =
                crate::routing::sparse_mailbox::<128, 32>(&ctx).map_err(error)?;
            let slot = Slot::new(&ctx, sender)?;
            let partition = crate::identity::PartitionId::new(
                ClusterId::new(11).unwrap(),
                TopicId::new(55).unwrap(),
                0,
            )
            .unwrap();
            let mut future = Box::pin(slot.get().call(Request::Start { partition }));
            poll_fn(|cx| {
                assert!(future.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let owner_request = slot.get().state.lock().unwrap().request.take().unwrap();
            drop(owner_request);
            // Cancel after owner acceptance: lane must remain unavailable until actual terminal completion.
            drop(future);
            assert!(slot.get().state.lock().unwrap().active);
            let mut waiting = Box::pin(slot.get().call(Request::Start { partition }));
            poll_fn(|cx| {
                assert!(waiting.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(slot.get().state.lock().unwrap().request.is_none());
            drop(waiting);
            slot.get().complete(Err(error("injected terminal")));
            {
                let state = slot.get().state.lock().unwrap();
                assert!(!state.active);
                assert!(state.response.is_none());
            }
            drop(slot);
            receiver.close();
            let cache = Cache::new(ctx.memory().pool(Pool::Response), 2)?;
            let mut params = Params {
                epoch: 0,
                leader: -1,
                bytes: 100,
                partitions: vec![0],
                ..Params::default()
            };
            let body = request(&params);
            let decoded = Fetch::decode(&body[4..], 128).unwrap();
            let mut old = cache.begin(&ctx, &decoded).unwrap();
            let old_id = old.id;
            params.id = old_id;
            params.epoch = 1;
            let body = request(&params);
            let decoded = Fetch::decode(&body[4..], 128).unwrap();
            assert_eq!(cache.begin(&ctx, &decoded).err(), Some(71));
            params.epoch = 0;
            let body = request(&params);
            let decoded = Fetch::decode(&body[4..], 128).unwrap();
            let mut replacement = cache.begin(&ctx, &decoded).unwrap();
            assert_ne!(replacement.id, old_id);
            let new_id = replacement.id;
            assert!(!old.current());
            replacement.finish();
            drop(replacement);
            old.finish();
            drop(old);
            params.id = old_id;
            params.epoch = 1;
            let body = request(&params);
            let decoded = Fetch::decode(&body[4..], 128).unwrap();
            assert_eq!(cache.begin(&ctx, &decoded).err(), Some(70));
            params.id = new_id;
            let body = request(&params);
            let decoded = Fetch::decode(&body[4..], 128).unwrap();
            let plan = cache.begin(&ctx, &decoded).unwrap();
            drop(plan);
            assert_eq!(cache.begin(&ctx, &decoded).err(), Some(70));
            drop(cache);
            tx.send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    for _ in 0..2 {
        rx.recv_timeout(WAIT).unwrap();
    }
    assert!(foundation.drain(WAIT).unwrap().failure.is_none());
    for pool in Pool::ALL {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
    for count in crate::resources::Count::ALL {
        assert_eq!(foundation.counts().budget(count).used(), Capacity::ZERO);
    }
}
#[test]
fn kafka_fetch_wait_new_commit_disconnect_slow_reader_retirement() {
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut reader = discovery_connect(port);
    let mut writer = discovery_connect(port);
    let params = Params {
        epoch: -1,
        leader: -1,
        bytes: 100000,
        min: 1,
        wait: 500,
        partitions: vec![0],
        ..Params::default()
    };
    reader.write_all(&request(&params)).unwrap();
    let deadline = Instant::now() + WAIT;
    while broker
        .foundation()
        .counts()
        .budget(crate::resources::Count::FetchWaits)
        .used()
        .items
        == 0
    {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    append(
        &mut writer,
        0,
        include_bytes!("../../tests/fixtures/kas-56/java-none.batch"),
    );
    let b = discovery_reply(&mut reader);
    assert_eq!(i64::from_be_bytes(b[47..55].try_into().unwrap()), 3);
    // Multiple real socket interests abandoned with committed reads/waits in progress.
    let mut slow = Vec::new();
    for index in 0..4 {
        let mut stream = discovery_connect(port);
        let p = Params {
            epoch: -1,
            leader: -1,
            offset: if index % 2 == 0 { 3 } else { 0 },
            bytes: 100000,
            min: 1,
            wait: 100,
            partitions: vec![0, 1],
            ..Params::default()
        };
        stream.write_all(&request(&p)).unwrap();
        slow.push(stream);
    }
    drop(slow);
    drop(reader);
    drop(writer);
    produce_shutdown(broker);
}
#[test]
fn kafka_fetch_codec_prefix_limits_and_invalid_semantics() {
    use crate::protocol::fetch::Fetch;
    let params = Params {
        epoch: -1,
        leader: -1,
        bytes: 1000,
        partitions: vec![0, 1],
        ..Params::default()
    };
    let wire = request(&params);
    let body = &wire[4..];
    assert!(Fetch::decode(body, 128).is_ok());
    for end in 0..body.len() {
        assert!(Fetch::decode(&body[..end], 128).is_err(), "prefix {end}");
    }
    let mut extra = body.to_vec();
    extra.push(0);
    assert!(Fetch::decode(&extra, 128).is_err());
    let mut excess = body.to_vec();
    excess[35..39].copy_from_slice(&129i32.to_be_bytes());
    assert!(Fetch::decode(&excess, 128).is_err());
    for params in [
        Params {
            bytes: -1,
            ..params
        },
        Params {
            partitions: vec![0, 0],
            ..Params {
                epoch: -1,
                leader: -1,
                bytes: 1000,
                ..Params::default()
            }
        },
    ] {
        let b = request(&params);
        assert!(Fetch::decode(&b[4..], 128).unwrap().invalid);
    }
}
static SELECTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static RELEASE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub(in crate::bootstrap) async fn between_read_pause() {
    use std::sync::atomic::Ordering;
    SELECTED.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + WAIT;
    while !RELEASE.load(Ordering::SeqCst) && Instant::now() < deadline {
        compio::time::sleep(Duration::from_millis(1)).await;
    }
}
#[test]
fn kafka_fetch_captured_hw_excludes_commit_between_batch_reads() {
    use std::sync::atomic::Ordering;
    SELECTED.store(false, Ordering::SeqCst);
    RELEASE.store(false, Ordering::SeqCst);
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut writer = discovery_connect(port);
    let mut reader = discovery_connect(port);
    let none = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    let lz4 = include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch");
    append(&mut writer, 0, none);
    append(&mut writer, 0, lz4);
    let p = Params {
        correlation: 19058,
        epoch: -1,
        leader: -1,
        bytes: 100000,
        partitions: vec![0],
        ..Params::default()
    };
    reader.write_all(&request(&p)).unwrap();
    let deadline = Instant::now() + WAIT;
    while !SELECTED.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    append(&mut writer, 0, none);
    RELEASE.store(true, Ordering::SeqCst);
    let bytes = discovery_reply(&mut reader);
    assert_eq!(i64::from_be_bytes(bytes[47..55].try_into().unwrap()), 6);
    assert_eq!(bytes.len(), 83 + none.len() + lz4.len());
    // Third batch committed while the first pass was suspended must appear only in a later view.
    let p = Params {
        offset: 6,
        epoch: -1,
        leader: -1,
        bytes: 100000,
        partitions: vec![0],
        ..Params::default()
    };
    let (_, _, parts) = fetch(&mut reader, &p);
    assert_eq!(parts[0].hw, 9);
    assert_eq!(parts[0].records.len(), none.len());
    drop(reader);
    drop(writer);
    produce_shutdown(broker);
}
#[test]
fn kafka_fetch_large_native_nonreading_pipeline_pressure_and_exact_retirement() {
    use crate::resources::Count;
    use std::os::fd::AsRawFd;
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut writer = discovery_connect(port);
    let large = include_bytes!("../../tests/fixtures/kas-56/java-large.batch");
    append(&mut writer, 0, large);
    drop(writer);
    let mut streams = Vec::new();
    for _ in 0..2 {
        let mut stream = discovery_connect(port);
        let window = 4096i32;
        // SAFETY: live borrowed socket FD, correctly sized integer, fixture-only receive pressure.
        assert_eq!(
            unsafe {
                libc::setsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_RCVBUF,
                    (&window as *const i32).cast(),
                    std::mem::size_of_val(&window) as libc::socklen_t,
                )
            },
            0
        );
        let p = Params {
            epoch: -1,
            leader: -1,
            bytes: 1,
            partitions: vec![0],
            ..Params::default()
        };
        // Four oversized-first-batch replies exceed normal kernel send capacity.
        for _ in 0..4 {
            stream.write_all(&request(&p)).unwrap();
        }
        streams.push(stream);
    }
    let deadline = Instant::now() + WAIT;
    while broker
        .foundation()
        .counts()
        .budget(Count::Requests)
        .used()
        .items
        == 0
    {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    thread::sleep(Duration::from_millis(100));
    let held = broker
        .foundation()
        .counts()
        .budget(Count::Requests)
        .used()
        .items;
    assert!(
        held > 0,
        "real ordered reply remains admitted while peers do not read"
    );
    let response = broker
        .foundation()
        .memory()
        .pool(Pool::Response)
        .used()
        .bytes;
    assert!(
        response >= large.len() as u64,
        "native reply remains charged"
    );
    eprintln!(
        "FETCH_PRESSURE held_requests={held} charged_response_bytes={response} native_batch_bytes={}",
        large.len()
    );
    drop(streams);
    produce_shutdown(broker); // asserts actual join and every count/pool exactly zero
}

#[test]
fn kafka_fetch_later_batch_refusal_discards_records_and_reclaims_sibling_budget() {
    let f = Fixture::new();
    let mut d = produce_definition(&f, true, 10);
    d.topics
        .iter_mut()
        .find(|t| t.name == "deployment-events")
        .unwrap()
        .partitions = 3;
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut stream = discovery_connect(port);
    let none = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    let lz4 = include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch");
    for partition in [0, 1, 2] {
        append(&mut stream, partition, none);
    }
    append(&mut stream, 0, lz4);
    // Explicitly injected owner terminal response on the second batch only;
    // first read, sibling reads, wire framing and retirement are actual broker paths.
    for (correlation, code) in [(19059, 56), (19060, 89)] {
        let p = Params {
            correlation,
            epoch: -1,
            leader: -1,
            bytes: (none.len() * 2 + 1) as i32,
            partitions: vec![1, 0, 2],
            ..Params::default()
        };
        let (error, id, parts) = fetch(&mut stream, &p);
        assert_eq!((error, id), (0, 0));
        assert_eq!(parts.len(), 3);
        assert_eq!(
            (parts[1].index, parts[1].error, parts[1].hw, parts[1].l),
            (0, code, -1, -1)
        );
        assert!(
            parts[1].records.is_empty(),
            "terminal partition error must discard earlier assembled records"
        );
        for i in [0, 2] {
            assert_eq!((parts[i].error, parts[i].hw, parts[i].l), (0, 3, 0));
            assert_eq!(
                parts[i].records.len(),
                none.len(),
                "successful sibling retains/reuses global bytes"
            );
            assert_eq!(&parts[i].records[61..], &none[61..]);
        }
        assert!(parts.iter().map(|p| p.records.len()).sum::<usize>() <= p.bytes as usize);
        eprintln!(
            "FETCH_LATER_REFUSAL code={code} failed_records=0 earlier_sibling_bytes={} later_sibling_bytes={}",
            parts[0].records.len(),
            parts[2].records.len()
        );
    }
    drop(stream);
    produce_shutdown(broker);
}

#[test]
fn kafka_control_fifo_admission_cancellation_exhaustion_and_closing_retirement() {
    use std::{
        future::Future,
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Wake},
    };
    struct WakeCount(AtomicUsize);
    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn poll<F: Future>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(waker))
    }
    let (tx, rx) = mpsc::sync_channel(2);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let tx = tx.clone();
        async move {
            let (sender, mut receiver) = crate::routing::sparse_mailbox::<128,32>(&ctx).map_err(error)?;
            let slot = Slot::new(&ctx, sender)?;
            let partition = |index| crate::identity::PartitionId::new(ClusterId::new(11).unwrap(), TopicId::new(55).unwrap(), index).unwrap();
            let count = Arc::new(WakeCount(AtomicUsize::new(0)));
            let waker = Waker::from(count.clone());
            let mut active = Box::pin(slot.get().call(Request::Start { partition: partition(0) }));
            assert!(poll(active.as_mut(), &waker).is_pending());
            slot.get().state.lock().unwrap().request.take().unwrap();
            let unpolled = slot.get().call(Request::Start { partition: partition(11) });
            drop(unpolled);
            assert!(slot.get().state.lock().unwrap().waiters.iter().all(Option::is_none));
            let mut head = Box::pin(slot.get().call(Request::Start { partition: partition(1) }));
            let mut cancelled = Box::pin(slot.get().call(Request::Start { partition: partition(2) }));
            let mut tail = Box::pin(slot.get().call(Request::Start { partition: partition(3) }));
            for future in [&mut head, &mut cancelled, &mut tail] { assert!(poll(future.as_mut(), &waker).is_pending()); }
            drop(cancelled);
            let replacement_count = Arc::new(WakeCount(AtomicUsize::new(0)));
            let replacement_waker = Waker::from(replacement_count.clone());
            assert!(poll(head.as_mut(), &replacement_waker).is_pending());
            slot.get().complete(Ok(Response::Discovered));
            // A completed response retains the admitted cell until consumption.
            assert!(slot.get().state.lock().unwrap().active);
            assert!(poll(tail.as_mut(), &waker).is_pending());
            let before = count.0.load(Ordering::SeqCst);
            assert!(matches!(poll(active.as_mut(), &waker), Poll::Ready(Ok(Response::Discovered))));
            assert_eq!(replacement_count.0.load(Ordering::SeqCst), 1);
            assert_eq!(count.0.load(Ordering::SeqCst), before, "only the FIFO head's latest waker receives availability");
            let mut fresh = Box::pin(slot.get().call(Request::Start { partition: partition(4) }));
            assert!(poll(fresh.as_mut(), &waker).is_pending());
            assert!(slot.get().state.lock().unwrap().request.is_none(), "fresh arrival cannot barge ahead of woken head");
            assert!(poll(head.as_mut(), &waker).is_pending());
            assert!(matches!(slot.get().state.lock().unwrap().request.take(), Some(Request::Start { partition: p }) if p == partition(1)));
            drop(head);
            assert!(slot.get().state.lock().unwrap().abandoned);
            assert!(poll(tail.as_mut(), &waker).is_pending());
            slot.get().complete(Ok(Response::Discovered));
            assert!(poll(tail.as_mut(), &waker).is_pending());
            assert!(matches!(slot.get().state.lock().unwrap().request.take(), Some(Request::Start { partition: p }) if p == partition(3)));
            slot.get().complete(Ok(Response::Discovered));
            // Dropping a completed, unconsumed terminal releases the head too.
            drop(tail);
            assert!(poll(fresh.as_mut(), &waker).is_pending());
            slot.get().state.lock().unwrap().request.take().unwrap();
            let mut waiters = Vec::new();
            let capacity = slot.get().state.lock().unwrap().waiters.len();
            for _ in 0..capacity {
                let mut future = Box::pin(slot.get().call(Request::Start { partition: partition(5) }));
                assert!(poll(future.as_mut(), &waker).is_pending());
                waiters.push(future);
            }
            let mut refused = Box::pin(slot.get().call(Request::Start { partition: partition(6) }));
            assert!(matches!(poll(refused.as_mut(), &waker), Poll::Ready(Err(e)) if e.0 == "bootstrap owner unavailable"));
            drop(refused);
            drop(waiters);
            assert!(slot.get().state.lock().unwrap().waiters.iter().all(Option::is_none));
            slot.get().state.lock().unwrap().next_waiter = u64::MAX;
            let mut overflow = Box::pin(slot.get().call(Request::Start { partition: partition(7) }));
            assert!(matches!(poll(overflow.as_mut(), &waker), Poll::Ready(Err(e)) if e.0 == "bootstrap owner unavailable"));
            drop(overflow);
            slot.get().state.lock().unwrap().next_waiter = 0;
            let mut cancelled_head = Box::pin(slot.get().call(Request::Start { partition: partition(8) }));
            let mut survivor = Box::pin(slot.get().call(Request::Start { partition: partition(9) }));
            assert!(poll(cancelled_head.as_mut(), &waker).is_pending());
            assert!(poll(survivor.as_mut(), &waker).is_pending());
            slot.get().complete(Ok(Response::Discovered));
            assert!(matches!(poll(fresh.as_mut(), &waker), Poll::Ready(Ok(Response::Discovered))));
            let before = count.0.load(Ordering::SeqCst);
            drop(cancelled_head);
            assert!(count.0.load(Ordering::SeqCst) > before, "idle cancelled head wakes next");
            assert!(poll(survivor.as_mut(), &waker).is_pending());
            slot.get().state.lock().unwrap().request.take().unwrap();
            let mut parked = Box::pin(slot.get().call(Request::Start { partition: partition(10) }));
            assert!(poll(parked.as_mut(), &waker).is_pending());
            let before = count.0.load(Ordering::SeqCst);
            slot.get().close();
            assert!(count.0.load(Ordering::SeqCst) >= before + 2);
            assert!(matches!(poll(parked.as_mut(), &waker), Poll::Ready(Err(_))));
            assert!(matches!(poll(survivor.as_mut(), &waker), Poll::Ready(Err(_))));
            assert!(slot.get().state.lock().unwrap().abandoned);
            slot.get().complete(Ok(Response::Discovered));
            assert!(!slot.get().state.lock().unwrap().active);
            drop((active, fresh, parked, survivor));
            drop(slot);
            receiver.close();
            tx.send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    }).unwrap();
    for _ in 0..2 {
        rx.recv_timeout(WAIT).unwrap();
    }
    assert!(foundation.drain(WAIT).unwrap().failure.is_none());
    for pool in Pool::ALL {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
    for count in crate::resources::Count::ALL {
        assert_eq!(foundation.counts().budget(count).used(), Capacity::ZERO);
    }
}

#[test]
fn kafka_control_waiter_preallocation_failure_refunds_exact_credit() {
    let (tx, rx) = mpsc::sync_channel(2);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let tx = tx.clone();
        async move {
            if ctx.token().shard() == 0 {
                let (sender, mut receiver) =
                    crate::routing::sparse_mailbox::<128, 32>(&ctx).map_err(error)?;
                let budget = ctx.memory().pool(Pool::Catalog);
                let before = budget.used();
                let held = budget
                    .try_reserve(Capacity::new(0, budget.limit().items - before.items - 1))
                    .map_err(error)?;
                let charged = budget.used();
                // Waiter allocation consumes the last item, then Arc admission
                // refuses. Both the actual backing and credit must be returned.
                assert!(Slot::new(&ctx, sender).is_err());
                assert_eq!(budget.used(), charged);
                drop(held);
                assert_eq!(budget.used(), before);
                receiver.close();
            }
            tx.send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    for _ in 0..2 {
        rx.recv_timeout(WAIT).unwrap();
    }
    assert!(foundation.drain(WAIT).unwrap().failure.is_none());
    for pool in Pool::ALL {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
    for count in crate::resources::Count::ALL {
        assert_eq!(foundation.counts().budget(count).used(), Capacity::ZERO);
    }
}

#[test]
fn kafka_fetch_control_burst_preserves_same_owner_data_and_cold_owner_progress() {
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut writer = discovery_connect(port);
    let large = include_bytes!("../../tests/fixtures/kas-56/java-large.batch");
    let none = include_bytes!("../../tests/fixtures/kas-56/java-none.batch");
    append(&mut writer, 0, large);
    append(&mut writer, 1, none);
    let mut hot = Vec::new();
    let p = Params {
        epoch: -1,
        leader: -1,
        bytes: 1,
        partitions: vec![0],
        ..Params::default()
    };
    for _ in 0..8 {
        let mut stream = discovery_connect(port);
        for _ in 0..4 {
            stream.write_all(&request(&p)).unwrap();
        }
        hot.push(stream);
    }
    // General writes compete with the queued control burst on the same owner;
    // a second actual owner independently appends and reads exact native batches.
    for (partition, expected) in [(0, 1), (1, 3)] {
        writer
            .write_all(&produce_wire_request(
                19072 + partition,
                1,
                5000,
                &[(partition, none)],
            ))
            .unwrap();
        assert_eq!(
            produce_results(&mut writer, 19072 + partition),
            [(partition, 0, expected)]
        );
    }
    let mut cold = discovery_connect(port);
    let (_, _, parts) = fetch(
        &mut cold,
        &Params {
            epoch: -1,
            leader: -1,
            bytes: 100000,
            partitions: vec![1],
            ..Params::default()
        },
    );
    assert_eq!((parts[0].error, parts[0].hw), (0, 6));
    assert_eq!(parts[0].records.len(), 2 * none.len());
    for stream in &mut hot {
        for _ in 0..4 {
            use std::io::Read;
            let mut prefix = [0; 4];
            stream.read_exact(&mut prefix).unwrap();
            let size = i32::from_be_bytes(prefix);
            // This exact single-batch schema is larger than the discovery-only
            // 64 KiB reader's envelope. Bound allocation before reading it.
            assert_eq!(size as usize, 83 + large.len());
            let mut b = vec![0; size as usize];
            stream.read_exact(&mut b).unwrap();
            // Independent Fetch11 wire offsets for the one-partition response.
            assert_eq!(i16::from_be_bytes(b[8..10].try_into().unwrap()), 0);
            assert_eq!(i16::from_be_bytes(b[45..47].try_into().unwrap()), 0);
            let hw = i64::from_be_bytes(b[47..55].try_into().unwrap());
            assert!([1, 4].contains(&hw));
            assert_eq!(
                i32::from_be_bytes(b[79..83].try_into().unwrap()) as usize,
                large.len()
            );
            assert_eq!(&b[83..95], &large[..12]);
            assert_eq!(i32::from_be_bytes(b[95..99].try_into().unwrap()), 0);
            assert_eq!(&b[99..], &large[16..]);
        }
    }
    drop((hot, cold, writer));
    produce_shutdown(broker);
}

// Shared independent wire oracle for the producer retry qualification. The
// production Fetch codec is deliberately not used to derive expected results.
pub(super) fn producer_records(port: u16, partition: i32) -> (i64, Vec<u8>) {
    let mut stream = discovery_connect(port);
    let (error, _, mut parts) = fetch(
        &mut stream,
        &Params {
            bytes: 1_048_576,
            partitions: vec![partition],
            leader: -1,
            ..Default::default()
        },
    );
    assert_eq!(error, 0);
    assert_eq!(parts.len(), 1);
    let part = parts.pop().unwrap();
    assert_eq!((part.index, part.error, part.l), (partition, 0, 0));
    (part.hw, part.records)
}
