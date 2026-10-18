//! Bounded test transport fault: withhold five real broker replies, then close
//! the actual TCP connection. No generated response or alternate storage path.
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Key {
    pub partition: i32,
    pub pid: i64,
    pub epoch: i16,
    pub sequence: i32,
}
#[derive(Clone)]
pub(super) struct Seen {
    pub key: Key,
    pub batch: Vec<u8>,
    pub base: i64,
    pub attempts: usize,
}
#[derive(Default)]
pub(super) struct State {
    pub lost: Vec<Key>,
    pub seen: Vec<Seen>,
    pub connections: usize,
    armed: bool,
    pub paused: bool,
    pub fault_ready: bool,
    pub release: bool,
    pub pending: bool,
    pub pending_batches: Vec<(Key, Vec<u8>)>,
    pub pending_partition0_retry: bool,
    pub witness_root: Option<(u64, u64)>,
    witness_emitted: bool,
}
pub(super) struct Relay {
    pub port: u16,
    pub state: Arc<Mutex<State>>,
    stop: Arc<AtomicBool>,
    task: Option<JoinHandle<()>>,
}
impl Relay {
    pub fn start(listener: TcpListener, backend: u16) -> Self {
        Self::start_with_fault(listener, backend, false, false)
    }
    pub fn start_with_pause(listener: TcpListener, backend: u16, paused: bool) -> Self {
        Self::start_with_fault(listener, backend, paused, false)
    }
    pub fn start_with_fault(
        listener: TcpListener,
        backend: u16,
        paused: bool,
        pending: bool,
    ) -> Self {
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let state = Arc::new(Mutex::new(State {
            paused,
            pending,
            ..State::default()
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let (s, done) = (state.clone(), stop.clone());
        let task = thread::spawn(move || {
            let mut tasks = Vec::new();
            while !done.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        assert!(tasks.len() < 16, "qualification connection bound");
                        s.lock().unwrap().connections += 1;
                        let (state, stop) = (s.clone(), done.clone());
                        tasks.push(thread::spawn(move || {
                            connection(stream, backend, state, stop)
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => panic!("relay accept: {e}"),
                }
            }
            let mut failed = false;
            for task in tasks {
                failed |= task.join().is_err();
            }
            assert!(!failed, "relay connection failed");
        });
        Self {
            port,
            state,
            stop,
            task: Some(task),
        }
    }
}
impl Drop for Relay {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let result = self.task.take().unwrap().join();
        if !thread::panicking() {
            result.unwrap();
        }
    }
}
fn read_bytes(stream: &mut TcpStream, bytes: &mut [u8], stop: &AtomicBool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(50);
    let mut at = 0;
    while at < bytes.len() && !stop.load(Ordering::SeqCst) && Instant::now() < deadline {
        match stream.read(&mut bytes[at..]) {
            Ok(0) => return false,
            Ok(n) => at += n,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) => {}
            Err(_) => return false,
        }
    }
    at == bytes.len()
}
fn frame(stream: &mut TcpStream, stop: &AtomicBool) -> Option<Vec<u8>> {
    let mut size = [0; 4];
    if !read_bytes(stream, &mut size, stop) {
        return None;
    }
    let size = i32::from_be_bytes(size);
    assert!(
        (4..=1_048_576).contains(&size),
        "bounded relay frame {size}"
    );
    let mut body = vec![0; size as usize];
    read_bytes(stream, &mut body, stop).then_some(body)
}
fn write(stream: &mut TcpStream, body: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(body.len() as i32).to_be_bytes())?;
    stream.write_all(body)
}
struct Cursor<'a>(&'a [u8], usize);
impl<'a> Cursor<'a> {
    fn take(&mut self, size: usize) -> &'a [u8] {
        let at = self.1;
        self.1 += size;
        &self.0[at..self.1]
    }
    fn short(&mut self) -> i16 {
        i16::from_be_bytes(self.take(2).try_into().unwrap())
    }
    fn int(&mut self) -> i32 {
        i32::from_be_bytes(self.take(4).try_into().unwrap())
    }
    fn long(&mut self) -> i64 {
        i64::from_be_bytes(self.take(8).try_into().unwrap())
    }
    fn string(&mut self) -> Option<&'a [u8]> {
        let n = self.short();
        if n < 0 {
            None
        } else {
            Some(self.take(n as usize))
        }
    }
}
fn request_batches(request: &[u8]) -> (i32, Vec<(Key, &[u8])>) {
    let mut input = Cursor(request, 0);
    assert_eq!((input.short(), input.short()), (0, 7));
    let correlation = input.int();
    input.string();
    assert_eq!(input.string(), None);
    assert_eq!(input.short(), -1); // Unchanged Java default acks=all.
    input.int();
    assert_eq!(input.int(), 1);
    assert_eq!(input.string(), Some(b"deployment-events".as_slice()));
    let count = input.int();
    assert!((1..=2).contains(&count));
    let mut batches = Vec::new();
    for _ in 0..count {
        let partition = input.int();
        let size = input.int() as usize;
        let batch = input.take(size);
        assert_eq!(i32::from_be_bytes(batch[57..61].try_into().unwrap()), 1);
        let key = Key {
            partition,
            pid: i64::from_be_bytes(batch[43..51].try_into().unwrap()),
            epoch: i16::from_be_bytes(batch[51..53].try_into().unwrap()),
            sequence: i32::from_be_bytes(batch[53..57].try_into().unwrap()),
        };
        assert!(key.pid >= 0 && key.epoch == 0 && key.sequence >= 0);
        batches.push((key, batch));
    }
    assert_eq!(input.1, request.len());
    (correlation, batches)
}
fn observe(request: &[u8], response: &[u8], state: &Mutex<State>, lost: bool) {
    let (correlation, batches) = request_batches(request);
    let count = batches.len() as i32;
    let mut reply = Cursor(response, 0);
    assert_eq!(reply.int(), correlation);
    assert_eq!(reply.int(), 1);
    assert_eq!(reply.string(), Some(b"deployment-events".as_slice()));
    assert_eq!(reply.int(), count);
    let mut s = state.lock().unwrap();
    for _ in 0..count {
        let partition = reply.int();
        let code = reply.short();
        let base = reply.long();
        assert_eq!(reply.long(), -1);
        assert_eq!(reply.long(), 0);
        let (key, batch) = batches
            .iter()
            .find(|(k, _)| k.partition == partition)
            .unwrap();
        if code == 47 {
            assert!(!lost);
            assert_eq!(base, -1);
            continue;
        }
        if code != 0
            && !s.witness_emitted
            && let Some(root) = s.witness_root
        {
            use sha2::{Digest, Sha256};
            // One scalar-only host record; no payload copy or changed assertion.
            let hash = Sha256::digest(batch);
            let mut hex = [0u8; 64];
            const DIGITS: &[u8; 16] = b"0123456789abcdef";
            for (index, byte) in hash.iter().enumerate() {
                hex[index * 2] = DIGITS[(byte >> 4) as usize];
                hex[index * 2 + 1] = DIGITS[(byte & 15) as usize];
            }
            let hash = std::str::from_utf8(&hex).unwrap_or("unknown");
            s.witness_emitted = true;
            let mut bytes = [0u8; 1024];
            let (formatted, length) = {
                let mut output = std::io::Cursor::new(bytes.as_mut_slice());
                let formatted = writeln!(
                    output,
                    "PRODUCE_RELAY_FAILURE parent_root={root:?} correlation={correlation} partition={partition} pid={} epoch={} sequence={} native_sha256={hash} code={code} base={base} lost_reply_phase={lost}; root association is parent-only, child authority requires child witness",
                    key.pid, key.epoch, key.sequence
                );
                (formatted, output.position() as usize)
            };
            if formatted.is_ok() {
                let _ = std::io::stderr().lock().write_all(&bytes[..length]);
            }
        }
        assert_eq!(code, 0, "real Java Produce refusal");
        if let Some(prior) = s.seen.iter_mut().find(|v| v.key == *key) {
            assert_eq!(
                prior.base, base,
                "retry returned a different original range"
            );
            assert_eq!(prior.batch, *batch, "Java changed retried batch bytes");
            prior.attempts += 1;
        } else {
            assert!(s.seen.len() < 32, "bounded trace");
            s.seen.push(Seen {
                key: key.clone(),
                batch: batch.to_vec(),
                base,
                attempts: 1,
            });
        }
        if lost {
            assert!(s.lost.len() < 10);
            s.lost.push(key.clone());
        }
    }
    assert_eq!(reply.int(), 0);
    assert_eq!(reply.1, response.len());
}
fn connection(
    mut client: TcpStream,
    backend: u16,
    state: Arc<Mutex<State>>,
    stop: Arc<AtomicBool>,
) {
    client
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    client
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut broker = TcpStream::connect(("127.0.0.1", backend)).unwrap();
    broker
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    broker
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    while let Some(request) = frame(&mut client, &stop) {
        let produce = request[..2] == [0, 0];
        let lose = if produce {
            let mut s = state.lock().unwrap();
            if s.armed {
                false
            } else {
                s.armed = true;
                true
            }
        } else {
            false
        };
        if lose {
            // Read five requests before replying to any: this measures the real
            // client's unchanged maximum of five in-flight requests on the wire.
            let mut requests = vec![request];
            for _ in 1..5 {
                let r = frame(&mut client, &stop).expect("five default in-flight requests");
                assert_eq!(&r[..2], &[0, 0]);
                requests.push(r);
            }
            let pending = state.lock().unwrap().pending;
            if pending {
                // Five actual client requests were concurrent, but only the first
                // reaches the broker. The other four lose transport before
                // admission; isolate one true pending duplicate without overload.
                requests.truncate(1);
                assert!(
                    request_batches(&requests[0])
                        .1
                        .iter()
                        .all(|(k, _)| k.partition == 0 && k.sequence == 0)
                );
                // Preserve exact original client batches before losing transport
                // interest. Forward it while real segment sync is held.
                let mut s = state.lock().unwrap();
                for r in &requests {
                    for (key, batch) in request_batches(r).1 {
                        assert!(s.pending_batches.len() < 10);
                        s.pending_batches.push((key, batch.to_vec()));
                    }
                    write(&mut broker, r).unwrap();
                }
                drop(s);
                client.shutdown(Shutdown::Both).unwrap();
            }
            for r in requests {
                if !pending {
                    write(&mut broker, &r).unwrap();
                }
                let response = frame(&mut broker, &stop).expect("actual durable broker reply");
                observe(&r, &response, &state, true);
            }
            state.lock().unwrap().fault_ready = true;
            // KAS-24 holds actual lost replies across checkpoint and process
            // recovery. The caller releases only once the recovered owner serves.
            let deadline = Instant::now() + Duration::from_secs(40);
            while {
                let s = state.lock().unwrap();
                s.paused && !s.release
            } && !stop.load(Ordering::SeqCst)
            {
                assert!(Instant::now() < deadline, "bounded recovery pause");
                thread::sleep(Duration::from_millis(2));
            }
            if !pending {
                client.shutdown(Shutdown::Both).unwrap();
            }
            return;
        }
        if write(&mut broker, &request).is_err() {
            return;
        }
        if produce {
            let mut s = state.lock().unwrap();
            if s.pending {
                for (key, batch) in request_batches(&request).1 {
                    if let Some((_, original)) = s.pending_batches.iter().find(|(k, _)| *k == key) {
                        assert_eq!(original, batch, "pending Java retry bytes/sequence");
                        if key.partition == 0 {
                            s.pending_partition0_retry = true;
                        }
                    }
                }
            }
        }
        let Some(response) = frame(&mut broker, &stop) else {
            return;
        };
        if produce {
            observe(&request, &response, &state, false);
        }
        if write(&mut client, &response).is_err() {
            return;
        }
    }
}
