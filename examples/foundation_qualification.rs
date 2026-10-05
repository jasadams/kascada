//! KAS-11 isolated integration of F1-F4. The wire commands and scratch files are
//! private fixtures, not Kafka APIs, a durable log, or a compatibility surface.
use compio::{
    driver::{ToSharedFd, op::ShutdownSocket},
    net::{TcpListener, TcpStream},
};
use kascada::{
    buffer::OwnedBuffer,
    config::{BrokerConfig, MIB},
    cpu::{CpuValue, CpuWork},
    identity::{AssignmentGeneration, ClusterId, ConfigVersion, LeaderEpoch, PartitionId, TopicId},
    io::{FileHandle, IoAdapter},
    replies::{ConnectionLedger, ReplyMode},
    resources::{Capacity, Count, Lease, Pool},
    routing::{Binding, Destination, Dispatch, Outcome, Partitions, SendError, Sender},
    runtime::{Foundation, ShardContext, WorkerError},
    transport::{Session, SocketPermit, TransportError},
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    cell::Cell,
    future::{Future, poll_fn},
    io::{Read, Write},
    net::{SocketAddr, TcpStream as StdStream},
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI32, AtomicU64, Ordering},
        mpsc,
    },
    task::{Poll, Waker},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
const FRAME: usize = 1024;
const SLOTS: usize = 256;
const PIPELINE: usize = 4;
const CLIENTS: usize = 2;
const WAIT: Duration = Duration::from_secs(10);
type Endpoint = ([Binding; 2], Sender<2, 2>);
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn quote(s: &str) -> String {
    format!("{:?}", s)
}
fn now_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}
fn monotonic_ns() -> u128 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t) },
        0
    );
    t.tv_sec as u128 * 1_000_000_000 + t.tv_nsec as u128
}
fn event(kind: &str, phase: &str, cycle: usize, elapsed: f64) {
    println!(
        "{{\"event\":{},\"phase\":{},\"cycle\":{},\"unix_ns\":{},\"monotonic_ns\":{},\"elapsed_seconds\":{}}}",
        quote(kind),
        quote(phase),
        cycle,
        now_ns(),
        monotonic_ns(),
        elapsed
    );
    std::io::stdout().flush().unwrap();
}
#[derive(Default)]
struct Counters {
    requests: AtomicU64,
    admitted: AtomicU64,
    completed: AtomicU64,
    terminal: AtomicU64,
    rejected: AtomicU64,
    operation_failed: AtomicU64,
    cpu_refused: AtomicU64,
    io_refused: AtomicU64,
    io_errors: AtomicU64,
    partial_header: AtomicU64,
    partial_body: AtomicU64,
    slow_deadline: AtomicU64,
    cancelled_accepted: AtomicU64,
    cancelled_completed: AtomicU64,
    cancelled_terminal: AtomicU64,
    wire_replies: AtomicU64,
    session_refused: AtomicU64,
    target_sequence: AtomicU64,
    target_owners: AtomicU64,
    cancel_turn: AtomicU64,
    cancel_probe_sequence: AtomicU64,
    cancel_probe_errors: [AtomicI32; 2],
}
fn inc(v: &AtomicU64) {
    v.fetch_add(1, Ordering::Relaxed);
}
fn val(v: &AtomicU64) -> u64 {
    v.load(Ordering::Acquire)
}
#[derive(Default)]
struct Gate {
    state: Mutex<(bool, [Option<Waker>; 2])>,
}
impl Gate {
    fn open(&self) {
        let wakes = {
            let mut s = self.state.lock().unwrap();
            s.0 = true;
            std::mem::take(&mut s.1)
        };
        for w in wakes.into_iter().flatten() {
            w.wake();
        }
    }
    async fn wait(&self, index: usize) {
        poll_fn(|cx| {
            let mut s = self.state.lock().unwrap();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1[index] = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}
struct Terminal(Arc<Counters>, u8, usize);
impl Drop for Terminal {
    fn drop(&mut self) {
        inc(&self.0.terminal);
        if self.1 == 3 {
            inc(&self.0.cancelled_terminal);
            if self.2 == 0 {
                self.0.cancel_turn.store(1, Ordering::Release);
            }
        }
    }
}
struct Scratch {
    file: FileHandle,
    directory: FileHandle,
    next: Cell<usize>,
    busy: [Cell<bool>; SLOTS],
    expected: [Cell<u64>; SLOTS],
    commands: [Cell<[u8; 2]>; SLOTS],
    owner: thread::ThreadId,
    _layout: Lease,
}
struct Slot {
    state: Rc<Scratch>,
    index: usize,
}
impl Drop for Slot {
    fn drop(&mut self) {
        self.state.busy[self.index].set(false);
    }
}
fn prepare(
    ctx: ShardContext,
    io: Rc<IoAdapter>,
    state: Rc<Scratch>,
    bytes: &[u8],
    stats: Arc<Counters>,
) -> impl Future<Output = Result<u64, i32>> + 'static + use<> {
    assert_eq!(thread::current().id(), state.owner);
    inc(&stats.admitted);
    let request_partition = bytes.get(9).copied().unwrap_or(255);
    let command = bytes.get(8).copied().unwrap_or(255);
    let seq = if bytes.len() == FRAME {
        u64::from_be_bytes(bytes[12..20].try_into().unwrap())
    } else {
        0
    };
    if seq == stats.target_sequence.load(Ordering::Acquire) {
        stats
            .target_owners
            .fetch_or(1u64 << ctx.shard(), Ordering::Release);
    }
    let plan = (|| {
        if bytes.len() != FRAME {
            return Err(-10);
        }
        let mut input =
            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), FRAME).map_err(|_| -11)?;
        input.as_mut_slice().copy_from_slice(bytes);
        let input = input
            .try_share(ctx.memory().pool(Pool::Ingress))
            .map_err(|_| -11)?;
        let mut write =
            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Native), FRAME).map_err(|_| -11)?;
        write.as_mut_slice().copy_from_slice(bytes);
        let index = (0..SLOTS)
            .map(|n| (state.next.get() + n) % SLOTS)
            .find(|i| !state.busy[*i].get())
            .ok_or(-11)?;
        state.busy[index].set(true);
        state.next.set((index + 1) % SLOTS);
        Ok::<_, i32>((
            CpuWork::Checksum {
                input,
                range: 0..FRAME,
            },
            write,
            Slot {
                state: state.clone(),
                index,
            },
        ))
    })();
    let terminal = Terminal(stats.clone(), command, ctx.shard());
    async move {
        let _terminal = terminal;
        let result = async {
            let (work, write, slot) = plan?;
            if command == 3 || command == 4 {
                compio::time::sleep(Duration::from_millis(if command == 3 { 100 } else { 40 }))
                    .await;
            }
            if command == 3 && ctx.shard() == 1 {
                // Fixture isolation, not retry: simultaneous submissions may rightly
                // refuse on the CPU queue's try_lock. The cancellation oracle needs
                // two successful leaves, so admit the second stage after owner zero
                // reaches terminal while both already-accepted routing leaves retain
                // their buffers after request cancellation.
                until(|| val(&stats.cancel_turn) == 1)
                    .await
                    .map_err(|_| -24)?;
            }
            ctx.reap().await.map_err(|_| -23)?;
            let cpu = match ctx.cpu().submit(&ctx, work) {
                Ok(r) => r,
                Err((_work, _)) => {
                    inc(&stats.cpu_refused);
                    return Err(-12);
                }
            };
            let done = cpu.await;
            done.validate(&ctx).map_err(|_| -13)?;
            assert_ne!(done.stats().execution_thread, state.owner);
            assert_eq!(thread::current().id(), state.owner);
            let hash = match done.value() {
                CpuValue::Checksum(v) => *v,
                CpuValue::Failed(_) => return Err(-14),
                _ => return Err(-15),
            };
            drop(done);
            let file = if command == 1 {
                &state.directory
            } else {
                &state.file
            };
            let receipt = match io.write_at(file, write, (slot.index * FRAME) as u64) {
                Ok(r) => r,
                Err((_buffer, _)) => {
                    inc(&stats.io_refused);
                    return Err(-16);
                }
            };
            let completed = receipt.wait().map_err(|_| -17)?.await.map_err(|_| -17)?;
            receipt.validate_owner(&ctx).map_err(|_| -18)?;
            drop(receipt);
            ctx.reap().await.map_err(|_| -23)?;
            if completed.result.is_err() {
                inc(&stats.io_errors);
                return Err(-19);
            }
            if completed.bytes_completed != FRAME {
                return Err(-20);
            }
            drop(completed.buffer);
            state.expected[slot.index].set(seq);
            state.commands[slot.index].set([command, request_partition]);
            let sync = io.sync(file, true).map_err(|_| -21)?;
            sync.wait()
                .map_err(|_| -21)?
                .await
                .map_err(|_| -21)?
                .map_err(|_| -21)?;
            sync.validate_owner(&ctx).map_err(|_| -22)?;
            drop(sync);
            ctx.reap().await.map_err(|_| -23)?;
            inc(&stats.completed);
            if command == 3 {
                inc(&stats.cancelled_completed);
            }
            Ok(hash as u64)
        }
        .await;
        if command == 3 && seq == val(&stats.cancel_probe_sequence) {
            stats.cancel_probe_errors[ctx.shard()].store(
                result.as_ref().err().copied().unwrap_or(0),
                Ordering::Release,
            );
        }
        result
    }
}
async fn until(mut test: impl FnMut() -> bool) -> Result<(), WorkerError> {
    let end = Instant::now() + WAIT;
    while !test() {
        if Instant::now() >= end {
            return Err(error("fixture deadline"));
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}
async fn process(
    mut partitions: Partitions<2>,
    mut receiver: kascada::routing::Receiver<2, 2>,
    ctx: ShardContext,
    io: Rc<IoAdapter>,
    states: [Rc<Scratch>; 2],
    stats: Arc<Counters>,
) -> Result<(), WorkerError> {
    loop {
        let mut stopped = std::pin::pin!(ctx.stop()?);
        let mut next =
            std::pin::pin!(
                partitions.process_one(&ctx, &mut receiver, |id, bytes| prepare(
                    ctx.clone(),
                    io.clone(),
                    states[id.index() as usize % 2].clone(),
                    bytes,
                    stats.clone()
                ))
            );
        let more = poll_fn(|cx| {
            if stopped.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            match next.as_mut().poll(cx) {
                Poll::Ready(v) => Poll::Ready(Some(v)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await;
        match more {
            Some(Ok(true)) => ctx.reap().await?,
            Some(Ok(false)) | None => break,
            Some(Err(e)) => return Err(e),
        }
    }
    receiver.close();
    Ok(())
}
fn small_socket(fd: std::os::fd::RawFd, which: i32) {
    let n = 4096i32;
    assert_eq!(
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                which,
                (&n as *const i32).cast(),
                std::mem::size_of_val(&n) as libc::socklen_t,
            )
        },
        0
    );
}
struct Request {
    body: OwnedBuffer,
    pending: kascada::replies::PendingRequest,
}
async fn read_session(
    session: &mut Session,
    pending: kascada::replies::PendingRequest,
    ctx: &ShardContext,
) -> Option<Result<(OwnedBuffer, kascada::replies::PendingRequest), TransportError>> {
    let mut read = std::pin::pin!(session.read_frame(pending, Instant::now() + WAIT));
    let mut stop = std::pin::pin!(ctx.stop().expect("owner stop registration"));
    poll_fn(|cx| {
        if stop.as_mut().poll(cx).is_ready() {
            Poll::Ready(None)
        } else {
            match read.as_mut().poll(cx) {
                Poll::Ready(v) => Poll::Ready(Some(v)),
                Poll::Pending => Poll::Pending,
            }
        }
    })
    .await
}
async fn write_session(
    session: &mut Session,
    reply: kascada::replies::ReadyReply,
    deadline: Instant,
    ctx: &ShardContext,
) -> Option<Result<(), TransportError>> {
    let mut write = std::pin::pin!(session.write_reply(reply, deadline));
    let mut stop = std::pin::pin!(ctx.stop().expect("owner stop registration"));
    poll_fn(|cx| {
        if stop.as_mut().poll(cx).is_ready() {
            Poll::Ready(None)
        } else {
            match write.as_mut().poll(cx) {
                Poll::Ready(v) => Poll::Ready(Some(v)),
                Poll::Pending => Poll::Pending,
            }
        }
    })
    .await
}
async fn serve(
    ctx: ShardContext,
    stream: TcpStream,
    socket: SocketPermit,
    endpoints: [Endpoint; 2],
    stats: Arc<Counters>,
) -> Result<(), WorkerError> {
    use std::os::fd::AsRawFd;
    small_socket(stream.as_raw_fd(), libc::SO_SNDBUF);
    let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
    let mut session = Session::new(stream, socket, &ctx, ctx.config()).map_err(error)?;
    macro_rules! admit_ledger {
        ($value:expr) => {
            match $value {
                Ok(value) => value,
                Err(e)
                    if matches!(
                        e,
                        kascada::replies::LedgerError::Reservation(
                            kascada::resources::ReserveError::Exhausted
                        ) | kascada::replies::LedgerError::Buffer(
                            kascada::buffer::BufferError::Reservation(
                                kascada::resources::ReserveError::Exhausted
                            )
                        )
                    ) =>
                {
                    inc(&stats.session_refused);
                    eprintln!("bounded ledger admission refusal: {:?}; inflight {}; Ingress {:?}; Response {:?}; Native {:?}; Requests {:?}",e,ledger.inflight(),ctx.memory().pool(Pool::Ingress).snapshot(),ctx.memory().pool(Pool::Response).snapshot(),ctx.memory().pool(Pool::Native).snapshot(),ctx.counts().budget(Count::Requests).snapshot());
                    session.abort().await.map_err(error)?;
                    drop(session);
                    drop(ledger);
                    return Ok(());
                }
                Err(e) => return Err(error(e)),
            }
        };
    }
    loop {
        let pending = admit_ledger!(ledger.reserve_pending());
        let first = match read_session(&mut session, pending, &ctx).await {
            Some(Ok((body, pending))) => Request { body, pending },
            None => break,
            Some(Err(TransportError::CleanEof)) => break,
            Some(Err(TransportError::TruncatedHeader)) => {
                inc(&stats.partial_header);
                break;
            }
            Some(Err(TransportError::TruncatedBody)) => {
                inc(&stats.partial_body);
                break;
            }
            Some(Err(TransportError::Deadline)) => break,
            Some(Err(e)) => return Err(error(e)),
        };
        if first.body.capacity() != FRAME {
            return Err(error("private fixture body size"));
        }
        let mode = first.body.as_slice()[8];
        let batch = if mode == 4 {
            PIPELINE
        } else if mode == 5 {
            2
        } else {
            1
        };
        let mut requests: [Option<Request>; PIPELINE] = std::array::from_fn(|_| None);
        requests[0] = Some(first);
        for request in requests.iter_mut().take(batch).skip(1) {
            let pending = admit_ledger!(ledger.reserve_pending());
            let (body, pending) = match read_session(&mut session, pending, &ctx).await {
                Some(result) => result.map_err(error)?,
                None => {
                    session.abort().await.map_err(error)?;
                    drop(session);
                    drop(ledger);
                    return Ok(());
                }
            };
            *request = Some(Request { body, pending });
        }

        let mut receipts: [Option<kascada::routing::Receipt<2>>; PIPELINE] =
            std::array::from_fn(|_| None);
        for (index, request) in requests.iter_mut().take(batch).enumerate() {
            let Request { body, pending } = request.take().unwrap();
            inc(&stats.requests);
            let raw = body.as_slice();
            let corr = i32::from_be_bytes(raw[4..8].try_into().unwrap());
            let target = raw[9] as usize;
            if target >= 4 {
                return Err(error("invalid private fixture destination"));
            }
            let ticket = admit_ledger!(pending.prepare_reply(
                ReplyMode::Response {
                    capacity: if mode == 2 { MIB as usize } else { 24 }
                },
                corr
            ));
            let frame = admit_ledger!(
                body.try_share(ctx.memory().pool(Pool::Ingress))
                    .map_err(|(_, e)| kascada::replies::LedgerError::Buffer(e))
            );
            let own = target / 2;
            let peer = own ^ 1;
            let destinations = [
                Destination {
                    binding: endpoints[own].0[target % 2].clone(),
                    range: 0..FRAME,
                    operation_bytes: FRAME as u64,
                },
                Destination {
                    binding: endpoints[peer].0[target % 2].clone(),
                    range: 0..FRAME,
                    operation_bytes: FRAME as u64,
                },
            ];
            let (mut dispatch, receipt) = admit_ledger!(Dispatch::new(
                ticket,
                &ctx,
                frame,
                destinations,
                Instant::now() + WAIT
            ));
            for (which, owner) in [own, peer].into_iter().enumerate() {
                match dispatch.send(which, &endpoints[owner].1) {
                    Ok(()) => {}
                    Err(SendError::NoAdmission(reason)) => {
                        if !dispatch.reject(which, reason) {
                            return Err(error("refusal lost envelope"));
                        }
                    }
                    Err(e) => return Err(error(e)),
                }
            }
            dispatch.finish().map_err(error)?;
            receipts[index] = Some(receipt);
        }
        if mode == 3 {
            until(|| val(&stats.target_owners) == 3).await?;
            inc(&stats.cancelled_accepted);
            for receipt in receipts.into_iter().flatten() {
                receipt.cancel();
                drop(receipt);
            }
            session.abort().await.map_err(error)?;
            drop(session);
            drop(ledger);
            return Ok(());
        }
        // Finish in reverse while the ledger must still emit in TCP ordinal order.
        for receipt in receipts.iter_mut().take(batch).rev() {
            let receipt = receipt.take().unwrap();
            let outcomes = {
                let mut waiting = std::pin::pin!(receipt.wait().map_err(error)?);
                let mut stopping = std::pin::pin!(ctx.stop()?);
                poll_fn(|cx| {
                    if stopping.as_mut().poll(cx).is_ready() {
                        Poll::Ready(None)
                    } else {
                        match waiting.as_mut().poll(cx) {
                            Poll::Ready(v) => Poll::Ready(Some(v)),
                            Poll::Pending => Poll::Pending,
                        }
                    }
                })
                .await
            };
            let Some(outcomes) = outcomes else {
                drop(receipt);
                session.abort().await.map_err(error)?;
                drop(session);
                drop(ledger);
                return Ok(());
            };
            let mut status = 0u32;
            let mut value = 0u64;
            for outcome in outcomes {
                match outcome {
                    Some(Outcome::Completed(n)) => value += n,
                    Some(Outcome::Rejected(_)) => {
                        inc(&stats.rejected);
                        status = 1;
                    }
                    Some(Outcome::OperationFailed(_)) | Some(Outcome::Unknown) => {
                        inc(&stats.operation_failed);
                        status = 1;
                    }
                    None => return Err(error("nonterminal receipt")),
                }
            }
            let ticket = receipt
                .take_ticket()
                .ok_or_else(|| error("missing completed ticket"))?;
            let corr = ticket.correlation();
            let length = if mode == 2 { MIB as usize } else { 24 };
            ticket
                .with_response(|bytes| {
                    bytes[..4].copy_from_slice(&((length - 4) as i32).to_be_bytes());
                    bytes[4..8].copy_from_slice(&corr.to_be_bytes());
                    bytes[8..12].copy_from_slice(&status.to_be_bytes());
                    bytes[12..20].copy_from_slice(&value.to_be_bytes());
                    bytes[20..24].copy_from_slice(&(corr as u32).to_be_bytes());
                    Ok(length)
                })
                .map_err(error)?;
            ticket.finish(true, length).map_err(error)?;
            drop(ticket);
            drop(receipt);
        }
        while let Some(reply) = ledger.take_ready().map_err(error)? {
            let result = write_session(
                &mut session,
                reply,
                Instant::now()
                    + if mode == 2 {
                        Duration::from_millis(100)
                    } else {
                        WAIT
                    },
                &ctx,
            )
            .await;
            let Some(result) = result else {
                session.abort().await.map_err(error)?;
                drop(session);
                drop(ledger);
                return Ok(());
            };
            match result {
                Ok(()) => inc(&stats.wire_replies),
                Err(TransportError::Deadline) if mode == 2 => {
                    inc(&stats.slow_deadline);
                    session.abort().await.map_err(error)?;
                    drop(session);
                    drop(ledger);
                    return Ok(());
                }
                Err(e) => return Err(error(e)),
            }
        }
        ctx.reap().await?;
    }
    session.abort().await.map_err(error)?;
    drop(session);
    drop(ledger);
    Ok(())
}
#[derive(Clone)]
struct Options {
    driver: DriverMode,
    memory: u64,
    idle: f64,
    load: f64,
    cycles: usize,
    path: PathBuf,
    diagnostic: bool,
}
fn options() -> Result<Options, Box<dyn std::error::Error>> {
    let mut o = Options {
        driver: DriverMode::Polling,
        memory: 768,
        idle: 30.,
        load: 30.,
        cycles: 3,
        path: std::env::temp_dir().join(format!(
            "kascada-foundation-{}-{}",
            std::process::id(),
            now_ns()
        )),
        diagnostic: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(k) = args.next() {
        if k == "--diagnostic" {
            o.diagnostic = true;
            continue;
        }
        let v = args.next().ok_or("missing option value")?;
        match k.as_str() {
            "--driver" => {
                o.driver = match v.as_str() {
                    "native" => DriverMode::Native,
                    "polling" => DriverMode::Polling,
                    _ => return Err("invalid driver".into()),
                }
            }
            "--memory-mib" => o.memory = v.parse()?,
            "--idle-seconds" => o.idle = v.parse()?,
            "--load-seconds" => o.load = v.parse()?,
            "--cycles" => o.cycles = v.parse()?,
            "--output" => o.path = v.into(),
            _ => return Err(format!("unknown option {k}").into()),
        }
    }
    if !o.idle.is_finite()
        || !o.load.is_finite()
        || ![768, 1024].contains(&o.memory)
        || !(1..=6).contains(&o.cycles)
        || o.load < o.cycles as f64
        || o.load > 1800.
        || o.idle <= 0.
        || o.idle > 60.
        || (!o.diagnostic && (o.idle < 30. || o.load < 30.))
    {
        return Err("invalid bounded durations/profile".into());
    }
    Ok(o)
}
fn body(seq: u64, partition: u8, mode: u8) -> [u8; FRAME] {
    let mut b = [0; FRAME];
    b[..2].copy_from_slice(&0x7fffi16.to_be_bytes());
    b[2..4].copy_from_slice(&1i16.to_be_bytes());
    b[4..8].copy_from_slice(&(seq as i32).to_be_bytes());
    b[8] = mode;
    b[9] = partition;
    b[12..20].copy_from_slice(&seq.to_be_bytes());
    b[20..24].copy_from_slice(&(FRAME as u32).to_be_bytes());
    for (i, v) in b.iter_mut().enumerate().skip(32) {
        *v = (seq.wrapping_mul(31).wrapping_add(i as u64 * 17) % 251) as u8;
    }
    b
}
fn crc(bytes: &[u8]) -> u32 {
    let mut c = !0u32;
    for b in bytes {
        c ^= *b as u32;
        for _ in 0..8 {
            c = (c >> 1) ^ if c & 1 != 0 { 0x82f63b78 } else { 0 };
        }
    }
    !c
}
fn send(stream: &mut StdStream, b: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(b.len() as i32).to_be_bytes())?;
    stream.write_all(b)
}
fn connect(address: SocketAddr) -> std::io::Result<StdStream> {
    let s = StdStream::connect_timeout(&address, WAIT)?;
    s.set_read_timeout(Some(WAIT))?;
    s.set_write_timeout(Some(WAIT))?;
    s.set_nodelay(true)?;
    Ok(s)
}
fn reply(stream: &mut StdStream, expected: &[u8; FRAME]) -> std::io::Result<u32> {
    let mut b = [0; 24];
    stream.read_exact(&mut b)?;
    if b[..4] != 20i32.to_be_bytes() || b[4..8] != expected[4..8] || b[20..24] != expected[4..8] {
        return Err(std::io::Error::other("wire order/correlation mismatch"));
    }
    let status = u32::from_be_bytes(b[8..12].try_into().unwrap());
    let value = u64::from_be_bytes(b[12..20].try_into().unwrap());
    if status > 1 {
        return Err(std::io::Error::other("unknown private fixture status"));
    }
    if status == 0 && value != crc(expected) as u64 * 2 {
        return Err(std::io::Error::other("CPU checksum result mismatch"));
    }
    Ok(status)
}
struct OwnerSummary {
    shard: usize,
    slots: [[u64; SLOTS]; 2],
    commands: [[[u8; 2]; SLOTS]; 2],
    io: kascada::io::IoSnapshot,
    owner: kascada::runtime::OwnerSnapshot,
    cpu: kascada::cpu::CpuSnapshot,
    mailbox: kascada::routing::MailboxSnapshot,
}
fn quiesce(foundation: &Foundation) -> Result<(), Box<dyn std::error::Error>> {
    let end = Instant::now() + WAIT;
    while [Count::ValidationJobs, Count::FileJobs, Count::Requests]
        .into_iter()
        .any(|c| foundation.counts().budget(c).used().items != 0)
    {
        if Instant::now() >= end {
            return Err("diagnostic quiescence deadline".into());
        }
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let options = options()?;
    std::fs::create_dir(&options.path)?;
    let config = BrokerConfig {
        shards: 2,
        memory_limit_bytes: options.memory * MIB,
        ..Default::default()
    }
    .validate()?;
    let environment = CpuEnvironment::discover()?;
    let workers = WorkerOptions {
        driver: options.driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, environment)?;
    let stats = Arc::new(Counters::default());
    let endpoints: Arc<Mutex<[Option<Endpoint>; 2]>> =
        Arc::new(Mutex::new(std::array::from_fn(|_| None)));
    let gate = Arc::new(Gate::default());
    let (ready_tx, ready_rx) = mpsc::sync_channel(2);
    let (summary_tx, summary_rx) = mpsc::sync_channel(2);
    let total_connections = options.cycles * CLIENTS + 11;
    let factory_options = options.clone();
    let factory_stats = stats.clone();
    let registry = endpoints.clone();
    let factory_gate = gate.clone();
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (opts, stats, endpoints, gate, ready, summaries) = (
            factory_options.clone(),
            factory_stats.clone(),
            registry.clone(),
            factory_gate.clone(),
            ready_tx.clone(),
            summary_tx.clone(),
        );
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let directory = io.open_directory(&opts.path).map_err(error)?;
            let dir = directory
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(directory);
            let mut states: [Option<Rc<Scratch>>; 2] = std::array::from_fn(|_| None);
            let mut bindings: [Option<Binding>; 2] = std::array::from_fn(|_| None);
            let mut partitions = Partitions::<2>::new(&ctx).map_err(error)?;
            for local in 0..2 {
                let partition = ctx.shard() * 2 + local;
                let open = io
                    .open(&opts.path.join(format!("partition-{partition}.bin")), true)
                    .map_err(error)?;
                let file = open
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(open);
                let layout = ctx
                    .memory()
                    .pool(Pool::Native)
                    .try_reserve(Capacity::new(
                        (std::mem::size_of::<Scratch>() + 2 * std::mem::size_of::<usize>()) as u64,
                        1,
                    ))
                    .map_err(error)?;
                states[local] = Some(Rc::new(Scratch {
                    file,
                    directory: dir.try_clone().map_err(error)?,
                    next: Cell::new(0),
                    busy: std::array::from_fn(|_| Cell::new(false)),
                    expected: std::array::from_fn(|_| Cell::new(0)),
                    commands: std::array::from_fn(|_| Cell::new([0, 0])),
                    owner: thread::current().id(),
                    _layout: layout,
                }));
                let binding = Binding {
                    partition: PartitionId::new(
                        ClusterId::new(1).unwrap(),
                        TopicId::new(1).unwrap(),
                        partition as i32,
                    )
                    .unwrap(),
                    owner: ctx.token(),
                    assignment: AssignmentGeneration::new(1).unwrap(),
                    config: ConfigVersion::new(1).unwrap(),
                    epoch: LeaderEpoch::new(0).unwrap(),
                };
                partitions.insert(&ctx, binding.clone()).map_err(error)?;
                bindings[local] = Some(binding);
            }
            drop(dir);
            let states = states.map(Option::unwrap);
            let bindings = bindings.map(Option::unwrap);
            let (sender, receiver) = kascada::routing::mailbox::<2, 2>(&ctx).map_err(error)?;
            endpoints.lock().unwrap()[ctx.shard()] =
                Some((bindings, sender.try_clone().map_err(error)?));
            let child_ctx = ctx.clone();
            let child_io = io.clone();
            let child_states = states.clone();
            let child_stats = stats.clone();
            ctx.spawn(async move {
                process(
                    partitions,
                    receiver,
                    child_ctx,
                    child_io,
                    child_states,
                    child_stats,
                )
                .await
            })
            .map_err(error)?;
            let listener = if ctx.shard() == 0 {
                let permit = SocketPermit::try_reserve(ctx.counts()).map_err(error)?;
                let listener = TcpListener::bind("127.0.0.1:0").await.map_err(error)?;
                ready
                    .try_send((ctx.shard(), Some(listener.local_addr().map_err(error)?)))
                    .map_err(error)?;
                Some((listener, permit))
            } else {
                ready.try_send((ctx.shard(), None)).map_err(error)?;
                None
            };
            ctx.reap().await?;
            // Both owners and receiver tasks park on wakers during idle, with no heartbeat.
            let start = {
                let mut opened = std::pin::pin!(gate.wait(ctx.shard()));
                let mut stop = std::pin::pin!(ctx.stop()?);
                poll_fn(|cx| {
                    if stop.as_mut().poll(cx).is_ready() {
                        Poll::Ready(false)
                    } else {
                        match opened.as_mut().poll(cx) {
                            Poll::Ready(()) => Poll::Ready(true),
                            Poll::Pending => Poll::Pending,
                        }
                    }
                })
                .await
            };
            gate.state.lock().unwrap().1[ctx.shard()] = None;
            if let Some((listener, listener_credit)) = listener {
                for _ in 0..if start { total_connections } else { 0 } {
                    let socket = SocketPermit::try_reserve(ctx.counts()).map_err(error)?;
                    let accepted = {
                        let mut accepting = std::pin::pin!(listener.accept());
                        let mut stopped = std::pin::pin!(ctx.stop()?);
                        let result = poll_fn(|cx| {
                            if stopped.as_mut().poll(cx).is_ready() {
                                Poll::Ready(None)
                            } else {
                                match accepting.as_mut().poll(cx) {
                                    Poll::Ready(v) => Poll::Ready(Some(v)),
                                    Poll::Pending => Poll::Pending,
                                }
                            }
                        })
                        .await;
                        match result {
                            Some(v) => Some(v),
                            None => {
                                let _ = compio::runtime::submit(ShutdownSocket::new(
                                    listener.to_shared_fd(),
                                    std::net::Shutdown::Both,
                                ))
                                .await;
                                drop(accepting.await);
                                None
                            }
                        }
                    };
                    let Some(accepted) = accepted else { break };
                    let (stream, _) = accepted.map_err(error)?;
                    let peers = {
                        let registry = endpoints.lock().unwrap();
                        std::array::from_fn::<_, 2, _>(|owner| {
                            let (binding, sender) = registry[owner].as_ref().unwrap();
                            Ok::<_, WorkerError>((
                                binding.clone(),
                                sender.try_clone().map_err(error)?,
                            ))
                        })
                    };
                    let [a, b] = peers;
                    let peers = [a?, b?];
                    let (child_ctx, child_stats) = (ctx.clone(), stats.clone());
                    ctx.spawn(async move {
                        serve(child_ctx, stream, socket, peers, child_stats)
                            .await
                            .map_err(|e| {
                                eprintln!("qualification session error: {e}");
                                e
                            })
                    })
                    .map_err(error)?;
                    ctx.reap().await?;
                }
                listener.close().await.map_err(error)?;
                drop(listener_credit);
            }
            ctx.stop()?.await;
            // Root stop closes admission; independently accepted leaf/IO/CPU/session tasks
            // drain before scratch state is inspected or file lifetimes retire.
            loop {
                ctx.reap().await?;
                if ctx.snapshot().tasks == 0 {
                    break;
                }
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let summary = OwnerSummary {
                shard: ctx.shard(),
                slots: std::array::from_fn(|i| {
                    std::array::from_fn(|slot| states[i].expected[slot].get())
                }),
                commands: std::array::from_fn(|i| {
                    std::array::from_fn(|slot| states[i].commands[slot].get())
                }),
                io: io.snapshot(),
                owner: ctx.snapshot(),
                cpu: ctx.cpu().snapshot(),
                mailbox: sender.snapshot(),
            };
            // All tracked consumers retired above. Deallocate each Rc backing before
            // dropping Scratch's accounting lease, rather than refunding inside Rc::drop.
            for state in states {
                drop(Rc::into_inner(state).expect("scratch consumers retired"));
            }
            drop(sender);
            drop(io);
            summaries.try_send(summary).map_err(error)?;
            Ok(())
        }
    })?;
    let mut address = None;
    for _ in 0..2 {
        let (_, listen) = ready_rx.recv_timeout(WAIT)?;
        if listen.is_some() {
            address = listen;
        }
    }
    let address = address.ok_or("missing listener")?;
    println!(
        "{{\"event\":\"ready\",\"address\":{},\"scratch_path\":{},\"diagnostic\":{},\"unix_ns\":{},\"monotonic_ns\":{}}}",
        quote(&address.to_string()),
        quote(&options.path.display().to_string()),
        options.diagnostic,
        now_ns(),
        monotonic_ns()
    );
    std::io::stdout().flush()?;
    event("phase_start", "idle", 0, 0.);
    let idle = Instant::now();
    thread::sleep(Duration::from_secs_f64(options.idle));
    event("phase_end", "idle", 0, idle.elapsed().as_secs_f64());
    gate.open();
    let sequence = Arc::new(AtomicU64::new(1));
    let client_errors = Arc::new(AtomicU64::new(0));
    let successful_replies = Arc::new(AtomicU64::new(0));
    for cycle in 1..=options.cycles {
        event("phase_start", "load", cycle, 0.);
        let start = Instant::now();
        let end = start + Duration::from_secs_f64(options.load / options.cycles as f64);
        let mut clients = Vec::with_capacity(CLIENTS);
        for client in 0..CLIENTS {
            let (seq, errors, success) = (
                sequence.clone(),
                client_errors.clone(),
                successful_replies.clone(),
            );
            clients.push(thread::spawn(move || -> std::io::Result<()> {
                let mut s = connect(address)?;
                while Instant::now() < end {
                    let seq = seq.fetch_add(1, Ordering::Relaxed);
                    if seq > i32::MAX as u64 {
                        return Err(std::io::Error::other("sequence bound"));
                    }
                    let b = body(seq, ((seq + client as u64) % 4) as u8, 0);
                    send(&mut s, &b)?;
                    if reply(&mut s, &b)? == 0 {
                        inc(&success);
                    } else {
                        inc(&errors);
                    }
                }
                s.shutdown(std::net::Shutdown::Both)?;
                Ok(())
            }));
        }
        for client in clients {
            client.join().map_err(|_| "client panic")??;
        }
        event("phase_end", "load", cycle, start.elapsed().as_secs_f64());
        thread::sleep(Duration::from_millis(200));
    }
    event("phase_start", "pressure", 0, 0.);
    let pressure = Instant::now();
    quiesce(&foundation)?;
    // Reverse terminal publication with real ordered wire replies; Q=2 makes the
    // four synchronous dispatches explicitly reject overflowing destinations.
    for mode in [5u8, 1] {
        quiesce(&foundation)?;
        let mut s = connect(address)?;
        let count = if mode == 5 { 2 } else { 1 };
        let frames: Vec<_> = (0..count)
            .map(|_| {
                let seq = sequence.fetch_add(1, Ordering::Relaxed);
                body(seq, 0, mode)
            })
            .collect();
        for b in &frames {
            send(&mut s, b)?;
        }
        for b in &frames {
            let status = reply(&mut s, b)?;
            if mode == 1 && status == 0 {
                return Err("real IO error falsely succeeded".into());
            }
        }
    }
    quiesce(&foundation)?;
    for truncated in [2usize, 8] {
        let mut s = connect(address)?;
        if truncated == 2 {
            s.write_all(&[0, 0])?;
        } else {
            s.write_all(&(FRAME as i32).to_be_bytes())?;
            s.write_all(&[0; 8])?;
        }
        s.shutdown(std::net::Shutdown::Write)?;
        let mut bytes = [0; 24];
        if s.read(&mut bytes)? != 0 {
            return Err("partial frame received response".into());
        }
    }
    quiesce(&foundation)?;
    {
        use std::os::fd::AsRawFd;
        let mut s = connect(address)?;
        small_socket(s.as_raw_fd(), libc::SO_RCVBUF);
        let seq = sequence.fetch_add(1, Ordering::Relaxed);
        send(&mut s, &body(seq, 0, 2))?;
        thread::sleep(Duration::from_millis(250));
        let mut bytes = Vec::with_capacity(MIB as usize);
        s.read_to_end(&mut bytes)?;
        if bytes.is_empty() || bytes.len() >= MIB as usize {
            return Err("slow reader did not cause real partial write".into());
        }
    }
    quiesce(&foundation)?;
    {
        let mut s = connect(address)?;
        let seq = sequence.fetch_add(1, Ordering::Relaxed);
        stats.target_owners.store(0, Ordering::Release);
        stats.cancel_turn.store(0, Ordering::Release);
        for code in &stats.cancel_probe_errors {
            code.store(i32::MIN, Ordering::Release);
        }
        stats.cancel_probe_sequence.store(seq, Ordering::Release);
        stats.target_sequence.store(seq, Ordering::Release);
        send(&mut s, &body(seq, 0, 3))?;
        let mut b = [0; 24];
        if s.read(&mut b)? != 0 {
            return Err("cancelled request wrote a reply".into());
        }
        let end = Instant::now() + WAIT;
        while val(&stats.cancelled_terminal) < 2 && Instant::now() < end {
            thread::sleep(Duration::from_millis(1));
        }
        if val(&stats.cancelled_terminal) < 2 {
            return Err("cancelled accepted leaves did not terminate".into());
        }
    }
    let mut pressure_clients = Vec::with_capacity(4);
    for client in 0..4 {
        let seq = sequence.clone();
        pressure_clients.push(thread::spawn(move || -> std::io::Result<()> {
            let mut s = connect(address)?;
            for _ in 0..4 {
                let frames: Vec<_> = (0..PIPELINE)
                    .map(|_| body(seq.fetch_add(1, Ordering::Relaxed), (client % 2) as u8, 4))
                    .collect();
                for b in &frames {
                    send(&mut s, b)?;
                }
                for b in &frames {
                    match reply(&mut s, b) {
                        Ok(_) => {}
                        Err(e)
                            if matches!(
                                e.kind(),
                                std::io::ErrorKind::UnexpectedEof
                                    | std::io::ErrorKind::ConnectionReset
                                    | std::io::ErrorKind::BrokenPipe
                            ) =>
                        {
                            return Ok(());
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            Ok(())
        }));
    }
    for client in pressure_clients {
        client.join().map_err(|_| "pressure client panic")??;
    }
    event("phase_end", "pressure", 0, pressure.elapsed().as_secs_f64());
    // Stop while an accepted logical leaf still owns its planned buffers. This
    // artificial pre-IO delay does not claim to force a hung kernel syscall.
    quiesce(&foundation)?;
    let seq = sequence.fetch_add(1, Ordering::Relaxed);
    stats.target_owners.store(0, Ordering::Release);
    stats.cancel_turn.store(0, Ordering::Release);
    stats.target_sequence.store(seq, Ordering::Release);
    let shutdown_client = thread::spawn(move || -> std::io::Result<()> {
        let mut s = connect(address)?;
        send(&mut s, &body(seq, 0, 3))?;
        let mut b = [0; 24];
        let _ = s.read(&mut b)?;
        Ok(())
    });
    let until = Instant::now() + WAIT;
    while val(&stats.target_owners) != 3 && Instant::now() < until {
        thread::sleep(Duration::from_millis(1));
    }
    if val(&stats.target_owners) != 3 {
        return Err("shutdown workload not accepted".into());
    }
    event("phase_start", "drain", 0, 0.);
    let draining = Instant::now();
    foundation.close();
    drop(
        endpoints
            .lock()
            .unwrap()
            .iter_mut()
            .map(Option::take)
            .collect::<Vec<_>>(),
    );
    let report = foundation.drain(WAIT)?;
    shutdown_client
        .join()
        .map_err(|_| "shutdown client panic")??;
    event("phase_end", "drain", 0, draining.elapsed().as_secs_f64());
    let mut summaries: [Option<OwnerSummary>; 2] = std::array::from_fn(|_| None);
    for _ in 0..2 {
        let s = summary_rx.recv_timeout(WAIT)?;
        let index = s.shard;
        summaries[index] = Some(s);
    }
    let summaries = summaries.map(Option::unwrap);
    let memory:Vec<_>=Pool::ALL.into_iter().map(|p|{let s=foundation.memory().pool(p).snapshot();format!("{{\"pool\":{},\"bytes\":{},\"items\":{},\"high_bytes\":{},\"high_items\":{},\"limit_bytes\":{},\"limit_items\":{}}}",quote(&format!("{p:?}")),s.current.bytes,s.current.items,s.high_water.bytes,s.high_water.items,s.limit.bytes,s.limit.items)}).collect();
    let counts:Vec<_>=Count::ALL.into_iter().map(|c|{let s=foundation.counts().budget(c).snapshot();format!("{{\"count\":{},\"bytes\":{},\"items\":{},\"high_bytes\":{},\"high_items\":{},\"limit_items\":{}}}",quote(&format!("{c:?}")),s.current.bytes,s.current.items,s.high_water.bytes,s.high_water.items,s.limit.items)}).collect();
    let all_zero = Pool::ALL
        .into_iter()
        .all(|p| foundation.memory().pool(p).used() == Capacity::ZERO)
        && Count::ALL
            .into_iter()
            .all(|c| foundation.counts().budget(c).used() == Capacity::ZERO);
    let expected: [[u64; SLOTS]; 4] = [
        summaries[0].slots[0],
        summaries[0].slots[1],
        summaries[1].slots[0],
        summaries[1].slots[1],
    ];
    let expected_commands = [
        summaries[0].commands[0],
        summaries[0].commands[1],
        summaries[1].commands[0],
        summaries[1].commands[1],
    ];
    let life = foundation.snapshot();
    let ownership=report.owners.iter().map(|o|{
        let h=o.helpers.as_ref().expect("final joined helper observation");
        format!("{{\"shard\":{},\"thread\":{},\"driver\":{},\"helpers\":{{\"workers\":{},\"closed\":{},\"failed\":{},\"queued\":{},\"running\":{},\"outstanding\":{},\"queued_high_water\":{},\"running_high_water\":{},\"outstanding_high_water\":{},\"refusals\":{}}}}}",o.shard,quote(&format!("{:?}",o.thread)),quote(match o.driver{DriverMode::Native=>"native",DriverMode::Polling=>"polling"}),h.workers,h.closed,h.failed,h.queued,h.running,h.outstanding,h.queued_high_water,h.running_high_water,h.outstanding_high_water,h.refusals)
    }).collect::<Vec<_>>().join(",");
    let observations=summaries.iter().map(|s|{
        let h=report.owners.iter().find(|o|o.shard==s.shard).unwrap().helpers.as_ref().unwrap();
        format!("{{\"shard\":{},\"tasks_max\":{},\"helpers_workers\":{},\"helpers_running_max\":{},\"helpers_outstanding_max\":{},\"helpers_queued_max\":{},\"helpers_refusals\":{},\"cpu_running_max\":{},\"cpu_queued_max\":{},\"cpu_refusals\":{},\"io_jobs_max\":{},\"io_sync_max\":{},\"io_lane_running_max\":{},\"io_lane_queued_max\":{},\"mailbox_max\":{},\"mailbox_capacity\":{},\"mailbox_refusals\":{}}}",s.shard,s.owner.tasks_high_water,h.workers,h.running_high_water,h.outstanding_high_water,h.queued_high_water,h.refusals,s.cpu.running_high_water,s.cpu.queued_high_water,s.cpu.refusals,s.io.jobs.high_water.items,s.io.sync_jobs.high_water.items,s.io.lane_running_high_water,s.io.lane_queued_high_water,s.mailbox.high_water,s.mailbox.capacity,s.mailbox.refusals)
    }).collect::<Vec<_>>().join(",");
    let cancel_probe_errors = stats
        .cancel_probe_errors
        .each_ref()
        .map(|v| v.load(Ordering::Acquire));
    println!(
        "{{\"event\":\"cancellation_probe\",\"sequence\":{},\"owner_errors\":{:?},\"completed\":{}}}",
        val(&stats.cancel_probe_sequence),
        cancel_probe_errors,
        val(&stats.cancelled_completed)
    );
    let pass = all_zero
        && report.failure.is_none()
        && val(&successful_replies) > 0
        && val(&stats.rejected) > 0
        && val(&stats.io_errors) > 0
        && val(&stats.partial_header) == 1
        && val(&stats.partial_body) == 1
        && val(&stats.slow_deadline) == 1
        && val(&stats.cancelled_accepted) >= 1
        && val(&stats.target_owners) == 3
        && val(&stats.cancelled_completed) >= 2
        && cancel_probe_errors == [0, 0]
        && val(&stats.admitted) == val(&stats.terminal);
    println!(
        "{{\"event\":\"result\",\"pass\":{},\"all_zero\":{},\"diagnostic\":{},\"memory_mib\":{},\"scratch_path\":{},\"owners\":[{}],\"observations\":[{}],\"memory\":[{}],\"counts\":[{}],\"expected_slots\":{:?},\"expected_slot_commands\":{:?},\"lifecycle\":{{\"phase\":{},\"threads_joined\":{},\"runtimes_live\":{},\"admission_open\":{},\"runtime_ready\":{},\"owners_configured\":{},\"owners_initialized\":{},\"owners_finished\":{},\"failure_present\":{},\"drain_timeouts\":{}}},\"requests\":{},\"admitted\":{},\"terminal\":{},\"completed\":{},\"rejected\":{},\"operation_failed\":{},\"cpu_refused\":{},\"io_refused\":{},\"io_errors\":{},\"partial_header\":{},\"partial_body\":{},\"slow_deadline\":{},\"cancelled_accepted\":{},\"cancelled_completed\":{},\"cancelled_terminal\":{},\"wire_replies\":{},\"session_refused\":{},\"accepted_target_sequence\":{},\"accepted_target_owners\":{},\"successful_client_replies\":{},\"explicit_client_errors\":{}}}",
        pass,
        all_zero,
        options.diagnostic,
        options.memory,
        quote(&options.path.display().to_string()),
        ownership,
        observations,
        memory.join(","),
        counts.join(","),
        expected,
        expected_commands,
        quote(&format!("{:?}", life.phase)),
        life.threads_joined,
        life.runtimes_live,
        life.admission_open,
        life.runtime_ready,
        life.owners_configured,
        life.owners_initialized,
        life.owners_finished,
        life.failure_present,
        life.drain_timeouts,
        val(&stats.requests),
        val(&stats.admitted),
        val(&stats.terminal),
        val(&stats.completed),
        val(&stats.rejected),
        val(&stats.operation_failed),
        val(&stats.cpu_refused),
        val(&stats.io_refused),
        val(&stats.io_errors),
        val(&stats.partial_header),
        val(&stats.partial_body),
        val(&stats.slow_deadline),
        val(&stats.cancelled_accepted),
        val(&stats.cancelled_completed),
        val(&stats.cancelled_terminal),
        val(&stats.wire_replies),
        val(&stats.session_refused),
        val(&stats.target_sequence),
        val(&stats.target_owners),
        val(&successful_replies),
        val(&client_errors)
    );
    std::io::stdout().flush()?;
    if !pass {
        return Err("foundation qualification checks failed".into());
    }
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("foundation qualification: {e}");
        println!(
            "{{\"event\":\"failure\",\"error\":{}}}",
            quote(&e.to_string())
        );
        std::process::exit(1);
    }
}
