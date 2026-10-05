//! KAS-3 isolated execution experiment. No Kafka APIs or reusable broker engine.
use anyhow::{Context, Result, bail};
use async_channel::{Receiver, Sender};
use clap::{Parser, ValueEnum};
use event_listener::Event;
use futures_util::{FutureExt, future::LocalBoxFuture};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::HashSet,
    fs,
    io::{self, Read, Write},
    net::SocketAddr,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
enum Backend {
    Compio,
    Tokio,
}
#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
enum Driver {
    IoUring,
    Poll,
}
#[derive(Clone, Copy, Debug, Serialize, ValueEnum, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Scenario {
    Normal,
    CountSaturation,
    ByteSaturation,
    Oversized,
    Fairness,
    Slow,
    IoError,
    Disconnect,
    Shutdown,
    Idle,
    Light,
    All,
}
#[derive(Clone, Parser, Debug, Serialize)]
struct Args {
    #[arg(long, value_enum)]
    backend: Backend,
    #[arg(long, value_enum, default_value = "io-uring")]
    driver: Driver,
    #[arg(long, value_enum, default_value = "all")]
    scenario: Scenario,
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long)]
    output: Option<PathBuf>,
    #[arg(long, default_value_t = 8)]
    count_limit: usize,
    #[arg(long, default_value_t = 1048576)]
    byte_limit: usize,
    #[arg(long, default_value_t = 262144)]
    max_frame: usize,
    #[arg(long, default_value_t = 16)]
    max_connections: usize,
    #[arg(long, default_value_t = 128)]
    records: usize,
    #[arg(long, default_value_t = 1024)]
    frame_bytes: usize,
    #[arg(long, default_value_t = 30)]
    duration_seconds: u64,
    #[arg(long)]
    affinity: Option<String>,
}
fn now() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}
fn charge(n: usize) -> usize {
    2 * n + 64
} // body, readback scratch, bounded reply/header slack
#[derive(Default, Debug, Serialize, Clone)]
struct BudgetState {
    count: usize,
    bytes: usize,
    peak_count: usize,
    peak_bytes: usize,
    count_waits: usize,
    byte_waits: usize,
    acquired: usize,
    released: usize,
}
struct Budget {
    state: Mutex<BudgetState>,
    changed: Event,
    count_limit: usize,
    byte_limit: usize,
}
struct Lease {
    budget: Arc<Budget>,
    bytes: usize,
    parent: Option<Arc<Lease>>,
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut s = self.budget.state.lock().unwrap();
        s.count -= 1;
        s.bytes -= self.bytes;
        s.released += 1;
        drop(s);
        self.budget.changed.notify(usize::MAX);
    }
}
impl Budget {
    async fn acquire(self: &Arc<Self>, bytes: usize) -> Arc<Lease> {
        let mut counted = false;
        loop {
            let listener = self.changed.listen();
            {
                let mut s = self.state.lock().unwrap();
                if s.count < self.count_limit && s.bytes + bytes <= self.byte_limit {
                    s.count += 1;
                    s.bytes += bytes;
                    s.acquired += 1;
                    s.peak_count = s.peak_count.max(s.count);
                    s.peak_bytes = s.peak_bytes.max(s.bytes);
                    return Arc::new(Lease {
                        budget: self.clone(),
                        bytes,
                        parent: None,
                    });
                }
                if !counted {
                    if s.count >= self.count_limit {
                        s.count_waits += 1;
                    }
                    if s.bytes + bytes > self.byte_limit {
                        s.byte_waits += 1;
                    }
                    counted = true;
                }
            }
            listener.await;
        }
    }
    fn snapshot(&self) -> BudgetState {
        self.state.lock().unwrap().clone()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    partition: usize,
    sequence: u64,
    offset: u64,
    length: usize,
    owner: String,
    completed_ns: u128,
    error: Option<i32>,
}
#[derive(Default)]
struct Shared {
    records: Mutex<Vec<Record>>,
    oversized: AtomicUsize,
    gate_ready: AtomicUsize,
    active: AtomicUsize,
    peak_active: AtomicUsize,
    failed_replies: AtomicUsize,
    io_pending: AtomicUsize,
    disconnected: AtomicUsize,
    stopping: AtomicBool,
    heartbeat_stop: AtomicBool,
    heartbeat_max_delay_ns: [AtomicU64; 2],
    heartbeat_ticks: [AtomicUsize; 2],
}
struct Request {
    data: Vec<u8>,
    lease: Arc<Lease>,
    seq: u64,
    flags: u8,
    reply: Sender<Completion>,
}
struct Completion {
    status: u8,
    seq: u64,
    offset: u64,
    lease: Arc<Lease>,
}

// Runtime-dependent primitives only. No routing or partition state in adapters.
enum Socket {
    Compio(compio::net::TcpStream),
    Tokio(tokio::net::TcpStream),
}
impl Socket {
    async fn read(&mut self, n: usize) -> io::Result<Vec<u8>> {
        match self {
            Self::Compio(s) => {
                use compio::io::AsyncReadExt;
                let compio::BufResult(r, b) = s.read_exact(Vec::with_capacity(n)).await;
                r?;
                Ok(b)
            }
            Self::Tokio(s) => {
                use tokio::io::AsyncReadExt;
                let mut b = vec![0; n];
                s.read_exact(&mut b).await?;
                Ok(b)
            }
        }
    }
    async fn write(&mut self, b: Vec<u8>) -> io::Result<()> {
        match self {
            Self::Compio(s) => {
                use compio::io::AsyncWriteExt;
                s.write_all(b).await.0
            }
            Self::Tokio(s) => {
                use tokio::io::AsyncWriteExt;
                s.write_all(&b).await
            }
        }
    }
}
enum Listener {
    Compio(compio::net::TcpListener),
    Tokio(tokio::net::TcpListener),
}
impl Listener {
    async fn bind(backend: Backend) -> io::Result<Self> {
        Ok(match backend {
            Backend::Compio => Self::Compio(compio::net::TcpListener::bind("127.0.0.1:0").await?),
            Backend::Tokio => Self::Tokio(tokio::net::TcpListener::bind("127.0.0.1:0").await?),
        })
    }
    fn addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Compio(s) => s.local_addr(),
            Self::Tokio(s) => s.local_addr(),
        }
    }
    async fn accept(&self) -> io::Result<Socket> {
        Ok(match self {
            Self::Compio(s) => Socket::Compio(s.accept().await?.0),
            Self::Tokio(s) => Socket::Tokio(s.accept().await?.0),
        })
    }
}
fn spawn(
    backend: Backend,
    f: LocalBoxFuture<'static, Result<()>>,
) -> LocalBoxFuture<'static, Result<()>> {
    match backend {
        Backend::Compio => {
            let h = compio::runtime::spawn(f);
            async move {
                h.await
                    .map_err(|e| anyhow::anyhow!("local task panicked: {e:?}"))?
            }
            .boxed_local()
        }
        Backend::Tokio => {
            let h = tokio::task::spawn_local(f);
            async move { h.await.context("local task panicked")? }.boxed_local()
        }
    }
}
async fn yield_once() {
    let mut first = true;
    futures_util::future::poll_fn(move |cx| {
        if first {
            first = false;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    })
    .await;
}
async fn sleep(backend: Backend, d: Duration) {
    match backend {
        Backend::Compio => compio::time::sleep(d).await,
        Backend::Tokio => tokio::time::sleep(d).await,
    }
}
struct FileJob {
    part: usize,
    offset: u64,
    data: Vec<u8>,
    lease: Arc<Lease>,
    result: Sender<io::Result<Vec<u8>>>,
    start: Receiver<()>,
}
struct Offload {
    jobs: Sender<FileJob>,
    worker: Option<thread::JoinHandle<()>>,
}
impl Offload {
    fn new(paths: Vec<(usize, PathBuf)>, readonly: bool) -> Result<Self> {
        let (tx, rx) = async_channel::bounded::<FileJob>(2);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(4);
        let worker = thread::Builder::new()
            .name("bounded-file-offload".into())
            .spawn(move || {
                use std::os::unix::fs::FileExt;
                let files: io::Result<Vec<_>> = paths
                    .into_iter()
                    .map(|(id, p)| {
                        fs::OpenOptions::new()
                            .read(true)
                            .write(!(readonly && id == 1))
                            .open(p)
                            .map(|f| (id, f))
                    })
                    .collect();
                let files = match files {
                    Ok(f) => {
                        let _ = ready_tx.send(Ok(()));
                        f
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e));
                        return;
                    }
                };
                while let Ok(job) = rx.recv_blocking() {
                    // Bounded submission handshake lets diagnostic first poll observe Pending.
                    // The immutable job/lease is already owned by this worker.
                    let _ = job.start.recv_blocking();
                    let f = &files.iter().find(|(id, _)| *id == job.part).unwrap().1;
                    let outcome = (|| {
                        f.write_all_at(&job.data, job.offset)?;
                        f.sync_all()?;
                        let mut readback = vec![0; job.data.len()];
                        f.read_exact_at(&mut readback, job.offset)?;
                        if readback != job.data {
                            return Err(io::Error::other("file readback mismatch"));
                        }
                        Ok(job.data)
                    })();
                    // Lease moves with kernel-owned buffer job and survives receiver loss.
                    let _ = job.result.send_blocking(outcome);
                    drop(job.lease);
                }
            })?;
        ready_rx.recv().context("file worker startup")??;
        Ok(Self {
            jobs: tx,
            worker: Some(worker),
        })
    }
    fn finish(mut self) -> Result<()> {
        self.jobs.close();
        self.worker
            .take()
            .unwrap()
            .join()
            .map_err(|_| anyhow::anyhow!("file worker panic"))
    }
}
// A once-polled pending native/offload future stays pinned and owned while gated.
// Gate completion never cancels it; lease remains with owner and/or offload job.
async fn retain_pending<F: std::future::Future>(
    future: F,
    gate: Option<(&Receiver<()>, &Shared)>,
    start: Option<Sender<()>>,
) -> F::Output {
    futures_util::pin_mut!(future);
    if let Some((gate, shared)) = gate {
        let completed = futures_util::future::poll_fn(|cx| match future.as_mut().poll(cx) {
            std::task::Poll::Ready(v) => std::task::Poll::Ready(Some(v)),
            std::task::Poll::Pending => std::task::Poll::Ready(None),
        })
        .await;
        shared.gate_ready.fetch_add(1, Ordering::SeqCst);
        if completed.is_none() {
            shared.io_pending.fetch_add(1, Ordering::SeqCst);
        }
        if let Some(start) = &start {
            let _ = start.try_send(());
        }
        let _ = gate.recv().await; // fixture closes only after releasing; always drain even gate closure
        if let Some(v) = completed {
            return v;
        }
    }
    if gate.is_none() {
        if let Some(start) = start {
            let _ = start.try_send(());
        }
    }
    future.await
}
impl Drop for Offload {
    fn drop(&mut self) {
        self.jobs.close();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
enum Storage {
    Compio(compio::fs::File),
    Tokio(Sender<FileJob>),
}
impl Storage {
    async fn append(
        &mut self,
        part: usize,
        data: Vec<u8>,
        offset: u64,
        lease: Arc<Lease>,
        gate: Option<(&Receiver<()>, &Shared)>,
    ) -> io::Result<Vec<u8>> {
        match self {
            Self::Compio(f) => {
                use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};
                // Do not select/abort/drop this future. All local tasks drain before runtime exits.
                let compio::BufResult(r, data) =
                    retain_pending(f.write_all_at(data, offset), gate, None).await;
                r?;
                f.sync_all().await?;
                let compio::BufResult(r, check) = f
                    .read_exact_at(Vec::with_capacity(data.len()), offset)
                    .await;
                r?;
                for (a, b) in check.chunks(65536).zip(data.chunks(65536)) {
                    if a != b {
                        return Err(io::Error::other("file readback mismatch"));
                    }
                    yield_once().await;
                }
                drop(lease);
                Ok(data)
            }
            Self::Tokio(tx) => {
                let (rtx, rrx) = async_channel::bounded(1);
                let (start_tx, start_rx) = async_channel::bounded(1);
                tx.send(FileJob {
                    part,
                    offset,
                    data,
                    lease,
                    result: rtx,
                    start: start_rx,
                })
                .await
                .map_err(|_| io::Error::other("file worker closed"))?;
                retain_pending(rrx.recv(), gate, Some(start_tx))
                    .await
                    .map_err(|_| io::Error::other("file completion closed"))?
            }
        }
    }
}
struct Partition {
    identity: usize,
    owner: thread::ThreadId,
    tail: u64,
    records: usize,
    _local: Rc<()>,
}
async fn partition_worker(
    mut store: Storage,
    part: usize,
    rx: Receiver<Request>,
    gate: Receiver<()>,
    shared: Arc<Shared>,
) -> Result<()> {
    let state = Rc::new(RefCell::new(Partition {
        identity: part,
        owner: thread::current().id(),
        tail: 0,
        records: 0,
        _local: Rc::new(()),
    }));
    while let Ok(req) = rx.recv().await {
        let offset = {
            let s = state.borrow();
            assert_eq!(s.owner, thread::current().id());
            assert_eq!(s.identity, part);
            s.tail
        };
        let len = req.data.len();
        let result = store
            .append(
                part,
                req.data,
                offset,
                req.lease.clone(),
                if req.flags & 2 != 0 {
                    Some((&gate, &shared))
                } else {
                    None
                },
            )
            .await;
        let error = result
            .as_ref()
            .err()
            .map(|e| e.raw_os_error().unwrap_or(-1));
        if result.is_ok() {
            let mut s = state.borrow_mut();
            s.tail += len as u64;
            s.records += 1;
        }
        shared.records.lock().unwrap().push(Record {
            partition: part,
            sequence: req.seq,
            offset,
            length: len,
            owner: format!("{:?}", thread::current().id()),
            completed_ns: now(),
            error,
        });
        if req.flags & 1 != 0 {
            shared.gate_ready.fetch_add(1, Ordering::SeqCst);
            gate.recv()
                .await
                .context("gate must be released while draining")?;
        }
        drop(result); // readback and append buffers freed before transfer of credit
        // Even disconnected ingress remains alive through actual completion. Completion owns lease.
        let _ = req
            .reply
            .send(Completion {
                status: u8::from(error.is_some()),
                seq: req.seq,
                offset,
                lease: req.lease,
            })
            .await;
    }
    Ok(())
}
async fn connection(
    mut socket: Socket,
    args: Args,
    routes: Vec<Sender<Request>>,
    budget: Arc<Budget>,
    part_budgets: Vec<Arc<Budget>>,
    shared: Arc<Shared>,
) -> Result<()> {
    let active = shared.active.fetch_add(1, Ordering::SeqCst) + 1;
    shared.peak_active.fetch_max(active, Ordering::SeqCst);
    struct Active(Arc<Shared>);
    impl Drop for Active {
        fn drop(&mut self) {
            self.0.active.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let _active = Active(shared.clone());
    loop {
        let header = match socket.read(4).await {
            Ok(h) => h,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                ) =>
            {
                break;
            }
            Err(e) => return Err(e.into()),
        };
        let len = u32::from_be_bytes(header.try_into().unwrap()) as usize;
        if len < 10 || len > args.max_frame || charge(len) > args.byte_limit {
            shared.oversized.fetch_add(1, Ordering::SeqCst);
            break;
        }
        let mut data = match socket.read(10).await {
            Ok(d) => d,
            Err(_) => break,
        };
        let part = data[0] as usize;
        if part >= 4 {
            break;
        }
        let flags = data[1];
        let seq = u64::from_be_bytes(data[2..10].try_into().unwrap());
        let part_lease = part_budgets[part].acquire(0).await;
        let mut lease = budget.acquire(charge(len)).await;
        Arc::get_mut(&mut lease).unwrap().parent = Some(part_lease);
        let tail = match socket.read(len - 10).await {
            Ok(d) => d,
            Err(_) => break,
        };
        data.extend(tail);
        let (tx, rx) = async_channel::bounded(1);
        routes[part]
            .send(Request {
                data,
                lease,
                seq,
                flags,
                reply: tx,
            })
            .await
            .context("route closed before ingress drained")?;
        let completion = rx.recv().await.context("owner dropped completion")?;
        let mut reply = Vec::with_capacity(17);
        reply.push(completion.status);
        reply.extend(completion.seq.to_be_bytes());
        reply.extend(completion.offset.to_be_bytes());
        if socket.write(reply).await.is_err() {
            shared.failed_replies.fetch_add(1, Ordering::SeqCst);
            break;
        }
        drop(completion.lease); // response IO has actually completed
        if shared.stopping.load(Ordering::SeqCst) {
            break;
        }
    }
    Ok(())
}
struct ShardConfig {
    args: Args,
    shard: usize,
    connections: usize,
    routes: Vec<Sender<Request>>,
    owned: Vec<(usize, Receiver<Request>)>,
    gates: Receiver<()>,
    budget: Arc<Budget>,
    part_budgets: Vec<Arc<Budget>>,
    shared: Arc<Shared>,
    stop: Receiver<()>,
    ready: std::sync::mpsc::SyncSender<Result<(SocketAddr, String)>>,
}
fn shard(mut cfg: ShardConfig) -> Result<()> {
    if let Some(text) = &cfg.args.affinity {
        let cpus: Vec<usize> = text
            .split(',')
            .map(str::parse)
            .collect::<std::result::Result<_, _>>()?;
        let cpu = cpus[cfg.shard];
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(cpu, &mut set);
            if libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) != 0 {
                return Err(io::Error::last_os_error().into());
            }
        }
    }
    let paths: Vec<_> = cfg
        .owned
        .iter()
        .map(|(p, _)| (*p, cfg.args.data_dir.join(format!("partition-{p}.log"))))
        .collect();
    let offload = if matches!(cfg.args.backend, Backend::Tokio) {
        Some(Offload::new(paths, cfg.args.scenario == Scenario::IoError)?)
    } else {
        None
    };
    let jobs = offload.as_ref().map(|o| o.jobs.clone());
    let backend = cfg.args.backend;
    let selected_driver = cfg.args.driver;
    let run = async move {
        let mut handles = Vec::with_capacity(2 + cfg.connections);
        let mut stores = vec![];
        for (p, rx) in cfg.owned.drain(..) {
            let store = match backend {
                Backend::Tokio => Storage::Tokio(jobs.clone().unwrap()),
                Backend::Compio => {
                    let path = cfg.args.data_dir.join(format!("partition-{p}.log"));
                    let f = compio::fs::OpenOptions::new()
                        .read(true)
                        .write(!(cfg.args.scenario == Scenario::IoError && p == 1))
                        .open(path)
                        .await?;
                    Storage::Compio(f)
                }
            };
            stores.push((store, p, rx));
        }
        let listener = if cfg.shard == 0 {
            Some(Listener::bind(backend).await?)
        } else {
            None
        };
        for (store, p, rx) in stores {
            handles.push(spawn(
                backend,
                partition_worker(store, p, rx, cfg.gates.clone(), cfg.shared.clone()).boxed_local(),
            ));
        }
        let timer_shared = cfg.shared.clone();
        let timer_shard = cfg.shard;
        let timer = spawn(
            backend,
            async move {
                while !timer_shared.heartbeat_stop.load(Ordering::SeqCst) {
                    let expected = Instant::now() + Duration::from_millis(10);
                    sleep(backend, Duration::from_millis(10)).await;
                    let delay = Instant::now()
                        .saturating_duration_since(expected)
                        .as_nanos()
                        .min(u64::MAX as u128) as u64;
                    timer_shared.heartbeat_max_delay_ns[timer_shard]
                        .fetch_max(delay, Ordering::SeqCst);
                    timer_shared.heartbeat_ticks[timer_shard].fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            }
            .boxed_local(),
        );
        let actual = match backend {
            Backend::Compio => format!(
                "compio/{:?}",
                compio::runtime::Runtime::current().driver_type()
            ),
            Backend::Tokio => "tokio/current_thread+LocalSet/bounded_std_file_worker".into(),
        };
        if cfg.shard != 0 {
            cfg.ready
                .send(Ok(("127.0.0.1:0".parse().unwrap(), actual.clone())))
                .map_err(|_| anyhow::anyhow!("fixture readiness receiver closed"))?;
        }
        if cfg.shard == 0 {
            let listener = listener.unwrap();
            let actual = match backend {
                Backend::Compio => format!(
                    "compio/{:?}",
                    compio::runtime::Runtime::current().driver_type()
                ),
                Backend::Tokio => "tokio/current_thread+LocalSet/bounded_std_file_worker".into(),
            };
            cfg.ready
                .send(Ok((listener.addr()?, actual)))
                .map_err(|_| anyhow::anyhow!("fixture readiness receiver closed"))?;
            let mut errors = vec![];
            for _ in 0..cfg.connections {
                let accepting = listener.accept().boxed_local();
                let stopping = cfg.stop.recv().boxed_local();
                let socket = match futures_util::future::select(accepting, stopping).await {
                    futures_util::future::Either::Left((Ok(s), _)) => s,
                    futures_util::future::Either::Left((Err(e), _)) => {
                        errors.push(e.to_string());
                        break;
                    }
                    futures_util::future::Either::Right(_) => break,
                };
                handles.push(spawn(
                    backend,
                    connection(
                        socket,
                        cfg.args.clone(),
                        cfg.routes.clone(),
                        cfg.budget.clone(),
                        cfg.part_budgets.clone(),
                        cfg.shared.clone(),
                    )
                    .boxed_local(),
                ));
            }
            // Join ingress first. Never cancel an owner with an operation outstanding.
            if cfg.args.scenario == Scenario::Idle {
                sleep(backend, Duration::from_secs(cfg.args.duration_seconds)).await;
            }
            for h in handles.drain(2..) {
                if let Err(e) = h.await {
                    errors.push(e.to_string());
                }
            }
            for tx in &cfg.routes {
                tx.close();
            }
            for h in handles.drain(..) {
                if let Err(e) = h.await {
                    errors.push(e.to_string());
                }
            }
            if !errors.is_empty() {
                cfg.shared.heartbeat_stop.store(true, Ordering::SeqCst);
                let _ = timer.await;
                bail!("drained shard failures: {}", errors.join("; "));
            }
        }
        drop(cfg.routes);
        let mut errors = vec![];
        for h in handles {
            if let Err(e) = h.await {
                errors.push(e.to_string());
            }
        }
        if let Err(e) = timer.await {
            errors.push(e.to_string());
        }
        if !errors.is_empty() {
            bail!("drained owner failures: {}", errors.join("; "));
        }
        Ok(())
    };
    let result = match backend {
        Backend::Compio => {
            let mut driver = compio::driver::ProactorBuilder::new();
            driver
                .driver_type(match selected_driver {
                    Driver::IoUring => compio::driver::DriverType::IoUring,
                    Driver::Poll => compio::driver::DriverType::Poll,
                })
                .thread_pool_limit(1);
            let runtime = compio::runtime::Runtime::builder()
                .with_proactor(driver)
                .build()?;
            let expected = match selected_driver {
                Driver::IoUring => compio::driver::DriverType::IoUring,
                Driver::Poll => compio::driver::DriverType::Poll,
            };
            if runtime.driver_type() != expected {
                bail!(
                    "requested driver {expected:?} unavailable: actual {:?}",
                    runtime.driver_type()
                );
            }
            runtime.block_on(run)
        }
        Backend::Tokio => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            tokio::task::LocalSet::new().block_on(&rt, run)
        }
    };
    if let Some(o) = offload {
        o.finish()?;
    }
    result
}
#[derive(Clone)]
struct Flow {
    part: usize,
    first: u64,
    count: usize,
    size: usize,
    gated: bool,
    disconnect: bool,
    delay_ms: u64,
    half_close: bool,
    gap_ms: u64,
    pending_io_gate: bool,
    held_before_send: usize,
    gate_before_send: bool,
}
#[derive(Debug, Serialize)]
struct ClientResult {
    replies: usize,
    error_replies: usize,
    sequences: Vec<u64>,
    offsets: Vec<(usize, u64, u64, u8)>,
    latencies_ms: Vec<f64>,
    error: Option<String>,
}
fn frame(part: usize, seq: u64, size: usize, gated: bool) -> Vec<u8> {
    let mut b = vec![0; size];
    b[0] = part as u8;
    b[1] = u8::from(gated);
    b[2..10].copy_from_slice(&seq.to_be_bytes());
    for (i, v) in b.iter_mut().enumerate().skip(10) {
        *v = ((seq.wrapping_mul(17) + i as u64 * 13) % 251) as u8;
    }
    b
}
fn client(addr: SocketAddr, flow: Flow, shared: Arc<Shared>, pool: Arc<Budget>) -> ClientResult {
    let mut result = ClientResult {
        replies: 0,
        error_replies: 0,
        sequences: vec![],
        offsets: vec![],
        latencies_ms: vec![],
        error: None,
    };
    let work = (|| -> Result<()> {
        let mut s = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(20))?;
        s.set_nodelay(true)?;
        s.set_read_timeout(Some(Duration::from_secs(60)))?;
        s.set_write_timeout(Some(Duration::from_secs(60)))?;
        thread::sleep(Duration::from_millis(flow.delay_ms));
        if flow.gate_before_send && !wait_until(|| shared.gate_ready.load(Ordering::SeqCst) > 0) {
            bail!("fixture gate prerequisite absent");
        }
        if flow.held_before_send > 0
            && !wait_until(|| pool.snapshot().count >= flow.held_before_send)
        {
            bail!("fixture held-credit prerequisite absent");
        }
        for i in 0..flow.count {
            let seq = flow.first + i as u64;
            let mut b = frame(
                flow.part,
                seq,
                flow.size,
                flow.gated && !flow.pending_io_gate,
            );
            if flow.pending_io_gate {
                b[1] = 2;
            }
            let start = Instant::now();
            s.write_all(&(b.len() as u32).to_be_bytes())?;
            s.write_all(&b)?;
            if flow.disconnect {
                if !wait_until(|| shared.io_pending.load(Ordering::SeqCst) > 0) {
                    bail!("no pending IO before disconnect");
                }
                // Abortive close is real client loss; accepted unacknowledged append may remain stored.
                unsafe {
                    use std::os::fd::AsRawFd;
                    let linger = libc::linger {
                        l_onoff: 1,
                        l_linger: 0,
                    };
                    if libc::setsockopt(
                        s.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_LINGER,
                        (&linger as *const libc::linger).cast(),
                        std::mem::size_of_val(&linger) as libc::socklen_t,
                    ) != 0
                    {
                        return Err(io::Error::last_os_error().into());
                    }
                }
                drop(s);
                shared.disconnected.fetch_add(1, Ordering::SeqCst);
                return Ok(());
            }
            if flow.half_close {
                s.shutdown(std::net::Shutdown::Write)?;
            }
            let mut ack = [0; 17];
            s.read_exact(&mut ack)?;
            if u64::from_be_bytes(ack[1..9].try_into().unwrap()) != seq {
                bail!("wrong reply correlation");
            }
            result
                .latencies_ms
                .push(start.elapsed().as_secs_f64() * 1000.0);
            result.replies += 1;
            result.error_replies += usize::from(ack[0] != 0);
            result.sequences.push(seq);
            result.offsets.push((
                flow.part,
                seq,
                u64::from_be_bytes(ack[9..17].try_into().unwrap()),
                ack[0],
            ));
            thread::sleep(Duration::from_millis(flow.gap_ms));
        }
        Ok(())
    })();
    if let Err(e) = work {
        result.error = Some(e.to_string());
    }
    result
}
#[derive(Serialize)]
struct PhaseResult {
    scenario: Scenario,
    backend_actual: String,
    start_unix_ns: u128,
    end_unix_ns: u128,
    elapsed_seconds: f64,
    production_start_unix_ns: u128,
    production_end_unix_ns: u128,
    pass: bool,
    checks: std::collections::BTreeMap<String, bool>,
    budget: BudgetState,
    partition_budgets: Vec<BudgetState>,
    observed_before_release: BudgetState,
    record_count: usize,
    file_verified_records: usize,
    file_bytes: u64,
    file_sha256: Vec<String>,
    partition_owners: Vec<String>,
    ordered: bool,
    peak_connection_tasks: usize,
    oversized_rejections: usize,
    failed_reply_writes: usize,
    pending_io_future_observed: usize,
    disconnected_clients: usize,
    timer_10ms_max_delay_ms: Vec<f64>,
    timer_ticks: Vec<usize>,
    owner_max_service_gap_ms: Vec<f64>,
    cold_completion_ms: Option<f64>,
    acknowledged: usize,
    error_acknowledgements: usize,
    client_errors: Vec<String>,
    ack_latency_ms: serde_json::Value,
    shutdown_started_unix_ns: Option<u128>,
    shutdown_finished_unix_ns: u128,
    note: String,
}
// Supervises every fixture exit path, including startup/client errors. It never aborts
// admitted owner tasks. Empty accept can be stopped; routes and gates wake waiters.
struct FixtureGuard {
    owners: Vec<thread::JoinHandle<Result<()>>>,
    clients: Vec<thread::JoinHandle<ClientResult>>,
    routes: Vec<Sender<Request>>,
    stop: Sender<()>,
    gates: Sender<()>,
    shared: Arc<Shared>,
}
impl Drop for FixtureGuard {
    fn drop(&mut self) {
        self.shared.heartbeat_stop.store(true, Ordering::SeqCst);
        self.shared.stopping.store(true, Ordering::SeqCst);
        let _ = self.stop.try_send(());
        self.gates.close();
        for route in &self.routes {
            route.close();
        }
        for client in self.clients.drain(..) {
            let _ = client.join();
        }
        for owner in self.owners.drain(..) {
            let _ = owner.join();
        }
    }
}
fn wait_until(mut f: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if f() {
            return true;
        }
        thread::sleep(Duration::from_millis(2));
    }
    false
}
fn budget(count: usize, bytes: usize) -> Arc<Budget> {
    Arc::new(Budget {
        state: Mutex::new(BudgetState::default()),
        changed: Event::new(),
        count_limit: count,
        byte_limit: bytes,
    })
}
fn fixture(mut args: Args, scenario: Scenario) -> Result<PhaseResult> {
    args.scenario = scenario;
    args.data_dir = args.data_dir.join(format!("{scenario:?}").to_lowercase());
    fs::create_dir(&args.data_dir).context("each scenario requires a new directory")?;
    for p in 0..4 {
        fs::File::create_new(args.data_dir.join(format!("partition-{p}.log")))?;
    }
    if scenario == Scenario::ByteSaturation && charge(args.max_frame) > args.byte_limit {
        bail!("byte-saturation frame exceeds admission capacity");
    }
    if matches!(scenario, Scenario::Normal | Scenario::Light)
        && (args.records as u64) * (args.frame_bytes as u64) > 64 * 1024 * 1024
    {
        bail!("fixture disk payload capped at64MiB");
    }
    if scenario == Scenario::CountSaturation
        && args.count_limit * charge(args.frame_bytes) > args.byte_limit
    {
        bail!("count-saturation requires enough byte credit to reach count limit");
    }
    if scenario == Scenario::ByteSaturation && 2 * charge(args.max_frame) <= args.byte_limit {
        bail!("byte-saturation requires two maximum frames to exceed byte limit");
    }
    if scenario == Scenario::Fairness
        && (args.count_limit < 4 || 4 * charge(args.frame_bytes) > args.byte_limit)
    {
        bail!("fairness requires three hot credits plus one cold credit");
    }
    let start = Instant::now();
    let start_ns = now();
    let shared = Arc::new(Shared::default());
    let budget = budget(args.count_limit, args.byte_limit);
    // Each partition retains at most three admitted requests, including queued/IO/reply.
    let parts: Vec<_> = (0..4).map(|_| self::budget(3, args.byte_limit)).collect();
    let mut flows = vec![];
    let mut gated = 0usize;
    match scenario {
        Scenario::Normal | Scenario::Light => {
            for p in 0..4 {
                flows.push(Flow {
                    part: p,
                    first: p as u64 * args.records as u64,
                    count: args.records / 4,
                    size: args.frame_bytes,
                    gated: false,
                    disconnect: false,
                    delay_ms: 0,
                    half_close: false,
                    gap_ms: 0,
                    pending_io_gate: false,
                    held_before_send: 0,
                    gate_before_send: false,
                });
            }
        }
        Scenario::CountSaturation => {
            for i in 0..args.count_limit {
                flows.push(Flow {
                    part: i % 4,
                    first: i as u64,
                    count: 1,
                    size: args.frame_bytes,
                    gated: true,
                    disconnect: false,
                    delay_ms: 0,
                    half_close: false,
                    gap_ms: 0,
                    pending_io_gate: false,
                    held_before_send: 0,
                    gate_before_send: false,
                });
            }
            gated = args.count_limit;
            flows.push(Flow {
                part: 0,
                first: 100,
                count: 1,
                size: args.frame_bytes,
                gated: false,
                disconnect: false,
                delay_ms: 100,
                half_close: false,
                gap_ms: 0,
                pending_io_gate: false,
                held_before_send: 0,
                gate_before_send: false,
            });
        }
        Scenario::ByteSaturation => {
            let size = args.max_frame;
            for i in 0..2 {
                flows.push(Flow {
                    part: i,
                    first: i as u64,
                    count: 1,
                    size,
                    gated: i == 0,
                    disconnect: false,
                    delay_ms: if i == 0 { 0 } else { 100 },
                    half_close: false,
                    gap_ms: 0,
                    pending_io_gate: false,
                    held_before_send: 0,
                    gate_before_send: false,
                });
            }
            gated = 1;
        }
        Scenario::Fairness => {
            for i in 0..4 {
                flows.push(Flow {
                    part: 0,
                    first: i,
                    count: 1,
                    size: args.frame_bytes,
                    gated: i < 3,
                    disconnect: false,
                    delay_ms: if i < 3 { 0 } else { 30 },
                    half_close: false,
                    gap_ms: 0,
                    pending_io_gate: false,
                    held_before_send: 0,
                    gate_before_send: false,
                });
            }
            gated = 3;
            flows.push(Flow {
                part: 2,
                first: 100,
                count: 1,
                size: args.frame_bytes,
                gated: false,
                disconnect: false,
                delay_ms: 50,
                half_close: false,
                gap_ms: 0,
                pending_io_gate: false,
                held_before_send: 0,
                gate_before_send: false,
            });
        }
        Scenario::Slow | Scenario::Disconnect | Scenario::Shutdown => {
            let n = if scenario == Scenario::Shutdown { 8 } else { 1 };
            for i in 0..n {
                flows.push(Flow {
                    part: i % 4,
                    first: i as u64,
                    count: 1,
                    size: args.frame_bytes,
                    gated: true,
                    disconnect: scenario == Scenario::Disconnect,
                    delay_ms: 0,
                    half_close: scenario == Scenario::Shutdown,
                    gap_ms: 0,
                    pending_io_gate: true,
                    held_before_send: 0,
                    gate_before_send: false,
                });
            }
            gated = n;
        }
        Scenario::IoError => {
            flows.push(Flow {
                part: 1,
                first: 1,
                count: 1,
                size: args.frame_bytes,
                gated: false,
                disconnect: false,
                delay_ms: 0,
                half_close: false,
                gap_ms: 0,
                pending_io_gate: false,
                held_before_send: 0,
                gate_before_send: false,
            });
            flows.push(Flow {
                part: 0,
                first: 100,
                count: 1,
                size: args.frame_bytes,
                gated: false,
                disconnect: false,
                delay_ms: 0,
                half_close: false,
                gap_ms: 0,
                pending_io_gate: false,
                held_before_send: 0,
                gate_before_send: false,
            });
        }
        Scenario::Oversized | Scenario::Idle => {}
        Scenario::All => unreachable!(),
    }
    match scenario {
        Scenario::CountSaturation => {
            flows.last_mut().unwrap().held_before_send = args.count_limit;
        }
        Scenario::ByteSaturation => {
            flows[1].gate_before_send = true;
        }
        Scenario::Fairness => {
            flows.last_mut().unwrap().gate_before_send = true;
        }
        _ => {}
    }
    if scenario == Scenario::Light {
        for f in &mut flows {
            f.gap_ms = args.duration_seconds * 1000 / f.count as u64;
        }
    }
    let expected = flows.clone();
    let connections = if scenario == Scenario::Oversized {
        1
    } else {
        flows.len()
    };
    if connections > args.max_connections {
        bail!("scenario needs {connections} bounded connections; increase --max-connections");
    }
    let mut senders = vec![];
    let mut receivers = vec![];
    for _ in 0..4 {
        let (tx, rx) = async_channel::bounded::<Request>(3);
        senders.push(tx);
        receivers.push(Some(rx));
    }
    let (stop_tx, stop_rx) = async_channel::bounded::<()>(1);
    let (gtx, grx) = async_channel::bounded::<()>(args.max_connections);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(4);
    let mut owners = vec![];
    for shard_id in 0..2 {
        let cfg = ShardConfig {
            args: args.clone(),
            shard: shard_id,
            connections,
            routes: senders.clone(),
            owned: (0..4)
                .filter(|p| p % 2 == shard_id)
                .map(|p| (p, receivers[p].take().unwrap()))
                .collect(),
            gates: grx.clone(),
            budget: budget.clone(),
            part_budgets: parts.clone(),
            shared: shared.clone(),
            stop: stop_rx.clone(),
            ready: ready_tx.clone(),
        };
        owners.push(
            thread::Builder::new()
                .name(format!("shard-{shard_id}"))
                .spawn(move || {
                    let report = cfg.ready.clone();
                    let r = shard(cfg);
                    if let Err(e) = &r {
                        let _ = report.send(Err(anyhow::anyhow!("{e:#}")));
                    }
                    r
                })?,
        );
    }
    let mut guard = FixtureGuard {
        owners,
        clients: vec![],
        routes: senders.clone(),
        stop: stop_tx.clone(),
        gates: gtx.clone(),
        shared: shared.clone(),
    };
    drop(ready_tx);
    let startup = (|| -> Result<(SocketAddr, String)> {
        let mut address = None;
        let mut actuals = vec![];
        for _ in 0..2 {
            let (a, b) = ready_rx
                .recv_timeout(Duration::from_secs(30))
                .context("shard startup failed or timed out")??;
            if a.port() != 0 {
                address = Some(a);
            }
            actuals.push(b);
        }
        if actuals[0] != actuals[1] {
            bail!("shard drivers differ");
        }
        Ok((
            address.context("ingress address absent")?,
            actuals.remove(0),
        ))
    })();
    let (addr, actual) = match startup {
        Ok(s) => s,
        Err(e) => {
            let _ = stop_tx.try_send(());
            for tx in &senders {
                tx.close();
            }
            gtx.close();
            return Err(e);
        }
    };
    let production_start = now();
    let mut oversized_ok = false;
    if scenario == Scenario::Idle {
        // Runtime awaits no operations only until shutdown? Owners await their empty bounded queues.
        thread::sleep(Duration::from_secs(args.duration_seconds));
        for tx in &senders {
            tx.close();
        }
    } else if scenario == Scenario::Oversized {
        let mut s = std::net::TcpStream::connect(addr)?;
        s.set_read_timeout(Some(Duration::from_secs(30)))?;
        s.write_all(&((args.max_frame + 1) as u32).to_be_bytes())?;
        let mut one = [0; 1];
        oversized_ok = s.read(&mut one)? == 0;
    } else {
        for flow in flows {
            let shared = shared.clone();
            let pool = budget.clone();
            guard
                .clients
                .push(thread::spawn(move || client(addr, flow, shared, pool)));
        }
    }
    let mut checks = std::collections::BTreeMap::new();
    let mut observed = budget.snapshot();
    let mut shutdown_started = None;
    if gated > 0 {
        let ready = wait_until(|| shared.gate_ready.load(Ordering::SeqCst) > 0);
        checks.insert("operation_future_reached_gate".into(), ready);
        match scenario {
            Scenario::CountSaturation => {
                checks.insert(
                    "count_saturated_and_blocked".into(),
                    wait_until(|| {
                        let s = budget.snapshot();
                        s.count == args.count_limit && s.count_waits > 0
                    }),
                );
            }
            Scenario::ByteSaturation => {
                checks.insert(
                    "bytes_saturated_and_blocked".into(),
                    wait_until(|| budget.snapshot().byte_waits > 0),
                );
            }
            Scenario::Fairness => {
                checks.insert(
                    "cold_same_owner_progress_before_hot_release".into(),
                    wait_until(|| {
                        shared
                            .records
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|r| r.partition == 2 && r.error.is_none())
                    }),
                );
                checks.insert(
                    "hot_partition_admission_bounded".into(),
                    wait_until(|| parts[0].snapshot().count == 3),
                );
            }
            Scenario::Shutdown => {
                checks.insert(
                    "shutdown_has_pressure".into(),
                    wait_until(|| budget.snapshot().count == args.count_limit),
                );
                shutdown_started = Some(now());
                shared.stopping.store(true, Ordering::SeqCst);
                let _ = stop_tx.try_send(());
            }
            _ => {}
        }
        if scenario == Scenario::Disconnect {
            checks.insert(
                "disconnect_while_io_future_retained".into(),
                wait_until(|| shared.disconnected.load(Ordering::SeqCst) == 1),
            );
        }
        if matches!(
            scenario,
            Scenario::Slow | Scenario::Disconnect | Scenario::Shutdown
        ) {
            checks.insert(
                "real_io_future_was_pending".into(),
                shared.io_pending.load(Ordering::SeqCst) > 0,
            );
        }
        thread::sleep(Duration::from_millis(100));
        observed = budget.snapshot();
        checks.insert(
            "completion_buffers_still_charged".into(),
            observed.count > 0 && observed.bytes > 0,
        );
        // Release after evidence captured. No task/future is cancelled on client disconnect or shutdown.
        for _ in 0..gated {
            gtx.send_blocking(())?;
        }
    }
    let mut results = vec![];
    let mut failures = vec![];
    while let Some(h) = guard.clients.pop() {
        match h.join() {
            Ok(r) => results.push(r),
            Err(_) => failures.push("client thread panic".into()),
        };
    }
    let production_end = now();
    shared.heartbeat_stop.store(true, Ordering::SeqCst);
    // EOF/half-close drains ingress, then closes routes; owners complete every IO/reply before runtime exit.
    drop(senders);
    for h in guard.owners.drain(..) {
        match h.join() {
            Ok(Ok(())) => {}
            Ok(Err(e)) => failures.push(format!("{e:#}")),
            Err(_) => failures.push("shard thread panic".into()),
        };
    }
    if !failures.is_empty() {
        bail!("fixture drained failures: {}", failures.join("; "));
    }
    let shutdown_finished = now();
    let records = shared.records.lock().unwrap().clone();
    let mut verified = 0usize;
    let mut bytes = 0u64;
    let mut hashes = vec![];
    let mut ordered = true;
    let mut owner_names = vec![];
    let mut unique = HashSet::new();
    for p in 0..4 {
        let log_records: Vec<_> = records
            .iter()
            .filter(|r| r.partition == p && r.error.is_none())
            .collect();
        let mut file = fs::File::open(args.data_dir.join(format!("partition-{p}.log")))?;
        let mut digest = Sha256::new();
        let mut tail = 0u64;
        for r in &log_records {
            ordered &= r.offset == tail;
            let mut b = vec![0; r.length];
            file.read_exact(&mut b)?;
            let spec = expected
                .iter()
                .find(|f| {
                    f.part == p && r.sequence >= f.first && r.sequence < f.first + f.count as u64
                })
                .context("unexpected stored sequence")?;
            let mut wanted = frame(
                p,
                r.sequence,
                spec.size,
                spec.gated && !spec.pending_io_gate,
            );
            if spec.pending_io_gate {
                wanted[1] = 2;
            }
            if b != wanted {
                bail!("independent payload readback mismatch");
            }
            if !unique.insert((p, r.sequence)) {
                bail!("duplicate sequence");
            }
            digest.update(&b);
            tail += r.length as u64;
            verified += 1;
        }
        let mut trailing = [0; 1];
        ordered &= file.read(&mut trailing)? == 0;
        bytes += tail;
        hashes.push(format!("{:x}", digest.finalize()));
        let names: HashSet<_> = records
            .iter()
            .filter(|r| r.partition == p)
            .map(|r| r.owner.clone())
            .collect();
        ordered &= names.len() <= 1;
        owner_names.push(names.into_iter().next().unwrap_or_else(|| "no_work".into()));
    }
    if matches!(scenario, Scenario::Normal | Scenario::Light) {
        checks.insert(
            "four_partitions_on_two_dedicated_owners".into(),
            owner_names[0] == owner_names[2]
                && owner_names[1] == owner_names[3]
                && owner_names[0] != owner_names[1]
                && owner_names.iter().all(|s| s != "no_work"),
        );
    }
    let acknowledged = results.iter().map(|r| r.replies - r.error_replies).sum();
    let error_acknowledgements = results.iter().map(|r| r.error_replies).sum();
    let client_errors: Vec<_> = results.iter().filter_map(|r| r.error.clone()).collect();
    let expected_count: usize = expected.iter().map(|f| f.count).sum();
    checks.insert(
        "independent_expected_records".into(),
        verified
            == if scenario == Scenario::IoError {
                expected_count - 1
            } else {
                expected_count
            },
    );
    checks.insert("partition_order_and_owner_stable".into(), ordered);
    if scenario == Scenario::IoError {
        checks.insert(
            "failed_write_ebadf_no_success_ack_and_other_owner_progress".into(),
            records.len() == 2
                && records
                    .iter()
                    .any(|r| r.partition == 1 && r.error == Some(libc::EBADF))
                && records
                    .iter()
                    .any(|r| r.partition == 0 && r.error.is_none())
                && acknowledged == 1
                && error_acknowledgements == 1,
        );
    } else {
        checks.insert(
            "successful_ack_count".into(),
            acknowledged
                == if scenario == Scenario::Disconnect {
                    0
                } else {
                    expected_count
                },
        );
    }
    if scenario == Scenario::Oversized {
        checks.insert(
            "oversized_header_before_credit_or_body".into(),
            oversized_ok
                && shared.oversized.load(Ordering::SeqCst) == 1
                && budget.snapshot().acquired == 0,
        );
    }
    checks.insert(
        "reply_offsets_match_verified_log".into(),
        results
            .iter()
            .flat_map(|r| &r.offsets)
            .all(|(part, seq, offset, status)| {
                records.iter().any(|r| {
                    r.partition == *part
                        && r.sequence == *seq
                        && r.offset == *offset
                        && u8::from(r.error.is_some()) == *status
                })
            }),
    );
    checks.insert("client_errors_empty".into(), client_errors.is_empty());
    let final_budget = budget.snapshot();
    checks.insert(
        "all_credits_reconciled".into(),
        final_budget.count == 0
            && final_budget.bytes == 0
            && final_budget.acquired == final_budget.released
            && parts.iter().all(|b| {
                let s = b.snapshot();
                s.count == 0 && s.acquired == s.released
            }),
    );
    checks.insert(
        "resource_bounds".into(),
        final_budget.peak_count <= args.count_limit
            && final_budget.peak_bytes <= args.byte_limit
            && shared.peak_active.load(Ordering::SeqCst) <= args.max_connections,
    );
    let mut latency: Vec<f64> = results.into_iter().flat_map(|r| r.latencies_ms).collect();
    latency.sort_by(f64::total_cmp);
    let pct = |q: f64| -> Option<f64> {
        if latency.is_empty() {
            None
        } else {
            Some(latency[((latency.len() - 1) as f64 * q).round() as usize])
        }
    };
    Ok(PhaseResult{scenario,backend_actual:actual,start_unix_ns:start_ns,end_unix_ns:now(),elapsed_seconds:start.elapsed().as_secs_f64(),production_start_unix_ns:production_start,production_end_unix_ns:production_end,pass:checks.values().all(|v|*v),checks,budget:final_budget,partition_budgets:parts.iter().map(|b|b.snapshot()).collect(),observed_before_release:observed,record_count:records.len(),file_verified_records:verified,file_bytes:bytes,file_sha256:hashes,partition_owners:owner_names,ordered,peak_connection_tasks:shared.peak_active.load(Ordering::SeqCst),oversized_rejections:shared.oversized.load(Ordering::SeqCst),failed_reply_writes:shared.failed_replies.load(Ordering::SeqCst),pending_io_future_observed:shared.io_pending.load(Ordering::SeqCst),disconnected_clients:shared.disconnected.load(Ordering::SeqCst),timer_10ms_max_delay_ms:shared.heartbeat_max_delay_ns.iter().map(|v|v.load(Ordering::SeqCst) as f64/1e6).collect(),timer_ticks:shared.heartbeat_ticks.iter().map(|v|v.load(Ordering::SeqCst)).collect(),owner_max_service_gap_ms:(0..2).map(|owner|{let mut times:Vec<_>=records.iter().filter(|r|r.partition%2==owner).map(|r|r.completed_ns).collect();times.sort();times.windows(2).map(|w|(w[1]-w[0]) as f64/1e6).fold(0.0,f64::max)}).collect(),cold_completion_ms:if scenario==Scenario::Fairness{records.iter().find(|r|r.partition==2).map(|r|(r.completed_ns-production_start) as f64/1e6)}else{None},acknowledged,error_acknowledgements,client_errors,ack_latency_ms:serde_json::json!({"samples":latency.len(),"p50":pct(0.5),"p95":pct(0.95),"p99":pct(0.99)}),shutdown_started_unix_ns:shutdown_started,shutdown_finished_unix_ns:shutdown_finished,note:"Experimental opaque frames; sync_all then readback before response. No Kafka/crash/power-loss claim. Disconnected requests can commit without acknowledged reply. Closed-loop clients; bounded file helpers serialize shard IO; fairness gates delay replies after real IO; slow/disconnect/shutdown retain a once-polled pending IO future until release, physical completion may happen during gate.".into()})
}
fn main() -> Result<()> {
    let args = Args::parse();
    if !(1..=8).contains(&args.count_limit)
        || args.byte_limit < charge(args.frame_bytes)
        || args.byte_limit > 64 * 1024 * 1024
        || !(10..=262144).contains(&args.max_frame)
        || args.frame_bytes < 10
        || args.frame_bytes > args.max_frame
        || !(9..=32).contains(&args.max_connections)
        || !(4..=10000).contains(&args.records)
        || args.records % 4 != 0
        || args.duration_seconds > 120
    {
        bail!(
            "invalid bounded configuration: count1..8, bytes<=64MiB, frame10..256KiB, connections9..32, records4..10000 divisible4, duration<=120"
        );
    }
    if args.byte_limit < charge(args.max_frame) {
        bail!("byte budget must admit one maximum-sized frame including readback/reply credit");
    }
    if args.records as u64 * args.frame_bytes as u64 > 64 * 1024 * 1024 {
        bail!("each normal/light phase is capped at64MiB of disk payload");
    }
    if let Some(a) = &args.affinity {
        let v: Vec<_> = a.split(',').collect();
        if v.len() != 2
            || v.iter().any(|s| {
                s.parse::<usize>()
                    .map_or(true, |n| n >= libc::CPU_SETSIZE as usize)
            })
        {
            bail!("--affinity needs exactly two valid CPU IDs");
        }
        let cpus: Vec<usize> = v.into_iter().map(|v| v.parse().unwrap()).collect();
        if cpus[0] == cpus[1] {
            bail!("affinity CPUs must be distinct");
        }
        unsafe {
            let mut allowed: libc::cpu_set_t = std::mem::zeroed();
            if libc::sched_getaffinity(0, std::mem::size_of_val(&allowed), &mut allowed) != 0 {
                return Err(io::Error::last_os_error().into());
            }
            if cpus.iter().any(|&cpu| !libc::CPU_ISSET(cpu, &allowed)) {
                bail!("affinity CPU outside the process allowed mask");
            }
        }
    }
    if args.data_dir.exists() {
        bail!("--data-dir must be a new directory");
    }
    fs::create_dir_all(&args.data_dir)?;
    let scenarios = if args.scenario == Scenario::All {
        vec![
            Scenario::Normal,
            Scenario::CountSaturation,
            Scenario::ByteSaturation,
            Scenario::Oversized,
            Scenario::Fairness,
            Scenario::Slow,
            Scenario::IoError,
            Scenario::Disconnect,
            Scenario::Shutdown,
        ]
    } else {
        vec![args.scenario]
    };
    let mut outcomes = vec![];
    for scenario in scenarios {
        eprintln!("scenario {scenario:?}");
        outcomes.push(fixture(args.clone(), scenario)?);
    }
    let pass = outcomes.iter().all(|p| p.pass);
    let output = serde_json::json!({"experiment":"KAS-3 isolated runtime IO probe","config":args,"pass":pass,"phases":outcomes});
    let rendered = serde_json::to_string_pretty(&output)?;
    if let Some(path) = &args.output {
        fs::write(path, &rendered)?;
    }
    println!("{rendered}");
    if !pass {
        std::process::exit(2);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args(backend: Backend) -> Args {
        Args {
            backend,
            driver: Driver::Poll,
            scenario: Scenario::All,
            data_dir: std::env::temp_dir().join(format!(
                "runtime-probe-test-{}-{}",
                std::process::id(),
                now()
            )),
            output: None,
            count_limit: 8,
            byte_limit: 1048576,
            max_frame: 262144,
            max_connections: 16,
            records: 16,
            frame_bytes: 1024,
            duration_seconds: 0,
            affinity: None,
        }
    }
    #[test]
    fn real_tcp_files_faults_and_fairness_on_both_adapters() {
        for backend in [Backend::Tokio, Backend::Compio] {
            let args = args(backend);
            fs::create_dir(&args.data_dir).unwrap();
            for scenario in [
                Scenario::Normal,
                Scenario::CountSaturation,
                Scenario::ByteSaturation,
                Scenario::Oversized,
                Scenario::Fairness,
                Scenario::Slow,
                Scenario::IoError,
                Scenario::Disconnect,
                Scenario::Shutdown,
            ] {
                let result = fixture(args.clone(), scenario).unwrap();
                assert!(result.pass, "{backend:?}/{scenario:?}: {:?}", result.checks);
            }
            fs::remove_dir_all(args.data_dir).unwrap();
        }
    }
    #[test]
    fn immutable_job_keeps_credit_after_ingress_owner_drops() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let pool = budget(1, 1024);
            let owner = pool.acquire(256).await;
            let transferred = owner.clone();
            drop(owner);
            assert_eq!(pool.snapshot().count, 1);
            assert_eq!(pool.snapshot().bytes, 256);
            drop(transferred);
            let s = pool.snapshot();
            assert_eq!(s.count, 0);
            assert_eq!(s.acquired, s.released);
        });
    }
    #[test]
    fn invalid_saturation_rejected_without_shards() {
        let mut args = args(Backend::Tokio);
        fs::create_dir(&args.data_dir).unwrap();
        args.byte_limit = 4096;
        assert!(fixture(args.clone(), Scenario::ByteSaturation).is_err());
        fs::remove_dir_all(args.data_dir).unwrap();
    }
}
