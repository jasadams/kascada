//! The broker: shared state, listeners and connection handling.

use crate::groups::{GroupConfig, GroupCoordinator};
use crate::handlers;
use crate::log::{LogConfig, Pass, write_atomically};
use crate::offsets::OffsetStore;
use crate::producer::ProducerIdAllocator;
use crate::topics::{Topic, TopicRegistry};
use crate::transactions::Transactions;
use anyhow::{Context, Result, bail};
use bytes::{Buf, Bytes};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use uuid::Uuid;

/// A network listener and the address clients are told to use for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listener {
    pub bind: SocketAddr,
    pub advertised_host: String,
    pub advertised_port: u16,
}

impl std::str::FromStr for Listener {
    type Err = String;

    /// Parse `BIND_ADDR` or `BIND_ADDR=ADVERTISED_HOST:PORT`.
    fn from_str(s: &str) -> Result<Self, String> {
        let (bind, advertised) = match s.split_once('=') {
            Some((b, a)) => (b, Some(a)),
            None => (s, None),
        };
        let bind: SocketAddr = bind.parse().map_err(|e| format!("bad bind address '{bind}': {e}"))?;
        let (host, port) = match advertised {
            Some(a) => {
                let (h, p) = a
                    .rsplit_once(':')
                    .ok_or(format!("advertised address '{a}' needs HOST:PORT"))?;
                (
                    h.to_string(),
                    p.parse().map_err(|_| format!("bad advertised port in '{a}'"))?,
                )
            }
            None => (bind.ip().to_string(), bind.port()),
        };
        Ok(Listener {
            bind,
            advertised_host: host,
            advertised_port: port,
        })
    }
}

#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub data_dir: PathBuf,
    pub node_id: i32,
    pub listeners: Vec<Listener>,
    pub auto_create_topics: bool,
    pub default_partitions: i32,
    pub log: LogConfig,
    pub groups: GroupConfig,
    pub max_request_bytes: usize,
    pub retention_check_interval: Duration,
    /// How often compacted partitions are looked at. The first look is one interval
    /// after the start.
    pub compaction_check_interval: Duration,
    /// The longest transaction timeout a producer may ask for.
    pub transaction_max_timeout_ms: i32,
    /// A transactional ID unused for this long, with nothing open, is forgotten.
    pub transactional_id_expiration_ms: i64,
}

impl BrokerConfig {
    pub fn new(data_dir: PathBuf, listeners: Vec<Listener>) -> Self {
        BrokerConfig {
            data_dir,
            node_id: 0,
            listeners,
            auto_create_topics: true,
            default_partitions: 1,
            log: LogConfig::default(),
            groups: GroupConfig::default(),
            max_request_bytes: 100 * 1024 * 1024,
            retention_check_interval: Duration::from_secs(300),
            compaction_check_interval: Duration::from_secs(15),
            transaction_max_timeout_ms: 15 * 60 * 1000,
            transactional_id_expiration_ms: 7 * 24 * 3600 * 1000,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct BrokerMeta {
    cluster_id: String,
    node_id: i32,
}

/// State shared by every connection.
pub struct Broker {
    pub config: BrokerConfig,
    pub cluster_id: String,
    pub topics: TopicRegistry,
    pub offsets: OffsetStore,
    pub groups: GroupCoordinator,
    pub producer_ids: ProducerIdAllocator,
    pub transactions: Transactions,
    /// Set at shutdown, which ends a compaction pass between two batches.
    stopping: AtomicBool,
}

impl Broker {
    /// Open the data directory, recovering anything left by a previous run.
    pub fn open(config: BrokerConfig) -> Result<Self> {
        let dir = &config.data_dir;
        std::fs::create_dir_all(dir).with_context(|| format!("create data directory {}", dir.display()))?;
        let meta_path = dir.join("broker.json");
        let cluster_id = match std::fs::read(&meta_path) {
            Ok(data) => {
                let meta: BrokerMeta = serde_json::from_slice(&data).context("decode broker.json")?;
                if meta.node_id != config.node_id {
                    bail!(
                        "data directory belongs to node {} but this broker is node {}",
                        meta.node_id,
                        config.node_id
                    );
                }
                meta.cluster_id
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let meta = BrokerMeta {
                    cluster_id: uuid::Uuid::new_v4().simple().to_string(),
                    node_id: config.node_id,
                };
                write_atomically(&meta_path, &serde_json::to_vec_pretty(&meta)?)?;
                meta.cluster_id
            }
            Err(e) => return Err(e.into()),
        };
        let topics = TopicRegistry::open(dir, config.log.clone())?;
        let offsets = OffsetStore::open(dir, |name| topics.id(name))?;
        let transactions = Transactions::open(
            dir,
            &topics,
            &offsets,
            config.transaction_max_timeout_ms,
            config.transactional_id_expiration_ms,
            crate::log::now_ms(),
        )?;
        Ok(Broker {
            transactions,
            topics,
            offsets,
            groups: GroupCoordinator::new(config.groups.clone()),
            producer_ids: ProducerIdAllocator::open(dir)?,
            cluster_id,
            config,
            stopping: AtomicBool::new(false),
        })
    }

    /// What cannot be written because of an I/O error, and why. Empty when healthy.
    /// Blocking: it takes every partition's lock, which can be held across an fsync.
    pub fn write_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        for topic in self.topics.all() {
            for (i, p) in topic.partitions.iter().enumerate() {
                if let Some(e) = p.log.lock().unwrap().write_error() {
                    errors.push(format!("{}-{i}: {e}", topic.name));
                }
            }
        }
        for (file, error) in [
            ("offsets.journal", self.offsets.write_error()),
            ("transactions.journal", self.transactions.write_error()),
            ("topics.json", self.topics.write_error()),
            ("next-producer-id", self.producer_ids.write_error()),
        ] {
            if let Some(e) = error {
                errors.push(format!("{file}: {e}"));
            }
        }
        errors
    }

    /// Delete old segments from every partition.
    fn enforce_retention(&self) {
        let now = crate::log::now_ms();
        for topic in self.topics.all() {
            for (i, p) in topic.partitions.iter().enumerate() {
                // A panic left this one locked for good. The others have their turns.
                let Ok(mut log) = p.log.lock() else { continue };
                match log.enforce_retention(now) {
                    Ok(0) => {}
                    Ok(n) => {
                        tracing::info!(topic = %topic.name, partition = i, segments = n, "deleted segments past retention")
                    }
                    Err(e) => tracing::error!(topic = %topic.name, partition = i, "retention failed: {e:#}"),
                }
            }
        }
    }

    /// The compacted partitions that a pass is due for, the one with the largest share
    /// that waits first.
    fn due_for_compaction(&self, failures: &mut Failures) -> Vec<(Arc<Topic>, usize)> {
        let mut due = Vec::new();
        // The registry is not locked while the partitions are looked at.
        for topic in self.topics.all() {
            for (i, p) in topic.partitions.iter().enumerate().filter(|(_, p)| p.compacted) {
                if p.log.is_poisoned() {
                    let why = anyhow::anyhow!("a panic left the partition locked, until the broker is started again");
                    failures.failed(&topic, i, &why);
                    continue;
                }
                match p.due(crate::log::now_ms()) {
                    Ok(Some(share)) => due.push((share, topic.clone(), i)),
                    Ok(None) => {}
                    Err(e) => {
                        failures.failed(&topic, i, &e);
                    }
                }
            }
        }
        due.sort_by(|a, b| b.0.total_cmp(&a.0));
        due.into_iter().map(|(_, topic, i)| (topic, i)).collect()
    }

    fn compact(&self, topic: &Topic, partition: usize) -> Result<Pass> {
        topic.partitions[partition].compact(crate::log::now_ms(), &self.stopping)
    }

    fn flush_all(&self) {
        for topic in self.topics.all() {
            for p in &topic.partitions {
                if let Err(e) = p.log.lock().unwrap().flush() {
                    tracing::error!(topic = %topic.name, "flush on shutdown failed: {e:#}");
                }
            }
        }
    }
}

/// A broker that is accepting connections.
pub struct RunningBroker {
    pub broker: Arc<Broker>,
    addrs: Vec<SocketAddr>,
    shutdown: watch::Sender<bool>,
    tasks: JoinSet<()>,
}

impl RunningBroker {
    /// The bound address of each listener, in configuration order.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }

    /// Stop accepting connections, close existing ones and flush data.
    pub async fn shutdown(mut self) {
        self.broker.stopping.store(true, Ordering::SeqCst);
        let _ = self.shutdown.send(true);
        while self.tasks.join_next().await.is_some() {}
        let broker = self.broker.clone();
        let _ = tokio::task::spawn_blocking(move || broker.flush_all()).await;
    }
}

/// Open the broker and start serving on every listener.
pub async fn start(config: BrokerConfig) -> Result<RunningBroker> {
    if config.listeners.is_empty() {
        bail!("at least one listener is required");
    }
    let broker = Arc::new(tokio::task::spawn_blocking(move || Broker::open(config)).await??);
    let (shutdown, _) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let mut addrs = Vec::new();
    for listener in broker.config.listeners.clone() {
        let socket = TcpListener::bind(listener.bind)
            .await
            .with_context(|| format!("bind {}", listener.bind))?;
        let addr = socket.local_addr()?;
        // An advertised port of 0 means "whatever port we were given", for tests.
        let listener = Arc::new(Listener {
            advertised_port: if listener.advertised_port == 0 {
                addr.port()
            } else {
                listener.advertised_port
            },
            ..listener
        });
        tracing::info!(bind = %addr, advertised = %format!("{}:{}", listener.advertised_host, listener.advertised_port), "listening");
        addrs.push(addr);
        tasks.spawn(accept_loop(socket, listener, broker.clone(), shutdown.subscribe()));
    }
    tasks.spawn(group_ticker(broker.clone(), shutdown.subscribe()));
    tasks.spawn(cleaner_loop(broker.clone(), shutdown.subscribe()));
    tasks.spawn(transaction_loop(broker.clone(), shutdown.subscribe()));
    Ok(RunningBroker {
        broker,
        addrs,
        shutdown,
        tasks,
    })
}

async fn group_ticker(broker: Arc<Broker>, mut stop: watch::Receiver<bool>) {
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            _ = interval.tick() => broker.groups.tick(),
            _ = stop.changed() => return,
        }
    }
}

/// What compaction failed at, by topic ID and partition, so that a failure that stays is
/// logged once and not at every round.
#[derive(Clone, Default)]
struct Failures(HashMap<(Uuid, usize), String>);

impl Failures {
    /// Returns whether it was logged.
    fn failed(&mut self, topic: &Topic, partition: usize, error: &anyhow::Error) -> bool {
        let message = format!("{error:#}");
        let news = self.0.get(&(topic.id, partition)) != Some(&message);
        if news {
            tracing::error!(topic = %topic.name, partition, "compaction failed: {message}");
            self.0.insert((topic.id, partition), message);
        }
        news
    }

    /// Log how a pass ended.
    fn record(&mut self, topic: &Topic, partition: usize, pass: Result<Pass>) {
        match pass {
            Ok(Pass::Done { upto }) => {
                self.over(topic, partition);
                tracing::info!(topic = %topic.name, partition, upto, "compacted");
            }
            // The log changed after it was found due, or the broker is stopping.
            Ok(_) => {}
            Err(e) => {
                self.failed(topic, partition, &e);
            }
        }
    }

    fn over(&mut self, topic: &Topic, partition: usize) {
        if self.0.remove(&(topic.id, partition)).is_some() {
            tracing::info!(topic = %topic.name, partition, "compaction works again");
        }
    }
}

/// The one task that removes old data: retention, and the compaction of the partitions
/// that are due. The two never run at the same time, and a long round of compaction does
/// not hold retention up: it runs between two partitions.
async fn cleaner_loop(broker: Arc<Broker>, mut stop: watch::Receiver<bool>) {
    let mut retention = tokio::time::interval(broker.config.retention_check_interval);
    let period = broker.config.compaction_check_interval;
    let mut compaction = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    compaction.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut failures = Failures::default();
    loop {
        tokio::select! {
            _ = retention.tick() => enforce_retention(&broker).await,
            _ = compaction.tick() => {
                // A panic is a bug, which its message reports. It must not end this
                // task: the other partitions and retention still have their turns.
                let b = broker.clone();
                let mut f = failures.clone();
                let due = match tokio::task::spawn_blocking(move || (b.due_for_compaction(&mut f), f)).await {
                    Ok((due, f)) => {
                        failures = f;
                        due
                    }
                    Err(_) => Vec::new(),
                };
                for (topic, partition) in due {
                    if *stop.borrow() {
                        return;
                    }
                    tokio::select! {
                        biased;
                        _ = retention.tick() => enforce_retention(&broker).await,
                        () = std::future::ready(()) => {}
                    }
                    let (b, t) = (broker.clone(), topic.clone());
                    let pass = tokio::task::spawn_blocking(move || b.compact(&t, partition)).await;
                    let pass = pass.unwrap_or_else(|_| Err(anyhow::anyhow!("the pass panicked")));
                    failures.record(&topic, partition, pass);
                }
            }
            _ = stop.changed() => return,
        }
    }
}

async fn enforce_retention(broker: &Arc<Broker>) {
    let b = broker.clone();
    let _ = tokio::task::spawn_blocking(move || b.enforce_retention()).await;
}

/// Abort transactions past their timeout and forget unused transactional IDs.
async fn transaction_loop(broker: Arc<Broker>, mut stop: watch::Receiver<bool>) {
    let mut interval = tokio::time::interval(Duration::from_secs(10));
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let b = broker.clone();
                let _ = tokio::task::spawn_blocking(move || b.transactions.check(&b.topics, &b.offsets, crate::log::now_ms())).await;
            }
            _ = stop.changed() => return,
        }
    }
}

async fn accept_loop(
    socket: TcpListener,
    listener: Arc<Listener>,
    broker: Arc<Broker>,
    mut stop: watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = socket.accept() => match accepted {
                Ok((stream, peer)) => {
                    let _ = stream.set_nodelay(true);
                    let conn = Connection { broker: broker.clone(), listener: listener.clone(), peer };
                    let stop = stop.clone();
                    connections.spawn(async move {
                        if let Err(e) = conn.run(stream, stop).await {
                            tracing::debug!(peer = %peer, "connection closed: {e:#}");
                        }
                    });
                }
                Err(e) => tracing::warn!("accept failed: {e}"),
            },
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            _ = stop.changed() => break,
        }
    }
    connections.shutdown().await;
}

/// One client connection. Requests are handled one at a time, so responses go
/// back in request order as Kafka requires.
pub struct Connection {
    pub broker: Arc<Broker>,
    pub listener: Arc<Listener>,
    pub peer: SocketAddr,
}

impl Connection {
    async fn run(self, stream: TcpStream, mut stop: watch::Receiver<bool>) -> Result<()> {
        let (mut reader, writer) = stream.into_split();
        let mut writer = BufWriter::new(writer);
        loop {
            let len = tokio::select! {
                r = reader.read_i32() => match r {
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                    Err(e) => return Err(e.into()),
                },
                _ = stop.changed() => return Ok(()),
            };
            if len < 4 || len as usize > self.broker.config.max_request_bytes {
                bail!("request size {len} is out of range");
            }
            let mut frame = vec![0u8; len as usize];
            reader.read_exact(&mut frame).await?;
            let response = tokio::select! {
                r = handlers::handle(&self, Bytes::from(frame)) => r?,
                _ = stop.changed() => return Ok(()),
            };
            if let Some(body) = response {
                writer.write_i32(body.len() as i32).await?;
                writer.write_all(&body).await?;
                writer.flush().await?;
            }
        }
    }
}

/// The API key, version and correlation ID that start every request.
pub fn peek_api(frame: &[u8]) -> Option<(i16, i16, i32)> {
    if frame.len() < 8 {
        return None;
    }
    let mut b = frame;
    Some((b.get_i16(), b.get_i16(), b.get_i32()))
}

#[cfg(test)]
mod tests;
