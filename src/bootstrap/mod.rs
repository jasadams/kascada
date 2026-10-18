//! General local provisioning through the sole catalog and canonical owners.
//! Provisioning completes the storage barrier; serve additionally binds every
//! listener and activates the narrow discovery registry. Mutable partition
//! state stays on its assigned shard.
mod coordinator;
mod fetch;
mod network;
mod owner;
#[cfg(test)]
mod tests;
use crate::{
    catalog::{self, Catalog, CatalogResult, CatalogView, Command, OpenMode, TopicDefinition},
    config::ValidatedConfig,
    io::IoAdapter,
    resources::{Capacity, Lease, Pool},
    runtime::{Foundation, ShardContext, WorkerError},
    shared::LeasedArc,
    storage::{PreparedStorage, append::StartupStorage, root::RootLease},
    worker_config::ValidatedWorkers,
};
use std::{
    future::poll_fn,
    mem::size_of,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, mpsc},
    task::{Poll, Waker},
    time::Duration,
};
#[cfg(test)]
pub(crate) use tests::produce_tests::{
    ProduceQueueWitness, produce_failure_fixture, produce_routing_failure_fixture,
};
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}

/// Bind and advertise are independent. No DNS lookup or bind is done by provisioning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listener {
    pub name: String,
    pub bind: SocketAddr,
    pub advertised_host: String,
    pub advertised_port: u16,
}
#[derive(Clone, Debug)]
pub struct Definition {
    pub root: PathBuf,
    pub open: OpenMode,
    /// Includes the same exact internal definition supplied to format.
    pub topics: Vec<TopicDefinition>,
    pub internal_topic: crate::identity::TopicId,
    pub listeners: Vec<Listener>,
    pub boot_operation: [u8; 16],
}
impl Definition {
    pub fn validate(&self, config: &ValidatedConfig) -> Result<(), WorkerError> {
        let l = &config.raw().limits;
        if !self.root.is_absolute()
            || self.root.as_os_str().len() > 4095
            || self.topics.is_empty()
            || self.topics.len() as u64 > l.topics
            || self
                .topics
                .iter()
                .try_fold(0u64, |n, t| n.checked_add(u64::from(t.partitions)))
                .is_none_or(|n| n > l.partitions)
            || self.listeners.is_empty()
            || self.listeners.len() > 8
            || self.boot_operation == [0; 16]
            || config.raw().shards > 2
        {
            return Err(error("invalid bounded startup definition"));
        }
        if !self.topics.iter().any(|t| t.id == self.internal_topic) {
            return Err(error("missing configured coordinator topic"));
        }
        if let OpenMode::Format { internal_topic, .. } = &self.open
            && (internal_topic.id != self.internal_topic
                || !self.topics.iter().any(|t| t == internal_topic))
        {
            return Err(error(
                "format coordinator definition conflicts with deployment",
            ));
        }
        let mut bytes = size_of::<Self>() + self.root.as_os_str().len();
        for (index, t) in self.topics.iter().enumerate() {
            if t.name.len() > 249
                || t.partitions == 0
                || t.partitions > i32::MAX as u32
                || self.topics[..index]
                    .iter()
                    .any(|old| old.name == t.name || old.id == t.id || old.operation == t.operation)
            {
                return Err(error("invalid or duplicate topic definition"));
            }
            bytes += size_of::<TopicDefinition>() + t.name.capacity();
            if t.name.is_empty()
                || t.name == "."
                || t.name == ".."
                || !t
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                || t.operation == [0; 16]
                || t.broker_time < 0
                || t.config.max_message_bytes == 0
                || t.config.max_message_bytes > l.native_batch_bytes
                || t.config.segment_bytes < t.config.max_message_bytes
                || t.config.segment_ms == 0
                || t.config.segment_bytes != config.raw().topic.segment_bytes
                || t.config.segment_ms != config.raw().topic.segment_ms
                || t.config.retention_ms != -1
                || t.config.retention_bytes.is_some()
            {
                return Err(error("unsupported topic configuration"));
            }
        }
        for (index, l) in self.listeners.iter().enumerate() {
            if l.name.is_empty()
                || l.name.len() > 64
                || l.advertised_host.is_empty()
                || l.advertised_host.len() > 253
                || l.advertised_host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_unspecified())
                || l.advertised_port == 0
                || l.bind.port() == 0
                || l.advertised_host
                    .bytes()
                    .any(|b| b.is_ascii_whitespace() || b == 0 || b == b'/')
                || self.listeners[..index]
                    .iter()
                    .any(|old| old.name == l.name || old.bind == l.bind)
            {
                return Err(error("invalid listener bind/advertisement"));
            }
            bytes += size_of::<Listener>() + l.name.capacity() + l.advertised_host.capacity();
        }
        if bytes as u64 > l.catalog_view_bytes || self.charged_bytes() > l.catalog_view_bytes {
            return Err(error("startup definition exceeds input budget"));
        }
        Ok(())
    }
    fn charged_bytes(&self) -> u64 {
        (size_of::<Self>()
            + self.root.as_os_str().len()
            + self.topics.capacity() * size_of::<TopicDefinition>()
            + self.topics.iter().map(|t| t.name.capacity()).sum::<usize>()
            + self.listeners.capacity() * size_of::<Listener>()
            + self
                .listeners
                .iter()
                .map(|l| l.name.capacity() + l.advertised_host.capacity())
                .sum::<usize>()) as u64
    }
}

#[derive(Clone, Debug)]
pub struct Serving {
    pub catalog: catalog::Preconditions,
    pub partitions: u64,
    pub owner_partitions: [u64; 2],
    pub listeners: Vec<Listener>,
}
/// Holds actual Foundation supervision until shutdown physically joins owners/helpers.
pub struct Broker {
    foundation: Foundation,
    serving: Serving,
}
impl Broker {
    pub fn serve(
        workers: ValidatedWorkers,
        definition: Definition,
        timeout: Duration,
    ) -> Result<Self, WorkerError> {
        Self::start_mode(workers, definition, timeout, true)
    }
    pub fn start(
        workers: ValidatedWorkers,
        definition: Definition,
        timeout: Duration,
    ) -> Result<Self, WorkerError> {
        Self::start_mode(workers, definition, timeout, false)
    }
    fn start_mode(
        workers: ValidatedWorkers,
        definition: Definition,
        timeout: Duration,
        network: bool,
    ) -> Result<Self, WorkerError> {
        definition.validate(workers.config())?;
        // Two fixed control cells and one immutable input are startup factory
        // custody, funded again in owner-local pools before operational work.
        let hub = Arc::new(Hub {
            state: Mutex::new(HubState {
                slots: [None, None],
                waiter: None,
            }),
        });
        let definition = Arc::new(definition);
        let (tx, rx) = mpsc::sync_channel(1);
        let mut foundation = Foundation::start(workers, move |ctx| {
            let hub = hub.clone();
            let definition = definition.clone();
            let tx = tx.clone();
            async move { run(ctx.clone(), hub, definition, tx, network).await }
        })?;
        match rx.recv_timeout(timeout) {
            Ok(Ok(serving)) => Ok(Self {
                foundation,
                serving,
            }),
            outcome => {
                foundation.close();
                let drained = foundation.drain(timeout)?;
                if let Some(e) = drained.failure {
                    return Err(e);
                }
                match outcome {
                    Ok(Err(e)) => Err(e),
                    Err(e) => Err(error(e)),
                    Ok(Ok(_)) => unreachable!(),
                }
            }
        }
    }
    /// Current runtime availability after the exact storage startup barrier.
    /// A successful serve construction also confirms all discovery listeners bound.
    pub fn is_serving(&self) -> bool {
        let state = self.foundation.snapshot();
        state.runtime_ready && state.admission_open && !state.failure_present
    }
    /// Immutable durable startup receipt, retained for identity/listener routing.
    pub fn serving(&self) -> &Serving {
        &self.serving
    }
    pub fn foundation(&self) -> &Foundation {
        &self.foundation
    }
    pub fn shutdown(
        &mut self,
        timeout: Duration,
    ) -> Result<crate::runtime::DrainReport, WorkerError> {
        self.foundation.close();
        self.foundation.drain(timeout)
    }
}

struct HubState {
    slots: [Option<LeasedArc<Slot>>; 2],
    waiter: Option<Waker>,
}
struct Hub {
    state: Mutex<HubState>,
}
struct Slot {
    token: crate::runtime::OwnerToken,
    state: Mutex<SlotState>,
    data: crate::routing::Sender<128, 32>,
}
struct SlotState {
    request: Option<Request>,
    response: Option<Result<Response, WorkerError>>,
    receiver: Option<Waker>,
    sender: Option<Waker>,
    closed: bool,
    active: bool,
    abandoned: bool,
    waiters: Vec<Option<ControlWaiter>>,
    next_waiter: u64,
    _waiter_credit: Lease,
}
struct ControlWaiter {
    order: u64,
    waker: Option<Waker>,
}
impl SlotState {
    fn head(&self) -> Option<usize> {
        self.waiters
            .iter()
            .enumerate()
            .filter_map(|(i, w)| w.as_ref().map(|w| (i, w.order)))
            .min_by_key(|(_, order)| *order)
            .map(|(i, _)| i)
    }
    fn wake_head(&mut self) -> Option<Waker> {
        if self.active || self.closed {
            None
        } else {
            self.head()
                .and_then(|i| self.waiters[i].as_mut().and_then(|w| w.waker.take()))
        }
    }
}
// The single admitted cell funds every variant before cross-owner dispatch.
#[allow(clippy::large_enum_variant)]
enum Request {
    ProducerAuthority(catalog::ProducerAuthority),
    AllocateProducer,
    Coordinator {
        binding: crate::routing::Binding,
        input: crate::buffer::SharedBuffer,
        discovery: LeasedArc<crate::protocol::Discovery>,
        commit: bool,
    },
    Fetch {
        binding: crate::routing::Binding,
        epoch: i32,
        offset: i64,
    },
    Position {
        binding: crate::routing::Binding,
        current_epoch: i32,
        query: crate::storage::append::PositionQuery,
    },
    Discover {
        binding: crate::routing::Binding,
    },
    Prepare {
        receipt: catalog::CommittedCreation,
        config: catalog::TopicConfig,
        boot: u64,
    },
    Recover {
        receipt: catalog::CommittedStorage,
        config: catalog::TopicConfig,
        boot: u64,
    },
    Start {
        partition: crate::identity::PartitionId,
    },
}
#[allow(clippy::large_enum_variant)]
enum Response {
    ProducerAuthority,
    Coordinator(Result<coordinator::Completion, i16>),
    ProducerId(Result<i64, i16>),
    Fetch(Result<crate::storage::append::CommittedReadback, i16>),
    Position(crate::protocol::positions::ResultPosition),
    Discovered,
    Prepared(PreparedStorage),
    Ready(StartupStorage),
}
impl Slot {
    fn new(
        ctx: &ShardContext,
        data: crate::routing::Sender<128, 32>,
    ) -> Result<LeasedArc<Self>, WorkerError> {
        // Park only callers already bounded by the existing request limit. One
        // request owns the admitted cell; metadata for the rest is prepaid here.
        let capacity = usize::try_from(ctx.config().raw().limits.requests - 1).map_err(error)?;
        let bytes = capacity
            .checked_mul(size_of::<Option<ControlWaiter>>())
            .ok_or_else(|| error("control waiter layout overflow"))?;
        let waiter_credit = ctx
            .memory()
            .pool(Pool::Catalog)
            .try_reserve(Capacity::new(bytes as u64, 1))
            .map_err(error)?;
        let mut waiters = Vec::new();
        waiters.try_reserve_exact(capacity).map_err(error)?;
        waiters.resize_with(capacity, || None);
        LeasedArc::try_new(
            ctx.memory().pool(Pool::Catalog),
            Self {
                token: ctx.token(),
                data,
                state: Mutex::new(SlotState {
                    request: None,
                    response: None,
                    receiver: None,
                    sender: None,
                    closed: false,
                    active: false,
                    abandoned: false,
                    waiters,
                    next_waiter: 0,
                    _waiter_credit: waiter_credit,
                }),
            },
        )
        .map_err(|(_, e)| error(e))
    }
    async fn call(&self, request: Request) -> Result<Response, WorkerError> {
        // Construct cancellation custody before the first registration. A parked
        // request stays in its caller's already-funded task, outside owner state.
        let mut guard = SlotCall {
            slot: self,
            waiting: None,
            admitted: false,
            armed: true,
        };
        let mut request = Some(request);
        poll_fn(|cx| {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.closed {
                return Poll::Ready(Err(error("bootstrap owner stopped")));
            }
            if guard.waiting.is_none() && (s.active || s.head().is_some()) {
                let Some(index) = s.waiters.iter().position(Option::is_none) else {
                    return Poll::Ready(Err(error("bootstrap owner unavailable")));
                };
                let Some(next) = s.next_waiter.checked_add(1) else {
                    return Poll::Ready(Err(error("bootstrap owner unavailable")));
                };
                let order = s.next_waiter;
                s.next_waiter = next;
                s.waiters[index] = Some(ControlWaiter { order, waker: None });
                guard.waiting = Some((index, order));
            }
            let head = s.head();
            if !s.active && (guard.waiting.is_none() || guard.waiting.map(|(i, _)| i) == head) {
                if let Some((index, order)) = guard.waiting.take() {
                    assert_eq!(s.waiters[index].as_ref().map(|w| w.order), Some(order));
                    s.waiters[index] = None;
                }
                // Removing the head and claiming the cell are atomic: a fresh
                // arrival cannot barge while the previously woken head is idle.
                s.active = true;
                s.abandoned = false;
                s.request = request.take();
                guard.admitted = true;
                let wake = s.receiver.take();
                drop(s);
                if let Some(w) = wake {
                    w.wake();
                }
                Poll::Ready(Ok(()))
            } else {
                let (index, order) = guard.waiting.expect("parked control caller");
                let waiter = s.waiters[index]
                    .as_mut()
                    .expect("registered control caller");
                assert_eq!(waiter.order, order);
                waiter.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await?;
        poll_fn(|cx| {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(r) = s.response.take() {
                s.active = false;
                s.sender = None;
                guard.armed = false;
                let wake = s.wake_head();
                drop(s);
                if let Some(w) = wake {
                    w.wake();
                }
                Poll::Ready(r)
            } else if s.closed {
                Poll::Ready(Err(error("bootstrap owner stopped")))
            } else {
                s.sender = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
    async fn next(&self, ctx: &ShardContext) -> Result<Option<Request>, WorkerError> {
        let mut stop = ctx.stop()?;
        poll_fn(|cx| {
            use std::{future::Future, pin::Pin};
            if Pin::new(&mut stop).poll(cx).is_ready() {
                return Poll::Ready(Ok(None));
            }
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(r) = s.request.take() {
                Poll::Ready(Ok(Some(r)))
            } else {
                s.receiver = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
    fn complete(&self, response: Result<Response, WorkerError>) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let wake = if s.abandoned {
            drop(response);
            s.active = false;
            s.abandoned = false;
            s.sender = None;
            s.wake_head()
        } else {
            s.response = Some(response);
            s.sender.take()
        };
        drop(s);
        if let Some(w) = wake {
            w.wake();
        }
    }
    fn close(&self) {
        let (sender, count) = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.closed = true;
            (s.sender.take(), s.waiters.len())
        };
        if let Some(w) = sender {
            w.wake();
        }
        // No allocation on Closing. Each wake runs after releasing the lock.
        for index in 0..count {
            let wake = self.state.lock().unwrap_or_else(|e| e.into_inner()).waiters[index]
                .as_mut()
                .and_then(|w| w.waker.take());
            if let Some(w) = wake {
                w.wake();
            }
        }
    }
}
struct SlotCall<'a> {
    slot: &'a Slot,
    waiting: Option<(usize, u64)>,
    admitted: bool,
    armed: bool,
}
impl Drop for SlotCall<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut s = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
            let wake = if let Some((index, order)) = self.waiting.take() {
                assert_eq!(s.waiters[index].as_ref().map(|w| w.order), Some(order));
                s.waiters[index] = None;
                s.wake_head()
            } else if self.admitted {
                s.sender = None;
                if s.response.take().is_some() {
                    s.active = false;
                    s.wake_head()
                } else {
                    // Accepted work retains the cell through actual completion.
                    s.abandoned = true;
                    None
                }
            } else {
                None
            };
            drop(s);
            if let Some(w) = wake {
                w.wake();
            }
        }
    }
}
struct SlotGuard(LeasedArc<Slot>);
impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.0.get().close();
    }
}
async fn run(
    ctx: ShardContext,
    hub: Arc<Hub>,
    definition: Arc<Definition>,
    tx: mpsc::SyncSender<Result<Serving, WorkerError>>,
    network: bool,
) -> Result<(), WorkerError> {
    let (data, mut receiver) = crate::routing::sparse_mailbox::<128, 32>(&ctx).map_err(error)?;
    let slot = Slot::new(&ctx, data)?;
    let _guard = SlotGuard(slot.try_clone().map_err(error)?);
    let hub_credit = ctx
        .memory()
        .pool(Pool::Catalog)
        .try_reserve(Capacity::new(size_of::<Hub>() as u64, 1))
        .map_err(error)?;
    {
        let mut h = hub.state.lock().unwrap_or_else(|e| e.into_inner());
        h.slots[ctx.shard()] = Some(slot.try_clone().map_err(error)?);
        if let Some(w) = h.waiter.take() {
            w.wake();
        }
    }
    let mut owner = owner::Owner::new(&ctx)?;
    if ctx.shard() != 0 {
        owner.serve(slot.get(), &mut receiver).await?;
        drop(owner);
        drop(hub_credit);
        hub.state.lock().unwrap_or_else(|e| e.into_inner()).slots[ctx.shard()].take();
        return Ok(());
    }
    let mut startup_stop = ctx.stop()?;
    let slots = poll_fn(|cx| {
        use std::{future::Future, pin::Pin};
        if Pin::new(&mut startup_stop).poll(cx).is_ready() {
            return Poll::Ready(Err(error("startup closed before owners initialized")));
        }
        let mut h = hub.state.lock().unwrap_or_else(|e| e.into_inner());
        if h.slots[..ctx.config().raw().shards as usize]
            .iter()
            .all(Option::is_some)
        {
            Poll::Ready(Ok(std::array::from_fn::<_, 2, _>(|i| {
                h.slots[i].as_ref().map(|s| s.try_clone())
            })))
        } else {
            h.waiter = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await?;
    drop(startup_stop);
    let remote = if ctx.config().raw().shards == 2 {
        Some(
            slots[1]
                .as_ref()
                .unwrap()
                .as_ref()
                .map_err(error)?
                .try_clone()
                .map_err(error)?,
        )
    } else {
        None
    };
    drop(slots);
    let input = ctx
        .memory()
        .pool(Pool::Catalog)
        .try_reserve(Capacity::new(definition.charged_bytes(), 1))
        .map_err(error)?;
    let io = owner.io.clone();
    let acquisition = RootLease::acquire(&ctx, &io, &definition.root).map_err(error)?;
    let root = acquisition
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(acquisition);
    let (mut catalog, receipt) =
        Catalog::start(&ctx, &root, definition.open.clone()).map_err(error)?;
    let initial = view(receipt.await.map_err(error)?)?;
    let result = coordinate(
        &ctx,
        &definition,
        &catalog,
        initial,
        &mut owner,
        remote.as_ref(),
    )
    .await;
    match result {
        Ok((serving, discovery)) => {
            owner.catalog = Some(catalog);
            if network {
                let started = network::start(
                    &ctx,
                    &serving.listeners,
                    discovery,
                    [
                        Some(slot.try_clone().map_err(error)?),
                        remote
                            .as_ref()
                            .map(|s| s.try_clone())
                            .transpose()
                            .map_err(error)?,
                    ],
                )
                .await;
                if let Err(e) = started {
                    tx.try_send(Err(e.clone())).map_err(error)?;
                    owner.catalog.as_mut().expect("catalog owner").close();
                    return Err(e);
                }
            }
            tx.try_send(Ok(serving)).map_err(error)?;
            owner.serve(slot.get(), &mut receiver).await?;
        }
        Err(e) => {
            let message = e.clone();
            tx.try_send(Err(message)).map_err(error)?;
            catalog.close();
            return Err(e);
        }
    }
    owner.catalog.as_mut().expect("catalog owner").close();
    drop(owner);
    drop(root);
    drop(io);
    drop(input);
    drop(remote);
    hub.state.lock().unwrap_or_else(|e| e.into_inner()).slots[0].take();
    drop(hub_credit);
    Ok(())
}
fn view(result: CatalogResult) -> Result<CatalogView, WorkerError> {
    if let CatalogResult::View(v) = result {
        Ok(v)
    } else {
        Err(error("unexpected catalog result"))
    }
}
async fn change(catalog: &Catalog, command: Command) -> Result<CatalogView, WorkerError> {
    view(
        catalog
            .submit(command)
            .map_err(error)?
            .await
            .map_err(error)?,
    )
}
fn operation(boot: [u8; 16], kind: u8, topic: crate::identity::TopicId, index: i32) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(boot);
    h.update([kind]);
    h.update(topic.as_bytes());
    h.update(index.to_le_bytes());
    let digest = h.finalize();
    let mut out = [0; 16];
    out.copy_from_slice(&digest[..16]);
    out
}
async fn dispatch(
    owner: &mut owner::Owner,
    remote: Option<&LeasedArc<Slot>>,
    shard: usize,
    request: Request,
) -> Result<Response, WorkerError> {
    if shard == 0 {
        owner.execute(request)?.await
    } else {
        remote
            .ok_or_else(|| error("missing owner"))?
            .get()
            .call(request)
            .await
    }
}
async fn coordinate(
    ctx: &ShardContext,
    d: &Definition,
    catalog: &Catalog,
    mut current: CatalogView,
    owner: &mut owner::Owner,
    remote: Option<&LeasedArc<Slot>>,
) -> Result<(Serving, crate::protocol::Discovery), WorkerError> {
    // The deployment definition is the complete immutable topic set; omissions
    // and changed configs/UUIDs do not silently alter durable authority.
    if current.internal_topic() != d.internal_topic {
        return Err(error("coordinator identity conflicts with deployment"));
    }
    for saved in current.topics() {
        if !d.topics.iter().any(|t| t == saved.definition()) {
            return Err(error(
                "persisted topic conflicts with deployment definition",
            ));
        }
    }
    let p = current.preconditions();
    drop(current);
    current = change(
        catalog,
        Command::BeginBoot {
            expected: p,
            operation: d.boot_operation,
        },
    )
    .await?;
    let authority = catalog
        .producer_authority(current.preconditions())
        .map_err(error)?;
    owner
        .execute(Request::ProducerAuthority(authority.clone()))?
        .await?;
    if let Some(remote) = remote {
        remote
            .get()
            .call(Request::ProducerAuthority(authority))
            .await?;
    }
    for t in &d.topics {
        if !current.topics().iter().any(|old| old.definition() == t) {
            let p = current.preconditions();
            drop(current);
            current = change(
                catalog,
                Command::CreateTopic {
                    expected: p,
                    definition: t.clone(),
                },
            )
            .await?;
        }
    }
    #[cfg(test)]
    tests::pause(ctx, "preparing").await?;
    let route_credit = ctx
        .memory()
        .pool(Pool::Catalog)
        .try_reserve(Capacity::new(
            (size_of::<crate::protocol::Discovery>()
                + 32
                + d.topics.len() * size_of::<crate::protocol::Topic>()
                + d.topics
                    .iter()
                    .map(|t| {
                        t.name.len() + t.partitions as usize * size_of::<crate::routing::Binding>()
                    })
                    .sum::<usize>()) as u64,
            1,
        ))
        .map_err(error)?;
    let mut discovered = Vec::new();
    discovered
        .try_reserve_exact(d.topics.len())
        .map_err(error)?;
    let mut ordinal = 0usize;
    let mut owner_partitions = [0u64; 2];
    for t in &d.topics {
        let mut routes = Vec::new();
        routes
            .try_reserve_exact(t.partitions as usize)
            .map_err(error)?;
        let active = current
            .topics()
            .iter()
            .find(|old| old.definition().id == t.id)
            .ok_or_else(|| error("missing topic"))?
            .is_active();
        if !active {
            let credit = ctx
                .memory()
                .pool(Pool::Catalog)
                .try_reserve(Capacity::new(
                    u64::from(t.partitions) * size_of::<PreparedStorage>() as u64,
                    1,
                ))
                .map_err(error)?;
            let mut receipts = Vec::new();
            receipts
                .try_reserve_exact(t.partitions as usize)
                .map_err(error)?;
            for index in 0..t.partitions as i32 {
                let p = current.preconditions();
                drop(current);
                let result = catalog
                    .submit(Command::RecoverCreation {
                        expected: p,
                        topic: t.id,
                        partition: index,
                        operation: t.operation,
                    })
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let receipt = if let CatalogResult::Creation(r) = result {
                    r
                } else {
                    return Err(error("creation authority unavailable"));
                };
                let evidence = match dispatch(
                    owner,
                    remote,
                    (ordinal + index as usize) % ctx.config().raw().shards as usize,
                    Request::Prepare {
                        receipt,
                        config: t.config,
                        boot: p.incarnation,
                    },
                )
                .await?
                {
                    Response::Prepared(e) => e,
                    _ => return Err(error("missing preparation receipt")),
                };
                current = change(
                    catalog,
                    Command::RecordPrepared {
                        expected: p,
                        operation: operation(d.boot_operation, 1, t.id, index),
                        evidence,
                    },
                )
                .await?;
                receipts.push(evidence);
                #[cfg(test)]
                tests::pause(ctx, "prepared").await?;
            }
            let p = current.preconditions();
            drop(current);
            current = change(
                catalog,
                Command::ActivateTopic {
                    expected: p,
                    topic: t.id,
                    operation: operation(d.boot_operation, 2, t.id, 0),
                    receipts,
                },
            )
            .await?;
            drop(credit);
            #[cfg(test)]
            tests::pause(ctx, "active").await?;
        }
        for index in 0..t.partitions as i32 {
            let p = current.preconditions();
            drop(current);
            let partition = crate::identity::PartitionId::new(p.identity.cluster, t.id, index)
                .map_err(error)?;
            let request = if active {
                let result = catalog
                    .submit(Command::RecoverStorage {
                        expected: p,
                        topic: t.id,
                        partition: index,
                        operation: t.operation,
                    })
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let receipt = if let CatalogResult::Storage(r) = result {
                    r
                } else {
                    return Err(error("active storage authority unavailable"));
                };
                Request::Recover {
                    receipt,
                    config: t.config,
                    boot: p.incarnation,
                }
            } else {
                Request::Start { partition }
            };
            let evidence = match dispatch(
                owner,
                remote,
                (ordinal + index as usize) % ctx.config().raw().shards as usize,
                request,
            )
            .await?
            {
                Response::Ready(e) => e,
                _ => return Err(error("missing startup receipt")),
            };
            #[cfg(test)]
            tests::pause(ctx, "epoch").await?;
            routes.push(crate::routing::Binding {
                partition: evidence.identity.partition,
                owner: if evidence.shard == 0 {
                    ctx.token()
                } else {
                    remote
                        .ok_or_else(|| error("missing remote discovery owner"))?
                        .get()
                        .token
                        .clone()
                },
                assignment: crate::identity::AssignmentGeneration::new(1).map_err(error)?,
                config: crate::identity::ConfigVersion::new(evidence.config).map_err(error)?,
                epoch: crate::identity::LeaderEpoch::new(evidence.epoch).map_err(error)?,
            });
            owner_partitions[evidence.shard] += 1;
            current = change(
                catalog,
                Command::RecordReady {
                    expected: p,
                    operation: operation(d.boot_operation, 3, t.id, index),
                    evidence,
                },
            )
            .await?;
            #[cfg(test)]
            tests::pause(ctx, "ready").await?;
        }
        discovered.push(crate::protocol::Topic {
            name: t.name.clone(),
            id: t.id,
            internal: t.id == d.internal_topic,
            routes,
            route_start: ordinal,
        });
        ordinal += t.partitions as usize;
    }
    let p = current.preconditions();
    let internal = current.internal_topic();
    drop(current);
    current = change(
        catalog,
        Command::FinishBoot {
            expected: p,
            operation: operation(d.boot_operation, 4, internal, 0),
        },
    )
    .await?;
    #[cfg(test)]
    tests::pause(ctx, "serving").await?;
    if current.is_bootstrapping() {
        return Err(error("bootstrap remains nonserving"));
    }
    let identity = current.preconditions().identity;
    let discovery = crate::protocol::Discovery {
        coordinator_buckets: current.coordinator_buckets(),
        coordinator_mapping_version: current.coordinator_mapping_version(),
        fetch: crate::protocol::fetch_session::Cache::new(
            ctx.memory().pool(Pool::Response),
            ctx.config().raw().limits.fetch_sessions as usize,
        )?,
        broker: identity.broker_id,
        cluster: format!("{:032x}", identity.cluster.get()),
        topics: discovered,
        _credit: route_credit,
    };
    Ok((
        Serving {
            catalog: current.preconditions(),
            partitions: ordinal as u64,
            owner_partitions,
            listeners: d.listeners.clone(),
        },
        discovery,
    ))
}
