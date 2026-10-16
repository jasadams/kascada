//! Bounded single-node durable metadata authority, below broker activation.
//! SQLite is exclusively owned by one worker; no shard executes synchronous SQL.
mod sql;
#[cfg(test)]
mod tests;

use crate::{
    identity::{BrokerUuid, ClusterId, DirectoryId, TopicId},
    resources::{Budget, Capacity, Count, Lease, Pool, ReserveError},
    runtime::{ShardContext, WorkerError},
    storage::{PreparedStorage, creation::CreationIntent, root::RootLease},
};
use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
        mpsc,
    },
    task::{Context, Poll, Waker},
};

pub const SCHEMA_VERSION: i64 = 2;
pub const APPLICATION_ID: i64 = 0x4b415343;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatalogIdentity {
    pub cluster: ClusterId,
    pub broker: BrokerUuid,
    pub broker_id: i32,
    pub directory: DirectoryId,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TopicConfig {
    pub max_message_bytes: u64,
    pub retention_ms: i64,
    pub retention_bytes: Option<u64>,
    pub segment_bytes: u64,
    pub segment_ms: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicDefinition {
    pub name: String,
    pub id: TopicId,
    pub partitions: u32,
    pub config: TopicConfig,
    pub operation: [u8; 16],
    pub broker_time: i64,
}
/// Format is explicit and accepted only on an empty directory. Initial internal
/// topic definition fixes the coordinator layout before any storage preparation.
#[derive(Clone, Debug)]
pub enum OpenMode {
    Format {
        identity: CatalogIdentity,
        internal_topic: TopicDefinition,
    },
    Existing {
        identity: CatalogIdentity,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Preconditions {
    pub identity: CatalogIdentity,
    pub revision: u64,
    pub incarnation: u64,
}
#[derive(Debug)]
pub enum CatalogError {
    Pressure(ReserveError),
    Invalid,
    Identity,
    Schema,
    Stale,
    Conflict,
    Exhausted,
    Closed,
    /// Accepted SQL failure: do not infer whether durable authority changed.
    Unknown,
    System(std::io::Error),
    Sql(rusqlite::Error),
}
impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "catalog: {self:?}")
    }
}
impl std::error::Error for CatalogError {}
impl From<ReserveError> for CatalogError {
    fn from(e: ReserveError) -> Self {
        Self::Pressure(e)
    }
}
impl From<rusqlite::Error> for CatalogError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sql(e)
    }
}
impl From<std::io::Error> for CatalogError {
    fn from(e: std::io::Error) -> Self {
        Self::System(e)
    }
}

#[derive(Debug)]
pub struct TopicView {
    definition: TopicDefinition,
    creation_revision: u64,
    creation_incarnation: u64,
    prepared_partitions: u32,
    active: bool,
}
/// A complete immutable revision. Its memory/count credit stays until drop.
#[derive(Debug)]
pub struct CatalogView {
    preconditions: Preconditions,
    internal_topic: TopicId,
    coordinator_buckets: u32,
    producer_high_water: i64,
    producer_expiration_ms: u64,
    offset_retention_ms: u64,
    topics: Vec<TopicView>,
    serving: bool,
    _lease: Credits,
}
#[derive(Debug)]
pub struct SqliteQualification {
    version: String,
    source_id: String,
    compile_options: Vec<String>,
    journal_mode: String,
    synchronous: i64,
    foreign_keys: i64,
    mmap_size: i64,
    cache_size: i64,
    page_size: i64,
    max_page_count: i64,
    hard_heap_limit: i64,
    heap_used: i64,
    heap_high_water: i64,
    _lease: Credits,
}
/// Opaque exact catalog commit/recovery witness. No volatile public constructor.
pub struct CommittedCreation {
    pub(crate) intent: CreationIntent,
    pub(crate) root: RootLease,
    pub(crate) fence: Arc<Fence>,
    pub(crate) boot: u64,
    pub(crate) observed_revision: u64,
    internal_topic: TopicId,
    coordinator_buckets: u32,
    pub(crate) _lease: Credits,
}
impl CommittedCreation {
    pub fn intent(&self) -> &CreationIntent {
        &self.intent
    }
    pub(crate) fn current(&self) -> bool {
        !self.fence.closed.load(Ordering::Acquire)
            && self.fence.mutations.load(Ordering::Acquire) == 0
            && self.fence.incarnation.load(Ordering::Acquire) == self.boot
            && self.fence.revision.load(Ordering::Acquire) == self.observed_revision
    }
}
/// Immutable catalog role attestation, retained in the exact storage scope.
/// Only catalog receipt consumption or isolated test authority can mint it.
pub(crate) struct PartitionRole {
    fence: Option<Arc<Fence>>,
    identity: crate::codec::envelope::StorageIdentity,
    boot: u64,
    internal: bool,
    buckets: u32,
    _credit: Lease,
}
impl PartitionRole {
    pub(crate) fn from_creation(
        receipt: &CommittedCreation,
        ctx: &ShardContext,
    ) -> Result<Self, CatalogError> {
        if !receipt.current() || receipt.coordinator_buckets == 0 {
            return Err(CatalogError::Stale);
        }
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<Self>() as u64, 1))?;
        let identity = receipt.intent.identity;
        let internal = identity.partition.topic() == receipt.internal_topic;
        if internal && identity.partition.index() as u32 >= receipt.coordinator_buckets {
            return Err(CatalogError::Identity);
        }
        Ok(Self {
            fence: Some(receipt.fence.clone()),
            identity,
            boot: receipt.boot,
            internal,
            buckets: receipt.coordinator_buckets,
            _credit: credit,
        })
    }
    pub(crate) fn same(&self, other: &Self) -> bool {
        self.identity == other.identity
            && self.boot == other.boot
            && self.internal == other.internal
            && self.buckets == other.buckets
            && match (&self.fence, &other.fence) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
    }
    pub(crate) fn check(
        &self,
        identity: crate::codec::envelope::StorageIdentity,
        boot: u64,
    ) -> Result<Option<(u32, u32)>, CatalogError> {
        if self.identity != identity
            || self.boot != boot
            || self.fence.as_ref().is_some_and(|f| {
                f.closed.load(Ordering::Acquire)
                    || f.incarnation.load(Ordering::Acquire) != self.boot
            })
        {
            return Err(CatalogError::Stale);
        }
        Ok(self
            .internal
            .then_some((identity.partition.index() as u32, self.buckets)))
    }
    #[cfg(test)]
    pub(crate) fn fixture(
        owner: &crate::storage::PartitionOwner,
        internal: bool,
        buckets: u32,
    ) -> Result<Self, CatalogError> {
        if buckets == 0 || (internal && owner.identity().partition.index() as u32 >= buckets) {
            return Err(CatalogError::Identity);
        }
        Ok(Self {
            fence: None,
            identity: owner.identity(),
            boot: owner.authority().broker_incarnation(),
            internal,
            buckets,
            _credit: owner
                .context()
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(size_of::<Self>() as u64, 1))?,
        })
    }
}
/// Exact Active partition authority recovered only by the catalog worker.
pub struct CommittedStorage {
    pub(crate) creation: CommittedCreation,
    pub(crate) epoch: crate::identity::LeaderEpoch,
}
impl CommittedStorage {
    pub fn intent(&self) -> &CreationIntent {
        self.creation.intent()
    }
    pub fn epoch(&self) -> crate::identity::LeaderEpoch {
        self.epoch
    }
}
/// Read-only publication of catalog-issued identities. This grants no sequence,
/// retry or partition epoch authority. Only SQL commit/recovery advances it.
#[derive(Clone)]
pub(crate) struct ProducerAuthority {
    fence: Arc<Fence>,
    identity: CatalogIdentity,
    boot: u64,
}
impl ProducerAuthority {
    pub(crate) fn check(
        &self,
        identity: crate::codec::envelope::StorageIdentity,
        boot: u64,
        pid: i64,
    ) -> Result<(), CatalogError> {
        if self.fence.closed.load(Ordering::Acquire)
            || self.fence.incarnation.load(Ordering::Acquire) != self.boot
            || boot != self.boot
            || identity.partition.cluster() != self.identity.cluster
            || identity.broker != self.identity.broker
            || identity.directory != self.identity.directory
        {
            return Err(CatalogError::Stale);
        }
        if pid >= 0 && pid <= self.fence.producer_high.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(CatalogError::Invalid)
        }
    }
}
/// A durably burned producer-ID range; no partition retry semantics follow.
#[derive(Debug)]
pub struct ProducerReservation {
    first: i64,
    last: i64,
    revision: u64,
    _lease: Credits,
}
pub enum CatalogResult {
    View(CatalogView),
    Creation(CommittedCreation),
    Storage(CommittedStorage),
    ProducerRange(ProducerReservation),
    Qualification(SqliteQualification),
}
// Keep the fixed evidence inline: the admitted envelope funds its full size;
// boxing would require another caller-side allocation before admission.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum Command {
    #[cfg(test)]
    FixtureRollback,
    #[cfg(test)]
    FixtureHeapPressure {
        observed: Arc<std::sync::atomic::AtomicBool>,
    },
    #[cfg(test)]
    FixtureHold {
        gate: Arc<FixtureGate>,
    },
    #[cfg(test)]
    FixturePause {
        marker: std::path::PathBuf,
        after_commit: bool,
    },
    View,
    Qualification,
    BeginBoot {
        expected: Preconditions,
        operation: [u8; 16],
    },
    CreateTopic {
        expected: Preconditions,
        definition: TopicDefinition,
    },
    RecoverCreation {
        expected: Preconditions,
        topic: TopicId,
        partition: i32,
        operation: [u8; 16],
    },
    RecordPrepared {
        expected: Preconditions,
        operation: [u8; 16],
        evidence: PreparedStorage,
    },
    ActivateTopic {
        expected: Preconditions,
        topic: TopicId,
        operation: [u8; 16],
        receipts: Vec<PreparedStorage>,
    },
    RecoverStorage {
        expected: Preconditions,
        topic: TopicId,
        partition: i32,
        operation: [u8; 16],
    },
    RecordReady {
        expected: Preconditions,
        operation: [u8; 16],
        evidence: crate::storage::append::StartupStorage,
    },
    FinishBoot {
        expected: Preconditions,
        operation: [u8; 16],
    },
    ReserveProducerIds {
        expected: Preconditions,
        operation: [u8; 16],
        count: u32,
    },
}
struct Reply<T> {
    result: Option<T>,
    waker: Option<Waker>,
}
struct Output<T>(Arc<Mutex<Reply<T>>>);
impl<T> Output<T> {
    fn complete(self, result: T) {
        let wake = {
            let mut r = self.0.lock().unwrap_or_else(|e| e.into_inner());
            r.result = Some(result);
            r.waker.take()
        };
        if let Some(w) = wake {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| w.wake()));
        }
    }
}
/// Dropping response interest leaves accepted work with the authority worker.
pub struct CatalogReceipt<T> {
    reply: Arc<Mutex<Reply<T>>>,
}
impl<T> Future for CatalogReceipt<T> {
    type Output = T;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let mut r = self.reply.lock().unwrap_or_else(|e| e.into_inner());
        match r.result.take() {
            Some(v) => Poll::Ready(v),
            None => {
                r.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}
fn reply<T>() -> (CatalogReceipt<T>, Output<T>) {
    let r = Arc::new(Mutex::new(Reply {
        result: None,
        waker: None,
    }));
    (CatalogReceipt { reply: r.clone() }, Output(r))
}
pub(crate) struct Fence {
    closed: AtomicBool,
    incarnation: AtomicU64,
    revision: AtomicU64,
    mutations: AtomicU64,
    producer_high: AtomicI64,
    // Publication credit follows the last authority reader, including shutdown.
    _publication: Lease,
}
#[derive(Debug)]
pub(crate) struct Credits {
    _quota: Lease,
    _memory: Lease,
    _count: Lease,
}
fn credits(
    quota: &Budget,
    memory: &Budget,
    count: &Budget,
    bytes: u64,
    items: u64,
) -> Result<Credits, CatalogError> {
    let q = quota.try_reserve(Capacity::new(bytes, items))?;
    let m = memory.try_reserve(Capacity::new(bytes, 0))?;
    Ok(Credits {
        _quota: q,
        _memory: m,
        _count: count.try_reserve(Capacity::new(0, items))?,
    })
}
struct Mutation {
    fence: Arc<Fence>,
}
impl Drop for Mutation {
    fn drop(&mut self) {
        self.fence.mutations.fetch_sub(1, Ordering::AcqRel);
    }
}
struct Envelope {
    command: Command,
    output: Output<Result<CatalogResult, CatalogError>>,
    _command: Credits,
    result: Credits,
    _mutation: Option<Mutation>,
}
#[derive(Clone)]
struct Limits {
    topics: u64,
    partitions: u64,
    operations: u64,
    intents: u64,
    view_bytes: u64,
    command_bytes: u64,
    disk_bytes: u64,
    cache_bytes: u64,
    producer_expiration_ms: u64,
    offset_retention_ms: u64,
    native_batch_bytes: u64,
}
/// Owner-local handle. Its tracked supervisor joins SQLite through the existing
/// bounded filesystem helper, retaining root custody until the actual join.
pub struct Catalog {
    identity: CatalogIdentity,
    sender: Option<mpsc::SyncSender<Envelope>>,
    commands: Budget,
    command_count: Budget,
    views: Budget,
    view_count: Budget,
    memory: Budget,
    limits: Limits,
    fence: Arc<Fence>,
    ctx: ShardContext,
    _owner: PhantomData<Rc<()>>,
}
impl Catalog {
    pub fn start(
        ctx: &ShardContext,
        root: &RootLease,
        mode: OpenMode,
    ) -> Result<(Self, CatalogReceipt<Result<CatalogResult, CatalogError>>), CatalogError> {
        root.validate(ctx).map_err(|_| CatalogError::Identity)?;
        if root.control.get().catalog_claimed.load(Ordering::Acquire) {
            return Err(CatalogError::Conflict);
        }
        let raw = ctx.config().raw();
        let l = &raw.limits;
        let limits = Limits {
            topics: l.topics,
            partitions: l.partitions,
            operations: l.operations,
            intents: l.lifecycle_intents,
            view_bytes: l.catalog_view_bytes,
            command_bytes: l.catalog_command_result_bytes,
            disk_bytes: raw.disk.catalog_journal_bytes,
            cache_bytes: l.sql_cache_bytes,
            producer_expiration_ms: raw.topic.producer_expiration_ms,
            offset_retention_ms: raw.topic.offset_retention_ms,
            native_batch_bytes: l.native_batch_bytes,
        };
        validate_mode(&mode, &limits)?;
        let identity = match &mode {
            OpenMode::Format { identity, .. } | OpenMode::Existing { identity } => *identity,
        };
        let memory = ctx.memory().pool(Pool::Catalog).clone();
        let commands = Budget::try_new(
            &memory,
            Capacity::new(l.catalog_command_result_bytes, l.catalog_commands),
        )?;
        let views = Budget::try_new(
            &memory,
            Capacity::new(l.catalog_views * l.catalog_view_bytes, l.catalog_views),
        )?;
        let worker_memory = memory.try_reserve(Capacity::new(l.sql_cache_bytes + 512 * 1024, 1))?;
        let publication = memory.try_reserve(Capacity::new(l.catalog_publication_bytes, 1))?;
        let command_count = ctx.counts().budget(Count::CatalogCommands).clone();
        let view_count = ctx.counts().budget(Count::CatalogViews).clone();
        let startup = credits(&views, &memory, &view_count, l.catalog_view_bytes, 1)?;
        let descriptors = ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 3))?;
        let queue_memory = memory.try_reserve(Capacity::new(
            l.catalog_commands * std::mem::size_of::<Envelope>() as u64 + 4096,
            1,
        ))?;
        let pending_database = ctx
            .disk()
            .try_preclaim_object(crate::disk::DiskClass::Catalog, limits.disk_bytes / 2)?;
        let pending_journal = ctx.disk().try_preclaim_object(
            crate::disk::DiskClass::Catalog,
            limits.disk_bytes - limits.disk_bytes / 2,
        )?;
        let root_worker = root.try_clone()?;
        let root_join = root.try_clone()?;
        let worker_limits = limits.clone();
        let fence = Arc::new(Fence {
            closed: AtomicBool::new(false),
            incarnation: AtomicU64::new(0),
            revision: AtomicU64::new(0),
            mutations: AtomicU64::new(0),
            producer_high: AtomicI64::new(-1),
            _publication: publication,
        });
        let worker_fence = fence.clone();
        let (sender, receiver) = mpsc::sync_channel(l.catalog_commands as usize);
        let (receipt, output) = reply();
        let (finished, finish_output) = reply();
        let (joined, join_output) = reply();
        let mut capacity = ctx.file_helpers().capacity_waiter()?;
        let helpers = ctx.file_helpers().clone();
        // Reserve tracked supervision before spawning an unjoinable thread.
        let permit = ctx.reserve_task(4096)?;
        if root
            .control
            .get()
            .catalog_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(CatalogError::Conflict);
        }
        let database = pending_database.retain();
        let journal = pending_journal.retain();
        let thread = std::thread::Builder::new()
            .name("kascada-catalog".into())
            .stack_size(512 * 1024)
            .spawn(move || {
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    sql::worker(
                        root_worker,
                        mode,
                        worker_limits,
                        worker_fence.clone(),
                        receiver,
                        output,
                        startup,
                    );
                }));
                worker_fence.closed.store(true, Ordering::Release);
                drop((worker_memory, queue_memory, descriptors));
                finish_output.complete(outcome.is_ok());
            })?;
        let supervisor = async move {
            let normal = finished.await;
            let mut job = JoinJob {
                thread: Some(thread),
                root: Some(root_join),
                output: Some(join_output),
                normal,
            };
            loop {
                capacity.reset();
                match helpers.dispatch(job) {
                    Ok(()) => break,
                    Err(e) => {
                        job = e.0;
                        if helpers.is_closed() {
                            return Err(WorkerError("catalog join helper closed".into()));
                        }
                        capacity
                            .wait()
                            .await
                            .map_err(|e| WorkerError(e.to_string()))?;
                    }
                }
            }
            let success = joined.await;
            // Persisted SQLite objects are not removed by closing the worker.
            // Canonical PhysicalDisk therefore strands credit conservatively.
            drop((database, journal));
            if success {
                Ok(())
            } else {
                Err(WorkerError("catalog worker failed".into()))
            }
        };
        // The permit was reserved above and owner execution cannot change here.
        if let Err((_, _, e)) = permit.launch(supervisor) {
            return Err(e.into());
        }
        Ok((
            Self {
                identity,
                sender: Some(sender),
                commands,
                command_count,
                views,
                view_count,
                memory,
                limits,
                fence,
                ctx: ctx.clone(),
                _owner: PhantomData,
            },
            receipt,
        ))
    }
    pub(crate) fn producer_authority(
        &self,
        expected: Preconditions,
    ) -> Result<ProducerAuthority, CatalogError> {
        if expected.identity != self.identity
            || self.fence.closed.load(Ordering::Acquire)
            || self.fence.incarnation.load(Ordering::Acquire) != expected.incarnation
            || self.fence.revision.load(Ordering::Acquire) != expected.revision
        {
            return Err(CatalogError::Stale);
        }
        Ok(ProducerAuthority {
            fence: self.fence.clone(),
            identity: expected.identity,
            boot: expected.incarnation,
        })
    }
    pub fn submit(
        &self,
        command: Command,
    ) -> Result<CatalogReceipt<Result<CatalogResult, CatalogError>>, CatalogError> {
        if self.ctx.validate(&self.ctx.token()).is_err()
            || self.fence.closed.load(Ordering::Acquire)
        {
            return Err(CatalogError::Closed);
        }
        validate_command(&command, &self.limits)?;
        let bytes = command_size(&command);
        let command_lease = credits(&self.commands, &self.memory, &self.command_count, bytes, 1)?;
        let result = credits(
            &self.views,
            &self.memory,
            &self.view_count,
            self.limits.view_bytes,
            1,
        )?;
        let (receipt, output) = reply();
        let mutation = if matches!(
            command,
            Command::BeginBoot { .. }
                | Command::CreateTopic { .. }
                | Command::RecordPrepared { .. }
                | Command::ActivateTopic { .. }
                | Command::RecordReady { .. }
                | Command::FinishBoot { .. }
                | Command::ReserveProducerIds { .. }
        ) {
            self.fence
                .mutations
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
                .map_err(|_| CatalogError::Exhausted)?;
            Some(Mutation {
                fence: self.fence.clone(),
            })
        } else {
            None
        };
        let envelope = Envelope {
            command,
            output,
            _command: command_lease,
            result,
            _mutation: mutation,
        };
        match self
            .sender
            .as_ref()
            .ok_or(CatalogError::Closed)?
            .try_send(envelope)
        {
            Ok(()) => Ok(receipt),
            Err(mpsc::TrySendError::Full(_)) => {
                Err(CatalogError::Pressure(ReserveError::Exhausted))
            }
            Err(mpsc::TrySendError::Disconnected(_)) => Err(CatalogError::Closed),
        }
    }
    /// Close admission without blocking the executor. The independently tracked
    /// supervisor drains accepted commands and physically joins the SQL thread.
    pub fn close(&mut self) {
        self.sender.take();
        self.fence.closed.store(true, Ordering::Release);
    }
}
impl Drop for Catalog {
    fn drop(&mut self) {
        self.close();
    }
}
struct JoinJob {
    thread: Option<std::thread::JoinHandle<()>>,
    root: Option<RootLease>,
    output: Option<Output<bool>>,
    normal: bool,
}
impl compio::driver::Dispatchable for JoinJob {
    fn run(mut self: Box<Self>) {
        let joined = self.thread.take().expect("join thread").join().is_ok();
        drop(self.root.take());
        self.output
            .take()
            .expect("join output")
            .complete(joined && self.normal);
    }
}
fn valid_id(op: [u8; 16]) -> bool {
    op != [0; 16]
}
fn command_size(c: &Command) -> u64 {
    std::mem::size_of::<Envelope>() as u64
        + match c {
            #[cfg(test)]
            Command::FixturePause { marker, .. } => marker.as_os_str().len() as u64,
            Command::CreateTopic { definition, .. } => definition.name.capacity() as u64,
            Command::ActivateTopic { receipts, .. } => {
                (receipts.capacity() * std::mem::size_of::<PreparedStorage>()) as u64
            }
            _ => 0,
        }
        + 1024
}
fn validate_definition(d: &TopicDefinition, l: &Limits) -> Result<(), CatalogError> {
    if d.name.is_empty()
        || d.name.len() > 249
        || d.name == "."
        || d.name == ".."
        || !d
            .name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        || d.partitions == 0
        || u64::from(d.partitions) > l.partitions
        || !valid_id(d.operation)
        || d.broker_time < 0
        || d.config.max_message_bytes == 0
        || d.config.max_message_bytes > l.native_batch_bytes
        || d.config.segment_bytes < d.config.max_message_bytes
        || d.config.segment_ms == 0
        || d.config.retention_ms != -1
        || d.config.retention_bytes.is_some()
        || [
            d.config.max_message_bytes,
            d.config.segment_bytes,
            d.config.segment_ms,
            d.config.retention_bytes.unwrap_or(0),
        ]
        .iter()
        .any(|&n| n > i64::MAX as u64)
    {
        return Err(CatalogError::Invalid);
    }
    Ok(())
}
fn validate_mode(mode: &OpenMode, l: &Limits) -> Result<(), CatalogError> {
    let i = match mode {
        OpenMode::Format {
            identity,
            internal_topic,
        } => {
            validate_definition(internal_topic, l)?;
            identity
        }
        OpenMode::Existing { identity } => identity,
    };
    if i.broker_id < 0 || l.disk_bytes < 128 * 1024 || l.view_bytes < 4096 {
        return Err(CatalogError::Invalid);
    }
    Ok(())
}
fn validate_command(c: &Command, l: &Limits) -> Result<(), CatalogError> {
    if command_size(c) > l.command_bytes {
        return Err(CatalogError::Pressure(ReserveError::Impossible));
    }
    if let Command::CreateTopic { definition, .. } = c {
        validate_definition(definition, l)?;
    }
    match c {
        Command::ActivateTopic { operation, .. }
        | Command::RecordReady { operation, .. }
        | Command::FinishBoot { operation, .. }
        | Command::RecoverStorage { operation, .. }
        | Command::BeginBoot { operation, .. }
        | Command::ReserveProducerIds { operation, .. }
        | Command::RecoverCreation { operation, .. }
        | Command::RecordPrepared { operation, .. }
            if !valid_id(*operation) =>
        {
            Err(CatalogError::Invalid)
        }
        Command::ReserveProducerIds { count: 0, .. } => Err(CatalogError::Invalid),
        Command::RecoverCreation { partition, .. } if *partition < 0 => Err(CatalogError::Invalid),
        _ => Ok(()),
    }
}

impl TopicView {
    pub fn definition(&self) -> &TopicDefinition {
        &self.definition
    }
    pub fn creation_revision(&self) -> u64 {
        self.creation_revision
    }
    pub fn creation_incarnation(&self) -> u64 {
        self.creation_incarnation
    }
    pub fn is_active(&self) -> bool {
        self.active
    }
    pub fn prepared_partitions(&self) -> u32 {
        self.prepared_partitions
    }
}
impl CatalogView {
    pub fn preconditions(&self) -> Preconditions {
        self.preconditions
    }
    pub fn internal_topic(&self) -> TopicId {
        self.internal_topic
    }
    pub fn coordinator_buckets(&self) -> u32 {
        self.coordinator_buckets
    }
    pub fn producer_high_water(&self) -> i64 {
        self.producer_high_water
    }
    pub fn producer_expiration_ms(&self) -> u64 {
        self.producer_expiration_ms
    }
    pub fn offset_retention_ms(&self) -> u64 {
        self.offset_retention_ms
    }
    /// Schema v1 persists only the nonserving Bootstrapping lifecycle.
    pub fn is_bootstrapping(&self) -> bool {
        !self.serving
    }
    pub fn coordinator_mapping_version(&self) -> u32 {
        1
    }
    pub fn topics(&self) -> &[TopicView] {
        &self.topics
    }
}
impl ProducerReservation {
    pub fn first(&self) -> i64 {
        self.first
    }
    pub fn last(&self) -> i64 {
        self.last
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
}
impl SqliteQualification {
    pub fn version(&self) -> &str {
        &self.version
    }
    pub fn source_id(&self) -> &str {
        &self.source_id
    }
    pub fn compile_options(&self) -> &[String] {
        &self.compile_options
    }
    pub fn journal_mode(&self) -> &str {
        &self.journal_mode
    }
    pub fn synchronous(&self) -> i64 {
        self.synchronous
    }
    pub fn foreign_keys(&self) -> i64 {
        self.foreign_keys
    }
    pub fn mmap_size(&self) -> i64 {
        self.mmap_size
    }
    pub fn cache_size(&self) -> i64 {
        self.cache_size
    }
    pub fn page_size(&self) -> i64 {
        self.page_size
    }
    pub fn hard_heap_limit(&self) -> i64 {
        self.hard_heap_limit
    }
    pub fn heap_used(&self) -> i64 {
        self.heap_used
    }
    pub fn heap_high_water(&self) -> i64 {
        self.heap_high_water
    }
    pub fn max_page_count(&self) -> i64 {
        self.max_page_count
    }
}

#[cfg(test)]
#[derive(Debug)]
pub struct FixtureGate {
    entered: AtomicBool,
    release: Mutex<bool>,
    cv: std::sync::Condvar,
}
#[cfg(test)]
impl FixtureGate {
    fn new() -> Self {
        Self {
            entered: AtomicBool::new(false),
            release: Mutex::new(false),
            cv: std::sync::Condvar::new(),
        }
    }
    fn hold(&self) {
        self.entered.store(true, Ordering::Release);
        let mut release = self.release.lock().unwrap();
        while !*release {
            release = self.cv.wait(release).unwrap();
        }
    }
    fn release(&self) {
        *self.release.lock().unwrap() = true;
        self.cv.notify_one();
    }
}
