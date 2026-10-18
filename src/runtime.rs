//! Supervised dedicated local executors. Runtime readiness is not partition Serving.
use crate::disk::DiskBudgets;
use crate::resources::{
    Admission, Budget, Capacity, Count, CountBudgets, Lease, MemoryBudgets, Pool, ReserveError,
};
use crate::worker_config::{DriverMode, StartupPolicy, ValidatedWorkers, apply_current_affinity};
use compio::driver::{AsyncifyPool, DriverType, ProactorBuilder};
use compio::runtime::{JoinHandle, Runtime};
use std::{
    cell::{Cell, RefCell},
    fmt,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    rc::Rc,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll, Waker},
    thread::{self, JoinHandle as ThreadHandle, ThreadId},
    time::{Duration, Instant},
};
mod helper_tail;
pub(crate) mod timer;
pub(crate) use timer::CollectionTimer;
#[cfg(test)]
mod reap_tests;

/// Conservative fixed control envelope for the pinned handoff wrapper, pinned
/// Compio 0.1.4 task header/result, tracked-task metadata and panic terminal.
/// Dynamic future bytes are separately charged by TaskPermit::reserve_work.
pub(crate) const TASK_TERMINAL_MIN_BYTES: u64 = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerError(pub String);
impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for WorkerError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Starting,
    Ready,
    Closing,
    Draining,
    Joined,
    Failed,
}
/// Runtime-only health. Admission is a lifecycle gate, not a promise of spare
/// quota, partition Serving, protocol readiness, or durable storage availability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeSnapshot {
    pub phase: Phase,
    pub runtime_ready: bool,
    pub admission_open: bool,
    pub owners_configured: usize,
    pub owners_initialized: usize,
    pub runtimes_live: usize,
    pub owners_finished: usize,
    pub threads_joined: bool,
    pub failure_present: bool,
    pub drain_timeouts: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerSnapshot {
    pub shard: usize,
    /// Tracked children include physically terminal tasks awaiting reap.
    pub tasks: usize,
    pub tasks_high_water: usize,
    pub quota: crate::resources::BudgetSnapshot,
    pub helpers: compio::driver::PoolSnapshot,
}
#[derive(Clone, Debug)]
pub struct OwnerReport {
    pub shard: usize,
    pub driver: DriverMode,
    pub thread: ThreadId,
    pub allowed_cpus: Vec<usize>,
    /// Whole owner-lifetime helper counters, published only after helper join.
    pub helpers: Option<compio::driver::PoolSnapshot>,
}
#[derive(Clone, Debug)]
pub struct DrainReport {
    pub owners: Vec<OwnerReport>,
    pub failure: Option<WorkerError>,
}
struct State {
    phase: Phase,
    gate: bool,
    reports: Vec<Option<OwnerReport>>,
    finished: Vec<bool>,
    runtime_live: Vec<bool>,
    failure: Option<WorkerError>,
}
struct Shared {
    admitting: AtomicBool,
    state: Mutex<State>,
    changed: Condvar,
    stops: Vec<Arc<StopSignal>>,
    roots: Mutex<RootRegistry>,
    // Fixed broker-wide counters are initialized with the startup representation,
    // before worker admission. Physical object ledgers remain owner-local.
    disk: DiskBudgets,
}
impl Shared {
    fn close(&self, failure: Option<WorkerError>) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.phase == Phase::Joined {
            return;
        }
        self.admitting.store(false, Ordering::Release);
        if s.failure.is_none() {
            s.failure = failure;
        }
        s.phase = if s.failure.is_some() {
            Phase::Failed
        } else {
            Phase::Closing
        };
        s.gate = true;
        drop(s);
        let mut notified = true;
        for stop in &self.stops {
            // Visit every bounded waiter/shard even if an earlier callback panics.
            notified &= stop.request();
        }
        if !notified {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.failure.is_none() {
                state.failure = Some(WorkerError("stop notification panicked".into()));
            }
            state.phase = Phase::Failed;
        }
        self.changed.notify_all();
    }
    fn accepts(&self) -> bool {
        self.admitting.load(Ordering::Acquire)
    }
}
/// One broker storage root; its duplicated flock descriptor is supervised independently
/// of owner-local directory retirement. No root control/token is stored in this guard.
pub(crate) struct SupervisorRootGuard {
    pub(crate) file: Option<std::fs::File>,
    pub(crate) _descriptor: Lease,
    pub(crate) _native: Lease,
    pub(crate) _input: crate::buffer::SharedBuffer,
}
impl SupervisorRootGuard {
    fn retire(&mut self) -> std::io::Result<()> {
        use std::os::fd::IntoRawFd;
        if let Some(file) = self.file.take() {
            let fd = file.into_raw_fd();
            // SAFETY: this unique supervisor duplicate closes exactly once, after
            // actual owner/helper/CPU joins. Never LOCK_UN: dup shares the lock.
            if unsafe { libc::close(fd) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    }
}
impl Drop for SupervisorRootGuard {
    fn drop(&mut self) {
        let _ = self.retire();
    }
}
#[derive(Default)]
struct RootRegistry {
    reserved: bool,
    guard: Option<SupervisorRootGuard>,
}
/// Linear pre-admission reservation for the single broker root. Installation is
/// permitted during Closing because acquisition was already admitted.
pub(crate) struct RootRegistrationPermit {
    shared: Arc<Shared>,
    installed: bool,
}
impl RootRegistrationPermit {
    pub(crate) fn install(mut self, guard: SupervisorRootGuard) {
        let mut registry = self.shared.roots.lock().expect("root registry");
        assert!(registry.reserved && registry.guard.is_none());
        registry.guard = Some(guard);
        self.installed = true;
    }
}
impl Drop for RootRegistrationPermit {
    fn drop(&mut self) {
        if !self.installed {
            let mut registry = self.shared.roots.lock().expect("root registry");
            assert!(registry.guard.is_none());
            registry.reserved = false;
        }
    }
}

struct StopSlot {
    occupied: bool,
    waker: Option<Waker>,
}
struct StopState {
    requested: bool,
    slots: Vec<StopSlot>,
}
struct StopSignal(Mutex<StopState>);
impl StopSignal {
    fn new(count: usize) -> Self {
        Self(Mutex::new(StopState {
            requested: false,
            slots: (0..count)
                .map(|_| StopSlot {
                    occupied: false,
                    waker: None,
                })
                .collect(),
        }))
    }
    fn request(&self) -> bool {
        let count = {
            let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
            s.requested = true;
            s.slots.len()
        };
        let mut notified = true;
        for index in 0..count {
            let wake = self.0.lock().unwrap_or_else(|e| e.into_inner()).slots[index]
                .waker
                .take();
            if let Some(w) = wake {
                notified &= catch_unwind(AssertUnwindSafe(|| w.wake())).is_ok();
            }
        }
        notified
    }
    fn requested(&self) -> bool {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).requested
    }
    fn subscribe(self: &Arc<Self>) -> Result<Stop, WorkerError> {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let Some(index) = s.slots.iter().position(|slot| !slot.occupied) else {
            return Err(WorkerError("bounded stop waiter slots exhausted".into()));
        };
        s.slots[index].occupied = true;
        Ok(Stop {
            signal: self.clone(),
            index,
        })
    }
}
pub struct Stop {
    signal: Arc<StopSignal>,
    index: usize,
}
impl Future for Stop {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.signal.0.lock().unwrap_or_else(|e| e.into_inner());
        if s.requested {
            Poll::Ready(())
        } else {
            s.slots[self.index].waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
impl Drop for Stop {
    fn drop(&mut self) {
        let mut s = self.signal.0.lock().unwrap_or_else(|e| e.into_inner());
        s.slots[self.index] = StopSlot {
            occupied: false,
            waker: None,
        };
    }
}

/// Opaque process-local runtime assignment. It is not a durable broker incarnation
/// or Kafka leadership epoch; catalog activation supplies those separate identities.
#[derive(Clone)]
pub struct OwnerToken {
    run: Arc<Shared>,
    shard: usize,
}
impl OwnerToken {
    pub(crate) fn report_helper_body_failure(&self) {
        self.run.close(Some(WorkerError(
            "file helper job panicked; completion may be unknown".into(),
        )));
    }
    /// Existing funded supervisor identity: fallback destructor notification
    /// failures close admission without new aliases or a second panic.
    pub(crate) fn report_helper_observer_failure(&self) {
        self.run
            .close(Some(WorkerError("helper observer panicked".into())));
    }
    pub(crate) fn report_cpu_notification_failure(&self) {
        self.run
            .close(Some(WorkerError("CPU completion waker panicked".into())));
    }

    #[cfg(test)]
    pub(crate) fn diagnostic_runtime_id(&self) -> usize {
        Arc::as_ptr(&self.run) as usize
    }
    pub fn shard(&self) -> usize {
        self.shard
    }
    /// Runtime identity only; root sharing deliberately spans its shard owners.
    pub fn same_runtime(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.run, &other.run)
    }
}
impl fmt::Debug for OwnerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnerToken")
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}
struct TrackedTask {
    handle: JoinHandle<Result<(), WorkerError>>,
    _credit: TaskCredit,
}
struct Local {
    file_adapter_claimed: Cell<bool>,
    cpu: crate::cpu::CpuHandle,
    helpers: AsyncifyPool,
    config: crate::config::ValidatedConfig,
    tasks: RefCell<Vec<TrackedTask>>,
    tasks_high_water: Cell<usize>,
    reap_cursor: Cell<usize>,
    quota: Budget,
    memory: Arc<MemoryBudgets>,
    counts: Arc<CountBudgets>,
    max_tasks: usize,
    terminal_bytes: u64,
    runtime_waker: Waker,
}
/// Created and used only on its owner thread. Rc prevents cross-thread movement.
#[derive(Clone)]
pub struct ShardContext {
    token: OwnerToken,
    thread: ThreadId,
    local: Rc<Local>,
}
/// Keeps the single authoritative file-admission domain alive on its owner.
pub(crate) struct FileAdapterPermit(Rc<Local>);
impl Drop for FileAdapterPermit {
    fn drop(&mut self) {
        self.0.file_adapter_claimed.set(false);
    }
}
impl ShardContext {
    pub(crate) fn claim_file_adapter(&self) -> Result<FileAdapterPermit, WorkerError> {
        self.validate(&self.token())?;
        if self.local.file_adapter_claimed.replace(true) {
            return Err(WorkerError(
                "file adapter already exists for this owner".into(),
            ));
        }
        Ok(FileAdapterPermit(self.local.clone()))
    }
    pub fn snapshot(&self) -> OwnerSnapshot {
        OwnerSnapshot {
            shard: self.token.shard,
            tasks: self.local.tasks.borrow().len(),
            tasks_high_water: self.local.tasks_high_water.get(),
            quota: self.local.quota.snapshot(),
            helpers: self.local.helpers.snapshot(),
        }
    }
    pub fn cpu(&self) -> &crate::cpu::CpuHandle {
        &self.local.cpu
    }
    pub fn file_helpers(&self) -> &AsyncifyPool {
        &self.local.helpers
    }
    pub fn config(&self) -> &crate::config::ValidatedConfig {
        &self.local.config
    }
    /// Shared broker-wide quota instances; later routing must reuse these pools.
    pub fn memory(&self) -> &MemoryBudgets {
        &self.local.memory
    }
    pub fn counts(&self) -> &CountBudgets {
        &self.local.counts
    }
    pub fn disk(&self) -> &DiskBudgets {
        &self.token.run.disk
    }
    pub fn shard(&self) -> usize {
        self.token.shard
    }
    pub fn token(&self) -> OwnerToken {
        self.token.clone()
    }
    pub fn stop(&self) -> Result<Stop, WorkerError> {
        self.token.run.stops[self.shard()].subscribe()
    }
    pub fn is_closing(&self) -> bool {
        self.token.run.stops[self.shard()].requested()
    }
    /// Fences late completions without rejecting already accepted Closing work.
    pub fn validate_assignment(&self, token: &OwnerToken) -> Result<(), WorkerError> {
        if !Runtime::try_current().is_some_and(|r| r.waker().will_wake(&self.local.runtime_waker))
            || thread::current().id() != self.thread
            || token.shard != self.shard()
            || !Arc::ptr_eq(&token.run, &self.token.run)
        {
            return Err(WorkerError("stale or wrong local owner token".into()));
        }
        Ok(())
    }
    pub fn validate(&self, token: &OwnerToken) -> Result<(), WorkerError> {
        self.validate_assignment(token)?;
        if !self.token.run.accepts() {
            return Err(WorkerError("runtime admission is closed".into()));
        }
        Ok(())
    }
    /// Reserve a task and its terminal representation before starting owned work.
    /// The permit can launch during Closing: it is an already accepted obligation.
    pub(crate) fn try_register_storage_root(&self) -> Result<RootRegistrationPermit, ReserveError> {
        self.validate(&self.token)
            .map_err(|_| ReserveError::Exhausted)?;
        let mut registry = self
            .token
            .run
            .roots
            .try_lock()
            .map_err(|_| ReserveError::Exhausted)?;
        if registry.reserved {
            return Err(ReserveError::Exhausted);
        }
        registry.reserved = true;
        Ok(RootRegistrationPermit {
            shared: self.token.run.clone(),
            installed: false,
        })
    }
    pub fn reserve_task(&self, future_max_bytes: usize) -> Result<TaskPermit, ReserveError> {
        self.reserve_work(None, 0, future_max_bytes)
    }
    /// Partition credit precedes every broker-wide execution reservation.
    pub fn reserve_partition_task(
        &self,
        partition: &Budget,
        operation_bytes: u64,
        future_max_bytes: usize,
    ) -> Result<TaskPermit, ReserveError> {
        self.reserve_work(Some(partition), operation_bytes, future_max_bytes)
    }
    fn reserve_work(
        &self,
        partition: Option<&Budget>,
        work: u64,
        max: usize,
    ) -> Result<TaskPermit, ReserveError> {
        if self.validate(&self.token).is_err() {
            return Err(ReserveError::Exhausted);
        }
        let bytes = (max as u64)
            .checked_add(work)
            .and_then(|n| n.checked_add(self.local.terminal_bytes))
            .ok_or(ReserveError::Impossible)?;
        let partition = partition
            .map(|p| p.try_reserve(Capacity::new(bytes, 1)))
            .transpose()?;
        let runtime = Admission::try_acquire(
            &self.local.quota,
            Capacity::new(bytes, 1),
            [
                (
                    self.local.memory.pool(Pool::Native),
                    Capacity::new(bytes, 1),
                ),
                (
                    self.local.counts.budget(Count::Operations),
                    Capacity::new(0, 1),
                ),
            ],
        )?;
        // Final gate linearizes acceptance after the entire reservation plan.
        if self.validate(&self.token).is_err() {
            return Err(ReserveError::Exhausted);
        }
        Ok(TaskPermit {
            ctx: self.clone(),
            credit: TaskCredit {
                _runtime: runtime,
                _partition: partition,
            },
            max,
        })
    }
    /// Bounded local task admission; accepted futures remain owned through drain.
    pub fn spawn<F>(&self, future: F) -> Result<(), ReserveError>
    where
        F: Future<Output = Result<(), WorkerError>> + 'static,
    {
        self.reserve_task(std::mem::size_of::<F>())?
            .launch(future)
            .map_err(|(_, _, error)| error)
    }
    /// Join at most eight tracked entries on the owner, without new admission.
    /// Finished status alone never refunds credit: only a Ready physical join
    /// removes the task. A persistent cursor prevents a running prefix from
    /// starving finished tasks. Accepted Closing maintenance remains valid.
    pub fn reap_bounded(&self) -> Result<usize, WorkerError> {
        self.validate_assignment(&self.token)?;
        let mut retired = 0;
        let mut tasks = self.local.tasks.borrow_mut();
        let visits = tasks.len().min(8);
        let mut cursor = self.local.reap_cursor.get();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..visits {
            if tasks.is_empty() {
                cursor = 0;
                break;
            }
            cursor %= tasks.len();
            let task = &mut tasks[cursor];
            let outcome = if task.handle.is_finished() {
                match catch_unwind(AssertUnwindSafe(|| {
                    Pin::new(&mut task.handle).poll(&mut cx)
                })) {
                    Ok(outcome) => outcome,
                    Err(_) => {
                        self.local.reap_cursor.set(cursor);
                        let error = WorkerError("local task join poll panicked".into());
                        self.token.run.close(Some(error.clone()));
                        return Err(error);
                    }
                }
            } else {
                Poll::Pending
            };
            match outcome {
                Poll::Pending => cursor += 1,
                Poll::Ready(result) => {
                    // The join has actually completed. Dropping this consumed
                    // handle cannot cancel an unjoined task; credit retires now.
                    drop(tasks.swap_remove(cursor));
                    retired += 1;
                    self.local.reap_cursor.set(cursor);
                    if let Err(error) = joined_task_result(result) {
                        self.token.run.close(Some(error.clone()));
                        return Err(error);
                    }
                }
            }
        }
        self.local.reap_cursor.set(cursor);
        Ok(retired)
    }
    /// Reap completed task handles only; running tasks retain their credit.
    pub async fn reap(&self) -> Result<(), WorkerError> {
        loop {
            let next = {
                let mut tasks = self.local.tasks.borrow_mut();
                tasks
                    .iter()
                    .position(|t| t.handle.is_finished())
                    .map(|i| tasks.swap_remove(i))
            };
            let Some(task) = next else { return Ok(()) };
            finish_task(task).await?;
        }
    }
}
struct TaskCredit {
    _runtime: Admission<2>,
    _partition: Option<Lease>,
}
/// Owner-local precharged task scope. Dropping an unused permit refunds it.
pub struct TaskPermit {
    ctx: ShardContext,
    credit: TaskCredit,
    max: usize,
}
impl TaskPermit {
    /// Launch an accepted obligation without acquiring new credits. Failure returns
    /// both permit and future, preserving ownership for the caller.
    // Returning ownership avoids a fallible heap allocation on rollback.
    #[allow(clippy::result_large_err)]
    pub fn launch<F>(self, future: F) -> Result<(), (Self, F, ReserveError)>
    where
        F: Future<Output = Result<(), WorkerError>> + 'static,
    {
        if thread::current().id() != self.ctx.thread
            || !Runtime::try_current()
                .is_some_and(|r| r.waker().will_wake(&self.ctx.local.runtime_waker))
            || std::mem::size_of::<F>() > self.max
            || self.ctx.local.tasks.borrow().len() >= self.ctx.local.max_tasks
        {
            return Err((self, future, ReserveError::Impossible));
        }
        let shared = self.ctx.token.run.clone();
        // The future's allocation is already covered by this permit's maximum
        // frame charge. Pin it before executor handoff: passing a large inline
        // future through the executor's generic insertion stack duplicates its
        // debug-build operand storage at every layer and can overflow the shard
        // stack. The executor receives only the bounded pointer/control wrapper.
        let future = Box::pin(future);
        let wrapper = async move {
            let result = caught_pinned(future).await;
            if let Err(error) = &result {
                shared.close(Some(error.clone()));
            }
            result
        };
        assert!(std::mem::size_of_val(&wrapper) as u64 <= TASK_TERMINAL_MIN_BYTES);
        let handle = compio::runtime::spawn(wrapper);
        self.ctx.local.tasks.borrow_mut().push(TrackedTask {
            handle,
            _credit: self.credit,
        });
        self.ctx.local.tasks_high_water.set(
            self.ctx
                .local
                .tasks_high_water
                .get()
                .max(self.ctx.local.tasks.borrow().len()),
        );
        Ok(())
    }
}

async fn caught<F: Future<Output = Result<(), WorkerError>>>(future: F) -> Result<(), WorkerError> {
    caught_pinned(Box::pin(future)).await
}
async fn caught_pinned<F: Future<Output = Result<(), WorkerError>>>(
    mut future: std::pin::Pin<Box<F>>,
) -> Result<(), WorkerError> {
    let result = std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(poll) => poll,
            Err(_) => Poll::Ready(Err(WorkerError("local task panicked".into()))),
        }
    })
    .await;
    let destroyed = catch_unwind(AssertUnwindSafe(|| drop(future)));
    match (result, destroyed) {
        (Err(error), _) => Err(error),
        (Ok(()), Err(_)) => Err(WorkerError("local task destructor panicked".into())),
        (Ok(()), Ok(())) => Ok(()),
    }
}

async fn finish_task(task: TrackedTask) -> Result<(), WorkerError> {
    let TrackedTask { handle, _credit } = task;
    let result = joined_task_result(handle.await);
    drop(_credit);
    result
}
fn joined_task_result(
    result: Result<Result<(), WorkerError>, compio::runtime::JoinError>,
) -> Result<(), WorkerError> {
    result.map_err(|e| WorkerError(format!("local task join: {e}")))?
}

/// Owns every worker handle. Timeout retains this owner; Drop closes and joins.
pub struct Foundation {
    cpu: Option<crate::cpu::CpuPool>,
    shared: Arc<Shared>,
    threads: Vec<ThreadHandle<()>>,
    startup_failure: Option<WorkerError>,
    drain_timeouts: AtomicU64,
    memory: Arc<MemoryBudgets>,
    counts: Arc<CountBudgets>,
}
impl Foundation {
    pub fn start<F, U>(config: ValidatedWorkers, factory: F) -> Result<Self, WorkerError>
    where
        F: Fn(ShardContext) -> U + Send + Sync + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        if (std::mem::size_of::<U>() as u64).max(std::mem::size_of::<F>() as u64)
            > config.config().raw().limits.terminal_reserve_bytes
        {
            return Err(WorkerError(
                "owner root future exceeds startup representation allowance".into(),
            ));
        }
        let factory = Arc::new(factory);
        let mode = config.options().driver;
        match Self::attempt(&config, mode, factory.clone()) {
            Ok(foundation) => Ok(foundation),
            Err(first)
                if mode == DriverMode::Native
                    && config.options().startup_policy == StartupPolicy::RestartPolling =>
            {
                match Self::attempt(&config, DriverMode::Polling, factory) {
                    Ok(mut foundation) => {
                        foundation.startup_failure = Some(first);
                        Ok(foundation)
                    }
                    Err(second) => Err(WorkerError(format!(
                        "native startup failed: {first}; configured polling restart failed: {second}"
                    ))),
                }
            }
            Err(error) => Err(error),
        }
    }

    fn attempt<F, U>(
        config: &ValidatedWorkers,
        mode: DriverMode,
        factory: Arc<F>,
    ) -> Result<Self, WorkerError>
    where
        F: Fn(ShardContext) -> U + Send + Sync + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        let n = config.shard_count();
        let shared = Arc::new(Shared {
            admitting: AtomicBool::new(false),
            roots: Mutex::new(RootRegistry::default()),
            disk: DiskBudgets::from_config(config.config()),
            state: Mutex::new(State {
                phase: Phase::Starting,
                gate: false,
                reports: vec![None; n],
                finished: vec![false; n],
                runtime_live: vec![false; n],
                failure: None,
            }),
            changed: Condvar::new(),
            stops: (0..n)
                .map(|_| {
                    Arc::new(StopSignal::new(
                        (config.config().raw().limits.operations / config.config().raw().shards)
                            as usize
                            + 1,
                    ))
                })
                .collect(),
        });
        let memory = Arc::new(MemoryBudgets::new(config.config()));
        let counts = Arc::new(CountBudgets::new(config.config()));
        let cpu = crate::cpu::CpuPool::start(config.config(), &memory, &counts)?;
        let failure_shared = shared.clone();
        cpu.set_failure_hook(Arc::new(move || {
            failure_shared.close(Some(WorkerError("CPU worker failed".into())))
        }));
        let mut cpu_handles = Vec::with_capacity(n);
        for _ in 0..n {
            cpu_handles.push(cpu.handle().map_err(|e| WorkerError(e.to_string()))?);
        }
        let mut foundation = Self {
            cpu: Some(cpu),
            shared: shared.clone(),
            threads: Vec::with_capacity(n),
            startup_failure: None,
            drain_timeouts: AtomicU64::new(0),
            memory: memory.clone(),
            counts: counts.clone(),
        };
        for (shard, cpu) in cpu_handles.into_iter().enumerate() {
            let shared = shared.clone();
            let factory = factory.clone();
            let config = config.clone();
            let memory = memory.clone();
            let tasks = counts.clone();
            let result = thread::Builder::new()
                .name(format!("kascada-shard-{shard}"))
                .spawn(move || {
                    let outcome = catch_unwind(AssertUnwindSafe(|| {
                        worker(
                            shard,
                            mode,
                            &config,
                            factory,
                            &shared,
                            WorkerResources {
                                memory,
                                counts: tasks,
                                cpu,
                            },
                        )
                    }));
                    match outcome {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => shared.close(Some(e)),
                        Err(_) => shared
                            .close(Some(WorkerError(format!("shard {shard} runtime panicked")))),
                    }
                    // A failed factory may have poisoned a stop registration lock.
                    // Retire each callback outside that lock, and never let a callback
                    // destructor prevent the supervisor's actual finished report.
                    let stop = &shared.stops[shard];
                    let count = stop.0.lock().unwrap_or_else(|e| e.into_inner()).slots.len();
                    let mut retired = true;
                    for index in 0..count {
                        let wake = stop.0.lock().unwrap_or_else(|e| e.into_inner()).slots[index]
                            .waker
                            .take();
                        retired &= catch_unwind(AssertUnwindSafe(|| drop(wake))).is_ok();
                    }
                    if !retired {
                        shared.close(Some(WorkerError(
                            "stop callback retirement panicked".into(),
                        )));
                    }
                    shared
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .finished[shard] = true;
                    shared.changed.notify_all();
                });
            match result {
                Ok(handle) => foundation.threads.push(handle),
                Err(e) => {
                    foundation
                        .shared
                        .close(Some(WorkerError(format!("spawn shard {shard}: {e}"))));
                    let mut s = foundation.shared.state.lock().expect("supervisor state");
                    for i in shard..n {
                        s.finished[i] = true;
                    }
                    break;
                }
            }
        }
        let mut s = shared.state.lock().expect("supervisor state");
        while s.failure.is_none() && s.reports.iter().any(Option::is_none) {
            s = shared.changed.wait(s).expect("supervisor state");
        }
        if let Some(error) = s.failure.clone() {
            drop(s);
            foundation.join_all();
            return Err(error);
        }
        s.phase = Phase::Ready;
        shared.admitting.store(true, Ordering::Release);
        s.gate = true;
        drop(s);
        shared.changed.notify_all();
        Ok(foundation)
    }
    pub fn snapshot(&self) -> RuntimeSnapshot {
        let s = self.shared.state.lock().expect("supervisor state");
        RuntimeSnapshot {
            phase: s.phase,
            runtime_ready: s.phase == Phase::Ready && s.runtime_live.iter().all(|live| *live),
            admission_open: self.shared.accepts(),
            owners_configured: s.finished.len(),
            owners_initialized: s.reports.iter().flatten().count(),
            runtimes_live: s.runtime_live.iter().filter(|live| **live).count(),
            owners_finished: s.finished.iter().filter(|f| **f).count(),
            threads_joined: self.threads.is_empty() && self.cpu.is_none(),
            failure_present: s.failure.is_some(),
            drain_timeouts: self.drain_timeouts.load(Ordering::Relaxed),
        }
    }
    pub fn phase(&self) -> Phase {
        self.shared.state.lock().expect("supervisor state").phase
    }
    /// Native cold-start failure when a configured polling restart succeeded.
    pub fn startup_failure(&self) -> Option<&WorkerError> {
        self.startup_failure.as_ref()
    }
    pub fn memory(&self) -> &MemoryBudgets {
        &self.memory
    }
    pub fn counts(&self) -> &CountBudgets {
        &self.counts
    }
    pub fn disk(&self) -> &DiskBudgets {
        &self.shared.disk
    }
    pub fn reports(&self) -> Vec<OwnerReport> {
        self.shared
            .state
            .lock()
            .expect("supervisor state")
            .reports
            .iter()
            .flatten()
            .cloned()
            .collect()
    }
    pub fn token(&self, shard: usize) -> Option<OwnerToken> {
        if shard < self.shared.stops.len() && self.shared.accepts() {
            Some(OwnerToken {
                run: self.shared.clone(),
                shard,
            })
        } else {
            None
        }
    }
    pub fn close(&self) {
        self.shared.close(None);
    }
    /// Deadline expiry leaves all handles owned here. It is never a successful
    /// drain receipt, nor permission to restart with live previous owners.
    pub fn drain(&mut self, timeout: Duration) -> Result<DrainReport, WorkerError> {
        self.close();
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| WorkerError("drain deadline overflow".into()))?;
        let mut s = self.shared.state.lock().expect("supervisor state");
        if s.failure.is_none() {
            s.phase = Phase::Draining;
        }
        while s.finished.iter().any(|f| !f) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                crate::resources::increment(&self.drain_timeouts);
                return Err(WorkerError(
                    "drain deadline expired; worker handles remain owned".into(),
                ));
            }
            s = self
                .shared
                .changed
                .wait_timeout(s, remaining)
                .expect("supervisor state")
                .0;
        }
        drop(s);
        self.join_all();
        let s = self.shared.state.lock().expect("supervisor state");
        Ok(DrainReport {
            owners: s.reports.iter().flatten().cloned().collect(),
            failure: s.failure.clone(),
        })
    }
    fn join_all(&mut self) {
        for handle in self.threads.drain(..) {
            if handle.join().is_err() {
                self.shared
                    .close(Some(WorkerError("worker thread join panicked".into())));
            }
        }
        if let Some(mut cpu) = self.cpu.take()
            && let Err(error) = cpu.close_and_join()
        {
            self.shared.close(Some(error));
        }
        let guard = self
            .shared
            .roots
            .lock()
            .expect("root registry")
            .guard
            .take();
        if let Some(mut guard) = guard
            && let Err(error) = guard.retire()
        {
            self.shared
                .close(Some(WorkerError(format!("root guard close: {error}"))));
        }
        let mut s = self.shared.state.lock().expect("supervisor state");
        s.phase = if s.failure.is_some() {
            Phase::Failed
        } else {
            Phase::Joined
        };
    }
}
impl Drop for Foundation {
    fn drop(&mut self) {
        self.close();
        self.join_all();
    }
}

/// Physical executor scope, distinct from later helper join and owner-thread exit.
struct RuntimeLiveness<'a> {
    shared: &'a Shared,
    shard: usize,
}
impl Drop for RuntimeLiveness<'_> {
    fn drop(&mut self) {
        self.shared
            .state
            .lock()
            .expect("supervisor state")
            .runtime_live[self.shard] = false;
        self.shared.changed.notify_all();
    }
}
struct WorkerResources {
    memory: Arc<MemoryBudgets>,
    counts: Arc<CountBudgets>,
    cpu: crate::cpu::CpuHandle,
}

fn worker<F, U>(
    shard: usize,
    mode: DriverMode,
    config: &ValidatedWorkers,
    factory: Arc<F>,
    shared: &Arc<Shared>,
    resources: WorkerResources,
) -> Result<(), WorkerError>
where
    F: Fn(ShardContext) -> U + Send + Sync + 'static,
    U: Future<Output = Result<(), WorkerError>> + 'static,
{
    let WorkerResources {
        memory,
        counts: tasks,
        cpu,
    } = resources;
    let allowed = apply_current_affinity(config.affinity_for(shard))
        .map_err(|e| WorkerError(format!("shard {shard} affinity: {e}")))?;
    // Keep generic blocking-box/completion queue tails funded through the actual
    // helper join, even after a session's opcode-disposal witness is observed.
    let _helper_tail = helper_tail::prepare(
        &memory,
        usize::try_from(config.config().raw().limits.file_jobs_per_shard)
            .map_err(|_| WorkerError("file helper tail capacity overflow".into()))?,
        config.file_helpers_per_shard(),
    )
    .map_err(|e| WorkerError(format!("shard {shard} helper tail startup: {e}")))?;
    let pool = AsyncifyPool::try_new(config.file_helpers_per_shard(), Duration::from_secs(60))
        .map_err(|e| WorkerError(format!("shard {shard} helper startup: {e}")))?;
    let helper_failure = shared.clone();
    pool.set_failure_hook(Arc::new(move || {
        helper_failure.close(Some(WorkerError(
            "file helper job panicked; completion may be unknown".into(),
        )))
    }));
    let result = (|| {
        let expected = match mode {
            DriverMode::Native => DriverType::IoUring,
            DriverMode::Polling => DriverType::Poll,
        };
        let mut driver = ProactorBuilder::new();
        driver.driver_type(expected).reuse_thread_pool(pool.clone());
        let runtime = Runtime::builder()
            .with_proactor(driver)
            .build()
            .map_err(|e| WorkerError(format!("shard {shard} {mode:?} startup: {e}")))?;
        if runtime.driver_type() != expected {
            return Err(WorkerError(format!("shard {shard} actual driver mismatch")));
        }
        // Complete retained timer allocation before reporting this worker ready.
        // Foundation readiness must expose a stable startup resource footprint.
        runtime.block_on(async {
            timer::install_startup(&memory, config.config().raw().limits.partitions)
                .map_err(|e| WorkerError(format!("collection timer startup: {e}")))
        })?;
        let _liveness = RuntimeLiveness { shared, shard };
        let report = OwnerReport {
            shard,
            driver: mode,
            thread: thread::current().id(),
            allowed_cpus: allowed,
            helpers: None,
        };
        let mut s = shared.state.lock().expect("supervisor state");
        s.reports[shard] = Some(report);
        s.runtime_live[shard] = true;
        shared.changed.notify_all();
        while !s.gate {
            s = shared.changed.wait(s).expect("supervisor state");
        }
        if s.phase != Phase::Ready {
            return Ok(());
        }
        drop(s);
        let count = config.config().raw().limits.operations / config.config().raw().shards;
        let local = Rc::new(Local {
            file_adapter_claimed: Cell::new(false),
            cpu,
            helpers: pool.clone(),
            config: config.config().clone(),
            tasks: RefCell::new(Vec::with_capacity(count as usize)),
            tasks_high_water: Cell::new(0),
            reap_cursor: Cell::new(0),
            quota: Budget::new(Capacity::new(
                memory.pool(Pool::Native).limit().bytes / config.config().raw().shards,
                count,
            )),
            memory,
            counts: tasks,
            max_tasks: count as usize,
            terminal_bytes: config.config().raw().limits.terminal_reserve_bytes,
            runtime_waker: runtime.waker(),
        });
        let ctx = ShardContext {
            token: OwnerToken {
                run: shared.clone(),
                shard,
            },
            thread: thread::current().id(),
            local,
        };
        runtime.block_on(async {
            let outcome = match catch_unwind(AssertUnwindSafe(|| factory(ctx.clone()))) {
                Ok(future) => caught(future).await,
                Err(_) => Err(WorkerError("owner factory panicked".into())),
            };
            if let Err(e) = &outcome {
                shared.close(Some(e.clone()));
            } else if !ctx.is_closing() {
                shared.close(Some(WorkerError(format!(
                    "shard {shard} exited before stop"
                ))));
            }
            // Never short-circuit drain: JoinHandle drop would cancel siblings.
            loop {
                let next = ctx.local.tasks.borrow_mut().pop();
                let Some(task) = next else { break };
                if let Err(e) = finish_task(task).await {
                    shared.close(Some(e));
                }
            }
            outcome
        })
    })();
    // No runtime/job can submit after this point. Joining is outside the executor.
    let joined = pool
        .close_and_join()
        .map_err(|e| WorkerError(format!("shard {shard} helper join: {e}")));
    let helpers = pool.snapshot();
    if let Some(report) = &mut shared.state.lock().expect("supervisor state").reports[shard] {
        report.helpers = Some(helpers);
    }
    result.and(joined)
}

#[cfg(test)]
mod notification_tests;
