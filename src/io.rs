//! Bounded owner-local file jobs. No partition append or commit authority.
pub(crate) mod append_parts;
mod directory;
mod helper_custody;
mod inventory;
pub(crate) mod read_parts;
mod reconciliation;
#[cfg(test)]
mod transfer_tests;
pub use directory::FileMetadata;
pub use inventory::{InventoryMask, ManifestInventoryMask, RetainedCheckpointHints};
pub use reconciliation::{
    ExistingFile, OrphanFile, ReconciliationAction, ReconciliationCompletion,
    ReconciliationFailure, ReconciliationPermit,
};
#[cfg(test)]
pub(crate) use reconciliation::{
    FIXTURE as RECONCILIATION_FIXTURE, FixtureBarrier, FixtureReconciliation,
};
pub mod publication;
use crate::{
    buffer::{IoOwned, OwnedBuffer},
    resources::{Budget, Capacity, Count, Lease, Pool, ReserveError},
    runtime::{FileAdapterPermit, OwnerToken, ShardContext, TaskPermit, WorkerError},
    shared::LeasedArc,
};
use compio::{
    BufResult,
    buf::{IntoInner, IoBuf},
    driver::op,
};
use std::{
    cell::{Cell, RefCell},
    ffi::CString,
    future::{Future, poll_fn},
    mem::size_of,
    os::unix::ffi::OsStrExt,
    path::Path,
    pin::Pin,
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll, Waker},
};

#[derive(Debug)]
pub enum IoError {
    Admission(ReserveError),
    Invalid,
    Closed,
    StaleOwner,
    Consumed,
    TaskFailed,
    System(std::io::Error),
    ExistingSynchronization {
        stage: publication::PublicationStage,
        error: std::io::Error,
    },
}
impl std::fmt::Display for IoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "owned file I/O: {self:?}")
    }
}
impl std::error::Error for IoError {}
impl From<ReserveError> for IoError {
    fn from(e: ReserveError) -> Self {
        Self::Admission(e)
    }
}
impl From<std::io::Error> for IoError {
    fn from(e: std::io::Error) -> Self {
        Self::System(e)
    }
}
struct State<T> {
    result: Option<T>,
    finished: bool,
    failed: bool,
    waiting: bool,
    waker: Option<Waker>,
}
struct Completion<T> {
    state: Mutex<State<T>>,
    interest: AtomicBool,
    owner: OwnerToken,
}
pub struct Receipt<T> {
    completion: LeasedArc<Completion<T>>,
}
/// Private canonical orchestration completion. It deliberately owns no file
/// lane: storage orchestration must be able to await admitted CPU and I/O jobs.
pub(crate) struct OwnedOperation<T> {
    completion: LeasedArc<Completion<T>>,
    output: LeasedArc<Completion<T>>,
}
impl<T> Receipt<T> {
    /// The canonical driver exclusively owns its receipt and polls it beside its
    /// mailbox. This installs no borrowed Wait or new completion reference.
    pub(crate) fn poll_owned(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, IoError>> {
        poll_completion(&self.completion, cx, true)
    }
    pub fn wait(&self) -> Result<Wait<'_, T>, IoError> {
        let mut state = self
            .completion
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.waiting {
            return Err(ReserveError::Exhausted.into());
        }
        state.waiting = true;
        Ok(Wait { receipt: self })
    }
    /// Physical completion is separate from permission to apply owner state.
    pub fn validate_owner(&self, ctx: &ShardContext) -> Result<(), IoError> {
        ctx.validate_assignment(&self.completion.get().owner)
            .map_err(|_| IoError::StaleOwner)
    }
}
impl<T> Drop for Receipt<T> {
    fn drop(&mut self) {
        self.completion
            .get()
            .interest
            .store(false, Ordering::Release);
    }
}
pub struct Wait<'a, T> {
    receipt: &'a Receipt<T>,
}
impl<T> Future for Wait<'_, T> {
    type Output = Result<T, IoError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        poll_completion(&self.receipt.completion, cx, false)
    }
}
fn poll_completion<T>(
    completion: &LeasedArc<Completion<T>>,
    cx: &mut Context<'_>,
    owned: bool,
) -> Poll<Result<T, IoError>> {
    let mut state = completion
        .get()
        .state
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if owned && state.waiting {
        return Poll::Ready(Err(IoError::Admission(ReserveError::Exhausted)));
    }
    if state.finished {
        state.waker = None;
        if state.failed {
            state.failed = false;
            Poll::Ready(Err(IoError::TaskFailed))
        } else {
            Poll::Ready(state.result.take().ok_or(IoError::Consumed))
        }
    } else {
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}
impl<T> Drop for Wait<'_, T> {
    fn drop(&mut self) {
        let mut state = self
            .receipt
            .completion
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.waiting = false;
        state.waker = None;
    }
}
struct Lanes {
    busy: Cell<bool>,
    waiters: RefCell<Vec<Option<Waker>>>,
    queue: RefCell<std::collections::VecDeque<usize>>,
    queued_high_water: Cell<usize>,
    running_high_water: Cell<usize>,
}
struct Lane {
    lanes: Rc<Lanes>,
}
impl Drop for Lane {
    fn drop(&mut self) {
        self.lanes.busy.set(false);
        let next = self.lanes.queue.borrow().front().copied();
        if let Some(index) = next {
            let wake = self.lanes.waiters.borrow_mut()[index].take();
            if let Some(waker) = wake {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
            }
        }
    }
}
async fn lane(lanes: Rc<Lanes>, slot: usize) -> Lane {
    poll_fn(|cx| {
        {
            let mut queue = lanes.queue.borrow_mut();
            if !queue.contains(&slot) {
                queue.push_back(slot);
                lanes
                    .queued_high_water
                    .set(lanes.queued_high_water.get().max(queue.len()));
            }
        }
        if !lanes.busy.get() && lanes.queue.borrow().front() == Some(&slot) {
            lanes.busy.set(true);
            lanes.running_high_water.set(1);
            lanes.queue.borrow_mut().pop_front();
            lanes.waiters.borrow_mut()[slot] = None;
            Poll::Ready(Lane {
                lanes: lanes.clone(),
            })
        } else {
            lanes.waiters.borrow_mut()[slot] = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await
}
/// One physical opcode lane per owner; bounded admitted jobs can wait without
/// blocking the owner. All production file/helper submissions use this adapter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IoSnapshot {
    pub jobs: crate::resources::BudgetSnapshot,
    pub sync_jobs: crate::resources::BudgetSnapshot,
    pub sync_capacity: usize,
    pub sync_active: usize,
    pub lane_queued: usize,
    pub lane_running: usize,
    pub lane_queued_high_water: usize,
    pub lane_running_high_water: usize,
}
pub struct IoAdapter {
    ctx: ShardContext,
    local: Budget,
    sync_local: Budget,
    sync_pool: SyncPool,
    lanes: Rc<Lanes>,
    slots: RefCell<Vec<bool>>,
    _layout: Lease,
    _singleton: FileAdapterPermit,
}
impl IoAdapter {
    pub(crate) fn precharge_owned<T: 'static>(&self) -> Result<OwnedOperation<T>, IoError> {
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| IoError::Closed)?;
        let (completion, output) = self.completion_control()?;
        Ok(OwnedOperation { completion, output })
    }
    pub(crate) fn start_owned<T: 'static, F: Future<Output = T> + 'static>(
        self: &Rc<Self>,
        operation: OwnedOperation<T>,
        permit: TaskPermit,
        future: F,
    ) -> Receipt<T> {
        assert!(
            self.ctx.validate_assignment(&self.ctx.token()).is_ok(),
            "accepted orchestration owner"
        );
        let OwnedOperation { completion, output } = operation;
        let guard = TerminalGuard { output };
        let work = owned_work(future, guard);
        assert!(std::mem::size_of_val(&work) <= 64 * 1024);
        if permit.launch(work).is_err() {
            std::process::abort();
        }
        Receipt { completion }
    }
    /// Exact boxed orchestration frame; callers that box their inner future
    /// separately must fund both simultaneous allocations before acceptance.
    pub(crate) fn owned_frame_size<T: 'static, F: Future<Output = T> + 'static>() -> usize {
        fn frame_size<A, B, O>(_: impl FnOnce(A, B) -> O) -> usize {
            std::mem::size_of::<O>()
        }
        frame_size(owned_work::<T, F>)
    }
    pub fn snapshot(&self) -> IoSnapshot {
        IoSnapshot {
            jobs: self.local.snapshot(),
            sync_jobs: self.sync_local.snapshot(),
            sync_capacity: self.sync_pool.capacity,
            sync_active: self.sync_pool.active.get(),
            lane_queued: self.lanes.queue.borrow().len(),
            lane_running: usize::from(self.lanes.busy.get()),
            lane_queued_high_water: self.lanes.queued_high_water.get(),
            lane_running_high_water: self.lanes.running_high_water.get(),
        }
    }
    pub fn new(ctx: &ShardContext) -> Result<Rc<Self>, IoError> {
        ctx.validate(&ctx.token())
            .map_err(|_| IoError::StaleOwner)?;
        let singleton = ctx.claim_file_adapter().map_err(|_| IoError::Closed)?;
        let count = usize::try_from(ctx.config().raw().limits.file_jobs_per_shard)
            .map_err(|_| IoError::Invalid)?;
        let layout = size_of::<Self>()
            .checked_add(size_of::<Lanes>() + 4 * size_of::<usize>())
            .and_then(|n| {
                n.checked_add(
                    count * (size_of::<Option<Waker>>() + size_of::<bool>() + size_of::<usize>()),
                )
            })
            .ok_or(IoError::Invalid)?;
        let charge = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(layout as u64, 1))?;
        let local = Budget::try_new(
            ctx.memory().pool(Pool::Native),
            Capacity::new(ctx.config().pool_capacity(Pool::Native).bytes, count as u64),
        )?;
        let sync_local = Budget::try_new(
            ctx.memory().pool(Pool::Native),
            Capacity::new(0, ctx.config().raw().limits.sync_jobs_per_shard),
        )?;
        let sync_capacity = usize::try_from(ctx.config().raw().limits.sync_jobs_per_shard)
            .map_err(|_| IoError::Invalid)?;
        let sync_pool = SyncPool {
            capacity: sync_capacity,
            active: Cell::new(0),
            _local: sync_local.try_reserve(Capacity::new(0, sync_capacity as u64))?,
            _global: ctx
                .counts()
                .budget(Count::SyncJobs)
                .try_reserve(Capacity::new(0, sync_capacity as u64))?,
        };
        Ok(Rc::new(Self {
            ctx: ctx.clone(),
            local,
            sync_local,
            sync_pool,
            lanes: Rc::new(Lanes {
                busy: Cell::new(false),
                queued_high_water: Cell::new(0),
                running_high_water: Cell::new(0),
                waiters: RefCell::new((0..count).map(|_| None).collect()),
                queue: RefCell::new(std::collections::VecDeque::with_capacity(count)),
            }),
            slots: RefCell::new(vec![false; count]),
            _layout: charge,
            _singleton: singleton,
        }))
    }
    fn reserve(self: &Rc<Self>, bytes: u64, sync: bool) -> Result<Job, IoError> {
        self.reserve_exact(bytes, sync, 64 * 1024)
    }
    fn reserve_exact(
        self: &Rc<Self>,
        bytes: u64,
        sync: bool,
        task_bytes: usize,
    ) -> Result<Job, IoError> {
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| IoError::StaleOwner)?;
        let local = self.local.try_reserve(Capacity::new(bytes, 1))?;
        let global = self
            .ctx
            .counts()
            .budget(Count::FileJobs)
            .try_reserve(Capacity::new(0, 1))?;
        let permit = self.ctx.reserve_task(task_bytes)?;
        let mut slots = self.slots.borrow_mut();
        let slot = slots
            .iter()
            .position(|slot| !*slot)
            .ok_or(ReserveError::Exhausted)?;
        slots[slot] = true;
        Ok(Job {
            adapter: self.clone(),
            slot,
            _local: local,
            _global: global,
            sync,
            permit: Some(permit),
        })
    }
    fn prepare<T: 'static>(self: &Rc<Self>, job: Job) -> Result<Prepared<T>, IoError> {
        let completion = LeasedArc::try_new(
            self.ctx.memory().pool(Pool::Native),
            Completion {
                state: Mutex::new(State {
                    result: None,
                    finished: false,
                    failed: false,
                    waiting: false,
                    waker: None,
                }),
                interest: AtomicBool::new(true),
                owner: self.ctx.token(),
            },
        )
        .map_err(|(_, e)| e)?;
        let output = completion.try_clone()?;
        Ok(Prepared {
            job,
            completion,
            output,
        })
    }
    fn start<T: 'static, F: Future<Output = T> + 'static>(
        self: &Rc<Self>,
        prepared: Prepared<T>,
        future: F,
    ) -> Receipt<T> {
        {
            let mut queue = self.lanes.queue.borrow_mut();
            queue.push_back(prepared.job.slot);
            self.lanes
                .queued_high_water
                .set(self.lanes.queued_high_water.get().max(queue.len()));
        }
        let Prepared {
            mut job,
            completion,
            output,
        } = prepared;
        let permit = job.permit.take().expect("job permit");
        let guard = TerminalGuard { output };
        let work = async move {
            let output = &guard.output;
            let _lane = lane(job.adapter.lanes.clone(), job.slot).await;
            let _sync_lane = job.sync.then(|| SyncLane::acquire(job.adapter.clone()));
            let result = future.await;
            finish_interested(output, result);
            drop(job);
            Ok(())
        };
        // The private operation futures have bounded, small layouts and admission
        // and launch contain no intervening await. Refusal is prohibited misuse,
        // never a successful result or a discarded submitted buffer.
        assert!(std::mem::size_of_val(&work) <= 64 * 1024);
        if permit.launch(work).is_err() {
            std::process::abort();
        }
        Receipt { completion }
    }
    fn launch<T: 'static, F: Future<Output = T> + 'static>(
        self: &Rc<Self>,
        job: Job,
        future: F,
    ) -> Result<Receipt<T>, IoError> {
        let prepared = self.prepare(job)?;
        Ok(self.start(prepared, future))
    }
}
struct Prepared<T> {
    job: Job,
    completion: LeasedArc<Completion<T>>,
    output: LeasedArc<Completion<T>>,
}
fn finish_interested<T>(output: &LeasedArc<Completion<T>>, result: T) {
    let mut result = Some(result);
    let wake = {
        let mut state = output.get().state.lock().unwrap_or_else(|e| e.into_inner());
        state.finished = true;
        if output.get().interest.load(Ordering::Acquire) {
            state.result = result.take();
        }
        state.waker.take()
    };
    drop(result); // result retirement can schedule its precharged physical close
    if let Some(waker) = wake {
        waker.wake();
    }
}
struct Job {
    adapter: Rc<IoAdapter>,
    slot: usize,
    _local: Lease,
    _global: Lease,
    sync: bool,
    permit: Option<TaskPermit>,
}
// Startup-held capacity is shared by every synchronization path. Collection and
// ready queue membership do not represent active synchronization occupancy.
struct SyncPool {
    capacity: usize,
    active: Cell<usize>,
    _local: Lease,
    _global: Lease,
}
struct SyncLane {
    adapter: Rc<IoAdapter>,
}
impl SyncLane {
    fn acquire(adapter: Rc<IoAdapter>) -> Self {
        let pool = &adapter.sync_pool;
        assert!(
            pool.active.get() < pool.capacity,
            "precharged sync capacity"
        );
        pool.active.set(pool.active.get() + 1);
        Self { adapter }
    }
}
impl Drop for SyncLane {
    fn drop(&mut self) {
        let active = &self.adapter.sync_pool.active;
        active.set(active.get().checked_sub(1).expect("active sync lane"));
    }
}
impl Drop for Job {
    fn drop(&mut self) {
        self.adapter.slots.borrow_mut()[self.slot] = false;
        self.adapter.lanes.waiters.borrow_mut()[self.slot] = None;
        let next = {
            let mut queue = self.adapter.lanes.queue.borrow_mut();
            let was_head = queue.front() == Some(&self.slot);
            queue.retain(|slot| *slot != self.slot);
            if was_head && !self.adapter.lanes.busy.get() {
                queue.front().copied()
            } else {
                None
            }
        };
        if let Some(index) = next {
            let wake = self.adapter.lanes.waiters.borrow_mut()[index].take();
            if let Some(waker) = wake {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
            }
        }
    }
}

use compio::driver::{CapacityWaiter, Dispatchable, SharedFd};
use std::os::fd::IntoRawFd;
struct FileCore {
    fd: RefCell<Option<SharedFd<std::fs::File>>>,
    adapter: Rc<IoAdapter>,
    close_permit: RefCell<Option<TaskPermit>>,
    waiter: RefCell<Option<CapacityWaiter>>,
    credits: RefCell<Option<FileCredits>>,
    close_waiter: Option<LeasedArc<CloseControl>>,
    #[cfg(test)]
    close_fixture: RefCell<Option<close_tests::Fixture>>,
    root: Option<crate::storage::root::RootLease>,
    close_control: Option<LeasedArc<CloseControl>>,
}
impl FileCore {
    // A live FileHandle keeps this core's strong reference alive. Only its true
    // last-reference Drop can move the control to the already-funded CloseJob.
    fn close_control(&self) -> &LeasedArc<CloseControl> {
        self.close_control
            .as_ref()
            .expect("live canonical close control")
    }
}
#[derive(Clone, Copy)]
enum CloseStatus {
    Closed,
    Failed(i32),
    TaskFailed,
}
struct CloseState {
    terminal: Option<CloseStatus>,
    observer_waker: Option<Waker>,
    task_waker: Option<Waker>,
}
struct CloseControl {
    state: Mutex<CloseState>,
    claimed: AtomicBool,
    growth_obligations: AtomicU64,
    owner: OwnerToken,
    root: Option<RootInode>,
}
impl CloseControl {
    fn publish(&self, terminal: CloseStatus) {
        let wakes = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            assert!(
                state.terminal.is_none(),
                "one immutable actual-close terminal"
            );
            state.terminal = Some(terminal);
            [state.task_waker.take(), state.observer_waker.take()]
        };
        // No lock/borrow survives arbitrary wake; one panic cannot strand the
        // independently supervised private waiter or external observer.
        for wake in wakes.into_iter().flatten() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake.wake()));
        }
    }
}
struct CloseTaskWait {
    control: LeasedArc<CloseControl>,
    ctx: ShardContext,
}
impl Future for CloseTaskWait {
    type Output = Result<(), IoError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self
            .ctx
            .validate_assignment(&self.control.get().owner)
            .is_err()
        {
            return Poll::Ready(Err(IoError::StaleOwner));
        }
        let mut state = self
            .control
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(terminal) = state.terminal else {
            state.task_waker = Some(cx.waker().clone());
            return Poll::Pending;
        };
        state.task_waker = None;
        Poll::Ready(match terminal {
            CloseStatus::Closed => Ok(()),
            CloseStatus::Failed(errno) => {
                Err(IoError::System(std::io::Error::from_raw_os_error(errno)))
            }
            CloseStatus::TaskFailed => Err(IoError::TaskFailed),
        })
    }
}
impl Drop for CloseTaskWait {
    fn drop(&mut self) {
        self.control
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .task_waker = None;
    }
}
struct CloseTerminal {
    control: Option<LeasedArc<CloseControl>>,
}
impl CloseTerminal {
    fn complete(mut self, terminal: CloseStatus) {
        if matches!(terminal, CloseStatus::TaskFailed) {
            self.control
                .as_ref()
                .expect("canonical close terminal")
                .get()
                .owner
                .report_helper_body_failure();
        }
        self.control
            .take()
            .expect("canonical close terminal")
            .get()
            .publish(terminal);
    }
}
impl Drop for CloseTerminal {
    fn drop(&mut self) {
        if let Some(control) = self.control.take() {
            // Helper abandonment is supervisory failure, never a close witness.
            control.get().publish(CloseStatus::TaskFailed);
        }
    }
}
/// Stable identity of one precharged file instance. It owns immutable control
/// only, not FileCore or a descriptor reference, so it cannot postpone close.
pub struct FileIdentity {
    control: LeasedArc<CloseControl>,
}
impl FileIdentity {
    pub fn try_clone(&self) -> Result<Self, IoError> {
        Ok(Self {
            control: self.control.try_clone()?,
        })
    }
    pub fn matches(&self, other: &Self) -> bool {
        std::ptr::eq(self.control.get(), other.control.get())
    }
    pub fn root(&self) -> Option<RootInode> {
        self.control.get().root
    }
    pub fn validate_owner(&self, ctx: &ShardContext) -> Result<(), IoError> {
        ctx.validate_assignment(&self.control.get().owner)
            .map_err(|_| IoError::StaleOwner)
    }
}
/// One pending canonical growth claim; shares the already paid identity control.
/// The claim's existing inline/reference admission funds this RAII observation.
pub(crate) struct GrowthIdentity(FileIdentity);
impl std::ops::Deref for GrowthIdentity {
    type Target = FileIdentity;
    fn deref(&self) -> &FileIdentity {
        &self.0
    }
}
impl Drop for GrowthIdentity {
    fn drop(&mut self) {
        let old = self
            .0
            .control
            .get()
            .growth_obligations
            .fetch_sub(1, Ordering::AcqRel);
        assert!(old != 0, "live growth obligation");
    }
}
impl FileIdentity {
    pub(crate) fn has_growth_obligations(&self) -> bool {
        self.control
            .get()
            .growth_obligations
            .load(Ordering::Acquire)
            != 0
    }
    pub(crate) fn claim_growth(&self) -> Result<GrowthIdentity, IoError> {
        let identity = self.try_clone()?;
        self.control
            .get()
            .growth_obligations
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| IoError::Admission(ReserveError::Exhausted))?;
        Ok(GrowthIdentity(identity))
    }
}
/// Paid unclaimed observer reference. Dropping it has no claim side effect.
pub(crate) struct CloseObservationReservation {
    control: LeasedArc<CloseControl>,
    ctx: ShardContext,
}
impl CloseObservationReservation {
    pub(crate) fn available(&self) -> bool {
        !self.control.get().claimed.load(Ordering::Acquire)
    }
    /// No allocation and no yield. Caller validates distinct descriptor controls
    /// and availability for a whole accepted lane before claiming any member.
    #[allow(clippy::result_large_err)]
    pub(crate) fn claim(self) -> Result<CloseObservation, (Self, IoError)> {
        if self
            .control
            .get()
            .claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err((self, IoError::Admission(ReserveError::Exhausted)));
        }
        Ok(CloseObservation {
            control: self.control,
            ctx: self.ctx,
        })
    }
}

/// One pre-mutation observer of this exact handle's eventual physical close.
/// It does not keep the descriptor alive and does not consume the close task's
/// private receipt. Dropping observer interest cannot cancel physical close.
pub struct CloseObservation {
    control: LeasedArc<CloseControl>,
    ctx: ShardContext,
}
pub struct CloseWait {
    control: Option<LeasedArc<CloseControl>>,
    ctx: ShardContext,
}
/// Opaque successful physical-close witness, distinct from namespace removal.
/// The caller must also establish exclusion and remaining-link authority before
/// returning any physical disk credit. This type itself never refunds disk.
pub struct PhysicalCloseWitness {
    control: LeasedArc<CloseControl>,
}
impl CloseObservation {
    pub fn wait(self) -> CloseWait {
        CloseWait {
            control: Some(self.control),
            ctx: self.ctx,
        }
    }
}
impl Future for CloseWait {
    type Output = Result<PhysicalCloseWitness, IoError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(control) = self.control.as_ref() else {
            return Poll::Ready(Err(IoError::Consumed));
        };
        if self.ctx.validate_assignment(&control.get().owner).is_err() {
            return Poll::Ready(Err(IoError::StaleOwner));
        }
        let terminal = {
            let mut state = control
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match state.terminal {
                None => {
                    state.observer_waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Some(status) => {
                    state.observer_waker = None;
                    status
                }
            }
        };
        let control = self.control.take().expect("live single close observer");
        Poll::Ready(match terminal {
            CloseStatus::Closed => Ok(PhysicalCloseWitness { control }),
            CloseStatus::TaskFailed => Err(IoError::TaskFailed),
            CloseStatus::Failed(errno) => {
                Err(IoError::System(std::io::Error::from_raw_os_error(errno)))
            }
        })
    }
}
impl Drop for CloseWait {
    fn drop(&mut self) {
        if let Some(control) = &self.control {
            control
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .observer_waker = None;
        }
    }
}
impl PhysicalCloseWitness {
    pub fn matches(&self, identity: &FileIdentity) -> bool {
        std::ptr::eq(self.control.get(), identity.control.get())
    }
    pub fn validate_owner(&self, ctx: &ShardContext) -> Result<(), IoError> {
        ctx.validate_assignment(&self.control.get().owner)
            .map_err(|_| IoError::StaleOwner)
    }
}
struct FileCredits {
    _fd: Lease,
    _cached: Lease,
    _shared: Lease,
    _job: Lease,
}
/// Owner-local handle. Its final retirement launches a precharged tracked close.
/// No std File or raw descriptor escapes this adapter.
pub struct FileHandle {
    core: LeasedArc<FileCore>,
}
impl FileHandle {
    /// Owner-local observation; accepted operations retain their own core reference.
    /// Callers must exclude any new admission between this check and transfer.
    pub(crate) fn is_exclusively_held(&self) -> bool {
        self.core.is_unique()
    }
    /// Read-only identity of this canonical FileCore. This creates no alias or
    /// ordinary admission; the caller separately verifies accepted owner scope.
    pub(crate) fn matches_identity(&self, identity: &FileIdentity) -> bool {
        std::ptr::eq(
            self.core.get().close_control().get(),
            identity.control.get(),
        )
    }
    pub fn identity(&self) -> Result<FileIdentity, IoError> {
        self.core
            .get()
            .adapter
            .ctx
            .validate(&self.core.get().adapter.ctx.token())
            .map_err(|_| IoError::Closed)?;
        Ok(FileIdentity {
            control: self.core.get().close_control().try_clone()?,
        })
    }
    /// Capture the single observer before dropping handles or accepting unlink.
    /// This ordinary reservation refuses after admission closes; an accepted
    /// observer remains usable during Closing without any new reservation.
    pub fn observe_close(&self) -> Result<CloseObservation, IoError> {
        self.prepare_close_observation()?
            .claim()
            .map_err(|(_, error)| error)
    }
    /// Reserve the exact control reference WITHOUT consuming the unique observer.
    /// Canonical multi-file maintenance can finish all fallible admission first.
    pub(crate) fn prepare_close_observation(&self) -> Result<CloseObservationReservation, IoError> {
        let core = self.core.get();
        core.adapter
            .ctx
            .validate(&core.adapter.ctx.token())
            .map_err(|_| IoError::Closed)?;
        if core.fd.borrow().is_none() {
            return Err(IoError::Closed);
        }
        let control = core.close_control().try_clone()?;
        Ok(CloseObservationReservation {
            control,
            ctx: core.adapter.ctx.clone(),
        })
    }
    pub fn try_clone(&self) -> Result<Self, IoError> {
        Ok(Self {
            core: self.core.try_clone()?,
        })
    }
    fn fd(&self) -> Result<SharedFd<std::fs::File>, IoError> {
        self.core
            .get()
            .fd
            .borrow()
            .as_ref()
            .cloned()
            .ok_or(IoError::Closed)
    }
    fn validate(&self, adapter: &Rc<IoAdapter>) -> Result<(), IoError> {
        if !Rc::ptr_eq(&self.core.get().adapter, adapter) {
            return Err(IoError::StaleOwner);
        }
        Ok(())
    }
}
impl Drop for FileCore {
    fn drop(&mut self) {
        let Some(fd) = self.fd.get_mut().take() else {
            return;
        };
        let permit = self
            .close_permit
            .get_mut()
            .take()
            .expect("reserved file close");
        let mut waiter = self
            .waiter
            .get_mut()
            .take()
            .expect("reserved close capacity waiter");
        let credits = self
            .credits
            .get_mut()
            .take()
            .expect("live descriptor credit");
        let completion = self
            .close_waiter
            .take()
            .expect("precharged private close waiter");
        #[cfg(test)]
        let fixture = self.close_fixture.get_mut().take();
        let adapter = self.adapter.clone();
        let root = self.root.take();
        let close_control = self
            .close_control
            .take()
            .expect("sole precharged close control");
        let work = async move {
            let _root = root; // retained through actual child descriptor/helper close
            let file = fd.take().await.expect("exclusive descriptor taker");
            let mut job = CloseJob {
                file: Some(file),
                credits: Some(credits),
                close_control,
                #[cfg(test)]
                fixture,
            };
            loop {
                waiter.reset();
                match adapter.ctx.file_helpers().dispatch(job) {
                    Ok(()) => break,
                    Err(compio::driver::DispatchError(returned)) => {
                        job = returned;
                        if adapter.ctx.file_helpers().is_closed() {
                            std::process::abort();
                        }
                        if waiter.wait().await.is_err() {
                            std::process::abort();
                        }
                    }
                }
            }
            CloseTaskWait {
                control: completion,
                ctx: adapter.ctx.clone(),
            }
            .await
            .map_err(|e| WorkerError(format!("descriptor close failed: {e}")))?;
            Ok(())
        };
        if permit.launch(work).is_err() {
            std::process::abort();
        }
    }
}
struct CloseJob {
    file: Option<std::fs::File>,
    credits: Option<FileCredits>,
    close_control: LeasedArc<CloseControl>,
    #[cfg(test)]
    fixture: Option<close_tests::Fixture>,
}
struct CloseBody {
    // Field order is the panic proof before raw ownership transfer: actual std
    // File disposal precedes descriptor/allocation credit refund.
    file: Option<std::fs::File>,
    credits: Option<FileCredits>,
    #[cfg(test)]
    fixture: Option<close_tests::Fixture>,
}
impl CloseJob {
    // This call boundary deallocates Box before any terminal guard can signal.
    #[allow(clippy::boxed_local)]
    fn unbox(job: Box<Self>) -> (CloseBody, CloseTerminal) {
        let Self {
            file,
            credits,
            close_control,
            #[cfg(test)]
            fixture,
        } = *job;
        (
            CloseBody {
                file,
                credits,
                #[cfg(test)]
                fixture,
            },
            CloseTerminal {
                control: Some(close_control),
            },
        )
    }
}
fn close_body(mut body: CloseBody) -> CloseStatus {
    #[cfg(test)]
    if let Some(fixture) = &body.fixture {
        fixture.before_close();
    }
    // No callback/panic boundary exists between unique raw ownership transfer
    // and the single syscall, including the Linux EINTR failure path.
    let fd = body
        .file
        .take()
        .expect("owned close descriptor")
        .into_raw_fd();
    // SAFETY: unique descriptor ownership follows actual opcode retirement.
    let terminal = if unsafe { libc::close(fd) } == 0 {
        CloseStatus::Closed
    } else {
        CloseStatus::Failed(
            std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO),
        )
    };
    #[cfg(test)]
    let terminal = if let Some(fixture) = &body.fixture {
        fixture.after_close(terminal)
    } else {
        terminal
    };
    // Owned body (including credits) retires before its caller publishes or wakes.
    drop(body.credits.take());
    drop(body);
    terminal
}
impl Dispatchable for CloseJob {
    fn run(self: Box<Self>) {
        let (body, terminal) = Self::unbox(self);
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| close_body(body))) {
            Ok(status) => terminal.complete(status),
            Err(panic) => {
                // Executor remote wakers abort if invoked during active unwind.
                // Owned body/descriptor/credits have already retired here.
                terminal.complete(CloseStatus::TaskFailed);
                std::panic::resume_unwind(panic);
            }
        }
    }
}

impl IoAdapter {
    /// Opens or creates a regular file. O_TRUNC is deliberately unsupported.
    pub fn open(
        self: &Rc<Self>,
        path: &Path,
        create: bool,
    ) -> Result<Receipt<Result<FileHandle, IoError>>, IoError> {
        self.open_flags(
            path,
            if create {
                op::OFlags::RDWR | op::OFlags::CREATE | op::OFlags::CLOEXEC
            } else {
                op::OFlags::RDWR | op::OFlags::CLOEXEC
            },
        )
    }
    pub fn open_directory(
        self: &Rc<Self>,
        path: &Path,
    ) -> Result<Receipt<Result<FileHandle, IoError>>, IoError> {
        self.open_flags(
            path,
            op::OFlags::RDONLY | op::OFlags::DIRECTORY | op::OFlags::CLOEXEC,
        )
    }
    fn open_flags(
        self: &Rc<Self>,
        path: &Path,
        flags: op::OFlags,
    ) -> Result<Receipt<Result<FileHandle, IoError>>, IoError> {
        let bytes = path.as_os_str().as_bytes();
        if bytes.len() > 4096 || bytes.contains(&0) {
            return Err(IoError::Invalid);
        }
        let job = self.reserve(bytes.len() as u64 + 1, false)?;
        let path_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(bytes.len() as u64 + 1, 1))?;
        let handle = self.unopened_handle(None)?;
        let name = CString::new(bytes).map_err(|_| IoError::Invalid)?;
        self.launch(job, async move {
            let BufResult(result, opcode) = compio::runtime::Runtime::current()
                .submit(op::OpenFile::new(
                    op::CurrentDir,
                    name,
                    flags,
                    op::Mode::from_bits_truncate(0o600),
                ))
                .await;
            drop(path_credit);
            match result {
                Ok(_) => {
                    *handle.core.get().fd.borrow_mut() =
                        Some(SharedFd::new(std::fs::File::from(opcode.into_inner())));
                    Ok(handle)
                }
                Err(e) => Err(IoError::System(e)),
            }
        })
    }
    fn unopened_handle(
        self: &Rc<Self>,
        root: Option<crate::storage::root::RootLease>,
    ) -> Result<FileHandle, IoError> {
        let fd = self
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        let cached = self
            .ctx
            .counts()
            .budget(Count::CachedFiles)
            .try_reserve(Capacity::new(0, 1))?;
        let shared = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                SharedFd::<std::fs::File>::allocation_bytes() as u64,
                1,
            ))?;
        let box_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<CloseJob>() as u64, 1))?;
        let permit = self.ctx.reserve_task(64 * 1024)?;
        let waiter = self.ctx.file_helpers().capacity_waiter()?;
        let close_control = LeasedArc::try_new(
            self.ctx.memory().pool(Pool::Native),
            CloseControl {
                state: Mutex::new(CloseState {
                    terminal: None,
                    observer_waker: None,
                    task_waker: None,
                }),
                claimed: AtomicBool::new(false),
                growth_obligations: AtomicU64::new(0),
                owner: self.ctx.token(),
                root: root.as_ref().map(RootLease::identity),
            },
        )
        .map_err(|(_, e)| e)?;
        let close_waiter = close_control.try_clone()?;
        let handle = FileHandle {
            core: LeasedArc::try_new(
                self.ctx.memory().pool(Pool::Native),
                FileCore {
                    fd: RefCell::new(None),
                    adapter: self.clone(),
                    close_permit: RefCell::new(Some(permit)),
                    waiter: RefCell::new(Some(waiter)),
                    credits: RefCell::new(Some(FileCredits {
                        _fd: fd,
                        _cached: cached,
                        _shared: shared,
                        _job: box_credit,
                    })),
                    close_waiter: Some(close_waiter),
                    #[cfg(test)]
                    close_fixture: RefCell::new(None),
                    root,
                    close_control: Some(close_control),
                },
            )
            .map_err(|(_, e)| e)?,
        };
        Ok(handle)
    }
    /// Reads with explicit offset and bounded short-read continuations. Admission
    /// refusal returns the original allocation; submitted errors expose the known
    /// successful prefix, while progress of the failing opcode remains unknown.
    #[allow(clippy::result_large_err)]
    pub fn read_at(
        self: &Rc<Self>,
        file: &FileHandle,
        buffer: OwnedBuffer,
        offset: u64,
    ) -> Result<Receipt<FileCompletion>, (OwnedBuffer, IoError)> {
        self.transfer(file, buffer, offset, false)
    }
    /// Writes exactly this allocation at an explicit offset. Syscall errors remain
    /// terminal except bounded raw EINTR continuation. Typed driver refusal before
    /// dispatch separately waits for helper capacity and retries the same suffix.
    #[allow(clippy::result_large_err)]
    pub fn write_at(
        self: &Rc<Self>,
        file: &FileHandle,
        buffer: OwnedBuffer,
        offset: u64,
    ) -> Result<Receipt<FileCompletion>, (OwnedBuffer, IoError)> {
        self.transfer(file, buffer, offset, true)
    }
    #[allow(clippy::result_large_err)]
    fn transfer(
        self: &Rc<Self>,
        file: &FileHandle,
        buffer: OwnedBuffer,
        offset: u64,
        write: bool,
    ) -> Result<Receipt<FileCompletion>, (OwnedBuffer, IoError)> {
        let prepare = (|| {
            file.validate(self)?;
            offset
                .checked_add(buffer.capacity() as u64)
                .ok_or(IoError::Invalid)?;
            let job = self.reserve(buffer.capacity() as u64, false)?;
            let handle = file.try_clone()?;
            Ok::<_, IoError>((
                self.prepare(job)?,
                handle,
                self.ctx.file_helpers().capacity_waiter()?,
            ))
        })();
        let (prepared, handle, mut waiter) = match prepare {
            Ok(p) => p,
            Err(e) => return Err((buffer, e)),
        };
        Ok(self.start(prepared, async move {
            transfer_owned(&handle, buffer, offset, write, &mut waiter).await
        }))
    }
    pub fn sync(
        self: &Rc<Self>,
        file: &FileHandle,
        datasync: bool,
    ) -> Result<Receipt<Result<(), std::io::Error>>, IoError> {
        file.validate(self)?;
        let job = self.reserve(0, true)?;
        let handle = file.try_clone()?;
        let mut waiter = self.ctx.file_helpers().capacity_waiter()?;
        self.launch(job, async move {
            sync_owned(&handle, datasync, &mut waiter).await
        })
    }
    /// Preaccept a complete positioned write followed by fsync/fdatasync. Disk
    /// extent accounting and semantic commit authority belong to the caller.
    #[allow(clippy::result_large_err)]
    pub fn prepare_write_and_sync(
        self: &Rc<Self>,
        file: &FileHandle,
        buffer: OwnedBuffer,
        offset: u64,
        datasync: bool,
    ) -> Result<WriteSyncPermit, (OwnedBuffer, IoError)> {
        let accepted = (|| {
            file.validate(self)?;
            offset
                .checked_add(buffer.capacity() as u64)
                .ok_or(IoError::Invalid)?;
            let prepared = self.prepare(self.reserve(buffer.capacity() as u64, true)?)?;
            let handle = file.try_clone()?;
            let waiter = self.ctx.file_helpers().capacity_waiter()?;
            Ok::<_, IoError>((prepared, handle, waiter))
        })();
        let (prepared, handle, waiter) = match accepted {
            Ok(parts) => parts,
            Err(error) => return Err((buffer, error)),
        };
        Ok(WriteSyncPermit {
            io: self.clone(),
            prepared,
            handle,
            waiter,
            buffer,
            offset,
            datasync,
        })
    }
    /// Rename only; durability requires separately syncing the relevant directory
    /// handles. Cross-directory callers must sync both directories.
    pub fn rename(
        self: &Rc<Self>,
        from_dir: &FileHandle,
        from: &str,
        to_dir: &FileHandle,
        to: &str,
    ) -> Result<Receipt<Result<(), std::io::Error>>, IoError> {
        from_dir.validate(self)?;
        to_dir.validate(self)?;
        if [from, to].iter().any(|s| {
            str::is_empty(s)
                || str::len(s) > 255
                || s.contains('/')
                || s.contains('\0')
                || *s == "."
                || *s == ".."
        }) {
            return Err(IoError::Invalid);
        }
        let bytes = from.len() + to.len() + 2;
        let job = self.reserve(bytes as u64, false)?;
        let path_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(bytes as u64, 1))?;
        let a = from_dir.try_clone()?;
        let b = to_dir.try_clone()?;
        let from = CString::new(from).unwrap();
        let to = CString::new(to).unwrap();
        self.launch(job, async move {
            let old = a
                .fd()
                .map_err(|_| std::io::Error::other("closed directory"))?;
            let new = b
                .fd()
                .map_err(|_| std::io::Error::other("closed directory"))?;
            let BufResult(result, _) = compio::runtime::Runtime::current()
                .submit(op::Rename::new(old, from, new, to))
                .await;
            drop(path_credit);
            result.map(|_| ())
        })
    }
}

/// One linear accepted write/synchronization chain, including its terminal data.
pub struct WriteSyncPermit {
    io: Rc<IoAdapter>,
    prepared: Prepared<WriteSyncCompletion>,
    handle: FileHandle,
    waiter: CapacityWaiter,
    buffer: OwnedBuffer,
    offset: u64,
    datasync: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteSyncStage {
    Write,
    Synchronization,
}
pub struct WriteSyncCompletion {
    pub buffer: OwnedBuffer,
    pub bytes_completed: usize,
    /// The failing stage only; None means both actual stages completed.
    pub failed_stage: Option<WriteSyncStage>,
    pub result: std::io::Result<()>,
}
impl WriteSyncPermit {
    pub fn execute(self) -> Receipt<WriteSyncCompletion> {
        self.execute_inner(
            #[cfg(test)]
            None,
        )
    }
    fn execute_inner(
        self,
        #[cfg(test)] mut script: Option<transfer_tests::Script>,
    ) -> Receipt<WriteSyncCompletion> {
        let Self {
            io,
            prepared,
            handle,
            mut waiter,
            buffer,
            offset,
            datasync,
        } = self;
        io.start(prepared, async move {
            #[cfg(test)]
            let before_sync = script.as_mut().and_then(|script| script.before_sync.take());
            let FileCompletion {
                buffer,
                bytes_completed,
                result,
            } = transfer_steps(
                &handle,
                buffer,
                offset,
                true,
                &mut waiter,
                #[cfg(test)]
                script,
            )
            .await;
            if let Err(error) = result {
                return WriteSyncCompletion {
                    buffer,
                    bytes_completed,
                    failed_stage: Some(WriteSyncStage::Write),
                    result: Err(error),
                };
            }
            #[cfg(test)]
            if let Some(pause) = before_sync {
                pause.wait().await;
            }
            let result = sync_owned(&handle, datasync, &mut waiter).await;
            let failed_stage = result
                .as_ref()
                .err()
                .map(|_| WriteSyncStage::Synchronization);
            WriteSyncCompletion {
                buffer,
                bytes_completed,
                failed_stage,
                result,
            }
        })
    }
}

const INTERRUPTED_RETRIES: usize = 8;
const CONTINUATION_STEPS: usize = 16;
// A cooperative owner scheduling boundary, with no new task or reservation.
async fn yield_continuation() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

// Shared preaccepted transfer implementation: ordinary jobs and whole-file
// publication use exactly the same positioned continuation/error semantics.
async fn transfer_owned(
    handle: &FileHandle,
    buffer: OwnedBuffer,
    offset: u64,
    write: bool,
    waiter: &mut CapacityWaiter,
) -> FileCompletion {
    transfer_steps(
        handle,
        buffer,
        offset,
        write,
        waiter,
        #[cfg(test)]
        None,
    )
    .await
}
async fn transfer_steps(
    handle: &FileHandle,
    buffer: OwnedBuffer,
    offset: u64,
    write: bool,
    waiter: &mut CapacityWaiter,
    #[cfg(test)] script: Option<transfer_tests::Script>,
) -> FileCompletion {
    let done = transfer_buffer_steps(
        handle,
        IoOwned::new(buffer),
        offset,
        write,
        waiter,
        None,
        #[cfg(test)]
        script,
    )
    .await;
    FileCompletion {
        buffer: done.buffer.into_inner(),
        bytes_completed: done.bytes_completed,
        result: done.result,
    }
}

// Owned by the submitted opcode, not its cancellation future. The source FD
// drops before its exact native-disposal guard. Only closed session code can
// attach a preaccepted retirement loan.
struct PositionedSource {
    fd: SharedFd<std::fs::File>,
    _retirement: Option<publication::session::NativeGuard>,
}
impl std::os::fd::AsFd for PositionedSource {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.fd.as_fd()
    }
}
impl PositionedSource {
    fn new(
        fd: SharedFd<std::fs::File>,
        physical: Option<&publication::session::PhysicalRoot>,
    ) -> std::io::Result<Self> {
        let retirement = physical.map(|p| p.native()).transpose()?;
        Ok(Self {
            fd,
            _retirement: retirement,
        })
    }
}
async fn transfer_owned_retirement(
    handle: &FileHandle,
    buffer: OwnedBuffer,
    offset: u64,
    write: bool,
    waiter: &mut CapacityWaiter,
    physical: Option<&publication::session::PhysicalRoot>,
) -> FileCompletion {
    let done = transfer_buffer_steps(
        handle,
        IoOwned::new(buffer),
        offset,
        write,
        waiter,
        physical,
        #[cfg(test)]
        None,
    )
    .await;
    FileCompletion {
        buffer: done.buffer.into_inner(),
        bytes_completed: done.bytes_completed,
        result: done.result,
    }
}

// A write-only implementation is sufficient for readonly framed images. Only
// IoOwned implements mutable reads; this seam cannot expose mutable source views.
trait PositionedBuffer: IoBuf + Sized {
    fn transfer_length(&mut self) -> usize {
        <Self as IoBuf>::as_init(&*self).len()
    }
    fn submit(
        self,
        fd: PositionedSource,
        offset: u64,
        start: usize,
        end: usize,
        write: bool,
    ) -> impl Future<Output = BufResult<usize, Self>>;
}
impl PositionedBuffer for IoOwned {
    fn transfer_length(&mut self) -> usize {
        compio::buf::IoBufMut::buf_capacity(self)
    }
    async fn submit(
        self,
        fd: PositionedSource,
        offset: u64,
        start: usize,
        end: usize,
        write: bool,
    ) -> BufResult<usize, Self> {
        let BufResult(result, slice) =
            submit_transfer(fd, offset, self.slice(start..end), write).await;
        BufResult(result, slice.into_inner())
    }
}
struct PositionedCompletion<B> {
    buffer: B,
    bytes_completed: usize,
    result: std::io::Result<()>,
}
async fn transfer_buffer_steps<B: PositionedBuffer>(
    handle: &FileHandle,
    buffer: B,
    offset: u64,
    write: bool,
    waiter: &mut CapacityWaiter,
    physical: Option<&publication::session::PhysicalRoot>,
    #[cfg(test)] mut script: Option<transfer_tests::Script>,
) -> PositionedCompletion<B> {
    let mut buffer = buffer;
    let mut used = 0;
    let mut interrupted = 0;
    let mut steps = 0;
    loop {
        let length = buffer.transfer_length();
        if used == length {
            return PositionedCompletion {
                bytes_completed: used,
                result: Ok(()),
                buffer,
            };
        }
        let fd = match handle.fd() {
            Ok(fd) => fd,
            Err(_) => {
                return PositionedCompletion {
                    bytes_completed: used,
                    result: Err(std::io::Error::other("closed file")),
                    buffer,
                };
            }
        };
        let fd = match PositionedSource::new(fd, physical) {
            Ok(fd) => fd,
            Err(error) => {
                return PositionedCompletion {
                    buffer,
                    bytes_completed: used,
                    result: Err(error),
                };
            }
        };
        // Snapshot before submission: refusal cannot lose a concurrent sampler
        // release or dequeue notification. This slot was claimed at admission.
        waiter.reset();
        #[cfg(not(test))]
        let end = length;
        #[cfg(test)]
        let (end, scripted) = match &mut script {
            Some(script) => script.next(offset + used as u64, used, length).await,
            None => (length, None),
        };
        let BufResult(mut result, slice) = {
            #[cfg(test)]
            if let Some(error) = scripted {
                BufResult(Err(error), buffer)
            } else {
                buffer
                    .submit(fd, offset + used as u64, used, end, write)
                    .await
            }
            #[cfg(not(test))]
            buffer
                .submit(fd, offset + used as u64, used, end, write)
                .await
        };
        buffer = slice;
        steps += 1;
        if steps == CONTINUATION_STEPS {
            steps = 0;
            yield_continuation().await;
        }
        if result.as_ref().err().is_some_and(helper_never_dispatched) {
            #[cfg(test)]
            if let Some(script) = &mut script {
                script.dispatch_refused();
            }
            match waiter.wait().await {
                Ok(()) => continue,
                Err(error) => result = Err(error),
            }
        }
        if result
            .as_ref()
            .err()
            .is_some_and(|error| error.raw_os_error() == Some(libc::EINTR))
            && interrupted < INTERRUPTED_RETRIES
        {
            interrupted += 1;
            continue;
        }
        if matches!(result, Ok(n) if n > 0) {
            interrupted = 0;
        }
        if let Some(result) = advance(&mut used, length, result, write) {
            return PositionedCompletion {
                bytes_completed: used,
                result,
                buffer,
            };
        }
    }
}
async fn submit_transfer(
    fd: PositionedSource,
    offset: u64,
    slice: compio::buf::Slice<IoOwned>,
    write: bool,
) -> BufResult<usize, compio::buf::Slice<IoOwned>> {
    if write {
        let BufResult(result, opcode) = compio::runtime::Runtime::current()
            .submit(op::WriteAt::new(fd, offset, slice))
            .await;
        BufResult(result, opcode.into_inner())
    } else {
        let BufResult(result, opcode) = compio::runtime::Runtime::current()
            .submit(op::ReadAt::new(fd, offset, slice))
            .await;
        BufResult(result, opcode.into_inner())
    }
}

/// Only the driver's opaque pre-dispatch marker proves this opcode never ran.
/// A syscall error or an Interrupted kind is not this dispatch proof.
fn helper_never_dispatched(error: &std::io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|source| source.is::<compio::driver::HelperAdmissionRefused>())
}
async fn sync_owned(
    handle: &FileHandle,
    datasync: bool,
    waiter: &mut CapacityWaiter,
) -> std::io::Result<()> {
    sync_owned_retirement(handle, datasync, waiter, None).await
}
async fn sync_owned_retirement(
    handle: &FileHandle,
    datasync: bool,
    waiter: &mut CapacityWaiter,
    physical: Option<&publication::session::PhysicalRoot>,
) -> std::io::Result<()> {
    loop {
        let fd = handle
            .fd()
            .map_err(|_| std::io::Error::other("closed file"))?;
        let fd = PositionedSource::new(fd, physical)?;
        waiter.reset();
        let BufResult(result, opcode) = compio::runtime::Runtime::current()
            .submit(op::Sync::new(fd, datasync))
            .await;
        drop(opcode); // Return the same funded loan only after actual opcode disposal.
        if result.as_ref().err().is_some_and(helper_never_dispatched) {
            waiter.wait().await?;
            continue;
        }
        return result.map(|_| ());
    }
}

/// Successful earlier syscalls completed this prefix. An error can still have
/// changed additional bytes in its attempted range; recovery must reconcile it.
pub struct FileCompletion {
    pub bytes_completed: usize,
    pub result: std::io::Result<()>,
    pub buffer: OwnedBuffer,
}

// A panicking/failed tracked task reports a terminal unknown outcome instead of
// leaving an accepted receipt parked forever. The supervisor treats task panic
// as node failure; this is not permission to retry side-effecting file operations.
async fn owned_work<T: 'static, F: Future<Output = T> + 'static>(
    future: F,
    guard: TerminalGuard<T>,
) -> Result<(), WorkerError> {
    let result = future.await;
    finish_interested(&guard.output, result);
    Ok(())
}
struct TerminalGuard<T> {
    output: LeasedArc<Completion<T>>,
}
impl<T> Drop for TerminalGuard<T> {
    fn drop(&mut self) {
        let wake = {
            let mut state = self
                .output
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if state.finished {
                return;
            }
            state.failed = true;
            state.finished = true;
            state.waker.take()
        };
        if let Some(waker) = wake {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
        }
    }
}

fn advance(
    used: &mut usize,
    length: usize,
    result: std::io::Result<usize>,
    write: bool,
) -> Option<std::io::Result<()>> {
    match result {
        Ok(0) => Some(if write {
            Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "file write returned zero",
            ))
        } else {
            Ok(())
        }),
        Ok(n) if n <= length - *used => {
            *used += n;
            None
        }
        Ok(_) => Some(Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "opcode reported excess bytes",
        ))),
        Err(error) => Some(Err(error)),
    }
}
// Root namespace syscalls are typed bounded helper jobs. No arbitrary user callback.
use crate::runtime::{RootRegistrationPermit, SupervisorRootGuard};
use crate::storage::root::{
    Descriptor as RootDescriptor, RootControl, RootInode, RootLease, RootRetirement,
};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::MetadataExt;
struct RootOpened {
    file: std::fs::File,
    inode: RootInode,
    guard: SupervisorRootGuard,
}
struct RootOpenJob {
    input: crate::buffer::SharedBuffer,
    output: LeasedArc<Completion<Result<RootOpened, std::io::Error>>>,
    descriptor: Lease,
    native: Lease,
    _box: Lease,
}
fn helper_complete<T>(output: &LeasedArc<Completion<T>>, value: T) {
    let wake = {
        let mut state = output.get().state.lock().unwrap_or_else(|e| e.into_inner());
        state.result = Some(value);
        state.finished = true;
        state.waker.take()
    };
    if let Some(wake) = wake {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake.wake()));
    }
}
#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}
fn secure_root_open(input: &[u8]) -> std::io::Result<std::fs::File> {
    let name = std::ffi::CStr::from_bytes_with_nul(input)
        .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
    let how = OpenHow {
        flags: (libc::O_RDONLY | libc::O_CLOEXEC | libc::O_DIRECTORY | libc::O_NOFOLLOW) as u64,
        mode: 0,
        resolve: 0x02 | 0x04, // Linux RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS
    };
    // SAFETY: valid NUL-terminated charged input and exact Linux open_how ABI.
    // Unsupported kernels fail; no symlink-following fallback.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            libc::AT_FDCWD,
            name.as_ptr(),
            &how,
            size_of::<OpenHow>(),
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: unique newly opened directory descriptor.
    Ok(unsafe { std::fs::File::from_raw_fd(fd as i32) })
}
fn inode(file: &std::fs::File) -> std::io::Result<RootInode> {
    let metadata = file.metadata()?;
    if !metadata.is_dir() {
        return Err(std::io::Error::from_raw_os_error(libc::ENOTDIR));
    }
    Ok(RootInode::new(metadata.dev(), metadata.ino()))
}
impl Dispatchable for RootOpenJob {
    fn run(self: Box<Self>) {
        let Self {
            input,
            output,
            descriptor,
            native,
            _box,
        } = *self;
        let result = (|| {
            let file = secure_root_open(input.as_slice())?;
            // SAFETY: live uniquely owned directory, nonblocking exclusive OFD flock.
            if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let identity = inode(&file)?;
            // SAFETY: duplicate this same open-file-description; never separately reopen.
            let dup = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
            if dup < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: newly owned duplicate, retained by supervision until actual joins.
            let guard = SupervisorRootGuard {
                file: Some(unsafe { std::fs::File::from_raw_fd(dup) }),
                _descriptor: descriptor,
                _native: native,
                _input: input,
            };
            Ok(RootOpened {
                file,
                inode: identity,
                guard,
            })
        })();
        helper_complete(&output, result);
    }
}
struct RootLifetime {
    retirement: RootRetirement,
    file: Option<FileHandle>,
}
impl Future for RootLifetime {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(&mut self.retirement).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(()) => {
                self.file.take();
                Poll::Ready(Ok(()))
            }
        }
    }
}
struct RootChildJob {
    root: RootLease,
    name: CString,
    create: bool,
    output: LeasedArc<Completion<Result<std::fs::File, std::io::Error>>>,
    _box: Lease,
    _path: Lease,
}
impl Dispatchable for RootChildJob {
    fn run(self: Box<Self>) {
        let result = (|| {
            let check = secure_root_open(self.root.input())?;
            if inode(&check)? != self.root.identity() {
                return Err(std::io::Error::from_raw_os_error(libc::ESTALE));
            }
            drop(check); // temporary verification and child never share the FD slot
            let how = OpenHow {
                flags: (libc::O_RDWR
                    | libc::O_CLOEXEC
                    | libc::O_NOFOLLOW
                    | libc::O_NONBLOCK
                    | if self.create { libc::O_CREAT } else { 0 }) as u64,
                mode: if self.create { 0o600 } else { 0 },
                resolve: 0x02 | 0x04 | 0x08, // no magic/symlinks, beneath pinned root
            };
            // SAFETY: immutable counted root pin retains supervisor-owned dirfd;
            // exact single component and Linux ABI, no pathname fallback.
            let fd = unsafe {
                libc::syscall(
                    libc::SYS_openat2,
                    self.root.descriptor().fd,
                    self.name.as_ptr(),
                    &how,
                    size_of::<OpenHow>(),
                )
            };
            if fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: unique newly opened child descriptor, retired on this helper if invalid.
            let file = unsafe { std::fs::File::from_raw_fd(fd as i32) };
            if !file.metadata()?.is_file() {
                return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
            }
            Ok(file)
        })();
        helper_complete(&self.output, result);
    }
}
type HelperOutput<T> = (Receipt<T>, LeasedArc<Completion<T>>);
type CompletionControls<T> = (LeasedArc<Completion<T>>, LeasedArc<Completion<T>>);
impl IoAdapter {
    fn helper_output<T: 'static>(&self) -> Result<HelperOutput<T>, IoError> {
        let (completion, output) = self.completion_control()?;
        Ok((Receipt { completion }, output))
    }
    fn completion_control<T: 'static>(&self) -> Result<CompletionControls<T>, IoError> {
        let completion = LeasedArc::try_new(
            self.ctx.memory().pool(Pool::Native),
            Completion {
                state: Mutex::new(State {
                    result: None,
                    finished: false,
                    failed: false,
                    waiting: false,
                    waker: None,
                }),
                interest: AtomicBool::new(true),
                owner: self.ctx.token(),
            },
        )
        .map_err(|(_, e)| IoError::Admission(e))?;
        let output = completion.try_clone()?;
        Ok((completion, output))
    }
    pub(crate) fn secure_directory_lock(
        self: &Rc<Self>,
        control: LeasedArc<RootControl>,
        registration: RootRegistrationPermit,
    ) -> Result<Receipt<Result<RootLease, IoError>>, IoError> {
        if !control.get().origin.same_runtime(&self.ctx.token()) {
            return Err(IoError::StaleOwner);
        }
        let job = self.reserve(control.get().input.capacity() as u64, false)?;
        let handle = self.unopened_handle(None)?;
        let lifetime = self.ctx.reserve_task(size_of::<RootLifetime>())?;
        let retirement = RootRetirement {
            control: control.try_clone()?,
        };
        let descriptor = self
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        let native = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<SupervisorRootGuard>() as u64, 1))?;
        let box_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<RootOpenJob>() as u64, 1))?;
        let (receipt, output) = self.helper_output()?;
        let mut waiter = self.ctx.file_helpers().capacity_waiter()?;
        let input = control
            .get()
            .input
            .try_clone()
            .map_err(|error| match error {
                crate::buffer::BufferError::Reservation(error) => IoError::Admission(error),
                crate::buffer::BufferError::InvalidLayout => IoError::Invalid,
                crate::buffer::BufferError::AllocationFailed => {
                    IoError::System(std::io::Error::from_raw_os_error(libc::ENOMEM))
                }
            })?;
        let helpers = self.ctx.file_helpers().clone();
        self.launch(job, async move {
            let mut helper = RootOpenJob {
                input,
                output,
                descriptor,
                native,
                _box: box_credit,
            };
            loop {
                waiter.reset();
                match helpers.dispatch(helper) {
                    Ok(()) => break,
                    Err(compio::driver::DispatchError(returned)) => {
                        helper = returned;
                        if helpers.is_closed() {
                            return Err(IoError::Closed);
                        }
                        waiter.wait().await.map_err(IoError::System)?;
                    }
                }
            }
            let opened = receipt.wait()?.await??;
            let fd = opened
                .guard
                .file
                .as_ref()
                .expect("supervisor duplicate")
                .as_raw_fd();
            *handle.core.get().fd.borrow_mut() = Some(SharedFd::new(opened.file));
            registration.install(opened.guard);
            control
                .get()
                .descriptor
                .set(RootDescriptor {
                    fd,
                    inode: opened.inode,
                })
                .map_err(|_| IoError::Invalid)?;
            let root = RootLease::first(control);
            if lifetime
                .launch(RootLifetime {
                    retirement,
                    file: Some(handle),
                })
                .is_err()
            {
                return Err(IoError::TaskFailed);
            }
            Ok(root)
        })
    }
    /// Root-relative regular file access, never a pathname fallback. Both the job
    /// and eventual close retain the root pin. O_NOFOLLOW rejects child symlinks.
    pub fn open_at(
        self: &Rc<Self>,
        root: &RootLease,
        name: &str,
        create: bool,
    ) -> Result<Receipt<Result<FileHandle, IoError>>, IoError> {
        root.validate(&self.ctx)?;
        if name.is_empty()
            || name.len() > 255
            || name.contains('/')
            || name.contains('\0')
            || name == "."
            || name == ".."
        {
            return Err(IoError::Invalid);
        }
        let job = self.reserve(name.len() as u64 + 1, false)?;
        let handle = self.unopened_handle(Some(root.try_clone()?))?;
        let verify_root = root.try_clone()?;
        let box_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<RootChildJob>() as u64, 1))?;
        let (receipt, output) = self.helper_output()?;
        let mut waiter = self.ctx.file_helpers().capacity_waiter()?;
        let helpers = self.ctx.file_helpers().clone();
        let path_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(name.len() as u64 + 1, 1))?;
        let name = CString::new(name).map_err(|_| IoError::Invalid)?;
        self.launch(job, async move {
            let mut helper = RootChildJob {
                root: verify_root,
                name,
                create,
                output,
                _box: box_credit,
                _path: path_credit,
            };
            loop {
                waiter.reset();
                match helpers.dispatch(helper) {
                    Ok(()) => break,
                    Err(compio::driver::DispatchError(returned)) => {
                        helper = returned;
                        if helpers.is_closed() {
                            return Err(IoError::Closed);
                        }
                        waiter.wait().await.map_err(IoError::System)?;
                    }
                }
            }
            let file = receipt.wait()?.await??;
            *handle.core.get().fd.borrow_mut() = Some(SharedFd::new(file));
            Ok(handle)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn injected_short_zero_and_failed_completion_progress() {
        let mut used = 0;
        assert!(advance(&mut used, 8, Ok(2), true).is_none());
        assert_eq!(used, 2);
        assert!(advance(&mut used, 8, Ok(1), true).is_none());
        assert_eq!(used, 3);
        assert_eq!(
            advance(
                &mut used,
                8,
                Err(std::io::Error::from_raw_os_error(libc::EIO)),
                true
            )
            .unwrap()
            .unwrap_err()
            .raw_os_error(),
            Some(libc::EIO)
        );
        assert_eq!(used, 3);
        assert_eq!(
            advance(&mut used, 8, Ok(0), true)
                .unwrap()
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::WriteZero
        );
        assert!(advance(&mut used, 8, Ok(0), false).unwrap().is_ok());
        assert_eq!(
            advance(&mut used, 8, Ok(9), true)
                .unwrap()
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
        assert_eq!(used, 3);
        for error in [
            std::io::Error::from_raw_os_error(libc::EINTR),
            std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                "helper admission unavailable",
            ),
            std::io::Error::from_raw_os_error(libc::EBUSY),
        ] {
            assert!(!helper_never_dispatched(&error));
        }
    }
    #[test]
    fn gated_real_write_sync_fifo_and_failed_task_terminal() {
        use crate::{
            config::BrokerConfig,
            runtime::Foundation,
            worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
        };
        use std::sync::{Arc, mpsc};
        use std::time::Duration;
        let path = std::env::temp_dir().join(format!("kascada-io-unit-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let config = BrokerConfig::default().validate().unwrap();
        let mode = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        };
        let workers = WorkerOptions {
            driver: mode,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap();
        let owner_path = path.clone();
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let mut foundation = Foundation::start(workers, move |ctx| {
            let (path, done) = (owner_path.clone(), done_tx.clone());
            async move {
                let io = IoAdapter::new(&ctx).unwrap();
                let open = io.open(&path, true).unwrap();
                let file = open.wait().unwrap().await.unwrap().unwrap();
                drop(open);
                // Artificially hold the adapter lane BEFORE real kernel submission.
                // This is admission/observation delay, not a physical disk-stall claim.
                io.lanes.busy.set(true);
                let gate = Lane {
                    lanes: io.lanes.clone(),
                };
                let mut bytes =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 7).unwrap();
                bytes.as_mut_slice().copy_from_slice(b"durable");
                let write = io
                    .write_at(&file, bytes, 0)
                    .map_err(|(_, e)| WorkerError(e.to_string()))?;
                let sync = io.sync(&file, false).unwrap();
                assert_eq!(
                    io.lanes.queue.borrow().len(),
                    2,
                    "queued synchronously before executor polls"
                );
                compio::time::sleep(Duration::from_millis(10)).await;
                assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 2);
                assert!(ctx.memory().pool(Pool::Ingress).used().bytes >= 7);
                drop(gate);
                // Await later submission first: it cannot overtake the earlier write.
                sync.wait().unwrap().await.unwrap().unwrap();
                drop(sync);
                let completed = write.wait().unwrap().await.unwrap();
                completed.result.unwrap();
                assert_eq!(completed.bytes_completed, 7);
                drop(completed.buffer);
                drop(write);
                let completion = LeasedArc::try_new(
                    ctx.memory().pool(Pool::Native),
                    Completion::<()> {
                        state: Mutex::new(State {
                            result: None,
                            finished: false,
                            failed: false,
                            waiting: false,
                            waker: None,
                        }),
                        interest: AtomicBool::new(true),
                        owner: ctx.token(),
                    },
                )
                .map_err(|(_, e)| WorkerError(e.to_string()))?;
                let output = completion.try_clone().unwrap();
                struct PanicWake;
                impl std::task::Wake for PanicWake {
                    fn wake(self: Arc<Self>) {
                        panic!("injected fallback wake panic");
                    }
                }
                output.get().state.lock().unwrap().waker =
                    Some(std::task::Waker::from(Arc::new(PanicWake)));
                drop(TerminalGuard { output });
                let failed = Receipt { completion };
                assert!(matches!(
                    failed.wait().unwrap().await,
                    Err(IoError::TaskFailed)
                ));
                drop(failed);
                drop(file);
                drop(io);
                done.try_send(()).unwrap();
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let report = foundation.drain(Duration::from_secs(10)).unwrap();
        assert!(report.failure.is_none());
        assert!(report.owners.iter().all(|owner| owner.driver == mode));
        assert_eq!(std::fs::read(&path).unwrap(), b"durable");
        std::fs::remove_file(path).unwrap();
        assert_eq!(
            foundation.counts().budget(Count::FileDescriptors).used(),
            Capacity::ZERO
        );
        assert_eq!(
            foundation.memory().pool(Pool::Native).used(),
            Capacity::ZERO
        );
    }
}

#[cfg(test)]
mod close_tests;
