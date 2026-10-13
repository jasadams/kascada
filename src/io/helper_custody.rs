//! IO-owned one-slot helper terminal custody. Only the adapter task registers a
//! waker here; requester failure/interest never touches this physical result.
use super::publication::{
    DirectoryHandle, MAX_PUBLICATION_DEPTH, OpenBody, OpenedPublication, StageFailure, open_body,
};
use super::reconciliation::{
    ReconciliationBody, ReconciliationPermit, TruncationBody, failed_reconciliation,
    reconciliation_body, truncation_body,
};
use super::*;
use std::{mem::align_of, sync::Arc};
// Keep the typed result inline in the preclaimed terminal backing. A result box
// would need a separate preclaimed allocation or allocate after dispatch.
#[allow(clippy::large_enum_variant)]
pub(super) enum HelperPayload {
    Reconciliation(ReconciliationCompletion),
    RootedOpen(Result<OpenedPublication, StageFailure>),
}
// The one preclaimed cell contains its bounded result inline; boxing this
// variant would introduce a new backing allocation after helper dispatch.
#[allow(clippy::large_enum_variant)]
pub(super) enum HelperTerminal {
    Returned(HelperPayload),
    FailedUnknown,
    NotDispatched,
}
struct State {
    terminal: Option<HelperTerminal>,
    retired: bool,
    task: Option<Waker>,
}
struct Backing {
    state: Mutex<State>,
    _allocation: Lease,
}
pub(super) struct HelperCell {
    backing: Arc<Backing>,
    _reference: Lease,
}
pub(super) struct HelperToken {
    owner: OwnerToken,
    #[cfg(test)]
    pub(super) delayed_unwind: Option<publication::FixturePublicationGate>,
    backing: Arc<Backing>,
    _reference: Lease,
}
impl HelperCell {
    pub(super) fn prepare(ctx: &ShardContext) -> Result<(Self, HelperToken), IoError> {
        let pool = ctx.memory().pool(Pool::Native);
        let allocation = pool.try_reserve(Capacity::new(
            (size_of::<Backing>() + 2 * size_of::<usize>() + align_of::<Backing>()) as u64,
            1,
        ))?;
        let reference = pool.try_reserve(Capacity::new(size_of::<Self>() as u64, 0))?;
        let helper_reference =
            pool.try_reserve(Capacity::new(size_of::<HelperToken>() as u64, 0))?;
        let backing = Arc::new(Backing {
            state: Mutex::new(State {
                terminal: None,
                retired: false,
                task: None,
            }),
            _allocation: allocation,
        });
        Ok((
            Self {
                backing: Arc::clone(&backing),
                _reference: reference,
            },
            HelperToken {
                owner: ctx.token(),
                #[cfg(test)]
                delayed_unwind: None,
                backing,
                _reference: helper_reference,
            },
        ))
    }
    #[cfg(test)]
    pub(super) fn retired_for_test(&self) -> bool {
        self.backing
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retired
    }
    pub(super) fn poll_terminal(&self, cx: &mut Context<'_>) -> Poll<HelperTerminal> {
        let mut state = self.backing.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.retired {
            state.task = None;
            Poll::Ready(
                state
                    .terminal
                    .take()
                    .expect("one terminal take after body retirement"),
            )
        } else {
            state.task = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
impl HelperToken {
    pub(super) fn complete(&self, terminal: HelperTerminal) {
        // The private physical failure cannot wake its custodian until new
        // runtime admission is fenced. Pool supervision still receives unwind.
        if matches!(terminal, HelperTerminal::FailedUnknown) {
            self.owner.report_helper_body_failure();
        }
        let mut state = self.backing.state.lock().unwrap_or_else(|e| e.into_inner());
        assert!(
            state.terminal.is_none() && !state.retired,
            "one physical terminal"
        );
        state.terminal = Some(terminal);
    }
}
impl Drop for HelperToken {
    fn drop(&mut self) {
        let task = {
            let mut state = self.backing.state.lock().unwrap_or_else(|e| e.into_inner());
            // Unexpected body disposal is terminal unknown, never permanent Pending.
            if state.terminal.is_none() {
                state.terminal = Some(HelperTerminal::FailedUnknown);
            }
            state.retired = true;
            state.task.take()
        };
        if let Some(task) = task {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| task.wake()));
        }
    }
}

// The closed operation input is already funded by its actual inline layout.
// Boxing adds another backing/item; the owned body still needs byte funding.
#[allow(clippy::large_enum_variant)]
pub(super) enum HelperInput {
    Reconciliation(ReconciliationBody),
    Truncation(TruncationBody),
    RootedOpen(OpenBody),
}
pub(super) struct HelperJob {
    pub(super) input: HelperInput,
    pub(super) token: HelperToken,
}
pub(super) struct Custody {
    pub(super) job: Job,
    pub(super) lane: Option<Lane>,
    pub(super) sync: Option<SyncLane>,
    pub(super) pins: HelperPins,
}
pub(super) enum HelperPins {
    Reconciliation(ReconciliationPins),
}
pub(super) struct ReconciliationPins {
    pub(super) _root_directory: DirectoryHandle,
    pub(super) _directory: DirectoryHandle,
    pub(super) _files: [Option<FileHandle>; 6],
    pub(super) _descriptor_refs: [Option<SharedFd<std::fs::File>>; 6],
    pub(super) _directory_slots: [Option<FileHandle>; MAX_PUBLICATION_DEPTH],
    pub(super) _verification: Lease,
}
pub(super) struct CustodyControl {
    pub(super) io: Rc<IoAdapter>,
    pub(super) physical: HelperCell,
    pub(super) custody: RefCell<Option<Custody>>,
    pub(super) helper: RefCell<Option<HelperJob>>,
    pub(super) observed: RefCell<Option<Result<ReconciliationCompletion, IoError>>>,
    pub(super) waiter: RefCell<CapacityWaiter>,
    pub(super) _frame: Lease,
    #[cfg(test)]
    pub(super) panic_worker: Cell<bool>,
    #[cfg(test)]
    pub(super) task_waker: RefCell<Option<Waker>>,
    #[cfg(test)]
    pub(super) dispatch_pool: RefCell<Option<compio::driver::AsyncifyPool>>,
}
// The semantic observer never owns physical work. Its terminal guard is a
// public failure latch, separate from the helper's single authoritative slot.
pub(super) struct ReconciliationWorker {
    pub(super) control: LeasedArc<CustodyControl>,
    pub(super) terminal: TerminalGuard<ReconciliationCompletion>,
}
impl Future for ReconciliationWorker {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        #[cfg(test)]
        assert!(
            !self.control.get().panic_worker.get(),
            "qualification reconciliation worker panic"
        );
        let result = self.control.get().observed.borrow_mut().take();
        match result {
            None => Poll::Pending,
            Some(Ok(result)) => {
                finish_interested(&self.terminal.output, result);
                Poll::Ready(())
            }
            Some(Err(_)) => Poll::Ready(()),
        }
    }
}
pub(super) fn task_bytes() -> usize {
    size_of::<CustodyTask>()
}
pub(super) fn worker_bytes() -> usize {
    fn size<'a, F: Future>(_: fn(&'a CustodyControl) -> F) -> usize {
        size_of::<F>()
    }
    size(run_reconciliation_body) + custody_frame_bytes()
}

fn custody_frame_bytes() -> usize {
    fn size<F: Future>(_: fn(LeasedArc<CustodyControl>, ReconciliationWorker) -> F) -> usize {
        size_of::<F>()
    }
    size(custody_task)
}
type CustodyFuture = Pin<Box<dyn Future<Output = Result<(), WorkerError>>>>;
struct CustodyTask {
    control: Option<LeasedArc<CustodyControl>>,
    worker: Option<ReconciliationWorker>,
    inner: Option<CustodyFuture>,
}
impl Future for CustodyTask {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.inner.is_none() {
            self.inner = Some(Box::pin(custody_task(
                self.control.take().expect("accepted control"),
                self.worker.take().expect("accepted observer"),
            )));
        }
        self.inner.as_mut().expect("custody task").as_mut().poll(cx)
    }
}

fn unbox_helper(job: Box<HelperJob>) -> (HelperInput, HelperToken) {
    let HelperJob { input, token } = *job;
    (input, token)
}
impl Dispatchable for HelperJob {
    fn run(self: Box<Self>) {
        // Free the dispatch box before retiring the owned body and token.
        let (input, token) = unbox_helper(self);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match input {
            HelperInput::Reconciliation(body) => {
                HelperPayload::Reconciliation(reconciliation_body(body))
            }
            HelperInput::Truncation(body) => HelperPayload::Reconciliation(truncation_body(body)),
            HelperInput::RootedOpen(body) => HelperPayload::RootedOpen(open_body(body)),
        }));
        match result {
            Ok(result) => token.complete(HelperTerminal::Returned(result)),
            Err(panic) => {
                token.complete(HelperTerminal::FailedUnknown);
                #[cfg(test)]
                let delayed_unwind = token.delayed_unwind.clone();
                drop(token);
                #[cfg(test)]
                if let Some(gate) = delayed_unwind {
                    gate.helper_wait().expect("bounded delayed outer unwind");
                }
                std::panic::resume_unwind(panic);
            }
        }
        drop(token);
    }
}
/// Capacity refusal retains the exact admitted input. Closure disposes the unused
/// body before terminal retirement; only the adapter task polls the physical cell.
pub(super) async fn dispatch_helper(
    helpers: &compio::driver::AsyncifyPool,
    pending: &RefCell<Option<HelperJob>>,
    waiter: &mut CapacityWaiter,
) {
    loop {
        let Some(helper) = pending.borrow_mut().take() else {
            return;
        };
        waiter.reset();
        match helpers.dispatch(helper) {
            Ok(()) => return,
            Err(compio::driver::DispatchError(returned)) => {
                // Restore accepted custody BEFORE any cancellable capacity wait.
                *pending.borrow_mut() = Some(returned);
                if helpers.is_closed() || waiter.wait().await.is_err() {
                    let HelperJob { input, token } =
                        pending.borrow_mut().take().expect("pending helper");
                    drop(input);
                    token.complete(HelperTerminal::NotDispatched);
                    drop(token);
                    return;
                }
            }
        }
    }
}

#[allow(clippy::await_holding_refcell_ref)]
async fn run_reconciliation_body(
    owner: &CustodyControl,
) -> Result<ReconciliationCompletion, IoError> {
    let (lanes, slot) = {
        let custody = owner.custody.borrow();
        let custody = custody.as_ref().expect("custody");
        (custody.job.adapter.lanes.clone(), custody.job.slot)
    };
    let entered = lane(lanes, slot).await;
    {
        let mut custody = owner.custody.borrow_mut();
        let custody = custody.as_mut().expect("custody");
        custody.lane = Some(entered);
        custody.sync = Some(SyncLane::acquire(owner.io.clone()));
    }
    let mut waiter = owner.waiter.borrow_mut();
    // Qualification can select a real preclosed dispatch pool without closing
    // the canonical runtime pool that still owns preaccepted descriptor closes.
    #[cfg(test)]
    let dispatch_pool = owner.dispatch_pool.borrow();
    #[cfg(test)]
    let helpers = dispatch_pool
        .as_ref()
        .unwrap_or_else(|| owner.io.ctx.file_helpers());
    #[cfg(not(test))]
    let helpers = owner.io.ctx.file_helpers();
    dispatch_helper(helpers, &owner.helper, &mut waiter).await;
    match poll_fn(|cx| owner.physical.poll_terminal(cx)).await {
        HelperTerminal::Returned(HelperPayload::Reconciliation(result)) => Ok(result),
        HelperTerminal::Returned(HelperPayload::RootedOpen(_)) => {
            unreachable!("reconciliation result type")
        }
        HelperTerminal::FailedUnknown => Err(IoError::TaskFailed),
        HelperTerminal::NotDispatched => Ok(failed_reconciliation()),
    }
}
fn fail_observer(observer: &ReconciliationWorker) {
    let (result, wake) = {
        let mut state = observer
            .terminal
            .output
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // A taken result is irrevocable. Failure wins every untaken result.
        if state.finished && state.result.is_none() && !state.failed {
            return;
        }
        state.failed = true;
        state.finished = true;
        (state.result.take(), state.waker.take())
    };
    drop(result);
    if let Some(wake) = wake {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake.wake()));
    }
}
fn poll_observer(
    worker: &mut Option<ReconciliationWorker>,
    owner: &CustodyControl,
    cx: &mut Context<'_>,
    failed: &mut bool,
) {
    let Some(observer) = worker.as_mut() else {
        return;
    };
    let polled =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Pin::new(observer).poll(cx)));
    if matches!(polled, Ok(Poll::Pending)) {
        return;
    }
    let panicked = polled.is_err();
    if panicked {
        fail_observer(worker.as_ref().expect("live observer"));
    }
    let destroyed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(worker.take())));
    if panicked || destroyed.is_err() {
        *failed = true;
        owner.io.ctx.token().report_helper_observer_failure();
    }
}
// One tracked task avoids partial two-task acceptance. Catch only the semantic
// observer; the private custodian itself is never treated as successfully retired
// after unwind. Observer failure closes admission immediately, but task completion
// and supervision retain custody through the real helper boundary.
async fn custody_task(
    control: LeasedArc<CustodyControl>,
    worker: ReconciliationWorker,
) -> Result<(), WorkerError> {
    let owner = control.get();
    let mut physical = Box::pin(run_reconciliation_body(owner));
    let mut worker = Some(worker);
    let mut failed = false;
    poll_fn(|cx| {
        #[cfg(test)]
        {
            *owner.task_waker.borrow_mut() = Some(cx.waker().clone());
        }
        poll_observer(&mut worker, owner, cx, &mut failed);
        match physical.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                *owner.observed.borrow_mut() = Some(result);
                poll_observer(&mut worker, owner, cx, &mut failed);
                // Result-owned witness/name leases retire before pins and lane.
                drop(owner.observed.borrow_mut().take());
                if let Some(mut custody) = owner.custody.borrow_mut().take() {
                    drop(custody.sync.take());
                    drop(custody.lane.take());
                    let HelperPins::Reconciliation(pins) = custody.pins;
                    drop(pins);
                    drop(custody.job);
                }
                Poll::Ready(if failed {
                    Err(WorkerError("reconciliation observer panicked".into()))
                } else {
                    Ok(())
                })
            }
        }
    })
    .await
}

#[allow(clippy::result_large_err)]
pub(super) fn accept_reconciliation(
    mut prepared: ReconciliationPermit,
) -> Result<Receipt<ReconciliationCompletion>, (ReconciliationPermit, IoError)> {
    if prepared
        .control
        .get()
        .io
        .ctx
        .validate_assignment(&prepared.control.get().io.ctx.token())
        .is_err()
    {
        return Err((prepared, IoError::StaleOwner));
    }
    let permit = prepared
        .control
        .get()
        .custody
        .borrow_mut()
        .as_mut()
        .expect("custody")
        .job
        .permit
        .take()
        .expect("task");
    let task = CustodyTask {
        control: prepared.task_control.take(),
        worker: prepared.worker.take(),
        inner: None,
    };
    // The future is not polled until launch returns. FIFO is inserted only
    // after successful launch; refusal restores the intact prepared future.
    // To recover its fields, use a named task wrapper rather than async args.
    match permit.launch(task) {
        Ok(()) => {
            let owner = prepared.control.get();
            let custody = owner.custody.borrow();
            let custody = custody.as_ref().expect("custody");
            let mut queue = custody.job.adapter.lanes.queue.borrow_mut();
            queue.push_back(custody.job.slot);
            let lanes = &custody.job.adapter.lanes;
            lanes
                .queued_high_water
                .set(lanes.queued_high_water.get().max(queue.len()));
            Ok(Receipt {
                completion: prepared.completion,
            })
        }
        Err((permit, mut task, error)) => {
            prepared.task_control = task.control.take();
            prepared.worker = task.worker.take();
            prepared
                .control
                .get()
                .custody
                .borrow_mut()
                .as_mut()
                .expect("custody")
                .job
                .permit = Some(permit);
            Err((prepared, IoError::Admission(error)))
        }
    }
}

#[cfg(test)]
pub(super) fn custody_layout() -> [usize; 7] {
    [
        size_of::<HelperJob>(),
        size_of::<CustodyControl>(),
        size_of::<Backing>() + 2 * size_of::<usize>() + align_of::<Backing>(),
        size_of::<HelperCell>(),
        size_of::<HelperToken>(),
        task_bytes(),
        worker_bytes(),
    ]
}
