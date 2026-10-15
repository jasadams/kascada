//! Canonical closed metadata IO programs; no engine authority is minted here.
mod physical;
#[cfg(test)]
mod remaining_tests;
#[cfg(test)]
mod tests;
use super::*;
pub(in crate::io) use physical::HelperGuard;
pub(in crate::io::publication) use physical::HelperResult;
pub(in crate::io) use physical::{NativeGuard, PhysicalRoot};

/// Exactly three files in one already-qualified physical directory. Stage0/2
/// are guarded state replacements; stage1 is a no-replace immutable generation.
pub struct SessionFile<'a> {
    pub temporary: &'a str,
    pub final_name: &'a str,
    pub policy: PublicationPolicy,
    pub buffer: OwnedBuffer,
}
/// Remaining physical publications only. Full storage reconciliation must
/// separately qualify resume authority and resynchronize the existing files.
pub(crate) enum RemainingSession<'a> {
    MissingHeader([SessionFile<'a>; 2]),
    ExistingHeader(SessionFile<'a>),
}
enum Program<'a> {
    Complete([SessionFile<'a>; 3]),
    Remaining(RemainingSession<'a>),
}
#[derive(Clone, Copy)]
enum Shape {
    Complete,
    MissingHeader,
    ExistingHeader,
}
impl Shape {
    fn count(self) -> usize {
        match self {
            Self::Complete => 3,
            Self::MissingHeader => 2,
            Self::ExistingHeader => 1,
        }
    }
    fn predecessor(self) -> usize {
        if matches!(self, Self::MissingHeader) {
            1
        } else {
            0
        }
    }
    fn policy(self, index: usize) -> PublicationPolicy {
        if (matches!(self, Self::Complete) && index == 1)
            || (matches!(self, Self::MissingHeader) && index == 0)
        {
            PublicationPolicy::NewGeneration
        } else {
            PublicationPolicy::ReplacePartitionState
        }
    }
    fn recover<'a>(self, mut files: [Option<SessionFile<'a>>; 3]) -> Program<'a> {
        match self {
            Self::Complete => Program::Complete(files.map(|f| f.expect("exact original file"))),
            Self::MissingHeader => Program::Remaining(RemainingSession::MissingHeader([
                files[0].take().expect("header"),
                files[1].take().expect("state"),
            ])),
            Self::ExistingHeader => Program::Remaining(RemainingSession::ExistingHeader(
                files[0].take().expect("state"),
            )),
        }
    }
}
#[derive(Clone, Copy)]
struct FileNames<'a> {
    temporary: &'a str,
    final_name: &'a str,
    policy: PublicationPolicy,
}
struct Execution {
    job: Job,
    resources: ExecutionResources,
    lane: Option<Lane>,
    sync: Option<SyncLane>,
}
struct Owner {
    io: Rc<IoAdapter>,
    physical: PhysicalRoot,
    opens: [Option<OpenCustody>; 3],
    shape: Shape,
    bindings: RefCell<[Option<PublicationBindings>; 3]>,
    work: RefCell<[Option<PublicationWork>; 3]>,
    execution: RefCell<Option<Execution>>,
    results: RefCell<[Option<PublicationCompletion>; 3]>,
    requested: Cell<Option<usize>>,
    next: Cell<usize>,
    stop: Cell<bool>,
    finished: Cell<bool>,
    #[cfg(test)]
    panic_worker: Cell<bool>,
    #[cfg(test)]
    native_submission: RefCell<Option<FixturePublicationGate>>,
    worker: RefCell<Option<Waker>>,
    requester: RefCell<Option<Waker>>,
}
pub struct PublicationSessionPermit {
    owner: LeasedArc<Owner>,
    worker: Option<Worker>,
    custodian: Option<LeasedArc<Owner>>,
    custody_task: Option<TaskPermit>,
}
/// No authority capability: the semantic owner validates every previous physical
/// result before it requests the next fixed stage. Dropping interest stops future
/// stages and leaves the independently tracked current stage draining.
pub struct PublicationSession {
    owner: LeasedArc<Owner>,
    taken: usize,
}
type WorkerFuture = Pin<Box<dyn Future<Output = Result<(), WorkerError>>>>;
struct Worker {
    owner: LeasedArc<Owner>,
    inner: Option<WorkerFuture>,
}
fn wake_owned(waker: Option<Waker>) {
    if let Some(waker) = waker {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
    }
}
impl Owner {
    fn terminal(&self) {
        self.finished.set(true);
        self.physical.terminal();
    }
}
impl Future for Worker {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        *self.owner.get().worker.borrow_mut() = Some(cx.waker().clone());
        #[cfg(test)]
        assert!(
            !self.owner.get().panic_worker.get(),
            "qualification session worker panic"
        );
        #[cfg(test)]
        if let Some(gate) = self.owner.get().native_submission.borrow().as_ref()
            && gate.entered()
            && std::pin::pin!(gate.owner_wait()).poll(cx).is_pending()
        {
            // Retain the exact submitted future even if its CQE is now ready.
            return Poll::Pending;
        }
        let result = self.inner.as_mut().expect("live worker").as_mut().poll(cx);
        #[cfg(test)]
        if result.is_pending()
            && self.owner.get().physical.backing_native_for_test()
            && let Some(gate) = self.owner.get().native_submission.borrow().as_ref()
        {
            // Armed only after Write completed. Sync has no intervening await:
            // Submit::poll returns Pending only after driver submission. A loan
            // created for an unpolled opcode cannot reach this boundary.
            let _ = std::pin::pin!(gate.owner_wait()).poll(cx);
        }
        result
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        // Separate terminal cells; no borrow of the custody/resources currently
        // held by the inner future. The latch precedes actual opcode cancellation.
        self.owner.get().terminal();
        drop(self.inner.take());
        for work in self.owner.get().work.borrow_mut().iter_mut() {
            drop(work.take());
        }
        let wake = self.owner.get().requester.borrow_mut().take();
        wake_owned(wake);
    }
}
// The independently retained custody must keep these exact bindings/resources
// borrowed until the sole operation body returns; Drop first cancels the inner
// future, releasing both borrows before custodian retirement can access them.
#[allow(clippy::await_holding_refcell_ref)]
async fn run_worker(owner: LeasedArc<Owner>) -> Result<(), WorkerError> {
    let control = owner.get();
    for index in 0..control.shape.count() {
        let requested = poll_fn(|cx| {
            if control.stop.get() {
                return Poll::Ready(false);
            }
            if control.requested.get() == Some(index) {
                return Poll::Ready(true);
            }
            *control.worker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
        if !requested {
            return Ok(());
        }
        if control
            .io
            .ctx
            .validate_assignment(&control.io.ctx.token())
            .is_err()
        {
            return Err(WorkerError("stale publication session owner".into()));
        }
        let (lanes, slot) = {
            let execution = control.execution.borrow();
            let execution = execution.as_ref().expect("physical custody");
            (execution.job.adapter.lanes.clone(), execution.job.slot)
        };
        {
            let mut queue = lanes.queue.borrow_mut();
            queue.push_back(slot);
            lanes
                .queued_high_water
                .set(lanes.queued_high_water.get().max(queue.len()));
        }
        let work = control.work.borrow_mut()[index]
            .take()
            .expect("next immutable stage");
        let depth = work.depth;
        let done = {
            let mut bindings = control.bindings.borrow_mut();
            let mut execution = control.execution.borrow_mut();
            let Execution {
                resources,
                lane,
                sync,
                ..
            } = execution.as_mut().expect("physical custody");
            execute_file_work(
                work,
                bindings[index].as_mut().expect("stage bindings"),
                control.io.ctx.file_helpers(),
                resources,
                Some(&control.physical),
                Some(&control.opens),
                Some(OpenAdmission {
                    io: control.io.clone(),
                    lanes,
                    slot,
                    lane,
                    sync,
                }),
            )
            .await
        };
        {
            let mut execution = control.execution.borrow_mut();
            let execution = execution.as_mut().expect("physical custody");
            drop(execution.sync.take());
            drop(execution.lane.take());
        }
        let result = control.bindings.borrow_mut()[index]
            .take()
            .expect("stage bindings")
            .finish(done, depth);
        let success = result.result.is_ok();
        control.results.borrow_mut()[index] = Some(result);
        control.requested.set(None);
        control.next.set(index + 1);
        let wake = control.requester.borrow_mut().take();
        wake_owned(wake);
        if !success {
            return Ok(());
        }
    }
    Ok(())
}
async fn retire(owner: LeasedArc<Owner>) -> Result<(), WorkerError> {
    let control = owner.get();
    poll_fn(|cx| control.physical.poll_retired(cx)).await;
    let mut execution = control.execution.borrow_mut().take();
    // A worker can unwind after Open physically succeeds but before receiving
    // its descriptors. Attach them to the EXACT already-funded cores, so close
    // is tracked and FD/root credits survive actual last-descriptor retirement.
    for index in 0..control.shape.count() {
        {
            let opens = &control.opens;
            if let Some(open) = opens[index].as_ref().filter(|open| !open.consumed.get()) {
                let execution = execution.as_mut().expect("Open execution custody");
                if open.pending.borrow().is_some() && execution.lane.is_none() {
                    execution.lane =
                        Some(lane(execution.job.adapter.lanes.clone(), execution.job.slot).await);
                    execution.sync = Some(SyncLane::acquire(control.io.clone()));
                }
                dispatch_helper(
                    control.io.ctx.file_helpers(),
                    &open.pending,
                    &mut execution.resources.waiter,
                )
                .await;
            }
        }
        let terminal = poll_fn(|cx| {
            match control.opens[index]
                .as_ref()
                .filter(|open| !open.consumed.get())
            {
                Some(open) => open.cell.poll_terminal(cx).map(Some),
                None => Poll::Ready(None),
            }
        })
        .await;
        if let Some(open) = &control.opens[index] {
            open.consumed.set(true);
        }
        if let Some(HelperTerminal::Returned(HelperPayload::RootedOpen(Ok(opened)))) = terminal {
            let mut bindings = control.bindings.borrow_mut();
            let bindings = bindings[index].as_mut().expect("unconsumed open bindings");
            drop(bindings.adopt_opened(opened));
        }
    }
    drop(control.physical.take_results());
    if let Some(mut execution) = execution {
        drop(execution.sync.take());
        drop(execution.lane.take());
        drop(execution);
    }
    for bindings in control.bindings.borrow_mut().iter_mut() {
        drop(bindings.take());
    }
    if control.stop.get() {
        for result in control.results.borrow_mut().iter_mut() {
            drop(result.take());
        }
    }
    Ok(())
}
fn inner_size() -> usize {
    fn size<F: Future>(_: fn(LeasedArc<Owner>) -> F) -> usize {
        size_of::<F>()
    }
    size(run_worker)
}
fn retire_size() -> usize {
    fn size<F: Future>(_: fn(LeasedArc<Owner>) -> F) -> usize {
        size_of::<F>()
    }
    size(retire)
}
impl PublicationSessionPermit {
    #[cfg(test)]
    fn fixture_pause(mut self, index: usize, gate: FixturePublicationGate, open: bool) -> Self {
        if open {
            self.owner.get().work.borrow_mut()[index]
                .as_mut()
                .expect("unstarted fixture stage")
                .open_pause = Some(gate);
        } else {
            self.fixture_pause_after(index, FixturePublicationBoundary::Rename, gate)
                .expect("fixture stage");
        }
        self
    }
    #[cfg(test)]
    pub(crate) fn fixture_pause_after(
        &mut self,
        index: usize,
        boundary: FixturePublicationBoundary,
        gate: FixturePublicationGate,
    ) -> Result<(), IoError> {
        let mut work = self.owner.get().work.borrow_mut();
        let work = work
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(IoError::Invalid)?;
        work.pause = Some((boundary, gate));
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn fixture_fail(
        self,
        index: usize,
        fault: FixturePublicationFault,
    ) -> Result<Self, IoError> {
        {
            let mut work = self.owner.get().work.borrow_mut();
            work.get_mut(index)
                .and_then(Option::as_mut)
                .ok_or(IoError::Invalid)?
                .fault = Some(fault);
        }
        Ok(self)
    }
    pub fn file_identity(&self, index: usize) -> Result<FileIdentity, IoError> {
        self.owner
            .get()
            .bindings
            .borrow()
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(IoError::Invalid)?
            .file
            .identity()
    }
    pub fn observe_candidate_close(&self, index: usize) -> Result<CloseObservation, IoError> {
        let owner = self.owner.get();
        owner
            .io
            .ctx
            .validate(&owner.io.ctx.token())
            .map_err(|_| IoError::Closed)?;
        let bindings = owner.bindings.borrow();
        let core = bindings
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(IoError::Invalid)?
            .file
            .core
            .get();
        let control = core.close_control().try_clone()?;
        if control
            .get()
            .claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(IoError::Admission(ReserveError::Exhausted));
        }
        Ok(CloseObservation {
            control,
            ctx: owner.io.ctx.clone(),
        })
    }
    pub fn start(mut self) -> PublicationSession {
        let owner = self.owner.get();
        let permit = owner
            .execution
            .borrow_mut()
            .as_mut()
            .expect("custody")
            .job
            .permit
            .take()
            .expect("preaccepted worker");
        let worker = self.worker.take().expect("preaccepted worker frame");
        let custody = self
            .custodian
            .take()
            .expect("preaccepted custody reference");
        let custody_task = self.custody_task.take().expect("preaccepted custody task");
        if custody_task.launch(retire(custody)).is_err() {
            std::process::abort();
        }
        if permit.launch(worker).is_err() {
            std::process::abort();
        }
        PublicationSession {
            owner: self.owner,
            taken: 0,
        }
    }
}
impl PublicationSession {
    #[cfg(test)]
    fn fixture_panic_worker(&self) {
        self.owner.get().panic_worker.set(true);
        let wake = self.owner.get().worker.borrow_mut().take();
        wake_owned(wake);
    }
    pub fn request_next(&mut self, index: usize) -> Result<(), IoError> {
        let owner = self.owner.get();
        owner
            .io
            .ctx
            .validate_assignment(&owner.io.ctx.token())
            .map_err(|_| IoError::StaleOwner)?;
        if index >= owner.shape.count()
            || index != self.taken
            || owner.next.get() != index
            || owner.requested.get().is_some()
        {
            return Err(IoError::Invalid);
        }
        if owner.finished.get() || owner.stop.get() {
            return Err(IoError::TaskFailed);
        }
        owner.requested.set(Some(index));
        let wake = owner.worker.borrow_mut().take();
        wake_owned(wake);
        Ok(())
    }
    pub fn poll_stage(
        &mut self,
        index: usize,
        cx: &mut Context<'_>,
    ) -> Poll<Result<PublicationCompletion, IoError>> {
        let owner = self.owner.get();
        if index >= owner.shape.count() || index != self.taken {
            return Poll::Ready(Err(IoError::Invalid));
        }
        if let Some(result) = owner.results.borrow_mut()[index].take() {
            self.taken += 1;
            return Poll::Ready(Ok(result));
        }
        if owner.finished.get() {
            return Poll::Ready(Err(IoError::TaskFailed));
        }
        if owner.requested.get() != Some(index) {
            return Poll::Ready(Err(IoError::Invalid));
        }
        *owner.requester.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }
}
impl Drop for PublicationSession {
    fn drop(&mut self) {
        self.owner.get().stop.set(true);
        self.owner.get().requester.borrow_mut().take();
        let wake = self.owner.get().worker.borrow_mut().take();
        wake_owned(wake);
    }
}

impl IoAdapter {
    /// Preaccept the closed, serial metadata IO session. Directory resolution and
    /// semantic authority/disk reservations remain the canonical owner's duty.
    #[allow(clippy::result_large_err)]
    pub fn prepare_publication_session(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        files: [SessionFile<'_>; 3],
        predecessor: StatePredecessor,
    ) -> Result<PublicationSessionPermit, ([OwnedBuffer; 3], StatePredecessor, IoError)> {
        match self.prepare_program(directory, Program::Complete(files), predecessor) {
            Ok(permit) => Ok(permit),
            Err((Program::Complete(files), predecessor, error)) => {
                Err((files.map(|f| f.buffer), predecessor, error))
            }
            Err(_) => unreachable!("closed complete program"),
        }
    }
    // Private remaining-program prerequisite; storage resume issuer is pending.
    #[allow(dead_code, clippy::result_large_err)]
    pub(crate) fn prepare_remaining_publication_session<'a>(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        files: RemainingSession<'a>,
        predecessor: StatePredecessor,
    ) -> Result<PublicationSessionPermit, (RemainingSession<'a>, StatePredecessor, IoError)> {
        match self.prepare_program(directory, Program::Remaining(files), predecessor) {
            Ok(permit) => Ok(permit),
            Err((Program::Remaining(files), predecessor, error)) => {
                Err((files, predecessor, error))
            }
            Err(_) => unreachable!("closed remaining program"),
        }
    }
    #[allow(clippy::result_large_err)]
    fn prepare_program<'a>(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        program: Program<'a>,
        predecessor: StatePredecessor,
    ) -> Result<PublicationSessionPermit, (Program<'a>, StatePredecessor, IoError)> {
        let (shape, mut requests) = match program {
            Program::Complete(files) => (Shape::Complete, files.map(Some)),
            Program::Remaining(RemainingSession::MissingHeader([a, b])) => {
                (Shape::MissingHeader, [Some(a), Some(b), None])
            }
            Program::Remaining(RemainingSession::ExistingHeader(file)) => {
                (Shape::ExistingHeader, [Some(file), None, None])
            }
        };
        let count = shape.count();
        let names = requests.each_ref().map(|file| {
            file.as_ref().map(|f| FileNames {
                temporary: f.temporary,
                final_name: f.final_name,
                policy: f.policy,
            })
        });
        let mut predecessor = Some(predecessor);
        let mut plans: [Option<PublicationPlan>; 3] = std::array::from_fn(|_| None);
        let prepare = (|| -> Result<PublicationSessionPermit, IoError> {
            let previous = predecessor.as_ref().expect("original predecessor");
            if previous.check_name.is_none()
                || previous.file.fd().is_err()
                || !std::ptr::eq(
                    directory.file.core.get(),
                    previous.directory.file.core.get(),
                )
                || previous.file.validate(self).is_err()
            {
                return Err(IoError::Invalid);
            }
            let mut bytes = size_of::<Owner>();
            for (index, file) in requests.iter().enumerate().take(count) {
                let file = file.as_ref().expect("request");
                let policy = shape.policy(index);
                if file.policy != policy {
                    return Err(IoError::Invalid);
                }
                bytes = bytes
                    .checked_add(publication_shape_size(
                        self,
                        &PublicationShape {
                            directory,
                            ancestors: &[],
                            temporary: file.temporary,
                            final_name: file.final_name,
                            policy,
                            bytes: file.buffer.capacity(),
                        },
                    )?)
                    .ok_or(IoError::Invalid)?;
                for earlier in requests.iter().take(index).flatten() {
                    if earlier.temporary == file.temporary {
                        return Err(IoError::Invalid);
                    }
                }
            }
            let worker_bytes = size_of::<Worker>()
                .checked_add(inner_size())
                .ok_or(IoError::Invalid)?;
            let job = self.reserve_exact(bytes as u64, true, worker_bytes)?;
            let resources = self.publication_resources()?;
            let custody_task = self.ctx.reserve_task(retire_size())?;
            let (physical, guards) = PhysicalRoot::prepare(&self.ctx)?;
            let mut guards = guards.map(Some);
            // Absent stages have no helper body. Retire their guards before
            // acquiring candidate file controls; the initial three-guard peak
            // remains fully funded by PhysicalRoot::prepare.
            for guard in guards.iter_mut().skip(count) {
                drop(guard.take());
            }
            for index in 0..count {
                let file = requests[index].take().expect("request");
                let request = PublicationRequest {
                    directory,
                    ancestors: &[],
                    temporary: file.temporary,
                    final_name: file.final_name,
                    policy: file.policy,
                    buffer: file.buffer,
                };
                match self.publication_file_outputs(
                    request,
                    Some((index, guards[index].take().expect("finish guard"))),
                ) {
                    Ok(plan) => plans[index] = Some(plan),
                    Err((buffer, error)) => {
                        requests[index] = Some(SessionFile { buffer, ..file });
                        return Err(error);
                    }
                }
            }
            // Guards for absent physical stages retire monotonically before start.
            drop(guards);
            if matches!(shape, Shape::Complete) {
                let prospective = {
                    let intent = &plans[0].as_ref().expect("intent").bindings;
                    StatePredecessor::preclaim(&intent.directory, &intent.file)?
                };
                plans[2].as_mut().expect("final state").bindings.predecessor = Some(prospective);
            }
            plans[shape.predecessor()]
                .as_mut()
                .expect("original state stage")
                .bindings
                .predecessor = predecessor.take();
            let mut bindings = std::array::from_fn(|_| None);
            let mut work = std::array::from_fn(|_| None);
            let mut opens = std::array::from_fn(|_| None);
            for (index, plan) in plans.iter_mut().enumerate().take(count) {
                let PublicationPlan {
                    bindings: physical_bindings,
                    work: mut immutable_work,
                } = plan.take().expect("prepared stage");
                let initial =
                    std::mem::replace(&mut immutable_work.initial, OpenWait::Session(index));
                let OpenWait::Standalone(cell) = initial else {
                    unreachable!("new Open cell")
                };
                opens[index] = Some(OpenCustody {
                    cell,
                    pending: RefCell::new(None),
                    consumed: Cell::new(false),
                });
                bindings[index] = Some(physical_bindings);
                work[index] = Some(immutable_work);
            }
            let value = Owner {
                io: self.clone(),
                physical,
                opens,
                shape,
                bindings: RefCell::new(bindings),
                work: RefCell::new(work),
                execution: RefCell::new(Some(Execution {
                    job,
                    resources,
                    lane: None,
                    sync: None,
                })),
                results: RefCell::new(std::array::from_fn(|_| None)),
                requested: Cell::new(None),
                next: Cell::new(0),
                stop: Cell::new(false),
                finished: Cell::new(false),
                #[cfg(test)]
                panic_worker: Cell::new(false),
                #[cfg(test)]
                native_submission: RefCell::new(None),
                worker: RefCell::new(None),
                requester: RefCell::new(None),
            };
            let owner = match LeasedArc::try_new(self.ctx.memory().pool(Pool::Native), value) {
                Ok(owner) => owner,
                Err((value, error)) => {
                    recover_preflight(&value, &mut plans, &mut predecessor);
                    return Err(error.into());
                }
            };
            let aliases = (|| {
                Ok::<_, IoError>((owner.try_clone()?, owner.try_clone()?, owner.try_clone()?))
            })();
            let (inner_owner, outer_owner, custodian) = match aliases {
                Ok(aliases) => aliases,
                Err(error) => {
                    recover_preflight(owner.get(), &mut plans, &mut predecessor);
                    return Err(error);
                }
            };
            // Both simultaneous boxes were charged by exact inferred layouts.
            // Construction occurs before any physical stage can be requested.
            let worker = Worker {
                owner: outer_owner,
                inner: Some(Box::pin(run_worker(inner_owner))),
            };
            Ok(PublicationSessionPermit {
                owner,
                worker: Some(worker),
                custodian: Some(custodian),
                custody_task: Some(custody_task),
            })
        })();
        match prepare {
            Ok(permit) => Ok(permit),
            Err(error) => {
                for (index, plan) in plans.into_iter().enumerate().take(count) {
                    if let Some(mut plan) = plan {
                        if index == shape.predecessor() && predecessor.is_none() {
                            predecessor = plan.bindings.predecessor.take();
                        }
                        let name = names[index].expect("original file names");
                        requests[index] = Some(SessionFile {
                            temporary: name.temporary,
                            final_name: name.final_name,
                            policy: name.policy,
                            buffer: plan.work.buffer,
                        });
                    }
                }
                Err((
                    shape.recover(requests),
                    predecessor.expect("exact original predecessor"),
                    error,
                ))
            }
        }
    }
}
fn recover_preflight(
    owner: &Owner,
    plans: &mut [Option<PublicationPlan>; 3],
    predecessor: &mut Option<StatePredecessor>,
) {
    let mut bindings = owner.bindings.borrow_mut();
    let mut work = owner.work.borrow_mut();
    for index in 0..owner.shape.count() {
        let mut binding = bindings[index].take().expect("unstarted bindings");
        if index == owner.shape.predecessor() {
            *predecessor = binding.predecessor.take();
        }
        plans[index] = Some(PublicationPlan {
            bindings: binding,
            work: work[index].take().expect("unstarted work"),
        });
    }
}
