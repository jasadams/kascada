//! Fixed serial reconciliation, wholly accepted before namespace mutation.
use super::publication::session::{HelperGuard, PhysicalRoot};
use super::publication::{
    DirectoryHandle, MAX_PUBLICATION_DEPTH, NamespacePublicationWitness, NamespaceRetirement,
    helper_sync, rooted_open, valid_component, verify_named_regular, verify_root,
};
use super::*;
#[cfg(test)]
mod tests;
pub struct ExistingFile<'a> {
    pub file: &'a FileHandle,
    pub name: &'a str,
}
pub struct OrphanFile<'a> {
    pub file: &'a FileHandle,
    pub name: &'a str,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconciliationAction {
    Ancestors,
    Existing(usize),
    Orphan(usize),
}
pub struct ReconciliationFailure {
    pub action: ReconciliationAction,
    pub error: std::io::Error,
    pub namespace_may_have_changed: bool,
}
pub struct ReconciliationCompletion {
    pub existing: [Option<NamespacePublicationWitness>; 3],
    pub orphans: [Option<NamespaceRetirement>; 3],
    pub failure: Option<ReconciliationFailure>,
}
struct Action {
    fd: i32,
    name: CString,
    identity: FileIdentity,
    name_credit: Lease,
}
struct ReconciliationJob {
    root: RootLease,
    root_fd: i32,
    directory_fd: i32,
    ancestors: [Option<CString>; MAX_PUBLICATION_DEPTH],
    depth: usize,
    existing: [Option<Action>; 3],
    orphans: [Option<Action>; 3],
    output: LeasedArc<Completion<ReconciliationCompletion>>,
    _box: Lease,
    _paths: Lease,
    physical: HelperGuard,
    #[cfg(test)]
    gate: Option<publication::FixturePublicationGate>,
}
pub struct ReconciliationPermit {
    control: LeasedArc<CustodyControl>,
    worker: Option<ReconciliationWorker>,
    custodian: Option<LeasedArc<CustodyControl>>,
    retirement_task: Option<TaskPermit>,
    completion: LeasedArc<Completion<ReconciliationCompletion>>,
}
struct Custody {
    job: Job,
    lane: Option<Lane>,
    sync: Option<SyncLane>,
    _root_directory: DirectoryHandle,
    _directory: DirectoryHandle,
    _files: [Option<FileHandle>; 6],
    _descriptor_refs: [Option<SharedFd<std::fs::File>>; 6],
    _directory_slots: [Option<FileHandle>; MAX_PUBLICATION_DEPTH],
    _verification: Lease,
}
struct CustodyControl {
    io: Rc<IoAdapter>,
    physical: PhysicalRoot,
    custody: RefCell<Option<Custody>>,
    helper: RefCell<Option<ReconciliationJob>>,
    receipt: Receipt<ReconciliationCompletion>,
    waiter: RefCell<CapacityWaiter>,
    _frame: Lease,
    #[cfg(test)]
    panic_worker: Cell<bool>,
    #[cfg(test)]
    worker_waker: RefCell<Option<Waker>>,
}
type Inner = Pin<Box<dyn Future<Output = ReconciliationCompletion>>>;
struct ReconciliationWorker {
    control: LeasedArc<CustodyControl>,
    inner: Option<Inner>,
    terminal: TerminalGuard<ReconciliationCompletion>,
}
impl Future for ReconciliationWorker {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        #[cfg(test)]
        {
            *self.control.get().worker_waker.borrow_mut() = Some(cx.waker().clone());
            assert!(
                !self.control.get().panic_worker.get(),
                "qualification reconciliation worker panic"
            );
        }
        match self
            .inner
            .as_mut()
            .expect("accepted worker")
            .as_mut()
            .poll(cx)
        {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                finish_interested(&self.terminal.output, result);
                Poll::Ready(Ok(()))
            }
        }
    }
}
impl Drop for ReconciliationWorker {
    fn drop(&mut self) {
        self.control.get().physical.terminal();
        drop(self.inner.take());
    }
}
fn worker_bytes() -> usize {
    fn size<F: Future>(_: fn(LeasedArc<CustodyControl>) -> F) -> usize {
        size_of::<F>()
    }
    size(run_reconciliation) + size_of::<ReconciliationWorker>()
}
fn retirement_bytes() -> usize {
    fn size<F: Future>(_: fn(LeasedArc<CustodyControl>) -> F) -> usize {
        size_of::<F>()
    }
    size(retire_reconciliation)
}

impl IoAdapter {
    /// One serial ≤3 resync +≤3 exact-orphan unlink program. The owner separately
    /// preclaims physical ledgers/close observers and canonical descriptor exclusion.
    pub fn prepare_reconciliation(
        self: &Rc<Self>,
        root_directory: &DirectoryHandle,
        ancestors: &[&str],
        directory: &DirectoryHandle,
        existing: [Option<ExistingFile<'_>>; 3],
        orphans: [Option<OrphanFile<'_>>; 3],
    ) -> Result<ReconciliationPermit, IoError> {
        root_directory.validate(self)?;
        directory.validate(self)?;
        if !root_directory.same_root(directory)
            || ancestors.len() > MAX_PUBLICATION_DEPTH
            || ancestors.iter().any(|name| !valid_component(name))
        {
            return Err(IoError::Invalid);
        }
        let inputs: [Option<(&FileHandle, &str)>; 6] = std::array::from_fn(|i| {
            if i < 3 {
                existing[i].as_ref().map(|f| (f.file, f.name))
            } else {
                orphans[i - 3].as_ref().map(|f| (f.file, f.name))
            }
        });
        let mut names = ancestors
            .iter()
            .try_fold(0usize, |n, name| n.checked_add(name.len() + 1))
            .ok_or(IoError::Invalid)?;
        for (i, input) in inputs.iter().enumerate() {
            let Some((file, name)) = input else {
                continue;
            };
            file.validate(self)?;
            if !valid_component(name)
                || !file
                    .core
                    .get()
                    .root
                    .as_ref()
                    .is_some_and(|r| r.same_root(directory.root()))
            {
                return Err(IoError::Invalid);
            }
            for other in inputs.iter().take(i).flatten() {
                if other.1 == *name || std::ptr::eq(other.0.core.get(), file.core.get()) {
                    return Err(IoError::Invalid);
                }
            }
            names = names.checked_add(name.len() + 1).ok_or(IoError::Invalid)?;
        }
        let prepared = self.prepare(self.reserve_exact(
            names as u64 + size_of::<ReconciliationJob>() as u64,
            true,
            size_of::<ReconciliationWorker>(),
        )?)?;
        let frame = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(worker_bytes() as u64, 1))?;
        let retirement_task = self.ctx.reserve_task(retirement_bytes())?;
        let (physical, guards) = PhysicalRoot::prepare(&self.ctx)?;
        let [guard, b, c, d, e, f] = guards;
        drop((b, c, d, e, f));
        let root_directory = root_directory.try_clone()?;
        let directory = directory.try_clone()?;
        let root = root_directory.root().try_clone()?;
        let root_fd = root_directory.file.fd()?.as_raw_fd();
        let directory_fd = directory.file.fd()?.as_raw_fd();
        let mut files = std::array::from_fn(|_| None);
        let mut descriptor_refs = std::array::from_fn(|_| None);
        let mut existing_actions = std::array::from_fn(|_| None);
        let mut orphan_actions = std::array::from_fn(|_| None);
        for (i, input) in inputs.into_iter().enumerate() {
            let Some((file, name)) = input else {
                continue;
            };
            let file = file.try_clone()?;
            let identity = file.identity()?;
            let fd = file.fd()?;
            let name_credit = self
                .ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(name.len() as u64 + 1, 1))?;
            let action = Action {
                fd: fd.as_raw_fd(),
                name: CString::new(name).map_err(|_| IoError::Invalid)?,
                identity,
                name_credit,
            };
            files[i] = Some(file);
            descriptor_refs[i] = Some(fd);
            if i < 3 {
                existing_actions[i] = Some(action);
            } else {
                orphan_actions[i - 3] = Some(action);
            }
        }
        let mut directory_slots = std::array::from_fn(|_| None);
        let mut path_names = std::array::from_fn(|_| None);
        let path_bytes = ancestors.iter().map(|name| name.len() + 1).sum::<usize>();
        let paths = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(path_bytes as u64, 1))?;
        for (i, name) in ancestors.iter().enumerate() {
            directory_slots[i] =
                Some(self.unopened_handle(Some(root_directory.root().try_clone()?))?);
            path_names[i] = Some(CString::new(*name).map_err(|_| IoError::Invalid)?);
        }
        let verification = self
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        let credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<ReconciliationJob>() as u64, 1))?;
        let (receipt, output) = self.helper_output()?;
        let waiter = self.ctx.file_helpers().capacity_waiter()?;
        let helper = ReconciliationJob {
            root,
            root_fd,
            directory_fd,
            ancestors: path_names,
            depth: ancestors.len(),
            existing: existing_actions,
            orphans: orphan_actions,
            output,
            _box: credit,
            _paths: paths,
            physical: guard,
            #[cfg(test)]
            gate: None,
        };
        let Prepared {
            job,
            completion,
            output,
        } = prepared;
        let control = LeasedArc::try_new(
            self.ctx.memory().pool(Pool::Native),
            CustodyControl {
                io: self.clone(),
                physical,
                custody: RefCell::new(Some(Custody {
                    job,
                    lane: None,
                    sync: None,
                    _root_directory: root_directory,
                    _directory: directory,
                    _files: files,
                    _descriptor_refs: descriptor_refs,
                    _directory_slots: directory_slots,
                    _verification: verification,
                })),
                helper: RefCell::new(Some(helper)),
                receipt,
                waiter: RefCell::new(waiter),
                _frame: frame,
                #[cfg(test)]
                panic_worker: Cell::new(false),
                #[cfg(test)]
                worker_waker: RefCell::new(None),
            },
        )
        .map_err(|(_, e)| e)?;
        let inner_control = control.try_clone()?;
        let outer_control = control.try_clone()?;
        let custodian = control.try_clone()?;
        let worker = ReconciliationWorker {
            control: outer_control,
            inner: Some(Box::pin(run_reconciliation(inner_control))),
            terminal: TerminalGuard { output },
        };
        Ok(ReconciliationPermit {
            control,
            worker: Some(worker),
            custodian: Some(custodian),
            retirement_task: Some(retirement_task),
            completion,
        })
    }
}
fn reconciliation_body(job: ReconciliationBody) -> ReconciliationCompletion {
    let ReconciliationBody {
        root,
        root_fd,
        directory_fd,
        ancestors,
        depth,
        mut existing,
        mut orphans,
        _box,
        _paths,
        #[cfg(test)]
        gate,
    } = job;
    let mut result = ReconciliationCompletion {
        existing: std::array::from_fn(|_| None),
        orphans: std::array::from_fn(|_| None),
        failure: None,
    };
    let mut action = ReconciliationAction::Ancestors;
    let mut namespace_may_have_changed = false;
    let work = (|| {
        #[cfg(test)]
        if let Some(gate) = &gate {
            gate.helper_wait()?;
        }
        verify_root(&root)?;
        let mut directories: [Option<std::fs::File>; MAX_PUBLICATION_DEPTH] =
            std::array::from_fn(|_| None);
        let mut parent = root_fd;
        for (i, slot) in directories.iter_mut().enumerate().take(depth) {
            let child = rooted_open(
                parent,
                ancestors[i].as_ref().expect("prevalidated ancestor"),
                true,
                false,
            )?;
            helper_sync(child.as_raw_fd())?;
            helper_sync(parent)?;
            parent = child.as_raw_fd();
            *slot = Some(child);
        }
        if depth == 0 {
            helper_sync(root_fd)?;
        }
        let mut traversed: libc::stat = unsafe { std::mem::zeroed() };
        let mut supplied: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: owned/pinned directories and initialized exact stat ABI.
        if unsafe { libc::fstat(parent, &mut traversed) } != 0
            || unsafe { libc::fstat(directory_fd, &mut supplied) } != 0
        {
            return Err(std::io::Error::last_os_error());
        }
        if traversed.st_dev != supplied.st_dev || traversed.st_ino != supplied.st_ino {
            return Err(std::io::Error::from_raw_os_error(libc::ESTALE));
        }
        for (i, slot) in existing.iter_mut().enumerate() {
            let Some(file) = slot.take() else {
                continue;
            };
            action = ReconciliationAction::Existing(i);
            verify_root(&root)?;
            verify_named_regular(directory_fd, file.fd, &file.name)?;
            helper_sync(file.fd)?;
            helper_sync(directory_fd)?;
            result.existing[i] = Some(NamespacePublicationWitness::completed(file.identity));
        }
        for (i, slot) in orphans.iter_mut().enumerate() {
            let Some(file) = slot.take() else {
                continue;
            };
            action = ReconciliationAction::Orphan(i);
            verify_root(&root)?;
            verify_named_regular(directory_fd, file.fd, &file.name)?;
            namespace_may_have_changed = true;
            // SAFETY: exact verified name, immutable descriptor pins, canonical owner exclusion.
            if unsafe { libc::unlinkat(directory_fd, file.name.as_ptr(), 0) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            helper_sync(directory_fd)?;
            result.orphans[i] = Some(NamespaceRetirement::completed(
                file.identity,
                file.name,
                file.name_credit,
            ));
        }
        Ok(())
    })();
    if let Err(error) = work {
        result.failure = Some(ReconciliationFailure {
            action,
            error,
            namespace_may_have_changed,
        });
    }
    result
}
struct ReconciliationBody {
    root: RootLease,
    root_fd: i32,
    directory_fd: i32,
    ancestors: [Option<CString>; MAX_PUBLICATION_DEPTH],
    depth: usize,
    existing: [Option<Action>; 3],
    orphans: [Option<Action>; 3],
    _box: Lease,
    _paths: Lease,
    #[cfg(test)]
    gate: Option<publication::FixturePublicationGate>,
}
fn unbox_reconciliation(
    job: Box<ReconciliationJob>,
) -> (
    ReconciliationBody,
    TerminalGuard<ReconciliationCompletion>,
    HelperGuard,
) {
    let ReconciliationJob {
        root,
        root_fd,
        directory_fd,
        ancestors,
        depth,
        existing,
        orphans,
        output,
        _box,
        _paths,
        physical,
        #[cfg(test)]
        gate,
    } = *job;
    (
        ReconciliationBody {
            root,
            root_fd,
            directory_fd,
            ancestors,
            depth,
            existing,
            orphans,
            _box,
            _paths,
            #[cfg(test)]
            gate,
        },
        TerminalGuard { output },
        physical,
    )
}
impl Dispatchable for ReconciliationJob {
    fn run(self: Box<Self>) {
        let (body, terminal, physical) = unbox_reconciliation(self);
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| reconciliation_body(body)));
        match result {
            Ok(result) => helper_complete(&terminal.output, result),
            Err(panic) => {
                drop(terminal);
                drop(physical);
                std::panic::resume_unwind(panic);
            }
        }
        drop(terminal);
        drop(physical);
    }
}
fn failed_reconciliation(error: impl std::fmt::Display, unknown: bool) -> ReconciliationCompletion {
    ReconciliationCompletion {
        existing: std::array::from_fn(|_| None),
        orphans: std::array::from_fn(|_| None),
        failure: Some(ReconciliationFailure {
            action: ReconciliationAction::Ancestors,
            error: std::io::Error::other(error.to_string()),
            namespace_may_have_changed: unknown,
        }),
    }
}
#[allow(clippy::await_holding_refcell_ref)]
async fn run_reconciliation(control: LeasedArc<CustodyControl>) -> ReconciliationCompletion {
    let owner = control.get();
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
    let mut helper = owner.helper.borrow_mut().take().expect("one helper");
    let mut waiter = owner.waiter.borrow_mut();
    let helpers = owner.io.ctx.file_helpers();
    loop {
        waiter.reset();
        match helpers.dispatch(helper) {
            Ok(()) => break,
            Err(compio::driver::DispatchError(returned)) => {
                helper = returned;
                if helpers.is_closed() || waiter.wait().await.is_err() {
                    drop(helper);
                    owner.physical.terminal();
                    poll_fn(|cx| owner.physical.poll_retired(cx)).await;
                    return failed_reconciliation("reconciliation helper unavailable", false);
                }
            }
        }
    }
    let result = match owner
        .receipt
        .wait()
        .expect("preaccepted helper waiter")
        .await
    {
        Ok(result) => result,
        Err(error) => failed_reconciliation(error, true),
    };
    owner.physical.terminal();
    poll_fn(|cx| owner.physical.poll_retired(cx)).await;
    result
}
async fn retire_reconciliation(control: LeasedArc<CustodyControl>) -> Result<(), WorkerError> {
    let owner = control.get();
    poll_fn(|cx| owner.physical.poll_retired(cx)).await;
    // Unconsumed result owns only funded witnesses/name credits, never raw FDs.
    let result = owner
        .receipt
        .completion
        .get()
        .state
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .result
        .take();
    drop(result);
    if let Some(mut custody) = owner.custody.borrow_mut().take() {
        drop(custody.sync.take());
        drop(custody.lane.take());
        drop(custody);
    }
    Ok(())
}
impl ReconciliationPermit {
    pub fn execute(mut self) -> Receipt<ReconciliationCompletion> {
        let owner = self.control.get();
        let permit = owner
            .custody
            .borrow_mut()
            .as_mut()
            .expect("custody")
            .job
            .permit
            .take()
            .expect("worker");
        {
            let custody = owner.custody.borrow();
            let custody = custody.as_ref().expect("custody");
            let mut queue = custody.job.adapter.lanes.queue.borrow_mut();
            queue.push_back(custody.job.slot);
            let lanes = &custody.job.adapter.lanes;
            lanes
                .queued_high_water
                .set(lanes.queued_high_water.get().max(queue.len()));
        }
        if self
            .retirement_task
            .take()
            .expect("custody task")
            .launch(retire_reconciliation(
                self.custodian.take().expect("custody ref"),
            ))
            .is_err()
        {
            std::process::abort();
        }
        if permit.launch(self.worker.take().expect("worker")).is_err() {
            std::process::abort();
        }
        Receipt {
            completion: self.completion,
        }
    }
}
