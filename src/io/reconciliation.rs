//! Fixed serial reconciliation, wholly accepted before namespace mutation.
use super::helper_custody::*;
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
pub struct ReconciliationPermit {
    pub(super) control: LeasedArc<CustodyControl>,
    pub(super) task_control: Option<LeasedArc<CustodyControl>>,
    pub(super) worker: Option<ReconciliationWorker>,
    pub(super) completion: LeasedArc<Completion<ReconciliationCompletion>>,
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
            names as u64 + size_of::<HelperJob>() as u64,
            true,
            task_bytes(),
        )?)?;
        let frame = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(worker_bytes() as u64, 2))?;
        let (physical, token) = HelperCell::prepare(&self.ctx)?;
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
            .try_reserve(Capacity::new(size_of::<HelperJob>() as u64, 1))?;
        let waiter = self.ctx.file_helpers().capacity_waiter()?;
        let helper = HelperJob {
            token,
            input: HelperInput::Reconciliation(ReconciliationBody {
                root,
                root_fd,
                directory_fd,
                ancestors: path_names,
                depth: ancestors.len(),
                existing: existing_actions,
                orphans: orphan_actions,
                _box: credit,
                _paths: paths,
                #[cfg(test)]
                panic_body: None,
                #[cfg(test)]
                fixture: FIXTURE.with(|f| f.borrow().clone()),
            }),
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
                    pins: HelperPins::Reconciliation(ReconciliationPins {
                        _root_directory: root_directory,
                        _directory: directory,
                        _files: files,
                        _descriptor_refs: descriptor_refs,
                        _directory_slots: directory_slots,
                        _verification: verification,
                    }),
                })),
                helper: RefCell::new(Some(helper)),
                observed: RefCell::new(None),
                waiter: RefCell::new(waiter),
                _frame: frame,
                #[cfg(test)]
                panic_worker: Cell::new(false),
                #[cfg(test)]
                task_waker: RefCell::new(None),
                #[cfg(test)]
                dispatch_pool: RefCell::new(None),
            },
        )
        .map_err(|(_, e)| e)?;
        let outer_control = control.try_clone()?;
        let task_control = control.try_clone()?;
        let worker = ReconciliationWorker {
            control: outer_control,
            terminal: TerminalGuard { output },
        };
        Ok(ReconciliationPermit {
            control,
            worker: Some(worker),
            task_control: Some(task_control),
            completion,
        })
    }
}
pub(super) fn reconciliation_body(job: ReconciliationBody) -> ReconciliationCompletion {
    reconciliation_program(job, None)
}
pub(super) struct TruncationBody {
    body: Vec<ReconciliationBody>,
    observed: u64,
    retain: u64,
    _credit: Lease,
}
pub(super) fn truncation_body(mut job: TruncationBody) -> ReconciliationCompletion {
    let body = job.body.pop().expect("one precharged reconciliation cell");
    reconciliation_program(body, Some((job.observed, job.retain)))
}
fn reconciliation_program(
    job: ReconciliationBody,
    truncate: Option<(u64, u64)>,
) -> ReconciliationCompletion {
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
        panic_body,
        #[cfg(test)]
        fixture,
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
        if let Some(gate) = fixture.as_ref().and_then(|f| f.entry.as_ref()) {
            gate.helper_wait()?;
        }
        #[cfg(test)]
        assert!(
            panic_body != Some(false),
            "qualification body panic before mutation"
        );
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
            #[cfg(test)]
            fixture_barrier(&fixture, "", FixtureBarrier::AncestorChild(i))?;
            helper_sync(child.as_raw_fd())?;
            #[cfg(test)]
            fixture_barrier(&fixture, "", FixtureBarrier::AncestorParent(i))?;
            helper_sync(parent)?;
            parent = child.as_raw_fd();
            *slot = Some(child);
        }
        if depth == 0 {
            #[cfg(test)]
            fixture_barrier(&fixture, "", FixtureBarrier::Root)?;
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
            if let Some((observed, retain)) = truncate {
                let mut stat: libc::stat = unsafe { std::mem::zeroed() };
                // SAFETY: accepted canonical descriptor pins and exact stat ABI.
                if unsafe { libc::fstat(file.fd, &mut stat) } != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if stat.st_size < 0 || stat.st_size as u64 != observed || stat.st_nlink != 1 {
                    return Err(std::io::Error::from_raw_os_error(libc::ESTALE));
                }
                #[cfg(test)]
                fixture_barrier(
                    &fixture,
                    file.name.to_str().unwrap(),
                    FixtureBarrier::Truncate,
                )?;
                namespace_may_have_changed = true;
                // SAFETY: verified exclusive named inode, checked signed offset;
                // all helper custody was accepted before mutation.
                if unsafe { libc::ftruncate(file.fd, retain as libc::off_t) } != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                #[cfg(test)]
                fixture_barrier(
                    &fixture,
                    file.name.to_str().unwrap(),
                    FixtureBarrier::Truncated,
                )?;
            }
            #[cfg(test)]
            fixture_barrier(&fixture, file.name.to_str().unwrap(), FixtureBarrier::File)?;
            helper_sync(file.fd)?;
            #[cfg(test)]
            fixture_barrier(&fixture, file.name.to_str().unwrap(), FixtureBarrier::Name)?;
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
            #[cfg(test)]
            assert!(
                panic_body != Some(true),
                "qualification body panic after mutation"
            );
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
pub(super) struct ReconciliationBody {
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
    panic_body: Option<bool>,
    #[cfg(test)]
    fixture: Option<std::sync::Arc<FixtureReconciliationPlan>>,
}
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FixtureBarrier {
    AncestorChild(usize),
    AncestorParent(usize),
    Root,
    File,
    Truncate,
    Truncated,
    Name,
}
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct FixtureReconciliation {
    pub(crate) target: Option<(String, FixtureBarrier)>,
    pub(crate) gate: Option<publication::FixturePublicationGate>,
    pub(crate) fail: bool,
    pub(crate) panic: bool,
    /// Records arrival immediately before the real syscall (never success).
    pub(crate) trace: std::sync::Arc<std::sync::Mutex<Vec<(String, FixtureBarrier)>>>,
}
/// Qualification setup owns all instrumentation backing. The helper retains
/// one alias in the former entry-gate slot, preserving the physical job layout.
#[cfg(test)]
pub(crate) struct FixtureReconciliationPlan {
    entry: Option<publication::FixturePublicationGate>,
    barriers: Option<FixtureReconciliation>,
}
#[cfg(test)]
impl FixtureReconciliation {
    pub(crate) fn into_shared(self) -> std::sync::Arc<FixtureReconciliationPlan> {
        std::sync::Arc::new(FixtureReconciliationPlan {
            entry: None,
            barriers: Some(self),
        })
    }
}
#[cfg(test)]
thread_local! {
    pub(crate) static FIXTURE: RefCell<Option<std::sync::Arc<FixtureReconciliationPlan>>> = const { RefCell::new(None) };
}
#[cfg(test)]
fn fixture_barrier(
    fixture: &Option<std::sync::Arc<FixtureReconciliationPlan>>,
    name: &str,
    barrier: FixtureBarrier,
) -> std::io::Result<()> {
    if let Some(f) = fixture.as_ref().and_then(|f| f.barriers.as_ref()) {
        f.trace.lock().unwrap().push((name.to_owned(), barrier));
        if f.target
            .as_ref()
            .is_some_and(|(n, b)| n == name && *b == barrier)
        {
            if let Some(gate) = &f.gate {
                gate.helper_wait()?;
            }
            assert!(!f.panic, "qualification barrier body panic");
            if f.fail {
                return Err(std::io::Error::from_raw_os_error(libc::EIO));
            }
        }
    }
    Ok(())
}
pub(super) fn failed_reconciliation() -> ReconciliationCompletion {
    ReconciliationCompletion {
        existing: std::array::from_fn(|_| None),
        orphans: std::array::from_fn(|_| None),
        failure: Some(ReconciliationFailure {
            action: ReconciliationAction::Ancestors,
            // Allocation-free known helper-unavailable diagnostic. No mutation
            // was dispatched, and no error-message backing is needed here.
            error: std::io::Error::from_raw_os_error(libc::EPIPE),
            namespace_may_have_changed: false,
        }),
    }
}

impl ReconciliationPermit {
    /// Private exact-tail extension of the same fully funded helper program.
    pub(crate) fn truncate_existing(self, observed: u64, retain: u64) -> Result<Self, IoError> {
        if retain < crate::codec::envelope::SEGMENT_LEN as u64
            || retain >= observed
            || observed > i64::MAX as u64
        {
            return Err(IoError::Invalid);
        }
        let control = self.control.get();
        let mut job = control.helper.borrow_mut();
        let Some(HelperJob {
            input: HelperInput::Reconciliation(body),
            ..
        }) = job.as_ref()
        else {
            return Err(IoError::Invalid);
        };
        if body.existing[0].is_none()
            || body.existing[1..].iter().any(Option::is_some)
            || body.orphans.iter().any(Option::is_some)
        {
            return Err(IoError::Invalid);
        }
        // Preserve the shared largest variant layout: only truncation pays an
        // extra immutable one-cell program, before any helper can be accepted.
        let credit = control
            .io
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<ReconciliationBody>() as u64, 1))?;
        let mut cells = Vec::new();
        cells
            .try_reserve_exact(1)
            .map_err(|_| IoError::Admission(ReserveError::Impossible))?;
        if cells.capacity() != 1 {
            return Err(IoError::Invalid);
        }
        let HelperJob { input, token } = job.take().expect("checked helper program");
        let HelperInput::Reconciliation(body) = input else {
            unreachable!("checked variant")
        };
        cells.push(body);
        *job = Some(HelperJob {
            input: HelperInput::Truncation(TruncationBody {
                body: cells,
                observed,
                retain,
                _credit: credit,
            }),
            token,
        });
        drop(job);
        Ok(self)
    }
    /// A launch refusal returns every prepared input and pin without FIFO insertion.
    #[allow(clippy::result_large_err)]
    pub fn execute(self) -> Result<Receipt<ReconciliationCompletion>, (Self, IoError)> {
        accept_reconciliation(self)
    }
}
