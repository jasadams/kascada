//! Root-bound, serial namespace publication. This is an I/O capability only:
//! the partition owner supplies durable authority and retains physical disk credits.
//! Every ordinary reservation precedes the first filesystem mutation.
use super::helper_custody::{
    HelperCell, HelperInput, HelperJob, HelperPayload, HelperTerminal, HelperToken, dispatch_helper,
};
use super::*;
use crate::storage::root::RootLease;
pub(in crate::io) mod session;
#[allow(unused_imports)] // Private storage reconciliation integration follows.
pub(crate) use session::RemainingSession;
pub use session::{PublicationSession, PublicationSessionPermit, SessionFile};

/// Fixed namespace depth bounds descriptor, helper-result and future layouts.
pub const MAX_PUBLICATION_DEPTH: usize = 8;
/// Qualification-only opcode refusal at a named boundary. Real preceding
/// syscalls run; the selected syscall reports injected EIO before submission.
/// This does not model a kernel stall, ENOSPC or device power-loss event.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FixturePublicationFault {
    AncestorSync,
    Write,
    FileSync,
    Rename,
    DirectorySync,
}
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FixturePublicationBoundary {
    Write,
    FileSync,
    Rename,
    DirectorySync,
}
/// Qualification-owned bounded pause. Owner waits yield; helper waits use one
/// condition slot and a finite timeout. This does not claim a kernel I/O stall.
#[cfg(test)]
struct FixtureGateState {
    entered: bool,
    released: bool,
    panic_after_release: bool,
    release_waker: Option<std::task::Waker>,
    entered_waker: Option<std::task::Waker>,
}
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct FixturePublicationGate(
    std::sync::Arc<(Mutex<FixtureGateState>, std::sync::Condvar)>,
);
/// Releases a qualification barrier even when its controller unwinds.
#[cfg(test)]
struct FixtureGateRelease(Option<FixturePublicationGate>);
#[cfg(test)]
impl FixtureGateRelease {
    fn disarm(&mut self) {
        self.0 = None;
    }
}
#[cfg(test)]
impl Drop for FixtureGateRelease {
    fn drop(&mut self) {
        if let Some(gate) = &self.0 {
            gate.release();
        }
    }
}
#[cfg(test)]
impl FixturePublicationGate {
    fn release_on_drop(&self) -> FixtureGateRelease {
        FixtureGateRelease(Some(self.clone()))
    }
    pub(crate) fn new() -> Self {
        Self(std::sync::Arc::new((
            Mutex::new(FixtureGateState {
                entered: false,
                released: false,
                panic_after_release: false,
                release_waker: None,
                entered_waker: None,
            }),
            std::sync::Condvar::new(),
        )))
    }
    pub(in crate::io) fn fixture_panic_after_release(&self) {
        self.0.0.lock().unwrap().panic_after_release = true;
    }
    pub(crate) fn entered(&self) -> bool {
        self.0.0.lock().unwrap().entered
    }
    pub(crate) fn release(&self) {
        let wake = {
            let mut state = self.0.0.lock().unwrap();
            state.released = true;
            state.release_waker.take()
        };
        self.0.1.notify_all();
        if let Some(wake) = wake {
            wake.wake();
        }
    }
    pub(crate) async fn wait_entered(&self) {
        poll_fn(|cx| {
            let mut state = self.0.0.lock().unwrap();
            if state.entered {
                state.entered_waker = None;
                Poll::Ready(())
            } else {
                state.entered_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
    pub(in crate::io) fn helper_wait(&self) -> std::io::Result<()> {
        let wake = {
            let mut state = self.0.0.lock().unwrap();
            state.entered = true;
            state.entered_waker.take()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
        let mut state = self.0.0.lock().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !state.released {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(std::io::Error::from_raw_os_error(libc::ETIMEDOUT));
            }
            state = self.0.1.wait_timeout(state, remaining).unwrap().0;
        }
        let panic_after_release = state.panic_after_release;
        drop(state);
        assert!(!panic_after_release, "actual publication helper body panic");
        Ok(())
    }
    /// Fixed two-waker qualification control. No timer or ordinary admission
    /// after a durable burn. The owning fixture must release this gate on failure.
    pub(crate) async fn owner_wait(&self) -> std::io::Result<()> {
        poll_fn(|cx| {
            let (wake, result) = {
                let mut state = self.0.0.lock().unwrap();
                state.entered = true;
                let wake = state.entered_waker.take();
                let result = if state.released {
                    state.release_waker = None;
                    Poll::Ready(Ok(()))
                } else {
                    state.release_waker = Some(cx.waker().clone());
                    Poll::Pending
                };
                (wake, result)
            };
            if let Some(wake) = wake {
                wake.wake();
            }
            result
        })
        .await
    }
}

/// A directory opened beneath the same pinned root as its eventual child files.
/// The underlying handle retains its root pin through actual tracked close.
pub struct DirectoryHandle {
    pub(super) file: FileHandle,
}
impl DirectoryHandle {
    pub(crate) fn is_exclusively_held(&self) -> bool {
        self.file.is_exclusively_held()
    }
    pub fn root_identity(&self) -> RootInode {
        self.root().identity()
    }
    pub fn try_clone(&self) -> Result<Self, IoError> {
        Ok(Self {
            file: self.file.try_clone()?,
        })
    }
    pub fn same_root(&self, other: &Self) -> bool {
        self.root().same_root(other.root())
    }
    pub(super) fn root(&self) -> &RootLease {
        self.file
            .core
            .get()
            .root
            .as_ref()
            .expect("root-bound directory")
    }
    pub(super) fn validate(&self, io: &Rc<IoAdapter>) -> Result<(), IoError> {
        self.file.validate(io)?;
        self.root().validate(&io.ctx)
    }
}

/// Generation files may never replace a final name. The canonical state name has
/// a distinct policy supported only by prepare_state_replacement with an exact
/// predecessor; accepting this enum does not provide catalog authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationPolicy {
    NewGeneration,
    NewPartitionState,
    ReplacePartitionState,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationStage {
    RootVerification,
    IdentityVerification,
    AncestorCreation,
    AncestorSynchronization,
    ExclusiveCreation,
    Write,
    FileSynchronization,
    Rename,
    DirectorySynchronization,
}
pub struct PublicationFailure {
    pub artifact: Option<FileArtifact>,
    /// Exact predecessor pins retained on a guarded replacement failure.
    pub predecessor: Option<StatePredecessor>,
    pub stage: PublicationStage,
    pub error: std::io::Error,
    /// An attempted namespace/write operation can have an unknown persistence
    /// outcome. The caller must reconcile its exact intent, never guess absence.
    pub mutation_attempted: bool,
}
pub struct FileArtifact {
    pub file: FileHandle,
    pub directory: DirectoryHandle,
}
pub struct NamespacePublicationWitness {
    identity: FileIdentity,
}
struct ExistingSynchronizationJob {
    root: RootLease,
    directory_fd: i32,
    file_fd: i32,
    name: CString,
    identity: FileIdentity,
    output: LeasedArc<Completion<Result<NamespacePublicationWitness, IoError>>>,
    _box: Lease,
    _path: Lease,
}
impl Dispatchable for ExistingSynchronizationJob {
    fn run(self: Box<Self>) {
        let Self {
            root,
            directory_fd,
            file_fd,
            name,
            identity,
            output,
            _box,
            _path,
        } = *self;
        let mut stage = PublicationStage::RootVerification;
        let result = (|| {
            verify_root(&root)?;
            stage = PublicationStage::IdentityVerification;
            verify_named_regular(directory_fd, file_fd, &name)?;
            stage = PublicationStage::FileSynchronization;
            helper_sync(file_fd)?;
            stage = PublicationStage::DirectorySynchronization;
            helper_sync(directory_fd)?;
            Ok(NamespacePublicationWitness { identity })
        })()
        .map_err(|error| IoError::ExistingSynchronization { stage, error });
        helper_complete(&output, result);
    }
}
impl NamespacePublicationWitness {
    pub(super) fn completed(identity: FileIdentity) -> Self {
        Self { identity }
    }
    pub fn matches(&self, identity: &FileIdentity) -> bool {
        self.identity.matches(identity)
    }
    pub fn validate_owner(&self, ctx: &ShardContext) -> Result<(), IoError> {
        self.identity.validate_owner(ctx)
    }
}
/// Exact, preaccepted predecessor for the canonical state name. The retirement
/// token is private until an actual replacement and directory barrier complete.
pub struct StatePredecessor {
    file: FileHandle,
    directory: DirectoryHandle,
    retirement: NamespaceRetirement,
    check_name: Option<CString>,
    _credit: Lease,
}
impl StatePredecessor {
    pub fn capture(directory: &DirectoryHandle, file: &FileHandle) -> Result<Self, IoError> {
        let io = &file.core.get().adapter;
        io.ctx
            .validate(&io.ctx.token())
            .map_err(|_| IoError::Closed)?;
        directory.validate(io)?;
        file.validate(io)?;
        if file
            .core
            .get()
            .root
            .as_ref()
            .is_none_or(|root| !root.same_root(directory.root()))
            || file.core.get().fd.borrow().is_none()
        {
            return Err(IoError::Invalid);
        }
        Self::preclaim(directory, file)
    }
    fn preclaim(directory: &DirectoryHandle, file: &FileHandle) -> Result<Self, IoError> {
        let io = &file.core.get().adapter;
        let credit = io
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (size_of::<Self>() + "partition.state".len() + 1) as u64,
                1,
            ))?;
        let file = file.try_clone()?;
        let directory = directory.try_clone()?;
        let identity = file.identity()?;
        let name_credit = io
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(("partition.state".len() + 1) as u64, 1))?;
        Ok(Self {
            file,
            directory,
            retirement: NamespaceRetirement {
                identity,
                _name: CString::new("partition.state").expect("literal component"),
                _name_credit: name_credit,
            },
            check_name: Some(CString::new("partition.state").expect("literal component")),
            _credit: credit,
        })
    }
}
pub struct PublishedFile {
    pub file: FileHandle,
    pub directory: DirectoryHandle,
    publication: NamespacePublicationWitness,
    predecessor: Option<StatePredecessor>,
}
impl PublishedFile {
    /// Releases this result's predecessor FD aliases and returns only the actual
    /// durable namespace displacement. Other canonical aliases still delay close.
    pub fn take_displaced(&mut self) -> Option<NamespaceRetirement> {
        self.predecessor
            .take()
            .map(|predecessor| predecessor.retirement)
    }
    pub fn into_parts(self) -> (FileHandle, DirectoryHandle, NamespacePublicationWitness) {
        (self.file, self.directory, self.publication)
    }
}
pub struct PublicationCompletion {
    pub buffer: OwnedBuffer,
    pub bytes_completed: usize,
    pub result: Result<PublishedFile, PublicationFailure>,
}

/// Linear accepted plan. Dropping it before execute performs no mutation. Once
/// executed, receipt cancellation releases interest while tracked work continues.
pub struct PublicationPermit {
    io: Rc<IoAdapter>,
    prepared: Prepared<PublicationCompletion>,
    plan: PublicationPlan,
    resources: ExecutionResources,
}
pub(super) struct StageFailure {
    stage: PublicationStage,
    error: std::io::Error,
    mutation_attempted: bool,
}
impl StageFailure {
    fn into_public(self, artifact: Option<FileArtifact>) -> PublicationFailure {
        PublicationFailure {
            stage: self.stage,
            error: self.error,
            mutation_attempted: self.mutation_attempted,
            artifact,
            predecessor: None,
        }
    }
}
struct PublicationBindings {
    _paths: Lease,
    predecessor: Option<StatePredecessor>,
    directory: DirectoryHandle,
    directories: [Option<FileHandle>; MAX_PUBLICATION_DEPTH],
    file: FileHandle,
}
struct PublicationPlan {
    bindings: PublicationBindings,
    work: PublicationWork,
}
struct PublicationWork {
    ancestors: [Option<CString>; MAX_PUBLICATION_DEPTH],
    depth: usize,
    temporary: CString,
    rename_temporary: CString,
    final_name: CString,
    policy: PublicationPolicy,
    publication_identity: FileIdentity,
    buffer: OwnedBuffer,
    initial: OpenWait,
    initial_output: HelperToken,
    terminal: FinishWait,
    terminal_output: FinishOutput,
    helper_root: RootLease,
    #[cfg(test)]
    open_pause: Option<FixturePublicationGate>,
    #[cfg(test)]
    fault: Option<FixturePublicationFault>,
    #[cfg(test)]
    pause: Option<(FixturePublicationBoundary, FixturePublicationGate)>,
}
struct ExecutionResources {
    waiter: CapacityWaiter,
    _helper: Lease,
    _verification_descriptor: Lease,
    #[cfg(test)]
    after_file_sync: Option<tests::AfterSyncPause>,
}
pub(super) struct OpenedPublication {
    // One owned helper pin crosses the actual open completion and is consumed
    // by the serial finish helper. No post-creation root alias is admitted.
    root: RootLease,
    directories: [Option<std::fs::File>; MAX_PUBLICATION_DEPTH],
    file: std::fs::File,
}
struct OpenAdmission<'a> {
    io: Rc<IoAdapter>,
    lanes: Rc<Lanes>,
    slot: usize,
    lane: &'a mut Option<Lane>,
    sync: &'a mut Option<SyncLane>,
}
struct OpenCustody {
    cell: HelperCell,
    pending: RefCell<Option<HelperJob>>,
    consumed: Cell<bool>,
}
enum OpenWait {
    Standalone(HelperCell),
    Session(usize),
}
enum FinishWait {
    Standalone(Receipt<Result<(), StageFailure>>),
    Session(usize),
}
enum FinishOutput {
    Standalone(LeasedArc<Completion<Result<(), StageFailure>>>),
    Session(session::HelperGuard),
}
impl FinishOutput {
    fn complete(&self, result: Result<(), StageFailure>) {
        match self {
            Self::Standalone(output) => helper_complete(output, result),
            Self::Session(output) => output.complete(session::HelperResult::Finish(result)),
        }
    }
}
impl OpenWait {
    async fn receive(
        self,
        opens: Option<&[Option<OpenCustody>; 3]>,
    ) -> Result<Result<OpenedPublication, StageFailure>, IoError> {
        let terminal = match self {
            Self::Standalone(cell) => poll_fn(|cx| cell.poll_terminal(cx)).await,
            Self::Session(index) => {
                let opens = opens.expect("session Open custody");
                let result = poll_fn(|cx| {
                    opens[index]
                        .as_ref()
                        .expect("Open cell")
                        .cell
                        .poll_terminal(cx)
                })
                .await;
                opens[index]
                    .as_ref()
                    .expect("Open custody")
                    .consumed
                    .set(true);
                result
            }
        };
        match terminal {
            HelperTerminal::Returned(HelperPayload::RootedOpen(result)) => Ok(result),
            HelperTerminal::FailedUnknown => Err(IoError::TaskFailed),
            HelperTerminal::NotDispatched => Ok(Err(StageFailure {
                stage: PublicationStage::RootVerification,
                error: std::io::Error::from(std::io::ErrorKind::BrokenPipe),
                mutation_attempted: false,
            })),
            HelperTerminal::Returned(HelperPayload::Reconciliation(_)) => {
                unreachable!("Open result type")
            }
        }
    }
}
impl FinishWait {
    async fn receive(
        self,
        physical: Option<&session::PhysicalRoot>,
    ) -> Result<Result<(), StageFailure>, IoError> {
        match self {
            Self::Standalone(receipt) => receipt.wait()?.await,
            Self::Session(index) => {
                match poll_fn(|cx| physical.expect("session control").poll_helper(index, cx))
                    .await?
                {
                    session::HelperResult::Finish(result) => Ok(result),
                }
            }
        }
    }
}
struct FinishPublicationJob {
    predecessor_fd: Option<i32>,
    root: RootLease,
    directory_fd: i32,
    temporary: CString,
    final_name: CString,
    policy: PublicationPolicy,
    output: FinishOutput,
    #[cfg(test)]
    fault: Option<FixturePublicationFault>,
    #[cfg(test)]
    pause: Option<(FixturePublicationBoundary, FixturePublicationGate)>,
}
struct DuplicateDirectoryJob {
    root: RootLease,
    output: LeasedArc<Completion<Result<std::fs::File, std::io::Error>>>,
    _box: Lease,
}

pub(super) fn valid_component(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.contains('/')
        && !name.contains('\0')
        && name != "."
        && name != ".."
}
pub(super) fn verify_root(root: &RootLease) -> std::io::Result<()> {
    let file = secure_root_open(root.input())?;
    if inode(&file)? != root.identity() {
        return Err(std::io::Error::from_raw_os_error(libc::ESTALE));
    }
    Ok(())
}
pub(super) fn rooted_open(
    parent: i32,
    name: &CString,
    directory: bool,
    exclusive: bool,
) -> std::io::Result<std::fs::File> {
    rooted_open_mode(parent, name, directory, exclusive, false)
}
pub(super) fn rooted_open_mode(
    parent: i32,
    name: &CString,
    directory: bool,
    exclusive: bool,
    read_only: bool,
) -> std::io::Result<std::fs::File> {
    let how = OpenHow {
        flags: (libc::O_CLOEXEC
            | libc::O_NOFOLLOW
            | libc::O_NONBLOCK
            | if directory {
                libc::O_RDONLY | libc::O_DIRECTORY
            } else {
                (if read_only {
                    libc::O_RDONLY
                } else {
                    libc::O_RDWR
                }) | if exclusive {
                    libc::O_CREAT | libc::O_EXCL
                } else {
                    0
                }
            }) as u64,
        mode: if exclusive { 0o600 } else { 0 },
        resolve: 0x02 | 0x04 | 0x08,
    };
    // SAFETY: counted pinned directory, validated single component, exact Linux ABI.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            parent,
            name.as_ptr(),
            &how,
            size_of::<OpenHow>(),
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: uniquely owned syscall result; invalid kinds close on this helper.
    let file = unsafe { std::fs::File::from_raw_fd(fd as i32) };
    let metadata = file.metadata()?;
    if if directory {
        !metadata.is_dir()
    } else {
        !metadata.is_file()
    } {
        return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
    }
    Ok(file)
}
pub(super) fn helper_sync(fd: i32) -> std::io::Result<()> {
    // SAFETY: owned/pinned helper descriptor. An error, including EINTR, is not
    // interpreted as durability and does not trigger a guessed full-operation retry.
    if unsafe { libc::fsync(fd) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}
pub(super) fn verify_named_regular(
    directory_fd: i32,
    file_fd: i32,
    name: &CString,
) -> std::io::Result<()> {
    let mut opened: libc::stat = unsafe { std::mem::zeroed() };
    let mut named: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: exact live descriptors are held by the accepted owner task;
    // initialized stat storage and validated NUL single-component name.
    if unsafe { libc::fstat(file_fd, &mut opened) } != 0
        || unsafe {
            libc::fstatat(
                directory_fd,
                name.as_ptr(),
                &mut named,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    if opened.st_mode & libc::S_IFMT != libc::S_IFREG
        || named.st_mode & libc::S_IFMT != libc::S_IFREG
    {
        return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
    }
    if opened.st_nlink != 1 || named.st_nlink != 1 {
        return Err(std::io::Error::from_raw_os_error(libc::EMLINK));
    }
    if opened.st_dev != named.st_dev || opened.st_ino != named.st_ino {
        return Err(std::io::Error::from_raw_os_error(libc::ESTALE));
    }
    Ok(())
}
impl Dispatchable for DuplicateDirectoryJob {
    fn run(self: Box<Self>) {
        let result = (|| {
            verify_root(&self.root)?;
            // SAFETY: duplicate the pinned root's same open-file-description.
            let fd = unsafe { libc::fcntl(self.root.descriptor().fd, libc::F_DUPFD_CLOEXEC, 0) };
            if fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: newly owned descriptor; transferred only after helper completion.
            Ok(unsafe { std::fs::File::from_raw_fd(fd) })
        })();
        helper_complete(&self.output, result);
    }
}
pub(super) struct OpenBody {
    predecessor_fd: Option<i32>,
    predecessor_name: Option<CString>,
    #[cfg(test)]
    open_pause: Option<FixturePublicationGate>,
    root: RootLease,
    parent_fd: i32,
    ancestors: [Option<CString>; MAX_PUBLICATION_DEPTH],
    depth: usize,
    temporary: CString,
    #[cfg(test)]
    fault: Option<FixturePublicationFault>,
}
pub(super) fn open_body(body: OpenBody) -> Result<OpenedPublication, StageFailure> {
    let OpenBody {
        predecessor_fd,
        predecessor_name,
        #[cfg(test)]
        open_pause,
        root,
        parent_fd,
        ancestors,
        depth,
        temporary,
        #[cfg(test)]
        fault,
    } = body;
    let mut stage = PublicationStage::RootVerification;
    let mut mutation_attempted = false;
    (|| {
        verify_root(&root)?;
        if let Some(fd) = predecessor_fd {
            stage = PublicationStage::IdentityVerification;
            verify_named_regular(
                parent_fd,
                fd,
                predecessor_name.as_ref().expect("preclaimed state name"),
            )?;
        }
        let mut directories = std::array::from_fn(|_| None);
        let mut parent = parent_fd;
        for (index, slot) in directories.iter_mut().enumerate().take(depth) {
            stage = PublicationStage::AncestorCreation;
            let name = ancestors[index].as_ref().expect("validated ancestor");
            mutation_attempted = true;
            // SAFETY: validated single component relative to pinned directory.
            if unsafe { libc::mkdirat(parent, name.as_ptr(), 0o700) } != 0 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::EEXIST) {
                    return Err(error);
                }
            }
            let child = rooted_open(parent, name, true, false)?;
            stage = PublicationStage::AncestorSynchronization;
            #[cfg(test)]
            if fault == Some(FixturePublicationFault::AncestorSync) {
                return Err(std::io::Error::from_raw_os_error(libc::EIO));
            }
            // Existence is not a durability witness: a prior attempt may
            // have lost an ancestor-sync result. Reestablish child contents
            // and the parent entry even while resuming an existing path.
            helper_sync(child.as_raw_fd())?;
            helper_sync(parent)?;
            parent = child.as_raw_fd();
            *slot = Some(child);
        }
        stage = PublicationStage::ExclusiveCreation;
        mutation_attempted = true;
        let file = rooted_open(parent, &temporary, false, true)?;
        #[cfg(test)]
        if let Some(gate) = &open_pause {
            gate.helper_wait()?;
        }
        Ok((directories, file))
    })()
    .map(|(directories, file)| OpenedPublication {
        root,
        directories,
        file,
    })
    .map_err(|error| StageFailure {
        stage,
        error,
        mutation_attempted,
    })
}
struct FinishBody {
    predecessor_fd: Option<i32>,
    root: RootLease,
    directory_fd: i32,
    temporary: CString,
    final_name: CString,
    policy: PublicationPolicy,
    #[cfg(test)]
    fault: Option<FixturePublicationFault>,
    #[cfg(test)]
    pause: Option<(FixturePublicationBoundary, FixturePublicationGate)>,
}
impl FinishPublicationJob {
    #[allow(clippy::boxed_local)]
    fn unbox(job: Box<Self>) -> (FinishBody, FinishOutput) {
        let Self {
            predecessor_fd,
            root,
            directory_fd,
            temporary,
            final_name,
            policy,
            output,
            #[cfg(test)]
            fault,
            #[cfg(test)]
            pause,
        } = *job;
        (
            FinishBody {
                predecessor_fd,
                root,
                directory_fd,
                temporary,
                final_name,
                policy,
                #[cfg(test)]
                fault,
                #[cfg(test)]
                pause,
            },
            output,
        )
    }
}
fn finish_body(body: FinishBody) -> Result<(), StageFailure> {
    let mut stage = PublicationStage::RootVerification;
    let mut mutation_attempted = false;
    (|| {
        verify_root(&body.root)?;
        if let Some(fd) = body.predecessor_fd {
            stage = PublicationStage::IdentityVerification;
            verify_named_regular(body.directory_fd, fd, &body.final_name)?;
        }
        stage = PublicationStage::Rename;
        mutation_attempted = true;
        #[cfg(test)]
        if body.fault == Some(FixturePublicationFault::Rename) {
            return Err(std::io::Error::from_raw_os_error(libc::EIO));
        }
        let flags = match body.policy {
            PublicationPolicy::NewGeneration | PublicationPolicy::NewPartitionState => {
                libc::RENAME_NOREPLACE
            }
            PublicationPolicy::ReplacePartitionState => 0,
        };
        // SAFETY: root-bound pinned directory and validated precharged names.
        if unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                body.directory_fd,
                body.temporary.as_ptr(),
                body.directory_fd,
                body.final_name.as_ptr(),
                flags,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error());
        }
        #[cfg(test)]
        if let Some((FixturePublicationBoundary::Rename, gate)) = &body.pause {
            gate.helper_wait()?;
        }
        if let Some(fd) = body.predecessor_fd {
            stage = PublicationStage::IdentityVerification;
            let mut metadata = std::mem::MaybeUninit::<libc::stat>::uninit();
            // SAFETY: retained canonical predecessor descriptor and correctly
            // sized output. A replacement witness requires its final link gone.
            if unsafe { libc::fstat(fd, metadata.as_mut_ptr()) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: fstat initialized the entire metadata value on success.
            let metadata = unsafe { metadata.assume_init() };
            if metadata.st_mode & libc::S_IFMT != libc::S_IFREG || metadata.st_nlink != 0 {
                return Err(std::io::Error::from_raw_os_error(libc::ESTALE));
            }
        }
        stage = PublicationStage::DirectorySynchronization;
        #[cfg(test)]
        if body.fault == Some(FixturePublicationFault::DirectorySync) {
            return Err(std::io::Error::from_raw_os_error(libc::EIO));
        }
        helper_sync(body.directory_fd)?;
        #[cfg(test)]
        if let Some((FixturePublicationBoundary::DirectorySync, gate)) = &body.pause {
            gate.helper_wait()?;
        }
        Ok(())
    })()
    .map_err(|error| StageFailure {
        stage,
        error,
        mutation_attempted,
    })
}
impl Dispatchable for FinishPublicationJob {
    fn run(self: Box<Self>) {
        let (body, output) = Self::unbox(self);
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| finish_body(body))) {
            Ok(result) => output.complete(result),
            Err(panic) => {
                match output {
                    FinishOutput::Standalone(output) => {
                        output.get().owner.report_helper_body_failure();
                        drop(TerminalGuard { output });
                    }
                    FinishOutput::Session(guard) => {
                        guard.report_failure();
                        drop(guard);
                    }
                }
                std::panic::resume_unwind(panic);
            }
        }
    }
}

impl IoAdapter {
    /// Validate one exact existing name and perform real file + directory fsync.
    /// The semantic owner first validates canonical bytes and establishes every
    /// ancestor barrier with sync_existing_directory_path; this is not a grant.
    pub fn synchronize_existing_file(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        name: &str,
        file: &FileHandle,
    ) -> Result<Receipt<Result<NamespacePublicationWitness, IoError>>, IoError> {
        directory.validate(self)?;
        file.validate(self)?;
        let root = file.core.get().root.as_ref().ok_or(IoError::Invalid)?;
        if !valid_component(name) || !directory.root().same_root(root) {
            return Err(IoError::Invalid);
        }
        let job = self.reserve(
            size_of::<ExistingSynchronizationJob>() as u64 + name.len() as u64 + 1,
            true,
        )?;
        let directory = directory.try_clone()?;
        let file = file.try_clone()?;
        let identity = file.identity()?;
        let root = root.try_clone()?;
        let credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                size_of::<ExistingSynchronizationJob>() as u64,
                1,
            ))?;
        let path = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(name.len() as u64 + 1, 1))?;
        let verification = self
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        let (receipt, output) = self.helper_output()?;
        let mut waiter = self.ctx.file_helpers().capacity_waiter()?;
        let name = CString::new(name).map_err(|_| IoError::Invalid)?;
        let helpers = self.ctx.file_helpers().clone();
        self.launch(job, async move {
            let _verification = verification;
            let directory_fd = directory.file.fd().expect("accepted existing directory");
            let file_fd = file.fd().expect("accepted existing file");
            let mut helper = ExistingSynchronizationJob {
                root,
                directory_fd: directory_fd.as_raw_fd(),
                file_fd: file_fd.as_raw_fd(),
                name,
                identity,
                output,
                _box: credit,
                _path: path,
            };
            loop {
                waiter.reset();
                match helpers.dispatch(helper) {
                    Ok(()) => break,
                    Err(compio::driver::DispatchError(returned)) => {
                        helper = returned;
                        if helpers.is_closed() || waiter.wait().await.is_err() {
                            return Err(IoError::ExistingSynchronization {
                                stage: PublicationStage::RootVerification,
                                error: std::io::Error::other(
                                    "existing synchronization helper unavailable",
                                ),
                            });
                        }
                    }
                }
            }
            match receipt
                .wait()
                .expect("preaccepted existing synchronization waiter")
                .await
            {
                Ok(result) => result,
                Err(error) => Err(IoError::ExistingSynchronization {
                    stage: PublicationStage::FileSynchronization,
                    error: std::io::Error::other(error.to_string()),
                }),
            }
        })
    }
    /// Real containing-directory fsync for validated existing-file recovery.
    /// This independent primitive does not replace a whole publication permit.
    pub fn sync_directory(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
    ) -> Result<Receipt<Result<(), std::io::Error>>, IoError> {
        directory.validate(self)?;
        self.sync(&directory.file, false)
    }
    /// Charged helper duplicate, never a pathname-opened directory capability.
    pub fn root_directory(
        self: &Rc<Self>,
        root: &RootLease,
    ) -> Result<Receipt<Result<DirectoryHandle, IoError>>, IoError> {
        root.validate(&self.ctx)?;
        let job = self.reserve(size_of::<DuplicateDirectoryJob>() as u64, false)?;
        let handle = self.unopened_handle(Some(root.try_clone()?))?;
        let helper_root = root.try_clone()?;
        let credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<DuplicateDirectoryJob>() as u64, 1))?;
        // Verification FD closes before the duplicate opens: one precharged
        // unopened-handle descriptor slot covers this helper's peak of one.
        let (receipt, output) = self.helper_output()?;
        let mut waiter = self.ctx.file_helpers().capacity_waiter()?;
        let helpers = self.ctx.file_helpers().clone();
        self.launch(job, async move {
            let mut helper = DuplicateDirectoryJob {
                root: helper_root,
                output,
                _box: credit,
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
            Ok(DirectoryHandle { file: handle })
        })
    }

    /// Reserve a whole serial publication before changing the namespace. Authority,
    /// destination category and emergency disk reservations belong to the engine.
    #[allow(clippy::result_large_err)]
    pub fn prepare_publication(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        ancestors: &[&str],
        temporary: &str,
        final_name: &str,
        policy: PublicationPolicy,
        buffer: OwnedBuffer,
    ) -> Result<PublicationPermit, (OwnedBuffer, IoError)> {
        if policy == PublicationPolicy::ReplacePartitionState {
            return Err((buffer, IoError::Invalid));
        }
        self.prepare_publication_inner(directory, ancestors, temporary, final_name, policy, buffer)
    }
    #[allow(clippy::result_large_err)]
    fn prepare_publication_inner(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        ancestors: &[&str],
        temporary: &str,
        final_name: &str,
        policy: PublicationPolicy,
        buffer: OwnedBuffer,
    ) -> Result<PublicationPermit, (OwnedBuffer, IoError)> {
        let request = PublicationRequest {
            directory,
            ancestors,
            temporary,
            final_name,
            policy,
            buffer,
        };
        let accepted = (|| {
            let bytes = publication_size(self, &request)?;
            let job = self.reserve(bytes as u64, true)?;
            let prepared = self.prepare(job)?;
            let resources = self.publication_resources()?;
            Ok((prepared, resources))
        })();
        let (prepared, resources) = match accepted {
            Ok(parts) => parts,
            Err(error) => return Err((request.buffer, error)),
        };
        let plan = self.publication_file(request)?;
        Ok(PublicationPermit {
            io: self.clone(),
            prepared,
            plan,
            resources,
        })
    }
    /// All predecessor pins and close controls must be captured before the first
    /// stage of a chain. A prospective predecessor is resolved only at execution.
    #[allow(clippy::result_large_err)]
    pub fn prepare_state_replacement(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        temporary: &str,
        buffer: OwnedBuffer,
        predecessor: StatePredecessor,
    ) -> Result<PublicationPermit, (OwnedBuffer, StatePredecessor, IoError)> {
        if predecessor.check_name.is_none()
            || !std::ptr::eq(
                directory.file.core.get(),
                predecessor.directory.file.core.get(),
            )
            || predecessor.file.validate(self).is_err()
        {
            return Err((buffer, predecessor, IoError::Invalid));
        }
        match self.prepare_publication_inner(
            directory,
            &[],
            temporary,
            "partition.state",
            PublicationPolicy::ReplacePartitionState,
            buffer,
        ) {
            Ok(mut permit) => {
                permit.plan.bindings.predecessor = Some(predecessor);
                Ok(permit)
            }
            Err((buffer, error)) => Err((buffer, predecessor, error)),
        }
    }
    fn publication_resources(&self) -> Result<ExecutionResources, IoError> {
        let helper = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                size_of::<HelperJob>()
                    .max(size_of::<FinishPublicationJob>())
                    .max(compio::driver::opcode_allocation_bytes::<
                        op::WriteAt<compio::buf::Slice<IoOwned>, PositionedSource>,
                    >())
                    .max(compio::driver::opcode_allocation_bytes::<
                        op::Sync<PositionedSource>,
                    >()) as u64,
                1,
            ))?;
        let verification_descriptor = self
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        let waiter = self.ctx.file_helpers().capacity_waiter()?;
        Ok(ExecutionResources {
            waiter,
            _helper: helper,
            _verification_descriptor: verification_descriptor,
            #[cfg(test)]
            after_file_sync: None,
        })
    }
    #[allow(clippy::result_large_err)]
    fn publication_file(
        self: &Rc<Self>,
        request: PublicationRequest<'_>,
    ) -> Result<PublicationPlan, (OwnedBuffer, IoError)> {
        self.publication_file_outputs(request, None)
    }
    fn publication_file_outputs(
        self: &Rc<Self>,
        request: PublicationRequest<'_>,
        guards: Option<(usize, session::HelperGuard)>,
    ) -> Result<PublicationPlan, (OwnedBuffer, IoError)> {
        let PublicationRequest {
            directory,
            ancestors,
            temporary,
            final_name,
            policy,
            buffer,
        } = request;
        let prepare = (|| {
            let names = names_size(ancestors, temporary, final_name)?;
            let paths = self
                .ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(names as u64, 1))?;
            let directory = directory.try_clone()?;
            let helper_root = directory.root().try_clone()?;
            let mut directories = std::array::from_fn(|_| None);
            let mut names_array = std::array::from_fn(|_| None);
            for (index, name) in ancestors.iter().enumerate() {
                directories[index] =
                    Some(self.unopened_handle(Some(directory.root().try_clone()?))?);
                names_array[index] = Some(CString::new(*name).map_err(|_| IoError::Invalid)?);
            }
            let file = self.unopened_handle(Some(directory.root().try_clone()?))?;
            let publication_identity = file.identity()?;
            let (initial, initial_output) = HelperCell::prepare(&self.ctx)?;
            let initial = OpenWait::Standalone(initial);
            let (terminal, terminal_output) = match guards {
                Some((index, finish)) => {
                    (FinishWait::Session(index), FinishOutput::Session(finish))
                }
                None => {
                    let (terminal, terminal_output) = self.helper_output()?;
                    (
                        FinishWait::Standalone(terminal),
                        FinishOutput::Standalone(terminal_output),
                    )
                }
            };
            let rename_temporary = CString::new(temporary).map_err(|_| IoError::Invalid)?;
            let temporary = CString::new(temporary).map_err(|_| IoError::Invalid)?;
            let final_name = CString::new(final_name).map_err(|_| IoError::Invalid)?;
            Ok((
                directory,
                names_array,
                temporary,
                rename_temporary,
                final_name,
                directories,
                file,
                publication_identity,
                initial,
                initial_output,
                terminal,
                terminal_output,
                helper_root,
                paths,
            ))
        })();
        let (
            directory,
            ancestors_array,
            temporary,
            rename_temporary,
            final_name,
            directories,
            file,
            publication_identity,
            initial,
            initial_output,
            terminal,
            terminal_output,
            helper_root,
            paths,
        ) = match prepare {
            Ok(parts) => parts,
            Err(error) => return Err((buffer, error)),
        };
        Ok(PublicationPlan {
            bindings: PublicationBindings {
                predecessor: None,
                _paths: paths,
                directory,
                directories,
                file,
            },
            work: PublicationWork {
                ancestors: ancestors_array,
                depth: ancestors.len(),
                temporary,
                rename_temporary,
                final_name,
                policy,
                publication_identity,
                buffer,
                initial,
                initial_output,
                terminal,
                terminal_output,
                helper_root,
                #[cfg(test)]
                open_pause: None,
                #[cfg(test)]
                fault: None,
                #[cfg(test)]
                pause: None,
            },
        })
    }
    /// One serial lane and synchronization allowance cover the entire ≤3-file
    /// preparation. All file handles, buffers, names and terminal representations
    /// are already owned before any file may be created. Initial state is last;
    /// guarded replacements use prepare_state_replacement with an exact predecessor.
    #[allow(clippy::result_large_err)]
    pub fn prepare_publication_bundle(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        ancestors: &[&str],
        mut requests: [Option<PublicationFile<'_>>; 3],
    ) -> Result<PublicationBundlePermit, ([Option<OwnedBuffer>; 3], IoError)> {
        let first = requests.iter().position(Option::is_some);
        let accepted = (|| {
            let mut bytes = 0usize;
            let mut state_seen = false;
            for (index, request) in requests.iter().enumerate() {
                if request.as_ref().is_some_and(|request| {
                    request.policy == PublicationPolicy::ReplacePartitionState
                }) {
                    return Err(IoError::Invalid);
                }
                let Some(request) = request else {
                    continue;
                };
                if state_seen {
                    return Err(IoError::Invalid);
                }
                let shape = PublicationShape {
                    directory,
                    ancestors: if Some(index) == first { ancestors } else { &[] },
                    temporary: request.temporary,
                    final_name: request.final_name,
                    policy: request.policy,
                    bytes: request.buffer.capacity(),
                };
                bytes = bytes
                    .checked_add(publication_shape_size(self, &shape)?)
                    .ok_or(IoError::Invalid)?;
                state_seen = request.policy != PublicationPolicy::NewGeneration;
            }
            if bytes == 0 {
                return Err(IoError::Invalid);
            }
            let prepared = self.prepare(self.reserve(bytes as u64, true)?)?;
            let resources = self.publication_resources()?;
            Ok((prepared, resources))
        })();
        let (prepared, resources) = match accepted {
            Ok(parts) => parts,
            Err(error) => return Err((requests.map(|r| r.map(|r| r.buffer)), error)),
        };
        let mut plans: [Option<PublicationPlan>; 3] = std::array::from_fn(|_| None);
        let mut destination = None;
        for index in 0..3 {
            let Some(file) = requests[index].take() else {
                continue;
            };
            let request = PublicationRequest {
                directory: if Some(index) == first {
                    directory
                } else {
                    destination.as_ref().expect("preclaimed destination")
                },
                ancestors: if Some(index) == first { ancestors } else { &[] },
                temporary: file.temporary,
                final_name: file.final_name,
                policy: file.policy,
                buffer: file.buffer,
            };
            match self.publication_file(request) {
                Ok(plan) => plans[index] = Some(plan),
                Err((buffer, error)) => {
                    let mut returned = requests.map(|r| r.map(|r| r.buffer));
                    returned[index] = Some(buffer);
                    for (i, plan) in plans.into_iter().enumerate() {
                        if let Some(plan) = plan {
                            returned[i] = Some(plan.work.buffer);
                        }
                    }
                    return Err((returned, error));
                }
            }
            if Some(index) == first {
                let cloned = if ancestors.is_empty() {
                    directory.try_clone()
                } else {
                    plans[index]
                        .as_ref()
                        .expect("first plan")
                        .bindings
                        .directories[ancestors.len() - 1]
                        .as_ref()
                        .expect("preclaimed descendant")
                        .try_clone()
                        .map(|file| DirectoryHandle { file })
                };
                match cloned {
                    Ok(handle) => destination = Some(handle),
                    Err(error) => {
                        let mut returned = requests.map(|r| r.map(|r| r.buffer));
                        for (i, plan) in plans.into_iter().enumerate() {
                            if let Some(plan) = plan {
                                returned[i] = Some(plan.work.buffer);
                            }
                        }
                        return Err((returned, error));
                    }
                }
            }
        }
        Ok(PublicationBundlePermit {
            io: self.clone(),
            prepared,
            plans,
            resources,
        })
    }
}

/// One immutable file publication in the common pinned destination directory.
pub struct PublicationFile<'a> {
    pub temporary: &'a str,
    pub final_name: &'a str,
    pub policy: PublicationPolicy,
    pub buffer: OwnedBuffer,
}

struct PublicationRequest<'a> {
    pub directory: &'a DirectoryHandle,
    pub ancestors: &'a [&'a str],
    pub temporary: &'a str,
    pub final_name: &'a str,
    pub policy: PublicationPolicy,
    pub buffer: OwnedBuffer,
}
pub struct PublicationBundlePermit {
    io: Rc<IoAdapter>,
    prepared: Prepared<PublicationBundleCompletion>,
    plans: [Option<PublicationPlan>; 3],
    resources: ExecutionResources,
}
/// Proof that a preclaimed file plan reached its terminal state without starting.
/// It is bound to the exact unopened handle and cannot be forged or cloned.
pub struct FileNeverAttemptedWitness {
    identity: FileIdentity,
}
impl FileNeverAttemptedWitness {
    pub fn matches(&self, identity: &FileIdentity) -> bool {
        self.identity.matches(identity)
    }
}
pub struct PublicationBundleCompletion {
    /// Completed outcomes, including the first failure and prior successful files.
    pub files: [Option<PublicationCompletion>; 3],
    /// Original buffers for files whose publication was never started.
    pub untouched: [Option<OwnedBuffer>; 3],
    pub unattempted: [Option<FileNeverAttemptedWitness>; 3],
    pub succeeded: usize,
    pub mutation_attempted: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnlinkStage {
    RootVerification,
    IdentityVerification,
    Unlink,
    DirectorySynchronization,
}
pub struct UnlinkFailure {
    pub stage: UnlinkStage,
    pub error: std::io::Error,
    pub namespace_may_have_changed: bool,
}
/// A durable removal of one exact name for one exact opened file instance.
/// This is not proof of physical retirement or of the absence of other links.
pub struct NamespaceRetirement {
    identity: FileIdentity,
    _name: CString,
    _name_credit: Lease,
}
impl NamespaceRetirement {
    pub(super) fn completed(identity: FileIdentity, name: CString, name_credit: Lease) -> Self {
        Self {
            identity,
            _name: name,
            _name_credit: name_credit,
        }
    }
    pub fn matches(&self, identity: &FileIdentity) -> bool {
        self.identity.matches(identity)
    }
    pub fn matches_close(&self, close: &PhysicalCloseWitness) -> bool {
        close.matches(&self.identity)
    }
    pub fn validate_owner(&self, ctx: &ShardContext) -> Result<(), IoError> {
        self.identity.validate_owner(ctx)
    }
    pub fn root(&self) -> RootInode {
        self.identity.root().expect("root-bound retirement")
    }
}
/// Low-level namespace capability; the canonical ledger must authorize orphan
/// exclusion and preclaim the close observer before accepting this operation.
pub struct OrphanUnlinkPermit {
    io: Rc<IoAdapter>,
    prepared: Prepared<Result<NamespaceRetirement, UnlinkFailure>>,
    directory: DirectoryHandle,
    file: FileHandle,
    identity: FileIdentity,
    root: RootLease,
    name: CString,
    retained_name: CString,
    name_credit: Lease,
    helper_credit: Lease,
    verification_descriptor: Lease,
    receipt: Receipt<Result<(), UnlinkFailure>>,
    output: LeasedArc<Completion<Result<(), UnlinkFailure>>>,
    waiter: CapacityWaiter,
    #[cfg(test)]
    fail_directory_sync: bool,
    #[cfg(test)]
    fail_unlink: bool,
}
struct UnlinkJob {
    root: RootLease,
    directory_fd: i32,
    file_fd: i32,
    name: CString,
    output: LeasedArc<Completion<Result<(), UnlinkFailure>>>,
    #[cfg(test)]
    fail_directory_sync: bool,
    #[cfg(test)]
    fail_unlink: bool,
}
impl Dispatchable for UnlinkJob {
    fn run(self: Box<Self>) {
        let mut stage = UnlinkStage::RootVerification;
        let mut namespace_may_have_changed = false;
        let result = (|| {
            verify_root(&self.root)?;
            stage = UnlinkStage::IdentityVerification;
            verify_named_regular(self.directory_fd, self.file_fd, &self.name)?;
            stage = UnlinkStage::Unlink;
            #[cfg(test)]
            if self.fail_unlink {
                return Err(std::io::Error::from_raw_os_error(libc::EIO));
            }
            namespace_may_have_changed = true;
            // SAFETY: same-root exact inode/name check immediately precedes unlink.
            // Canonical owner authority excludes concurrent name mutation; this
            // advisory-root capability is not protection from external tampering.
            if unsafe { libc::unlinkat(self.directory_fd, self.name.as_ptr(), 0) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            stage = UnlinkStage::DirectorySynchronization;
            #[cfg(test)]
            if self.fail_directory_sync {
                return Err(std::io::Error::from_raw_os_error(libc::EIO));
            }
            helper_sync(self.directory_fd)
        })()
        .map_err(|error| UnlinkFailure {
            stage,
            error,
            namespace_may_have_changed,
        });
        helper_complete(&self.output, result);
    }
}
impl IoAdapter {
    /// Exact opened-file binding, not a caller-supplied claimed inode or boolean.
    /// All helper, synchronization and completion resources precede unlink.
    pub fn prepare_orphan_unlink(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        name: &str,
        file: &FileHandle,
    ) -> Result<OrphanUnlinkPermit, IoError> {
        directory.validate(self)?;
        file.validate(self)?;
        if !valid_component(name) {
            return Err(IoError::Invalid);
        }
        let root = file.core.get().root.as_ref().ok_or(IoError::Invalid)?;
        if !directory.root().same_root(root) {
            return Err(IoError::Invalid);
        }
        let bytes = size_of::<OrphanUnlinkPermit>()
            .checked_add(2 * (name.len() + 1))
            .ok_or(IoError::Invalid)?;
        let prepared = self.prepare(self.reserve(bytes as u64, true)?)?;
        let directory = directory.try_clone()?;
        let file = file.try_clone()?;
        let identity = file.identity()?;
        let root = root.try_clone()?;
        let name_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new((2 * (name.len() + 1)) as u64, 1))?;
        let helper_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<UnlinkJob>() as u64, 1))?;
        let verification_descriptor = self
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        let (receipt, output) = self.helper_output()?;
        let waiter = self.ctx.file_helpers().capacity_waiter()?;
        let retained_name = CString::new(name).map_err(|_| IoError::Invalid)?;
        let name = CString::new(name).map_err(|_| IoError::Invalid)?;
        Ok(OrphanUnlinkPermit {
            io: self.clone(),
            prepared,
            directory,
            file,
            identity,
            root,
            name,
            retained_name,
            name_credit,
            helper_credit,
            verification_descriptor,
            receipt,
            output,
            waiter,
            #[cfg(test)]
            fail_directory_sync: false,
            #[cfg(test)]
            fail_unlink: false,
        })
    }
}
impl OrphanUnlinkPermit {
    #[cfg(test)]
    pub(crate) fn fixture_failure(mut self, directory_sync: bool) -> Self {
        self.fail_directory_sync = directory_sync;
        self.fail_unlink = !directory_sync;
        self
    }
    pub fn execute(self) -> Receipt<Result<NamespaceRetirement, UnlinkFailure>> {
        let Self {
            io,
            prepared,
            directory,
            file,
            identity,
            root,
            name,
            retained_name,
            name_credit,
            helper_credit,
            verification_descriptor,
            receipt,
            output,
            mut waiter,
            #[cfg(test)]
            fail_directory_sync,
            #[cfg(test)]
            fail_unlink,
        } = self;
        let helpers = io.ctx.file_helpers().clone();
        io.start(prepared, async move {
            let _helper_credit = helper_credit;
            let _verification_descriptor = verification_descriptor;
            let directory_fd = directory.file.fd().expect("accepted cleanup directory");
            let file_fd = file.fd().expect("accepted cleanup file");
            let mut helper = UnlinkJob {
                root,
                directory_fd: directory_fd.as_raw_fd(),
                file_fd: file_fd.as_raw_fd(),
                name,
                output,
                #[cfg(test)]
                fail_directory_sync,
                #[cfg(test)]
                fail_unlink,
            };
            loop {
                waiter.reset();
                match helpers.dispatch(helper) {
                    Ok(()) => break,
                    Err(compio::driver::DispatchError(returned)) => {
                        helper = returned;
                        if helpers.is_closed() || waiter.wait().await.is_err() {
                            return Err(UnlinkFailure {
                                stage: UnlinkStage::RootVerification,
                                error: std::io::Error::other("cleanup helper unavailable"),
                                namespace_may_have_changed: false,
                            });
                        }
                    }
                }
            }
            match receipt.wait().expect("preaccepted cleanup waiter").await {
                Ok(Ok(())) => Ok(NamespaceRetirement {
                    identity,
                    _name: retained_name,
                    _name_credit: name_credit,
                }),
                Ok(Err(error)) => Err(error),
                Err(error) => Err(UnlinkFailure {
                    stage: UnlinkStage::Unlink,
                    error: std::io::Error::other(error.to_string()),
                    namespace_may_have_changed: true,
                }),
            }
        })
    }
}
fn names_size(ancestors: &[&str], temporary: &str, final_name: &str) -> Result<usize, IoError> {
    ancestors
        .iter()
        .try_fold(2 * temporary.len() + final_name.len() + 3, |bytes, name| {
            bytes.checked_add(name.len() + 1)
        })
        .ok_or(IoError::Invalid)
}
struct PublicationShape<'a> {
    directory: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
    temporary: &'a str,
    final_name: &'a str,
    policy: PublicationPolicy,
    bytes: usize,
}
fn publication_size(
    io: &Rc<IoAdapter>,
    request: &PublicationRequest<'_>,
) -> Result<usize, IoError> {
    publication_shape_size(
        io,
        &PublicationShape {
            directory: request.directory,
            ancestors: request.ancestors,
            temporary: request.temporary,
            final_name: request.final_name,
            policy: request.policy,
            bytes: request.buffer.capacity(),
        },
    )
}
fn publication_shape_size(
    io: &Rc<IoAdapter>,
    request: &PublicationShape<'_>,
) -> Result<usize, IoError> {
    request.directory.validate(io)?;
    if request.ancestors.len() > MAX_PUBLICATION_DEPTH
        || request.ancestors.iter().any(|name| !valid_component(name))
        || !valid_component(request.temporary)
        || !valid_component(request.final_name)
        || request.temporary == request.final_name
        || (request.policy != PublicationPolicy::NewGeneration
            && request.final_name != "partition.state")
        || (request.policy == PublicationPolicy::NewGeneration
            && request.final_name == "partition.state")
    {
        return Err(IoError::Invalid);
    }
    size_of::<PublicationPlan>()
        .checked_add(request.bytes)
        .and_then(|bytes| {
            bytes.checked_add(
                names_size(request.ancestors, request.temporary, request.final_name).ok()?,
            )
        })
        .ok_or(IoError::Invalid)
}

impl PublicationPermit {
    #[cfg(test)]
    pub(crate) fn fixture_pause_after(
        &mut self,
        boundary: FixturePublicationBoundary,
        gate: FixturePublicationGate,
    ) {
        self.plan.work.pause = Some((boundary, gate));
    }
    #[cfg(test)]
    pub(crate) fn fixture_fail(mut self, fault: FixturePublicationFault) -> Self {
        self.plan.work.fault = Some(fault);
        self
    }
    /// Preclaim the physical ledger's immutable file binding before execution.
    /// Preclaims a future canonical state predecessor and its one physical-close
    /// observer without opening another descriptor or admitting anything later.
    /// If this candidate is never created, no close witness is synthesized.
    pub fn prepare_state_predecessor(
        &self,
    ) -> Result<(StatePredecessor, CloseObservation), IoError> {
        self.io
            .ctx
            .validate(&self.io.ctx.token())
            .map_err(|_| IoError::Closed)?;
        if self.plan.work.depth != 0 || self.plan.work.final_name.to_bytes() != b"partition.state" {
            return Err(IoError::Invalid);
        }
        let predecessor =
            StatePredecessor::preclaim(&self.plan.bindings.directory, &self.plan.bindings.file)?;
        let core = self.plan.bindings.file.core.get();
        let control = core.close_control().try_clone()?;
        if control
            .get()
            .claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(IoError::Admission(ReserveError::Exhausted));
        }
        Ok((
            predecessor,
            CloseObservation {
                control,
                ctx: self.io.ctx.clone(),
            },
        ))
    }
    pub fn file_identity(&self) -> Result<FileIdentity, IoError> {
        self.plan.bindings.file.identity()
    }
    pub fn execute(self) -> Receipt<PublicationCompletion> {
        let Self {
            io,
            prepared,
            plan,
            mut resources,
        } = self;
        let helpers = io.ctx.file_helpers().clone();
        io.start(prepared, async move {
            execute_file(plan, &helpers, &mut resources).await
        })
    }
}
impl PublicationBundlePermit {
    #[cfg(test)]
    pub(crate) fn fixture_pause_after(
        &mut self,
        index: usize,
        boundary: FixturePublicationBoundary,
        gate: FixturePublicationGate,
    ) {
        self.plans
            .get_mut(index)
            .and_then(Option::as_mut)
            .expect("fixture file index")
            .work
            .pause = Some((boundary, gate));
    }
    #[cfg(test)]
    pub(crate) fn fixture_fail(mut self, index: usize, fault: FixturePublicationFault) -> Self {
        self.plans
            .get_mut(index)
            .and_then(Option::as_mut)
            .expect("fixture file index")
            .work
            .fault = Some(fault);
        self
    }
    /// Preclaim all ledger bindings before any generation file is created.
    pub fn file_identities(&self) -> Result<[Option<FileIdentity>; 3], IoError> {
        let mut identities = std::array::from_fn(|_| None);
        for (identity, plan) in identities.iter_mut().zip(self.plans.iter()) {
            if let Some(plan) = plan {
                *identity = Some(plan.bindings.file.identity()?);
            }
        }
        Ok(identities)
    }
    pub fn execute(self) -> Receipt<PublicationBundleCompletion> {
        let Self {
            io,
            prepared,
            mut plans,
            mut resources,
        } = self;
        let helpers = io.ctx.file_helpers().clone();
        io.start(prepared, async move {
            let mut files = std::array::from_fn(|_| None);
            let mut untouched = std::array::from_fn(|_| None);
            let mut unattempted = std::array::from_fn(|_| None);
            let mut succeeded = 0;
            let mut mutation_attempted = false;
            let mut stopped = false;
            for index in 0..3 {
                let Some(plan) = plans[index].take() else {
                    continue;
                };
                if stopped {
                    unattempted[index] = Some(FileNeverAttemptedWitness {
                        identity: plan.work.publication_identity,
                    });
                    untouched[index] = Some(plan.work.buffer);
                    continue;
                }
                let completion = execute_file(plan, &helpers, &mut resources).await;
                match &completion.result {
                    Ok(_) => {
                        succeeded += 1;
                        mutation_attempted = true;
                    }
                    Err(failure) => {
                        stopped = true;
                        mutation_attempted |= failure.mutation_attempted;
                    }
                }
                files[index] = Some(completion);
            }
            PublicationBundleCompletion {
                files,
                untouched,
                unattempted,
                succeeded,
                mutation_attempted,
            }
        })
    }
}
struct PublicationWorkCompletion {
    buffer: OwnedBuffer,
    bytes_completed: usize,
    artifact: bool,
    result: Result<NamespacePublicationWitness, StageFailure>,
}
fn work_failure(
    buffer: OwnedBuffer,
    used: usize,
    stage: PublicationStage,
    error: std::io::Error,
    mutation_attempted: bool,
    artifact: bool,
) -> PublicationWorkCompletion {
    PublicationWorkCompletion {
        buffer,
        bytes_completed: used,
        artifact,
        result: Err(StageFailure {
            stage,
            error,
            mutation_attempted,
        }),
    }
}
impl PublicationBindings {
    // Both normal delivery and unobserved retirement use the exact reserved cores.
    fn adopt_opened(&mut self, opened: OpenedPublication) -> RootLease {
        let OpenedPublication {
            root,
            directories: opened_directories,
            file: opened_file,
        } = opened;
        for (handle, descriptor) in self.directories.iter().zip(opened_directories) {
            if let Some(descriptor) = descriptor {
                *handle
                    .as_ref()
                    .expect("preaccepted directory")
                    .core
                    .get()
                    .fd
                    .borrow_mut() = Some(SharedFd::new(descriptor));
            }
        }
        *self.file.core.get().fd.borrow_mut() = Some(SharedFd::new(opened_file));
        root
    }

    fn destination(&self, depth: usize) -> &FileHandle {
        if depth == 0 {
            &self.directory.file
        } else {
            self.directories[depth - 1]
                .as_ref()
                .expect("preaccepted destination")
        }
    }
    fn finish(mut self, work: PublicationWorkCompletion, depth: usize) -> PublicationCompletion {
        let predecessor = self.predecessor.take();
        let destination = if depth == 0 {
            self.directory
        } else {
            DirectoryHandle {
                file: self.directories[depth - 1].take().expect("destination"),
            }
        };
        let result = match work.result {
            Ok(publication) => Ok(PublishedFile {
                predecessor,
                file: self.file,
                directory: destination,
                publication,
            }),
            Err(error) => {
                let artifact = work.artifact.then_some(FileArtifact {
                    file: self.file,
                    directory: destination,
                });
                let mut failure = error.into_public(artifact);
                failure.predecessor = predecessor;
                Err(failure)
            }
        };
        PublicationCompletion {
            buffer: work.buffer,
            bytes_completed: work.bytes_completed,
            result,
        }
    }
}
async fn execute_file(
    plan: PublicationPlan,
    helpers: &compio::driver::AsyncifyPool,
    resources: &mut ExecutionResources,
) -> PublicationCompletion {
    let PublicationPlan { mut bindings, work } = plan;
    let depth = work.depth;
    let done = execute_file_work(work, &mut bindings, helpers, resources, None, None, None).await;
    bindings.finish(done, depth)
}
// The single filesystem/transfer body borrows physical handle custody. Ordinary
// callers own it on their tracked task; a session's independent custodian owns it
// across worker unwind. No post-mutation handle alias is created here.
async fn execute_file_work(
    work: PublicationWork,
    bindings: &mut PublicationBindings,
    helpers: &compio::driver::AsyncifyPool,
    resources: &mut ExecutionResources,
    physical: Option<&session::PhysicalRoot>,
    opens: Option<&[Option<OpenCustody>; 3]>,
    admission: Option<OpenAdmission<'_>>,
) -> PublicationWorkCompletion {
    let PublicationWork {
        ancestors,
        depth,
        temporary,
        rename_temporary,
        final_name,
        policy,
        publication_identity,
        buffer,
        initial,
        initial_output,
        terminal,
        terminal_output,
        helper_root,
        #[cfg(test)]
        open_pause,
        #[cfg(test)]
        fault,
        #[cfg(test)]
        pause,
    } = work;
    let descriptor = match bindings
        .predecessor
        .as_ref()
        .map(|p| p.file.fd())
        .transpose()
    {
        Ok(fd) => fd,
        Err(error) => {
            return work_failure(
                buffer,
                0,
                PublicationStage::IdentityVerification,
                std::io::Error::other(error.to_string()),
                false,
                false,
            );
        }
    };
    let predecessor_fd = descriptor.as_ref().map(AsRawFd::as_raw_fd);
    let predecessor_name = bindings
        .predecessor
        .as_mut()
        .and_then(|p| p.check_name.take());
    let parent = match bindings.directory.file.fd() {
        Ok(fd) => fd,
        Err(error) => {
            return work_failure(
                buffer,
                0,
                PublicationStage::RootVerification,
                std::io::Error::other(error.to_string()),
                false,
                false,
            );
        }
    };
    let opening = HelperJob {
        input: HelperInput::RootedOpen(OpenBody {
            predecessor_fd,
            predecessor_name,
            #[cfg(test)]
            open_pause,
            root: helper_root,
            parent_fd: parent.as_raw_fd(),
            ancestors,
            depth,
            temporary,
            #[cfg(test)]
            fault,
        }),
        token: initial_output,
    };
    match &initial {
        OpenWait::Standalone(_) => {
            let pending = RefCell::new(Some(opening));
            dispatch_helper(helpers, &pending, &mut resources.waiter).await;
        }
        OpenWait::Session(index) => {
            let opens = opens.expect("session Open custody");
            let control = opens[*index].as_ref().expect("Open custody");
            *control.pending.borrow_mut() = Some(opening);
            let admission = admission.expect("session Open lane custody");
            let entered = lane(admission.lanes, admission.slot).await;
            *admission.lane = Some(entered);
            *admission.sync = Some(SyncLane::acquire(admission.io));
            dispatch_helper(helpers, &control.pending, &mut resources.waiter).await;
        }
    }
    let opened = match initial.receive(opens).await {
        Ok(Ok(opened)) => opened,
        Ok(Err(error)) => {
            return PublicationWorkCompletion {
                buffer,
                bytes_completed: 0,
                artifact: false,
                result: Err(error),
            };
        }
        Err(error) => {
            return work_failure(
                buffer,
                0,
                PublicationStage::ExclusiveCreation,
                std::io::Error::other(error.to_string()),
                true,
                false,
            );
        }
    };
    let helper_root = bindings.adopt_opened(opened);
    #[cfg(test)]
    if fault == Some(FixturePublicationFault::Write) {
        return work_failure(
            buffer,
            0,
            PublicationStage::Write,
            std::io::Error::from_raw_os_error(libc::EIO),
            true,
            true,
        );
    }
    let FileCompletion {
        buffer,
        bytes_completed: used,
        result,
    } = transfer_owned_retirement(
        &bindings.file,
        buffer,
        0,
        true,
        &mut resources.waiter,
        physical,
    )
    .await;
    if let Err(error) = result {
        return work_failure(buffer, used, PublicationStage::Write, error, true, true);
    }
    #[cfg(test)]
    if let Some((FixturePublicationBoundary::Write, gate)) = &pause
        && let Err(error) = gate.owner_wait().await
    {
        return work_failure(buffer, used, PublicationStage::Write, error, true, true);
    }
    #[cfg(test)]
    if fault == Some(FixturePublicationFault::FileSync) {
        return work_failure(
            buffer,
            used,
            PublicationStage::FileSynchronization,
            std::io::Error::from_raw_os_error(libc::EIO),
            true,
            true,
        );
    }
    if let Err(error) =
        sync_owned_retirement(&bindings.file, false, &mut resources.waiter, physical).await
    {
        return work_failure(
            buffer,
            used,
            PublicationStage::FileSynchronization,
            error,
            true,
            true,
        );
    }
    #[cfg(test)]
    if let Some((FixturePublicationBoundary::FileSync, gate)) = &pause
        && let Err(error) = gate.owner_wait().await
    {
        return work_failure(
            buffer,
            used,
            PublicationStage::FileSynchronization,
            error,
            true,
            true,
        );
    }
    #[cfg(test)]
    if let Some(pause) = resources.after_file_sync.take() {
        pause.wait().await;
    }
    let destination_fd = bindings
        .destination(depth)
        .fd()
        .expect("accepted destination");
    let mut finishing = FinishPublicationJob {
        predecessor_fd,
        root: helper_root,
        directory_fd: destination_fd.as_raw_fd(),
        temporary: rename_temporary,
        final_name,
        policy,
        output: terminal_output,
        #[cfg(test)]
        fault,
        #[cfg(test)]
        pause,
    };
    loop {
        resources.waiter.reset();
        match helpers.dispatch(finishing) {
            Ok(()) => break,
            Err(compio::driver::DispatchError(returned)) => {
                finishing = returned;
                if helpers.is_closed() || resources.waiter.wait().await.is_err() {
                    return work_failure(
                        buffer,
                        used,
                        PublicationStage::Rename,
                        std::io::Error::other("publication helper unavailable"),
                        true,
                        true,
                    );
                }
            }
        }
    }
    let result = match terminal.receive(physical).await {
        Ok(Ok(())) => Ok(NamespacePublicationWitness {
            identity: publication_identity,
        }),
        Ok(Err(mut error)) => {
            error.mutation_attempted = true;
            Err(error)
        }
        Err(error) => Err(StageFailure {
            stage: PublicationStage::Rename,
            error: std::io::Error::other(error.to_string()),
            mutation_attempted: true,
        }),
    };
    PublicationWorkCompletion {
        buffer,
        bytes_completed: used,
        artifact: true,
        result,
    }
}

#[cfg(test)]
pub(super) mod tests;
