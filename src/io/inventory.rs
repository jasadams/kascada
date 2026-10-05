//! Bounded read-only namespace hints. A presence bit is never storage authority.
use super::publication::{DirectoryHandle, valid_component, verify_root};
use super::*;
const MAX_NAMES: usize = 645;
const MAX_RETAINED: usize = 128;
const MASK_BYTES: usize = MAX_NAMES.div_ceil(8);
const SCRATCH: usize = 8 * 280;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InventoryMask {
    bits: u8,
}
impl InventoryMask {
    pub fn contains(self, index: usize) -> bool {
        index < 6 && self.bits & (1 << index) != 0
    }
    pub fn bits(self) -> u8 {
        self.bits
    }
    pub fn count(self) -> usize {
        self.bits.count_ones() as usize
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ManifestInventoryMask {
    bits: [u8; MASK_BYTES],
    len: usize,
}
impl ManifestInventoryMask {
    pub fn contains(&self, index: usize) -> bool {
        index < self.len && self.bits[index / 8] & (1 << (index % 8)) != 0
    }
    pub fn count(&self) -> usize {
        self.bits.iter().map(|b| b.count_ones() as usize).sum()
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}
/// Read-only discovery hints. Every candidate still requires full qualification.
pub struct RetainedCheckpointHints {
    known: ManifestInventoryMask,
    candidates: PaidCandidates,
}
impl RetainedCheckpointHints {
    pub fn known(&self) -> &ManifestInventoryMask {
        &self.known
    }
    pub fn candidate_generations(&self) -> &[u64] {
        &self.candidates.values
    }
}
struct PaidCandidates {
    values: Vec<u64>,
    _credit: Lease,
}
#[derive(Clone, Copy)]
struct CandidatePolicy {
    high_water: u64,
    limit: usize,
}
struct ScanResult {
    mask: ManifestInventoryMask,
    candidates: Option<PaidCandidates>,
}
#[derive(Clone, Copy)]
struct Name {
    start: usize,
    end: usize,
    original: usize,
}
struct Names {
    bytes: Vec<u8>,
    table: Vec<Name>,
    _bytes: Lease,
    _table: Lease,
}
struct Cursor {
    scratch: [u8; SCRATCH],
    at: usize,
    end: usize,
    entries: usize,
    dots: u8,
    mask: ManifestInventoryMask,
    candidates: Option<PaidCandidates>,
}
struct Turn {
    cursor: Cursor,
    opened: Option<std::fs::File>,
    done: bool,
}
struct Slot {
    started: bool,
    retired: bool,
    failed: bool,
    result: Option<Result<Turn, IoError>>,
}
struct PhysicalState {
    active: usize,
    slots: Vec<Slot>,
    worker: Option<Waker>,
    custodian: Option<Waker>,
}
struct Physical {
    names: Names,
    root: RootLease,
    state: Mutex<PhysicalState>,
    _slots: Lease,
    candidates: Option<CandidatePolicy>,
    turns: usize,
    #[cfg(test)]
    fixture: Mutex<Option<Hook>>,
}
#[cfg(test)]
struct Hook {
    index: usize,
    gate: super::publication::FixturePublicationGate,
    after_publish: bool,
    panic: bool,
}
struct Guard {
    physical: LeasedArc<Physical>,
    index: usize,
    submitted: bool,
}
fn wake(waker: Option<Waker>) {
    if let Some(w) = waker {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| w.wake()));
    }
}
impl Guard {
    fn complete(&self, result: Result<Turn, IoError>) {
        self.physical
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots[self.index]
            .result = Some(result);
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        let (worker, custodian) = {
            let mut state = self
                .physical
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let slot = &mut state.slots[self.index];
            let started = slot.started;
            slot.retired = true;
            if started {
                state.active = state
                    .active
                    .checked_sub(1)
                    .expect("active inventory helper");
            }
            if self.submitted {
                (state.worker.take(), state.custodian.take())
            } else {
                (None, None)
            }
        };
        wake(worker);
        wake(custodian);
    }
}
fn bad(errno: i32) -> IoError {
    IoError::System(std::io::Error::from_raw_os_error(errno))
}
struct Body {
    cursor: Cursor,
    fd: i32,
    first: bool,
}
struct InventoryJob {
    body: Body,
    guard: Guard,
}
impl InventoryJob {
    #[allow(clippy::boxed_local)]
    fn unbox(job: Box<Self>) -> (Body, Guard) {
        let Self { body, guard } = *job;
        (body, guard)
    }
}
fn turn(mut body: Body, physical: &Physical) -> Result<Turn, IoError> {
    verify_root(&physical.root).map_err(IoError::System)?;
    let opened = if body.first {
        // SAFETY: directory FileCore is independently pinned by the custodian.
        let fd = unsafe {
            libc::openat(
                body.fd,
                c".".as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_DIRECTORY,
            )
        };
        if fd < 0 {
            return Err(IoError::System(std::io::Error::last_os_error()));
        }
        // SAFETY: unique actual private cursor; caller installs into precharged core.
        Some(unsafe { std::fs::File::from_raw_fd(fd) })
    } else {
        None
    };
    let fd = opened.as_ref().map_or(body.fd, AsRawFd::as_raw_fd);
    let cursor = &mut body.cursor;
    for _ in 0..8 {
        if cursor.at == cursor.end {
            // SAFETY: fixed backing and pinned private cursor; no shared OFD offset.
            let n = unsafe {
                libc::syscall(
                    libc::SYS_getdents64,
                    fd,
                    cursor.scratch.as_mut_ptr(),
                    SCRATCH,
                )
            };
            if n < 0 {
                return Err(IoError::System(std::io::Error::last_os_error()));
            }
            if n == 0 {
                if cursor.dots != 3 {
                    return Err(bad(libc::EINVAL));
                }
                return Ok(Turn {
                    cursor: body.cursor,
                    opened,
                    done: true,
                });
            }
            if n as usize > SCRATCH {
                return Err(bad(libc::EOVERFLOW));
            }
            cursor.at = 0;
            cursor.end = n as usize;
        }
        if cursor.entries
            == physical.names.table.len() + physical.candidates.map_or(0, |p| p.limit) + 2
        {
            return Err(bad(libc::EOVERFLOW));
        }
        cursor.entries += 1;
        let at = cursor.at;
        if cursor.end - at < 20 {
            return Err(bad(libc::EINVAL));
        }
        let length =
            u16::from_ne_bytes(cursor.scratch[at + 16..at + 18].try_into().unwrap()) as usize;
        if length < 20 || length > cursor.end - at || !length.is_multiple_of(8) {
            return Err(bad(libc::EINVAL));
        }
        let tail = &cursor.scratch[at + 19..at + length];
        let end = tail
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| bad(libc::EINVAL))?;
        let name = &tail[..end];
        if name.is_empty() || name.len() > 255 {
            return Err(bad(libc::EINVAL));
        }
        if name == b"." || name == b".." {
            let bit = if name == b"." { 1 } else { 2 };
            if cursor.dots & bit != 0 {
                return Err(bad(libc::EINVAL));
            }
            cursor.dots |= bit;
        } else {
            let (mut lo, mut hi) = (0, physical.names.table.len());
            let mut found = None;
            for _ in 0..10 {
                if lo == hi {
                    break;
                }
                let mid = lo + (hi - lo) / 2;
                let candidate = physical.names.table[mid];
                match physical.names.bytes[candidate.start..candidate.end].cmp(name) {
                    std::cmp::Ordering::Less => lo = mid + 1,
                    std::cmp::Ordering::Greater => hi = mid,
                    std::cmp::Ordering::Equal => {
                        found = Some(candidate);
                        break;
                    }
                }
            }
            let (pointer, generation) = if let Some(candidate) = found {
                if cursor.mask.contains(candidate.original) {
                    return Err(bad(libc::EINVAL));
                }
                (physical.names.bytes[candidate.start..].as_ptr(), None)
            } else {
                let policy = physical
                    .candidates
                    .ok_or_else(|| bad(libc::ENOTRECOVERABLE))?;
                let generation = checkpoint_generation(name, policy.high_water)?;
                let candidates = cursor.candidates.as_ref().expect("preclaimed candidates");
                if candidates.values.len() == policy.limit {
                    return Err(bad(libc::EOVERFLOW));
                }
                // The dirent's verified terminator remains in this exact pinned scratch.
                (tail.as_ptr(), Some(generation))
            };
            let mut facts = std::mem::MaybeUninit::<libc::stat>::uninit();
            // SAFETY: exact immutable packed NUL-terminated name, pinned cursor.
            if unsafe {
                libc::fstatat(
                    fd,
                    pointer.cast(),
                    facts.as_mut_ptr(),
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            } != 0
            {
                return Err(IoError::System(std::io::Error::last_os_error()));
            }
            // SAFETY: successful preceding syscall initializes stat.
            let facts = unsafe { facts.assume_init() };
            if facts.st_mode & libc::S_IFMT != libc::S_IFREG || facts.st_nlink != 1 {
                return Err(bad(libc::ENOTRECOVERABLE));
            }
            if let Some(generation) = generation {
                cursor
                    .candidates
                    .as_mut()
                    .expect("paid candidates")
                    .values
                    .push(generation);
            } else {
                let index = found.expect("exact known name").original;
                cursor.mask.bits[index / 8] |= 1 << (index % 8);
            }
        }
        cursor.at += length;
    }
    Ok(Turn {
        cursor: body.cursor,
        opened,
        done: false,
    })
}
fn checkpoint_generation(name: &[u8], high_water: u64) -> Result<u64, IoError> {
    if name.len() != 27 || &name[..11] != b"checkpoint-" {
        return Err(bad(libc::ENOTRECOVERABLE));
    }
    let mut generation = 0u64;
    for &byte in &name[11..] {
        let digit = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            _ => return Err(bad(libc::ENOTRECOVERABLE)),
        };
        generation = (generation << 4) | u64::from(digit);
    }
    if generation == 0 || generation > high_water {
        return Err(bad(libc::ENOTRECOVERABLE));
    }
    Ok(generation)
}
impl Dispatchable for InventoryJob {
    fn run(self: Box<Self>) {
        let (body, guard) = Self::unbox(self);
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let result = turn(body, guard.physical.get());
            #[cfg(test)]
            hook(&guard, false);
            guard.complete(result);
            #[cfg(test)]
            hook(&guard, true);
        }));
        if caught.is_err() {
            guard
                .physical
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .slots[guard.index]
                .failed = true;
        }
        drop(guard);
        if let Err(panic) = caught {
            std::panic::resume_unwind(panic);
        }
    }
}
#[cfg(test)]
fn hook(guard: &Guard, after_publish: bool) {
    let fixture = guard
        .physical
        .get()
        .fixture
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|h| {
            if h.index == guard.index && h.after_publish == after_publish {
                Some((h.gate.clone(), h.panic))
            } else {
                None
            }
        });
    if let Some((gate, panic)) = fixture {
        gate.helper_wait().unwrap();
        assert!(!panic, "actual inventory helper body panic");
    }
}
struct Custody {
    directory: DirectoryHandle,
    cursor: Option<FileHandle>,
    job: Job,
    lane: Option<Lane>,
    _box: Lease,
    verification: Option<Lease>,
    candidates: Option<PaidCandidates>,
}
struct PaidGuards {
    values: Vec<Option<Guard>>,
    _credit: Lease,
}
struct Preparing {
    owner: Option<LeasedArc<Owner>>,
}
impl Drop for Preparing {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.take() {
            owner.get().finished.set(true);
            let w = owner
                .get()
                .physical
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .custodian
                .take();
            wake(w);
        }
    }
}
struct Owner {
    io: Rc<IoAdapter>,
    physical: LeasedArc<Physical>,
    custody: RefCell<Option<Custody>>,
    guards: RefCell<PaidGuards>,
    waiter: RefCell<CapacityWaiter>,
    finished: Cell<bool>,
    release: Cell<bool>,
    #[cfg(test)]
    panic_worker: Cell<bool>,
}
enum Output {
    Legacy(TerminalGuard<Result<InventoryMask, IoError>>),
    Manifest(TerminalGuard<Result<ManifestInventoryMask, IoError>>),
    Retained(TerminalGuard<Result<RetainedCheckpointHints, IoError>>),
}
impl Output {
    fn complete(&self, result: Result<ScanResult, IoError>) {
        match self {
            Self::Legacy(g) => finish_interested(
                &g.output,
                result.map(|m| InventoryMask {
                    bits: m.mask.bits[0],
                }),
            ),
            Self::Manifest(g) => finish_interested(&g.output, result.map(|m| m.mask)),
            Self::Retained(g) => finish_interested(
                &g.output,
                result.map(|m| RetainedCheckpointHints {
                    known: m.mask,
                    candidates: m.candidates.expect("retained policy backing"),
                }),
            ),
        }
    }
}
type Inner = Pin<Box<dyn Future<Output = Result<ScanResult, IoError>>>>;
struct Worker {
    owner: LeasedArc<Owner>,
    inner: Option<Inner>,
    output: Output,
}
impl Future for Worker {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        #[cfg(test)]
        assert!(
            !self.owner.get().panic_worker.get(),
            "actual inventory worker panic"
        );
        match self
            .inner
            .as_mut()
            .expect("live inventory worker")
            .as_mut()
            .poll(cx)
        {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.output.complete(result);
                Poll::Ready(Ok(()))
            }
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.owner.get().finished.set(true);
        drop(self.inner.take());
        let w = self
            .owner
            .get()
            .physical
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .custodian
            .take();
        wake(w);
    }
}
fn install(owner: &Owner, opened: std::fs::File) {
    let custody = owner.custody.borrow();
    let handle = custody
        .as_ref()
        .expect("inventory custody")
        .cursor
        .as_ref()
        .expect("private cursor");
    assert!(handle.core.get().fd.borrow().is_none());
    *handle.core.get().fd.borrow_mut() = Some(SharedFd::new(opened));
}
// The accepted worker alone owns this waiter borrow. Its Drop releases the
// inner future before the independently owned custodian can dispose it.
#[allow(clippy::await_holding_refcell_ref)]
async fn run(owner: LeasedArc<Owner>, observer: CloseObservation) -> Result<ScanResult, IoError> {
    let control = owner.get();
    let (lanes, slot) = {
        let custody = control.custody.borrow();
        let job = &custody.as_ref().expect("custody").job;
        (job.adapter.lanes.clone(), job.slot)
    };
    {
        let mut queue = lanes.queue.borrow_mut();
        queue.push_back(slot);
        lanes
            .queued_high_water
            .set(lanes.queued_high_water.get().max(queue.len()));
    }
    let entered = lane(lanes, slot).await;
    control.custody.borrow_mut().as_mut().expect("custody").lane = Some(entered);
    let count = control.physical.get().names.table.len();
    let mut cursor = Cursor {
        scratch: [0; SCRATCH],
        at: 0,
        end: 0,
        entries: 0,
        dots: 0,
        mask: ManifestInventoryMask {
            bits: [0; MASK_BYTES],
            len: count,
        },
        candidates: control
            .custody
            .borrow_mut()
            .as_mut()
            .expect("custody")
            .candidates
            .take(),
    };
    let turns = control.physical.get().state.lock().unwrap().slots.len();
    for index in 0..turns {
        control
            .io
            .ctx
            .validate_assignment(&control.io.ctx.token())
            .map_err(|_| IoError::StaleOwner)?;
        let fd = {
            let custody = control.custody.borrow();
            let custody = custody.as_ref().expect("custody");
            if index == 0 {
                custody.directory.file.fd()?.as_raw_fd()
            } else {
                custody.cursor.as_ref().expect("cursor").fd()?.as_raw_fd()
            }
        };
        let guard = control.guards.borrow_mut().values[index]
            .take()
            .expect("one turn guard");
        let mut job = InventoryJob {
            body: Body {
                cursor,
                fd,
                first: index == 0,
            },
            guard,
        };
        loop {
            control.waiter.borrow_mut().reset();
            job.guard.submitted = true;
            {
                let mut state = control
                    .physical
                    .get()
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !state.slots[index].started {
                    state.slots[index].started = true;
                    state.active += 1;
                }
            }
            match control.io.ctx.file_helpers().dispatch(job) {
                Ok(()) => break,
                Err(compio::driver::DispatchError(mut returned)) => {
                    returned.guard.submitted = false;
                    job = returned;
                    if control.io.ctx.file_helpers().is_closed() {
                        return Err(IoError::Closed);
                    }
                    control
                        .waiter
                        .borrow_mut()
                        .wait()
                        .await
                        .map_err(IoError::System)?;
                }
            }
        }
        let result = poll_fn(|cx| {
            let mut state = control
                .physical
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if state.slots[index].retired {
                if state.slots[index].failed {
                    return Poll::Ready(Err(IoError::TaskFailed));
                }
                Poll::Ready(state.slots[index].result.take().ok_or(IoError::TaskFailed))
            } else {
                state.worker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await??;
        if let Some(opened) = result.opened {
            install(control, opened);
        }
        cursor = result.cursor;
        if result.done {
            // All actual helper work retired; its separate root-probe FD is closed.
            drop(
                control
                    .custody
                    .borrow_mut()
                    .as_mut()
                    .expect("custody")
                    .verification
                    .take(),
            );
            control.release.set(true);
            let w = control
                .physical
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .custodian
                .take();
            wake(w);
            observer.wait().await?;
            // All scanner IO and actual cursor close are terminal. Pure candidate
            // sorting retains its paid Job/backing without blocking FIFO IO.
            let retired_lane = control
                .custody
                .borrow_mut()
                .as_mut()
                .expect("custody")
                .lane
                .take();
            drop(retired_lane); // Wake after the custody borrow has ended.
            if let Some(candidates) = &mut cursor.candidates {
                sort_candidates(candidates).await?;
            }
            return Ok(ScanResult {
                mask: cursor.mask,
                candidates: cursor.candidates,
            });
        }
        yield_owner().await;
    }
    Err(bad(libc::EOVERFLOW))
}
async fn sort_candidates(candidates: &mut PaidCandidates) -> Result<(), IoError> {
    let mut work = 0;
    for index in 1..candidates.values.len() {
        let value = candidates.values[index];
        let mut at = index;
        while at > 0 && candidates.values[at - 1] > value {
            candidates.values[at] = candidates.values[at - 1];
            at -= 1;
            work += 1;
            if work == 16 {
                work = 0;
                yield_owner().await;
            }
        }
        if at > 0 && candidates.values[at - 1] == value {
            return Err(bad(libc::EINVAL));
        }
        candidates.values[at] = value;
        // Charge completed comparisons/outer steps even for already sorted input.
        work += 1;
        if work == 16 {
            work = 0;
            yield_owner().await;
        }
    }
    Ok(())
}
async fn retire(owner: LeasedArc<Owner>) -> Result<(), WorkerError> {
    let control = owner.get();
    poll_fn(|cx| {
        let mut state = control
            .physical
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if (control.finished.get() || control.release.get()) && state.active == 0 {
            Poll::Ready(())
        } else {
            state.custodian = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await;
    // Any first-open result left by worker unwind is installed before tracked close.
    let count = control
        .physical
        .get()
        .state
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .slots
        .len();
    for start in (0..count).step_by(8) {
        for index in start..(start + 8).min(count) {
            let result = {
                let mut state = control
                    .physical
                    .get()
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                state.slots[index].result.take()
            };
            // Paid candidate backing and any result fields dispose outside the
            // physical mutex, including when initializer/worker interest ended.
            if let Some(Ok(mut result)) = result {
                if let Some(file) = result.opened.take() {
                    install(control, file);
                }
                drop(result);
            }
        }
        yield_owner().await;
    }
    drop(
        control
            .custody
            .borrow_mut()
            .as_mut()
            .expect("custody")
            .verification
            .take(),
    );
    let cursor = control
        .custody
        .borrow_mut()
        .as_mut()
        .expect("custody")
        .cursor
        .take();
    drop(cursor);
    poll_fn(|cx| {
        let mut state = control
            .physical
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if control.finished.get() {
            Poll::Ready(())
        } else {
            state.custodian = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await;
    let guard_count = control.guards.borrow().values.len();
    for start in (0..guard_count).step_by(8) {
        for guard in &mut control.guards.borrow_mut().values[start..(start + 8).min(guard_count)] {
            drop(guard.take());
        }
        yield_owner().await;
    }
    loop {
        let left = control.guards.borrow().values.len();
        if left == 0 {
            break;
        }
        control
            .guards
            .borrow_mut()
            .values
            .truncate(left.saturating_sub(8));
        yield_owner().await;
    }
    loop {
        let left = control
            .physical
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .len();
        if left == 0 {
            break;
        }
        control
            .physical
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .truncate(left.saturating_sub(8));
        yield_owner().await;
    }
    drop(control.custody.borrow_mut().take());
    Ok(())
}
async fn yield_owner() {
    let mut first = true;
    poll_fn(|cx| {
        if first {
            first = false;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await
}
fn worker_size() -> usize {
    fn size<F: Future>(_: fn(LeasedArc<Owner>, CloseObservation) -> F) -> usize {
        size_of::<F>()
    }
    size(run) + size_of::<Worker>()
}
fn retire_size() -> usize {
    fn size<F: Future>(_: fn(LeasedArc<Owner>) -> F) -> usize {
        size_of::<F>()
    }
    size(retire)
}
struct Builder {
    io: Rc<IoAdapter>,
    directory: DirectoryHandle,
    cursor: FileHandle,
    observer: CloseObservation,
    job: Job,
    task: TaskPermit,
    names: Names,
    slots: Vec<Slot>,
    slots_credit: Lease,
    box_credit: Lease,
    verification: Lease,
    guards_credit: Lease,
    candidates: Option<PaidCandidates>,
    candidate_policy: Option<CandidatePolicy>,
    turns: usize,
}
impl Builder {
    fn new(
        io: &Rc<IoAdapter>,
        directory: &DirectoryHandle,
        count: usize,
        bytes: usize,
    ) -> Result<Self, IoError> {
        Self::with_candidates(io, directory, count, bytes, None)
    }
    fn with_candidates(
        io: &Rc<IoAdapter>,
        directory: &DirectoryHandle,
        count: usize,
        bytes: usize,
        policy: Option<CandidatePolicy>,
    ) -> Result<Self, IoError> {
        directory.validate(io)?;
        let additional = policy.map_or(0, |p| p.limit);
        if count == 0
            || count > MAX_NAMES
            || additional > MAX_NAMES - count
            || policy.is_some_and(|p| p.high_water == 0 || !(1..=MAX_RETAINED).contains(&p.limit))
        {
            return Err(IoError::Invalid);
        }
        let turns = (count + additional + 2).div_ceil(8) + 1;
        let pool = io.ctx.memory().pool(Pool::Native);
        let candidates = if additional > 0 {
            let credit =
                pool.try_reserve(Capacity::new((additional * size_of::<u64>()) as u64, 1))?;
            Some(PaidCandidates {
                values: Vec::with_capacity(additional),
                _credit: credit,
            })
        } else {
            None
        };
        let path_credit = pool.try_reserve(Capacity::new(bytes as u64, 1))?;
        let table_credit =
            pool.try_reserve(Capacity::new((count * size_of::<Name>()) as u64, 1))?;
        let slots_credit =
            pool.try_reserve(Capacity::new((turns * size_of::<Slot>()) as u64, 1))?;
        let guards_credit = pool.try_reserve(Capacity::new(
            (turns * size_of::<Option<Guard>>()) as u64,
            1,
        ))?;
        let box_credit = pool.try_reserve(Capacity::new(size_of::<InventoryJob>() as u64, 1))?;
        let job = io.reserve_exact(
            (bytes
                + additional * size_of::<u64>()
                + count * size_of::<Name>()
                + turns * size_of::<Slot>()
                + size_of::<InventoryJob>()) as u64,
            false,
            worker_size(),
        )?;
        let task = io.ctx.reserve_task(retire_size())?;
        let verification = io
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        let directory = directory.try_clone()?;
        let cursor = io.unopened_handle(Some(directory.root().try_clone()?))?;
        let control = cursor.core.get().close_control().try_clone()?;
        control.get().claimed.store(true, Ordering::Release);
        let observer = CloseObservation {
            control,
            ctx: io.ctx.clone(),
        };
        let names = Names {
            bytes: Vec::with_capacity(bytes),
            table: Vec::with_capacity(count),
            _bytes: path_credit,
            _table: table_credit,
        };
        let slots = Vec::with_capacity(turns);
        Ok(Self {
            io: io.clone(),
            directory,
            cursor,
            observer,
            job,
            task,
            names,
            slots,
            slots_credit,
            box_credit,
            verification,
            guards_credit,
            candidates,
            candidate_policy: policy,
            turns,
        })
    }
    fn push_slot(&mut self) {
        self.slots.push(Slot {
            started: false,
            retired: false,
            failed: false,
            result: None,
        });
    }
    fn push(&mut self, name: &str, original: usize) {
        let start = self.names.bytes.len();
        self.names.bytes.extend_from_slice(name.as_bytes());
        let end = self.names.bytes.len();
        self.names.bytes.push(0);
        self.names.table.push(Name {
            start,
            end,
            original,
        });
    }
    fn physical(self) -> Result<(LeasedArc<Owner>, CloseObservation, TaskPermit), IoError> {
        let Self {
            io,
            directory,
            cursor,
            observer,
            job,
            task,
            names,
            slots,
            slots_credit,
            box_credit,
            verification,
            guards_credit,
            candidates,
            candidate_policy,
            turns,
        } = self;
        let physical = LeasedArc::try_new(
            io.ctx.memory().pool(Pool::Native),
            Physical {
                names,
                root: directory.root().try_clone()?,
                state: Mutex::new(PhysicalState {
                    active: 0,
                    slots,
                    worker: None,
                    custodian: None,
                }),
                _slots: slots_credit,
                candidates: candidate_policy,
                turns,
                #[cfg(test)]
                fixture: Mutex::new(None),
            },
        )
        .map_err(|(_, e)| e)?;
        let count = physical.get().turns;
        let owner = LeasedArc::try_new(
            io.ctx.memory().pool(Pool::Native),
            Owner {
                io: io.clone(),
                physical,
                custody: RefCell::new(Some(Custody {
                    directory,
                    cursor: Some(cursor),
                    job,
                    lane: None,
                    _box: box_credit,
                    verification: Some(verification),
                    candidates,
                })),
                guards: RefCell::new(PaidGuards {
                    values: Vec::with_capacity(count),
                    _credit: guards_credit,
                }),
                waiter: RefCell::new(io.ctx.file_helpers().capacity_waiter()?),
                finished: Cell::new(false),
                release: Cell::new(false),
                #[cfg(test)]
                panic_worker: Cell::new(false),
            },
        )
        .map_err(|(_, e)| e)?;
        Ok((owner, observer, task))
    }
}
#[cfg(test)]
thread_local! {static INITIALIZED_GUARDS: Cell<usize> = const {Cell::new(0)};}
fn add_guard(owner: &LeasedArc<Owner>, index: usize) -> Result<(), IoError> {
    let physical = owner.get().physical.try_clone()?;
    owner.get().guards.borrow_mut().values.push(Some(Guard {
        physical,
        index,
        submitted: false,
    }));
    #[cfg(test)]
    INITIALIZED_GUARDS.with(|count| count.set(index + 1));
    Ok(())
}
fn start_preparation(owner: LeasedArc<Owner>, task: TaskPermit) -> Result<Preparing, IoError> {
    let custodian = owner.try_clone()?;
    if task.launch(retire(custodian)).is_err() {
        std::process::abort();
    }
    Ok(Preparing { owner: Some(owner) })
}
fn launch(
    mut preparing: Preparing,
    observer: CloseObservation,
    output: Output,
) -> Result<(), IoError> {
    let owner = preparing.owner.as_ref().expect("prepared inventory");
    let inner_owner = owner.try_clone()?;
    let permit = owner
        .get()
        .custody
        .borrow_mut()
        .as_mut()
        .expect("accepted custody")
        .job
        .permit
        .take()
        .expect("worker permit");
    let owner = preparing.owner.take().expect("accepted worker");
    let worker = Worker {
        owner,
        inner: Some(Box::pin(run(inner_owner, observer))),
        output,
    };
    if permit.launch(worker).is_err() {
        std::process::abort();
    }
    Ok(())
}
impl IoAdapter {
    /// Exact hints only. The legacy caller order is retained in its six-bit mask.
    pub fn inventory_directory(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        expected: [&str; 6],
    ) -> Result<Receipt<Result<InventoryMask, IoError>>, IoError> {
        if expected.iter().any(|s| !valid_component(s)) {
            return Err(IoError::Invalid);
        }
        let mut order = [0, 1, 2, 3, 4, 5];
        order.sort_unstable_by_key(|&i| expected[i]);
        if order.windows(2).any(|w| expected[w[0]] == expected[w[1]]) {
            return Err(IoError::Invalid);
        }
        let bytes = expected.iter().map(|s| s.len() + 1).sum();
        let mut builder = Builder::new(self, directory, 6, bytes)?;
        for index in order {
            builder.push(expected[index], index);
        }
        for _ in 0..(6usize + 2).div_ceil(8) + 1 {
            builder.push_slot();
        }
        let (owner, observer, task) = builder.physical()?;
        let preparing = start_preparation(owner, task)?;
        let owner = preparing.owner.as_ref().expect("preparation");
        let count = owner.get().physical.get().state.lock().unwrap().slots.len();
        for index in 0..count {
            add_guard(owner, index)?;
        }
        let OwnedOperation { completion, output } = self.precharge_owned()?;
        launch(
            preparing,
            observer,
            Output::Legacy(TerminalGuard { output }),
        )?;
        Ok(Receipt { completion })
    }
    /// Inspect at most645 strictly byte-sorted exact names. Preflight itself yields
    /// after16 names/reference claims; no contents, import, or recovery authority.
    pub async fn inventory_manifest_directory(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        expected: &[&str],
    ) -> Result<Receipt<Result<ManifestInventoryMask, IoError>>, IoError> {
        let (preparing, observer) = self.prepare_manifest(directory, expected, None).await?;
        let OwnedOperation { completion, output } = self.precharge_owned()?;
        launch(
            preparing,
            observer,
            Output::Manifest(TerminalGuard { output }),
        )?;
        Ok(Receipt { completion })
    }
    /// Discover bounded old-checkpoint names without assigning them authority.
    /// Known names plus candidate allowance must fit the645-name envelope.
    pub async fn discover_retained_checkpoints(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        expected: &[&str],
        high_water: u64,
        candidate_limit: usize,
    ) -> Result<Receipt<Result<RetainedCheckpointHints, IoError>>, IoError> {
        let policy = CandidatePolicy {
            high_water,
            limit: candidate_limit,
        };
        let (preparing, observer) = self
            .prepare_manifest(directory, expected, Some(policy))
            .await?;
        let OwnedOperation { completion, output } = self.precharge_owned()?;
        launch(
            preparing,
            observer,
            Output::Retained(TerminalGuard { output }),
        )?;
        Ok(Receipt { completion })
    }
    async fn prepare_manifest(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        expected: &[&str],
        policy: Option<CandidatePolicy>,
    ) -> Result<(Preparing, CloseObservation), IoError> {
        if expected.is_empty() || expected.len() > MAX_NAMES {
            return Err(IoError::Invalid);
        }
        let mut bytes = 0usize;
        for (index, name) in expected.iter().enumerate() {
            if !valid_component(name)
                || (index > 0 && expected[index - 1].as_bytes() >= name.as_bytes())
            {
                return Err(IoError::Invalid);
            }
            bytes = bytes.checked_add(name.len() + 1).ok_or(IoError::Invalid)?;
            if index % 16 == 15 {
                yield_owner().await;
            }
        }
        let mut builder = Builder::with_candidates(self, directory, expected.len(), bytes, policy)?;
        for (index, name) in expected.iter().enumerate() {
            builder.push(name, index);
            if index % 16 == 15 {
                yield_owner().await;
            }
        }
        let (owner, observer, task) = builder.physical()?;
        let preparing = start_preparation(owner, task)?;
        let owner = preparing.owner.as_ref().expect("preparation");
        let count = owner.get().physical.get().turns;
        for index in 0..count {
            owner
                .get()
                .physical
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .slots
                .push(Slot {
                    started: false,
                    retired: false,
                    failed: false,
                    result: None,
                });
            if index % 8 == 7 {
                yield_owner().await;
            }
        }
        for index in 0..count {
            add_guard(owner, index)?;
            if index % 8 == 7 {
                yield_owner().await;
            }
        }
        Ok((preparing, observer))
    }
}
#[cfg(test)]
#[path = "inventory/retained_tests.rs"]
mod retained_tests;
#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::creation::tests::{Fixture, check};
    const NAMES: [&str; 6] = [
        "segment-1",
        "checkpoint-2",
        "partition.state",
        ".s.tmp",
        ".c.tmp",
        ".p.tmp",
    ];
    fn error(e: impl ToString) -> WorkerError {
        WorkerError(e.to_string())
    }
    fn scan(path: &std::path::Path, accept: bool, bits: u8) {
        check(path, 1, 7, 1, move |_, io, root, _, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let directory = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            // Each invocation has its own cursor, including repeated complete scans.
            for _ in 0..2 {
                let r = io.inventory_directory(&directory, NAMES).map_err(error)?;
                let result = r.wait().map_err(error)?.await.map_err(error)?;
                if accept {
                    assert_eq!(result.map_err(error)?.bits(), bits);
                } else {
                    assert!(result.is_err());
                }
            }
            Ok(())
        });
    }
    #[test]
    fn empty_and_exact_six_entry_inventories_use_independent_cursors() {
        let fixture = Fixture::new();
        scan(&fixture.0, true, 0);
        for name in NAMES {
            std::fs::write(fixture.0.join(name), b"literal").unwrap();
        }
        scan(&fixture.0, true, 0b111111);
    }
    #[test]
    fn maximum_length_components_fit_the_fixed_dirent_scratch() {
        let fixture = Fixture::new();
        let names: [String; 6] = std::array::from_fn(|i| format!("{i}{}", "x".repeat(254)));
        for name in &names {
            std::fs::write(fixture.0.join(name), b"literal").unwrap();
        }
        check(&fixture.0, 1, 7, 1, move |_, io, root, _, _| {
            let names = names.clone();
            async move {
                let r = io.root_directory(&root).map_err(error)?;
                let directory = r
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(r);
                let r = io
                    .inventory_directory(&directory, names.each_ref().map(String::as_str))
                    .map_err(error)?;
                let result = r
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                assert_eq!(result.bits(), 0b111111);
                assert_eq!(result.count(), 6);
                Ok(())
            }
        });
    }
    #[test]
    fn unknown_and_overfull_namespace_refuse_without_changes() {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("unexpected"), b"foreign").unwrap();
        scan(&fixture.0, false, 0);
        for name in NAMES {
            std::fs::write(fixture.0.join(name), b"literal").unwrap();
        }
        scan(&fixture.0, false, 0);
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 7);
        assert_eq!(
            std::fs::read(fixture.0.join("unexpected")).unwrap(),
            b"foreign"
        );
    }
    #[test]
    fn symlink_directory_and_multiple_links_are_not_regular_inventory() {
        let fixture = Fixture::new();
        std::os::unix::fs::symlink("missing", fixture.0.join(NAMES[0])).unwrap();
        scan(&fixture.0, false, 0);
        std::fs::remove_file(fixture.0.join(NAMES[0])).unwrap();
        std::fs::create_dir(fixture.0.join(NAMES[0])).unwrap();
        scan(&fixture.0, false, 0);
        std::fs::remove_dir(fixture.0.join(NAMES[0])).unwrap();
        std::fs::write(fixture.0.join(NAMES[0]), b"literal").unwrap();
        std::fs::hard_link(fixture.0.join(NAMES[0]), fixture.0.join(NAMES[1])).unwrap();
        scan(&fixture.0, false, 0);
    }
    #[test]
    fn invalid_expected_names_and_descriptor_pressure_refuse_before_dispatch() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let directory = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            assert!(matches!(
                io.inventory_directory(&directory, ["same"; 6]),
                Err(IoError::Invalid)
            ));
            let mut names = NAMES;
            names[0] = "../escape";
            assert!(matches!(
                io.inventory_directory(&directory, names),
                Err(IoError::Invalid)
            ));
            let too_long = "x".repeat(256);
            names[0] = &too_long;
            assert!(matches!(
                io.inventory_directory(&directory, names),
                Err(IoError::Invalid)
            ));
            let descriptors = ctx.counts().budget(Count::FileDescriptors);
            let pressure = descriptors
                .try_reserve(Capacity::new(
                    0,
                    descriptors.limit().items - descriptors.used().items,
                ))
                .unwrap();
            assert!(matches!(
                io.inventory_directory(&directory, NAMES),
                Err(IoError::Admission(_))
            ));
            drop(pressure);
            Ok(())
        });
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
    }
}
#[cfg(test)]
mod manifest_tests {
    use super::*;
    use crate::storage::creation::tests::{Fixture, check};
    fn error(e: impl ToString) -> WorkerError {
        WorkerError(e.to_string())
    }
    #[test]
    fn maximum_table_preserves_partial_dirents_and_independent_cursor_and_close() {
        let fixture = Fixture::new();
        let names: Vec<String> = (0..MAX_NAMES)
            .map(|i| format!("{i:04}-{}", "x".repeat(if i % 2 == 0 { 230 } else { 1 })))
            .collect();
        for name in &names {
            std::fs::write(fixture.0.join(name), b"literal").unwrap();
        }
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, _, _| {
            let names = names.clone();
            async move {
                let r = io.root_directory(&root).map_err(error)?;
                let directory = r
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(r);
                let expected: Vec<&str> = names.iter().map(String::as_str).collect();
                for _ in 0..2 {
                    let before = ctx.counts().budget(Count::FileDescriptors).used();
                    let r = io
                        .inventory_manifest_directory(&directory, &expected)
                        .await
                        .map_err(error)?;
                    let mask = r
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    assert_eq!(mask.len(), 645);
                    assert_eq!(mask.count(), 645);
                    assert!((0..645).all(|i| mask.contains(i)));
                    assert!(!mask.contains(645));
                    // The private cursor actually closes before a successful mask.
                    assert_eq!(ctx.counts().budget(Count::FileDescriptors).used(), before);
                    drop(r);
                    for _ in 0..64 {
                        ctx.reap_bounded().map_err(error)?;
                        yield_owner().await;
                    }
                }
                Ok(())
            }
        });
    }
    #[test]
    fn concrete_manifest_preflight_ledger_retires_without_opening() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let directory = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            for _ in 0..64 {
                ctx.reap_bounded().map_err(error)?;
                yield_owner().await;
            }
            for count in [6, MAX_NAMES] {
                let baseline = ctx.memory().pool(Pool::Native).used();
                let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
                let mut builder = Builder::new(&io, &directory, count, count * 6).map_err(error)?;
                for index in 0..count {
                    builder.push(&format!("n{index:04}"), index);
                    if index % 16 == 15 {
                        yield_owner().await;
                    }
                }
                let (owner, observer, task) = builder.physical().map_err(error)?;
                let preparing = start_preparation(owner, task).map_err(error)?;
                let owner = preparing.owner.as_ref().unwrap();
                let turns = (count + 2).div_ceil(8) + 1;
                for index in 0..turns {
                    owner
                        .get()
                        .physical
                        .get()
                        .state
                        .lock()
                        .unwrap()
                        .slots
                        .push(Slot {
                            started: false,
                            retired: false,
                            failed: false,
                            result: None,
                        });
                    add_guard(owner, index).map_err(error)?;
                    if index % 8 == 7 {
                        yield_owner().await;
                    }
                }
                let operation = io
                    .precharge_owned::<Result<ManifestInventoryMask, IoError>>()
                    .map_err(error)?;
                let inner_owner = owner.try_clone().map_err(error)?;
                let used = ctx.memory().pool(Pool::Native).used();
                eprintln!(
                    "manifest ledger count={count} turns={turns} Native_bytes={} Native_items={} FD_items={} packed={} table={} slots={} guard_backing={} helper_box={} worker_frames={} custodian_frame={} Physical={} Owner={} mask={}",
                    used.bytes - baseline.bytes,
                    used.items - baseline.items,
                    ctx.counts().budget(Count::FileDescriptors).used().items - descriptors.items,
                    count * 6,
                    count * size_of::<Name>(),
                    turns * size_of::<Slot>(),
                    turns * size_of::<Option<Guard>>(),
                    size_of::<InventoryJob>(),
                    worker_size(),
                    retire_size(),
                    size_of::<Physical>(),
                    size_of::<Owner>(),
                    size_of::<ManifestInventoryMask>()
                );
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used().items - descriptors.items,
                    2
                );
                assert_eq!(turns, if count == 6 { 2 } else { 82 });
                assert_eq!(owner.get().guards.borrow().values.len(), turns);
                drop(inner_owner);
                drop(operation);
                drop(observer);
                drop(preparing);
                for _ in 0..128 {
                    ctx.reap_bounded().map_err(error)?;
                    yield_owner().await;
                }
                assert_eq!(ctx.memory().pool(Pool::Native).used(), baseline);
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used(),
                    descriptors
                );
            }
            Ok(())
        });
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
    }
    #[test]
    fn duplicate_saved_dirent_fixture_fails_in_actual_shared_helper() {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("a"), b"literal").unwrap();
        check(&fixture.0, 1, 7, 1, |_, io, root, _, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let directory = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let mut builder = Builder::new(&io, &directory, 2, 4).map_err(error)?;
            builder.push("a", 0);
            builder.push("b", 1);
            builder.push_slot();
            let (owner, observer, task) = builder.physical().map_err(error)?;
            let preparing = start_preparation(owner, task).map_err(error)?;
            let owner = preparing.owner.as_ref().unwrap();
            add_guard(owner, 0).map_err(error)?;
            let mut cursor = Cursor {
                scratch: [0; SCRATCH],
                at: 0,
                end: 48,
                entries: 0,
                dots: 0,
                mask: ManifestInventoryMask {
                    bits: [0; MASK_BYTES],
                    len: 2,
                },
                candidates: None,
            };
            // Synthetic saved Linux dirent bytes, not a claim that getdents emitted duplicates.
            // The authoritative helper still performs real rooted fstatat for the first entry.
            for at in [0, 24] {
                cursor.scratch[at + 16..at + 18].copy_from_slice(&24u16.to_ne_bytes());
                cursor.scratch[at + 19] = b'a';
            }
            let fd = directory
                .file
                .core
                .get()
                .fd
                .borrow()
                .as_ref()
                .unwrap()
                .as_raw_fd();
            let mut guard = owner.get().guards.borrow_mut().values[0].take().unwrap();
            guard.submitted = true;
            {
                let mut state = owner.get().physical.get().state.lock().unwrap();
                state.slots[0].started = true;
                state.active = 1;
            }
            let job = InventoryJob {
                body: Body {
                    cursor,
                    fd,
                    first: false,
                },
                guard,
            };
            assert!(io.ctx.file_helpers().dispatch(job).is_ok());
            let result = poll_fn(|cx| {
                let mut state = owner.get().physical.get().state.lock().unwrap();
                if state.slots[0].retired {
                    Poll::Ready(state.slots[0].result.take().unwrap())
                } else {
                    state.worker = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await;
            assert!(
                matches!(result, Err(IoError::System(e)) if e.raw_os_error() == Some(libc::EINVAL))
            );
            drop(observer);
            drop(preparing);
            Ok(())
        });
        assert_eq!(std::fs::read(fixture.0.join("a")).unwrap(), b"literal");
    }
    #[test]
    fn manifest_preflight_refuses_unsorted_duplicate_oversized_and_pressure_before_open() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let directory = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let before = ctx.counts().budget(Count::FileDescriptors).used();
            for expected in [
                &["b", "a"][..],
                &["a", "a"][..],
                &["../escape"][..],
                &[][..],
            ] {
                assert!(matches!(
                    io.inventory_manifest_directory(&directory, expected).await,
                    Err(IoError::Invalid)
                ));
            }
            let long = "x".repeat(256);
            assert!(matches!(
                io.inventory_manifest_directory(&directory, &[&long]).await,
                Err(IoError::Invalid)
            ));
            let oversized = vec!["a"; 646];
            assert!(matches!(
                io.inventory_manifest_directory(&directory, &oversized)
                    .await,
                Err(IoError::Invalid)
            ));
            let descriptors = ctx.counts().budget(Count::FileDescriptors);
            let used = descriptors.used();
            let limit = descriptors.limit();
            let pressure = descriptors
                .try_reserve(Capacity::new(0, limit.items - used.items))
                .unwrap();
            assert!(matches!(
                io.inventory_manifest_directory(&directory, &["a"]).await,
                Err(IoError::Admission(_))
            ));
            drop(pressure);
            assert_eq!(ctx.counts().budget(Count::FileDescriptors).used(), before);
            Ok(())
        });
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
    }
    #[test]
    fn manifest_foreign_names_fail_closed_and_legacy_mask_retains_original_order() {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("b"), b"original").unwrap();
        check(&fixture.0, 1, 7, 1, |_, io, root, _, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let directory = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let r = io
                .inventory_directory(&directory, ["z", "b", "a", "x", "m", "q"])
                .map_err(error)?;
            assert_eq!(
                r.wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?
                    .bits(),
                2
            );
            drop(r);
            let r = io
                .inventory_manifest_directory(&directory, &["a"])
                .await
                .map_err(error)?;
            assert!(r.wait().map_err(error)?.await.map_err(error)?.is_err());
            Ok(())
        });
        assert_eq!(std::fs::read(fixture.0.join("b")).unwrap(), b"original");
    }
}
#[cfg(test)]
mod abandonment_tests {
    use super::*;
    use crate::storage::creation::tests::{Fixture, check};
    fn error(e: impl ToString) -> WorkerError {
        WorkerError(e.to_string())
    }
    #[test]
    fn actual_partial_initializer_pressure_and_drop_retire_bounded_without_opening() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let directory = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            for _ in 0..64 {
                ctx.reap_bounded().map_err(error)?;
                yield_owner().await;
            }
            let baseline = ctx.memory().pool(Pool::Native).used();
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            let names: Vec<String> = (0..645).map(|i| format!("n{i:04}")).collect();
            let expected: Vec<&str> = names.iter().map(String::as_str).collect();
            for pressure_failure in [false, true] {
                INITIALIZED_GUARDS.with(|count| count.set(0));
                let mut future = Box::pin(io.inventory_manifest_directory(&directory, &expected));
                poll_fn(|cx| {
                    {
                        assert!(
                            future.as_mut().poll(cx).is_pending(),
                            "initializer completed before partial-ref boundary"
                        );
                        if INITIALIZED_GUARDS.with(Cell::get) >= 64 {
                            return Poll::Ready(());
                        }
                        // One future poll per owner turn, even when its waker is ready.
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await;
                assert_eq!(INITIALIZED_GUARDS.with(Cell::get), 64);
                let pool = ctx.memory().pool(Pool::Native);
                let used = pool.used();
                let limit = pool.limit();
                let pressure = pool
                    .try_reserve(Capacity::new(
                        limit.bytes - used.bytes,
                        limit.items - used.items,
                    ))
                    .unwrap();
                if pressure_failure {
                    let result = poll_fn(|cx| future.as_mut().poll(cx)).await;
                    assert!(matches!(result, Err(IoError::Admission(_))));
                }
                drop(future);
                for _ in 0..128 {
                    ctx.reap_bounded().map_err(error)?;
                    yield_owner().await;
                }
                drop(pressure);
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used(),
                    descriptors
                );
                assert_eq!(ctx.memory().pool(Pool::Native).used(), baseline);
            }
            Ok(())
        });
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
    }
}
#[cfg(test)]
mod custody_tests {
    use super::super::publication::{
        FixturePublicationGate,
        tests::{Fixture, directory, error},
    };
    use super::*;
    use crate::{
        config::BrokerConfig,
        runtime::Foundation,
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    const NAMES: [&str; 16] = [
        "n00", "n01", "n02", "n03", "n04", "n05", "n06", "n07", "n08", "n09", "n10", "n11", "n12",
        "n13", "n14", "n15",
    ];
    type PreparedFixture = (
        LeasedArc<Owner>,
        Receipt<Result<ManifestInventoryMask, IoError>>,
    );
    fn prepare(
        io: &Rc<IoAdapter>,
        directory: &DirectoryHandle,
        hook: Hook,
    ) -> Result<PreparedFixture, IoError> {
        let mut builder = Builder::new(io, directory, 16, NAMES.iter().map(|s| s.len() + 1).sum())?;
        for (i, name) in NAMES.iter().enumerate() {
            builder.push(name, i);
        }
        for _ in 0..(16usize + 2).div_ceil(8) + 1 {
            builder.push_slot();
        }
        let (owner, observer, task) = builder.physical()?;
        *owner.get().physical.get().fixture.lock().unwrap() = Some(hook);
        let preparing = start_preparation(owner, task)?;
        let owner = preparing.owner.as_ref().unwrap();
        let count = owner.get().physical.get().state.lock().unwrap().slots.len();
        for i in 0..count {
            add_guard(owner, i)?;
        }
        let evidence = owner.try_clone()?;
        let OwnedOperation { completion, output } = io.precharge_owned()?;
        launch(
            preparing,
            observer,
            Output::Manifest(TerminalGuard { output }),
        )?;
        Ok((evidence, Receipt { completion }))
    }
    // mode0: actualClosing/fullNative; mode1: detached receipt; mode2: owner
    // panic with unconsumed first-open result; mode3/4: actual helper body panic.
    fn qualify(mode: u8) {
        let fixture = Fixture::new();
        for name in NAMES {
            std::fs::write(fixture.0.join(name), b"original").unwrap();
        }
        let path = fixture.0.clone();
        let gate = FixturePublicationGate::new();
        let worker_gate = gate.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let config = BrokerConfig {
            shards: 1,
            ..Default::default()
        }
        .validate()
        .unwrap();
        let options = WorkerOptions {
            driver: if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
                DriverMode::Native
            } else {
                DriverMode::Polling
            },
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap();
        let mut foundation = Foundation::start(options, move |ctx| {
            let path = path.clone();
            let gate = worker_gate.clone();
            let tx = tx.clone();
            async move {
                let (root, io, dir) = directory(&ctx, &path).await?;
                let (owner, mut receipt) = prepare(
                    &io,
                    &dir,
                    Hook {
                        index: if mode == 4 { 1 } else { 0 },
                        gate: gate.clone(),
                        after_publish: mode == 2,
                        panic: mode >= 3,
                    },
                )
                .map_err(error)?;
                gate.wait_entered().await;
                let before = ctx.counts().budget(Count::FileDescriptors).used();
                let paths = owner.get().physical.get().names._bytes.charge();
                assert!(paths.bytes > 0);
                poll_fn(|cx| {
                    assert!(receipt.poll_owned(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                if mode == 2 {
                    owner.get().panic_worker.set(true);
                    let w = owner
                        .get()
                        .physical
                        .get()
                        .state
                        .lock()
                        .unwrap()
                        .worker
                        .take();
                    wake(w);
                    let failed = poll_fn(|cx| receipt.poll_owned(cx)).await;
                    assert!(matches!(failed, Err(IoError::TaskFailed)));
                    // Unconsumed opened File remains funded until helper retirement.
                    assert!(
                        owner.get().physical.get().state.lock().unwrap().slots[0]
                            .result
                            .is_some()
                    );
                    assert_eq!(owner.get().physical.get().names._bytes.charge(), paths);
                    assert_eq!(ctx.counts().budget(Count::FileDescriptors).used(), before);
                    gate.release();
                } else if mode == 1 {
                    drop(receipt);
                    assert_eq!(ctx.counts().budget(Count::FileDescriptors).used(), before);
                    gate.release();
                } else if mode == 0 {
                    let pool = ctx.memory().pool(Pool::Native);
                    let used = pool.used();
                    let limit = pool.limit();
                    let pressure = pool
                        .try_reserve(Capacity::new(
                            limit.bytes - used.bytes,
                            limit.items - used.items,
                        ))
                        .unwrap();
                    tx.try_send(()).map_err(error)?;
                    ctx.stop()?.await;
                    assert!(ctx.is_closing());
                    let mask = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    assert_eq!(mask.count(), 16);
                    assert_eq!(
                        ctx.counts().budget(Count::FileDescriptors).used().items,
                        before.items - 2
                    );
                    drop((mask, pressure, receipt));
                } else {
                    gate.release();
                    let result = receipt.wait().map_err(error)?.await.map_err(error)?;
                    assert!(matches!(result, Err(IoError::TaskFailed)));
                    drop(receipt);
                }
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while owner.get().custody.borrow().is_some()
                    || ctx.counts().budget(Count::FileDescriptors).used().items > before.items - 2
                {
                    assert!(std::time::Instant::now() < deadline);
                    yield_owner().await;
                }
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used().items,
                    before.items - 2
                );
                drop((owner, dir, io, root));
                if mode != 0 {
                    tx.try_send(()).map_err(error)?;
                }
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        if mode == 0 {
            foundation.close();
            gate.release();
        }
        let report = foundation
            .drain(std::time::Duration::from_secs(10))
            .unwrap();
        if mode == 2 {
            assert!(
                report
                    .failure
                    .as_ref()
                    .is_some_and(|e| e.to_string().contains("local task panicked")),
                "{:?}",
                report.failure
            );
        } else if mode >= 3 {
            assert!(
                report.failure.as_ref().is_some_and(
                    |e| e.to_string() == "file helper job panicked; completion may be unknown"
                ),
                "{:?}",
                report.failure
            );
        } else {
            assert!(report.failure.is_none(), "{:?}", report.failure);
        }
        for pool in Pool::ALL {
            assert_eq!(
                foundation.memory().pool(pool).used(),
                Capacity::ZERO,
                "{pool:?}"
            );
        }
        for count in Count::ALL {
            assert_eq!(
                foundation.counts().budget(count).used(),
                Capacity::ZERO,
                "{count:?}"
            );
        }
        for name in NAMES {
            assert_eq!(std::fs::read(fixture.0.join(name)).unwrap(), b"original");
        }
    }
    #[test]
    fn accepted_scanner_closes_cursor_during_actual_closing_and_full_native() {
        qualify(0);
    }
    #[test]
    fn detached_interest_keeps_private_cursor_paths_and_helper_retirement() {
        qualify(1);
    }
    #[test]
    fn owner_panic_installs_unconsumed_first_open_before_tracked_close() {
        qualify(2);
    }
    #[test]
    fn actual_first_helper_panic_closes_uninstalled_cursor_without_mask_success() {
        qualify(3);
    }
    #[test]
    fn actual_later_helper_panic_closes_installed_cursor_without_mask_success() {
        qualify(4);
    }
}
