//! Fresh-process accounting custody only, never source/resume/write authority.
use super::{
    AdmissionScope, PartitionOwner, StorageError, segment_inventory::StoredFile,
    snapshot_inspection::QualifiedSnapshot,
};
use crate::{
    buffer::try_fixed_slots,
    disk::DiskClass,
    io::{FileHandle, FileMetadata, IoAdapter, IoError, publication::DirectoryHandle},
    resources::{Capacity, Lease, Pool},
    runtime::WorkerError,
    shared::LeasedArc,
};
use std::{
    cell::{Cell, RefCell},
    future::{Future, poll_fn},
    mem::{size_of, size_of_val},
    pin::Pin,
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll, Waker},
};
const MAX: usize = 645;
static NEXT: AtomicU64 = AtomicU64::new(1);
#[derive(Debug)]
pub(crate) enum ImportError {
    Owner(StorageError),
    Io(IoError),
    Pressure,
    Invalid,
    Failed,
}
pub(crate) struct ImportRefusal {
    pub(crate) owner: PartitionOwner,
    pub(crate) error: ImportError,
}
#[derive(Clone, Copy)]
pub(crate) struct ImportSelection<'a> {
    pub(crate) name: &'a str,
    pub(crate) class: DiskClass,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ImportedKey {
    custody: u64,
    index: usize,
}
struct Entry {
    name: [u8; 255],
    len: u8,
    class: DiskClass,
    metadata: Option<FileMetadata>,
    unresolved: Option<FileHandle>,
    stored: Option<StoredFile>,
}
impl Entry {
    fn new(name: &str, class: DiskClass) -> Self {
        let mut bytes = [0; 255];
        bytes[..name.len()].copy_from_slice(name.as_bytes());
        Self {
            name: bytes,
            len: name.len() as u8,
            class,
            metadata: None,
            unresolved: None,
            stored: None,
        }
    }
    fn name(&self) -> &str {
        std::str::from_utf8(&self.name[..self.len as usize]).expect("copied validated UTF8")
    }
}
struct Backing {
    entries: Vec<Entry>,
    _credit: Lease,
}
struct Payload {
    backing: Backing,
    _owner: PartitionOwner,
    _directory: DirectoryHandle,
    _scope: AdmissionScope,
}
struct Retirement {
    delivered: Cell<bool>,
    payload: RefCell<Option<Payload>>,
    waiter: RefCell<Option<Waker>>,
}
impl Retirement {
    fn deliver(&self, payload: Payload) {
        assert!(!self.delivered.replace(true));
        *self.payload.borrow_mut() = Some(payload);
        let wake = self.waiter.borrow_mut().take();
        if let Some(w) = wake {
            w.wake();
        }
    }
}
async fn turn() {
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
    .await;
}
async fn retire(control: LeasedArc<Retirement>) -> Result<(), WorkerError> {
    let payload = poll_fn(|cx| {
        if control.get().delivered.get() {
            Poll::Ready(control.get().payload.borrow_mut().take())
        } else {
            *control.get().waiter.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await;
    if let Some(mut payload) = payload {
        while !payload.backing.entries.is_empty() {
            for _ in 0..8 {
                if payload.backing.entries.pop().is_none() {
                    break;
                }
            }
            turn().await;
        }
        drop(payload);
    }
    Ok(())
}
pub(crate) struct ReconciliationCustody {
    owner: Option<PartitionOwner>,
    directory: Option<DirectoryHandle>,
    scope: Option<AdmissionScope>,
    backing: Option<Backing>,
    retirement: LeasedArc<Retirement>,
    io: Rc<IoAdapter>,
    nonce: u64,
    next: usize,
    sealed: bool,
    failed: bool,
}
impl Drop for ReconciliationCustody {
    fn drop(&mut self) {
        self.retirement.get().deliver(Payload {
            backing: self.backing.take().expect("owned backing"),
            _owner: self.owner.take().expect("owned owner"),
            _directory: self.directory.take().expect("owned directory"),
            _scope: self.scope.take().expect("owned scope"),
        });
    }
}
impl ReconciliationCustody {
    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare(
        owner: PartitionOwner,
        io: Rc<IoAdapter>,
        directory: &DirectoryHandle,
        capacity: usize,
    ) -> Result<Self, ImportRefusal> {
        let result = (|| {
            owner.verify_storage().map_err(ImportError::Owner)?;
            if !(1..=MAX).contains(&capacity)
                || directory.root_identity() != owner.root().identity()
            {
                return Err(ImportError::Invalid);
            }
            let ctx = owner.context();
            // Fixed initialization/probe/retirement quanta are a closed profile,
            // shared with the source-replay pipeline, never a budget waiver.
            if ctx.config().raw().limits.cooperative_bytes < 65_536
                || ctx.config().raw().limits.cooperative_records < 128
            {
                return Err(ImportError::Invalid);
            }
            let bytes = capacity
                .checked_mul(size_of::<Entry>())
                .and_then(|n| {
                    n.checked_add(
                        size_of::<Self>()
                            + size_of::<Backing>()
                            + size_of::<Payload>()
                            + size_of::<ImportRefusal>(),
                    )
                })
                .ok_or(ImportError::Invalid)?;
            let credit = ctx
                .memory()
                .pool(Pool::Checkpoint)
                .try_reserve(Capacity::new(bytes as u64, 1))
                .map_err(|_| ImportError::Pressure)?;
            let directory = directory.try_clone().map_err(ImportError::Io)?;
            let scope = owner.admit_storage(0).map_err(ImportError::Owner)?;
            let control = LeasedArc::try_new(
                ctx.memory().pool(Pool::Checkpoint),
                Retirement {
                    delivered: Cell::new(false),
                    payload: RefCell::new(None),
                    waiter: RefCell::new(None),
                },
            )
            .map_err(|_| ImportError::Pressure)?;
            let task_control = control.try_clone().map_err(|_| ImportError::Pressure)?;
            let future = retire(task_control);
            let permit = ctx
                .reserve_task(size_of_val(&future))
                .map_err(|_| ImportError::Pressure)?;
            let (entries, credit) =
                try_fixed_slots(capacity, credit).map_err(|_| ImportError::Pressure)?;
            let mut backing = Backing {
                entries,
                _credit: credit,
            };
            backing
                .entries
                .push(Entry::new("partition.state", DiskClass::Checkpoint));
            let nonce = NEXT
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .map_err(|_| ImportError::Invalid)?;
            // No yield or open before fallible launch. On refusal, one state cell
            // owns no descriptor/ledger, so synchronous rollback is bounded.
            if let Err((future, _permit, _error)) = permit.launch(future) {
                drop(future);
                return Err(ImportError::Pressure);
            }
            Ok((directory, scope, backing, control, nonce))
        })();
        match result {
            Ok((directory, scope, backing, retirement, nonce)) => Ok(Self {
                owner: Some(owner),
                directory: Some(directory),
                scope: Some(scope),
                backing: Some(backing),
                retirement,
                io,
                nonce,
                next: 0,
                sealed: false,
                failed: false,
            }),
            Err(error) => Err(ImportRefusal { owner, error }),
        }
    }
    pub(crate) fn owner(&self) -> &PartitionOwner {
        self.owner.as_ref().expect("live custody")
    }
    pub(crate) fn directory(&self) -> &DirectoryHandle {
        self.directory.as_ref().expect("live custody")
    }
    fn entries(&self) -> &[Entry] {
        &self.backing.as_ref().expect("live backing").entries
    }
    fn entries_mut(&mut self) -> &mut Vec<Entry> {
        &mut self.backing.as_mut().expect("live backing").entries
    }
    pub(crate) fn state_key(&self) -> Option<ImportedKey> {
        self.entries()[0].stored.as_ref().map(|_| ImportedKey {
            custody: self.nonce,
            index: 0,
        })
    }
    pub(crate) fn file(&self, key: ImportedKey) -> Option<&StoredFile> {
        if key.custody != self.nonce {
            return None;
        }
        self.entries().get(key.index)?.stored.as_ref()
    }
    pub(crate) fn metadata(&self, key: ImportedKey) -> Option<FileMetadata> {
        self.file(key)?;
        self.entries()[key.index].metadata
    }
    pub(crate) fn accounted(&self) -> bool {
        !self.failed && self.sealed && self.next == self.entries().len()
    }
    pub(crate) fn imported(&self) -> usize {
        self.next
    }
    pub(crate) fn set_remaining_selection<'a>(
        &'a mut self,
        snapshot: &QualifiedSnapshot,
        selection: &'a [ImportSelection<'a>],
    ) -> Result<impl Future<Output = Result<(), ImportError>> + use<'a>, ImportError> {
        if self.failed
            || self.sealed
            || self.next != 1
            || selection.len() > self.backing.as_ref().expect("live").entries.capacity() - 1
        {
            return Err(ImportError::Invalid);
        }
        snapshot
            .validate(self.owner())
            .map_err(|_| ImportError::Invalid)?;
        let state = self.entries()[0]
            .stored
            .as_ref()
            .ok_or(ImportError::Invalid)?;
        if snapshot.header().kind != crate::codec::envelope::SnapshotKind::State
            || !snapshot.matches_file(state.file())
            || Some(snapshot.metadata()) != self.entries()[0].metadata
        {
            return Err(ImportError::Invalid);
        }
        let pool = self
            .owner()
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .clone();
        let work = self.select(selection);
        paid(&pool, work)
    }
    async fn select(&mut self, selection: &[ImportSelection<'_>]) -> Result<(), ImportError> {
        self.failed = true;
        self.scope
            .as_ref()
            .expect("live scope")
            .validate_accepted(self.owner().context())
            .map_err(|_| ImportError::Failed)?;
        let mut previous: Option<&str> = None;
        for chunk in selection.chunks(16) {
            for item in chunk {
                if !valid(item.name)
                    || item.name == "partition.state"
                    || previous.is_some_and(|p| p.as_bytes() >= item.name.as_bytes())
                {
                    return Err(ImportError::Invalid);
                }
                self.entries_mut().push(Entry::new(item.name, item.class));
                previous = Some(item.name);
            }
            turn().await;
        }
        self.scope
            .as_ref()
            .expect("live scope")
            .validate_accepted(self.owner().context())
            .map_err(|_| ImportError::Failed)?;
        self.sealed = true;
        self.failed = false;
        Ok(())
    }
    pub(crate) fn import_next(
        &mut self,
    ) -> Result<impl Future<Output = Result<ImportedKey, ImportError>> + '_, ImportError> {
        if self.failed || self.next >= self.entries().len() {
            return Err(ImportError::Failed);
        }
        let pool = self
            .owner()
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .clone();
        let work = self.import();
        paid(&pool, work)
    }
    async fn import(&mut self) -> Result<ImportedKey, ImportError> {
        self.failed = true;
        self.owner().verify_storage().map_err(ImportError::Owner)?;
        let index = self.next;
        let receipt = self
            .io
            .open_directory_file(self.directory(), self.entries()[index].name())
            .map_err(ImportError::Io)?;
        let file = receipt
            .wait()
            .map_err(ImportError::Io)?
            .await
            .map_err(ImportError::Io)?
            .map_err(ImportError::Io)?;
        receipt
            .validate_owner(self.owner().context())
            .map_err(ImportError::Io)?;
        drop(receipt);
        self.entries_mut()[index].unresolved = Some(file);
        let receipt = self
            .io
            .file_metadata(self.entries()[index].unresolved.as_ref().expect("opened"))
            .map_err(ImportError::Io)?;
        let metadata = receipt
            .wait()
            .map_err(ImportError::Io)?
            .await
            .map_err(ImportError::Io)?
            .map_err(ImportError::Io)?;
        receipt
            .validate_owner(self.owner().context())
            .map_err(ImportError::Io)?;
        drop(receipt);
        self.entries_mut()[index].metadata = Some(metadata);
        if metadata.links != 1 {
            return Err(ImportError::Invalid);
        }
        for begin in (0..index).step_by(16) {
            for earlier in &self.entries()[begin..(begin + 16).min(index)] {
                if earlier
                    .metadata
                    .is_some_and(|m| m.device == metadata.device && m.inode == metadata.inode)
                {
                    return Err(ImportError::Invalid);
                }
            }
            turn().await;
        }
        self.scope
            .as_ref()
            .expect("live scope")
            .validate_accepted(self.owner().context())
            .map_err(|_| ImportError::Failed)?;
        let identity = self.entries()[index]
            .unresolved
            .as_ref()
            .expect("opened")
            .identity()
            .map_err(ImportError::Io)?;
        identity
            .validate_owner(self.owner().context())
            .map_err(ImportError::Io)?;
        let pending = self
            .owner()
            .context()
            .disk()
            .try_preclaim_object(self.entries()[index].class, metadata.length)
            .map_err(|_| ImportError::Pressure)?;
        let disk = pending.bind_file_identity(identity).retain();
        let file = self.entries_mut()[index].unresolved.take().expect("opened");
        self.entries_mut()[index].stored = Some(StoredFile::bound(file, disk));
        self.next += 1;
        self.failed = false;
        Ok(ImportedKey {
            custody: self.nonce,
            index,
        })
    }
}
fn valid(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name != "."
        && name != ".."
        && !name.bytes().any(|b| b == 0 || b == b'/')
}
// The entire inner future retires before its exact representation lease.
struct PaidRun<F> {
    work: F,
    _credit: Lease,
}
impl<F: Future> Future for PaidRun<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: structural pinning: work is never moved/replaced, this wrapper
        // has no custom destructor and field disposal drops work in place first.
        unsafe { self.map_unchecked_mut(|s| &mut s.work) }.poll(cx)
    }
}
fn paid<F: Future>(pool: &crate::resources::Budget, work: F) -> Result<PaidRun<F>, ImportError> {
    let credit = pool
        .try_reserve(Capacity::new(size_of::<PaidRun<F>>() as u64, 1))
        .map_err(|_| ImportError::Pressure)?;
    Ok(PaidRun {
        work,
        _credit: credit,
    })
}
#[cfg(test)]
mod tests;
