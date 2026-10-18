//! Fresh-process accounting custody only, never source/resume/write authority.
use super::{
    AdmissionScope, PartitionOwner, StorageError,
    retained_object::{
        OpenPin, QualifiedBinding, QualifiedFacts, QualifiedSource, RetainedError, RetainedObject,
    },
    segment_inventory::StoredFile,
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
    retained: Option<RetainedObject>,
    replay_proof: Option<super::source_replay::SealedSource>,
    artifact: bool,
    artifact_disk: Option<crate::disk::PhysicalDisk>,
    artifact_close: Option<crate::io::CloseWait>,
    artifact_closed: Option<crate::io::PhysicalCloseWitness>,
    artifact_preparation: Option<super::append::RecoveryPreparation>,
    artifact_disposal: Option<super::append::RecoveryDisposal>,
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
            retained: None,
            replay_proof: None,
            artifact: false,
            artifact_disk: None,
            artifact_close: None,
            artifact_closed: None,
            artifact_preparation: None,
            artifact_disposal: None,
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
    _owner: Option<PartitionOwner>,
    _directory: Option<DirectoryHandle>,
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
    authoritative: usize,
    artifacts_reconciled: bool,
    sealed: bool,
    failed: bool,
}
impl Drop for ReconciliationCustody {
    fn drop(&mut self) {
        self.retirement.get().deliver(Payload {
            backing: self.backing.take().expect("owned backing"),
            _owner: self.owner.take(),
            _directory: self.directory.take(),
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
                authoritative: 1,
                artifacts_reconciled: false,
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
    pub(super) fn key_at(&self, index: usize) -> Option<ImportedKey> {
        if !self.accounted() || index >= self.entries().len() || self.entries()[index].artifact {
            return None;
        }
        Some(ImportedKey {
            custody: self.nonce,
            index,
        })
    }
    /// Caller owns qualified namespace displacement and actual-close observation.
    /// Taking the old state never grants resume authority or releases its disk lease.
    pub(super) fn take_state_for_retirement(&mut self) -> Result<StoredFile, ImportError> {
        self.entries_mut()[0]
            .stored
            .take()
            .ok_or(ImportError::Invalid)
    }
    /// Transfer the exact imported file/physical pair; never reopen or reaccount.
    pub(super) fn take_imported(&mut self, key: ImportedKey) -> Result<StoredFile, ImportError> {
        if key.custody != self.nonce {
            return Err(ImportError::Invalid);
        }
        self.entries_mut()
            .get_mut(key.index)
            .filter(|e| !e.artifact)
            .and_then(|e| e.stored.take())
            .ok_or(ImportError::Invalid)
    }
    /// Consume published pairs without reopening/reimporting their physical charge.
    /// Sealed keys retain their indices; only the opaque artifact suffix shifts.
    pub(super) async fn install_resumed(
        &mut self,
        snapshot: &QualifiedSnapshot,
        state: StoredFile,
        successor_name: &str,
        successor: StoredFile,
        existing: bool,
        #[cfg(test)] install_pause: Option<crate::io::publication::FixturePublicationGate>,
    ) -> Result<ImportedKey, ImportError> {
        if !self.accounted()
            || !self.artifacts_reconciled
            || !valid(successor_name)
            || self.entries()[0].stored.is_some()
            || self.entries()[0].retained.is_some()
        {
            return Err(ImportError::Invalid);
        }
        snapshot
            .validate(self.owner())
            .map_err(|_| ImportError::Invalid)?;
        if snapshot.header().kind != crate::codec::envelope::SnapshotKind::State
            || !snapshot.matches_file(state.file())
        {
            return Err(ImportError::Invalid);
        }
        let state_metadata = self
            .published_metadata(&state, "partition.state", DiskClass::Checkpoint)
            .await?;
        let successor_metadata = self
            .published_metadata(&successor, successor_name, DiskClass::Log)
            .await?;
        if state_metadata != snapshot.metadata() || successor_metadata.length != 160 {
            return Err(ImportError::Invalid);
        }
        let index = if existing {
            let index = self
                .authoritative
                .checked_sub(1)
                .ok_or(ImportError::Invalid)?;
            let entry = &self.entries()[index];
            if entry.name() != successor_name
                || entry.class != DiskClass::Log
                || entry.stored.is_some()
                || entry.retained.is_some()
                || entry.metadata != Some(successor_metadata)
            {
                return Err(ImportError::Invalid);
            }
            index
        } else {
            // Qualified reader: at most512 rows + State/CP +128 opaque
            // objects =642 slots after insertion, inside its645 preclaim.
            // Full backing is an invalid custody layout, never a quota waiver.
            if self.entries().len()
                == self
                    .backing
                    .as_ref()
                    .expect("live backing")
                    .entries
                    .capacity()
            {
                return Err(ImportError::Invalid);
            }
            for begin in (0..self.entries().len()).step_by(16) {
                if self.entries()[begin..(begin + 16).min(self.entries().len())]
                    .iter()
                    .any(|e| e.name() == successor_name)
                {
                    return Err(ImportError::Invalid);
                }
                turn().await;
            }

            self.authoritative
        };
        for begin in (0..self.entries().len()).step_by(16) {
            for (offset, entry) in self.entries()[begin..(begin + 16).min(self.entries().len())]
                .iter()
                .enumerate()
            {
                let at = begin + offset;
                if at == 0 || (existing && at == index) {
                    continue;
                }
                if entry.metadata.is_some_and(|m| {
                    (m.device == state_metadata.device && m.inode == state_metadata.inode)
                        || (m.device == successor_metadata.device
                            && m.inode == successor_metadata.inode)
                }) {
                    return Err(ImportError::Invalid);
                }
            }
            turn().await;
        }
        if state_metadata.device == successor_metadata.device
            && state_metadata.inode == successor_metadata.inode
        {
            return Err(ImportError::Invalid);
        }
        self.failed = true;
        if existing {
            self.entries_mut()[index].stored = Some(successor);
        } else {
            let mut entry = Entry::new(successor_name, DiskClass::Log);
            entry.metadata = Some(successor_metadata);
            entry.stored = Some(successor);
            self.entries_mut().push(entry);
            let end = self.entries().len() - 1;
            // At most128 opaque artifact entries; move at most16 each turn.
            for (step, at) in (index..end).rev().enumerate() {
                self.entries_mut().swap(at, at + 1);
                if step % 16 == 15 {
                    #[cfg(test)]
                    if step == 15
                        && let Some(gate) = install_pause.as_ref()
                    {
                        gate.owner_wait()
                            .await
                            .map_err(|e| ImportError::Io(IoError::System(e)))?;
                    }
                    turn().await;
                }
            }
            self.authoritative += 1;
            self.next += 1;
        }
        self.entries_mut()[0].metadata = Some(state_metadata);
        self.entries_mut()[0].stored = Some(state);
        self.owner().verify_storage().map_err(ImportError::Owner)?;
        self.failed = false;
        Ok(ImportedKey {
            custody: self.nonce,
            index,
        })
    }
    async fn published_metadata(
        &self,
        stored: &StoredFile,
        name: &str,
        class: DiskClass,
    ) -> Result<FileMetadata, ImportError> {
        let identity = stored.file().identity().map_err(ImportError::Io)?;
        identity
            .validate_owner(self.owner().context())
            .map_err(ImportError::Io)?;
        if identity.root() != Some(self.owner().root().identity())
            || stored.disk().class() != Some(class)
            || !stored
                .disk()
                .file_identity()
                .is_some_and(|id| id.matches(&identity))
        {
            return Err(ImportError::Invalid);
        }
        let receipt = self
            .io
            .named_file_metadata(self.directory(), stored.file(), name)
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
        if metadata.links != 1 || metadata.length != stored.disk().charge().bytes {
            return Err(ImportError::Invalid);
        }
        Ok(metadata)
    }
    pub(super) fn sealed_proof(
        &self,
        key: ImportedKey,
    ) -> Option<&super::source_replay::SealedSource> {
        if key.custody != self.nonce || !self.accounted() {
            return None;
        }
        let entry = self.entries().get(key.index)?;
        entry.retained.as_ref()?;
        entry.replay_proof.as_ref()
    }
    /// Used only after full recovered actor preflight, preserving opaque accounting.
    pub(super) fn transfer_owner(&mut self) -> (PartitionOwner, DirectoryHandle) {
        (
            self.owner.take().expect("one owner transfer"),
            self.directory.take().expect("one directory transfer"),
        )
    }
    pub(super) fn qualified_key(&self, key: ImportedKey, generation: u64) -> [u64; 3] {
        assert_eq!(key.custody, self.nonce);
        [key.custody, key.index as u64, generation]
    }
    pub(super) fn take_retained(
        &mut self,
        key: ImportedKey,
    ) -> Result<(RetainedObject, super::source_replay::SealedSource), ImportError> {
        if key.custody != self.nonce {
            return Err(ImportError::Invalid);
        }
        let entry = self
            .entries_mut()
            .get_mut(key.index)
            .ok_or(ImportError::Invalid)?;
        if entry.retained.is_none() || entry.replay_proof.is_none() {
            return Err(ImportError::Invalid);
        }
        Ok((
            entry.retained.take().unwrap(),
            entry.replay_proof.take().unwrap(),
        ))
    }
    pub(crate) fn metadata(&self, key: ImportedKey) -> Option<FileMetadata> {
        if key.custody != self.nonce {
            return None;
        }
        self.entries().get(key.index)?.metadata
    }
    /// Private one-file barrier through the canonical shared-helper custody.
    /// The caller retains the physical ledger and supplies the root-locked path.
    pub(super) async fn resynchronize_open(
        &self,
        key: ImportedKey,
        root: &DirectoryHandle,
        ancestors: &[&str],
    ) -> Result<(), ImportError> {
        self.owner().verify_storage().map_err(ImportError::Owner)?;
        let stored = self.file(key).ok_or(ImportError::Invalid)?;
        let file = stored.file();
        let identity = file.identity().map_err(ImportError::Io)?;
        let name = self.entries()[key.index].name();
        let permit = self
            .io
            .prepare_reconciliation(
                root,
                ancestors,
                self.directory(),
                [Some(crate::io::ExistingFile { file, name }), None, None],
                [None, None, None],
            )
            .map_err(ImportError::Io)?;
        let receipt = permit.execute().map_err(|(_, e)| ImportError::Io(e))?;
        let mut done = receipt
            .wait()
            .map_err(ImportError::Io)?
            .await
            .map_err(ImportError::Io)?;
        receipt
            .validate_owner(self.owner().context())
            .map_err(ImportError::Io)?;
        if let Some(failure) = done.failure.take() {
            return Err(ImportError::Io(IoError::System(failure.error)));
        }
        if !done.existing[0]
            .as_ref()
            .is_some_and(|w| w.matches(&identity))
        {
            return Err(ImportError::Invalid);
        }
        drop((done, receipt));
        if Some(named_metadata(self, key).await?) != self.metadata(key) {
            return Err(ImportError::Invalid);
        }
        self.owner().verify_storage().map_err(ImportError::Owner)
    }
    /// Consume only the sole reader's private eligible-tail proof. The original
    /// physical reservation remains conservative until a future exact reopen.
    pub(super) async fn truncate_active_tail(
        &mut self,
        key: ImportedKey,
        tail: super::source_replay::ActiveTail,
        root: &DirectoryHandle,
        ancestors: &[&str],
    ) -> Result<(), ImportError> {
        self.owner().verify_storage().map_err(ImportError::Owner)?;
        let stored = self.file(key).ok_or(ImportError::Invalid)?;
        let file = stored.file();
        if !file.is_exclusively_held()
            || !file.matches_identity(&tail.identity)
            || self.metadata(key) != Some(tail.metadata)
            || stored.disk().class() != Some(DiskClass::Log)
            || stored.disk().pending_destination().is_some()
            || tail.identity.has_growth_obligations()
        {
            return Err(ImportError::Invalid);
        }
        let permit = self
            .io
            .prepare_reconciliation(
                root,
                ancestors,
                self.directory(),
                [
                    Some(crate::io::ExistingFile {
                        file,
                        name: self.entries()[key.index].name(),
                    }),
                    None,
                    None,
                ],
                [None, None, None],
            )
            .map_err(ImportError::Io)?
            .truncate_existing(tail.metadata.length, tail.retain)
            .map_err(ImportError::Io)?;
        let receipt = permit.execute().map_err(|(_, e)| ImportError::Io(e))?;
        let mut done = receipt
            .wait()
            .map_err(ImportError::Io)?
            .await
            .map_err(ImportError::Io)?;
        receipt
            .validate_owner(self.owner().context())
            .map_err(ImportError::Io)?;
        if let Some(failure) = done.failure.take() {
            return Err(ImportError::Io(IoError::System(failure.error)));
        }
        if !done.existing[0]
            .as_ref()
            .is_some_and(|w| w.matches(&tail.identity))
        {
            return Err(ImportError::Invalid);
        }
        drop((done, receipt));
        let expected = FileMetadata {
            length: tail.retain,
            ..tail.metadata
        };
        if named_metadata(self, key).await? != expected {
            return Err(ImportError::Invalid);
        }
        self.owner().verify_storage().map_err(ImportError::Owner)?;
        self.entries_mut()[key.index].metadata = Some(expected);
        Ok(())
    }
    /// Adopt the already verified source into the canonical retained lifecycle.
    /// The entry keeps its ledger throughout close, cancellation and refusal.
    pub(super) async fn retain_replayed(
        &mut self,
        key: ImportedKey,
        proof: super::source_replay::SealedSource,
    ) -> Result<(), ImportError> {
        if key.custody != self.nonce {
            return Err(ImportError::Invalid);
        }
        let owner = self.owner.as_ref().ok_or(ImportError::Failed)?;
        let directory = self.directory.as_ref().ok_or(ImportError::Failed)?;
        let entry = self
            .backing
            .as_mut()
            .ok_or(ImportError::Failed)?
            .entries
            .get_mut(key.index)
            .ok_or(ImportError::Invalid)?;
        entry.replay_proof = Some(proof);
        let qualification = ReplayQualification {
            owner,
            io: &self.io,
            directory,
            key,
            name: &entry.name[..entry.len as usize],
            proof: entry.replay_proof.as_ref().ok_or(ImportError::Invalid)?,
        };
        entry.retained = Some(
            RetainedObject::adopt(&qualification, &mut entry.stored)
                .map_err(|_| ImportError::Invalid)?,
        );
        entry
            .retained
            .as_mut()
            .ok_or(ImportError::Invalid)?
            .close(&qualification)
            .map_err(|_| ImportError::Invalid)?
            .await
            .map_err(|_| ImportError::Invalid)
    }
    pub(super) async fn read_source(
        &mut self,
        key: ImportedKey,
        offset: u64,
        length: usize,
    ) -> Result<crate::buffer::OwnedBuffer, ImportError> {
        if key.custody != self.nonce {
            return Err(ImportError::Invalid);
        }
        let metadata = self.metadata(key).ok_or(ImportError::Invalid)?;
        if offset
            .checked_add(length as u64)
            .is_none_or(|end| end > metadata.length)
        {
            return Err(ImportError::Invalid);
        }
        if self.file(key).is_some() {
            return read_exact(
                self,
                self.file(key).ok_or(ImportError::Invalid)?.file(),
                offset,
                length,
            )
            .await;
        }
        let owner = self.owner.as_ref().ok_or(ImportError::Failed)?;
        let directory = self.directory.as_ref().ok_or(ImportError::Failed)?;
        let entry = self
            .backing
            .as_mut()
            .ok_or(ImportError::Failed)?
            .entries
            .get_mut(key.index)
            .ok_or(ImportError::Invalid)?;
        let qualification = ReplayQualification {
            owner,
            io: &self.io,
            directory,
            key,
            name: &entry.name[..entry.len as usize],
            proof: entry.replay_proof.as_ref().ok_or(ImportError::Invalid)?,
        };
        let retained = entry.retained.as_mut().ok_or(ImportError::Invalid)?;
        retained
            .reopen(&qualification)
            .map_err(ImportError::from)?
            .await
            .map_err(ImportError::from)?;
        let result = async {
            let buffer = crate::buffer::OwnedBuffer::try_zeroed(
                owner.context().memory().pool(Pool::Checkpoint),
                length,
            )
            .map_err(|_| ImportError::Pressure)?;
            let pin = retained
                .try_pin(&qualification)
                .map_err(ImportError::from)?;
            let receipt = pin
                .read_at(buffer, offset)
                .map_err(|(_, e)| ImportError::Io(e))?
                .execute();
            let done = receipt
                .wait()
                .map_err(ImportError::Io)?
                .await
                .map_err(ImportError::Io)?;
            receipt
                .validate_owner(owner.context())
                .map_err(ImportError::Io)?;
            done.result
                .map_err(|e| ImportError::Io(IoError::System(e)))?;
            if done.bytes_completed != length {
                return Err(ImportError::Invalid);
            }
            Ok(done.buffer)
        }
        .await;
        retained
            .close(&qualification)
            .map_err(ImportError::from)?
            .await
            .map_err(ImportError::from)?;
        result
    }
    pub(crate) fn artifact_count(&self) -> usize {
        // Artifacts append after the frozen authoritative prefix. Partial
        // selection has not frozen that prefix and cannot contain artifacts.
        if self.sealed {
            self.entries().len() - self.authoritative
        } else {
            0
        }
    }
    /// Only after qualified State/inventory/exact CP. Opaque additional objects never
    /// expose keys, replay proofs or write/retained-source rights.
    pub(super) async fn reconcile_artifacts(&mut self) -> Result<(), ImportError> {
        if self.failed || !self.sealed || self.next != 2 || self.artifacts_reconciled {
            return Err(ImportError::Invalid);
        }
        self.failed = true;
        let count = self.authoritative;
        let pool = self.owner().context().memory().pool(Pool::Checkpoint);
        let _names_credit = pool
            .try_reserve(Capacity::new((count * size_of::<&str>()) as u64, 1))
            .map_err(|_| ImportError::Pressure)?;
        let mut expected = Vec::new();
        expected
            .try_reserve_exact(count)
            .map_err(|_| ImportError::Pressure)?;
        // Entries are state then a sorted CP/source selection. Insert state at
        // its exact byte-order position without sorting an unbounded collection.
        let mut inserted = false;
        for entry in &self.entries()[1..] {
            if !inserted && entry.name().as_bytes() > b"partition.state".as_slice() {
                expected.push("partition.state");
                inserted = true;
            }
            expected.push(entry.name());
            turn().await;
        }
        if !inserted {
            expected.push("partition.state");
        }
        let available = self.backing.as_ref().expect("live").entries.capacity() - count;
        let limit = available.min(128);
        if limit == 0 {
            return Err(ImportError::Invalid);
        }
        let receipt = self
            .io
            .discover_artifacts(self.directory(), &expected, limit)
            .await
            .map_err(ImportError::Io)?;
        let hints = receipt
            .wait()
            .map_err(ImportError::Io)?
            .await
            .map_err(ImportError::Io)?
            .map_err(ImportError::Io)?;
        receipt
            .validate_owner(self.owner().context())
            .map_err(ImportError::Io)?;
        drop(receipt);
        if hints.known().count() != count {
            return Err(ImportError::Invalid);
        }
        drop(expected);
        // Paid hints remain alive throughout serial imports. Import uses the
        // existing inode uniqueness check, physical ledger and helper custody.
        for hint in hints.artifacts() {
            let index = self.entries().len();
            let mut entry = Entry::new(hint.name(), DiskClass::Temporary);
            entry.artifact = true;
            self.entries_mut().push(entry);
            let key = self.import_at(index).await?;
            self.failed = true;
            if self.metadata(key) != Some(hint.metadata)
                || named_metadata(self, key).await? != hint.metadata
            {
                return Err(ImportError::Invalid);
            }
            let wait = self.entries()[index]
                .stored
                .as_ref()
                .ok_or(ImportError::Invalid)?
                .file()
                .observe_close()
                .map_err(ImportError::Io)?
                .wait();
            let (file, disk) = self.entries_mut()[index]
                .stored
                .take()
                .ok_or(ImportError::Invalid)?
                .into_parts();
            self.entries_mut()[index].artifact_disk = Some(disk);
            self.entries_mut()[index].artifact_close = Some(wait);
            drop(file);
            let closed = (&mut self.entries_mut()[index]
                .artifact_close
                .as_mut()
                .ok_or(ImportError::Invalid)?)
                .await
                .map_err(ImportError::Io)?;
            self.entries_mut()[index].artifact_close.take();
            self.entries_mut()[index].artifact_closed = Some(closed);
            turn().await;
            // Actual-close observation can precede the local task's join. Reap
            // the runtime's canonical fixed quantum before admitting another
            // object, rather than accumulating completed close/helper tasks.
            self.owner()
                .context()
                .reap_bounded()
                .map_err(|_| ImportError::Failed)?;
            #[cfg(test)]
            if self.artifact_count() == 1 {
                let gate = ARTIFACT_GATE.with(|cell| cell.borrow().clone());
                if let Some(gate) = gate {
                    gate.owner_wait()
                        .await
                        .map_err(|e| ImportError::Io(IoError::System(e)))?;
                }
            }
        }
        self.owner().verify_storage().map_err(ImportError::Owner)?;
        self.artifacts_reconciled = true;
        self.failed = false;
        Ok(())
    }
    pub(super) async fn reclaim_internal_artifacts(
        &mut self,
        authority: &super::recovery::InternalCleanupAuthority,
        state: &QualifiedSnapshot,
        checkpoint: &QualifiedSnapshot,
    ) -> Result<(), ImportError> {
        if !self.artifacts_reconciled || !authority.validate(self.owner(), state, checkpoint) {
            return Err(ImportError::Invalid);
        }
        for index in self.authoritative..self.entries().len() {
            let name = {
                let entry = &self.entries()[index];
                let mut name = [0u8; 255];
                name[..entry.len as usize].copy_from_slice(entry.name().as_bytes());
                (name, entry.len as usize)
            };
            // Retained ledgers and old close witness survive every fallible
            // reopen/metadata/namespace preparation in their original entry.
            let text = std::str::from_utf8(&name.0[..name.1]).map_err(|_| ImportError::Invalid)?;
            if !super::append::recovery_artifact_excluded(
                authority,
                self.owner(),
                state,
                checkpoint,
                text,
            )
            .map_err(|_| ImportError::Invalid)?
            {
                turn().await;
                continue;
            }
            let receipt = self
                .io
                .open_directory_file_read_only(self.directory(), text)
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
            let key = ImportedKey {
                custody: self.nonce,
                index,
            };
            let receipt = self
                .io
                .named_file_metadata(
                    self.directory(),
                    self.entries()[index].unresolved.as_ref().unwrap(),
                    text,
                )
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
            if metadata != self.metadata(key).ok_or(ImportError::Invalid)? || metadata.links != 1 {
                return Err(ImportError::Invalid);
            }
            let identity = self.entries()[index]
                .unresolved
                .as_ref()
                .unwrap()
                .identity()
                .map_err(ImportError::Io)?;
            let closed = self.entries_mut()[index]
                .artifact_closed
                .take()
                .ok_or(ImportError::Invalid)?;
            if let Err((closed, _identity)) = self.entries_mut()[index]
                .artifact_disk
                .as_mut()
                .ok_or(ImportError::Invalid)?
                .rebind_closed(closed, identity)
            {
                #[cfg(test)]
                eprintln!(
                    "qualified excluded artifact rebind refused: name={text}, class={:?}, exact_old_close={}, same_root={}",
                    self.entries()[index]
                        .artifact_disk
                        .as_ref()
                        .unwrap()
                        .class(),
                    self.entries()[index]
                        .artifact_disk
                        .as_ref()
                        .unwrap()
                        .file_identity()
                        .is_some_and(|old| closed.matches(old)),
                    self.entries()[index]
                        .artifact_disk
                        .as_ref()
                        .unwrap()
                        .file_identity()
                        .is_some_and(|old| old.root() == _identity.root())
                );
                self.entries_mut()[index].artifact_closed = Some(closed);
                return Err(ImportError::Invalid);
            }
            let file = self.entries_mut()[index].unresolved.take().unwrap();
            let disk = self.entries_mut()[index].artifact_disk.take().unwrap();
            self.entries_mut()[index].stored = Some(StoredFile::bound(file, disk));
            let prepared = super::append::prepare_recovery_disposal(
                authority,
                self.owner(),
                &self.io,
                self.directory(),
                (state, checkpoint),
                text,
                self.entries()[index].stored.as_ref().unwrap(),
            )
            .await
            .map_err(|error| match error {
                super::append::AppendError::Io(e) => ImportError::Io(e),
                super::append::AppendError::Pressure => ImportError::Pressure,
                _ => ImportError::Invalid,
            })?;
            let preparation = prepared.ok_or(ImportError::Invalid)?;
            self.entries_mut()[index].artifact_preparation = Some(preparation);
            let preparation = self.entries_mut()[index]
                .artifact_preparation
                .take()
                .unwrap();
            let stored = self.entries_mut()[index].stored.take().unwrap();
            match preparation.bind(stored) {
                Ok(disposal) => self.entries_mut()[index].artifact_disposal = Some(disposal),
                Err((preparation, stored, _error)) => {
                    self.entries_mut()[index].artifact_preparation = Some(preparation);
                    self.entries_mut()[index].stored = Some(stored);
                    return Err(ImportError::Invalid);
                }
            }
            let ctx = self.owner().context().clone();
            std::future::poll_fn(|cx| {
                self.entries_mut()[index]
                    .artifact_disposal
                    .as_mut()
                    .unwrap()
                    .poll(&ctx, cx)
            })
            .await
            .map_err(|_| ImportError::Invalid)?;
            self.entries_mut()[index].artifact_disposal.take();
            ctx.reap_bounded().map_err(|_| ImportError::Failed)?;
            turn().await;
        }
        Ok(())
    }
    pub(crate) fn accounted(&self) -> bool {
        !self.failed && self.sealed && self.next == self.authoritative
    }
    pub(crate) fn imported(&self) -> usize {
        self.next + self.artifact_count()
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
        self.authoritative = self.entries().len();
        self.sealed = true;
        self.failed = false;
        Ok(())
    }
    pub(crate) fn import_next(
        &mut self,
    ) -> Result<impl Future<Output = Result<ImportedKey, ImportError>> + '_, ImportError> {
        if self.failed || self.next >= self.authoritative {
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
        let key = self.import_at(self.next).await?;
        self.next += 1;
        Ok(key)
    }
    async fn import_at(&mut self, index: usize) -> Result<ImportedKey, ImportError> {
        self.failed = true;
        self.owner().verify_storage().map_err(ImportError::Owner)?;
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
        for begin in (0..self.entries().len()).step_by(16) {
            for (offset, earlier) in self.entries()[begin..(begin + 16).min(self.entries().len())]
                .iter()
                .enumerate()
            {
                if begin + offset == index {
                    continue;
                }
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

/// Accepted private one-file qualification. No raw custody accessor is exposed:
/// even a read-only FileHandle borrow would permit a later write alias.
pub(crate) struct SealedQualification {
    custody: ReconciliationCustody,
    snapshot: QualifiedSnapshot,
    key: ImportedKey,
    expected: crate::codec::state::InventoryEntry,
    proof: Option<super::source_replay::SealedSource>,
    terminal_bytes: [u8; 104],
    failed: bool,
    _credit: Lease,
}
pub(crate) struct SealedCustody {
    qualification: SealedQualification,
    retained: Option<RetainedObject>,
}
pub(crate) struct SealedRefusal {
    pub(crate) custody: ReconciliationCustody,
    pub(crate) snapshot: QualifiedSnapshot,
    pub(crate) error: ImportError,
}
impl ReconciliationCustody {
    /// Before acceptance every refusal returns the exact original backing,
    /// owner, root, files, ledgers and retirement control without mutation.
    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare_sealed(
        self,
        snapshot: QualifiedSnapshot,
        key: ImportedKey,
    ) -> Result<SealedQualification, SealedRefusal> {
        let result = (|| {
            self.owner().verify_storage().map_err(ImportError::Owner)?;
            snapshot
                .validate(self.owner())
                .map_err(|_| ImportError::Invalid)?;
            let state = self
                .state_key()
                .and_then(|k| self.file(k))
                .ok_or(ImportError::Invalid)?;
            let file = self.file(key).ok_or(ImportError::Invalid)?;
            use crate::codec::state::{ArrayItem, Limits, RecordKind, RecordRef, ValueRef};
            let record = RecordRef::payload(RecordKind::PartitionState, &snapshot.bytes()[112..]);
            let ValueRef::Array(rows) = record
                .field(4, Limits::default())
                .map_err(|_| ImportError::Invalid)?
            else {
                return Err(ImportError::Invalid);
            };
            // Canonical State validation already proves ordered unique rows.
            // Generation 1 can only be first; no unbounded inventory search.
            let Some(Ok(ArrayItem::Inventory(expected))) = rows.iter().next() else {
                return Err(ImportError::Invalid);
            };
            if expected.generation != 1
                || expected.status != 3
                || self.entries()[key.index].name() != "segment-0000000000000001.log"
                || !state.file().is_exclusively_held()
            {
                return Err(ImportError::Invalid);
            }
            if !self.directory().is_exclusively_held()
                || !self.accounted()
                || key.index == 0
                || snapshot.header().kind != crate::codec::envelope::SnapshotKind::State
                || !snapshot.matches_file(state.file())
                || Some(snapshot.metadata()) != self.entries()[0].metadata
                || !file.file().is_exclusively_held()
                || file.disk().class() != Some(DiskClass::Log)
                || file.disk().pending_destination().is_some()
                || file
                    .disk()
                    .file_identity()
                    .is_none_or(|id| id.has_growth_obligations())
                || self
                    .metadata(key)
                    .is_none_or(|m| file.disk().charge() != Capacity::new(m.length, 1))
            {
                return Err(ImportError::Invalid);
            }
            self.owner()
                .context()
                .memory()
                .pool(Pool::Checkpoint)
                .try_reserve(Capacity::new(
                    (size_of::<SealedQualification>() + size_of::<SealedCustody>()) as u64,
                    1,
                ))
                .map(|credit| (credit, expected))
                .map_err(|_| ImportError::Pressure)
        })();
        match result {
            Ok((credit, expected)) => Ok(SealedQualification {
                custody: self,
                snapshot,
                key,
                expected,
                proof: None,
                terminal_bytes: [0; 104],
                failed: false,
                _credit: credit,
            }),
            Err(error) => Err(SealedRefusal {
                custody: self,
                snapshot,
                error,
            }),
        }
    }
}
impl SealedQualification {
    /// The workspace must retain independent empty-origin provenance. Existing
    /// SourceReplay enforces that constraint; no checkpoint seed is accepted.
    pub(crate) fn qualify<'a>(
        &'a mut self,
        workspace: &'a mut super::replay_workspace::ReplayWorkspace,
    ) -> Result<impl Future<Output = Result<(), ImportError>> + use<'a>, ImportError> {
        if self.failed || self.proof.is_some() {
            return Err(ImportError::Failed);
        }
        let pool = self
            .custody
            .owner()
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .clone();
        paid(&pool, self.run(workspace))
    }
    async fn run(
        &mut self,
        workspace: &mut super::replay_workspace::ReplayWorkspace,
    ) -> Result<(), ImportError> {
        self.failed = true; // Sticky on entered cancellation or unknown outcome.
        // Requalify the current named state through its existing verifier. The
        // supplied proof could have preceded an alias write before acceptance.
        let state = self
            .custody
            .file(self.custody.state_key().ok_or(ImportError::Invalid)?)
            .ok_or(ImportError::Invalid)?;
        let state_metadata = named_metadata(
            &self.custody,
            self.custody.state_key().ok_or(ImportError::Invalid)?,
        )
        .await?;
        if state_metadata != self.snapshot.metadata() {
            return Err(ImportError::Invalid);
        }
        let current = super::snapshot_inspection::SnapshotInspection::prepare(
            self.custody.owner(),
            self.custody.io.clone(),
            state.file(),
            crate::codec::envelope::SnapshotKind::State,
        )
        .map_err(|_| ImportError::Failed)?
        .inspect()
        .await
        .map_err(|_| ImportError::Failed)?;
        if current.sha256() != self.snapshot.sha256()
            || current.metadata() != self.snapshot.metadata()
        {
            return Err(ImportError::Invalid);
        }
        let expected = self.expected;
        let file = self.custody.file(self.key).ok_or(ImportError::Invalid)?;
        let mut replay = super::source_replay::SourceReplay::prepare(
            self.custody.owner(),
            self.custody.io.clone(),
            workspace,
        )
        .map_err(|_| ImportError::Failed)?;
        replay
            .begin_source(file, expected)
            .map_err(|_| ImportError::Invalid)?;
        while replay
            .next_boundary()
            .map_err(|_| ImportError::Failed)?
            .await
            .map_err(|_| ImportError::Failed)?
            .is_some()
        {}
        let proof = replay.take_sealed().ok_or(ImportError::Invalid)?;
        if !file.file().matches_identity(&proof.identity)
            || Some(proof.metadata) != self.custody.metadata(self.key)
            || proof.expected != expected
            || proof.terminal.anchor.generation != expected.generation
        {
            return Err(ImportError::Invalid);
        }
        drop(replay);
        if named_metadata(&self.custody, self.key).await? != proof.metadata
            || named_metadata(
                &self.custody,
                self.custody.state_key().ok_or(ImportError::Invalid)?,
            )
            .await?
                != self.snapshot.metadata()
        {
            return Err(ImportError::Invalid);
        }
        self.snapshot
            .validate(self.custody.owner())
            .map_err(|_| ImportError::Failed)?;
        let terminal =
            read_exact(&self.custody, file.file(), proof.metadata.length - 104, 104).await?;
        self.terminal_bytes.copy_from_slice(terminal.as_slice());
        self.proof = Some(proof);
        self.failed = false;
        Ok(())
    }
    #[allow(clippy::result_large_err)]
    pub(crate) fn finish(self) -> Result<SealedCustody, Self> {
        if self.failed
            || self.proof.is_none()
            || self.snapshot.validate(self.custody.owner()).is_err()
        {
            return Err(self);
        }
        let mut qualification = self;
        let mut stored = qualification.custody.entries_mut()[qualification.key.index]
            .stored
            .take();
        let retained = match RetainedObject::adopt(&qualification, &mut stored) {
            Ok(object) => object,
            Err(_) => {
                qualification.custody.entries_mut()[qualification.key.index].stored = stored;
                return Err(qualification);
            }
        };
        Ok(SealedCustody {
            qualification,
            retained: Some(retained),
        })
    }
}
impl SealedCustody {
    pub(crate) fn generation(&self) -> u64 {
        self.qualification
            .proof
            .as_ref()
            .expect("qualified")
            .expected
            .generation
    }
    pub(crate) fn metadata(&self) -> FileMetadata {
        self.qualification
            .proof
            .as_ref()
            .expect("qualified")
            .metadata
    }
    pub(crate) fn header(&self) -> &[u8; crate::codec::envelope::SEGMENT_LEN] {
        &self.qualification.proof.as_ref().expect("qualified").header
    }
}

impl From<RetainedError> for ImportError {
    fn from(error: RetainedError) -> Self {
        match error {
            RetainedError::Owner(e) => Self::Owner(e),
            RetainedError::Io(e) => Self::Io(e),
            RetainedError::Pressure => Self::Pressure,
            RetainedError::Invalid => Self::Invalid,
        }
    }
}
impl QualifiedSource for SealedQualification {
    fn retained_binding(&self) -> Result<QualifiedBinding<'_>, RetainedError> {
        if self.failed {
            return Err(RetainedError::Invalid);
        }
        let proof = self.proof.as_ref().ok_or(RetainedError::Invalid)?;
        Ok(QualifiedBinding::new(
            self.custody.owner(),
            &self.custody.io,
            self.custody.directory(),
            QualifiedFacts {
                key: [
                    self.key.custody,
                    self.key.index as u64,
                    proof.expected.generation,
                ],
                name: self.custody.entries()[self.key.index].name(),
                metadata: proof.metadata,
                incarnation: &proof.identity,
                header: &proof.header,
                terminal: &self.terminal_bytes,
            },
        ))
    }
}
impl SealedCustody {
    pub(crate) fn begin_close(&mut self) -> Result<(), ImportError> {
        self.retained
            .as_mut()
            .expect("live retained object")
            .begin_close(&self.qualification)
            .map_err(ImportError::from)
    }
    pub(crate) fn complete_close(
        &mut self,
    ) -> Result<impl Future<Output = Result<(), RetainedError>> + '_, RetainedError> {
        self.retained
            .as_mut()
            .expect("live retained object")
            .complete_close(&self.qualification)
    }
    pub(crate) fn try_pin(&self) -> Result<OpenPin<'_>, ImportError> {
        self.retained
            .as_ref()
            .expect("live retained object")
            .try_pin(&self.qualification)
            .map_err(ImportError::from)
    }
    pub(crate) fn reopen(
        &mut self,
    ) -> Result<impl Future<Output = Result<(), RetainedError>> + '_, RetainedError> {
        self.retained
            .as_mut()
            .expect("live retained object")
            .reopen(&self.qualification)
    }
}
impl OpenPin<'_> {
    #[allow(clippy::result_large_err)]
    pub(crate) fn read_at(
        &self,
        buffer: crate::buffer::OwnedBuffer,
        offset: u64,
    ) -> Result<crate::io::read_parts::ReadPermit, (crate::buffer::OwnedBuffer, crate::io::IoError)>
    {
        let mut slot = Some(buffer);
        self.prepare_read(&mut slot, offset)
            .map_err(|error| (slot.expect("refused input buffer"), error))
    }
}

impl Drop for SealedCustody {
    fn drop(&mut self) {
        // Reuse the original preaccepted backing retirement: no extra parked task.
        self.qualification.custody.entries_mut()[self.qualification.key.index].retained =
            self.retained.take();
    }
}
async fn read_exact(
    custody: &ReconciliationCustody,
    file: &FileHandle,
    offset: u64,
    length: usize,
) -> Result<crate::buffer::OwnedBuffer, ImportError> {
    let buffer = crate::buffer::OwnedBuffer::try_zeroed(
        custody.owner().context().memory().pool(Pool::Checkpoint),
        length,
    )
    .map_err(|_| ImportError::Pressure)?;
    let receipt = custody
        .io
        .prepare_read_at(file, buffer, offset)
        .map_err(|(_, e)| ImportError::Io(e))?
        .execute();
    let result = receipt
        .wait()
        .map_err(ImportError::Io)?
        .await
        .map_err(ImportError::Io)?;
    receipt
        .validate_owner(custody.owner().context())
        .map_err(ImportError::Io)?;
    result
        .result
        .map_err(|e| ImportError::Io(IoError::System(e)))?;
    if result.bytes_completed != length || result.buffer.as_slice().len() != length {
        return Err(ImportError::Invalid);
    }
    Ok(result.buffer)
}
pub(super) async fn named_metadata(
    custody: &ReconciliationCustody,
    key: ImportedKey,
) -> Result<FileMetadata, ImportError> {
    let file = custody.file(key).ok_or(ImportError::Invalid)?;
    let receipt = custody
        .io
        .named_file_metadata(
            custody.directory(),
            file.file(),
            custody.entries()[key.index].name(),
        )
        .map_err(ImportError::Io)?;
    let metadata = receipt
        .wait()
        .map_err(ImportError::Io)?
        .await
        .map_err(ImportError::Io)?
        .map_err(ImportError::Io)?;
    receipt
        .validate_owner(custody.owner().context())
        .map_err(ImportError::Io)?;
    Ok(metadata)
}

#[cfg(test)]
mod tests;

/// Borrowed opaque replay qualification; no writable handle or custody escapes.
pub(super) struct ReplayQualification<'a> {
    owner: &'a PartitionOwner,
    io: &'a Rc<IoAdapter>,
    directory: &'a DirectoryHandle,
    key: ImportedKey,
    name: &'a [u8],
    proof: &'a super::source_replay::SealedSource,
}
impl QualifiedSource for ReplayQualification<'_> {
    fn retained_binding(&self) -> Result<QualifiedBinding<'_>, RetainedError> {
        Ok(QualifiedBinding::new(
            self.owner,
            self.io,
            self.directory,
            QualifiedFacts {
                key: [
                    self.key.custody,
                    self.key.index as u64,
                    self.proof.expected.generation,
                ],
                name: std::str::from_utf8(self.name).map_err(|_| RetainedError::Invalid)?,
                metadata: self.proof.metadata,
                incarnation: &self.proof.identity,
                header: &self.proof.header,
                terminal: &self.proof.terminal_bytes,
            },
        ))
    }
}

// Qualification-only owner pause after the first witnessed close, before the
// next open. This introduces no production admission or extra helper program.
#[cfg(test)]
thread_local! {
    pub(crate) static ARTIFACT_GATE: RefCell<Option<crate::io::publication::FixturePublicationGate>> = const { RefCell::new(None) };
}
