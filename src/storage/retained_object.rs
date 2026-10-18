//! One retained physical object, independent of its caller's owner/proof bundle.
use super::{PartitionOwner, StorageError, root::RootInode, segment_inventory::StoredFile};
use crate::{
    buffer::OwnedBuffer,
    codec::envelope::{SEGMENT_LEN, StorageIdentity},
    disk::{DiskClass, PhysicalDisk},
    io::{FileHandle, FileMetadata, IoAdapter, IoError, publication::DirectoryHandle},
    resources::{Capacity, Lease, Pool},
    routing::Binding,
};
use std::{
    future::{Future, poll_fn},
    mem::size_of,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

#[derive(Debug)]
pub(crate) enum RetainedError {
    Owner(StorageError),
    Io(IoError),
    Pressure,
    Invalid,
}
// Implementations are explicitly admitted here, not supplied by arbitrary
// callers. Their constructors and qualification state remain private to them.
mod private {
    pub trait Qualified {}
    impl Qualified for super::super::reconciliation_custody::SealedQualification {}
    impl Qualified for super::super::reconciliation_custody::ReplayQualification<'_> {}
    impl Qualified for super::super::segment_inventory::LiveSealedSource<'_> {}
}
pub(super) trait QualifiedSource: private::Qualified {
    fn retained_binding(&self) -> Result<QualifiedBinding<'_>, RetainedError>;
}
/// Borrowed, private qualified facts. These fields alone grant no capability:
/// only a sealed QualifiedSource can supply them to the lifecycle.
pub(super) struct QualifiedBinding<'a> {
    owner: &'a PartitionOwner,
    io: &'a Rc<IoAdapter>,
    directory: &'a DirectoryHandle,
    facts: QualifiedFacts<'a>,
}
pub(super) struct QualifiedFacts<'a> {
    pub key: [u64; 3],
    pub name: &'a str,
    pub metadata: FileMetadata,
    pub incarnation: &'a crate::io::FileIdentity,
    pub header: &'a [u8; SEGMENT_LEN],
    pub terminal: &'a [u8; 104],
}
impl<'a> QualifiedBinding<'a> {
    pub(super) fn new(
        owner: &'a PartitionOwner,
        io: &'a Rc<IoAdapter>,
        directory: &'a DirectoryHandle,
        facts: QualifiedFacts<'a>,
    ) -> Self {
        Self {
            owner,
            io,
            directory,
            facts,
        }
    }
}
struct LogicalBinding {
    route: Binding,
    identity: StorageIdentity,
    root: RootInode,
    key: [u64; 3],
    name: [u8; 255],
    name_len: u8,
    metadata: FileMetadata,
    header: [u8; SEGMENT_LEN],
    terminal: [u8; 104],
}
impl LogicalBinding {
    fn matches(&self, source: &QualifiedBinding<'_>) -> bool {
        let route = source.owner.binding();
        self.route.owner.same_runtime(&route.owner)
            && self.route.owner.shard() == route.owner.shard()
            && self.route.partition == route.partition
            && self.route.assignment == route.assignment
            && self.route.config == route.config
            && self.route.epoch == route.epoch
            && self.identity == source.owner.identity()
            && self.root == source.owner.root().identity()
            && self.root == source.directory.root_identity()
            && self.key == source.facts.key
            && &self.name[..self.name_len as usize] == source.facts.name.as_bytes()
            && self.metadata == source.facts.metadata
            && &self.header == source.facts.header
            && &self.terminal == source.facts.terminal
    }
}
/// At most one descriptor incarnation; no new disposal task or disk admission.
pub(super) struct RetainedObject {
    binding: LogicalBinding,
    stored: Option<StoredFile>,
    disk: Option<PhysicalDisk>,
    candidate: Option<FileHandle>,
    descriptor: DescriptorState,
}
pub(super) enum DescriptorState {
    Open,
    Closing(crate::io::CloseWait),
    Closed(crate::io::PhysicalCloseWitness),
    Quarantined,
}
/// A read-only semantic borrow; accepted IO adds its own actual lifetime pin.
pub(crate) struct OpenPin<'a> {
    object: &'a RetainedObject,
    source: QualifiedBinding<'a>,
    file: FileHandle,
    _credit: Lease,
}
/// Owned read-only pin for a bounded actor capture or accepted read plan.
/// Its canonical descriptor alias excludes close until actual pin retirement.
pub(crate) struct OwnedOpenPin {
    file: FileHandle,
    length: u64,
    _credit: Lease,
}
impl OwnedOpenPin {
    pub(super) fn matches_identity(&self, identity: &crate::io::FileIdentity) -> bool {
        self.file.matches_identity(identity)
    }
    pub(super) fn prepare_read(
        &self,
        io: &Rc<IoAdapter>,
        buffer: OwnedBuffer,
        offset: u64,
    ) -> Result<crate::io::read_parts::ReadPermit, (OwnedBuffer, IoError)> {
        if offset
            .checked_add(buffer.capacity() as u64)
            .is_none_or(|end| end > self.length)
        {
            return Err((buffer, IoError::Invalid));
        }
        io.prepare_read_at(&self.file, buffer, offset)
    }
}
impl OpenPin<'_> {
    pub(super) fn into_owned(self) -> OwnedOpenPin {
        OwnedOpenPin {
            file: self.file,
            length: self.source.facts.metadata.length,
            _credit: self._credit,
        }
    }
    pub(super) fn prepare_read(
        &self,
        slot: &mut Option<OwnedBuffer>,
        offset: u64,
    ) -> Result<crate::io::read_parts::ReadPermit, IoError> {
        let buffer = slot.as_ref().ok_or(IoError::Invalid)?;
        if self.source.owner.verify_storage().is_err()
            || !self.object.binding.matches(&self.source)
            || offset
                .checked_add(buffer.capacity() as u64)
                .is_none_or(|end| end > self.source.facts.metadata.length)
        {
            return Err(IoError::Invalid);
        }
        match self.source.io.prepare_read_at(
            &self.file,
            slot.take().expect("validated input buffer"),
            offset,
        ) {
            Ok(permit) => Ok(permit),
            Err((buffer, error)) => {
                *slot = Some(buffer);
                Err(error)
            }
        }
    }
}
impl RetainedObject {
    /// Caller funds this inline representation before surrendering the source.
    /// Refusal returns its exact original descriptor/ledger pair unchanged.
    pub(super) fn adopt(
        source: &impl QualifiedSource,
        slot: &mut Option<StoredFile>,
    ) -> Result<Self, RetainedError> {
        let result = (|| {
            let stored = slot.as_ref().ok_or(RetainedError::Invalid)?;
            let s = source.retained_binding()?;
            s.owner.verify_storage().map_err(RetainedError::Owner)?;
            if s.facts.name.is_empty()
                || s.facts.name.len() > 255
                || s.facts.name == "."
                || s.facts.name == ".."
                || s.facts.name.bytes().any(|b| b == 0 || b == b'/')
                || s.facts.metadata.links != 1
                || s.facts.metadata.length < 264
                || s.directory.root_identity() != s.owner.root().identity()
                || !stored.file().matches_identity(s.facts.incarnation)
                || stored.disk().class() != Some(DiskClass::Log)
                || stored.disk().pending_destination().is_some()
                || stored.disk().charge() != Capacity::new(s.facts.metadata.length, 1)
                || stored.disk().file_identity().is_none_or(|id| {
                    !stored.file().matches_identity(id) || id.has_growth_obligations()
                })
                || !stored.file().is_exclusively_held()
            {
                return Err(RetainedError::Invalid);
            }
            let mut name = [0; 255];
            name[..s.facts.name.len()].copy_from_slice(s.facts.name.as_bytes());
            Ok(LogicalBinding {
                route: s.owner.binding().clone(),
                identity: s.owner.identity(),
                root: s.owner.root().identity(),
                key: s.facts.key,
                name,
                name_len: s.facts.name.len() as u8,
                metadata: s.facts.metadata,
                header: *s.facts.header,
                terminal: *s.facts.terminal,
            })
        })();
        match result {
            Ok(binding) => Ok(Self {
                binding,
                stored: slot.take(),
                disk: None,
                candidate: None,
                descriptor: DescriptorState::Open,
            }),
            Err(error) => Err(error),
        }
    }
    fn source<'a>(
        &self,
        source: &'a impl QualifiedSource,
    ) -> Result<QualifiedBinding<'a>, RetainedError> {
        let binding = source.retained_binding()?;
        binding
            .owner
            .verify_storage()
            .map_err(RetainedError::Owner)?;
        if !self.binding.matches(&binding) {
            return Err(RetainedError::Invalid);
        }
        Ok(binding)
    }
    pub(super) fn begin_close(
        &mut self,
        source: &impl QualifiedSource,
    ) -> Result<(), RetainedError> {
        self.source(source)?;
        if !matches!(self.descriptor, DescriptorState::Open) {
            return Err(RetainedError::Invalid);
        }
        let stored = self.stored.as_ref().ok_or(RetainedError::Invalid)?;
        if !stored.file().is_exclusively_held() {
            return Err(RetainedError::Invalid);
        }
        let wait = stored
            .file()
            .observe_close()
            .map_err(RetainedError::Io)?
            .wait();
        let (file, disk) = self
            .stored
            .take()
            .expect("open qualified file")
            .into_parts();
        self.disk = Some(disk);
        self.descriptor = DescriptorState::Closing(wait);
        drop(file);
        Ok(())
    }
    /// Preaccept the async frame before the first close mutation.
    pub(super) fn close<'a>(
        &'a mut self,
        source: &'a impl QualifiedSource,
    ) -> Result<impl Future<Output = Result<(), RetainedError>> + 'a, RetainedError> {
        let binding = self.source(source)?;
        let pool = binding
            .owner
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .clone();
        paid(&pool, async move {
            self.begin_close(source)?;
            self.finish_close().await
        })
    }
    pub(super) fn is_quarantined(&self) -> bool {
        matches!(self.descriptor, DescriptorState::Quarantined)
    }
    pub(super) fn complete_close(
        &mut self,
        source: &impl QualifiedSource,
    ) -> Result<impl Future<Output = Result<(), RetainedError>> + '_, RetainedError> {
        // Existing accepted observation may drain during Foundation Closing.
        // It needs no fresh owner admission, just its previously bound source.
        let binding = source.retained_binding()?;
        if !self.binding.matches(&binding)
            || !matches!(self.descriptor, DescriptorState::Closing(_))
        {
            return Err(RetainedError::Invalid);
        }
        let pool = binding
            .owner
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .clone();
        paid(&pool, self.finish_close())
    }
    async fn finish_close(&mut self) -> Result<(), RetainedError> {
        let result = poll_fn(|cx| {
            let DescriptorState::Closing(wait) = &mut self.descriptor else {
                unreachable!()
            };
            Pin::new(wait).poll(cx)
        })
        .await;
        match result {
            Ok(close) => {
                self.descriptor = DescriptorState::Closed(close);
                Ok(())
            }
            Err(error) => {
                self.descriptor = DescriptorState::Quarantined;
                Err(RetainedError::Io(error))
            }
        }
    }
    pub(super) fn try_pin<'a>(
        &'a self,
        source: &'a impl QualifiedSource,
    ) -> Result<OpenPin<'a>, RetainedError> {
        let source = self.source(source)?;
        if !matches!(self.descriptor, DescriptorState::Open) {
            return Err(RetainedError::Invalid);
        }
        let credit = source
            .owner
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(size_of::<OpenPin<'_>>() as u64, 1))
            .map_err(|_| RetainedError::Pressure)?;
        let file = self
            .stored
            .as_ref()
            .ok_or(RetainedError::Invalid)?
            .file()
            .try_clone()
            .map_err(RetainedError::Io)?;
        Ok(OpenPin {
            object: self,
            source,
            file,
            _credit: credit,
        })
    }
    pub(super) fn reopen<'a>(
        &'a mut self,
        source: &'a impl QualifiedSource,
    ) -> Result<impl Future<Output = Result<(), RetainedError>> + 'a, RetainedError> {
        let binding = self.source(source)?;
        if !matches!(self.descriptor, DescriptorState::Closed(_)) {
            return Err(RetainedError::Invalid);
        }
        let pool = binding
            .owner
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .clone();
        paid(&pool, self.open_verified(source))
    }
    async fn open_verified(&mut self, source: &impl QualifiedSource) -> Result<(), RetainedError> {
        let DescriptorState::Closed(close) =
            std::mem::replace(&mut self.descriptor, DescriptorState::Quarantined)
        else {
            return Err(RetainedError::Invalid);
        };
        let binding = self.source(source)?;
        let receipt = match binding
            .io
            .open_directory_file_read_only(binding.directory, binding.facts.name)
        {
            Ok(receipt) => receipt,
            Err(error) => {
                self.descriptor = DescriptorState::Closed(close);
                return Err(RetainedError::Io(error));
            }
        };
        let file = receipt
            .wait()
            .map_err(RetainedError::Io)?
            .await
            .map_err(RetainedError::Io)?
            .map_err(RetainedError::Io)?;
        receipt
            .validate_owner(binding.owner.context())
            .map_err(RetainedError::Io)?;
        drop(receipt);
        self.candidate = Some(file); // original caller retirement owns all disposal.
        let file = self.candidate.as_ref().expect("candidate");
        let metadata = named_metadata(&binding, file).await?;
        if metadata != binding.facts.metadata || metadata.links != 1 {
            return Err(RetainedError::Invalid);
        }
        let header = read_exact(&binding, file, 0, SEGMENT_LEN).await?;
        if header.as_slice() != binding.facts.header {
            return Err(RetainedError::Invalid);
        }
        let terminal = read_exact(&binding, file, metadata.length - 104, 104).await?;
        if terminal.as_slice() != binding.facts.terminal {
            return Err(RetainedError::Invalid);
        }
        if named_metadata(&binding, file).await? != metadata {
            return Err(RetainedError::Invalid);
        }
        self.source(source)?;
        let identity = file.identity().map_err(RetainedError::Io)?;
        identity
            .validate_owner(binding.owner.context())
            .map_err(RetainedError::Io)?;
        close
            .validate_owner(binding.owner.context())
            .map_err(RetainedError::Io)?;
        self.disk
            .as_mut()
            .expect("sole retained ledger")
            .rebind_closed(close, identity)
            .map_err(|_| RetainedError::Invalid)?;
        self.stored = Some(StoredFile::bound(
            self.candidate.take().expect("verified candidate"),
            self.disk.take().expect("same ledger"),
        ));
        self.descriptor = DescriptorState::Open;
        Ok(())
    }
    pub(super) fn has_live_aliases(&self) -> bool {
        self.stored
            .as_ref()
            .is_some_and(|stored| !stored.file().is_exclusively_held())
    }
    pub(super) fn is_open(&self) -> bool {
        matches!(self.descriptor, DescriptorState::Open)
    }
    pub(super) fn ledger(&self) -> &PhysicalDisk {
        self.stored.as_ref().map_or_else(
            || self.disk.as_ref().expect("retained ledger"),
            StoredFile::disk,
        )
    }
    #[cfg(test)]
    pub(super) fn descriptor(&self) -> &DescriptorState {
        &self.descriptor
    }
    /// Only the canonical internal exclusion path consumes this descriptor/ledger.
    /// No close or refund occurs here; exact namespace+close witnesses remain due.
    pub(super) fn take_excluded_stored(&mut self) -> Option<StoredFile> {
        if !matches!(self.descriptor, DescriptorState::Open) {
            return None;
        }
        let stored = self.stored.take()?;
        self.descriptor = DescriptorState::Quarantined;
        Some(stored)
    }
    pub(super) fn stored(&self) -> Option<&StoredFile> {
        self.stored.as_ref()
    }
    #[cfg(test)]
    pub(super) fn disk(&self) -> &PhysicalDisk {
        self.stored.as_ref().map_or_else(
            || self.disk.as_ref().expect("retained ledger"),
            StoredFile::disk,
        )
    }
}
async fn named_metadata(
    binding: &QualifiedBinding<'_>,
    file: &FileHandle,
) -> Result<FileMetadata, RetainedError> {
    let receipt = binding
        .io
        .named_file_metadata(binding.directory, file, binding.facts.name)
        .map_err(RetainedError::Io)?;
    let metadata = receipt
        .wait()
        .map_err(RetainedError::Io)?
        .await
        .map_err(RetainedError::Io)?
        .map_err(RetainedError::Io)?;
    receipt
        .validate_owner(binding.owner.context())
        .map_err(RetainedError::Io)?;
    Ok(metadata)
}
async fn read_exact(
    binding: &QualifiedBinding<'_>,
    file: &FileHandle,
    offset: u64,
    length: usize,
) -> Result<OwnedBuffer, RetainedError> {
    let buffer = OwnedBuffer::try_zeroed(
        binding.owner.context().memory().pool(Pool::Checkpoint),
        length,
    )
    .map_err(|_| RetainedError::Pressure)?;
    let receipt = binding
        .io
        .prepare_read_at(file, buffer, offset)
        .map_err(|(_, e)| RetainedError::Io(e))?
        .execute();
    let result = receipt
        .wait()
        .map_err(RetainedError::Io)?
        .await
        .map_err(RetainedError::Io)?;
    receipt
        .validate_owner(binding.owner.context())
        .map_err(RetainedError::Io)?;
    result
        .result
        .map_err(|e| RetainedError::Io(IoError::System(e)))?;
    if result.bytes_completed != length || result.buffer.as_slice().len() != length {
        return Err(RetainedError::Invalid);
    }
    Ok(result.buffer)
}
struct PaidRun<F> {
    work: F,
    _credit: Lease,
}
impl<F: Future> Future for PaidRun<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: structural pinning; work is never moved or replaced and drops first.
        unsafe { self.map_unchecked_mut(|s| &mut s.work) }.poll(cx)
    }
}
fn paid<F: Future>(pool: &crate::resources::Budget, work: F) -> Result<PaidRun<F>, RetainedError> {
    let credit = pool
        .try_reserve(Capacity::new(size_of::<PaidRun<F>>() as u64, 1))
        .map_err(|_| RetainedError::Pressure)?;
    Ok(PaidRun {
        work,
        _credit: credit,
    })
}
