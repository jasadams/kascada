//! Original-file replay facts. No physical import, resume or Serving authority.
use super::{
    AdmissionScope, PartitionOwner, StorageError, reducer::ReducerError,
    replay_workspace::ReplayWorkspace, segment_inventory::StoredFile,
};
use crate::{
    buffer::{BufferError, OwnedBuffer},
    codec::{
        CodecError,
        envelope::{FRAME_LEN, FrameHeader, FrameKind, PartitionCommand, SEGMENT_LEN},
        framing_scan::{FramingEnd, FramingScan},
        state::{InventoryEntry, SourcePosition},
    },
    cpu::{CpuFailure, CpuValue, CpuWork},
    io::{FileIdentity, FileMetadata, IoAdapter, IoError},
    resources::{Capacity, Lease, Pool, ReserveError},
    runtime::ShardContext,
};
use std::{
    future::Future,
    mem::size_of,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

#[derive(Debug)]
pub(crate) enum ReplayError {
    Ownership(StorageError),
    Io(IoError),
    Cpu(CpuFailure),
    Codec(CodecError),
    Reducer(ReducerError),
    Buffer(BufferError),
    Pressure(ReserveError),
    Damage,
}
type Result<T> = std::result::Result<T, ReplayError>;

// Declaration order retires the complete inner future before its layout credit.
struct PaidRun<F> {
    work: F,
    _credit: Lease,
}
impl<F: Future> Future for PaidRun<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: work is structurally pinned: it is never replaced or moved,
        // PaidRun has no custom destructor, and field disposal drops it in place.
        unsafe { self.map_unchecked_mut(|s| &mut s.work) }.poll(cx)
    }
}
fn paid<F: Future>(pool: &crate::resources::Budget, work: F) -> Result<PaidRun<F>> {
    let credit = pool
        .try_reserve(Capacity::new(size_of::<PaidRun<F>>() as u64, 1))
        .map_err(ReplayError::Pressure)?;
    Ok(PaidRun {
        work,
        _credit: credit,
    })
}

struct Source<'f> {
    stored: &'f StoredFile,
    identity: FileIdentity,
    expected: InventoryEntry,
    metadata: Option<FileMetadata>,
    header: Option<[u8; SEGMENT_LEN]>,
    length: Option<u64>,
    framing: Option<FramingScan>,
    position: u64,
    collecting: bool,
    proof_credit: Option<Lease>,
}
/// Only the canonical complete framing and semantic EOF path constructs this.
/// Facts alone grant no custody, mutation, recovery or descriptor-close rights.
pub(super) struct SealedSource {
    pub(super) identity: FileIdentity,
    pub(super) expected: InventoryEntry,
    pub(super) metadata: FileMetadata,
    pub(super) header: [u8; SEGMENT_LEN],
    pub(super) terminal: FramingEnd,
    _credit: Lease,
}
/// Keeps one projection lineage across all source files. The caller must retain
/// canonical custody and exclusion for the complete chain; no inode is reopened.
pub(crate) struct SourceReplay<'w, 'f> {
    ctx: ShardContext,
    io: Rc<IoAdapter>,
    scope: AdmissionScope,
    workspace: &'w mut ReplayWorkspace,
    source: Option<Source<'f>>,
    previous: Option<FramingEnd>,
    sealed: Option<SealedSource>,
    failed: bool,
    terminal: bool,
    _representation: Lease,
}
impl<'w, 'f> SourceReplay<'w, 'f> {
    pub(crate) fn prepare(
        owner: &PartitionOwner,
        io: Rc<IoAdapter>,
        workspace: &'w mut ReplayWorkspace,
    ) -> Result<Self> {
        owner.verify_storage().map_err(ReplayError::Ownership)?;
        let anchor = workspace.anchor().map_err(ReplayError::Reducer)?;
        if workspace.producer_len().map_err(ReplayError::Reducer)? != 0
            || workspace.epoch_len().map_err(ReplayError::Reducer)? != 0
            || anchor.l != 0
            || anchor.c != 0
            || anchor.last_epoch.is_some()
        {
            return Err(ReplayError::Damage);
        }
        let ctx = owner.context().clone();
        if ctx.config().raw().limits.cooperative_bytes < 65_536
            || ctx.config().raw().limits.cooperative_records < 128
        {
            return Err(ReplayError::Damage);
        }
        let representation = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(size_of::<Self>() as u64, 1))
            .map_err(ReplayError::Pressure)?;
        Ok(Self {
            ctx,
            io,
            scope: owner.admit_storage(0).map_err(ReplayError::Ownership)?,
            workspace,
            source: None,
            previous: None,
            sealed: None,
            failed: false,
            terminal: false,
            _representation: representation,
        })
    }
    /// Declared inventory is a comparison operand, not trusted source authority.
    pub(crate) fn begin_source(
        &mut self,
        stored: &'f StoredFile,
        expected: InventoryEntry,
    ) -> Result<()> {
        if self.failed || self.terminal || self.source.is_some() {
            return Err(ReplayError::Damage);
        }
        // A new source consumes the prior terminal's extraction opportunity.
        // Lineage remains in `previous`; proof/control storage stays bounded.
        self.sealed = None;
        let result = (|| {
            self.scope.validate(&self.ctx).map_err(ReplayError::Cpu)?;
            if !(1..=3).contains(&expected.status)
                || expected.generation == 0
                || (expected.status == 3
                    && (expected.terminal_c < expected.base
                        || expected.terminal_seal_end <= SEGMENT_LEN as u64
                        || expected.terminal_group_sequence == 0))
                || (expected.status != 3
                    && (expected.terminal_c != -1
                        || expected.terminal_seal_end != 0
                        || expected.terminal_group_sequence != 0))
            {
                return Err(ReplayError::Damage);
            }
            let identity = stored.file().identity().map_err(ReplayError::Io)?;
            identity
                .validate_owner(&self.ctx)
                .map_err(ReplayError::Io)?;
            if identity.root() != Some(self.scope.root_inode())
                || !stored
                    .disk()
                    .file_identity()
                    .is_some_and(|d| d.matches(&identity))
            {
                return Err(ReplayError::Damage);
            }
            let anchor = self.workspace.anchor().map_err(ReplayError::Reducer)?;
            if expected.base != anchor.c || (self.previous.is_none() && expected.generation != 1) {
                return Err(ReplayError::Damage);
            }
            let proof_credit = if expected.status == 3 {
                Some(
                    self.ctx
                        .memory()
                        .pool(Pool::Checkpoint)
                        .try_reserve(Capacity::new(size_of::<SealedSource>() as u64, 1))
                        .map_err(ReplayError::Pressure)?,
                )
            } else {
                None
            };
            self.source = Some(Source {
                stored,
                identity,
                expected,
                metadata: None,
                header: None,
                length: None,
                framing: None,
                position: SEGMENT_LEN as u64,
                collecting: false,
                proof_credit,
            });
            Ok(())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    pub(super) fn take_sealed(&mut self) -> Option<SealedSource> {
        if self.failed || self.source.is_some() {
            return None;
        }
        self.sealed.take()
    }
    pub(crate) fn workspace(&self) -> Result<&ReplayWorkspace> {
        if self.failed || self.source.as_ref().is_some_and(|s| s.collecting) {
            return Err(ReplayError::Damage);
        }
        self.workspace.anchor().map_err(ReplayError::Reducer)?;
        Ok(self.workspace)
    }
    /// Each accepted future's actual resident frame is paid before polling.
    /// IO and CPU admissions retain their own inputs until actual retirement.
    pub(crate) fn next_boundary(
        &mut self,
    ) -> Result<impl Future<Output = Result<Option<SourcePosition>>> + '_> {
        if self.failed || self.source.is_none() {
            return Err(ReplayError::Damage);
        }
        let pool = self.ctx.memory().pool(Pool::Checkpoint).clone();
        let work = self.run_group();
        paid(&pool, work)
    }
    async fn run_group(&mut self) -> Result<Option<SourcePosition>> {
        // Cancellation after first poll quarantines the reader; never reset it.
        self.failed = true;
        let result = self.run_group_inner().await;
        if result.is_ok() {
            self.failed = false;
        } else {
            self.workspace.abandon_group();
        }
        result
    }
    async fn run_group_inner(&mut self) -> Result<Option<SourcePosition>> {
        self.scope
            .validate_accepted(&self.ctx)
            .map_err(ReplayError::Cpu)?;
        let source = self.source.as_mut().ok_or(ReplayError::Damage)?;
        if source.framing.is_none() {
            let metadata = self
                .io
                .file_metadata(source.stored.file())
                .map_err(ReplayError::Io)?;
            let observed = metadata
                .wait()
                .map_err(ReplayError::Io)?
                .await
                .map_err(ReplayError::Io)?
                .map_err(ReplayError::Io)?;
            metadata
                .validate_owner(&self.ctx)
                .map_err(ReplayError::Io)?;
            drop(metadata);
            if observed.links != 1
                || observed.length < SEGMENT_LEN as u64
                || (source.expected.status == 1 && observed.length != SEGMENT_LEN as u64)
                || (source.expected.status == 3
                    && observed.length != source.expected.terminal_seal_end)
            {
                return Err(ReplayError::Damage);
            }
            let bytes = read(&self.ctx, &self.io, source, 0, SEGMENT_LEN).await?;
            self.scope
                .validate_accepted(&self.ctx)
                .map_err(ReplayError::Cpu)?;
            let framing = FramingScan::new(
                bytes.as_slice(),
                self.scope.identity(),
                self.previous.map(|p| p.anchor),
            )
            .map_err(ReplayError::Codec)?;
            let header = framing.header();
            let anchor = self.workspace.anchor().map_err(ReplayError::Reducer)?;
            if header.generation != source.expected.generation
                || header.base_offset != source.expected.base
                || header.leader_epoch != anchor.leader_epoch
            {
                return Err(ReplayError::Damage);
            }
            source.header = Some(
                bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| ReplayError::Damage)?,
            );
            source.metadata = Some(observed);
            source.framing = Some(framing);
            source.length = Some(observed.length);
            return Ok(Some(SourcePosition {
                generation: header.generation,
                group_sequence: self.previous.map_or(0, |p| p.anchor.group_sequence),
                byte_position: SEGMENT_LEN as u64,
            }));
        }
        let length = source.length.ok_or(ReplayError::Damage)?;
        if source.position == length {
            let receipt = self
                .io
                .file_metadata(source.stored.file())
                .map_err(ReplayError::Io)?;
            let actual = receipt
                .wait()
                .map_err(ReplayError::Io)?
                .await
                .map_err(ReplayError::Io)?
                .map_err(ReplayError::Io)?;
            receipt.validate_owner(&self.ctx).map_err(ReplayError::Io)?;
            drop(receipt);
            if Some(actual) != source.metadata {
                return Err(ReplayError::Damage);
            }
            self.scope
                .validate_accepted(&self.ctx)
                .map_err(ReplayError::Cpu)?;
            let end = source
                .framing
                .as_ref()
                .ok_or(ReplayError::Damage)?
                .end_at(length)
                .map_err(ReplayError::Codec)?;
            let anchor = self.workspace.anchor().map_err(ReplayError::Reducer)?;
            if source.collecting
                || end.unsealed_frames != 0
                || end.anchor.c != anchor.c
                || end.anchor.leader_epoch != anchor.leader_epoch
                || (source.expected.status == 3
                    && (end.anchor.c != source.expected.terminal_c
                        || end.anchor.group_sequence != source.expected.terminal_group_sequence
                        || end.last_seal_end != source.expected.terminal_seal_end))
            {
                return Err(ReplayError::Damage);
            }
            // A successor may only follow a completely verified Sealed source.
            if source.expected.status == 3 {
                let source = self.source.take().ok_or(ReplayError::Damage)?;
                self.sealed = Some(SealedSource {
                    identity: source.identity,
                    expected: source.expected,
                    metadata: actual,
                    header: source.header.ok_or(ReplayError::Damage)?,
                    terminal: end,
                    _credit: source.proof_credit.ok_or(ReplayError::Damage)?,
                });
                self.previous = Some(end);
            } else {
                // Terminal Active/Preparing cannot be used to start a successor.
                self.previous = None;
                self.source = None;
                self.terminal = true;
            }
            return Ok(None);
        }
        if !source.collecting {
            self.workspace
                .begin_group(32)
                .map_err(ReplayError::Reducer)?;
            source.collecting = true;
        }
        loop {
            let offset = source.position;
            if offset
                .checked_add(FRAME_LEN as u64)
                .is_none_or(|n| n > length)
            {
                return Err(ReplayError::Damage);
            }
            let bytes = read(&self.ctx, &self.io, source, offset, FRAME_LEN).await?;
            let encoded: [u8; FRAME_LEN] = bytes
                .as_slice()
                .try_into()
                .map_err(|_| ReplayError::Damage)?;
            drop(bytes);
            let maximum = self.ctx.config().raw().limits.native_batch_bytes.max(72);
            let header = FrameHeader::decode(&encoded, maximum).map_err(ReplayError::Codec)?;
            let payload_offset = offset
                .checked_add(FRAME_LEN as u64)
                .ok_or(ReplayError::Damage)?;
            let end = payload_offset
                .checked_add(header.payload_length)
                .ok_or(ReplayError::Damage)?;
            if end > length {
                return Err(ReplayError::Damage);
            }
            let payload = read(
                &self.ctx,
                &self.io,
                source,
                payload_offset,
                usize::try_from(header.payload_length).map_err(|_| ReplayError::Damage)?,
            )
            .await?;
            let payload = payload
                .try_share(self.ctx.memory().pool(Pool::Checkpoint))
                .map_err(|(_, e)| ReplayError::Buffer(e))?;
            let mut framing = source
                .framing
                .as_mut()
                .ok_or(ReplayError::Damage)?
                .frame(offset, &encoded, payload.as_slice(), maximum)
                .map_err(ReplayError::Codec)?;
            turn().await;
            loop {
                let done = framing.step(65_536).map_err(ReplayError::Codec)?;
                turn().await;
                self.scope
                    .validate_accepted(&self.ctx)
                    .map_err(ReplayError::Cpu)?;
                if done {
                    break;
                }
            }
            let seal = framing.finish().map_err(ReplayError::Codec)?;
            turn().await;
            self.scope
                .validate_accepted(&self.ctx)
                .map_err(ReplayError::Cpu)?;
            match header.kind {
                FrameKind::Native => {
                    let work = CpuWork::ValidateNative {
                        input: payload.try_clone().map_err(ReplayError::Buffer)?,
                        range: 0..payload.as_slice().len(),
                        mode: crate::codec::native::NativeMode::Stored,
                        scope: Some(
                            self.scope
                                .for_work(&self.ctx, payload.as_slice().len())
                                .map_err(ReplayError::Pressure)?,
                        ),
                    };
                    let receipt = self
                        .ctx
                        .cpu()
                        .submit(&self.ctx, work)
                        .map_err(|(_, e)| ReplayError::Cpu(e))?;
                    let proof = match receipt
                        .await
                        .into_value(&self.ctx)
                        .map_err(ReplayError::Cpu)?
                    {
                        CpuValue::Native(Ok(proof)) => proof,
                        CpuValue::Failed(e) => return Err(ReplayError::Cpu(e)),
                        _ => return Err(ReplayError::Damage),
                    };
                    proof
                        .check_stored(&self.ctx, &self.scope, &payload)
                        .map_err(ReplayError::Cpu)?;
                    self.workspace
                        .native(proof.summary())
                        .map_err(ReplayError::Reducer)?;
                }
                FrameKind::PartitionCommand => self
                    .workspace
                    .command(
                        PartitionCommand::decode(payload.as_slice()).map_err(ReplayError::Codec)?,
                    )
                    .map_err(ReplayError::Reducer)?,
                FrameKind::CommitSeal => {
                    let seal = seal.ok_or(ReplayError::Damage)?;
                    self.workspace
                        .finish_group(seal)
                        .map_err(ReplayError::Reducer)?;
                    turn().await;
                    loop {
                        let done = self
                            .workspace
                            .step_apply(128)
                            .map_err(ReplayError::Reducer)?;
                        turn().await;
                        self.scope
                            .validate_accepted(&self.ctx)
                            .map_err(ReplayError::Cpu)?;
                        if done {
                            break;
                        }
                    }
                    let anchor = self.workspace.anchor().map_err(ReplayError::Reducer)?;
                    if anchor.c != seal.next_c || anchor.leader_epoch != seal.leader_epoch {
                        return Err(ReplayError::Damage);
                    }
                    source.position = end;
                    source.collecting = false;
                    return Ok(Some(SourcePosition {
                        generation: source.expected.generation,
                        group_sequence: seal.group_sequence,
                        byte_position: end,
                    }));
                }
            }
            source.position = end;
            turn().await;
            self.scope
                .validate_accepted(&self.ctx)
                .map_err(ReplayError::Cpu)?;
        }
    }
}
impl Drop for SourceReplay<'_, '_> {
    fn drop(&mut self) {
        if self.source.as_ref().is_some_and(|s| s.collecting) {
            self.workspace.abandon_group();
        }
    }
}
async fn read(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    source: &Source<'_>,
    offset: u64,
    length: usize,
) -> Result<OwnedBuffer> {
    let buffer = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), length)
        .map_err(ReplayError::Buffer)?;
    let permit = io
        .prepare_read_at(source.stored.file(), buffer, offset)
        .map_err(|(_, e)| ReplayError::Io(e))?;
    if !permit.identity().matches(&source.identity) {
        return Err(ReplayError::Damage);
    }
    let receipt = permit.execute();
    let completed = receipt
        .wait()
        .map_err(ReplayError::Io)?
        .await
        .map_err(ReplayError::Io)?;
    receipt.validate_owner(ctx).map_err(ReplayError::Io)?;
    drop(receipt);
    completed
        .result
        .map_err(|e| ReplayError::Io(IoError::System(e)))?;
    if completed.bytes_completed != length
        || completed.buffer.as_slice().len() != length
        || !source.stored.file().matches_identity(&source.identity)
    {
        return Err(ReplayError::Damage);
    }
    Ok(completed.buffer)
}
async fn turn() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

#[cfg(test)]
mod failure_tests;
#[cfg(test)]
mod tests;
