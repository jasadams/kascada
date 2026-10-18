//! Original-file replay facts. No physical import, resume or Serving authority.
mod coordinator;
use super::{
    AdmissionScope, PartitionOwner, StorageError, reducer::ReducerError,
    replay_workspace::ReplayWorkspace, segment_inventory::StoredFile,
};
use crate::{
    buffer::{BufferError, OwnedBuffer},
    codec::{
        CodecError,
        envelope::{FRAME_LEN, FrameKind, PartitionCommand, SEGMENT_LEN},
        framing_scan::{FramingEnd, FramingScan},
        state::{InventoryEntry, SourcePosition},
    },
    cpu::{CpuFailure, CpuValue, CpuWork},
    io::{FileIdentity, FileMetadata, IoAdapter, IoError},
    resources::{Capacity, Lease, Pool, ReserveError},
    runtime::ShardContext,
};
use coordinator::CoordinatorReplay;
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
fn paid<F: Future>(pool: &crate::resources::Budget, work: F) -> Result<PaidRun<Pin<Box<F>>>> {
    let bytes = size_of::<F>()
        .checked_add(size_of::<PaidRun<Pin<Box<F>>>>())
        .ok_or(ReplayError::Damage)?;
    let credit = pool
        .try_reserve(Capacity::new(bytes as u64, 1))
        .map_err(ReplayError::Pressure)?;
    Ok(PaidRun {
        work: Box::pin(work),
        _credit: credit,
    })
}

struct Source {
    file: crate::io::FileHandle,
    terminal_bytes: [u8; 104],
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
    pub(super) terminal_bytes: [u8; 104],
    _credit: Lease,
}
/// Private source-reader proof of an eligible final speculative extent.
/// Only synchronized recovery consumes it; facts confer no write authority.
pub(super) struct ActiveTail {
    pub(super) identity: FileIdentity,
    pub(super) metadata: FileMetadata,
    pub(super) retain: u64,
    _qualified: (),
}
/// Keeps one projection lineage across all source files. The caller must retain
/// canonical custody and exclusion for the complete chain; no inode is reopened.
pub(crate) struct SourceReplay<'w> {
    ctx: ShardContext,
    io: Rc<IoAdapter>,
    scope: AdmissionScope,
    workspace: &'w mut ReplayWorkspace,
    source: Option<Source>,
    previous: Option<FramingEnd>,
    sealed: Option<SealedSource>,
    failed: bool,
    terminal: bool,
    checkpoint: Option<SourcePosition>,
    historical_anchor: Option<super::replay_group::ReplayAnchor>,
    cropped: bool,
    crash_tail: bool,
    tail: Option<ActiveTail>,
    writer_history: Option<Box<super::append::RecoveredHistory>>,
    active_facts: Option<([u8; 160], [u8; 104], FramingEnd)>,
    historical_group: Option<super::replay_group::GroupReplay>,
    coordinator: Option<CoordinatorReplay>,
    _representation: Lease,
}
impl<'w> SourceReplay<'w> {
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
            scope: owner.admit_replay().map_err(ReplayError::Ownership)?,
            workspace,
            source: None,
            previous: None,
            sealed: None,
            failed: false,
            terminal: false,
            checkpoint: None,
            historical_anchor: None,
            cropped: false,
            crash_tail: false,
            tail: None,
            active_facts: None,
            writer_history: None,
            historical_group: None,
            coordinator: None,
            _representation: representation,
        })
    }
    /// Same canonical reader, with historical structural validation before the
    /// independently qualified required checkpoint. No historical PID state.
    pub(crate) fn prepare_checkpoint(
        owner: &PartitionOwner,
        io: Rc<IoAdapter>,
        workspace: &'w mut ReplayWorkspace,
        checkpoint: SourcePosition,
        origin_epoch: i32,
        origin_broker_time: i64,
    ) -> Result<Self> {
        owner.verify_storage().map_err(ReplayError::Ownership)?;
        workspace.anchor().map_err(ReplayError::Reducer)?;
        let ctx = owner.context().clone();
        if origin_epoch < 0
            || origin_broker_time < 0
            || ctx.config().raw().limits.cooperative_bytes < 65_536
            || ctx.config().raw().limits.cooperative_records < 128
        {
            return Err(ReplayError::Damage);
        }
        let representation = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<Self>() + super::replay_workspace::ReplayWorkspace::operand_bytes())
                    as u64,
                1,
            ))
            .map_err(ReplayError::Pressure)?;
        Ok(Self {
            scope: owner.admit_replay().map_err(ReplayError::Ownership)?,
            ctx,
            io,
            workspace,
            source: None,
            previous: None,
            sealed: None,
            failed: false,
            terminal: false,
            checkpoint: Some(checkpoint),
            historical_anchor: Some(super::replay_group::ReplayAnchor {
                l: 0,
                c: 0,
                leader_epoch: origin_epoch,
                broker_time: origin_broker_time,
                last_epoch: None,
            }),
            cropped: false,
            crash_tail: false,
            tail: None,
            active_facts: None,
            writer_history: None,
            historical_group: None,
            coordinator: None,
            _representation: representation,
        })
    }
    /// Continue only the exact qualified Sealed predecessor and existing reducer
    /// lineage. The successor still goes through canonical framing/EOF checks.
    pub(super) fn after_sealed(
        owner: &PartitionOwner,
        io: Rc<IoAdapter>,
        workspace: &'w mut ReplayWorkspace,
        proof: &SealedSource,
        history: Option<Box<super::append::RecoveredHistory>>,
    ) -> Result<Self> {
        owner.verify_storage().map_err(ReplayError::Ownership)?;
        let ctx = owner.context().clone();
        proof
            .identity
            .validate_owner(&ctx)
            .map_err(ReplayError::Io)?;
        let anchor = workspace.anchor().map_err(ReplayError::Reducer)?;
        if proof.identity.root() != Some(owner.root().identity())
            || proof.expected.status != 3
            || proof.terminal.unsealed_frames != 0
            || proof.terminal.anchor.c != anchor.c
            || proof.terminal.anchor.leader_epoch != anchor.leader_epoch
            || history.is_none()
        {
            return Err(ReplayError::Damage);
        }
        let representation = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<Self>() + ReplayWorkspace::operand_bytes()) as u64,
                1,
            ))
            .map_err(ReplayError::Pressure)?;
        Ok(Self {
            scope: owner.admit_replay().map_err(ReplayError::Ownership)?,
            ctx,
            io,
            workspace,
            source: None,
            previous: Some(proof.terminal),
            sealed: None,
            failed: false,
            terminal: false,
            checkpoint: None,
            historical_anchor: None,
            cropped: false,
            crash_tail: false,
            tail: None,
            writer_history: history,
            active_facts: None,
            historical_group: None,
            coordinator: None,
            _representation: representation,
        })
    }
    pub(super) async fn enable_coordinator(
        &mut self,
        owner: &PartitionOwner,
        snapshot: &super::snapshot_inspection::QualifiedSnapshot,
    ) -> Result<()> {
        let mut coordinator = CoordinatorReplay::prepare(&self.ctx)?;
        coordinator.restore(&self.ctx, owner, snapshot).await?;
        self.coordinator = Some(coordinator);
        Ok(())
    }
    pub(super) fn take_coordinator(&mut self) -> Result<Option<crate::coordinator::owner::Owner>> {
        self.coordinator
            .take()
            .map(CoordinatorReplay::finish)
            .transpose()
    }
    pub(super) fn allow_crash_tail(&mut self) {
        self.crash_tail = true;
    }
    pub(super) fn capture_writer_history(&mut self) -> Result<()> {
        self.writer_history = Some(
            super::append::RecoveredHistory::prepare(&self.ctx)
                .map_err(|_| ReplayError::Pressure(ReserveError::Exhausted))?,
        );
        Ok(())
    }
    pub(super) fn take_writer_history(&mut self) -> Option<Box<super::append::RecoveredHistory>> {
        self.writer_history.take()
    }
    pub(super) fn take_active_facts(&mut self) -> Option<([u8; 160], [u8; 104], FramingEnd)> {
        self.active_facts.take()
    }
    pub(super) fn take_tail(&mut self) -> Option<ActiveTail> {
        self.tail.take()
    }
    async fn finish_tail(&mut self) -> Result<Option<SourcePosition>> {
        let source = self.source.as_ref().ok_or(ReplayError::Damage)?;
        if !self.crash_tail || source.expected.status != 2 || self.checkpoint.is_some() {
            return Err(ReplayError::Damage);
        }
        let end = source
            .framing
            .as_ref()
            .ok_or(ReplayError::Damage)?
            .end_at(source.position)
            .map_err(ReplayError::Codec)?;
        let receipt = self
            .io
            .file_metadata(&source.file)
            .map_err(ReplayError::Io)?;
        let actual = receipt
            .wait()
            .map_err(ReplayError::Io)?
            .await
            .map_err(ReplayError::Io)?
            .map_err(ReplayError::Io)?;
        receipt.validate_owner(&self.ctx).map_err(ReplayError::Io)?;
        if Some(actual) != source.metadata || end.last_seal_end >= actual.length {
            return Err(ReplayError::Damage);
        }
        self.scope
            .validate_accepted(&self.ctx)
            .map_err(ReplayError::Cpu)?;
        if source.collecting {
            self.workspace
                .discard_unsealed()
                .map_err(ReplayError::Reducer)?;
        }
        let anchor = self.workspace.anchor().map_err(ReplayError::Reducer)?;
        if anchor.c != end.anchor.c || anchor.leader_epoch != end.anchor.leader_epoch {
            return Err(ReplayError::Damage);
        }
        if let Some(coordinator) = self.coordinator.as_mut() {
            coordinator.discard_tail().await;
        }
        let source = self.source.take().ok_or(ReplayError::Damage)?;
        self.active_facts = Some((
            source.header.ok_or(ReplayError::Damage)?,
            source.terminal_bytes,
            end,
        ));
        self.tail = Some(ActiveTail {
            identity: source.identity,
            metadata: actual,
            retain: end.last_seal_end,
            _qualified: (),
        });
        self.previous = None;
        self.terminal = true;
        Ok(None)
    }
    fn anchor(&self) -> Result<super::replay_group::ReplayAnchor> {
        if let Some(anchor) = self.historical_anchor {
            Ok(anchor)
        } else {
            self.workspace.anchor().map_err(ReplayError::Reducer)
        }
    }
    fn inspect_checkpoint_boundary(&mut self, position: SourcePosition) -> Result<()> {
        if let Some(expected) = self.checkpoint {
            if expected == position {
                let historical = self.historical_anchor.ok_or(ReplayError::Damage)?;
                let restored = self.workspace.anchor().map_err(ReplayError::Reducer)?;
                if historical.c != restored.c
                    || historical.leader_epoch != restored.leader_epoch
                    || historical.broker_time > restored.broker_time
                    || (!self.cropped && historical.broker_time != restored.broker_time)
                {
                    return Err(ReplayError::Damage);
                }
                self.checkpoint = None;
                self.historical_anchor = None;
            } else if position.generation > expected.generation
                || (position.generation == expected.generation
                    && position.byte_position > expected.byte_position)
            {
                return Err(ReplayError::Damage);
            }
        }
        Ok(())
    }
    /// Declared inventory is a comparison operand, not trusted source authority.
    pub(crate) fn begin_source(
        &mut self,
        stored: &StoredFile,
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
            if self.previous.is_none() && self.checkpoint.is_some() && expected.generation != 1 {
                self.cropped = true;
                self.historical_anchor
                    .as_mut()
                    .ok_or(ReplayError::Damage)?
                    .c = expected.base;
                self.historical_anchor
                    .as_mut()
                    .ok_or(ReplayError::Damage)?
                    .broker_time = 0;
            }
            let anchor = self.anchor()?;
            if expected.base != anchor.c
                || (self.previous.is_none() && expected.generation != 1 && !self.cropped)
            {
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
                file: stored.file().try_clone().map_err(ReplayError::Io)?,
                terminal_bytes: [0; 104],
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
        if self.failed
            || self.checkpoint.is_some()
            || self.source.as_ref().is_some_and(|s| s.collecting)
        {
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
        let current_anchor = self.anchor()?;
        let source = self.source.as_mut().ok_or(ReplayError::Damage)?;
        if source.framing.is_none() {
            let metadata = self
                .io
                .file_metadata(&source.file)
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
            let framing = if self.cropped && self.previous.is_none() {
                FramingScan::retained(bytes.as_slice(), self.scope.identity())
            } else {
                FramingScan::new(
                    bytes.as_slice(),
                    self.scope.identity(),
                    self.previous.map(|p| p.anchor),
                )
            }
            .map_err(ReplayError::Codec)?;
            let header = framing.header();
            let anchor = if self.cropped && self.previous.is_none() {
                let historical = self.historical_anchor.as_mut().ok_or(ReplayError::Damage)?;
                historical.leader_epoch = header.leader_epoch;
                *historical
            } else {
                current_anchor
            };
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
            let position = SourcePosition {
                generation: header.generation,
                group_sequence: self.previous.map_or(0, |p| p.anchor.group_sequence),
                byte_position: SEGMENT_LEN as u64,
            };
            self.inspect_checkpoint_boundary(position)?;
            return Ok(Some(position));
        }
        let length = source.length.ok_or(ReplayError::Damage)?;
        if source.position == length && source.collecting {
            return self.finish_tail().await;
        }
        if source.position == length {
            let receipt = self
                .io
                .file_metadata(&source.file)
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
            let anchor = current_anchor;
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
                    terminal_bytes: source.terminal_bytes,
                    _credit: source.proof_credit.ok_or(ReplayError::Damage)?,
                });
                self.previous = Some(end);
            } else {
                // Terminal Active/Preparing cannot be used to start a successor.
                self.active_facts = Some((
                    source.header.ok_or(ReplayError::Damage)?,
                    source.terminal_bytes,
                    end,
                ));
                self.previous = None;
                self.source = None;
                self.terminal = true;
            }
            return Ok(None);
        }
        if !source.collecting {
            if let Some(anchor) = self.historical_anchor {
                self.historical_group = Some(
                    super::replay_group::GroupReplay::structural(anchor, 32)
                        .map_err(ReplayError::Reducer)?,
                );
            } else {
                self.workspace
                    .begin_group(32)
                    .map_err(ReplayError::Reducer)?;
            }
            source.collecting = true;
        }
        loop {
            let offset = source.position;
            if offset
                .checked_add(FRAME_LEN as u64)
                .is_none_or(|n| n > length)
            {
                return self.finish_tail().await;
            }
            let bytes = read(&self.ctx, &self.io, source, offset, FRAME_LEN).await?;
            let encoded: [u8; FRAME_LEN] = bytes
                .as_slice()
                .try_into()
                .map_err(|_| ReplayError::Damage)?;
            drop(bytes);
            let maximum = self.ctx.config().raw().limits.native_batch_bytes.max(72);
            let header = source
                .framing
                .as_ref()
                .ok_or(ReplayError::Damage)?
                .next_header(offset, &encoded, maximum)
                .map_err(ReplayError::Codec)?;
            let payload_offset = offset
                .checked_add(FRAME_LEN as u64)
                .ok_or(ReplayError::Damage)?;
            let end = payload_offset
                .checked_add(header.payload_length)
                .ok_or(ReplayError::Damage)?;
            if end > length {
                return self.finish_tail().await;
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
            if let Some(history) = self.writer_history.as_mut() {
                history.frame(&encoded, payload.as_slice()).await;
            }
            match header.kind {
                FrameKind::Native => {
                    let work = CpuWork::ValidateNative {
                        input: payload.try_clone().map_err(ReplayError::Buffer)?,
                        range: 0..payload.as_slice().len(),
                        mode: crate::codec::native::NativeMode::Stored,
                        scope: Some(
                            self.scope
                                .for_replay_work(&self.ctx, payload.as_slice().len())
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
                    if let Some(history) = self.writer_history.as_mut() {
                        history
                            .native(proof.summary(), payload.as_slice(), payload_offset)
                            .map_err(|_| ReplayError::Damage)?;
                    }
                    if let Some(group) = self.historical_group.as_mut() {
                        group
                            .native(proof.summary())
                            .map_err(ReplayError::Reducer)?;
                    } else {
                        self.workspace
                            .native(proof.summary())
                            .map_err(ReplayError::Reducer)?;
                    }
                    if let Some(coordinator) = self.coordinator.as_mut() {
                        coordinator.native(&self.ctx, proof, header.ordinal).await?;
                    }
                }
                FrameKind::PartitionCommand => {
                    let command =
                        PartitionCommand::decode(payload.as_slice()).map_err(ReplayError::Codec)?;
                    if let Some(group) = self.historical_group.as_mut() {
                        group.command(command, None).map_err(ReplayError::Reducer)?;
                    } else {
                        self.workspace
                            .command(command)
                            .map_err(ReplayError::Reducer)?;
                    }
                }
                FrameKind::CommitSeal => {
                    source.terminal_bytes[..FRAME_LEN].copy_from_slice(&encoded);
                    source.terminal_bytes[FRAME_LEN..].copy_from_slice(payload.as_slice());
                    let seal = seal.ok_or(ReplayError::Damage)?;
                    let historical = self.historical_group.is_some();
                    if let Some(group) = self.historical_group.take() {
                        let projection = group.finish(seal).map_err(ReplayError::Reducer)?;
                        self.historical_anchor = Some(projection.anchor());
                    } else {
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
                    }
                    if let Some(coordinator) = self.coordinator.as_mut() {
                        coordinator
                            .seal(&self.ctx, source.expected.generation, seal, !historical)
                            .await?;
                    }
                    if let Some(history) = self.writer_history.as_mut() {
                        history
                            .seal(source.expected.generation, seal)
                            .map_err(|_| ReplayError::Pressure(ReserveError::Exhausted))?;
                    }
                    source.position = end;
                    source.collecting = false;
                    let position = SourcePosition {
                        generation: source.expected.generation,
                        group_sequence: seal.group_sequence,
                        byte_position: end,
                    };
                    self.inspect_checkpoint_boundary(position)?;
                    return Ok(Some(position));
                }
            }
            if let Some(history) = self.writer_history.as_mut() {
                history.advance_frame();
            }
            source.position = end;
            if end == length {
                return self.finish_tail().await;
            }
            turn().await;
            self.scope
                .validate_accepted(&self.ctx)
                .map_err(ReplayError::Cpu)?;
        }
    }
}
impl Drop for SourceReplay<'_> {
    fn drop(&mut self) {
        if self.source.as_ref().is_some_and(|s| s.collecting) {
            self.workspace.abandon_group();
        }
    }
}
async fn read(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    source: &Source,
    offset: u64,
    length: usize,
) -> Result<OwnedBuffer> {
    let buffer = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), length)
        .map_err(ReplayError::Buffer)?;
    let permit = io
        .prepare_read_at(&source.file, buffer, offset)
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
    // Physical receipt retirement is distinct from joining its tracked task.
    // Reap a fixed runtime quantum per read, so an arbitrarily many-frame
    // group cannot accumulate terminal task credits behind retained artifacts.
    ctx.reap_bounded()
        .map_err(|_| ReplayError::Io(IoError::TaskFailed))?;
    completed
        .result
        .map_err(|e| ReplayError::Io(IoError::System(e)))?;
    if completed.bytes_completed != length
        || completed.buffer.as_slice().len() != length
        || !&source.file.matches_identity(&source.identity)
    {
        return Err(ReplayError::Damage);
    }
    Ok(completed.buffer)
}
pub(super) async fn turn() {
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
pub(crate) mod tests;

#[cfg(test)]
thread_local! {
    pub(crate) static COORDINATOR_PAUSE: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}
