//! Canonical owner-local ordered append machinery, below Serving.
//! Only a consumed PreparedPartition can supply the file and physical ledger.
use super::{
    PartitionOwner, PreparedPartition, StorageError,
    authority::{EpochGrant, KnownProducerAuthority},
    epoch_owned::{OwnedEpochProjection, PendingEpochStart},
    producer_owned::{
        LookupStep, OwnedProducerTable, PreparedProducer, ProducerKey, ProducerLookup,
    },
    reducer::{
        AdmissionResult, BatchReduction, BatchTransition, Duplicate, PreparedEffect, ReducerError,
        reduce_batch,
    },
    segment_inventory::{CanonicalCustody, InitialInventory, InventoryPermit, SegmentKey},
};
use crate::{
    cpu::{
        CpuFailure, FrameGroupContext, ValidatedNative,
        framing::{FramingPermit, GroupMember},
    },
    disk::OwnedGrowthClaim,
    io::{
        IoAdapter, IoError,
        append_parts::{AppendPartsBuilder, AppendPartsCompletion},
    },
    resources::{Budget, Capacity, Lease, Pool},
    routing::Binding,
};
use std::{future::poll_fn, mem::size_of, rc::Rc, task::Poll, time::Instant};

mod checkpoint;
pub(super) use checkpoint::{
    RecoveryDisposal, RecoveryPreparation, prepare_recovery_disposal, recovery_artifact_excluded,
};
mod history;
mod metadata_chain;
mod readback;
mod segment_scan;
use history::History;
mod roll;
pub use readback::{CommittedPosition, CommittedReadback, PositionQuery, ReadbackPlan};
mod driver;
pub use super::recovery::Origin as RecoveryOrigin;
pub use checkpoint::CommittedCheckpoint;
pub(crate) use driver::CoordinatorIntent;
pub use driver::{
    AppendHandle, AppendRejection, AppendTicket, CheckpointTicket, CoordinatorStateTicket,
    FlushTicket, ReadbackTicket, RollTicket, StartupStorage,
};
pub use roll::CommittedRoll;
#[cfg(test)]
pub(crate) use roll::PublicationFixture;

const HISTORY_GROUPS: usize = 128;
const MEMBERS: usize = 32;
const BYTE_TRIGGER: usize = 256 * 1024;
const COLLECTION_DELAY: std::time::Duration = std::time::Duration::from_millis(1);

#[derive(Debug)]
pub enum AppendError {
    Ownership(StorageError),
    Cpu(CpuFailure),
    Io(IoError),
    Reducer(ReducerError),
    Pressure,
    Invalid,
    Offline,
    Expired,
    NotReady,
    Closed,
    Damage,
}
impl From<super::retained_object::RetainedError> for AppendError {
    fn from(error: super::retained_object::RetainedError) -> Self {
        use super::retained_object::RetainedError;
        match error {
            RetainedError::Owner(e) => Self::Ownership(e),
            RetainedError::Io(e) => Self::Io(e),
            RetainedError::Pressure => Self::Pressure,
            RetainedError::Invalid => Self::Damage,
        }
    }
}
impl std::fmt::Display for AppendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ordered append: {self:?}")
    }
}
impl std::error::Error for AppendError {}
impl From<StorageError> for AppendError {
    fn from(e: StorageError) -> Self {
        Self::Ownership(e)
    }
}
impl From<CpuFailure> for AppendError {
    fn from(e: CpuFailure) -> Self {
        Self::Cpu(e)
    }
}
impl From<IoError> for AppendError {
    fn from(e: IoError) -> Self {
        Self::Io(e)
    }
}
impl From<ReducerError> for AppendError {
    fn from(e: ReducerError) -> Self {
        Self::Reducer(e)
    }
}

/// No writer was dispatched. The exact canonical file/disk ownership remains
/// available for an explicit caller retry; availability failure is not deletion.
pub struct AppendStartFailure {
    pub partition: PreparedPartition,
    pub error: AppendError,
    known: Option<KnownProducerAuthority>,
}
impl AppendStartFailure {
    pub fn into_parts(
        self,
    ) -> (
        PreparedPartition,
        Option<KnownProducerAuthority>,
        AppendError,
    ) {
        (self.partition, self.known, self.error)
    }
}
impl std::fmt::Debug for AppendStartFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppendStartFailure")
            .field("error", &self.error)
            .field("identity", &self.partition.evidence().identity())
            .finish()
    }
}
impl std::fmt::Display for AppendStartFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}
impl std::error::Error for AppendStartFailure {}
/// Snapshot of owner frontiers. A is speculative; only C authorizes readback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendFrontiers {
    pub l: i64,
    pub a: i64,
    pub d: i64,
    pub c: i64,
    pub source_position: u64,
    pub source_generation: u64,
    pub group_sequence: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedAppend {
    pub base_offset: i64,
    pub last_offset: i64,
    pub max_timestamp: i64,
    pub leader_epoch: i32,
    pub group_sequence: u64,
    pub seal_end: u64,
    pub image_sha256: [u8; 32],
}
#[derive(Clone, Copy, Debug)]
struct NativeRange {
    pid: i64,
    producer_epoch: i16,
    first_sequence: i32,
    last_sequence: i32,
    base: i64,
    last: i64,
    max_timestamp: i64,
    native_position: u64,
    native_bytes: usize,
    expanded_bytes: usize,
    compression: crate::codec::native::NativeCompression,
    frame: usize,
    expected_header: Option<[u8; 61]>,
}
struct CommittedGroup {
    source: SegmentKey,
    context: FrameGroupContext,
    seal_end: u64,
    sha256: [u8; 32],
    batches: [Option<NativeRange>; MEMBERS],
}
/// Qualified immutable facts from the sole source reader, without writer keys.
pub(super) struct RecoveredGroup {
    generation: u64,
    context: FrameGroupContext,
    seal_end: u64,
    sha256: [u8; 32],
    batches: [Option<NativeRange>; MEMBERS],
}
pub(super) struct RecoveredHistory {
    groups: History<RecoveredGroup>,
    credit: Lease,
    digest: sha2::Sha256,
    batches: [Option<NativeRange>; MEMBERS],
    frames: usize,
    count: usize,
}
impl RecoveredHistory {
    pub(super) fn prepare(ctx: &crate::runtime::ShardContext) -> Result<Box<Self>, AppendError> {
        use sha2::Digest;
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (HISTORY_GROUPS * size_of::<Option<RecoveredGroup>>() + size_of::<Self>()) as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        let (groups, credit) = crate::buffer::try_fixed_slots(HISTORY_GROUPS, credit)
            .map_err(|_| AppendError::Pressure)?;
        let layout = std::alloc::Layout::new::<Self>();
        // SAFETY: the exact nonzero Self allocation is funded by credit above.
        // Null leaves both paid backings owned locally for ordinary retirement.
        let pointer = unsafe { std::alloc::alloc(layout) }.cast::<Self>();
        if pointer.is_null() {
            return Err(AppendError::Pressure);
        }
        // SAFETY: pointer is aligned and owns one funded Self allocation; write
        // initializes it once, and Box retires using the same allocator/layout.
        Ok(unsafe {
            pointer.write(Self {
                groups: History::new(groups),
                credit,
                digest: sha2::Sha256::new(),
                batches: [None; MEMBERS],
                frames: 0,
                count: 0,
            });
            Box::from_raw(pointer)
        })
    }
    pub(super) async fn frame(&mut self, header: &[u8; 32], payload: &[u8]) {
        use sha2::Digest;
        self.digest.update(header);
        for bytes in payload.chunks(65_536) {
            self.digest.update(bytes);
            yield_turn().await;
        }
    }
    pub(super) fn native(
        &mut self,
        summary: &crate::codec::native::NativeSummary,
        payload: &[u8],
        position: u64,
    ) -> Result<(), AppendError> {
        if self.count == MEMBERS {
            return Err(AppendError::Damage);
        }
        let base = i64::from_be_bytes(payload[..8].try_into().unwrap());
        self.batches[self.count] = Some(NativeRange {
            pid: summary.producer_id(),
            producer_epoch: summary.producer_epoch(),
            first_sequence: summary.base_sequence(),
            last_sequence: summary.last_sequence(),
            base,
            last: base
                .checked_add(summary.last_offset_delta() as i64)
                .ok_or(AppendError::Damage)?,
            max_timestamp: summary.max_timestamp(),
            native_position: position,
            native_bytes: summary.native_bytes(),
            expanded_bytes: summary.expanded_bytes(),
            compression: summary.compression(),
            frame: self.frames,
            expected_header: Some(payload[..61].try_into().unwrap()),
        });
        self.count += 1;
        Ok(())
    }
    pub(super) fn advance_frame(&mut self) {
        self.frames += 1;
    }
    pub(super) fn seal(
        &mut self,
        generation: u64,
        seal: crate::codec::envelope::CommitSeal,
    ) -> Result<(), AppendError> {
        use sha2::Digest;
        let digest = std::mem::take(&mut self.digest).finalize().into();
        self.groups.push(RecoveredGroup {
            generation,
            context: FrameGroupContext {
                group_sequence: seal.group_sequence,
                previous_seal_end: seal.previous_seal_end,
                first_frame_ordinal: seal.first_frame_ordinal,
                previous_c: seal.previous_c,
                next_c: seal.next_c,
                leader_epoch: seal.leader_epoch,
            },
            seal_end: seal.seal_end,
            sha256: digest,
            batches: std::mem::replace(&mut self.batches, [None; MEMBERS]),
        });
        self.frames = 0;
        self.count = 0;
        Ok(())
    }
    async fn into_live(
        self: Box<Self>,
        partition: &CanonicalCustody,
    ) -> Result<(History<CommittedGroup>, Lease), AppendError> {
        // A second fixed backing is precharged before ownership moves. Each
        // group binds only to the inventory produced by this linear handoff.
        let ctx = partition.owner().context();
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (HISTORY_GROUPS * size_of::<Option<CommittedGroup>>()
                    + size_of::<History<CommittedGroup>>()
                    + size_of::<Lease>()) as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        let (slots, credit) = crate::buffer::try_fixed_slots(HISTORY_GROUPS, credit)
            .map_err(|_| AppendError::Pressure)?;
        let mut history = History::new(slots);
        let Self {
            groups,
            credit: staging_credit,
            ..
        } = *self;
        for group in groups {
            let source = partition
                .inventory
                .key_for_generation(group.generation)
                .ok_or(AppendError::Damage)?;
            history.push(CommittedGroup {
                source,
                context: group.context,
                seal_end: group.seal_end,
                sha256: group.sha256,
                batches: group.batches,
            });
            yield_turn().await;
        }
        drop(staging_credit);
        Ok((history, credit))
    }
}
// Fixed groups retain source proofs and exact effects through actual IO completion.
#[allow(clippy::large_enum_variant)]
enum Effect {
    Coordinator {
        prepared: crate::coordinator::owner::Prepared,
        frame: usize,
    },
    Producer {
        key: ProducerKey,
        prepared: PreparedEffect,
    },
    Detached {
        _row: PreparedProducer,
        _prepared: PreparedEffect,
    },
}
struct Group {
    source_generation: u64,
    cpu: FramingPermit,
    io: AppendPartsBuilder,
    growth: OwnedGrowthClaim,
    effects: [Option<Effect>; MEMBERS],
    effect_count: usize,
    epoch: Option<PendingEpochStart>,
    batches: [Option<NativeRange>; MEMBERS],
    batch_count: usize,
    native_bytes: usize,
    committed_broker_time: Option<i64>,
    oldest: Option<Instant>,
    _credit: Lease,
}
impl Group {
    fn ready(&self, now: Instant) -> bool {
        self.cpu.frame_count() == MEMBERS
            || self.native_bytes >= BYTE_TRIGGER
            || self
                .oldest
                .is_some_and(|t| now.saturating_duration_since(t) >= COLLECTION_DELAY)
    }
    fn next_context(&self) -> Result<FrameGroupContext, AppendError> {
        let previous = self.cpu.context();
        Ok(FrameGroupContext {
            group_sequence: previous
                .group_sequence
                .checked_add(1)
                .ok_or(AppendError::Invalid)?,
            previous_seal_end: previous
                .previous_seal_end
                .checked_add(self.cpu.image_len() as u64)
                .ok_or(AppendError::Invalid)?,
            first_frame_ordinal: previous
                .first_frame_ordinal
                .checked_add(self.cpu.frame_count() as u64 + 1)
                .ok_or(AppendError::Invalid)?,
            previous_c: previous.next_c,
            next_c: previous.next_c,
            leader_epoch: previous.leader_epoch,
        })
    }
}

// Sealed locally: InitialInventory deliberately implements no IO view.
trait PreflightView {
    fn owner(&self) -> &PartitionOwner;
    fn writer_file(&self) -> &crate::io::FileHandle;
    fn writer_disk(&self) -> &crate::disk::PhysicalDisk;
    fn writer_position(&self) -> u64;
    fn writer_ordinal(&self) -> u64;
    fn writer_generation(&self) -> u64;
}
impl PreflightView for PreparedPartition {
    fn owner(&self) -> &PartitionOwner {
        self.owner()
    }
    fn writer_file(&self) -> &crate::io::FileHandle {
        &self.files[0]
    }
    fn writer_disk(&self) -> &crate::disk::PhysicalDisk {
        &self.disk[0]
    }
    fn writer_position(&self) -> u64 {
        self.evidence().source_position()
    }
    fn writer_ordinal(&self) -> u64 {
        0
    }
    fn writer_generation(&self) -> u64 {
        self.evidence().segment_generation()
    }
}
impl PreflightView for CanonicalCustody {
    fn owner(&self) -> &PartitionOwner {
        self.owner()
    }
    fn writer_file(&self) -> &crate::io::FileHandle {
        self.inventory
            .row(self.writer.source)
            .expect("writer key")
            .stored()
            .file()
    }
    fn writer_disk(&self) -> &crate::disk::PhysicalDisk {
        self.inventory
            .row(self.writer.source)
            .expect("writer key")
            .stored()
            .disk()
    }
    fn writer_position(&self) -> u64 {
        self.writer.byte_position
    }
    fn writer_ordinal(&self) -> u64 {
        self.writer.next_ordinal
    }
    fn writer_generation(&self) -> u64 {
        self.writer.source.generation()
    }
}
struct Core<P = CanonicalCustody> {
    partition: P,
    manifest: checkpoint::Manifest,
    checkpoints: checkpoint::CheckpointHistory,
    io: Rc<IoAdapter>,
    epoch_grant: EpochGrant,
    producers_grant: KnownProducerAuthority,
    epochs: OwnedEpochProjection,
    producers: OwnedProducerTable,
    coordinator: Option<crate::coordinator::owner::Owner>,
    frontiers: AppendFrontiers,
    broker_time: i64,
    committed_broker_time: i64,
    history: History<CommittedGroup>,
    _history_credit: Lease,
}
impl Core<CanonicalCustody> {
    /// Only a fully resynchronized, linearly owned recovery can start this Core.
    async fn recover(
        recovered: super::recovery::StableRecovery,
        io: Rc<IoAdapter>,
        epoch_grant: EpochGrant,
        producers_grant: KnownProducerAuthority,
    ) -> Result<Self, AppendError> {
        use crate::codec::state::{Limits, RecordKind, RecordRef, ValueRef};
        use sha2::{Digest, Sha256};
        let replay = recovered.replay;
        let owner = replay.custody.owner();
        epoch_grant.validate(owner)?;
        producers_grant.validate(owner)?;
        let anchor = replay.workspace.anchor()?;
        if anchor.leader_epoch > owner.binding().epoch.get() {
            return Err(AppendError::Invalid);
        }
        let ctx = owner.context().clone();
        let mut projection =
            super::reconciliation_state::StateProjection::prepare(&replay.state, owner).map_err(
                |e| match e {
                    super::reconciliation_state::ProjectionError::Pressure => AppendError::Pressure,
                    _ => AppendError::Damage,
                },
            )?;
        while !projection.step(128).map_err(|_| AppendError::Damage)? {
            yield_turn().await;
        }
        let view = projection.finish().map_err(|_| AppendError::Damage)?;
        let fields = view.fields().map_err(|_| AppendError::Damage)?;
        let mut rows = Vec::new();
        let row_credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (fields.inventory.count as usize * size_of::<crate::codec::state::InventoryEntry>())
                    as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        rows.try_reserve_exact(fields.inventory.count as usize)
            .map_err(|_| AppendError::Pressure)?;
        for row in fields.inventory.iter() {
            let crate::codec::state::ArrayItem::Inventory(row) =
                row.map_err(|_| AppendError::Damage)?
            else {
                return Err(AppendError::Damage);
            };
            rows.push(row);
            yield_turn().await;
        }
        let record = RecordRef::payload(RecordKind::PartitionState, &replay.state.bytes()[112..]);
        let raw_inventory = record
            .fields()
            .find_map(|f| match f {
                Ok(f) if f.id == 4 => Some(Ok(f)),
                Err(e) => Some(Err(e)),
                _ => None,
            })
            .ok_or(AppendError::Damage)?
            .map_err(|_| AppendError::Damage)?;
        let cp = RecordRef::payload(RecordKind::Checkpoint, &replay.checkpoint.bytes()[112..]);
        let ValueRef::SourcePosition(source) = cp
            .field(3, Limits::default())
            .map_err(|_| AppendError::Damage)?
        else {
            return Err(AppendError::Damage);
        };
        let manifest = checkpoint::Manifest::recovered(
            &replay.state,
            &replay.checkpoint,
            fields,
            source,
            Sha256::digest(raw_inventory.bytes).into(),
        );
        let facts = replay.active_facts.ok_or(AppendError::Damage)?;
        if facts.2.anchor.c != anchor.c || facts.2.anchor.leader_epoch != anchor.leader_epoch {
            return Err(AppendError::Damage);
        }
        drop(view);
        let limit = ctx.config().raw().limits.epochs_per_partition;
        let budget = Budget::try_new(ctx.memory().pool(Pool::Checkpoint), Capacity::new(0, limit))
            .map_err(|_| AppendError::Pressure)?;
        let mut epochs = OwnedEpochProjection::prepare(&ctx, limit as usize, budget, anchor.l)?;
        while !epochs.step(128)? {
            yield_turn().await;
        }
        let mut epochs = epochs.finish().map_err(|(_, e)| AppendError::Reducer(e))?;
        for i in 0..replay.workspace.epoch_len()? {
            epochs.restore_replayed(
                replay.workspace.epoch(i)?.ok_or(AppendError::Damage)?,
                anchor.c,
            )?;
            yield_turn().await;
        }
        let mut producers = OwnedProducerTable::prepare(&ctx, owner.operations_budget().clone())?;
        while !producers.step(128)? {
            yield_turn().await;
        }
        let mut producers = producers
            .finish()
            .map_err(|(_, e)| AppendError::Reducer(e))?;
        for i in 0..replay.workspace.producer_len()? {
            let state = replay
                .workspace
                .producer_at(i)?
                .ok_or(AppendError::Damage)?;
            producers_grant.check(owner, state.producer_id)?;
            producers.restore_replayed(state.producer_id, state).await?;
        }
        let checkpoints = checkpoint::CheckpointHistory::prepare(&ctx)?;
        let inventory = InventoryPermit::prepare(
            &ctx,
            ctx.config().raw().disk.physical_objects.min(512) as usize,
        )
        .map_err(|_| AppendError::Pressure)?;
        let partition = inventory
            .attach_recovered(
                replay.custody,
                &rows,
                facts,
                source.generation,
                replay._credit,
            )
            .await
            .map_err(|_| AppendError::Damage)?;
        drop(rows);
        drop(row_credit);
        let (history, credit) = replay
            .history
            .ok_or(AppendError::Damage)?
            .into_live(&partition)
            .await?;
        let coordinator = replay.coordinator;
        if partition.owner().coordinator_role()?.is_some() != coordinator.is_some() {
            return Err(AppendError::Damage);
        }
        Ok(Self {
            partition,
            manifest,
            checkpoints,
            io,
            epoch_grant,
            producers_grant,
            epochs,
            producers,
            coordinator,
            frontiers: AppendFrontiers {
                l: anchor.l,
                a: anchor.c,
                d: anchor.c,
                c: anchor.c,
                source_position: facts.2.last_seal_end,
                source_generation: facts.2.anchor.generation,
                group_sequence: facts.2.anchor.group_sequence,
            },
            broker_time: anchor.broker_time,
            committed_broker_time: anchor.broker_time,
            history,
            _history_credit: credit,
        })
    }
}
impl Core<PreparedPartition> {
    #[allow(clippy::result_large_err)]
    async fn prepare(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        mut known: Option<KnownProducerAuthority>,
    ) -> Result<(Self, InventoryPermit), AppendStartFailure> {
        let resources = (async {
            let grant = EpochGrant::initial(&partition)?;
            if let Some(k) = known.as_ref() {
                k.validate(partition.owner())?;
            }
            let empty = if known.is_none() {
                Some(KnownProducerAuthority::empty(partition.owner())?)
            } else {
                None
            };
            let ctx = partition.owner().context();
            let epoch_limit = ctx.config().raw().limits.epochs_per_partition;
            let epoch_budget = Budget::try_new(
                ctx.memory().pool(Pool::Checkpoint),
                Capacity::new(0, epoch_limit),
            )
            .map_err(|_| AppendError::Pressure)?;
            let mut epochs =
                OwnedEpochProjection::prepare(ctx, epoch_limit as usize, epoch_budget, 0)?;
            while !epochs.step(128)? {
                yield_turn().await;
            }
            let epochs = epochs.finish().map_err(|(_, e)| AppendError::Reducer(e))?;
            let mut producers =
                OwnedProducerTable::prepare(ctx, partition.owner().operations_budget().clone())?;
            while !producers.step(128)? {
                yield_turn().await;
            }
            let producers = producers
                .finish()
                .map_err(|(_, e)| AppendError::Reducer(e))?;
            let credit = ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(
                    (size_of::<Option<CommittedGroup>>() * HISTORY_GROUPS
                        + size_of::<History<CommittedGroup>>()
                        + size_of::<Lease>()) as u64,
                    1,
                ))
                .map_err(|_| AppendError::Pressure)?;
            let (history, credit) = crate::buffer::try_fixed_slots(HISTORY_GROUPS, credit)
                .map_err(|_| AppendError::Pressure)?;
            let coordinator = if partition.owner().coordinator_role()?.is_some() {
                Some(
                    crate::coordinator::owner::Owner::prepare(ctx)
                        .map_err(|_| AppendError::Pressure)?,
                )
            } else {
                None
            };
            let checkpoints = checkpoint::CheckpointHistory::prepare(ctx)?;
            let inventory = InventoryPermit::prepare(
                ctx,
                (ctx.config().raw().disk.physical_objects.min(512)) as usize,
            )
            .map_err(|_| AppendError::Pressure)?;
            Ok::<_, AppendError>((
                grant,
                empty,
                epochs,
                producers,
                coordinator,
                History::new(history),
                credit,
                checkpoints,
                inventory,
            ))
        })
        .await;
        let (grant, empty, epochs, producers, coordinator, history, credit, checkpoints, inventory) =
            match resources {
                Ok(resources) => resources,
                Err(error) => {
                    return Err(AppendStartFailure {
                        partition,
                        known,
                        error,
                    });
                }
            };
        let known = known
            .take()
            .or(empty)
            .expect("checked authority allocation");
        let initial_broker_time = partition.evidence().initial_broker_time();
        let manifest = checkpoint::Manifest::initial(partition.evidence());
        Ok((
            Self {
                partition,
                manifest,
                checkpoints,
                io,
                epoch_grant: grant,
                producers_grant: known,
                epochs,
                producers,
                coordinator,
                frontiers: AppendFrontiers {
                    l: 0,
                    a: 0,
                    d: 0,
                    c: 0,
                    source_position: 160,
                    source_generation: 1,
                    group_sequence: 0,
                },
                broker_time: initial_broker_time,
                committed_broker_time: initial_broker_time,
                history,
                _history_credit: credit,
            },
            inventory,
        ))
    }
    #[allow(clippy::result_large_err)]
    fn into_start_failure(self, error: AppendError) -> Result<AppendStartFailure, Self> {
        if self.frontiers.a != 0
            || self.frontiers.c != 0
            || !self.history.is_empty()
            || self.partition.disk[0].charge().bytes != self.partition.evidence().source_position()
        {
            return Err(self);
        }
        Ok(AppendStartFailure {
            partition: self.partition,
            known: Some(self.producers_grant),
            error,
        })
    }
}
impl<P: PreflightView> Core<P> {
    fn initial_epoch(&mut self) -> Result<Group, AppendError> {
        let mut group = self.group(None)?;
        let owner = self.partition.owner();
        let command = self.epoch_grant.command(owner, self.frontiers.c)?;
        let effect = self.epochs.prepare_epoch(
            owner.binding().epoch.get(),
            self.frontiers.c,
            owner.binding().epoch.get(),
            self.frontiers.c,
            self.epoch_grant.catalog_revision(),
        )?;
        let member = match group.cpu.reserve_member(
            owner.context(),
            GroupMember::Command {
                command,
                effect_index: None,
            },
        ) {
            Ok(m) => m,
            Err((_, e)) => {
                self.epochs
                    .cancel_unattempted(effect)
                    .map_err(|(_, e)| AppendError::Reducer(e))?;
                return Err(AppendError::Cpu(e));
            }
        };
        let delta = member.image_len() as u64 - 104;
        let disk = match group.growth.prepare_more(owner.context().disk(), delta) {
            Ok(d) => d,
            Err(_) => {
                drop(member);
                self.epochs
                    .cancel_unattempted(effect)
                    .map_err(|(_, e)| AppendError::Reducer(e))?;
                return Err(AppendError::Pressure);
            }
        };
        let io = match group.io.reserve_extent(delta) {
            Ok(i) => i,
            Err(e) => {
                drop(disk);
                drop(member);
                self.epochs
                    .cancel_unattempted(effect)
                    .map_err(|(_, e)| AppendError::Reducer(e))?;
                return Err(AppendError::Io(e));
            }
        };
        member.commit();
        disk.commit();
        io.commit();
        group.epoch = Some(effect);
        Ok(group)
    }

    fn context(&self) -> Result<FrameGroupContext, AppendError> {
        Ok(FrameGroupContext {
            group_sequence: self
                .frontiers
                .group_sequence
                .checked_add(1)
                .ok_or(AppendError::Invalid)?,
            previous_seal_end: self.partition.writer_position(),
            first_frame_ordinal: self.partition.writer_ordinal(),
            previous_c: self.frontiers.c,
            next_c: self.frontiers.c,
            leader_epoch: self.partition.owner().binding().epoch.get(),
        })
    }
    fn group(&self, predecessor: Option<&Group>) -> Result<Group, AppendError> {
        let owner = self.partition.owner();
        owner.verify_storage()?;
        let context = match predecessor {
            Some(p) => p.next_context()?,
            None => self.context()?,
        };
        self.group_at(context, predecessor.map(|p| &p.growth))
    }
    fn group_at(
        &self,
        context: FrameGroupContext,
        predecessor: Option<&OwnedGrowthClaim>,
    ) -> Result<Group, AppendError> {
        let owner = self.partition.owner();
        owner.verify_storage()?;
        let ctx = owner.context();
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<Group>() as u64, 1))
            .map_err(|_| AppendError::Pressure)?;
        let cpu_scope = owner.admit_storage(0)?;
        let cpu = ctx
            .cpu()
            .prepare_framing(ctx, cpu_scope, context)
            .map_err(|(_, e)| AppendError::Cpu(e))?;
        let io_scope = owner.admit_storage(0)?;
        let io = self
            .io
            .preclaim_append_parts(
                self.partition.writer_file(),
                owner.root(),
                io_scope,
                context.previous_seal_end,
            )
            .map_err(|(_, e)| AppendError::Io(e))?;
        let growth = match predecessor {
            Some(p) => p.preclaim_following(ctx.disk(), 104),
            None => self.partition.writer_disk().preclaim_owned_growth(
                ctx.disk(),
                context.previous_seal_end,
                104,
            ),
        }
        .map_err(|_| AppendError::Pressure)?;
        if growth.start() != context.previous_seal_end {
            return Err(AppendError::Invalid);
        }
        Ok(Group {
            source_generation: self.partition.writer_generation(),
            cpu,
            io,
            growth,
            effects: std::array::from_fn(|_| None),
            effect_count: 0,
            epoch: None,
            batches: [None; MEMBERS],
            batch_count: 0,
            native_bytes: 0,
            committed_broker_time: None,
            oldest: None,
            _credit: credit,
        })
    }
}
impl Core<CanonicalCustody> {
    #[allow(clippy::result_large_err)]
    fn begin_admission(
        &self,
        proof: ValidatedNative,
        binding: Binding,
        time: i64,
        deadline: Instant,
        transaction: Option<crate::coordinator::owner::TransactionGrant>,
    ) -> Result<AdmissionCursor, (ValidatedNative, AppendError)> {
        if let Err(e) = self.partition.owner().check_native(&proof, &binding) {
            return Err((proof, e.into()));
        }
        if Instant::now() >= deadline {
            return Err((proof, AppendError::Expired));
        }
        if time < 0 {
            return Err((proof, AppendError::Invalid));
        }
        let pid = proof.summary().producer_id();
        if let Err(e) = self.producers_grant.check(self.partition.owner(), pid) {
            return Err((proof, e.into()));
        }
        let lookup = if pid >= 0 {
            match self.producers.begin_lookup(pid) {
                Ok(c) => Some(c),
                Err(e) => return Err((proof, e.into())),
            }
        } else {
            None
        };
        let coordinator = if proof.coordinator().is_some() {
            match self
                .coordinator
                .as_ref()
                .ok_or(AppendError::Invalid)
                .and_then(|owner| {
                    match transaction {
                        Some(grant) => owner.begin_transaction(&proof, grant),
                        None => owner.begin(&proof),
                    }
                    .map_err(coordinator_error)
                }) {
                Ok(cursor) => Some(cursor),
                Err(error) => return Err((proof, error)),
            }
        } else {
            None
        };
        Ok(AdmissionCursor {
            proof,
            binding,
            time,
            deadline,
            lookup,
            coordinator,
        })
    }
    #[allow(clippy::result_large_err)]
    fn step_admission(
        &self,
        mut cursor: AdmissionCursor,
        max_cells: usize,
    ) -> Result<AdmissionStep, (ValidatedNative, AppendError)> {
        if let Err(e) = self
            .partition
            .owner()
            .check_native(&cursor.proof, &cursor.binding)
        {
            return Err((cursor.proof, e.into()));
        }
        if Instant::now() >= cursor.deadline {
            return Err((cursor.proof, AppendError::Expired));
        }
        if max_cells == 0 {
            return Err((cursor.proof, AppendError::Invalid));
        }
        let lookup = if let Some(lookup) = cursor.lookup.take() {
            match self.producers.step_lookup(lookup, max_cells.min(128)) {
                Ok(LookupStep::Pending(c)) => {
                    cursor.lookup = Some(c);
                    return Ok(AdmissionStep::Pending(cursor));
                }
                Ok(step) => Some(step),
                Err((_, e)) => return Err((cursor.proof, e.into())),
            }
        } else {
            None
        };
        let coordinator = if let Some(work) = cursor.coordinator.take() {
            match work.step(self.partition.owner().context()) {
                Ok(crate::coordinator::owner::Step::Pending(work)) => {
                    cursor.coordinator = Some(work);
                    return Ok(AdmissionStep::Pending(cursor));
                }
                Ok(crate::coordinator::owner::Step::Ready(candidate)) => Some(candidate),
                Err(error) => return Err((cursor.proof, coordinator_error(error))),
            }
        } else {
            None
        };
        Ok(AdmissionStep::Ready(AdmissionReady {
            proof: cursor.proof,
            binding: cursor.binding,
            time: cursor.time,
            deadline: cursor.deadline,
            lookup,
            coordinator,
        }))
    }
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    async fn admit(
        &mut self,
        group: &mut Group,
        proof: ValidatedNative,
        request: &Binding,
        time: i64,
        deadline: Instant,
    ) -> Result<Admission, (ValidatedNative, AppendError)> {
        let mut cursor = self.begin_admission(proof, request.clone(), time, deadline, None)?;
        loop {
            match self.step_admission(cursor, 128)? {
                AdmissionStep::Pending(c) => {
                    cursor = c;
                    yield_turn().await;
                }
                AdmissionStep::Ready(r) => {
                    return match self.classify_admission(r)? {
                        ClassifiedAdmission::New(new) => self.commit_new_admission(group, new),
                        ClassifiedAdmission::Duplicate {
                            pid,
                            epoch,
                            duplicate,
                        } => Ok(Admission::Duplicate {
                            pid,
                            epoch,
                            duplicate,
                        }),
                    };
                }
            }
        }
    }
    // Pure retry recognition precedes every append-group resource claim.
    #[allow(clippy::result_large_err)]
    fn classify_admission(
        &mut self,
        ready: AdmissionReady,
    ) -> Result<ClassifiedAdmission, (ValidatedNative, AppendError)> {
        let proof = &ready.proof;
        let request = &ready.binding;
        let time = ready.time;
        let deadline = ready.deadline;
        if let Err(e) = self.partition.owner().check_native(proof, request) {
            return Err((ready.proof, e.into()));
        }
        if Instant::now() >= deadline {
            return Err((ready.proof, AppendError::Expired));
        }
        let summary = *proof.summary();
        let pid = summary.producer_id();
        if let Err(e) = self.producers_grant.check(self.partition.owner(), pid) {
            return Err((ready.proof, e.into()));
        }
        let base = self.frontiers.a;
        let Some(end) = base.checked_add(summary.records() as i64) else {
            return Err((ready.proof, AppendError::Invalid));
        };
        if time < 0 {
            return Err((ready.proof, AppendError::Invalid));
        }
        let time = time.max(self.broker_time);
        let transition = BatchTransition {
            epoch: summary.producer_epoch(),
            first_sequence: summary.base_sequence(),
            records: summary.records(),
            base,
            max_timestamp: summary.max_timestamp(),
            broker_time: time,
        };
        let mut activity = None;
        if pid >= 0 {
            let Some(found) = ready.lookup.as_ref() else {
                return Err((ready.proof, AppendError::Invalid));
            };
            let state = match found {
                LookupStep::Found(key) => match self.producers.get_mut(key) {
                    Ok(e) => e.projected(),
                    Err(e) => return Err((ready.proof, e.into())),
                },
                LookupStep::Vacant(_) => None,
                LookupStep::Pending(_) => unreachable!(),
            };
            if Instant::now() >= deadline {
                return Err((ready.proof, AppendError::Expired));
            }
            if let Err(e) = self.partition.owner().check_native(proof, request) {
                return Err((ready.proof, e.into()));
            }
            match reduce_batch(pid, state, transition) {
                Ok(BatchReduction::New { activity: a, .. }) => activity = Some(a),
                Ok(BatchReduction::Duplicate(range)) => {
                    let committed = match found {
                        LookupStep::Found(k) => self
                            .producers
                            .get_mut(k)
                            .unwrap()
                            .committed()
                            .is_some_and(|s| {
                                s.epoch == transition.epoch && s.ranges().any(|r| r == range)
                            }),
                        LookupStep::Vacant(_) => false,
                        LookupStep::Pending(_) => unreachable!(),
                    };
                    return Ok(ClassifiedAdmission::Duplicate {
                        pid,
                        epoch: transition.epoch,
                        duplicate: if committed {
                            Duplicate::Committed(range)
                        } else {
                            Duplicate::Pending(range)
                        },
                    });
                }
                Err(e) => return Err((ready.proof, e.into())),
            }
        }
        Ok(ClassifiedAdmission::New(NewAdmission {
            ready,
            transition,
            end,
            activity,
        }))
    }
    // Only a genuinely new batch can enter this sole append membership path.
    #[allow(clippy::result_large_err)]
    fn commit_new_admission(
        &mut self,
        group: &mut Group,
        admission: NewAdmission,
    ) -> Result<Admission, (ValidatedNative, AppendError)> {
        let NewAdmission {
            ready,
            transition,
            end,
            activity,
        } = admission;
        let proof = ready.proof;
        let deadline = ready.deadline;
        if let Err(e) = self.partition.owner().check_native(&proof, &ready.binding) {
            return Err((proof, e.into()));
        }
        if Instant::now() >= deadline {
            return Err((proof, AppendError::Expired));
        }
        if transition.base != self.frontiers.a {
            return Err((proof, AppendError::Invalid));
        }
        let summary = *proof.summary();
        let pid = summary.producer_id();
        let base = transition.base;
        let time = transition.broker_time;
        let row = match ready.lookup {
            Some(LookupStep::Found(key)) => Some(Row::Existing(key)),
            Some(LookupStep::Vacant(v)) => match self.producers.reserve_absent(v) {
                Ok(p) => Some(Row::Absent(p)),
                Err((_, e)) => return Err((proof, e.into())),
            },
            None if pid == -1 => None,
            _ => return Err((proof, AppendError::Invalid)),
        };
        let activity = activity.map(|a| (a, group.effect_count as u8));
        let frames = if pid >= 0 { 2 } else { 1 };
        if group.ready(Instant::now()) || group.cpu.frame_count() + frames > MEMBERS {
            return Err((proof, AppendError::Pressure));
        }
        let native_frame = group.cpu.frame_count();
        let old_len = group.cpu.image_len();
        let position = group.cpu.context().previous_seal_end + old_len as u64 - 104 + 32;
        let coordinator_binding = if ready.coordinator.is_some() {
            match crate::coordinator::owner::AppendBinding::capture(
                &proof,
                group.source_generation,
                group.cpu.context().group_sequence,
                native_frame,
                base,
            ) {
                Ok(binding) => Some(binding),
                Err(_) => return Err((proof, AppendError::Invalid)),
            }
        } else {
            None
        };
        let member = match group.cpu.reserve_member(
            self.partition.owner().context(),
            GroupMember::Native {
                validated: proof,
                base_offset: base,
                companion: activity,
            },
        ) {
            Ok(m) => m,
            Err((GroupMember::Native { validated, .. }, e)) => return Err((validated, e.into())),
            Err(_) => unreachable!(),
        };
        let delta = (member.image_len() - old_len) as u64;
        let ctx = self.partition.owner().context();
        let disk = match group.growth.prepare_more(ctx.disk(), delta) {
            Ok(d) => d,
            Err(_) => return Err((native(member.into_member()), AppendError::Pressure)),
        };
        let io = match group.io.reserve_extent(delta) {
            Ok(i) => i,
            Err(e) => {
                drop(disk);
                return Err((native(member.into_member()), e.into()));
            }
        };
        if Instant::now() >= deadline {
            drop(io);
            drop(disk);
            return Err((native(member.into_member()), AppendError::Expired));
        }
        // All complete plans now exist. Entry admission is the last fallible claim;
        // on refusal it preserves projected state and returns the original source.
        let effect = if let Some(candidate) = ready.coordinator {
            let Some(owner) = self.coordinator.as_mut() else {
                drop(io);
                drop(disk);
                return Err((native(member.into_member()), AppendError::Invalid));
            };
            match owner.admit(
                candidate,
                coordinator_binding.expect("qualified source binding"),
            ) {
                Ok(prepared) => Some(Effect::Coordinator {
                    prepared,
                    frame: native_frame,
                }),
                Err(_) => {
                    drop(io);
                    drop(disk);
                    return Err((native(member.into_member()), AppendError::Invalid));
                }
            }
        } else if let Some(mut row) = row {
            let outcome = match &mut row {
                Row::Existing(key) => match self.producers.get_mut(key) {
                    Ok(e) => e.admit_batch(transition),
                    Err(e) => Err(e),
                },
                Row::Absent(p) => p.entry_mut().admit_batch(transition),
            };
            let prepared = match outcome {
                Ok(AdmissionResult::New(e)) => e,
                Ok(AdmissionResult::Duplicate(_)) => unreachable!("unchanged pure transition"),
                Err(e) => {
                    drop(io);
                    drop(disk);
                    return Err((native(member.into_member()), e.into()));
                }
            };
            Some(match row {
                Row::Existing(key) => Effect::Producer { key, prepared },
                Row::Absent(p) => match self.producers.install(p, prepared) {
                    Ok((key, prepared)) => Effect::Producer { key, prepared },
                    Err((p, prepared, _)) => Effect::Detached {
                        _row: p,
                        _prepared: prepared,
                    },
                },
            })
        } else {
            None
        };
        member.commit();
        disk.commit();
        io.commit();
        let mut fatal = false;
        if let Some(effect) = effect {
            fatal = matches!(effect, Effect::Detached { .. });
            group.effects[group.effect_count] = Some(effect);
            group.effect_count += 1;
        }
        let range = NativeRange {
            pid,
            producer_epoch: summary.producer_epoch(),
            first_sequence: summary.base_sequence(),
            last_sequence: summary.last_sequence(),
            base,
            last: end - 1,
            max_timestamp: summary.max_timestamp(),
            native_position: position,
            native_bytes: summary.native_bytes(),
            expanded_bytes: summary.expanded_bytes(),
            compression: summary.compression(),
            frame: native_frame,
            expected_header: None,
        };
        group.batches[group.batch_count] = Some(range);
        group.batch_count += 1;
        group.native_bytes += summary.native_bytes();
        group.oldest.get_or_insert_with(Instant::now);
        self.frontiers.a = end;
        self.broker_time = time;
        // Only the paired ProducerActivity command persists this sampled time.
        // PID-1 native metadata contains record timestamps, not broker time.
        if pid >= 0 {
            group.committed_broker_time = Some(time);
        }
        if fatal {
            self.partition.owner_mut().fence();
            Ok(Admission::Failed)
        } else {
            Ok(Admission::New(range))
        }
    }
}
impl Core<CanonicalCustody> {
    /// One control-only group through the same framing, physical admission,
    /// synchronization and deterministic effect path as native append.
    fn expiry_group(
        &mut self,
        key: ProducerKey,
        state: super::reducer::ProducerState,
        time: i64,
    ) -> Result<Group, AppendError> {
        let mut group = self.group(None)?;
        let command = crate::codec::envelope::PartitionCommand::ProducerExpire {
            producer_id: key.producer_id(),
            expected_epoch: state.epoch,
            expected_last_offset: state
                .ranges()
                .last()
                .expect("qualified producer state")
                .last,
            expected_activity_revision: state.activity_revision,
            expiration_broker_time_ms: time,
        };
        let ctx = self.partition.owner().context();
        let member = group
            .cpu
            .reserve_member(
                ctx,
                GroupMember::Command {
                    command,
                    effect_index: Some(0),
                },
            )
            .map_err(|(_, e)| AppendError::Cpu(e))?;
        let delta = member.image_len() as u64 - 104;
        let disk = group
            .growth
            .prepare_more(ctx.disk(), delta)
            .map_err(|_| AppendError::Pressure)?;
        let io = group.io.reserve_extent(delta)?;
        // No fallible resource claim or suspension follows mutation admission.
        let effect = self
            .producers
            .get_mut(&key)?
            .admit_expiry(time, ctx.config().raw().topic.producer_expiration_ms)?;
        debug_assert_eq!(effect.command(), command);
        member.commit();
        disk.commit();
        io.commit();
        group.effects[0] = Some(Effect::Producer {
            key,
            prepared: effect,
        });
        group.effect_count = 1;
        group.committed_broker_time = Some(time);
        self.broker_time = time;
        Ok(group)
    }
    fn publish(
        &mut self,
        group: &mut PublishedGroup,
        completed: &AppendPartsCompletion,
    ) -> Result<CommittedGroup, AppendError> {
        if completed.result.is_err()
            || completed.failed_stage.is_some()
            || completed.bytes_completed != completed.group.image_len()
            || !completed.identity.matches(
                self.partition
                    .writer_disk()
                    .file_identity()
                    .ok_or(AppendError::Invalid)?,
            )
        {
            return Err(AppendError::Offline);
        }
        self.epoch_grant
            .validate_committed(self.partition.owner())?;
        self.producers_grant
            .validate_committed(self.partition.owner())?;
        if self.coordinator.is_some() && self.partition.owner().coordinator_role()?.is_none() {
            return Err(AppendError::Offline);
        }
        let context = completed.group.context();
        if group.source_generation != self.partition.writer.source.generation()
            || context != group.context
            || context.previous_c != self.frontiers.c
            || context.previous_seal_end != self.partition.writer.byte_position
            || context.group_sequence != self.frontiers.group_sequence + 1
            || context.first_frame_ordinal != self.partition.writer.next_ordinal
        {
            return Err(AppendError::Invalid);
        }
        if group.epoch.is_some() && (group.effect_count != 0 || group.frame_count != 1) {
            return Err(AppendError::Invalid);
        }
        for range in group.batches.iter_mut().flatten() {
            let header = completed
                .group
                .native_header(range.frame)
                .ok_or(AppendError::Invalid)?;
            if i64::from_be_bytes(header[0..8].try_into().unwrap()) != range.base
                || i32::from_be_bytes(header[12..16].try_into().unwrap()) != context.leader_epoch
            {
                return Err(AppendError::Invalid);
            }
            range.expected_header = Some(*header);
        }
        let next_ordinal = context
            .first_frame_ordinal
            .checked_add(group.frame_count as u64)
            .and_then(|n| n.checked_add(1))
            .ok_or(AppendError::Invalid)?;
        if let Some(epoch) = group.epoch.take() {
            let mut change = match self.epochs.commit_epoch(epoch) {
                Ok(change) => change,
                Err((epoch, e)) => {
                    group.epoch = Some(epoch);
                    return Err(e.into());
                }
            };
            if !change.step(128)? {
                return Err(AppendError::Invalid);
            }
        }
        for cell in group.effects.iter_mut().take(group.effect_count) {
            match cell.take().expect("unpublished ordered effect") {
                Effect::Coordinator { prepared, frame } => {
                    let range = group
                        .batches
                        .iter()
                        .flatten()
                        .find(|r| r.frame == frame)
                        .ok_or(AppendError::Invalid)?;
                    let coordinates = crate::coordinator::owner::Coordinates {
                        source_generation: group.source_generation,
                        group_sequence: context.group_sequence,
                        seal_end: completed.group.seal_end(),
                        command_offset: range.base,
                        seal_c: context.next_c,
                    };
                    let proof = completed
                        .group
                        .native_source(frame)
                        .ok_or(AppendError::Invalid)?;
                    let binding = crate::coordinator::owner::AppendBinding::capture(
                        proof,
                        group.source_generation,
                        context.group_sequence,
                        frame,
                        i64::from_be_bytes(
                            completed
                                .group
                                .native_header(frame)
                                .ok_or(AppendError::Invalid)?[..8]
                                .try_into()
                                .unwrap(),
                        ),
                    )
                    .map_err(|_| AppendError::Offline)?;
                    self.coordinator
                        .as_mut()
                        .ok_or(AppendError::Invalid)?
                        .publish(prepared, coordinates, binding)
                        .map_err(|_| AppendError::Offline)?;
                }

                Effect::Producer { key, prepared } => {
                    let entry = match self.producers.get_mut(&key) {
                        Ok(e) => e,
                        Err(e) => {
                            *cell = Some(Effect::Producer { key, prepared });
                            return Err(e.into());
                        }
                    };
                    if let Err((prepared, e)) = entry.commit(prepared) {
                        *cell = Some(Effect::Producer { key, prepared });
                        return Err(e.into());
                    }
                    if entry.committed().is_none() {
                        self.producers.remove_expired(&key)?;
                    }
                }
                detached @ Effect::Detached { .. } => {
                    *cell = Some(detached);
                    return Err(AppendError::Offline);
                }
            }
        }
        if let Some(time) = group.committed_broker_time {
            self.committed_broker_time = self.committed_broker_time.max(time);
        }
        self.frontiers.d = context.next_c;
        self.frontiers.c = context.next_c;
        self.frontiers.source_position = completed.group.seal_end();
        self.frontiers.group_sequence = context.group_sequence;
        self.frontiers.source_generation = group.source_generation;
        self.partition.writer.byte_position = completed.group.seal_end();
        self.partition.writer.next_ordinal = next_ordinal;
        self.partition.committed.source = self.partition.writer.source;
        self.partition.committed.byte_position = completed.group.seal_end();
        self.partition.committed.group_sequence = context.group_sequence;
        let terminal = completed
            .group
            .piece(completed.group.piece_count() - 1)
            .ok_or(AppendError::Invalid)?
            .try_into()
            .map_err(|_| AppendError::Invalid)?;
        self.partition
            .inventory
            .row_mut(self.partition.writer.source)
            .ok_or(AppendError::Invalid)?
            .remember_terminal(terminal);
        Ok(CommittedGroup {
            source: self.partition.writer.source,
            context,
            seal_end: completed.group.seal_end(),
            sha256: completed.group.sha256(),
            batches: group.batches,
        })
    }
}

impl Core<PreparedPartition> {
    #[allow(clippy::result_large_err)]
    fn into_initial(
        self,
        permit: InventoryPermit,
    ) -> Result<Core<InitialInventory>, (Self, InventoryPermit, AppendError)> {
        let Core {
            partition,
            manifest,
            checkpoints,
            io,
            epoch_grant,
            producers_grant,
            epochs,
            producers,
            coordinator,
            frontiers,
            broker_time,
            committed_broker_time,
            history,
            _history_credit,
        } = self;
        match permit.attach(partition) {
            Ok(partition) => Ok(Core {
                partition,
                manifest,
                checkpoints,
                io,
                epoch_grant,
                producers_grant,
                epochs,
                producers,
                coordinator,
                frontiers,
                broker_time,
                committed_broker_time,
                history,
                _history_credit,
            }),
            Err((permit, partition, _)) => Err((
                Core {
                    partition,
                    manifest,
                    checkpoints,
                    io,
                    epoch_grant,
                    producers_grant,
                    epochs,
                    producers,
                    coordinator,
                    frontiers,
                    broker_time,
                    committed_broker_time,
                    history,
                    _history_credit,
                },
                permit,
                AppendError::Invalid,
            )),
        }
    }
}
impl Core<InitialInventory> {
    fn activate(self) -> Core<CanonicalCustody> {
        let Core {
            partition,
            manifest,
            checkpoints,
            io,
            epoch_grant,
            producers_grant,
            epochs,
            producers,
            coordinator,
            frontiers,
            broker_time,
            committed_broker_time,
            history,
            _history_credit,
        } = self;
        Core {
            partition: partition.activate(),
            manifest,
            checkpoints,
            io,
            epoch_grant,
            producers_grant,
            epochs,
            producers,
            coordinator,
            frontiers,
            broker_time,
            committed_broker_time,
            history,
            _history_credit,
        }
    }
    fn restore(self) -> Core<PreparedPartition> {
        let Core {
            partition,
            manifest,
            checkpoints,
            io,
            epoch_grant,
            producers_grant,
            epochs,
            producers,
            coordinator,
            frontiers,
            broker_time,
            committed_broker_time,
            history,
            _history_credit,
        } = self;
        Core {
            partition: partition.restore(),
            manifest,
            checkpoints,
            io,
            epoch_grant,
            producers_grant,
            epochs,
            producers,
            coordinator,
            frontiers,
            broker_time,
            committed_broker_time,
            history,
            _history_credit,
        }
    }
}
#[cfg(test)]
impl Core<CanonicalCustody> {
    // Private core fixtures activate only after all primitive preflight succeeds.
    #[allow(clippy::result_large_err)] // Refusal returns exact original custody without allocation.
    async fn prepare(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: Option<KnownProducerAuthority>,
    ) -> Result<Self, AppendStartFailure> {
        let (core, permit) = Core::<PreparedPartition>::prepare(partition, io, known).await?;
        match core.into_initial(permit) {
            Ok(core) => Ok(core.activate()),
            Err((core, _permit, error)) => Err(core
                .into_start_failure(error)
                .ok()
                .expect("unattempted fixture")),
        }
    }
}
struct AdmissionCursor {
    proof: ValidatedNative,
    binding: Binding,
    time: i64,
    deadline: Instant,
    lookup: Option<ProducerLookup>,
    coordinator: Option<crate::coordinator::owner::Cursor>,
}
struct AdmissionReady {
    proof: ValidatedNative,
    binding: Binding,
    time: i64,
    deadline: Instant,
    lookup: Option<LookupStep>,
    coordinator: Option<crate::coordinator::owner::Candidate>,
}
#[allow(clippy::large_enum_variant)] // Charged in the one actor admission operand.
enum AdmissionStep {
    Pending(AdmissionCursor),
    Ready(AdmissionReady),
}
struct NewAdmission {
    ready: AdmissionReady,
    transition: BatchTransition,
    end: i64,
    activity: Option<crate::codec::envelope::PartitionCommand>,
}
#[allow(clippy::large_enum_variant)] // Fixed owner operand; no extra allocation.
enum ClassifiedAdmission {
    New(NewAdmission),
    Duplicate {
        pid: i64,
        epoch: i16,
        duplicate: Duplicate,
    },
}
enum Row {
    Existing(ProducerKey),
    Absent(PreparedProducer),
}
enum Admission {
    New(NativeRange),
    Duplicate {
        pid: i64,
        epoch: i16,
        duplicate: Duplicate,
    },
    Failed,
}
struct PublishedGroup {
    source_generation: u64,
    committed_broker_time: Option<i64>,
    context: FrameGroupContext,
    effects: [Option<Effect>; MEMBERS],
    effect_count: usize,
    epoch: Option<PendingEpochStart>,
    batches: [Option<NativeRange>; MEMBERS],
    frame_count: usize,
    _credit: Lease,
}
fn native(member: GroupMember) -> ValidatedNative {
    match member {
        GroupMember::Native { validated, .. } => validated,
        _ => unreachable!(),
    }
}
async fn yield_turn() {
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
    .await
}

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod enospc_tests;
#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod roll_tests;

#[cfg(test)]
mod roll_trigger_tests;

#[cfg(test)]
mod roll_fault_tests;

#[cfg(test)]
mod roll_crash_tests;

#[cfg(test)]
mod recovered_tests;

#[cfg(test)]
mod receipt_runner_tests;

#[cfg(test)]
pub(crate) use checkpoint::PublicationFixture as CheckpointPublicationFixture;

#[cfg(test)]
mod history_tests;

#[cfg(test)]
mod coordinator_recovery_tests;
#[cfg(test)]
mod coordinator_tests;

fn coordinator_error(error: crate::codec::CodecError) -> AppendError {
    match error {
        crate::codec::CodecError::Pressure => AppendError::Pressure,
        _ => AppendError::Invalid,
    }
}

#[cfg(test)]
mod coordinator_snapshot_tests;
