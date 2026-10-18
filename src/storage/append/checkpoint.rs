//! Owner-local canonical manifest authority. Creation evidence stays immutable.
#[path = "../internal_reclaim.rs"]
mod internal_reclaim;
use super::*;
use crate::codec::state::{CheckpointReference, InventoryEntry, SourcePosition};
use crate::{
    cpu::{
        CheckpointMetadata, CheckpointStaging, CpuReceipt, CpuWork, EncodedCheckpoint,
        InventoryCaptureSummary, StateMetadata,
    },
    resources::Count,
    storage::{
        epoch_owned::{EpochCaptureCursor, EpochCapturePermit},
        producer_owned::{ProducerCaptureCursor, ProducerCapturePermit},
    },
};
use crate::{
    disk::{BoundPendingPhysicalDisk, DiskClass, PhysicalDisk},
    io::{
        FileHandle, OwnedOperation, Receipt,
        publication::{PublicationPolicy, PublicationSessionPermit, SessionFile, StatePredecessor},
    },
    runtime::{ShardContext, TaskPermit},
    storage::AdmissionScope,
};
use std::{future::Future, pin::Pin, task::Context};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedCheckpoint {
    pub generation: u64,
    pub state_revision: u64,
    pub checkpoint_revision: u64,
    pub l: i64,
    pub c: i64,
    pub source: SourcePosition,
    pub checkpoint_sha256: [u8; 32],
    pub state_sha256: [u8; 32],
}

const RETAINED_CHECKPOINTS: usize = 128;
pub(super) struct RetainedCheckpoint {
    _file: FileHandle,
    _disk: PhysicalDisk,
}
pub(super) struct CheckpointHistory {
    files: Vec<RetainedCheckpoint>,
    _credit: Lease,
}
impl CheckpointHistory {
    pub(super) fn prepare(ctx: &ShardContext) -> Result<Self, AppendError> {
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<RetainedCheckpoint>() * RETAINED_CHECKPOINTS + size_of::<Self>()) as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        let (files, credit) = crate::buffer::try_fixed_slots(RETAINED_CHECKPOINTS, credit)
            .map_err(|_| AppendError::Pressure)?;
        Ok(Self {
            files,
            _credit: credit,
        })
    }
}

/// These values describe the canonical state file, not the current append tail.
/// Only actual state publication may replace this owner-local record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Manifest {
    revision: u64,
    checkpoint_revision: u64,
    high_water: u64,
    checkpoint: CheckpointReference,
    // Source generation belongs to the qualified immutable checkpoint, while
    // CheckpointReference.generation names the checkpoint object itself.
    checkpoint_source: SourcePosition,
    inventory: InventoryCaptureSummary,
    active_generation: u64,
    hash: [u8; 32],
    lifecycle_operation: [u8; 16],
    config_revision: u64,
}
impl Manifest {
    pub(super) fn recovered(
        state: &super::super::snapshot_inspection::QualifiedSnapshot,
        checkpoint: &super::super::snapshot_inspection::QualifiedSnapshot,
        fields: &super::super::reconciliation_state::StateFields<'_>,
        source: SourcePosition,
        inventory_hash: [u8; 32],
    ) -> Self {
        Self {
            revision: state.header().revision,
            checkpoint_revision: checkpoint.header().revision,
            high_water: fields.high_water,
            checkpoint: fields.checkpoint,
            checkpoint_source: source,
            inventory: InventoryCaptureSummary {
                structural_version: 0,
                count: fields.inventory.count,
                expected_encoded_sha256: inventory_hash,
            },
            active_generation: fields.active_generation,
            hash: state.sha256(),
            lifecycle_operation: fields.lifecycle_operation,
            config_revision: fields.format_revision,
        }
    }
    pub(super) fn initial(e: &super::super::PreparedStorage) -> Self {
        Self {
            revision: e.state_revision(),
            checkpoint_revision: e.checkpoint_revision(),
            high_water: e.generation_high_water(),
            checkpoint: CheckpointReference {
                generation: e.checkpoint_generation(),
                c: e.c(),
                group_sequence: e.group_sequence(),
                byte_position: e.source_position(),
                sha256: e.checkpoint_sha256(),
            },
            checkpoint_source: SourcePosition {
                generation: e.segment_generation(),
                group_sequence: e.group_sequence(),
                byte_position: e.source_position(),
            },
            inventory: InventoryCaptureSummary {
                structural_version: 0,
                count: 1,
                expected_encoded_sha256: e.inventory_sha256(),
            },
            active_generation: e.segment_generation(),
            hash: e.state_sha256(),
            lifecycle_operation: e.operation(),
            config_revision: e.config_revision(),
        }
    }
}

/// Checked scalar names/revisions; the physical barrier still supplies authority.
#[derive(Clone, Copy)]
pub(super) struct GenerationReservation {
    pub(super) generation: u64,
    pub(super) intent_revision: u64,
    pub(super) final_revision: u64,
}
impl Manifest {
    pub(super) fn reserve_generation(self) -> Result<GenerationReservation, AppendError> {
        Ok(GenerationReservation {
            generation: self.high_water.checked_add(1).ok_or(AppendError::Invalid)?,
            intent_revision: self.revision.checked_add(1).ok_or(AppendError::Invalid)?,
            final_revision: self.revision.checked_add(2).ok_or(AppendError::Invalid)?,
        })
    }
    pub(super) fn roll_metadata(self, l: i64) -> StateMetadata {
        StateMetadata {
            generation_high_water: self.high_water,
            state_revision: self.revision,
            l,
            active_generation: self.active_generation,
            inventory: self.inventory,
            previous_checkpoint: self.checkpoint,
            lifecycle_operation: self.lifecycle_operation,
            format_config_revision: self.config_revision,
        }
    }
    pub(super) fn hash(self) -> [u8; 32] {
        self.hash
    }
    pub(super) fn checkpoint_source(self) -> SourcePosition {
        self.checkpoint_source
    }
    pub(super) fn apply_roll(
        self,
        names: GenerationReservation,
        inventory: InventoryCaptureSummary,
        hash: [u8; 32],
    ) -> Self {
        Self {
            revision: names.final_revision,
            high_water: names.generation,
            active_generation: names.generation,
            inventory,
            hash,
            ..self
        }
    }
}

/// In-memory reservation is not a durable generation grant. The later burn
/// capability must be created from a validated actual state publication.
pub(super) struct Reservation {
    previous: Manifest,
    generation: u64,
    burn_revision: u64,
    final_revision: u64,
    checkpoint_revision: u64,
    final_structural_version: u64,
    operation: [u8; 16],
}
impl Reservation {
    fn new(previous: Manifest, operation: [u8; 16]) -> Result<Self, AppendError> {
        if operation == [0; 16] {
            return Err(AppendError::Invalid);
        }
        let names = previous.reserve_generation()?;
        Ok(Self {
            previous,
            generation: names.generation,
            burn_revision: names.intent_revision,
            final_revision: names.final_revision,
            checkpoint_revision: previous
                .checkpoint_revision
                .checked_add(1)
                .ok_or(AppendError::Invalid)?,
            final_structural_version: previous
                .inventory
                .structural_version
                .checked_add(2)
                .ok_or(AppendError::Invalid)?,
            operation,
        })
    }
    fn metadata(
        &self,
        boundary: CaptureBoundary,
        identity: crate::codec::envelope::StorageIdentity,
    ) -> (CheckpointMetadata, StateMetadata) {
        (
            CheckpointMetadata {
                identity,
                revision: self.checkpoint_revision,
                l: boundary.replacement_l,
                c: boundary.c,
                source: boundary.source,
                last_broker_time: boundary.broker_time,
            },
            StateMetadata {
                generation_high_water: self.generation,
                state_revision: self.previous.revision,
                l: boundary.l,
                active_generation: self.previous.active_generation,
                inventory: self.previous.inventory,
                previous_checkpoint: self.previous.checkpoint,
                lifecycle_operation: self.previous.lifecycle_operation,
                format_config_revision: self.previous.config_revision,
            },
        )
    }
}

pub(super) struct CapturePreparation {
    reservation: Reservation,
    staging: CheckpointStaging,
    producer: ProducerCapturePermit,
    epoch: EpochCapturePermit,
    scope: AdmissionScope,
    committed: SourcePin,
    writer: Option<SourcePin>,
    snapshot: Lease,
    credit: Lease,
    prefix_cut: Option<super::super::segment_inventory::PrefixCut>,
}
pub(super) struct ActiveCapture {
    reservation: Reservation,
    boundary: CaptureBoundary,
    staging: CheckpointStaging,
    producer: ProducerCaptureCursor,
    epoch: EpochCaptureCursor,
    coordinator: Option<crate::coordinator::owner::SnapshotCapture>,
    producer_done: bool,
    epoch_done: bool,
    inventory_index: usize,
    inventory_done: bool,
    scope: AdmissionScope,
    context: CaptureContext,
}
pub(super) struct CaptureContext {
    pub(super) reservation: Option<Reservation>,
    pub(super) boundary: CaptureBoundary,
    source_key: SegmentKey,
    _source: super::super::segment_inventory::SegmentPin,
    _snapshot: Lease,
    replacement_inventory: Option<InventoryCaptureSummary>,
    rebased: Option<crate::coordinator::owner::SnapshotRebased>,
    rebase_basis: Option<crate::coordinator::owner::SnapshotRebaseBasis>,
    disposal_lane: Option<internal_reclaim::Lane>,
    prefix_cut: Option<super::super::segment_inventory::PrefixCut>,
    _credit: Lease,
}
/// File pins are accepted before the drain; exact identity is checked against
/// the canonical disk binding without another lifetime alias. The selected
/// committed source can change from the old anchor to the current writer while
/// already accepted groups finish; selection only moves one of these owned pins.
pub(super) struct SourcePin {
    pub(super) key: SegmentKey,
    pub(super) file: super::super::segment_inventory::SegmentPin,
}
impl SourcePin {
    pub(super) fn prepare(core: &Core, key: SegmentKey) -> Result<Self, AppendError> {
        let row = core
            .partition
            .inventory
            .row(key)
            .ok_or(AppendError::Invalid)?;
        let file = core.partition.pin(&core.io, key)?;
        if !file.matches_identity(row.disk().file_identity().ok_or(AppendError::Invalid)?) {
            return Err(AppendError::Invalid);
        }
        Ok(Self { key, file })
    }
}
impl CaptureContext {
    pub(super) fn begin_rebase(
        &mut self,
        core: &Core,
        encoded: &EncodedCheckpoint,
    ) -> Result<Option<crate::coordinator::owner::SnapshotRestore>, AppendError> {
        let Some(basis) = self.rebase_basis.take() else {
            return Ok(None);
        };
        // The existing CPU has fully validated this immutable snapshot as part
        // of the complete encoded checkpoint before constructing any rows.
        encoded.check(core.partition.owner().context())?;
        let remaining = core
            .partition
            .owner()
            .context()
            .config()
            .raw()
            .limits
            .snapshot_staging_bytes
            .checked_sub(encoded.staging_peak())
            .ok_or(AppendError::Pressure)?;
        if remaining < crate::buffer::SharedBuffer::reference_charge().bytes {
            return Err(AppendError::Pressure);
        }
        let input = encoded.snapshot_pin()?.ok_or(AppendError::Damage)?;
        let role = core
            .partition
            .owner()
            .coordinator_role()?
            .ok_or(AppendError::Damage)?;
        let range = 0..input.capacity();
        core.coordinator
            .as_ref()
            .ok_or(AppendError::Damage)?
            .snapshot_rebase(input, range, role, basis, remaining)
            .map(Some)
            .map_err(coordinator_error)
    }
    pub(super) fn complete_rebase(
        &mut self,
        root: crate::coordinator::owner::SnapshotRebased,
        encoded: &EncodedCheckpoint,
        ctx: &ShardContext,
    ) -> Result<(), AppendError> {
        if encoded
            .staging_peak()
            .checked_add(root.staging_bytes())
            .is_none_or(|peak| peak > ctx.config().raw().limits.snapshot_staging_bytes)
        {
            return Err(AppendError::Pressure);
        }
        self.rebased = Some(root);
        Ok(())
    }
    fn check_source(&self, core: &Core) -> Result<(), AppendError> {
        let row = core
            .partition
            .inventory
            .row(self.source_key)
            .ok_or(AppendError::Invalid)?;
        let metadata = row.metadata();
        let disk = row.disk();
        let source = self.boundary.source;
        let extent_valid = match metadata.status {
            2 => {
                self.source_key == core.partition.writer.source
                    && source.byte_position <= core.partition.writer.byte_position
            }
            3 => {
                self.boundary.c <= metadata.terminal_c
                    && source.group_sequence <= metadata.terminal_group_sequence
                    && source.byte_position <= metadata.terminal_seal_end
                    && (source.group_sequence != metadata.terminal_group_sequence
                        || (self.boundary.c == metadata.terminal_c
                            && source.byte_position == metadata.terminal_seal_end))
            }
            _ => false,
        };
        if !extent_valid
            || self.boundary.c < metadata.base
            || source.byte_position > disk.charge().bytes
            || self.source_key.generation() != self.boundary.source.generation
            || !self
                ._source
                .matches_identity(disk.file_identity().ok_or(AppendError::Invalid)?)
        {
            return Err(AppendError::Invalid);
        }
        Ok(())
    }
}
fn check_inventory(core: &Core, previous: Manifest) -> Result<(), AppendError> {
    if core.manifest != previous
        || core.partition.inventory.len() != previous.inventory.count as usize
        || previous.inventory.count == 0
        || core.partition.writer.source.generation() != previous.active_generation
    {
        return Err(AppendError::Invalid);
    }
    Ok(())
}
impl CapturePreparation {
    pub(super) async fn begin(self, core: &mut Core) -> Result<ActiveCapture, AppendError> {
        let boundary = core.checkpoint_boundary()?;
        check_inventory(core, self.reservation.previous)?;
        let key = core.partition.committed.source;
        let source = if self.committed.key == key {
            self.committed
        } else {
            self.writer
                .filter(|p| p.key == key)
                .ok_or(AppendError::Invalid)?
        };
        let disposal_lane = if core.coordinator.is_some() {
            let old = self.reservation.previous.checkpoint.generation;
            let mut name = *b"checkpoint-0000000000000000";
            name[11..].copy_from_slice(&hex_u64(old));
            let checkpoint = internal_reclaim::Unclaimed::prepare(
                core.partition.owner().context(),
                &core.io,
                core.partition.directory(),
                std::str::from_utf8(&name).expect("ASCII generation"),
                &core.partition.checkpoint,
            )?;
            let source = if boundary.replacement_start != 0 {
                let generation = core
                    .partition
                    .inventory
                    .metadata_at(0)
                    .ok_or(AppendError::Damage)?
                    .generation;
                let key = core
                    .partition
                    .inventory
                    .key_for_generation(generation)
                    .ok_or(AppendError::Damage)?;
                core.partition.open_source(&core.io, key).await?;
                let mut name = *b"segment-0000000000000000.log";
                name[8..24].copy_from_slice(&hex_u64(generation));
                let stored = core
                    .partition
                    .inventory
                    .row(key)
                    .and_then(|row| row.exclusion_file())
                    .ok_or(AppendError::Damage)?;
                Some(internal_reclaim::Unclaimed::prepare(
                    core.partition.owner().context(),
                    &core.io,
                    core.partition.directory(),
                    std::str::from_utf8(&name).expect("ASCII generation"),
                    stored,
                )?)
            } else {
                None
            };
            Some(internal_reclaim::Lane::new(checkpoint, source)?)
        } else {
            None
        };
        let producer = core
            .producers
            .begin_committed_capture(self.producer)
            .map_err(|(_, e)| AppendError::Reducer(e))?;
        let epoch = core
            .epochs
            .begin_committed_capture(self.epoch)
            .map_err(|(_, e)| AppendError::Reducer(e))?;
        let context = CaptureContext {
            reservation: None,
            replacement_inventory: None,
            rebased: None,
            rebase_basis: None,
            disposal_lane,
            prefix_cut: self.prefix_cut,
            boundary,
            source_key: source.key,
            _source: source.file,
            _snapshot: self.snapshot,
            _credit: self.credit,
        };
        context.check_source(core)?;
        let coordinator = core
            .coordinator
            .as_ref()
            .map(|owner| owner.snapshot_capture(boundary.c - 1))
            .transpose()
            .map_err(coordinator_error)?;
        Ok(ActiveCapture {
            coordinator,
            reservation: self.reservation,
            boundary,
            staging: self.staging,
            producer,
            epoch,
            producer_done: false,
            epoch_done: false,
            inventory_index: 0,
            inventory_done: false,
            scope: self.scope,
            context,
        })
    }
}
impl ActiveCapture {
    pub(super) fn step(&mut self, core: &Core) -> Result<bool, AppendError> {
        self.scope
            .validate_accepted(core.partition.owner().context())?;
        check_inventory(core, self.reservation.previous)?;
        self.context.check_source(core)?;
        if !self.producer_done {
            self.producer_done =
                self.producer
                    .step_encoded(&core.producers, self.staging.producers_mut(), 64)?;
            return Ok(false);
        }
        if !self.epoch_done {
            self.epoch_done = self
                .epoch
                .step(&core.epochs, self.staging.epochs_mut(), 64)?;
            return Ok(false);
        }
        if let Some(capture) = self.coordinator.as_mut() {
            if capture
                .step(core.partition.owner().context())
                .map_err(coordinator_error)?
            {
                let capture = self.coordinator.take().unwrap();
                let (bytes, basis) = capture.finish_with_basis().map_err(coordinator_error)?;
                let ctx = core.partition.owner().context();
                let input = bytes
                    .try_share(ctx.memory().pool(Pool::Checkpoint))
                    .map_err(|_| AppendError::Pressure)?;
                self.context.rebase_basis = Some(basis);
                self.staging.set_coordinator(input);
            }
            return Ok(false);
        }
        if !self.inventory_done {
            let count = self.reservation.previous.inventory.count as usize;
            let output = self.staging.inventory_mut();
            if output.len() != self.inventory_index || output.capacity() < count {
                return Err(AppendError::Invalid);
            }
            // 16 source/destination pairs (32 cells) leave headroom for
            // fixed binding checks. Dispatch runs on a subsequent turn with
            // no row copying, so its repeated guards cannot compose here.
            let pairs = 16.min(65536 / (2 * size_of::<InventoryEntry>()));
            let end = self.inventory_index.saturating_add(pairs).min(count);
            for index in self.inventory_index..end {
                output.push(
                    core.partition
                        .inventory
                        .metadata_at(index)
                        .ok_or(AppendError::Invalid)?,
                )?;
            }
            self.inventory_index = end;
            self.inventory_done = end == count;
            return Ok(false);
        }
        Ok(self.inventory_done)
    }
    pub(super) fn dispatch(
        mut self,
        core: &Core,
    ) -> Result<(CpuReceipt, CaptureContext), AppendError> {
        check_inventory(core, self.reservation.previous)?;
        self.context.check_source(core)?;
        if !self.producer_done || !self.epoch_done || !self.inventory_done {
            return Err(AppendError::NotReady);
        }
        let producer = self
            .producer
            .finish()
            .map_err(|(_, e)| AppendError::Reducer(e))?;
        let epoch = self
            .epoch
            .finish()
            .map_err(|(_, e)| AppendError::Reducer(e))?;
        if epoch.l != self.boundary.l
            || epoch.current_epoch != Some(core.partition.owner().binding().epoch.get())
        {
            return Err(AppendError::Damage);
        }
        if core.coordinator.is_some() {
            self.staging.set_internal_replacement(
                self.boundary.replacement_start,
                self.boundary.replacement_l,
            );
        }
        let (cp, state) = self
            .reservation
            .metadata(self.boundary, core.partition.owner().identity());
        let ctx = core.partition.owner().context();
        let input = self
            .staging
            .into_input(ctx, cp, state, self.scope, producer.retries)
            .map_err(|(_, _, e)| match e {
                crate::cpu::CpuFailure::Pressure => AppendError::Pressure,
                e => AppendError::Cpu(e),
            })?;
        let receipt = ctx
            .cpu()
            .submit(ctx, CpuWork::Checkpoint { input })
            .map_err(|(_, e)| AppendError::Cpu(e))?;
        let mut context = self.context;
        context.reservation = Some(self.reservation);
        Ok((receipt, context))
    }
}

#[cfg(test)]
pub(crate) struct PublicationFixture {
    pub(crate) fault: Option<(usize, crate::io::publication::FixturePublicationFault)>,
    pub(crate) pause: Option<(
        usize,
        crate::io::publication::FixturePublicationBoundary,
        crate::io::publication::FixturePublicationGate,
    )>,
    pub(crate) after_burn: Option<crate::io::publication::FixturePublicationGate>,
}

pub(super) struct PublicationOutcome {
    reservation: Reservation,
    boundary: CaptureBoundary,
    chain: super::metadata_chain::ChainOutcome,
    _capture: CaptureContext,
}
type Work = Pin<Box<dyn Future<Output = PublicationOutcome>>>;
pub(super) struct PublicationPlan {
    io: Rc<IoAdapter>,
    output: OwnedOperation<PublicationOutcome>,
    task: TaskPermit,
    work: Work,
}
impl PublicationPlan {
    pub(super) fn execute(self) -> Receipt<PublicationOutcome> {
        self.io.start_owned(self.output, self.task, self.work)
    }
}

struct Names {
    checkpoint: [u8; 27],
    temporary: [[u8; 55]; 3],
}
impl Names {
    fn new(r: &Reservation) -> Self {
        let mut checkpoint = *b"checkpoint-0000000000000000";
        checkpoint[11..].copy_from_slice(&hex_u64(r.generation));
        let mut temporary = [[b'0'; 55]; 3];
        for (index, name) in temporary.iter_mut().enumerate() {
            name[..5].copy_from_slice(b".kas-");
            hex(&r.operation, &mut name[5..37]);
            name[37] = b'-';
            name[38..54].copy_from_slice(&hex_u64(r.burn_revision));
            name[54] = b'0' + index as u8;
        }
        Self {
            checkpoint,
            temporary,
        }
    }
    fn temporary(&self, index: usize) -> &str {
        std::str::from_utf8(&self.temporary[index]).expect("fixed ASCII")
    }
}
fn hex_u64(value: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    hex(&value.to_be_bytes(), &mut bytes);
    bytes
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CaptureBoundary {
    pub(super) l: i64,
    pub(super) c: i64,
    pub(super) source: SourcePosition,
    pub(super) broker_time: i64,
    pub(super) replacement_start: usize,
    pub(super) replacement_l: i64,
}
impl Core {
    pub(super) fn prepare_checkpoint_capture(
        &self,
        operation: [u8; 16],
    ) -> Result<CapturePreparation, AppendError> {
        let reservation = self.reserve_checkpoint(operation)?;
        let ctx = self.partition.owner().context();
        if ctx.config().raw().limits.cooperative_bytes < 65536
            || ctx.config().raw().limits.cooperative_records < 4
        {
            return Err(AppendError::Invalid);
        }
        let snapshot = ctx
            .counts()
            .budget(Count::SnapshotJobs)
            .try_reserve(Capacity::new(0, 1))
            .map_err(|_| AppendError::Pressure)?;
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (size_of::<CapturePreparation>()
                    + size_of::<ActiveCapture>()
                    + size_of::<CaptureContext>()) as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        let scope = self.partition.owner().admit_storage(0)?;
        let mut staging = CheckpointStaging::prepare(
            ctx,
            self.producers.capture_row_capacity(),
            self.epochs.len(),
            reservation.previous.inventory.count as usize,
        )?;
        let prefix_cut = if self.coordinator.is_some() {
            Some(
                super::super::segment_inventory::PrefixCut::prepare(ctx, &self.partition.inventory)
                    .map_err(|_| AppendError::Pressure)?,
            )
        } else {
            None
        };
        staging.set_capture_overhead(
            credit.charge().bytes + prefix_cut.as_ref().map_or(0, |cut| cut.backing_charge()),
        );
        let producer = self.producers.preclaim_committed_capture()?;
        let epoch = self.epochs.preclaim_committed_capture()?;
        check_inventory(self, reservation.previous)?;
        let committed = SourcePin::prepare(self, self.partition.committed.source)?;
        let writer = if self.partition.writer.source == committed.key {
            None
        } else {
            Some(SourcePin::prepare(self, self.partition.writer.source)?)
        };
        Ok(CapturePreparation {
            reservation,
            staging,
            producer,
            epoch,
            scope,
            committed,
            writer,
            snapshot,
            credit,
            prefix_cut,
        })
    }
    pub(super) fn reserve_checkpoint(
        &self,
        operation: [u8; 16],
    ) -> Result<Reservation, AppendError> {
        self.partition.owner().verify_storage()?;
        if self.checkpoints.files.len() == RETAINED_CHECKPOINTS {
            return Err(AppendError::Pressure);
        }
        Reservation::new(self.manifest, operation)
    }
    pub(super) fn checkpoint_boundary(&self) -> Result<CaptureBoundary, AppendError> {
        self.partition.owner().verify_storage()?;
        self.checked_boundary()
    }
    pub(super) fn checkpoint_boundary_accepted(&self) -> Result<CaptureBoundary, AppendError> {
        self.partition.owner().verify_storage_accepted()?;
        self.checked_boundary()
    }
    fn checked_boundary(&self) -> Result<CaptureBoundary, AppendError> {
        if self.frontiers.a != self.frontiers.c
            || self.frontiers.d != self.frontiers.c
            || self.frontiers.group_sequence == 0
            || self.frontiers.source_position <= 160
            || self.committed_broker_time < 0
        {
            return Err(AppendError::NotReady);
        }
        let last = self.history.last().ok_or(AppendError::Damage)?;
        if last.context.group_sequence != self.frontiers.group_sequence
            || last.context.next_c != self.frontiers.c
            || last.source != self.partition.committed.source
            || last.source.generation() != self.frontiers.source_generation
            || self.partition.committed.byte_position != self.frontiers.source_position
            || self.partition.committed.group_sequence != self.frontiers.group_sequence
            || last.seal_end != self.frontiers.source_position
        {
            return Err(AppendError::Damage);
        }
        let mut replacement_start = 0;
        let mut replacement_l = self.frontiers.l;
        if self.coordinator.is_some() {
            replacement_start = self
                .partition
                .inventory
                .lower_generation_index(self.partition.committed.source.generation())
                .min(1);
            if replacement_start > 0 {
                let previous = self
                    .partition
                    .inventory
                    .metadata_at(replacement_start - 1)
                    .ok_or(AppendError::Damage)?;
                if previous.status != 3 || previous.terminal_c > self.frontiers.c {
                    return Err(AppendError::Damage);
                }
            }
            let row = self
                .partition
                .inventory
                .metadata_at(replacement_start)
                .ok_or(AppendError::Damage)?;
            replacement_l = row.base.max(self.frontiers.l);
        }
        Ok(CaptureBoundary {
            replacement_start,
            replacement_l,
            l: self.frontiers.l,
            c: self.frontiers.c,
            source: SourcePosition {
                generation: self.partition.committed.source.generation(),
                group_sequence: self.frontiers.group_sequence,
                byte_position: self.frontiers.source_position,
            },
            broker_time: self.committed_broker_time,
        })
    }

    /// Buffers/hashes must come from the matching typed checkpoint CPU result.
    /// Every plan and ledger exists before the first state replacement starts.
    pub(super) fn plan_checkpoint_publication(
        &self,
        mut context: CaptureContext,
        encoded: EncodedCheckpoint,
        #[cfg(test)] fixture: Option<PublicationFixture>,
        #[cfg(test)] task_panic_after_burn: bool,
    ) -> Result<PublicationPlan, AppendError> {
        self.partition.owner().verify_storage()?;
        encoded.check(self.partition.owner().context())?;
        if !encoded.matches_scope(self.partition.owner().validation_scope())
            || !encoded.matches_inventory(self.manifest.inventory)
        {
            return Err(AppendError::Invalid);
        }
        let reservation = context.reservation.take().ok_or(AppendError::Invalid)?;
        let boundary = context.boundary;
        context.check_source(self)?;
        check_inventory(self, reservation.previous)?;
        let (cp, state) = reservation.metadata(boundary, self.partition.owner().identity());
        if encoded.checkpoint_metadata() != cp || encoded.state_metadata() != state {
            return Err(AppendError::Invalid);
        }
        let selection = if self.coordinator.is_some() {
            Some((boundary.replacement_start, boundary.replacement_l))
        } else {
            None
        };
        if encoded.replacement_selection() != selection {
            return Err(AppendError::Invalid);
        }
        if let Some(summary) = encoded.replacement_inventory()
            && (summary.count as usize
                != self.partition.inventory.len() - boundary.replacement_start
                || summary.structural_version != reservation.final_structural_version)
        {
            return Err(AppendError::Invalid);
        }
        context.replacement_inventory = encoded.replacement_inventory();
        let (buffers, hashes, _, _) = encoded.into_parts();
        if self.manifest != reservation.previous
            || boundary.l != self.frontiers.l
            || boundary.c > self.frontiers.c
            || boundary.source.group_sequence > self.frontiers.group_sequence
            || (boundary.source.generation == self.frontiers.source_generation
                && boundary.source.byte_position > self.frontiers.source_position)
            || self.checkpoints.files.len() == RETAINED_CHECKPOINTS
        {
            return Err(AppendError::Invalid);
        }
        let ctx = self.partition.owner().context().clone();
        let scope = self.partition.owner().admit_storage(
            size_of::<PublicationOutcome>()
                + size_of::<Retirement>()
                + size_of::<PublicationPlan>(),
        )?;
        let names = Names::new(&reservation);
        let [burn_buffer, checkpoint_buffer, final_buffer] = buffers;
        let lengths = [
            burn_buffer.as_slice().len(),
            checkpoint_buffer.as_slice().len(),
            final_buffer.as_slice().len(),
        ];
        let predecessor =
            StatePredecessor::capture(self.partition.directory(), self.partition.state.file())?;
        #[allow(unused_mut)]
        let mut plans = self
            .io
            .prepare_publication_session(
                self.partition.directory(),
                [
                    SessionFile {
                        temporary: names.temporary(0),
                        final_name: "partition.state",
                        policy: PublicationPolicy::ReplacePartitionState,
                        buffer: burn_buffer,
                    },
                    SessionFile {
                        temporary: names.temporary(1),
                        final_name: std::str::from_utf8(&names.checkpoint).expect("fixed ASCII"),
                        policy: PublicationPolicy::NewGeneration,
                        buffer: checkpoint_buffer,
                    },
                    SessionFile {
                        temporary: names.temporary(2),
                        final_name: "partition.state",
                        policy: PublicationPolicy::ReplacePartitionState,
                        buffer: final_buffer,
                    },
                ],
                predecessor,
            )
            .map_err(|(_, _, e)| AppendError::Io(e))?;
        let burn_close = plans.observe_candidate_close(0)?;
        #[cfg(test)]
        let mut after_burn = None;
        #[cfg(test)]
        if let Some(fixture) = fixture {
            after_burn = fixture.after_burn;
            if let Some((index, fault)) = fixture.fault {
                plans = plans.fixture_fail(index, fault)?;
            }
            if let Some((index, boundary, gate)) = fixture.pause {
                plans.fixture_pause_after(index, boundary, gate)?;
            }
        }
        let mut pending: [Option<BoundPendingPhysicalDisk>; 3] = std::array::from_fn(|_| None);
        for index in 0..3 {
            pending[index] = Some(
                ctx.disk()
                    .try_preclaim_object(DiskClass::Temporary, lengths[index] as u64)
                    .map_err(|_| AppendError::Pressure)?
                    .preclaim_destination(ctx.disk(), DiskClass::Checkpoint)
                    .map_err(|(_, _)| AppendError::Pressure)?
                    .bind_file_identity(plans.file_identity(index)?),
            );
        }
        let mut outcome = PublicationOutcome {
            reservation,
            boundary,
            chain: super::metadata_chain::ChainOutcome {
                hashes,
                lengths,
                files: std::array::from_fn(|_| None),
                physical: std::array::from_fn(|_| None),
                displaced: std::array::from_fn(|_| None),
                closes: [None, Some(burn_close)],
                failure: None,
                artifact_failure: None,
                scope,
                published_prefix: 0,
                qualified_prefix: 0,
                burned: None,
                #[cfg(test)]
                after_stage0: after_burn,
                #[cfg(test)]
                task_panic_after_stage0: task_panic_after_burn,
            },
            _capture: context,
        };
        let frame = publication_frame_size(publish)
            .checked_add(IoAdapter::owned_frame_size::<PublicationOutcome, Work>())
            .ok_or(AppendError::Invalid)?;
        if frame > 64 * 1024 {
            return Err(AppendError::Invalid);
        }
        let task = ctx
            .reserve_partition_task(
                self.partition.owner().operations_budget(),
                frame as u64,
                size_of::<PublicationPlan>(),
            )
            .map_err(|_| AppendError::Pressure)?;
        let output = self.io.precharge_owned()?;
        // Reserve every observer reference before ANY unique observer claim.
        let state_identity = self.partition.state.file().identity()?;
        let state_observer = self.partition.state.file().prepare_close_observation()?;
        if !state_observer.available()
            || outcome
                ._capture
                .disposal_lane
                .as_ref()
                .is_some_and(|lane| !lane.available() || !lane.distinct_from(&state_identity))
        {
            return Err(AppendError::Damage);
        }
        // There is no yield or allocation between checking and claiming controls.
        if let Some(lane) = outcome._capture.disposal_lane.as_mut()
            && lane.claim_all().is_err()
        {
            outcome.chain.failure = Some(AppendError::Offline);
        }
        if outcome.chain.failure.is_none() {
            match state_observer.claim() {
                Ok(observer) => outcome.chain.closes[0] = Some(observer),
                Err((_reservation, _error)) => outcome.chain.failure = Some(AppendError::Offline),
            }
        }
        let work = publish(ctx, plans, pending, outcome);
        Ok(PublicationPlan {
            io: self.io.clone(),
            output,
            task,
            work: Box::pin(work),
        })
    }

    #[allow(clippy::result_large_err)]
    pub(super) async fn install_checkpoint(
        &mut self,
        mut outcome: PublicationOutcome,
    ) -> Result<(CommittedCheckpoint, Retirement), (PublicationOutcome, AppendError)> {
        let validate = (|| {
            if let Some(owner) = self.coordinator.as_ref() {
                let root = outcome
                    ._capture
                    .rebased
                    .as_ref()
                    .ok_or(AppendError::Damage)?;
                if !owner.matches_rebased(root, outcome.boundary.c) {
                    return Err(AppendError::Damage);
                }
            }

            self.partition.owner().verify_storage_accepted()?;
            outcome
                .chain
                .scope
                .validate_accepted(self.partition.owner().context())?;
            if outcome.chain.failure.is_some()
                || outcome.chain.published_prefix != 3
                || outcome.chain.qualified_prefix != 3
                || !outcome.chain.burned.as_ref().is_some_and(|burned| {
                    burned.matches(outcome.reservation.generation, outcome.chain.hashes[0])
                })
                || self.manifest != outcome.reservation.previous
                || outcome.boundary.l != self.frontiers.l
                || outcome.boundary.c > self.frontiers.c
                || outcome.boundary.source.group_sequence > self.frontiers.group_sequence
                || (outcome.boundary.source.generation == self.frontiers.source_generation
                    && outcome.boundary.source.byte_position > self.frontiers.source_position)
                || self.checkpoints.files.len() == RETAINED_CHECKPOINTS
            {
                return Err(AppendError::Offline);
            }
            check_inventory(self, outcome.reservation.previous)?;
            outcome._capture.check_source(self)?;
            if let Some(cut) = outcome._capture.prefix_cut.as_ref() {
                cut.validate(
                    &self.partition.inventory,
                    outcome.boundary.replacement_start,
                    outcome._capture.source_key,
                )
                .map_err(|_| AppendError::Damage)?;
            }
            for index in 0..3 {
                let file = outcome.chain.files[index]
                    .as_ref()
                    .ok_or(AppendError::Offline)?;
                let disk = outcome.chain.physical[index]
                    .as_ref()
                    .ok_or(AppendError::Offline)?;
                if !file.matches_identity(disk.file_identity().ok_or(AppendError::Offline)?) {
                    return Err(AppendError::Offline);
                }
            }
            if outcome.chain.displaced.iter().any(Option::is_none)
                || outcome.chain.closes.iter().any(Option::is_none)
            {
                return Err(AppendError::Offline);
            }
            Ok::<_, AppendError>(())
        })();
        if let Err(error) = validate {
            return Err((outcome, error));
        }
        let excluded_key = if outcome.boundary.replacement_start == 1 {
            let generation = self
                .partition
                .inventory
                .metadata_at(0)
                .expect("validated source cut")
                .generation;
            Some(
                self.partition
                    .inventory
                    .key_for_generation(generation)
                    .expect("validated source key"),
            )
        } else {
            None
        };
        let excluded = if let Some(cut) = outcome._capture.prefix_cut.take() {
            Some(
                cut.install(
                    &mut self.partition.inventory,
                    outcome.boundary.replacement_start,
                )
                .await,
            )
        } else {
            None
        };
        let checkpoint = CheckpointReference {
            generation: outcome.reservation.generation,
            c: outcome.boundary.c,
            group_sequence: outcome.boundary.source.group_sequence,
            byte_position: outcome.boundary.source.byte_position,
            sha256: outcome.chain.hashes[1],
        };
        let old_checkpoint = std::mem::replace(
            &mut self.partition.checkpoint,
            super::super::segment_inventory::StoredFile::bound(
                outcome.chain.files[1].take().expect("validated"),
                outcome.chain.physical[1].take().expect("validated"),
            ),
        );
        let internal_checkpoint = if self.coordinator.is_some() {
            Some(old_checkpoint)
        } else {
            let (old_checkpoint, old_checkpoint_disk) = old_checkpoint.into_parts();
            self.checkpoints.files.push(RetainedCheckpoint {
                _file: old_checkpoint,
                _disk: old_checkpoint_disk,
            });
            None
        };
        let old_state = std::mem::replace(
            &mut self.partition.state,
            super::super::segment_inventory::StoredFile::bound(
                outcome.chain.files[2].take().expect("validated"),
                outcome.chain.physical[2].take().expect("validated"),
            ),
        );
        let (old_state, old_state_disk) = old_state.into_parts();
        self.partition.checkpoint_source = outcome._capture.source_key;
        self.manifest = Manifest {
            revision: outcome.reservation.final_revision,
            checkpoint_revision: outcome.reservation.checkpoint_revision,
            high_water: outcome.reservation.generation,
            inventory: outcome
                ._capture
                .replacement_inventory
                .unwrap_or(InventoryCaptureSummary {
                    structural_version: outcome.reservation.final_structural_version,
                    ..self.manifest.inventory
                }),
            checkpoint,
            checkpoint_source: outcome.boundary.source,
            hash: outcome.chain.hashes[2],
            ..self.manifest
        };
        if self.coordinator.is_some() {
            let mut prune = match self
                .epochs
                .begin_prune(outcome.boundary.replacement_l, self.frontiers.c)
            {
                Ok(prune) => prune,
                Err(error) => return Err((outcome, AppendError::Reducer(error))),
            };
            loop {
                match prune.step(64) {
                    Ok(true) => break,
                    Ok(false) => super::super::source_replay::turn().await,
                    Err(error) => return Err((outcome, AppendError::Reducer(error))),
                }
            }
            self.frontiers.l = outcome.boundary.replacement_l;
        }
        if let Some(owner) = self.coordinator.as_mut() {
            let rebased = outcome
                ._capture
                .rebased
                .take()
                .expect("validated prebuilt root");
            if let Err((rebased, error)) = owner.install_rebased(rebased, outcome.boundary.c) {
                outcome._capture.rebased = Some(rebased);
                return Err((outcome, coordinator_error(error)));
            }
        }
        let committed = CommittedCheckpoint {
            generation: checkpoint.generation,
            state_revision: self.manifest.revision,
            checkpoint_revision: self.manifest.checkpoint_revision,
            l: outcome.boundary.replacement_l,
            c: checkpoint.c,
            source: outcome.boundary.source,
            checkpoint_sha256: checkpoint.sha256,
            state_sha256: self.manifest.hash,
        };
        // New state and CP are installed before any predecessor alias is dropped.
        // These exact FileCores were displaced by the witnessed barriers.
        drop(old_state);
        drop(outcome.chain.files[0].take());
        let burn_disk = outcome.chain.physical[0].take().expect("validated");
        let closes = outcome
            .chain
            .closes
            .each_mut()
            .map(|close| close.take().expect("validated").wait());
        let displaced = outcome.chain.displaced.each_mut().map(|proof| proof.take());
        Ok((
            committed,
            Retirement {
                old_checkpoint: internal_checkpoint,
                excluded_key,
                excluded,
                removal: None,
                pending_preparation: None,
                state: super::metadata_chain::StateRetirement {
                    closes: closes.map(Some),
                    physical: [Some(old_state_disk), Some(burn_disk)],
                    displaced,
                    failed: false,
                    closed: std::array::from_fn(|_| None),
                },
                _outcome: outcome,
            },
        ))
    }
}

pub(super) struct Retirement {
    excluded_key: Option<SegmentKey>,
    old_checkpoint: Option<super::super::segment_inventory::StoredFile>,
    excluded: Option<super::super::segment_inventory::ExcludedSources>,
    removal: Option<internal_reclaim::Removal>,
    pending_preparation: Option<internal_reclaim::Preparation>,
    state: super::metadata_chain::StateRetirement,
    _outcome: PublicationOutcome,
}
impl Retirement {
    /// Exact inventory nonce/immutable slot/generation responsibility now owned
    /// by this accepted removal lane, including every read-flight alias.
    pub(super) fn excludes(&self, key: SegmentKey) -> bool {
        self.excluded_key == Some(key)
    }
    pub(super) fn needs_prepare(&self) -> bool {
        self.removal.is_none()
            && (self.old_checkpoint.is_some()
                || self
                    .excluded
                    .as_ref()
                    .is_some_and(|sources| !sources.is_empty()))
    }
    pub(super) fn prepare_next(&mut self, core: &Core) -> Result<(), AppendError> {
        if self.removal.is_some() {
            return Err(AppendError::Invalid);
        }
        let index = usize::from(self.old_checkpoint.is_none());
        if index == 1 {
            let generation = self
                .excluded
                .as_ref()
                .and_then(|sources| sources.next_generation())
                .ok_or(AppendError::Damage)?;
            if generation >= core.partition.checkpoint_source.generation() {
                return Err(AppendError::Damage);
            }
        }
        let preparation = self
            ._outcome
            ._capture
            .disposal_lane
            .as_mut()
            .and_then(|lane| lane.take(index))
            .ok_or(AppendError::Damage)?;
        let stored = self
            .old_checkpoint
            .take()
            .or_else(|| self.excluded.as_mut()?.take_next())
            .ok_or(AppendError::Damage)?;
        match preparation.bind_after_exclusion(stored) {
            Ok(removal) => self.removal = Some(removal),
            Err((preparation, stored, error)) => {
                self.pending_preparation = Some(preparation);
                self.old_checkpoint = Some(stored);
                return Err(error);
            }
        }
        Ok(())
    }
    pub(super) fn poll(
        &mut self,
        ctx: &ShardContext,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), AppendError>> {
        // Displaced metadata has independent namespace/close witnesses. A read
        // pin on an excluded source must not prevent its bounded retirement.
        let state = self.state.poll(cx);
        #[cfg(test)]
        if matches!(state, Poll::Ready(Ok(()))) {
            FIXTURE_STATE_RETIRED.with(|value| value.set(true));
        }
        if let Poll::Ready(Err(error)) = state {
            return Poll::Ready(Err(error));
        }
        if let Some(removal) = self.removal.as_mut() {
            match removal.poll(ctx, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    self.removal.take();
                }
            }
        }
        if self.needs_prepare() {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        state
    }
}

async fn publish(
    ctx: ShardContext,
    plans: PublicationSessionPermit,
    pending: [Option<BoundPendingPhysicalDisk>; 3],
    outcome: PublicationOutcome,
) -> PublicationOutcome {
    let PublicationOutcome {
        reservation,
        boundary,
        chain,
        _capture,
    } = outcome;
    if chain.failure.is_some() {
        return PublicationOutcome {
            reservation,
            boundary,
            chain,
            _capture,
        };
    }
    let expectation = super::metadata_chain::Stage0Expectation::Checkpoint {
        generation: reservation.generation,
        burn_hash: chain.hashes[0],
    };
    let chain = super::metadata_chain::publish(ctx, plans, pending, chain, expectation).await;
    PublicationOutcome {
        reservation,
        boundary,
        chain,
        _capture,
    }
}

fn hex(source: &[u8], out: &mut [u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for (byte, pair) in source.iter().zip(out.as_chunks_mut::<2>().0) {
        pair[0] = DIGITS[(byte >> 4) as usize];
        pair[1] = DIGITS[(byte & 15) as usize];
    }
}

fn publication_frame_size<F: Future<Output = PublicationOutcome>>(
    _: impl FnOnce(
        ShardContext,
        PublicationSessionPermit,
        [Option<BoundPendingPhysicalDisk>; 3],
        PublicationOutcome,
    ) -> F,
) -> usize {
    size_of::<F>()
}

#[cfg(test)]
mod closing_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod panic_tests;

#[cfg(test)]
mod crash_tests;

pub(super) fn coordinator_error(error: crate::codec::CodecError) -> AppendError {
    match error {
        crate::codec::CodecError::Pressure => AppendError::Pressure,
        _ => AppendError::Invalid,
    }
}

/// Opaque prepared disposal admitted only through qualified canonical recovery.
pub(in crate::storage) struct RecoveryPreparation {
    preparation: internal_reclaim::Preparation,
}
pub(in crate::storage) struct RecoveryDisposal {
    removal: internal_reclaim::Removal,
}
impl RecoveryPreparation {
    #[allow(clippy::result_large_err)]
    pub(in crate::storage) fn bind(
        self,
        stored: super::super::segment_inventory::StoredFile,
    ) -> Result<
        RecoveryDisposal,
        (
            Self,
            super::super::segment_inventory::StoredFile,
            AppendError,
        ),
    > {
        self.preparation
            .bind_after_exclusion(stored)
            .map(|removal| RecoveryDisposal { removal })
            .map_err(|(preparation, stored, error)| (Self { preparation }, stored, error))
    }
}
impl RecoveryDisposal {
    pub(in crate::storage) fn poll(
        &mut self,
        ctx: &ShardContext,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), AppendError>> {
        self.removal.poll(ctx, cx)
    }
}
/// Read-only snapshot qualification is insufficient: the recovery module mints
/// this opaque authority only after exact source/seal replay AND Stable sync.
pub(in crate::storage) async fn prepare_recovery_disposal(
    authority: &super::super::recovery::InternalCleanupAuthority,
    owner: &super::super::PartitionOwner,
    io: &Rc<IoAdapter>,
    directory: &crate::io::publication::DirectoryHandle,
    snapshots: (
        &super::super::snapshot_inspection::QualifiedSnapshot,
        &super::super::snapshot_inspection::QualifiedSnapshot,
    ),
    name: &str,
    stored: &super::super::segment_inventory::StoredFile,
) -> Result<Option<RecoveryPreparation>, AppendError> {
    let (state, checkpoint) = snapshots;
    if !recovery_artifact_excluded(authority, owner, state, checkpoint, name)? {
        return Ok(None);
    }
    let unclaimed =
        internal_reclaim::Unclaimed::prepare(owner.context(), io, directory, name, stored)?;
    if !unclaimed.available() {
        return Err(AppendError::Damage);
    }
    let preparation = unclaimed.claim().map_err(|(_unclaimed, error)| error)?;
    Ok(Some(RecoveryPreparation { preparation }))
}

/// Eligibility is checked before reopening an artifact and repeated before
/// claiming its unique close observation. Unreferenced alone is insufficient.
pub(in crate::storage) fn recovery_artifact_excluded(
    authority: &super::super::recovery::InternalCleanupAuthority,
    owner: &super::super::PartitionOwner,
    state: &super::super::snapshot_inspection::QualifiedSnapshot,
    checkpoint: &super::super::snapshot_inspection::QualifiedSnapshot,
    name: &str,
) -> Result<bool, AppendError> {
    use crate::codec::state::{ArrayItem, Limits, RecordKind, RecordRef, ValueRef};
    if !authority.validate(owner, state, checkpoint) || owner.coordinator_role()?.is_none() {
        return Err(AppendError::Damage);
    }
    let record = RecordRef::payload(RecordKind::PartitionState, &state.bytes()[112..]);
    let limits = Limits {
        bytes: state.bytes().len(),
        ..Limits::default()
    };
    let ValueRef::U64(high) = record.field(1, limits).map_err(coordinator_error)? else {
        return Err(AppendError::Damage);
    };
    let ValueRef::CheckpointReference(reference) =
        record.field(5, limits).map_err(coordinator_error)?
    else {
        return Err(AppendError::Damage);
    };
    if reference.sha256 != checkpoint.sha256() {
        return Err(AppendError::Damage);
    }
    let generation = if name.len() == 27 && name.starts_with("checkpoint-") {
        let Ok(generation) = u64::from_str_radix(&name[11..], 16) else {
            return Ok(false);
        };
        if generation == 0 || generation > high || generation == reference.generation {
            return Ok(false);
        }
        generation
    } else if name.len() == 28 && name.starts_with("segment-") && name.ends_with(".log") {
        let Ok(generation) = u64::from_str_radix(&name[8..24], 16) else {
            return Ok(false);
        };
        let ValueRef::Array(inventory) = record.field(4, limits).map_err(coordinator_error)? else {
            return Err(AppendError::Damage);
        };
        let Some(Ok(ArrayItem::Inventory(first))) = inventory.iter().next() else {
            return Err(AppendError::Damage);
        };
        // Only the durable excluded prefix, never an omitted successor guess.
        if generation == 0 || generation >= first.generation || generation > high {
            return Ok(false);
        }
        generation
    } else {
        return Ok(false);
    };
    let _ = generation;
    Ok(true)
}

#[cfg(test)]
pub(super) fn fixture_reclaim_failure(code: u8) {
    internal_reclaim::fixture_failure(code);
}
#[cfg(test)]
pub(super) fn fixture_reclaim_progress()
-> (u8, Option<(u8, crate::io::publication::UnlinkStage, i32)>) {
    internal_reclaim::fixture_progress()
}
#[cfg(test)]
pub(super) fn fixture_reclaim_reset() {
    FIXTURE_STATE_RETIRED.with(|value| value.set(false));
    internal_reclaim::fixture_reset();
}

#[cfg(test)]
pub(super) fn fixture_reclaim_source_bytes() -> u64 {
    internal_reclaim::fixture_source_bytes()
}

#[cfg(test)]
thread_local! { static FIXTURE_STATE_RETIRED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
#[cfg(test)]
pub(super) fn fixture_state_retired() -> bool {
    FIXTURE_STATE_RETIRED.with(|value| value.get())
}
