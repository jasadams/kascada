//! Canonical committed-boundary roll. CPU declarations precede, but never
//! replace, the shared physical Preparing/header/Active publication barriers.
use super::checkpoint::{CaptureBoundary, GenerationReservation, Manifest, SourcePin};
use super::metadata_chain::{ChainOutcome, Stage0Expectation, StateRetirement};
use super::*;
use crate::{
    codec::{
        envelope::SegmentHeader,
        state::{PendingRoll, SourcePosition},
    },
    cpu::{CpuReceipt, CpuWork, EncodedRoll, InventoryCaptureSummary, RollMetadata, RollStaging},
    disk::{BoundPendingPhysicalDisk, DiskClass},
    io::{
        OwnedOperation, Receipt,
        publication::{PublicationPolicy, PublicationSessionPermit, SessionFile, StatePredecessor},
    },
    resources::Count,
    runtime::{ShardContext, TaskPermit},
    storage::{
        AdmissionScope,
        segment_inventory::{ReservedRollSlot, StoredFile, WriterCursor},
    },
};
use std::{future::Future, pin::Pin, task::Context};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedRoll {
    pub old_generation: u64,
    pub generation: u64,
    pub state_revision: u64,
    pub l: i64,
    pub c: i64,
    pub source: SourcePosition,
    pub header_sha256: [u8; 32],
    pub state_sha256: [u8; 32],
}

#[cfg(test)]
pub(crate) struct PublicationFixture {
    pub(crate) fault: Option<(usize, crate::io::publication::FixturePublicationFault)>,
    pub(crate) pause: Option<(
        usize,
        crate::io::publication::FixturePublicationBoundary,
        crate::io::publication::FixturePublicationGate,
    )>,
    pub(crate) after_intent: Option<crate::io::publication::FixturePublicationGate>,
}

pub(super) struct RollCapturePreparation {
    previous: Manifest,
    names: GenerationReservation,
    operation: [u8; 16],
    staging: RollStaging,
    scope: AdmissionScope,
    context: RollCaptureContext,
}
pub(super) struct ActiveRollCapture {
    staging: RollStaging,
    scope: AdmissionScope,
    context: RollCaptureContext,
    index: usize,
}
pub(super) struct RollCaptureContext {
    previous: Manifest,
    names: GenerationReservation,
    metadata: Option<RollMetadata>,
    boundary: Option<CaptureBoundary>,
    source: SourcePin,
    checkpoint_source: Option<SourcePin>,
    slot: Option<ReservedRollSlot>,
    _snapshot: Lease,
    _credit: Lease,
}
impl RollCaptureContext {
    fn check(&self, core: &Core) -> Result<(), AppendError> {
        // Exact current ownership is checked on the Core. CPU output later
        // matches its borrowed validation scope; active capture/publication
        // separately validates its funded operation scope.
        core.partition.owner().verify_storage_accepted()?;
        let state = self.previous.roll_metadata(core.frontiers.l);
        if core.manifest != self.previous
            || core.partition.inventory.len() != state.inventory.count as usize
            || core.partition.writer.source != self.source.key
            || self.source.key.generation() != state.active_generation
        {
            return Err(AppendError::Invalid);
        }
        core.partition
            .inventory
            .check_roll_slot(
                self.slot.as_ref().ok_or(AppendError::Invalid)?,
                self.source.key,
                self.names.generation,
            )
            .map_err(|_| AppendError::Invalid)?;
        for pin in [Some(&self.source), self.checkpoint_source.as_ref()]
            .into_iter()
            .flatten()
        {
            let disk = core
                .partition
                .inventory
                .row(pin.key)
                .ok_or(AppendError::Invalid)?
                .disk();
            let identity = disk.file_identity().ok_or(AppendError::Invalid)?;
            if !pin.file.matches_identity(identity) {
                return Err(AppendError::Invalid);
            }
        }
        let cpkey = self
            .checkpoint_source
            .as_ref()
            .map_or(self.source.key, |p| p.key);
        if cpkey != core.partition.checkpoint_source
            || cpkey.generation() != self.previous.checkpoint_source().generation
        {
            return Err(AppendError::Invalid);
        }
        if let Some(boundary) = self.boundary
            && (core.checkpoint_boundary_accepted()? != boundary
                || core.partition.committed.source != self.source.key
                || core.partition.writer.byte_position != boundary.source.byte_position)
        {
            return Err(AppendError::Invalid);
        }
        Ok(())
    }
}
impl Core {
    /// A deterministic operation identity describes a candidate transition; it
    /// grants no authority. Retry before intent reuses it, while a durable new
    /// state/high-water changes it. Hash inputs are fixed (48 bytes).
    pub(super) fn automatic_roll_operation(&self) -> Result<[u8; 16], AppendError> {
        use sha2::{Digest, Sha256};
        self.partition.owner().verify_storage()?;
        let names = self.manifest.reserve_generation()?;
        let mut sha = Sha256::new();
        sha.update(b"KASROLL1");
        sha.update(self.manifest.hash());
        sha.update(names.generation.to_le_bytes());
        let digest = sha.finalize();
        let mut operation = [0; 16];
        operation.copy_from_slice(&digest[..16]);
        operation[6] = (operation[6] & 15) | 0x80;
        operation[8] = (operation[8] & 63) | 0x80;
        if operation
            == self
                .manifest
                .roll_metadata(self.frontiers.l)
                .lifecycle_operation
        {
            // Deterministic disambiguation; preserves the UUID variant/version.
            operation[15] ^= 1;
        }
        Ok(operation)
    }
    pub(super) fn prepare_roll_capture(
        &self,
        operation: [u8; 16],
    ) -> Result<RollCapturePreparation, AppendError> {
        self.partition.owner().verify_storage()?;
        if self.coordinator.is_some() && self.partition.inventory.len() >= 2 {
            // A replacement checkpoint must retire the oldest source before
            // another internal roll is admitted. User retention is unchanged.
            return Err(AppendError::Pressure);
        }
        let previous = self.manifest;
        let state = previous.roll_metadata(self.frontiers.l);
        if operation == [0; 16] || operation == state.lifecycle_operation {
            return Err(AppendError::Invalid);
        }
        let row = self
            .partition
            .inventory
            .row(self.partition.writer.source)
            .ok_or(AppendError::Invalid)?;
        if state.inventory.count >= 512 {
            return Err(AppendError::Pressure);
        }
        // A control-only journal is not content eligible for repeated rolling.
        if self.frontiers.c <= row.header().base_offset {
            return Err(AppendError::NotReady);
        }
        if row.metadata().status != 2
            || self.partition.writer.source.generation() != state.active_generation
        {
            return Err(AppendError::Invalid);
        }
        let names = previous.reserve_generation()?;
        // Exhaustion is a reversible request refusal, not a later CPU terminal
        // failure after capture has entered exclusive maintenance.
        state
            .inventory
            .structural_version
            .checked_add(1)
            .ok_or(AppendError::Invalid)?;
        let ctx = self.partition.owner().context();
        let snapshot = ctx
            .counts()
            .budget(Count::SnapshotJobs)
            .try_reserve(Capacity::new(0, 1))
            .map_err(|_| AppendError::Pressure)?;
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (size_of::<RollCapturePreparation>()
                    + size_of::<ActiveRollCapture>()
                    + size_of::<RollCaptureContext>()) as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        let scope = self.partition.owner().admit_storage(0)?;
        let staging = RollStaging::prepare(ctx, state.inventory.count as usize)?;
        let source = SourcePin::prepare(self, self.partition.writer.source)?;
        let checkpoint_source = if self.partition.checkpoint_source == source.key {
            None
        } else {
            Some(SourcePin::prepare(self, self.partition.checkpoint_source)?)
        };
        let slot = self
            .partition
            .inventory
            .reserve_roll_slot(source.key, names.generation)
            .map_err(|error| match error {
                crate::storage::segment_inventory::InventoryError::Capacity
                | crate::storage::segment_inventory::InventoryError::Pressure => {
                    AppendError::Pressure
                }
                _ => AppendError::Invalid,
            })?;
        let context = RollCaptureContext {
            previous,
            names,
            metadata: None,
            boundary: None,
            source,
            checkpoint_source,
            slot: Some(slot),
            _snapshot: snapshot,
            _credit: credit,
        };
        context.check(self)?;
        Ok(RollCapturePreparation {
            previous,
            names,
            operation,
            staging,
            scope,
            context,
        })
    }
}
impl RollCapturePreparation {
    pub(super) fn begin(mut self, core: &Core) -> Result<ActiveRollCapture, AppendError> {
        self.context.check(core)?;
        let boundary = core.checkpoint_boundary()?;
        let row = core
            .partition
            .inventory
            .row(self.context.source.key)
            .ok_or(AppendError::Invalid)?;
        if core.partition.committed.source != self.context.source.key
            || core.partition.writer.byte_position != boundary.source.byte_position
            || boundary.c <= row.header().base_offset
        {
            return Err(AppendError::NotReady);
        }
        let metadata = RollMetadata {
            state: self.previous.roll_metadata(boundary.l),
            previous_state_sha256: self.previous.hash(),
            old_header: row.header(),
            terminal: boundary.source,
            terminal_c: boundary.c,
            terminal_epoch: core.partition.owner().binding().epoch.get(),
            checkpoint_source: self.previous.checkpoint_source(),
            pending: PendingRoll {
                operation: self.operation,
                old_generation: boundary.source.generation,
                new_generation: self.names.generation,
                successor_base: boundary.c,
                predecessor_c: boundary.c,
            },
        };
        self.context.metadata = Some(metadata);
        self.context.boundary = Some(boundary);
        self.context.check(core)?;
        Ok(ActiveRollCapture {
            staging: self.staging,
            scope: self.scope,
            context: self.context,
            index: 0,
        })
    }
}
impl ActiveRollCapture {
    pub(super) fn step(&mut self, core: &Core) -> Result<bool, AppendError> {
        self.context.check(core)?;
        self.scope
            .validate_accepted(core.partition.owner().context())?;
        let count = self
            .context
            .metadata
            .ok_or(AppendError::Invalid)?
            .state
            .inventory
            .count as usize;
        let output = self.staging.inventory_mut();
        if output.len() != self.index || output.capacity() < count {
            return Err(AppendError::Invalid);
        }
        // Two physical pins and the slot/boundary guards leave less scalar
        // headroom than a checkpoint capture. Keep each copy turn at 32 row
        // cells, and dispatch only on a following turn without row copying.
        if self.index == count {
            return Ok(true);
        }
        let end = (self.index + 16).min(count);
        for index in self.index..end {
            output.push(
                core.partition
                    .inventory
                    .metadata_at(index)
                    .ok_or(AppendError::Invalid)?,
            )?;
        }
        self.index = end;
        Ok(false)
    }
    pub(super) fn dispatch(
        self,
        core: &Core,
    ) -> Result<(CpuReceipt, RollCaptureContext), AppendError> {
        self.context.check(core)?;
        let metadata = self.context.metadata.ok_or(AppendError::Invalid)?;
        if self.index != metadata.state.inventory.count as usize {
            return Err(AppendError::NotReady);
        }
        let ctx = core.partition.owner().context();
        let input = self
            .staging
            .into_input(ctx, metadata, self.scope)
            .map_err(|(_, _, e)| AppendError::Cpu(e))?;
        let receipt = ctx
            .cpu()
            .submit(ctx, CpuWork::Roll { input })
            .map_err(|(_, e)| AppendError::Cpu(e))?;
        Ok((receipt, self.context))
    }
}

pub(super) struct RollPublicationOutcome {
    chain: ChainOutcome,
    capture: RollCaptureContext,
    metadata: RollMetadata,
    inventory: InventoryCaptureSummary,
}
type Work = Pin<Box<dyn Future<Output = RollPublicationOutcome>>>;
pub(super) struct RollPublicationPlan {
    io: Rc<IoAdapter>,
    output: OwnedOperation<RollPublicationOutcome>,
    task: TaskPermit,
    work: Work,
}
impl RollPublicationPlan {
    pub(super) fn execute(self) -> Receipt<RollPublicationOutcome> {
        self.io.start_owned(self.output, self.task, self.work)
    }
}
struct Names {
    segment: [u8; 28],
    temporary: [[u8; 55]; 3],
}
impl Names {
    fn new(meta: RollMetadata, names: GenerationReservation) -> Self {
        let mut segment = *b"segment-0000000000000000.log";
        hex(&names.generation.to_be_bytes(), &mut segment[8..24]);
        let mut temporary = [[b'0'; 55]; 3];
        for (i, name) in temporary.iter_mut().enumerate() {
            name[..5].copy_from_slice(b".kas-");
            hex(&meta.pending.operation, &mut name[5..37]);
            name[37] = b'-';
            hex(&names.intent_revision.to_be_bytes(), &mut name[38..54]);
            name[54] = b'0' + i as u8;
        }
        Self { segment, temporary }
    }
    fn temporary(&self, index: usize) -> &str {
        std::str::from_utf8(&self.temporary[index]).expect("fixed ASCII")
    }
}
impl Core {
    pub(super) fn plan_roll_publication(
        &self,
        context: RollCaptureContext,
        encoded: EncodedRoll,
        #[cfg(test)] fixture: Option<PublicationFixture>,
    ) -> Result<RollPublicationPlan, AppendError> {
        self.partition.owner().verify_storage()?;
        context.check(self)?;
        encoded.check(self.partition.owner().context())?;
        let metadata = context.metadata.ok_or(AppendError::Invalid)?;
        if !encoded.matches_scope(self.partition.owner().validation_scope())
            || !encoded.matches_inventory(metadata.state.inventory)
            || encoded.metadata() != metadata
        {
            return Err(AppendError::Invalid);
        }
        let (buffers, hashes, _, inventory) = encoded.into_parts();
        if inventory.count
            != metadata
                .state
                .inventory
                .count
                .checked_add(1)
                .ok_or(AppendError::Invalid)?
            || inventory.structural_version
                != metadata
                    .state
                    .inventory
                    .structural_version
                    .checked_add(1)
                    .ok_or(AppendError::Invalid)?
        {
            return Err(AppendError::Invalid);
        }
        let ctx = self.partition.owner().context().clone();
        let scope = self.partition.owner().admit_storage(
            size_of::<RollPublicationOutcome>()
                + size_of::<RollPublicationPlan>()
                + size_of::<Retirement>(),
        )?;
        let names = Names::new(metadata, context.names);
        let [intent_buffer, header_buffer, final_buffer] = buffers;
        let lengths = [
            intent_buffer.as_slice().len(),
            header_buffer.as_slice().len(),
            final_buffer.as_slice().len(),
        ];
        if lengths[1] != 160 {
            return Err(AppendError::Invalid);
        }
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
                        buffer: intent_buffer,
                    },
                    SessionFile {
                        temporary: names.temporary(1),
                        final_name: std::str::from_utf8(&names.segment).expect("fixed ASCII"),
                        policy: PublicationPolicy::NewGeneration,
                        buffer: header_buffer,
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
        #[cfg(test)]
        let mut after_intent = None;
        #[cfg(test)]
        if let Some(fixture) = fixture {
            after_intent = fixture.after_intent;
            if let Some((index, fault)) = fixture.fault {
                plans = plans.fixture_fail(index, fault)?;
            }
            if let Some((index, boundary, gate)) = fixture.pause {
                plans.fixture_pause_after(index, boundary, gate)?;
            }
        }
        let intent_close = plans.observe_candidate_close(0)?;
        let mut pending: [Option<BoundPendingPhysicalDisk>; 3] = std::array::from_fn(|_| None);
        for index in 0..3 {
            pending[index] = Some(
                ctx.disk()
                    .try_preclaim_object(DiskClass::Temporary, lengths[index] as u64)
                    .map_err(|_| AppendError::Pressure)?
                    .preclaim_destination(
                        ctx.disk(),
                        if index == 1 {
                            DiskClass::Log
                        } else {
                            DiskClass::Checkpoint
                        },
                    )
                    .map_err(|(_, _)| AppendError::Pressure)?
                    .bind_file_identity(plans.file_identity(index)?),
            );
        }
        let mut outcome = RollPublicationOutcome {
            chain: ChainOutcome {
                hashes,
                lengths,
                files: std::array::from_fn(|_| None),
                physical: std::array::from_fn(|_| None),
                displaced: std::array::from_fn(|_| None),
                closes: [None, Some(intent_close)],
                failure: None,
                artifact_failure: None,
                scope,
                published_prefix: 0,
                qualified_prefix: 0,
                burned: None,
                #[cfg(test)]
                after_stage0: after_intent,
                #[cfg(test)]
                task_panic_after_stage0: false,
            },
            capture: context,
            metadata,
            inventory,
        };
        let frame = publication_frame_size(publish)
            .checked_add(IoAdapter::owned_frame_size::<RollPublicationOutcome, Work>())
            .ok_or(AppendError::Invalid)?;
        if frame > 64 * 1024 {
            return Err(AppendError::Invalid);
        }
        let task = ctx
            .reserve_partition_task(
                self.partition.owner().operations_budget(),
                frame as u64,
                size_of::<RollPublicationPlan>(),
            )
            .map_err(|_| AppendError::Pressure)?;
        let output = self.io.precharge_owned()?;
        // Sticky current-core observation is deliberately the final admission.
        outcome.chain.closes[0] = Some(self.partition.state.file().observe_close()?);
        Ok(RollPublicationPlan {
            io: self.io.clone(),
            output,
            task,
            work: Box::pin(publish(ctx, plans, pending, outcome)),
        })
    }
    #[allow(clippy::result_large_err)]
    pub(super) fn apply_roll_publication(
        &mut self,
        mut outcome: RollPublicationOutcome,
    ) -> Result<(CommittedRoll, Retirement), (RollPublicationOutcome, AppendError)> {
        let validate = (|| {
            self.partition.owner().verify_storage_accepted()?;
            outcome
                .chain
                .scope
                .validate_accepted(self.partition.owner().context())?;
            outcome.capture.check(self)?;
            if outcome.chain.failure.is_some()
                || outcome.chain.published_prefix != 3
                || outcome.chain.qualified_prefix != 3
                || !outcome
                    .chain
                    .burned
                    .as_ref()
                    .is_some_and(|g| g.matches_roll(outcome.metadata, outcome.chain.hashes))
                || outcome.chain.displaced.iter().any(Option::is_none)
                || outcome.chain.closes.iter().any(Option::is_none)
            {
                return Err(AppendError::Offline);
            }
            for i in 0..3 {
                let file = outcome.chain.files[i]
                    .as_ref()
                    .ok_or(AppendError::Offline)?;
                let disk = outcome.chain.physical[i]
                    .as_ref()
                    .ok_or(AppendError::Offline)?;
                if !file.matches_identity(disk.file_identity().ok_or(AppendError::Offline)?) {
                    return Err(AppendError::Offline);
                }
            }
            Ok::<_, AppendError>(())
        })();
        if let Err(error) = validate {
            return Err((outcome, error));
        }
        let meta = outcome.metadata;
        let header = SegmentHeader {
            identity: meta.old_header.identity,
            leader_epoch: meta.terminal_epoch,
            generation: meta.pending.new_generation,
            base_offset: meta.terminal_c,
            predecessor_generation: meta.old_header.generation,
            predecessor_c: meta.terminal_c,
        };
        let mut sealed = self
            .partition
            .inventory
            .row(outcome.capture.source.key)
            .expect("validated")
            .metadata();
        sealed.status = 3;
        sealed.terminal_c = meta.terminal_c;
        sealed.terminal_group_sequence = meta.terminal.group_sequence;
        sealed.terminal_seal_end = meta.terminal.byte_position;
        let stored = StoredFile::bound(
            outcome.chain.files[1].take().expect("validated"),
            outcome.chain.physical[1].take().expect("validated"),
        );
        let slot = outcome.capture.slot.take().expect("validated");
        let key = match self
            .partition
            .inventory
            .install_roll(slot, sealed, header, stored)
        {
            Ok(key) => key,
            Err((slot, stored, _)) => {
                outcome.capture.slot = Some(slot);
                let (file, disk) = stored.into_parts();
                outcome.chain.files[1] = Some(file);
                outcome.chain.physical[1] = Some(disk);
                return Err((outcome, AppendError::Offline));
            }
        };
        let old_state = std::mem::replace(
            &mut self.partition.state,
            StoredFile::bound(
                outcome.chain.files[2].take().expect("validated"),
                outcome.chain.physical[2].take().expect("validated"),
            ),
        );
        let (old_state, old_disk) = old_state.into_parts();
        self.partition.writer = WriterCursor {
            source: key,
            byte_position: 160,
            next_ordinal: 0,
        };
        self.manifest = self.manifest.apply_roll(
            outcome.capture.names,
            outcome.inventory,
            outcome.chain.hashes[2],
        );
        let committed = CommittedRoll {
            old_generation: meta.old_header.generation,
            generation: key.generation(),
            state_revision: outcome.capture.names.final_revision,
            l: meta.state.l,
            c: meta.terminal_c,
            source: meta.terminal,
            header_sha256: outcome.chain.hashes[1],
            state_sha256: outcome.chain.hashes[2],
        };
        drop(old_state);
        drop(outcome.chain.files[0].take());
        let intent_disk = outcome.chain.physical[0].take().expect("validated");
        let closes = outcome
            .chain
            .closes
            .each_mut()
            .map(|c| Some(c.take().expect("validated").wait()));
        let displaced = outcome.chain.displaced.each_mut().map(|w| w.take());
        Ok((
            committed,
            Retirement {
                state: StateRetirement {
                    closes,
                    physical: [Some(old_disk), Some(intent_disk)],
                    displaced,
                    closed: std::array::from_fn(|_| None),
                    failed: false,
                },
                _outcome: outcome,
            },
        ))
    }
}
pub(super) struct Retirement {
    state: StateRetirement,
    _outcome: RollPublicationOutcome,
}
impl Retirement {
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), AppendError>> {
        self.state.poll(cx)
    }
}
async fn publish(
    ctx: ShardContext,
    plans: PublicationSessionPermit,
    pending: [Option<BoundPendingPhysicalDisk>; 3],
    mut outcome: RollPublicationOutcome,
) -> RollPublicationOutcome {
    let expectation = Stage0Expectation::Roll {
        metadata: outcome.metadata,
        hashes: outcome.chain.hashes,
    };
    outcome.chain =
        super::metadata_chain::publish(ctx, plans, pending, outcome.chain, expectation).await;
    outcome
}
fn publication_frame_size<F: Future<Output = RollPublicationOutcome>>(
    _: impl FnOnce(
        ShardContext,
        PublicationSessionPermit,
        [Option<BoundPendingPhysicalDisk>; 3],
        RollPublicationOutcome,
    ) -> F,
) -> usize {
    size_of::<F>()
}
fn hex(source: &[u8], out: &mut [u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for (byte, pair) in source.iter().zip(out.as_chunks_mut::<2>().0) {
        pair[0] = DIGITS[(byte >> 4) as usize];
        pair[1] = DIGITS[(byte & 15) as usize];
    }
}
