//! Funded committed rows and exact snapshot images. Encoding is CPU-only and
//! returns no durable authority; publication remains the canonical owner's job.
use super::*;
use crate::{
    codec::{
        envelope::{SnapshotKind, StorageIdentity},
        state::{CheckpointReference, EpochEntry, InventoryEntry, SourcePosition},
        storage_encode::{self as enc, OwnedProducer},
    },
    storage::AdmissionScope,
};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointMetadata {
    pub identity: StorageIdentity,
    pub revision: u64,
    pub l: i64,
    pub c: i64,
    pub source: SourcePosition,
    pub last_broker_time: i64,
}
/// Digest is the authoritative inventory field payload: LE count + ordered wire rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InventoryCaptureSummary {
    pub structural_version: u64,
    pub count: u32,
    pub expected_encoded_sha256: [u8; 32],
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateMetadata {
    pub generation_high_water: u64,
    pub state_revision: u64,
    pub l: i64,
    pub active_generation: u64,
    pub inventory: InventoryCaptureSummary,
    pub previous_checkpoint: CheckpointReference,
    pub lifecycle_operation: [u8; 16],
    pub format_config_revision: u64,
}
struct Plan {
    scope: Option<AdmissionScope>,
    producers: CaptureRows<OwnedProducer>,
    scratch: CaptureRows<OwnedProducer>,
    epochs: CaptureRows<EpochEntry>,
    inventory: CaptureRows<InventoryEntry>,
    coordinator: Option<crate::buffer::SharedBuffer>,
    capture_overhead: u64,
    staging_peak: u64,
    final_start: usize,
    final_l: Option<i64>,
    final_inventory_hash: [u8; 32],
    source_found: bool,
    inventory_last_terminal: i64,
    inventory_last_sequence: u64,
    limits: StateLimits,
    cp: Option<CheckpointMetadata>,
    state: Option<StateMetadata>,
    outputs: Option<[OwnedBuffer; 3]>,
    workspace: Option<OwnedBuffer>,
    initialization: Option<[crate::buffer::BufferInitialization; 4]>,
    hashes: [[u8; 32]; 3],
    retries: usize,
    stage: usize,
    index: usize,
    width: usize,
    left: usize,
    mid: usize,
    right: usize,
    end: usize,
    image: super::image::ImageKernel,
    sha: Sha256,
    total_bytes: usize,
    total_cells: usize,
    #[cfg(test)]
    validation_peaks: (usize, usize),
}
pub struct CheckpointStaging {
    plan: Box<Plan>,
    credit: Lease,
}
pub struct CheckpointInput {
    plan: Box<Plan>,
    credit: Lease,
}
pub struct EncodedCheckpoint {
    input: CheckpointInput,
}
impl EncodedCheckpoint {
    pub(crate) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.input
            .plan
            .scope
            .as_ref()
            .unwrap()
            .validate_accepted(ctx)
    }
    pub(crate) fn snapshot_pin(&self) -> Result<Option<crate::buffer::SharedBuffer>, CpuFailure> {
        self.input
            .plan
            .coordinator
            .as_ref()
            .map(|bytes| bytes.try_clone().map_err(|_| CpuFailure::Pressure))
            .transpose()
    }
    pub(crate) fn staging_peak(&self) -> u64 {
        self.input.plan.staging_peak
    }
    pub(crate) fn replacement_selection(&self) -> Option<(usize, i64)> {
        self.input
            .plan
            .final_l
            .map(|l| (self.input.plan.final_start, l))
    }
    pub(crate) fn replacement_inventory(&self) -> Option<InventoryCaptureSummary> {
        self.input.plan.final_l.map(|_| InventoryCaptureSummary {
            structural_version: self.state_metadata().inventory.structural_version + 2,
            count: (self.input.plan.inventory.len() - self.input.plan.final_start) as u32,
            expected_encoded_sha256: self.input.plan.final_inventory_hash,
        })
    }
    pub fn checkpoint_metadata(&self) -> CheckpointMetadata {
        self.input.plan.cp.unwrap()
    }
    pub fn state_metadata(&self) -> StateMetadata {
        self.input.plan.state.unwrap()
    }
    pub fn matches_inventory(&self, expected: InventoryCaptureSummary) -> bool {
        self.state_metadata().inventory == expected
    }
    pub(crate) fn matches_scope(&self, scope: &AdmissionScope) -> bool {
        self.input.plan.scope.as_ref().unwrap().same(scope)
    }
    pub fn hashes(&self) -> [[u8; 32]; 3] {
        self.input.plan.hashes
    }
    pub fn into_parts(
        mut self,
    ) -> (
        [OwnedBuffer; 3],
        [[u8; 32]; 3],
        CheckpointMetadata,
        StateMetadata,
    ) {
        (
            self.input.plan.outputs.take().unwrap(),
            self.input.plan.hashes,
            self.checkpoint_metadata(),
            self.state_metadata(),
        )
    }
}
pub struct CaptureRows<T> {
    pub(super) rows: Vec<T>,
    pub(super) _credit: Lease,
}
impl<T> std::ops::Deref for CaptureRows<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.rows
    }
}
impl<T> CaptureRows<T> {
    pub fn capacity(&self) -> usize {
        self.rows.capacity()
    }
    pub fn push(&mut self, value: T) -> Result<(), CpuFailure> {
        if self.rows.len() == self.rows.capacity() {
            return Err(CpuFailure::InvalidInput);
        }
        self.rows.push(value);
        Ok(())
    }
}
impl<T> enc::CaptureSink<T> for CaptureRows<T> {
    fn len(&self) -> usize {
        self.rows.len()
    }
    fn capacity(&self) -> usize {
        self.rows.capacity()
    }
    fn push_cell(&mut self, value: T) -> crate::codec::Result<()> {
        self.push(value).map_err(|_| CodecError::Pressure)
    }
}
pub(super) fn vector<T>(ctx: &ShardContext, capacity: usize) -> Result<CaptureRows<T>, CpuFailure> {
    let capacity = capacity.max(1);
    let bytes = capacity
        .checked_mul(size_of::<T>())
        .and_then(|n| n.checked_add(size_of::<(Vec<T>, Lease)>()))
        .ok_or(CpuFailure::InvalidInput)?;
    let credit = ctx
        .memory()
        .pool(Pool::Checkpoint)
        .try_reserve(Capacity::new(bytes as u64, 1))
        .map_err(|_| CpuFailure::Pressure)?;
    let (rows, credit) =
        crate::buffer::try_fixed_slots(capacity, credit).map_err(|(_, _)| CpuFailure::Pressure)?;
    Ok(CaptureRows {
        rows,
        _credit: credit,
    })
}
impl CheckpointStaging {
    /// Claims layout, both producer arrays, epoch and inventory backing before allocation.
    /// Rows are empty until the owner's bounded committed capture fills them.
    pub fn prepare(
        ctx: &ShardContext,
        producers: usize,
        epochs: usize,
        inventory: usize,
    ) -> Result<Self, CpuFailure> {
        ctx.validate(&ctx.token()).map_err(|_| CpuFailure::Closed)?;
        let raw = ctx.config().raw();
        if producers > raw.limits.producers_per_partition as usize
            || epochs > raw.limits.epochs_per_partition as usize
            || inventory == 0
            || inventory > 512
            || inventory as u64 > raw.disk.physical_objects
        {
            return Err(CpuFailure::InvalidInput);
        }
        let bytes = size_of::<Plan>() + size_of::<Self>();
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(bytes as u64, 1))
            .map_err(|_| CpuFailure::Pressure)?;
        let plan = Box::new(Plan {
            scope: None,
            producers: vector(ctx, producers)?,
            scratch: vector(ctx, producers)?,
            epochs: vector(ctx, epochs)?,
            inventory: vector(ctx, inventory)?,
            coordinator: None,
            capture_overhead: 0,
            staging_peak: 0,
            final_start: 0,
            final_l: None,
            final_inventory_hash: [0; 32],
            source_found: false,
            inventory_last_terminal: 0,
            inventory_last_sequence: 0,
            limits: StateLimits {
                bytes: raw.limits.snapshot_staging_bytes as usize,
                producers: raw.limits.producers_per_partition as u32,
                epochs: raw.limits.epochs_per_partition as u32,
                inventory: raw.disk.physical_objects.min(512) as u32,
                ..StateLimits::default()
            },
            cp: None,
            state: None,
            outputs: None,
            workspace: None,
            initialization: None,
            hashes: [[0; 32]; 3],
            retries: 0,
            stage: 0,
            index: 0,
            width: 1,
            left: 0,
            mid: 0,
            right: 0,
            end: 0,
            image: super::image::ImageKernel::default(),
            sha: Sha256::new(),
            total_bytes: 0,
            total_cells: 0,
            #[cfg(test)]
            validation_peaks: (0, 0),
        });
        Ok(Self { plan, credit })
    }
    pub(crate) fn set_internal_replacement(&mut self, start: usize, l: i64) {
        self.plan.final_start = start;
        self.plan.final_l = Some(l);
    }
    pub(crate) fn set_capture_overhead(&mut self, bytes: u64) {
        self.plan.capture_overhead = bytes;
    }
    pub(crate) fn set_coordinator(&mut self, bytes: crate::buffer::SharedBuffer) {
        self.plan.coordinator = Some(bytes);
    }
    pub fn inventory_mut(&mut self) -> &mut CaptureRows<InventoryEntry> {
        &mut self.plan.inventory
    }
    pub fn producers_mut(&mut self) -> &mut CaptureRows<OwnedProducer> {
        &mut self.plan.producers
    }
    pub fn epochs_mut(&mut self) -> &mut CaptureRows<EpochEntry> {
        &mut self.plan.epochs
    }
    #[allow(clippy::result_large_err)]
    pub fn into_input(
        self,
        ctx: &ShardContext,
        cp: CheckpointMetadata,
        state: StateMetadata,
        scope: AdmissionScope,
        retries: usize,
    ) -> Result<CheckpointInput, (Self, AdmissionScope, CpuFailure)> {
        if let Err(e) = scope.validate(ctx) {
            return Err((self, scope, e));
        }
        let mut input = CheckpointInput {
            plan: self.plan,
            credit: self.credit,
        };
        input.plan.scope = Some(scope);
        if let Err(e) = input.configure(ctx, cp, state, retries) {
            let scope = input.plan.scope.take().unwrap();
            return Err((
                Self {
                    plan: input.plan,
                    credit: input.credit,
                },
                scope,
                e,
            ));
        }
        Ok(input)
    }
}
impl CheckpointInput {
    /// Called after both source guards finish at the committed barrier. Failure
    /// retains all captured rows and previously admitted backing unchanged.
    fn configure(
        &mut self,
        ctx: &ShardContext,
        cp: CheckpointMetadata,
        state: StateMetadata,
        retries: usize,
    ) -> Result<(), CpuFailure> {
        self.plan.scope.as_ref().unwrap().validate(ctx)?;
        if self.plan.outputs.is_some()
            || cp.identity != self.plan.scope.as_ref().unwrap().identity()
            || cp.l != self.plan.final_l.unwrap_or(state.l)
            || self.plan.final_start >= self.plan.inventory.len()
            || self.plan.final_l.is_some_and(|l| {
                l < state.l || l > cp.c || self.plan.inventory[self.plan.final_start].base > l
            })
            || state.state_revision.checked_add(2).is_none()
            || cp.revision == 0
            || state.inventory.count as usize != self.plan.inventory.len()
            || state.inventory.count == 0
        {
            return Err(CpuFailure::InvalidInput);
        }
        let p = self.plan.checkpoint(cp);
        let length = enc::Plan::owned_checkpoint(p, self.plan.limits, retries)
            .map_err(|_| CpuFailure::InvalidInput)?
            .encoded_len()
            .checked_add(112)
            .ok_or(CpuFailure::InvalidInput)?;
        let state_len = self
            .plan
            .state_plan(&state, state.previous_checkpoint, false)?
            .encoded_len()
            .checked_add(112)
            .ok_or(CpuFailure::InvalidInput)?;
        let final_len = self
            .plan
            .state_plan(
                &state,
                CheckpointReference {
                    generation: state.generation_high_water,
                    c: cp.c,
                    group_sequence: cp.source.group_sequence,
                    byte_position: cp.source.byte_position,
                    sha256: [1; 32],
                },
                true,
            )?
            .encoded_len()
            .checked_add(112)
            .ok_or(CpuFailure::InvalidInput)?;
        let budget = ctx.memory().pool(Pool::Checkpoint);
        let scratch = ValidationScratch::bytes_for(length.max(state_len).max(final_len) - 112)
            .map_err(|_| CpuFailure::InvalidInput)?;
        if let Some(coordinator) = &self.plan.coordinator {
            let widths = [state_len, length, final_len, scratch];
            let mut peak = self
                .credit
                .charge()
                .bytes
                .checked_add(self.plan.capture_overhead)
                .ok_or(CpuFailure::InvalidInput)?;
            for credit in [
                &self.plan.producers._credit,
                &self.plan.scratch._credit,
                &self.plan.epochs._credit,
                &self.plan.inventory._credit,
            ] {
                peak = peak
                    .checked_add(credit.charge().bytes)
                    .ok_or(CpuFailure::InvalidInput)?;
            }
            peak = peak
                .checked_add(coordinator.retained_charge().bytes)
                .ok_or(CpuFailure::InvalidInput)?;
            for width in widths {
                peak = peak
                    .checked_add(
                        OwnedBuffer::charge(width)
                            .map_err(|_| CpuFailure::InvalidInput)?
                            .bytes,
                    )
                    .ok_or(CpuFailure::InvalidInput)?;
            }
            self.plan.staging_peak = peak;
            if peak > ctx.config().raw().limits.snapshot_staging_bytes {
                return Err(CpuFailure::Pressure);
            }
        }
        self.plan.initialization = Some([
            crate::buffer::BufferInitialization::prepare(budget, state_len)
                .map_err(|_| CpuFailure::Pressure)?,
            crate::buffer::BufferInitialization::prepare(budget, length)
                .map_err(|_| CpuFailure::Pressure)?,
            crate::buffer::BufferInitialization::prepare(budget, final_len)
                .map_err(|_| CpuFailure::Pressure)?,
            crate::buffer::BufferInitialization::prepare(budget, scratch)
                .map_err(|_| CpuFailure::Pressure)?,
        ]);
        self.plan.cp = Some(cp);
        self.plan.state = Some(state);
        self.plan.retries = retries;
        Ok(())
    }
    pub(crate) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.plan.scope.as_ref().unwrap().validate(ctx)?;
        if self.plan.outputs.is_none() && self.plan.initialization.is_none() {
            return Err(CpuFailure::InvalidInput);
        }
        Ok(())
    }
    pub(crate) fn retained_charge(&self) -> u64 {
        self.credit.charge().bytes
            + self.plan.initialization.as_ref().map_or(0, |a| {
                a.iter()
                    .map(|b| OwnedBuffer::charge(b.capacity()).unwrap().bytes)
                    .sum()
            })
            + self
                .plan
                .coordinator
                .as_ref()
                .map_or(0, |b| OwnedBuffer::charge(b.capacity()).unwrap().bytes)
            + self.plan.producers._credit.charge().bytes
            + self.plan.scratch._credit.charge().bytes
            + self.plan.epochs._credit.charge().bytes
            + self.plan.inventory._credit.charge().bytes
            + self
                .plan
                .workspace
                .as_ref()
                .map_or(0, |b| OwnedBuffer::charge(b.capacity()).unwrap().bytes)
            + 3 * size_of::<OwnedBuffer>() as u64
    }
    pub(crate) fn source_bytes(&self) -> usize {
        self.plan.outputs.as_ref().map_or_else(
            || {
                self.plan
                    .initialization
                    .as_ref()
                    .map_or(0, |a| a[..3].iter().map(|b| b.capacity()).sum())
            },
            |b| b.iter().map(OwnedBuffer::capacity).sum(),
        )
    }
    pub(crate) fn finish(self) -> EncodedCheckpoint {
        EncodedCheckpoint { input: self }
    }
    pub(crate) fn needs_validation(&self) -> bool {
        self.plan.stage >= 2 && self.plan.stage < 17 && (self.plan.stage - 2) % 5 == 4
    }
    pub(crate) fn run_validation(
        &mut self,
        bytes: usize,
        cells: usize,
    ) -> (usize, usize, usize, Result<(), CpuFailure>) {
        let plan = &mut self.plan;
        let slot = [1, 0, 2][(plan.stage - 2) / 5];
        let buffer = &plan.outputs.as_ref().unwrap()[slot];
        let kind = if slot == 1 {
            RecordKind::Checkpoint
        } else {
            RecordKind::PartitionState
        };
        let report = super::image::validate_image(
            buffer.as_slice(),
            kind,
            plan.limits,
            plan.workspace.as_mut().unwrap().as_mut_slice(),
            bytes,
            cells,
        );
        #[cfg(test)]
        {
            plan.validation_peaks.0 = plan.validation_peaks.0.max(report.peaks.0);
            plan.validation_peaks.1 = plan.validation_peaks.1.max(report.peaks.1);
        }
        if report.result.is_ok() {
            plan.reset();
        }
        (report.bytes, report.cells, report.yields, report.result)
    }

    pub(crate) fn step(
        &mut self,
        bytes: usize,
        cells: usize,
    ) -> (usize, usize, Option<Result<(), CpuFailure>>) {
        let before = (self.plan.total_bytes, self.plan.total_cells);
        let result = self.plan.step(bytes.min(65536), cells.min(128));
        (
            self.plan.total_bytes - before.0,
            self.plan.total_cells - before.1,
            result,
        )
    }
}
impl Plan {
    fn checkpoint(&self, cp: CheckpointMetadata) -> enc::OwnedCheckpoint<'_> {
        enc::OwnedCheckpoint {
            l: cp.l,
            c: cp.c,
            source: cp.source,
            epochs: &self.epochs,
            producers: &self.producers,
            coordinator: self
                .coordinator
                .as_ref()
                .map_or(&[], crate::buffer::SharedBuffer::as_slice),
            last_broker_time: cp.last_broker_time,
        }
    }
    fn state_plan<'a>(
        &'a self,
        s: &StateMetadata,
        checkpoint: CheckpointReference,
        final_image: bool,
    ) -> Result<enc::Plan<'a>, CpuFailure> {
        let mut planner = enc::Planner::new(
            enc::Payload::PartitionState(enc::PartitionState {
                generation_high_water: s.generation_high_water,
                l: if final_image {
                    self.final_l.unwrap_or(s.l)
                } else {
                    s.l
                },
                active_generation: s.active_generation,
                inventory: if final_image {
                    &self.inventory[self.final_start..]
                } else {
                    &self.inventory
                },
                checkpoint,
                lifecycle_operation: s.lifecycle_operation,
                format_config_revision: s.format_config_revision,
                pending_roll: None,
            }),
            self.limits,
        )
        .map_err(|_| CpuFailure::InvalidInput)?;
        planner.step(1).map_err(|_| CpuFailure::InvalidInput)?;
        planner.finish().map_err(|_| CpuFailure::InvalidInput)
    }
    fn reset(&mut self) {
        self.index = 0;
        self.sha = Sha256::new();
        self.stage += 1;
    }
    fn step(&mut self, bytes: usize, cells: usize) -> Option<Result<(), CpuFailure>> {
        let result = self.step_inner(bytes, cells);
        match result {
            Ok(done) => done.then_some(Ok(())),
            Err(e) => Some(Err(e)),
        }
    }
    fn step_inner(&mut self, bytes: usize, cells: usize) -> Result<bool, CpuFailure> {
        if bytes == 0 || cells == 0 {
            return Err(CpuFailure::InvalidInput);
        }
        if let Some(initialization) = self.initialization.as_mut() {
            let index = self.index;
            let before = initialization[index].initialized();
            if initialization[index].step(bytes) {
                self.index += 1;
            }
            self.total_bytes += initialization[index].initialized() - before;
            self.total_cells += 1;
            if self.index == 4 {
                let [a, b, c, d] = self.initialization.take().unwrap();
                self.outputs = Some([
                    a.finish().map_err(|_| CpuFailure::InvalidInput)?,
                    b.finish().map_err(|_| CpuFailure::InvalidInput)?,
                    c.finish().map_err(|_| CpuFailure::InvalidInput)?,
                ]);
                self.workspace = Some(d.finish().map_err(|_| CpuFailure::InvalidInput)?);
                self.index = 0;
            }
            return Ok(false);
        }
        // Stage0 validates the captured retry total, in bounded row cells.
        if self.stage == 0 {
            let n = cells.min(bytes / size_of::<OwnedProducer>());
            if n == 0 {
                return Err(CpuFailure::InvalidInput);
            }
            let end = (self.index + n).min(self.producers.len());
            for p in &self.producers[self.index..end] {
                if p.retry_count > 5 {
                    return Err(CpuFailure::InvalidInput);
                }
                self.left = self
                    .left
                    .checked_add(p.retry_count)
                    .ok_or(CpuFailure::InvalidInput)?;
            }
            self.total_cells += end - self.index;
            self.total_bytes += (end - self.index) * size_of::<OwnedProducer>();
            self.index = end;
            if end == self.producers.len() {
                if self.left != self.retries {
                    return Err(CpuFailure::InvalidInput);
                }
                self.left = 0;
                self.reset();
            }
            return Ok(false);
        }
        if self.stage == 1 {
            let n = (cells / 4).min(bytes / (size_of::<OwnedProducer>() * 4));
            if n == 0 {
                return Err(CpuFailure::InvalidInput);
            }
            let length = self.producers.len();
            if self.width >= length {
                self.reset();
                return Ok(false);
            }
            for _ in 0..n {
                if self.scratch.len() == length {
                    std::mem::swap(&mut self.producers, &mut self.scratch);
                    self.scratch.rows.clear();
                    self.width = self.width.checked_mul(2).ok_or(CpuFailure::InvalidInput)?;
                    self.index = 0;
                    self.left = 0;
                    self.mid = 0;
                    self.right = 0;
                    self.end = 0;
                    break;
                }
                if self.left == self.mid && self.right == self.end {
                    self.left = self.index;
                    self.mid = (self.index + self.width).min(length);
                    self.right = self.mid;
                    self.end = (self.mid + self.width).min(length);
                    self.index = self.end;
                }
                let selected = if self.left < self.mid
                    && (self.right == self.end
                        || self.producers[self.left].producer_id
                            <= self.producers[self.right].producer_id)
                {
                    let p = self.producers[self.left];
                    self.left += 1;
                    p
                } else {
                    let p = self.producers[self.right];
                    self.right += 1;
                    p
                };
                self.scratch.push(selected)?;
                self.total_cells += 4;
                self.total_bytes += size_of::<OwnedProducer>() * 4;
            }
            return Ok(false);
        }
        // Bind the complete immutable source only after all three images validate.
        if self.stage == 17 {
            let state = self.state.unwrap();
            let cp = self.cp.unwrap();
            let initial = self.index == 0;
            let overhead = usize::from(initial) * 4;
            let n = ((cells - usize::from(initial)) / 3)
                .min(bytes.saturating_sub(overhead) / (size_of::<InventoryEntry>() + 48));
            if n == 0 {
                return Err(CpuFailure::InvalidInput);
            }
            let buffer = self.outputs.as_ref().unwrap()[0].as_slice();
            // Three preceding fixed scalar TLVs are 16 bytes each. Field4 is
            // emitted by the shared encoder; hash its exact count + row bytes.
            const START: usize = 112 + 3 * 16 + 8;
            if initial {
                self.sha.update(&buffer[START..START + 4]);
            }
            let end = (self.index + n).min(self.inventory.len());
            for index in self.index..end {
                let row = self.inventory[index];
                if row.base > cp.c
                    || (index == 0 && row.base > state.l)
                    || (index > 0 && self.inventory_last_terminal != row.base)
                    || (row.status == 3
                        && (row.terminal_c > cp.c
                            || (index > 0
                                && self.inventory_last_sequence >= row.terminal_group_sequence)))
                {
                    return Err(CpuFailure::InvalidInput);
                }
                let predecessor_sequence = self.inventory_last_sequence;
                self.inventory_last_terminal = row.terminal_c;
                self.inventory_last_sequence = row.terminal_group_sequence;
                self.sha
                    .update(&buffer[START + 4 + index * 48..START + 4 + (index + 1) * 48]);
                if row.generation == cp.source.generation {
                    if index < self.final_start
                        || row.base > cp.c
                        || row.status == 1
                        || (index > 0
                            && (cp.source.group_sequence <= predecessor_sequence
                                || cp.source.byte_position <= 160))
                        || (row.status == 3
                            && (cp.c > row.terminal_c
                                || cp.source.group_sequence > row.terminal_group_sequence
                                || cp.source.byte_position > row.terminal_seal_end))
                    {
                        return Err(CpuFailure::InvalidInput);
                    }
                    self.source_found = true;
                }
            }
            self.total_cells += (end - self.index) * 3 + usize::from(initial);
            self.total_bytes += (end - self.index) * (size_of::<InventoryEntry>() + 48) + overhead;
            self.index = end;
            if end == self.inventory.len() {
                let digest: [u8; 32] = self.sha.clone().finalize().into();
                if digest != state.inventory.expected_encoded_sha256 || !self.source_found {
                    return Err(CpuFailure::InvalidInput);
                }
                self.stage = 18;
                self.index = 0;
                self.sha = Sha256::new();
                return Ok(false);
            }
            return Ok(false);
        }
        if self.stage == 18 {
            const START: usize = 112 + 3 * 16 + 8;
            let count = self.inventory.len() - self.final_start;
            let initial = self.index == 0;
            let end = (self.index + (cells / 2).min(bytes.saturating_sub(4) / 48)).min(count);
            if end == self.index && self.index < count {
                return Err(CpuFailure::InvalidInput);
            }
            let output = self.outputs.as_ref().unwrap()[2].as_slice();
            if initial {
                self.sha.update(&output[START..START + 4]);
                self.total_bytes += 4;
                self.total_cells += 1;
            }
            for index in self.index..end {
                self.sha
                    .update(&output[START + 4 + index * 48..START + 4 + (index + 1) * 48]);
                self.total_bytes += 48;
                self.total_cells += 1;
            }
            self.index = end;
            if end == count {
                self.final_inventory_hash = self.sha.clone().finalize().into();
                self.stage = 19;
                return Ok(true);
            }
            return Ok(false);
        }
        // CP first; its whole-file hash is embedded in the final state.
        let order = [1usize, 0, 2];
        let block = (self.stage - 2) / 5;
        let phase = (self.stage - 2) % 5;
        if block >= 3 {
            return Ok(true);
        }
        let slot = order[block];
        let cp = self.cp.unwrap();
        let state = self.state.unwrap();
        let reference = if slot == 2 {
            CheckpointReference {
                generation: state.generation_high_water,
                c: cp.c,
                group_sequence: cp.source.group_sequence,
                byte_position: cp.source.byte_position,
                sha256: self.hashes[1],
            }
        } else {
            state.previous_checkpoint
        };
        if phase == 4 {
            return Err(CpuFailure::InvalidInput);
        }
        let mut outputs = self.outputs.take().unwrap();
        let mut image = std::mem::take(&mut self.image);
        let encoded = (|| {
            let payload = if phase == 0 {
                Some(if slot == 1 {
                    enc::Plan::owned_checkpoint(self.checkpoint(cp), self.limits, self.retries)
                        .map_err(|_| CpuFailure::InvalidInput)?
                } else {
                    self.state_plan(&state, reference, slot == 2)?
                })
            } else {
                None
            };
            image.step(
                phase,
                payload.as_ref(),
                super::image::SnapshotImage {
                    identity: cp.identity,
                    kind: if slot == 1 {
                        SnapshotKind::Checkpoint
                    } else {
                        SnapshotKind::State
                    },
                    revision: if slot == 1 {
                        cp.revision
                    } else {
                        state.state_revision + if slot == 0 { 1 } else { 2 }
                    },
                },
                outputs[slot].as_mut_slice(),
                self.limits,
                bytes,
                cells,
            )
        })();
        self.image = image;
        self.outputs = Some(outputs);
        let report = encoded?;
        self.total_bytes += report.bytes;
        self.total_cells += report.cells;
        if let Some(hash) = report.hash {
            self.hashes[slot] = hash;
        }
        if report.done {
            self.reset();
        }

        Ok(self.stage == 18)
    }
}
#[cfg(test)]
mod tests;
