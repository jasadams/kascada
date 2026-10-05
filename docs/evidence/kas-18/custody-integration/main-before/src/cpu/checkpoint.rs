//! Funded committed rows and exact snapshot images. Encoding is CPU-only and
//! returns no durable authority; publication remains the canonical owner's job.
use super::*;
use crate::{
    codec::{
        envelope::{SnapshotHeader, SnapshotKind, StorageIdentity},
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateMetadata {
    pub generation_high_water: u64,
    pub state_revision: u64,
    pub l: i64,
    pub active_generation: u64,
    pub inventory: [InventoryEntry; 1],
    pub previous_checkpoint: CheckpointReference,
    pub lifecycle_operation: [u8; 16],
    pub format_config_revision: u64,
}
struct Plan {
    scope: Option<AdmissionScope>,
    producers: CaptureRows<OwnedProducer>,
    scratch: CaptureRows<OwnedProducer>,
    epochs: CaptureRows<EpochEntry>,
    limits: StateLimits,
    cp: Option<CheckpointMetadata>,
    state: Option<StateMetadata>,
    outputs: Option<[OwnedBuffer; 3]>,
    workspace: Option<OwnedBuffer>,
    hashes: [[u8; 32]; 3],
    retries: usize,
    stage: usize,
    index: usize,
    width: usize,
    left: usize,
    mid: usize,
    right: usize,
    end: usize,
    continuation: enc::Continuation,
    crc: u32,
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
    pub fn checkpoint_metadata(&self) -> CheckpointMetadata {
        self.input.plan.cp.unwrap()
    }
    pub fn state_metadata(&self) -> StateMetadata {
        self.input.plan.state.unwrap()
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
    rows: Vec<T>,
    _credit: Lease,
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
fn vector<T>(ctx: &ShardContext, capacity: usize) -> Result<CaptureRows<T>, CpuFailure> {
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
    /// Claims layout + both producer arrays + epoch backing before allocation.
    /// Rows are empty until the owner's bounded committed capture fills them.
    pub fn prepare(
        ctx: &ShardContext,
        producers: usize,
        epochs: usize,
    ) -> Result<Self, CpuFailure> {
        ctx.validate(&ctx.token()).map_err(|_| CpuFailure::Closed)?;
        let raw = ctx.config().raw();
        if producers > raw.limits.producers_per_partition as usize
            || epochs > raw.limits.epochs_per_partition as usize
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
            limits: StateLimits {
                bytes: raw.limits.snapshot_staging_bytes as usize,
                producers: raw.limits.producers_per_partition as u32,
                epochs: raw.limits.epochs_per_partition as u32,
                inventory: raw.disk.physical_objects as u32,
                ..StateLimits::default()
            },
            cp: None,
            state: None,
            outputs: None,
            workspace: None,
            hashes: [[0; 32]; 3],
            retries: 0,
            stage: 0,
            index: 0,
            width: 1,
            left: 0,
            mid: 0,
            right: 0,
            end: 0,
            continuation: enc::Continuation::default(),
            crc: 0,
            sha: Sha256::new(),
            total_bytes: 0,
            total_cells: 0,
            #[cfg(test)]
            validation_peaks: (0, 0),
        });
        Ok(Self { plan, credit })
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
            || cp.l != state.l
            || state.state_revision.checked_add(2).is_none()
            || cp.revision == 0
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
            .state_plan(&state, state.previous_checkpoint)?
            .encoded_len()
            .checked_add(112)
            .ok_or(CpuFailure::InvalidInput)?;
        let budget = ctx.memory().pool(Pool::Checkpoint);
        let buffers = [
            OwnedBuffer::try_zeroed(budget, state_len).map_err(|_| CpuFailure::Pressure)?,
            OwnedBuffer::try_zeroed(budget, length).map_err(|_| CpuFailure::Pressure)?,
            OwnedBuffer::try_zeroed(budget, state_len).map_err(|_| CpuFailure::Pressure)?,
        ];
        let scratch = ValidationScratch::bytes_for(length.max(state_len) - 112)
            .map_err(|_| CpuFailure::InvalidInput)?;
        let workspace =
            OwnedBuffer::try_zeroed(budget, scratch).map_err(|_| CpuFailure::Pressure)?;
        self.plan.outputs = Some(buffers);
        self.plan.workspace = Some(workspace);
        self.plan.cp = Some(cp);
        self.plan.state = Some(state);
        self.plan.retries = retries;
        Ok(())
    }
    pub(crate) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.plan.scope.as_ref().unwrap().validate(ctx)?;
        if self.plan.outputs.is_none() {
            return Err(CpuFailure::InvalidInput);
        }
        Ok(())
    }
    pub(crate) fn retained_charge(&self) -> u64 {
        self.credit.charge().bytes
            + self.plan.producers._credit.charge().bytes
            + self.plan.scratch._credit.charge().bytes
            + self.plan.epochs._credit.charge().bytes
            + self
                .plan
                .workspace
                .as_ref()
                .map_or(0, |b| OwnedBuffer::charge(b.capacity()).unwrap().bytes)
            + 3 * size_of::<OwnedBuffer>() as u64
    }
    pub(crate) fn source_bytes(&self) -> usize {
        self.plan
            .outputs
            .as_ref()
            .map_or(0, |b| b.iter().map(OwnedBuffer::capacity).sum())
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
        let mut totals = (0, 0, 0);
        let result = (|| {
            let buffer = &plan.outputs.as_ref().unwrap()[slot];
            let kind = if slot == 1 {
                RecordKind::Checkpoint
            } else {
                RecordKind::PartitionState
            };
            let mut validator = RecordRef::payload(kind, &buffer.as_slice()[112..])
                .validator(plan.limits, plan.workspace.as_mut().unwrap().as_mut_slice())
                .map_err(|_| CpuFailure::InvalidInput)?;
            loop {
                let p = validator
                    .step(cells.min(128), bytes.min(65536))
                    .map_err(|_| CpuFailure::InvalidInput)?;
                #[cfg(test)]
                {
                    plan.validation_peaks.0 = plan.validation_peaks.0.max(p.bytes);
                    plan.validation_peaks.1 = plan.validation_peaks.1.max(p.items);
                }
                totals.0 += p.bytes;
                totals.1 += p.items;
                if p.done {
                    break;
                }
                totals.2 += 1;
                thread::yield_now();
            }
            validator.finish().map_err(|_| CpuFailure::InvalidInput)?;
            Ok(())
        })();
        if result.is_ok() {
            plan.reset();
        }
        (totals.0, totals.1, totals.2, result)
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
            coordinator: &[],
            last_broker_time: cp.last_broker_time,
        }
    }
    fn state_plan<'a>(
        &self,
        s: &'a StateMetadata,
        checkpoint: CheckpointReference,
    ) -> Result<enc::Plan<'a>, CpuFailure> {
        let mut planner = enc::Planner::new(
            enc::Payload::PartitionState(enc::PartitionState {
                generation_high_water: s.generation_high_water,
                l: s.l,
                active_generation: s.active_generation,
                inventory: &s.inventory,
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
        self.crc = 0;
        self.sha = Sha256::new();
        self.continuation = enc::Continuation::default();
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
        match phase {
            0 => {
                // Move buffers briefly to avoid any borrowed liveauthority or
                // self-referential plan. Every turn reuses the same cell encoder.
                let mut outputs = self.outputs.take().unwrap();
                let plan = if slot == 1 {
                    enc::Plan::owned_checkpoint(self.checkpoint(cp), self.limits, self.retries)
                        .map_err(|_| CpuFailure::InvalidInput)?
                } else {
                    self.state_plan(&state, reference)?
                };
                let mut continuation = self.continuation.clone();
                let before = continuation.position();
                let before_cells = continuation.cells();
                let done = plan
                    .step_owned_bounded(
                        &mut outputs[slot].as_mut_slice()[112..],
                        &mut continuation,
                        bytes,
                        cells,
                    )
                    .map_err(|_| CpuFailure::InvalidInput)?;
                self.total_bytes += continuation.position() - before;
                self.total_cells += continuation.cells() - before_cells;
                self.continuation = continuation;
                self.outputs = Some(outputs);
                if done {
                    self.reset();
                }
            }
            1 => {
                let buffer = &self.outputs.as_ref().unwrap()[slot];
                let end = (self.index + bytes).min(buffer.capacity() - 112);
                self.crc = crc32c::crc32c_append(
                    self.crc,
                    &buffer.as_slice()[112 + self.index..112 + end],
                );
                self.total_bytes += end - self.index;
                self.index = end;
                if end == buffer.capacity() - 112 {
                    self.index = 0;
                    self.stage += 1;
                }
            }
            2 => {
                let buffer = &mut self.outputs.as_mut().unwrap()[slot];
                let mut header = [0; 112];
                SnapshotHeader {
                    kind: if slot == 1 {
                        SnapshotKind::Checkpoint
                    } else {
                        SnapshotKind::State
                    },
                    identity: cp.identity,
                    revision: if slot == 1 {
                        cp.revision
                    } else {
                        state.state_revision + if slot == 0 { 1 } else { 2 }
                    },
                    payload_length: (buffer.capacity() - 112) as u64,
                    payload_crc: self.crc,
                }
                .encode(&mut header, self.limits.bytes as u64)
                .map_err(|_| CpuFailure::InvalidInput)?;
                buffer.as_mut_slice()[..112].copy_from_slice(&header);
                self.total_bytes += 112;
                self.total_cells += 1;
                self.reset();
            }
            3 => {
                let buffer = &self.outputs.as_ref().unwrap()[slot];
                let end = (self.index + bytes).min(buffer.capacity());
                self.sha.update(&buffer.as_slice()[self.index..end]);
                self.total_bytes += end - self.index;
                self.index = end;
                if end == buffer.capacity() {
                    self.hashes[slot] = self.sha.clone().finalize().into();
                    self.reset();
                }
            }
            4 => return Err(CpuFailure::InvalidInput), // borrowed validator uses separate worker seam
            _ => unreachable!(),
        }
        Ok(self.stage == 17)
    }
}
#[cfg(test)]
mod tests;
