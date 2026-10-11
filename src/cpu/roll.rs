//! Typed roll images; CPU equality proofs never authorize durable creation.
use super::checkpoint::{CaptureRows, InventoryCaptureSummary, StateMetadata, vector};
use super::image::{ImageKernel, SnapshotImage};
use super::*;
use crate::{
    codec::{
        envelope::{SegmentHeader, SnapshotKind},
        state::{InventoryEntry, PendingRoll, SourcePosition},
        storage_encode as enc,
    },
    storage::AdmissionScope,
};
use sha2::{Digest, Sha256};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RollMetadata {
    pub state: StateMetadata,
    pub previous_state_sha256: [u8; 32],
    pub old_header: SegmentHeader,
    pub terminal: SourcePosition,
    pub terminal_c: i64,
    pub terminal_epoch: i32,
    pub checkpoint_source: SourcePosition,
    pub pending: PendingRoll,
}
struct Plan {
    scope: Option<AdmissionScope>,
    original: CaptureRows<InventoryEntry>,
    derived: CaptureRows<InventoryEntry>,
    metadata: Option<RollMetadata>,
    limits: StateLimits,
    outputs: Option<[OwnedBuffer; 3]>,
    workspace: Option<OwnedBuffer>,
    original_len: usize,
    hashes: [[u8; 32]; 3],
    original_hash: [u8; 32],
    resume_intent: Option<[u8; 32]>,
    image: ImageKernel,
    stage: usize,
    index: usize,
    sha: Sha256,
    source_found: bool,
    last_c: i64,
    last_sequence: u64,
    last_generation: u64,
    final_inventory: Option<InventoryCaptureSummary>,
    #[cfg(test)]
    validation_peaks: (usize, usize),
}
pub struct RollStaging {
    plan: Box<Plan>,
    credit: Lease,
}
pub struct RollInput {
    plan: Box<Plan>,
    credit: Lease,
}
pub struct EncodedRoll {
    input: RollInput,
}
impl EncodedRoll {
    pub(crate) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.input
            .plan
            .scope
            .as_ref()
            .unwrap()
            .validate_accepted(ctx)
    }
    pub fn matches_scope(&self, scope: &AdmissionScope) -> bool {
        self.input.plan.scope.as_ref().unwrap().same(scope)
    }
    pub fn metadata(&self) -> RollMetadata {
        self.input.plan.metadata.unwrap()
    }
    pub fn matches_inventory(&self, summary: InventoryCaptureSummary) -> bool {
        self.metadata().state.inventory == summary
    }
    pub fn final_inventory(&self) -> InventoryCaptureSummary {
        self.input.plan.final_inventory.unwrap()
    }
    pub fn hashes(&self) -> [[u8; 32]; 3] {
        self.input.plan.hashes
    }
    pub fn into_parts(
        mut self,
    ) -> (
        [OwnedBuffer; 3],
        [[u8; 32]; 3],
        RollMetadata,
        InventoryCaptureSummary,
    ) {
        let metadata = self.metadata();
        let inventory = self.final_inventory();
        (
            self.input.plan.outputs.take().unwrap(),
            self.input.plan.hashes,
            metadata,
            inventory,
        )
    }
}
impl RollStaging {
    pub fn prepare(ctx: &ShardContext, count: usize) -> Result<Self, CpuFailure> {
        ctx.validate(&ctx.token()).map_err(|_| CpuFailure::Closed)?;
        let raw = ctx.config().raw();
        if count == 0
            || count >= 512
            || count as u64 >= raw.disk.physical_objects
            || raw.limits.cooperative_bytes < 65536
            || raw.limits.cooperative_records < 8
        {
            return Err(CpuFailure::InvalidInput);
        }
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<Plan>() + size_of::<Self>()) as u64,
                1,
            ))
            .map_err(|_| CpuFailure::Pressure)?;
        let original = vector(ctx, count)?;
        let derived = vector(ctx, count + 1)?;
        Ok(Self {
            plan: Box::new(Plan {
                scope: None,
                original,
                derived,
                metadata: None,
                limits: StateLimits {
                    bytes: raw.limits.snapshot_staging_bytes as usize,
                    producers: raw.limits.producers_per_partition as u32,
                    epochs: raw.limits.epochs_per_partition as u32,
                    inventory: raw.disk.physical_objects.min(512) as u32,
                    ..StateLimits::default()
                },
                outputs: None,
                workspace: None,
                original_len: 0,
                hashes: [[0; 32]; 3],
                original_hash: [0; 32],
                resume_intent: None,
                image: ImageKernel::default(),
                stage: 0,
                index: 0,
                sha: Sha256::new(),
                source_found: false,
                last_c: 0,
                last_sequence: 0,
                last_generation: 0,
                final_inventory: None,
                #[cfg(test)]
                validation_peaks: (0, 0),
            }),
            credit,
        })
    }
    /// Storage must independently qualify and resynchronize the named intent.
    /// The CPU accepts only an exact reconstruction of that intent; it grants
    /// no physical resume authority and never allocates another generation.
    #[allow(clippy::result_large_err)]
    pub(crate) fn into_resume_input(
        mut self,
        ctx: &ShardContext,
        metadata: RollMetadata,
        scope: AdmissionScope,
        intent_sha256: [u8; 32],
    ) -> Result<RollInput, (Self, AdmissionScope, CpuFailure)> {
        if intent_sha256 == [0; 32] {
            return Err((self, scope, CpuFailure::InvalidInput));
        }
        self.plan.resume_intent = Some(intent_sha256);
        self.into_input(ctx, metadata, scope)
    }
    pub fn inventory_mut(&mut self) -> &mut CaptureRows<InventoryEntry> {
        &mut self.plan.original
    }
    #[allow(clippy::result_large_err)]
    pub fn into_input(
        self,
        ctx: &ShardContext,
        metadata: RollMetadata,
        scope: AdmissionScope,
    ) -> Result<RollInput, (Self, AdmissionScope, CpuFailure)> {
        if let Err(e) = scope.validate(ctx) {
            return Err((self, scope, e));
        }
        let mut input = RollInput {
            plan: self.plan,
            credit: self.credit,
        };
        input.plan.scope = Some(scope);
        if let Err(e) = input.configure(ctx, metadata) {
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
impl RollInput {
    fn configure(&mut self, ctx: &ShardContext, m: RollMetadata) -> Result<(), CpuFailure> {
        let p = &mut self.plan;
        let scope = p.scope.as_ref().unwrap();
        scope.validate(ctx)?;
        if ctx.config().raw().limits.cooperative_bytes < 65536
            || ctx.config().raw().limits.cooperative_records < 8
        {
            return Err(CpuFailure::InvalidInput);
        }
        let s = m.state;
        let pending = m.pending;
        if s.inventory.count as usize != p.original.len()
            || p.original.len() != p.original.capacity()
            || s.state_revision == 0
            || s.state_revision.checked_add(2).is_none()
            || s.inventory.structural_version.checked_add(1).is_none()
            || s.generation_high_water.checked_add(1) != Some(pending.new_generation)
            || (p.resume_intent.is_none()
                && (m.previous_state_sha256 == [0; 32]
                    || s.inventory.expected_encoded_sha256 == [0; 32]))
            || m.old_header.identity != scope.identity()
            || m.old_header.validate().is_err()
            || m.old_header.generation != s.active_generation
            || pending.old_generation != s.active_generation
            || pending.new_generation <= pending.old_generation
            || pending.operation == [0; 16]
            || pending.operation == s.lifecycle_operation
            || pending.successor_base != m.terminal_c
            || pending.predecessor_c != m.terminal_c
            || m.terminal.generation != s.active_generation
            || m.terminal.group_sequence == 0
            || m.terminal.byte_position <= 160
            || (if p.resume_intent.is_some() {
                m.terminal_epoch > scope.epoch()
            } else {
                m.terminal_epoch != scope.epoch()
            })
            || m.old_header.leader_epoch > m.terminal_epoch
            || m.terminal_c < s.l
            || m.terminal_c < m.old_header.base_offset
            || m.checkpoint_source.group_sequence != s.previous_checkpoint.group_sequence
            || m.checkpoint_source.byte_position != s.previous_checkpoint.byte_position
            || s.previous_checkpoint.c > m.terminal_c
            || s.previous_checkpoint.c < s.l
            || s.previous_checkpoint.group_sequence > m.terminal.group_sequence
            || s.previous_checkpoint.generation > s.generation_high_water
        {
            return Err(CpuFailure::InvalidInput);
        }
        let original = p.state_plan(
            m,
            &p.original,
            s.generation_high_water,
            s.active_generation,
            None,
        )?;
        let original_len = original
            .encoded_len()
            .checked_add(112)
            .ok_or(CpuFailure::InvalidInput)?;
        let final_len = original_len
            .checked_add(48)
            .ok_or(CpuFailure::InvalidInput)?;
        let intent_len = final_len.checked_add(48).ok_or(CpuFailure::InvalidInput)?;
        if intent_len > p.limits.bytes {
            return Err(CpuFailure::InvalidInput);
        }
        let budget = ctx.memory().pool(Pool::Checkpoint);
        let buffers = [
            OwnedBuffer::try_zeroed(budget, intent_len).map_err(|_| CpuFailure::Pressure)?,
            OwnedBuffer::try_zeroed(budget, 160).map_err(|_| CpuFailure::Pressure)?,
            OwnedBuffer::try_zeroed(budget, final_len).map_err(|_| CpuFailure::Pressure)?,
        ];
        let scratch =
            ValidationScratch::bytes_for(intent_len - 112).map_err(|_| CpuFailure::InvalidInput)?;
        let workspace =
            OwnedBuffer::try_zeroed(budget, scratch).map_err(|_| CpuFailure::Pressure)?;
        p.outputs = Some(buffers);
        p.workspace = Some(workspace);
        p.original_len = original_len;
        p.metadata = Some(m);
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
            + self.plan.original._credit.charge().bytes
            + self.plan.derived._credit.charge().bytes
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
    pub(crate) fn finish(self) -> EncodedRoll {
        EncodedRoll { input: self }
    }
    pub(crate) fn needs_validation(&self) -> bool {
        matches!(self.plan.stage, 4 | 12 | 19)
    }
    pub(crate) fn run_validation(
        &mut self,
        bytes: usize,
        cells: usize,
    ) -> (usize, usize, usize, Result<(), CpuFailure>) {
        let p = &mut self.plan;
        let slot = usize::from(p.stage == 19) * 2;
        let buffer = &p.outputs.as_ref().unwrap()[slot];
        let length = if p.stage == 4 {
            p.original_len
        } else {
            buffer.capacity()
        };
        let report = super::image::validate_image(
            &buffer.as_slice()[..length],
            RecordKind::PartitionState,
            p.limits,
            p.workspace.as_mut().unwrap().as_mut_slice(),
            bytes,
            cells,
        );
        #[cfg(test)]
        {
            p.validation_peaks.0 = p.validation_peaks.0.max(report.peaks.0);
            p.validation_peaks.1 = p.validation_peaks.1.max(report.peaks.1);
        }
        if report.result.is_ok()
            && p.stage == 12
            && p.resume_intent.is_some_and(|hash| hash != p.hashes[0])
        {
            return (
                report.bytes,
                report.cells,
                report.yields,
                Err(CpuFailure::InvalidInput),
            );
        }
        if report.result.is_ok() {
            p.advance();
        }
        (report.bytes, report.cells, report.yields, report.result)
    }
    pub(crate) fn step(
        &mut self,
        bytes: usize,
        cells: usize,
    ) -> (usize, usize, Option<Result<(), CpuFailure>>) {
        match self.plan.step(bytes.min(65536), cells.min(128)) {
            Ok((b, c, done)) => (b, c, done.then_some(Ok(()))),
            Err(e) => (0, 0, Some(Err(e))),
        }
    }
}
impl Plan {
    fn advance(&mut self) {
        self.stage += 1;
        self.index = 0;
        self.sha = Sha256::new();
    }
    fn state_plan<'a>(
        &self,
        m: RollMetadata,
        rows: &'a [InventoryEntry],
        high: u64,
        active: u64,
        pending: Option<PendingRoll>,
    ) -> Result<enc::Plan<'a>, CpuFailure> {
        let s = m.state;
        let mut planner = enc::Planner::new(
            enc::Payload::PartitionState(enc::PartitionState {
                generation_high_water: high,
                l: s.l,
                active_generation: active,
                inventory: rows,
                checkpoint: s.previous_checkpoint,
                lifecycle_operation: s.lifecycle_operation,
                format_config_revision: s.format_config_revision,
                pending_roll: pending,
            }),
            self.limits,
        )
        .map_err(|_| CpuFailure::InvalidInput)?;
        planner.step(1).map_err(|_| CpuFailure::InvalidInput)?;
        planner.finish().map_err(|_| CpuFailure::InvalidInput)
    }
    fn step(&mut self, bytes: usize, cells: usize) -> Result<(usize, usize, bool), CpuFailure> {
        if bytes < 512 || cells < 4 {
            return Err(CpuFailure::InvalidInput);
        }
        let m = self.metadata.unwrap();
        if self.stage <= 3 || (8..=11).contains(&self.stage) || (15..=18).contains(&self.stage) {
            let (slot, phase) = if self.stage <= 3 {
                (0, self.stage)
            } else if self.stage <= 11 {
                (0, self.stage - 8)
            } else {
                (2, self.stage - 15)
            };
            let original = self.stage <= 3;
            let mut outputs = self.outputs.take().unwrap();
            let mut image = std::mem::take(&mut self.image);
            let result = (|| {
                let payload = if phase == 0 {
                    Some(if original {
                        self.state_plan(
                            m,
                            &self.original,
                            m.state.generation_high_water,
                            m.state.active_generation,
                            None,
                        )?
                    } else {
                        self.state_plan(
                            m,
                            &self.derived,
                            m.pending.new_generation,
                            if slot == 0 {
                                0
                            } else {
                                m.pending.new_generation
                            },
                            if slot == 0 { Some(m.pending) } else { None },
                        )?
                    })
                } else {
                    None
                };
                let length = if original {
                    self.original_len
                } else {
                    outputs[slot].capacity()
                };
                image.step(
                    phase,
                    payload.as_ref(),
                    SnapshotImage {
                        identity: m.old_header.identity,
                        kind: SnapshotKind::State,
                        revision: m.state.state_revision
                            + if original {
                                0
                            } else if slot == 0 {
                                1
                            } else {
                                2
                            },
                    },
                    &mut outputs[slot].as_mut_slice()[..length],
                    self.limits,
                    bytes,
                    cells,
                )
            })();
            self.image = image;
            self.outputs = Some(outputs);
            let report = result?;
            if let Some(hash) = report.hash {
                if original {
                    self.original_hash = hash;
                } else {
                    self.hashes[slot] = hash;
                }
            }
            if report.done {
                self.advance();
            }
            return Ok((report.bytes, report.cells, false));
        }
        if self.stage == 5 || self.stage == 20 {
            const START: usize = 112 + 3 * 16 + 8;
            let old = self.stage == 5;
            let rows = if old { &self.original } else { &self.derived };
            let slot = if old { 0 } else { 2 };
            let initial = self.index == 0;
            let n = ((cells - usize::from(initial)) / 3)
                .min((bytes - usize::from(initial) * 4) / (size_of::<InventoryEntry>() + 48));
            let end = (self.index + n).min(rows.len());
            let buffer = self.outputs.as_ref().unwrap()[slot].as_slice();
            if initial {
                self.sha.update(&buffer[START..START + 4]);
            }
            for index in self.index..end {
                let row = rows[index];
                if old {
                    if (index == 0 && row.base > m.state.l)
                        || (index > 0
                            && (row.base != self.last_c || row.generation <= self.last_generation))
                        || row.base > m.terminal_c
                        || (index + 1 < rows.len()
                            && (row.status != 3
                                || row.terminal_c > m.terminal_c
                                || row.terminal_group_sequence <= self.last_sequence))
                        || (index + 1 == rows.len()
                            && (row.status != 2
                                || row.generation != m.old_header.generation
                                || row.base != m.old_header.base_offset
                                || row.terminal_c != -1
                                || row.terminal_seal_end != 0
                                || row.terminal_group_sequence != 0
                                || (index > 0
                                    && (m.old_header.predecessor_generation
                                        != self.last_generation
                                        || m.terminal.group_sequence <= self.last_sequence))))
                    {
                        return Err(CpuFailure::InvalidInput);
                    }
                    if row.generation == m.checkpoint_source.generation {
                        let cp = m.state.previous_checkpoint;
                        if cp.c < row.base
                            || (row.status == 3
                                && (cp.c > row.terminal_c
                                    || cp.group_sequence > row.terminal_group_sequence
                                    || cp.byte_position > row.terminal_seal_end))
                            || (row.status == 2
                                && (cp.group_sequence > m.terminal.group_sequence
                                    || cp.byte_position > m.terminal.byte_position))
                            || (row.status == 3
                                && cp.group_sequence == row.terminal_group_sequence
                                && (cp.c != row.terminal_c
                                    || cp.byte_position != row.terminal_seal_end))
                            || (row.status == 2
                                && cp.group_sequence == m.terminal.group_sequence
                                && (cp.c != m.terminal_c
                                    || cp.byte_position != m.terminal.byte_position))
                            || (index > 0
                                && (cp.group_sequence <= self.last_sequence
                                    || cp.byte_position <= 160))
                        {
                            return Err(CpuFailure::InvalidInput);
                        }
                        self.source_found = true;
                    }
                    self.last_c = row.terminal_c;
                    self.last_sequence = row.terminal_group_sequence;
                    self.last_generation = row.generation;
                }
                self.sha
                    .update(&buffer[START + 4 + index * 48..START + 4 + (index + 1) * 48]);
            }
            let used = end - self.index;
            self.index = end;
            if end == rows.len() {
                let hash: [u8; 32] = self.sha.clone().finalize().into();
                if old {
                    if (self.resume_intent.is_none()
                        && (hash != m.state.inventory.expected_encoded_sha256
                            || self.original_hash != m.previous_state_sha256))
                        || !self.source_found
                    {
                        return Err(CpuFailure::InvalidInput);
                    }
                } else {
                    self.final_inventory = Some(InventoryCaptureSummary {
                        structural_version: m.state.inventory.structural_version + 1,
                        count: rows.len() as u32,
                        expected_encoded_sha256: hash,
                    });
                }
                self.advance();
                return Ok((
                    used * (size_of::<InventoryEntry>() + 48) + usize::from(initial) * 4,
                    used * 3 + usize::from(initial),
                    !old,
                ));
            }
            return Ok((
                used * (size_of::<InventoryEntry>() + 48) + usize::from(initial) * 4,
                used * 3 + usize::from(initial),
                false,
            ));
        }
        if self.stage == 6 {
            let n = (cells / 3).min(bytes / (size_of::<InventoryEntry>() * 3));
            let end = (self.index + n).min(self.original.len());
            for index in self.index..end {
                let mut row = self.original[index];
                if index + 1 == self.original.len() {
                    row.status = 3;
                    row.terminal_c = m.terminal_c;
                    row.terminal_seal_end = m.terminal.byte_position;
                    row.terminal_group_sequence = m.terminal.group_sequence;
                }
                self.derived.push(row)?;
            }
            let used = end - self.index;
            self.index = end;
            if end == self.original.len() {
                self.advance();
            }
            return Ok((used * size_of::<InventoryEntry>() * 3, used * 3, false));
        }
        if self.stage == 7 {
            self.derived.push(InventoryEntry {
                generation: m.pending.new_generation,
                base: m.terminal_c,
                status: 1,
                terminal_c: -1,
                terminal_seal_end: 0,
                terminal_group_sequence: 0,
            })?;
            self.advance();
            return Ok((size_of::<InventoryEntry>() * 2, 2, false));
        }
        if self.stage == 13 {
            if bytes < 1024 || cells < 8 {
                return Err(CpuFailure::InvalidInput);
            }
            let header = SegmentHeader {
                identity: m.old_header.identity,
                leader_epoch: m.terminal_epoch,
                generation: m.pending.new_generation,
                base_offset: m.terminal_c,
                predecessor_generation: m.pending.old_generation,
                predecessor_c: m.terminal_c,
            };
            let mut bytes_out = [0; 160];
            header
                .encode(&mut bytes_out)
                .map_err(|_| CpuFailure::InvalidInput)?;
            if SegmentHeader::decode_for(&bytes_out, m.old_header.identity)
                .map_err(|_| CpuFailure::InvalidInput)?
                != header
            {
                return Err(CpuFailure::InvalidInput);
            }
            self.outputs.as_mut().unwrap()[1]
                .as_mut_slice()
                .copy_from_slice(&bytes_out);
            self.hashes[1] = Sha256::digest(bytes_out).into();
            self.advance();
            return Ok((1024, 8, false));
        }
        if self.stage == 14 {
            self.derived.rows.last_mut().unwrap().status = 2;
            self.advance();
            return Ok((size_of::<InventoryEntry>() * 2, 2, false));
        }
        Err(CpuFailure::InvalidInput)
    }
}
#[cfg(test)]
mod tests;
