//! Private fresh-origin semantic facts; no source or recovery authority.
use super::{
    reducer::{EpochPoint, ProducerState, ReducerError, reduce_epoch_start},
    replay_group::{GroupProjection, GroupReplay, ReplayAnchor},
};
use crate::{
    codec::{
        envelope::{CommitSeal, PartitionCommand},
        native::NativeSummary,
        state::Limits,
    },
    resources::{Capacity, Lease, Pool},
    runtime::ShardContext,
};
use std::mem::size_of;
type Result<T> = std::result::Result<T, ReducerError>;
const MOVES: usize = 16;
struct Backing<T> {
    cells: Vec<Option<T>>,
    _credit: Lease,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Ready,
    Collecting,
    Applying,
    Failed,
}
// Fixed precharged operand; boxing a variant would allocate during apply.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy)]
enum Shift {
    Insert {
        at: usize,
        next: usize,
        value: ProducerState,
    },
    Remove {
        next: usize,
    },
}
struct ApplyState {
    projection: GroupProjection,
    producer: usize,
    epoch: usize,
    producer_done: bool,
    shift: Option<Shift>,
}
struct Operands {
    group: Option<GroupReplay>,
    apply: Option<ApplyState>,
}
/// One privately owned value projection. It never restores a live producer table.
pub(crate) struct ReplayWorkspace {
    producers: Backing<ProducerState>,
    epochs: Backing<EpochPoint>,
    producer_len: usize,
    epoch_len: usize,
    anchor: ReplayAnchor,
    phase: Phase,
    operands: Box<Operands>,
    _operand_credit: Lease,
}
pub(crate) struct Initializer {
    workspace: Option<ReplayWorkspace>,
}
impl ReplayWorkspace {
    pub(crate) fn prepare(
        ctx: &ShardContext,
        limits: Limits,
        initial_epoch: i32,
        initial_broker_time: i64,
    ) -> Result<Initializer> {
        ctx.validate(&ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        let p = usize::try_from(limits.producers).map_err(|_| ReducerError::Overflow)?;
        let e = usize::try_from(limits.epochs).map_err(|_| ReducerError::Overflow)?;
        let accepted = &ctx.config().raw().limits;
        if p == 0
            || e == 0
            || initial_epoch < 0
            || initial_broker_time < 0
            || p as u64 > accepted.producers_per_partition
            || e as u64 > accepted.epochs_per_partition
        {
            return Err(ReducerError::Invalid);
        }
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let bytes = |count: usize, width: usize| -> Result<u64> {
            count
                .checked_mul(width)
                .and_then(|n| u64::try_from(n).ok())
                .ok_or(ReducerError::Overflow)
        };
        let pc = pool
            .try_reserve(Capacity::new(
                bytes(p, size_of::<Option<ProducerState>>())?,
                1,
            ))
            .map_err(|_| ReducerError::Pressure)?;
        let ec = pool
            .try_reserve(Capacity::new(bytes(e, size_of::<Option<EpochPoint>>())?, 1))
            .map_err(|_| ReducerError::Pressure)?;
        let operands = pool
            .try_reserve(Capacity::new(Self::operand_bytes() as u64, 1))
            .map_err(|_| ReducerError::Pressure)?;
        Ok(Initializer {
            workspace: Some(Self {
                producers: Backing {
                    cells: Vec::with_capacity(p),
                    _credit: pc,
                },
                epochs: Backing {
                    cells: Vec::with_capacity(e),
                    _credit: ec,
                },
                producer_len: 0,
                epoch_len: 0,
                anchor: ReplayAnchor {
                    l: 0,
                    c: 0,
                    leader_epoch: initial_epoch,
                    broker_time: initial_broker_time,
                    last_epoch: None,
                },
                phase: Phase::Ready,
                operands: Box::new(Operands {
                    group: None,
                    apply: None,
                }),
                _operand_credit: operands,
            }),
        })
    }
    /// Load only a fully validated, owner-bound required checkpoint. The caller
    /// must independently match its source to an inspected complete boundary.
    pub(crate) async fn load_checkpoint(
        &mut self,
        owner: &super::PartitionOwner,
        snapshot: &super::snapshot_inspection::QualifiedSnapshot,
    ) -> Result<crate::codec::state::SourcePosition> {
        use crate::codec::state::{ArrayItem, RecordKind, RecordRef, ValueRef};
        self.ready()?;
        if self.producer_len != 0 || self.epoch_len != 0 || self.anchor.c != 0 {
            return Err(ReducerError::Invalid);
        }
        snapshot.validate(owner).map_err(|_| ReducerError::Owner)?;
        if snapshot.header().kind != crate::codec::envelope::SnapshotKind::Checkpoint {
            return Err(ReducerError::Invalid);
        }
        let _credit = owner
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                super::replay_checkpoint::CheckpointComparison::operand_bytes() as u64,
                1,
            ))
            .map_err(|_| ReducerError::Pressure)?;
        self.phase = Phase::Failed; // Cancellation never publishes partial state.
        let record = RecordRef::payload(RecordKind::Checkpoint, &snapshot.bytes()[112..]);
        let limits = Limits {
            bytes: snapshot.bytes().len() - 112,
            ..Limits::default()
        };
        let mut values = [None; 7];
        for field in record.fields() {
            let field = field.map_err(|_| ReducerError::Invalid)?;
            if let Some(spec) = field.spec {
                let index = usize::from(field.id)
                    .checked_sub(1)
                    .ok_or(ReducerError::Invalid)?;
                if index >= values.len() || values[index].is_some() {
                    return Err(ReducerError::Invalid);
                }
                values[index] = Some(
                    crate::codec::state::decode_value(spec.kind, field.bytes, limits)
                        .map_err(|_| ReducerError::Invalid)?,
                );
            }
            super::source_replay::turn().await;
        }
        let ValueRef::I64(l) = values[0].ok_or(ReducerError::Invalid)? else {
            return Err(ReducerError::Invalid);
        };
        let ValueRef::I64(c) = values[1].ok_or(ReducerError::Invalid)? else {
            return Err(ReducerError::Invalid);
        };
        let ValueRef::SourcePosition(source) = values[2].ok_or(ReducerError::Invalid)? else {
            return Err(ReducerError::Invalid);
        };
        let ValueRef::Array(epochs) = values[3].ok_or(ReducerError::Invalid)? else {
            return Err(ReducerError::Invalid);
        };
        let ValueRef::Array(producers) = values[4].ok_or(ReducerError::Invalid)? else {
            return Err(ReducerError::Invalid);
        };
        let ValueRef::CoordinatorSnapshot(coordinator_bytes) =
            values[5].ok_or(ReducerError::Invalid)?
        else {
            return Err(ReducerError::Invalid);
        };
        if !coordinator_bytes.is_empty()
            && owner
                .coordinator_role()
                .map_err(|_| ReducerError::Owner)?
                .is_none()
        {
            return Err(ReducerError::Invalid);
        }
        let ValueRef::I64(broker_time) = values[6].ok_or(ReducerError::Invalid)? else {
            return Err(ReducerError::Invalid);
        };
        if epochs.count as usize > self.epochs.cells.len()
            || producers.count as usize > self.producers.cells.len()
        {
            return Err(ReducerError::Pressure);
        }
        let mut last_epoch = None;
        for item in epochs.iter() {
            let ArrayItem::Epoch(row) = item.map_err(|_| ReducerError::Invalid)? else {
                return Err(ReducerError::Invalid);
            };
            let point = EpochPoint {
                epoch: row.epoch,
                start: row.start,
            };
            self.epochs.cells[self.epoch_len] = Some(point);
            self.epoch_len += 1;
            last_epoch = Some(point);
            super::source_replay::turn().await;
        }
        for item in producers.iter() {
            let ArrayItem::Producer(row) = item.map_err(|_| ReducerError::Invalid)? else {
                return Err(ReducerError::Invalid);
            };
            self.producers.cells[self.producer_len] = Some(ProducerState::from_checkpoint(row)?);
            self.producer_len += 1;
            super::source_replay::turn().await;
        }
        snapshot.validate(owner).map_err(|_| ReducerError::Owner)?;
        self.anchor = ReplayAnchor {
            l,
            c,
            broker_time,
            last_epoch,
            leader_epoch: last_epoch.map_or(self.anchor.leader_epoch, |p| p.epoch),
        };
        self.phase = Phase::Ready;
        Ok(source)
    }
    pub(crate) fn operand_bytes() -> usize {
        // Fixed simultaneous operands, including finish result during transfer.
        size_of::<Self>()
            + size_of::<Initializer>()
            + size_of::<Operands>()
            + size_of::<GroupReplay>()
            + size_of::<GroupProjection>()
            + size_of::<ApplyState>()
    }
    pub(crate) fn anchor(&self) -> Result<ReplayAnchor> {
        self.ready()?;
        Ok(self.anchor)
    }
    pub(crate) fn producer_len(&self) -> Result<usize> {
        self.ready()?;
        Ok(self.producer_len)
    }
    pub(crate) fn epoch_len(&self) -> Result<usize> {
        self.ready()?;
        Ok(self.epoch_len)
    }
    /// Ready-only ordered fact access, without lookup or a new ownership claim.
    pub(crate) fn producer_at(&self, index: usize) -> Result<Option<ProducerState>> {
        self.ready()?;
        Ok(if index < self.producer_len {
            self.producers.cells[index]
        } else {
            None
        })
    }
    pub(crate) fn epoch(&self, index: usize) -> Result<Option<EpochPoint>> {
        self.ready()?;
        Ok(if index < self.epoch_len {
            self.epochs.cells[index]
        } else {
            None
        })
    }
    fn ready(&self) -> Result<()> {
        if self.phase == Phase::Ready {
            Ok(())
        } else {
            Err(ReducerError::Offline)
        }
    }
    fn locate(&self, pid: i64) -> Result<std::result::Result<usize, usize>> {
        if pid < 0 {
            return Err(ReducerError::Invalid);
        }
        let (mut lo, mut hi) = (0, self.producer_len);
        // u32 accepted ceilings bound this loop to at most33 comparisons.
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let found = self.producers.cells[mid]
                .ok_or(ReducerError::Invalid)?
                .producer_id;
            match found.cmp(&pid) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Ok(mid)),
            }
        }
        Ok(Err(lo))
    }
    pub(crate) fn producer(&self, pid: i64) -> Result<Option<ProducerState>> {
        self.ready()?;
        Ok(match self.locate(pid)? {
            Ok(at) => self.producers.cells[at],
            Err(_) => None,
        })
    }
    pub(crate) fn begin_group(&mut self, frames: usize) -> Result<()> {
        self.ready()?;
        let group = GroupReplay::new(self.anchor, frames)?;
        self.operands.group = Some(group);
        self.phase = Phase::Collecting;
        Ok(())
    }
    pub(crate) fn native(&mut self, summary: &NativeSummary) -> Result<()> {
        if self.phase != Phase::Collecting {
            return Err(ReducerError::Offline);
        }
        let result = self.operands.group.as_mut().unwrap().native(summary);
        if result.is_err() {
            self.phase = Phase::Failed;
        }
        result
    }
    pub(crate) fn command(&mut self, command: PartitionCommand) -> Result<()> {
        if self.phase != Phase::Collecting {
            return Err(ReducerError::Offline);
        }
        let result = (|| {
            let pid = match command {
                PartitionCommand::EpochStart { .. } => None,
                PartitionCommand::ProducerActivity { producer_id, .. }
                | PartitionCommand::ProducerExpire { producer_id, .. } => Some(producer_id),
            };
            let base = match pid {
                Some(pid) => match self.locate(pid)? {
                    Ok(at) => self.producers.cells[at],
                    Err(_) => None,
                },
                None => None,
            };
            self.operands.group.as_mut().unwrap().command(command, base)
        })();
        if result.is_err() {
            self.phase = Phase::Failed;
        }
        result
    }
    pub(crate) fn finish_group(&mut self, seal: CommitSeal) -> Result<()> {
        if self.phase != Phase::Collecting {
            return Err(ReducerError::Offline);
        }
        match self.operands.group.take().unwrap().finish(seal) {
            Ok(projection) => {
                self.operands.apply = Some(ApplyState {
                    projection,
                    producer: 0,
                    epoch: 0,
                    producer_done: false,
                    shift: None,
                });
                self.phase = Phase::Applying;
                Ok(())
            }
            Err(e) => {
                self.phase = Phase::Failed;
                Err(e)
            }
        }
    }
    /// Private recovery-only discard of unapplied speculative operands.
    pub(super) fn discard_unsealed(&mut self) -> Result<()> {
        if self.phase != Phase::Collecting || self.operands.apply.is_some() {
            return Err(ReducerError::Offline);
        }
        self.operands.group = None;
        self.phase = Phase::Ready;
        Ok(())
    }
    pub(crate) fn abandon_group(&mut self) {
        if self.phase != Phase::Ready {
            self.phase = Phase::Failed;
        }
    }
    pub(crate) fn step_apply(&mut self, max_cells: usize) -> Result<bool> {
        if self.phase != Phase::Applying {
            return Err(ReducerError::Offline);
        }
        let mut apply = self.operands.apply.take().unwrap();
        let result = if max_cells < 128 {
            Err(ReducerError::Invalid)
        } else {
            self.apply_step(&mut apply, (max_cells / 2).min(MOVES))
        };
        match result {
            Ok(true) => {
                self.anchor = apply.projection.anchor();
                self.phase = Phase::Ready;
                Ok(true)
            }
            Ok(false) => {
                self.operands.apply = Some(apply);
                Ok(false)
            }
            Err(e) => {
                self.operands.apply = Some(apply);
                self.phase = Phase::Failed;
                Err(e)
            }
        }
    }
    fn apply_step(&mut self, apply: &mut ApplyState, moves: usize) -> Result<bool> {
        if let Some(shift) = &mut apply.shift {
            match shift {
                Shift::Insert { at, next, value } => {
                    for _ in 0..moves {
                        if *next == *at {
                            self.producers.cells[*at] = Some(*value);
                            self.producer_len += 1;
                            apply.shift = None;
                            apply.producer += 1;
                            return Ok(false);
                        }
                        self.producers.cells[*next] = self.producers.cells[*next - 1];
                        *next -= 1;
                    }
                }
                Shift::Remove { next } => {
                    for _ in 0..moves {
                        if *next + 1 == self.producer_len {
                            self.producer_len -= 1;
                            self.producers.cells[self.producer_len] = None;
                            apply.shift = None;
                            apply.producer += 1;
                            return Ok(false);
                        }
                        self.producers.cells[*next] = self.producers.cells[*next + 1];
                        *next += 1;
                    }
                }
            }
            return Ok(false);
        }
        if !apply.producer_done {
            if let Some(effect) = apply.projection.producer_effect(apply.producer) {
                match (self.locate(effect.producer_id)?, effect.after) {
                    (Ok(at), Some(value)) => {
                        self.producers.cells[at] = Some(value);
                        apply.producer += 1;
                    }
                    (Ok(at), None) => apply.shift = Some(Shift::Remove { next: at }),
                    (Err(at), Some(value)) => {
                        if self.producer_len == self.producers.cells.len() {
                            return Err(ReducerError::Pressure);
                        }
                        apply.shift = Some(Shift::Insert {
                            at,
                            next: self.producer_len,
                            value,
                        });
                    }
                    (Err(_), None) => return Err(ReducerError::Stale),
                }
            } else {
                apply.producer_done = true;
            }
            return Ok(false);
        }
        if let Some(effect) = apply.projection.epoch_effect(apply.epoch) {
            let previous = if self.epoch_len == 0 {
                None
            } else {
                self.epochs.cells[self.epoch_len - 1]
            };
            let expected =
                reduce_epoch_start(previous, effect.point, self.anchor.l, effect.point.start)?;
            if expected != effect {
                return Err(ReducerError::Invalid);
            }
            if effect.replace_last {
                self.epochs.cells[self.epoch_len - 1] = Some(effect.point);
            } else {
                if self.epoch_len == self.epochs.cells.len() {
                    return Err(ReducerError::Pressure);
                }
                self.epochs.cells[self.epoch_len] = Some(effect.point);
                self.epoch_len += 1;
            }
            apply.epoch += 1;
            Ok(false)
        } else {
            Ok(true)
        }
    }
}
impl Initializer {
    pub(crate) fn step(&mut self, max_cells: usize) -> Result<bool> {
        if max_cells == 0 {
            return Err(ReducerError::Invalid);
        }
        let workspace = self.workspace.as_mut().ok_or(ReducerError::Invalid)?;
        for _ in 0..max_cells.min(MOVES) {
            if workspace.producers.cells.len() < workspace.producers.cells.capacity() {
                workspace.producers.cells.push(None);
            } else if workspace.epochs.cells.len() < workspace.epochs.cells.capacity() {
                workspace.epochs.cells.push(None);
            } else {
                return Ok(true);
            }
        }
        Ok(
            workspace.producers.cells.len() == workspace.producers.cells.capacity()
                && workspace.epochs.cells.len() == workspace.epochs.cells.capacity(),
        )
    }
    // Return exact original paid initializer; no allocation on refusal.
    #[allow(clippy::result_large_err)]
    pub(crate) fn finish(mut self) -> std::result::Result<ReplayWorkspace, Self> {
        let workspace = self.workspace.as_ref().unwrap();
        if workspace.producers.cells.len() != workspace.producers.cells.capacity()
            || workspace.epochs.cells.len() != workspace.epochs.cells.capacity()
        {
            return Err(self);
        }
        Ok(self.workspace.take().unwrap())
    }
}
#[cfg(test)]
mod tests;
