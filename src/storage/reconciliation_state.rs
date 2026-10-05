//! Borrowed fields from the sole full snapshot validator, never resume authority.
use super::{PartitionOwner, snapshot_inspection::QualifiedSnapshot};
use crate::{
    codec::{
        CodecError,
        envelope::SnapshotKind,
        state::{
            ArrayItem, ArrayIter, ArrayKind, ArrayRef, CheckpointReference, InventoryEntry, Limits,
            PendingRoll, RecordKind, RecordRef, TypedField, TypedFieldIter, ValueRef, decode_value,
        },
    },
    io::FileHandle,
    resources::{Capacity, Lease, Pool},
};
use std::mem::size_of;

#[derive(Debug)]
pub(crate) enum ProjectionError {
    Invalid,
    Pressure,
    Codec(CodecError),
}
type Result<T> = std::result::Result<T, ProjectionError>;

pub(crate) struct StateFields<'a> {
    pub(crate) high_water: u64,
    pub(crate) l: i64,
    pub(crate) active_generation: u64,
    pub(crate) inventory: ArrayRef<'a>,
    pub(crate) checkpoint: CheckpointReference,
    pub(crate) lifecycle_operation: [u8; 16],
    pub(crate) format_revision: u64,
    pub(crate) pending: Option<PendingRoll>,
}
#[derive(Default)]
struct Partial<'a> {
    high_water: Option<u64>,
    l: Option<i64>,
    active: Option<u64>,
    inventory: Option<ArrayRef<'a>>,
    checkpoint: Option<CheckpointReference>,
    lifecycle: Option<[u8; 16]>,
    format: Option<u64>,
    pending: Option<Option<PendingRoll>>,
}
pub(crate) struct StateProjection<'a> {
    snapshot: &'a QualifiedSnapshot,
    owner: &'a PartitionOwner,
    fields: TypedFieldIter<'a>,
    limits: Limits,
    partial: Partial<'a>,
    next: u16,
    done: bool,
    failed: bool,
    credit: Lease,
}
pub(crate) struct StateView<'a> {
    snapshot: &'a QualifiedSnapshot,
    owner: &'a PartitionOwner,
    fields: StateFields<'a>,
    _credit: Lease,
}
impl<'a> StateProjection<'a> {
    pub(crate) fn operand_bytes() -> usize {
        size_of::<Self>()
            + size_of::<StateView<'a>>()
            + size_of::<Partial<'a>>()
            + size_of::<StateFields<'a>>()
            + size_of::<TypedField<'a>>()
            + size_of::<ValueRef<'a>>()
            + size_of::<ArrayIter<'a>>()
            + size_of::<ArrayItem<'a>>()
            + size_of::<InventoryEntry>()
    }
    pub(crate) fn prepare(
        snapshot: &'a QualifiedSnapshot,
        owner: &'a PartitionOwner,
    ) -> Result<Self> {
        snapshot
            .validate(owner)
            .map_err(|_| ProjectionError::Invalid)?;
        if snapshot.header().kind != SnapshotKind::State {
            return Err(ProjectionError::Invalid);
        }
        let credit = owner
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(Self::operand_bytes() as u64, 1))
            .map_err(|_| ProjectionError::Pressure)?;
        let limits = Limits {
            bytes: snapshot.bytes().len() - 112,
            ..Limits::default()
        };
        Ok(Self {
            snapshot,
            owner,
            fields: RecordRef::payload(RecordKind::PartitionState, &snapshot.bytes()[112..])
                .fields(),
            limits,
            partial: Partial::default(),
            next: 1,
            done: false,
            failed: false,
            credit,
        })
    }
    pub(crate) fn step(&mut self, max_cells: usize) -> Result<bool> {
        if self.failed {
            return Err(ProjectionError::Invalid);
        }
        let result = self.step_inner(max_cells);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn step_inner(&mut self, max_cells: usize) -> Result<bool> {
        self.snapshot
            .validate(self.owner)
            .map_err(|_| ProjectionError::Invalid)?;
        if max_cells < 16 {
            return Err(ProjectionError::Invalid);
        }
        if self.done {
            return Ok(true);
        }
        for _ in 0..max_cells.min(128) / 16 {
            let Some(field) = self.fields.next() else {
                if self.next != 9 {
                    return Err(ProjectionError::Invalid);
                }
                self.done = true;
                return Ok(true);
            };
            let field = field.map_err(ProjectionError::Codec)?;
            let Some(spec) = field.spec else {
                continue;
            };
            if field.id != self.next {
                return Err(ProjectionError::Invalid);
            }
            let value = decode_value(spec.kind, field.bytes, self.limits)
                .map_err(ProjectionError::Codec)?;
            match (field.id, value) {
                (1, ValueRef::U64(v)) => self.partial.high_water = Some(v),
                (2, ValueRef::I64(v)) => self.partial.l = Some(v),
                (3, ValueRef::U64(v)) => self.partial.active = Some(v),
                (4, ValueRef::Array(v)) if v.kind == ArrayKind::Inventory => {
                    self.partial.inventory = Some(v)
                }
                (5, ValueRef::CheckpointReference(v)) => self.partial.checkpoint = Some(v),
                (6, ValueRef::Uuid(v)) => self.partial.lifecycle = Some(v),
                (7, ValueRef::U64(v)) => self.partial.format = Some(v),
                (8, ValueRef::PendingRoll(v)) => self.partial.pending = Some(v),
                _ => return Err(ProjectionError::Invalid),
            }
            self.next += 1;
        }
        Ok(false)
    }
    pub(crate) fn finish(self) -> Result<StateView<'a>> {
        self.snapshot
            .validate(self.owner)
            .map_err(|_| ProjectionError::Invalid)?;
        if self.failed || !self.done {
            return Err(ProjectionError::Invalid);
        }
        let p = self.partial;
        Ok(StateView {
            snapshot: self.snapshot,
            owner: self.owner,
            fields: StateFields {
                high_water: p.high_water.ok_or(ProjectionError::Invalid)?,
                l: p.l.ok_or(ProjectionError::Invalid)?,
                active_generation: p.active.ok_or(ProjectionError::Invalid)?,
                inventory: p.inventory.ok_or(ProjectionError::Invalid)?,
                checkpoint: p.checkpoint.ok_or(ProjectionError::Invalid)?,
                lifecycle_operation: p.lifecycle.ok_or(ProjectionError::Invalid)?,
                format_revision: p.format.ok_or(ProjectionError::Invalid)?,
                pending: p.pending.ok_or(ProjectionError::Invalid)?,
            },
            _credit: self.credit,
        })
    }
}
impl StateView<'_> {
    pub(crate) fn validate_file(&self, file: &FileHandle) -> Result<()> {
        self.snapshot
            .validate(self.owner)
            .map_err(|_| ProjectionError::Invalid)?;
        if !self.snapshot.matches_file(file) {
            return Err(ProjectionError::Invalid);
        }
        Ok(())
    }
    pub(crate) fn fields(&self) -> Result<&StateFields<'_>> {
        self.snapshot
            .validate(self.owner)
            .map_err(|_| ProjectionError::Invalid)?;
        Ok(&self.fields)
    }
}

#[cfg(test)]
mod tests;
