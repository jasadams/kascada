//! Borrowed projection equality only; no checkpoint/source/recovery authority.
use super::{
    reducer::{ProducerState, ReducerError},
    replay_group::ReplayAnchor,
    replay_workspace::ReplayWorkspace,
};
use crate::codec::state::{
    ArrayItem, ArrayIter, ArrayKind, Limits, ProducerRef, RecordKind, RecordRef, RetryIter,
    RetryRange, SourcePosition, TypedField, TypedFieldIter, ValueRef, decode_value,
};
use std::mem::size_of;
type Result<T> = std::result::Result<T, ReducerError>;

enum Rows<'a> {
    Epoch {
        iter: ArrayIter<'a>,
        index: usize,
        count: usize,
    },
    Producer {
        iter: ArrayIter<'a>,
        index: usize,
        count: usize,
        previous: Option<i64>,
    },
}
pub(crate) struct CheckpointComparison<'a> {
    workspace: &'a ReplayWorkspace,
    source: SourcePosition,
    limits: Limits,
    fields: TypedFieldIter<'a>,
    next: u16,
    rows: Option<Rows<'a>>,
    done: bool,
    failed: bool,
}
impl<'a> CheckpointComparison<'a> {
    pub(crate) fn new(
        payload: &'a [u8],
        workspace: &'a ReplayWorkspace,
        source: SourcePosition,
        limits: Limits,
    ) -> Result<Self> {
        workspace.anchor()?;
        if payload.len() > limits.bytes {
            return Err(ReducerError::Invalid);
        }
        Ok(Self {
            workspace,
            source,
            limits,
            fields: RecordRef::payload(RecordKind::Checkpoint, payload).fields(),
            next: 1,
            rows: None,
            done: false,
            failed: false,
        })
    }
    /// Caller plan must fund this cursor and the simultaneous conversion operand.
    pub(crate) fn operand_bytes() -> usize {
        // Conservative named-type sum; do not rely on optimizer copy elimination.
        // Fixed cursor backing, parsed/conversion state and the O(1) getter
        // result can overlap. The actual caller task/CPU frame is separate.
        size_of::<Self>()
            + 2 * size_of::<ProducerState>()
            + size_of::<Option<ProducerState>>()
            + size_of::<[Option<RetryRange>; 5]>()
            + size_of::<Option<RetryRange>>()
            + size_of::<RetryRange>()
            + size_of::<RetryIter<'a>>()
            + size_of::<ArrayItem<'a>>()
            + size_of::<ProducerRef<'a>>()
            + size_of::<ValueRef<'a>>()
            + size_of::<TypedField<'a>>()
            + size_of::<ReplayAnchor>()
    }
    pub(crate) fn step(&mut self, max_cells: usize) -> Result<bool> {
        if self.failed {
            return Err(ReducerError::Invalid);
        }
        if self.done {
            return Ok(true);
        }
        if max_cells < 32 {
            self.failed = true;
            return Err(ReducerError::Invalid);
        }
        let result = self.step_inner(max_cells.min(128));
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn step_inner(&mut self, mut cells: usize) -> Result<bool> {
        loop {
            let cost = match self.rows.as_ref() {
                Some(Rows::Producer { index, count, .. }) if index < count => 32,
                _ => 8,
            };
            if cells < cost {
                return Ok(false);
            }
            cells -= cost;
            if let Some(rows) = self.rows.as_mut() {
                match rows {
                    Rows::Epoch { iter, index, count } => {
                        if *index == *count {
                            if iter.next().is_some() {
                                return Err(ReducerError::Invalid);
                            }
                            self.rows = None;
                            continue;
                        }
                        let Some(Ok(ArrayItem::Epoch(row))) = iter.next() else {
                            return Err(ReducerError::Invalid);
                        };
                        let expected =
                            self.workspace.epoch(*index)?.ok_or(ReducerError::Invalid)?;
                        if row.epoch != expected.epoch || row.start != expected.start {
                            return Err(ReducerError::Invalid);
                        }
                        *index += 1;
                    }
                    Rows::Producer {
                        iter,
                        index,
                        count,
                        previous,
                    } => {
                        if *index == *count {
                            if iter.next().is_some() {
                                return Err(ReducerError::Invalid);
                            }
                            self.rows = None;
                            continue;
                        }
                        let Some(Ok(ArrayItem::Producer(row))) = iter.next() else {
                            return Err(ReducerError::Invalid);
                        };
                        if previous.is_some_and(|old| old >= row.producer_id) {
                            return Err(ReducerError::Invalid);
                        }
                        let state = ProducerState::from_checkpoint(row)?;
                        if self.workspace.producer_at(*index)? != Some(state) {
                            return Err(ReducerError::Invalid);
                        }
                        *previous = Some(row.producer_id);
                        *index += 1;
                    }
                }
                continue;
            }
            let Some(field) = self.fields.next() else {
                if self.next != 8 {
                    return Err(ReducerError::Invalid);
                }
                self.done = true;
                return Ok(true);
            };
            let field = field.map_err(|_| ReducerError::Invalid)?;
            let Some(spec) = field.spec else {
                continue;
            };
            if field.id != self.next {
                return Err(ReducerError::Invalid);
            }
            let value = decode_value(spec.kind, field.bytes, self.limits)
                .map_err(|_| ReducerError::Invalid)?;
            let anchor = self.workspace.anchor()?;
            match (field.id, value) {
                (1, ValueRef::I64(value)) if value == anchor.l => (),
                (2, ValueRef::I64(value)) if value == anchor.c => (),
                (3, ValueRef::SourcePosition(value)) if value == self.source => (),
                (4, ValueRef::Array(array))
                    if array.kind == ArrayKind::Epochs
                        && array.count as usize == self.workspace.epoch_len()? =>
                {
                    self.rows = Some(Rows::Epoch {
                        iter: array.iter(),
                        index: 0,
                        count: array.count as usize,
                    });
                }
                (5, ValueRef::Array(array))
                    if array.kind == ArrayKind::Producers
                        && array.count as usize == self.workspace.producer_len()? =>
                {
                    self.rows = Some(Rows::Producer {
                        iter: array.iter(),
                        index: 0,
                        count: array.count as usize,
                        previous: None,
                    });
                }
                (6, ValueRef::CoordinatorSnapshot([])) => (),
                (7, ValueRef::I64(value)) if value == anchor.broker_time => (),
                _ => return Err(ReducerError::Invalid),
            }
            self.next += 1;
        }
    }
    pub(crate) fn finish(&self) -> Result<()> {
        if self.done && !self.failed {
            Ok(())
        } else {
            Err(ReducerError::Invalid)
        }
    }
}
#[cfg(test)]
mod tests;
