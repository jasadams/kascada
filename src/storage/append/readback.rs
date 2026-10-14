//! Bounded committed-only whole-batch readback, below Kafka Fetch/Serving.
use super::*;
use crate::{
    buffer::OwnedBuffer,
    codec::native::{NativeCompression, NativeLimits, NativeMode, NativeValidator},
    io::{OwnedOperation, Receipt},
    runtime::{ShardContext, TaskPermit},
    storage::AdmissionScope,
};
use std::{future::Future, pin::Pin};

#[derive(Clone, Copy, Debug)]
pub enum PositionQuery {
    Earliest,
    Latest,
    Timestamp(i64),
    Epoch(i32),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedPosition {
    pub offset: i64,
    pub timestamp: i64,
    pub epoch: i32,
}
/// Captures L/C once; reads never include A or a later commit.
pub struct CommittedReadback {
    pub position: Option<CommittedPosition>,
    pub l: i64,
    pub c: i64,
    pub base_offset: Option<i64>,
    pub last_offset: Option<i64>,
    pub leader_epoch: i32,
    pub group_sequence: u64,
    native: Option<OwnedBuffer>,
    _scope: AdmissionScope,
    _representation: Lease,
}
impl CommittedReadback {
    pub fn native(&self) -> Option<&[u8]> {
        self.native.as_ref().map(OwnedBuffer::as_slice)
    }
}
type Output = Result<CommittedReadback, AppendError>;
type Work = Pin<Box<dyn Future<Output = Output>>>;
/// Linear plan, containing all IO, validation workspace, task and terminal credit.
/// Dropping before execute performs no read and returns only unused resources.
pub struct ReadbackPlan {
    io: Rc<IoAdapter>,
    output: OwnedOperation<Output>,
    permit: TaskPermit,
    work: Work,
}
impl ReadbackPlan {
    pub fn execute(self) -> Receipt<Output> {
        self.io.start_owned(self.output, self.permit, self.work)
    }
}
pub(super) struct ReadbackCursor {
    l: i64,
    c: i64,
    sequence: u64,
    history_len: usize,
    offset: i64,
    query: Option<PositionQuery>,
    epoch_len: usize,
    epoch_at: usize,
    epoch_previous: Option<crate::storage::reducer::EpochPoint>,
    group: usize,
    batch: usize,
}
pub(super) struct ReadbackSelection {
    l: i64,
    c: i64,
    sequence: u64,
    position: Option<CommittedPosition>,
    timestamp: Option<i64>,
    native: Option<(NativeRange, FrameGroupContext, u64, SegmentKey)>,
}
impl ReadbackSelection {
    pub(super) fn source(&self) -> Option<SegmentKey> {
        self.native.map(|(_, _, _, key)| key)
    }
}
pub(super) enum ReadbackStep {
    Pending(ReadbackCursor),
    Ready(ReadbackSelection),
}
impl Core {
    pub(super) fn begin_readback(&self, offset: i64) -> Result<ReadbackCursor, AppendError> {
        self.partition.owner().verify_storage()?;
        if offset < self.frontiers.l || offset > self.frontiers.c {
            return Err(AppendError::Invalid);
        }
        Ok(ReadbackCursor {
            l: self.frontiers.l,
            c: self.frontiers.c,
            sequence: self.frontiers.group_sequence,
            history_len: self.history.len(),
            offset,
            query: None,
            epoch_len: self.epochs.len(),
            epoch_at: 0,
            epoch_previous: None,
            group: 0,
            batch: 0,
        })
    }
    pub(super) fn begin_position(
        &self,
        query: PositionQuery,
    ) -> Result<ReadbackCursor, AppendError> {
        let mut cursor = self.begin_readback(self.frontiers.l)?;
        cursor.query = Some(query);
        if matches!(query, PositionQuery::Latest | PositionQuery::Epoch(_)) {
            cursor.offset = cursor.c;
        }
        Ok(cursor)
    }
    pub(super) fn step_readback(
        &self,
        mut cursor: ReadbackCursor,
        max_cells: usize,
    ) -> Result<ReadbackStep, AppendError> {
        self.partition.owner().verify_storage()?;
        if max_cells == 0 || cursor.history_len > self.history.len() {
            return Err(AppendError::Invalid);
        }
        if let Some(PositionQuery::Epoch(requested)) = cursor.query {
            if requested < 0 || self.epochs.current_epoch().is_none_or(|e| requested > e) {
                return Ok(ReadbackStep::Ready(ReadbackSelection {
                    l: cursor.l,
                    c: cursor.c,
                    sequence: cursor.sequence,
                    position: Some(CommittedPosition {
                        offset: -1,
                        timestamp: -1,
                        epoch: -1,
                    }),
                    timestamp: None,
                    native: None,
                }));
            }
            for _ in 0..max_cells.min(128) {
                if cursor.epoch_at == cursor.epoch_len {
                    let point = cursor.epoch_previous.ok_or(AppendError::Damage)?;
                    return Ok(ReadbackStep::Ready(ReadbackSelection {
                        l: cursor.l,
                        c: cursor.c,
                        sequence: cursor.sequence,
                        position: Some(CommittedPosition {
                            offset: cursor.c,
                            timestamp: -1,
                            epoch: point.epoch,
                        }),
                        timestamp: None,
                        native: None,
                    }));
                }
                let point = self
                    .epochs
                    .point(cursor.epoch_at)
                    .ok_or(AppendError::Damage)?;
                if point.epoch > requested {
                    return Ok(ReadbackStep::Ready(ReadbackSelection {
                        l: cursor.l,
                        c: cursor.c,
                        sequence: cursor.sequence,
                        position: Some(CommittedPosition {
                            offset: point.start.max(cursor.l),
                            timestamp: -1,
                            epoch: cursor.epoch_previous.map_or(requested, |p| p.epoch),
                        }),
                        timestamp: None,
                        native: None,
                    }));
                }
                cursor.epoch_previous = Some(point);
                cursor.epoch_at += 1;
            }
            return Ok(ReadbackStep::Pending(cursor));
        }
        if cursor.offset == cursor.c {
            return Ok(ReadbackStep::Ready(ReadbackSelection {
                l: cursor.l,
                c: cursor.c,
                sequence: cursor.sequence,
                position: cursor.query.map(|q| CommittedPosition {
                    offset: if matches!(q, PositionQuery::Timestamp(_)) {
                        -1
                    } else {
                        cursor.c
                    },
                    timestamp: -1,
                    epoch: if matches!(q, PositionQuery::Timestamp(_)) {
                        -1
                    } else {
                        self.epochs.current_epoch().unwrap_or(-1)
                    },
                }),
                timestamp: None,
                native: None,
            }));
        }
        for _ in 0..max_cells.min(128) {
            if cursor.group == cursor.history_len {
                if matches!(cursor.query, Some(PositionQuery::Timestamp(_))) {
                    return Ok(ReadbackStep::Ready(ReadbackSelection {
                        l: cursor.l,
                        c: cursor.c,
                        sequence: cursor.sequence,
                        position: Some(CommittedPosition {
                            offset: -1,
                            timestamp: -1,
                            epoch: -1,
                        }),
                        timestamp: None,
                        native: None,
                    }));
                }
                return Err(AppendError::Damage);
            }
            let group = &self.history[cursor.group];
            if let Some(range) = group.batches[cursor.batch] {
                if group.context.group_sequence > cursor.sequence || range.last >= cursor.c {
                    return Err(AppendError::Damage);
                }
                if range.last >= cursor.offset
                    && !matches!(cursor.query, Some(PositionQuery::Timestamp(t)) if range.max_timestamp < t)
                {
                    let end = range
                        .native_position
                        .checked_add(range.native_bytes as u64)
                        .ok_or(AppendError::Damage)?;
                    if (!matches!(cursor.query, Some(PositionQuery::Timestamp(_)))
                        && range.base > cursor.offset)
                        || range.base < cursor.l
                        || end > group.seal_end.checked_sub(104).ok_or(AppendError::Damage)?
                    {
                        return Err(AppendError::Damage);
                    }
                    return Ok(ReadbackStep::Ready(ReadbackSelection {
                        l: cursor.l,
                        c: cursor.c,
                        sequence: cursor.sequence,
                        position: matches!(cursor.query, Some(PositionQuery::Earliest)).then_some(
                            CommittedPosition {
                                offset: cursor.l,
                                timestamp: -1,
                                epoch: group.context.leader_epoch,
                            },
                        ),
                        timestamp: match cursor.query {
                            Some(PositionQuery::Timestamp(t)) => Some(t),
                            _ => None,
                        },
                        native: Some((range, group.context, group.seal_end, group.source)),
                    }));
                }
            }
            cursor.batch += 1;
            if cursor.batch == MEMBERS {
                cursor.batch = 0;
                cursor.group += 1;
            }
        }
        Ok(ReadbackStep::Pending(cursor))
    }
    pub(super) fn plan_readback(
        &self,
        selected: ReadbackSelection,
    ) -> Result<ReadbackPlan, AppendError> {
        let owner = self.partition.owner();
        owner.verify_storage()?;
        if selected.sequence > self.frontiers.group_sequence
            || selected.c > self.frontiers.c
            || selected.l != self.frontiers.l
        {
            return Err(AppendError::Invalid);
        }
        let ctx = owner.context().clone();
        let native_bytes = selected
            .native
            .as_ref()
            .map_or(0, |(n, _, _, _)| n.native_bytes);
        let scope = owner.admit_storage(native_bytes)?;
        let representation = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (size_of::<ReadbackPlan>()
                    + size_of::<CommittedReadback>()
                    + size_of::<NativeValidator>()
                    + size_of::<ReadbackSelection>()) as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        let read = if let Some((range, _, _, source)) = selected.native {
            let row = self
                .partition
                .inventory
                .row(source)
                .ok_or(AppendError::Damage)?;
            if row.header().identity != owner.identity()
                || row.header().generation != source.generation()
                || range.base < row.header().base_offset
            {
                return Err(AppendError::Damage);
            }
            let buffer = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Response), native_bytes)
                .map_err(|_| AppendError::Pressure)?;
            let pin = self.partition.pin(&self.io, source)?;
            let permit = pin
                .prepare_read(&self.io, buffer, range.native_position)
                .map_err(|(_, e)| AppendError::Io(e))?;
            if !permit
                .identity()
                .matches(row.disk().file_identity().ok_or(AppendError::Invalid)?)
            {
                return Err(AppendError::Invalid);
            }
            Some(permit)
        } else {
            None
        };
        let workspace = selected
            .native
            .as_ref()
            .and_then(|(r, _, _, _)| {
                (r.compression == NativeCompression::Lz4).then_some(r.expanded_bytes)
            })
            .unwrap_or(0);
        let workspace = if workspace != 0 {
            Some(
                OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Validation), workspace)
                    .map_err(|_| AppendError::Pressure)?,
            )
        } else {
            None
        };
        let work = run(
            ctx.clone(),
            selected,
            scope,
            representation,
            read,
            workspace,
        );
        // Fund both actual coexisting boxes. The authoritative IO helper also
        // constructs the wrapper, so this does not guess at its representation.
        let max = size_of_val(&work)
            .checked_add(IoAdapter::owned_frame_size::<Output, Work>())
            .ok_or(AppendError::Invalid)?;
        if max > 64 * 1024 {
            return Err(AppendError::Invalid);
        }
        let permit = ctx.reserve_task(max).map_err(|_| AppendError::Pressure)?;
        let output = self.io.precharge_owned()?;
        Ok(ReadbackPlan {
            io: self.io.clone(),
            output,
            permit,
            work: Box::pin(work),
        })
    }
}
async fn run(
    ctx: ShardContext,
    selected: ReadbackSelection,
    scope: AdmissionScope,
    representation: Lease,
    read: Option<crate::io::read_parts::ReadPermit>,
    mut workspace: Option<OwnedBuffer>,
) -> Output {
    scope.validate_accepted(&ctx)?;
    let mut native = None;
    let mut base = None;
    let mut last = None;
    let mut epoch = scope.epoch();
    let mut position = selected.position;
    if let Some((range, context, _seal_end, _source)) = selected.native {
        let receipt = read.ok_or(AppendError::Invalid)?.execute();
        let completed = receipt.wait()?.await?;
        completed
            .result
            .map_err(|e| AppendError::Io(crate::io::IoError::System(e)))?;
        if completed.bytes_completed != range.native_bytes {
            return Err(AppendError::Damage);
        }
        let bytes = completed.buffer.as_slice();
        if bytes.len() != range.native_bytes
            || bytes.get(..61) != range.expected_header.as_ref().map(|h| h.as_slice())
        {
            return Err(AppendError::Damage);
        }
        let records =
            u32::try_from(range.last - range.base + 1).map_err(|_| AppendError::Damage)?;
        let limits = NativeLimits {
            native_bytes: range.native_bytes,
            expanded_bytes: range.expanded_bytes,
            records,
        };
        let mut validator = NativeValidator::new(bytes, limits, NativeMode::Stored)
            .map_err(|_| AppendError::Damage)?;
        if let Some(target) = selected.timestamp {
            validator.seek_timestamp(target);
        }
        loop {
            let scratch = workspace
                .as_mut()
                .map_or(&mut [][..], OwnedBuffer::as_mut_slice);
            let step = validator
                .step(bytes, scratch, 65_536, 128)
                .map_err(|_| AppendError::Damage)?;
            if let Some(summary) = step.summary {
                if summary.records() != records
                    || summary.max_timestamp() != range.max_timestamp
                    || summary.producer_id() != range.pid
                    || summary.producer_epoch() != range.producer_epoch
                    || summary.base_sequence() != range.first_sequence
                    || summary.last_sequence() != range.last_sequence
                    || summary.expanded_bytes() != range.expanded_bytes
                    || summary.compression() != range.compression
                {
                    return Err(AppendError::Damage);
                }
                if selected.timestamp.is_some() {
                    let (delta, timestamp) =
                        validator.timestamp_match().ok_or(AppendError::Damage)?;
                    position = Some(CommittedPosition {
                        offset: range.base + i64::from(delta),
                        timestamp,
                        epoch: context.leader_epoch,
                    });
                }
                break;
            }
            yield_turn().await;
            scope.validate_accepted(&ctx)?;
        }
        native = Some(completed.buffer);
        base = Some(range.base);
        last = Some(range.last);
        epoch = context.leader_epoch;
    }
    scope.validate_accepted(&ctx)?;
    Ok(CommittedReadback {
        position,
        l: selected.l,
        c: selected.c,
        base_offset: base,
        last_offset: last,
        leader_epoch: epoch,
        group_sequence: selected.sequence,
        native,
        _scope: scope,
        _representation: representation,
    })
}
#[cfg(test)]
mod tests;
