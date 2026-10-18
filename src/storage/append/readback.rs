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
    pub(super) continuation: Option<ReadbackCursor>,
    pub(super) receipt: Option<CommittedAppend>,
    pub(super) scan_hint: Option<segment_scan::Hint>,
    _scope: AdmissionScope,
    _representation: Lease,
}
impl CommittedReadback {
    pub fn native(&self) -> Option<&[u8]> {
        self.native.as_ref().map(OwnedBuffer::as_slice)
    }
}
#[cfg(test)]
thread_local! {
    static SCAN_GATE: std::cell::RefCell<Option<crate::io::publication::FixturePublicationGate>> = const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
pub(super) fn fixture_pause_scan(gate: crate::io::publication::FixturePublicationGate) {
    SCAN_GATE.with(|slot| *slot.borrow_mut() = Some(gate));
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
    source_generation: u64,
    source_end: u64,
    inventory_len: usize,
    inventory_at: usize,
    cache_sequence: u64,
    cache_batch: usize,
    cache_done: bool,
    offset: i64,
    query: Option<PositionQuery>,
    retry: Option<(i64, i16, crate::codec::state::RetryRange)>,
    epoch_len: usize,
    epoch_at: usize,
    epoch_previous: Option<crate::storage::reducer::EpochPoint>,
}
impl ReadbackCursor {
    pub(super) fn is_retry(&self) -> bool {
        self.retry.is_some()
    }
}
pub(super) struct ReadbackSelection {
    l: i64,
    c: i64,
    sequence: u64,
    position: Option<CommittedPosition>,
    timestamp: Option<i64>,
    native: Option<(NativeRange, FrameGroupContext, u64, SegmentKey)>,
    scan: Option<segment_scan::Bounds>,
    continuation: Option<ReadbackCursor>,
    retry: Option<(i64, i16, crate::codec::state::RetryRange)>,
}
impl ReadbackSelection {
    pub(super) fn source(&self) -> Option<SegmentKey> {
        self.scan
            .as_ref()
            .map(|s| s.source)
            .or_else(|| self.native.map(|(_, _, _, key)| key))
    }
    pub(super) fn is_retry(&self) -> bool {
        self.retry.is_some()
    }
}
#[allow(clippy::large_enum_variant)] // The actor precharges its fixed cursor/selection operands.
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
            source_generation: self.frontiers.source_generation,
            source_end: self.frontiers.source_position,
            inventory_len: self.partition.inventory.len(),
            inventory_at: 0,
            cache_sequence: self
                .history
                .last()
                .map_or(0, |_| self.history[0].context.group_sequence),
            cache_batch: 0,
            cache_done: self.history.is_empty(),
            offset,
            query: None,
            retry: None,
            epoch_len: self.epochs.len(),
            epoch_at: 0,
            epoch_previous: None,
        })
    }
    pub(super) fn begin_retry(
        &self,
        pid: i64,
        epoch: i16,
        retry: crate::codec::state::RetryRange,
    ) -> Result<ReadbackCursor, AppendError> {
        let mut cursor = self.begin_readback(retry.base)?;
        cursor.retry = Some((pid, epoch, retry));
        cursor.cache_done = true;
        Ok(cursor)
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
        if max_cells == 0 || cursor.inventory_len > self.partition.inventory.len() {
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
                    scan: None,
                    continuation: None,
                    retry: cursor.retry,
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
                        scan: None,
                        continuation: None,
                        retry: cursor.retry,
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
                        scan: None,
                        continuation: None,
                        retry: cursor.retry,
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
                scan: None,
                continuation: None,
                retry: cursor.retry,
            }));
        }
        // Fixed cache acceleration is indexed by captured group sequence, never
        // by a mutable ring position across turns. An eviction simply falls back
        // to the canonical segment scanner.
        if !cursor.cache_done && !matches!(cursor.query, Some(PositionQuery::Timestamp(_))) {
            let first = self.history[0].context.group_sequence;
            for _ in 0..max_cells.min(128) {
                if cursor.cache_sequence < first || cursor.cache_sequence > cursor.sequence {
                    cursor.cache_done = true;
                    break;
                }
                let index = usize::try_from(cursor.cache_sequence - first)
                    .map_err(|_| AppendError::Damage)?;
                if index >= self.history.len() {
                    cursor.cache_done = true;
                    break;
                }
                let group = &self.history[index];
                if group.context.group_sequence != cursor.cache_sequence {
                    return Err(AppendError::Damage);
                }
                if let Some(range) = group.batches[cursor.cache_batch]
                    && range.base <= cursor.offset
                    && cursor.offset <= range.last
                {
                    if range.last >= cursor.c || range.base < cursor.l {
                        return Err(AppendError::Damage);
                    }
                    return Ok(ReadbackStep::Ready(ReadbackSelection {
                        l: cursor.l,
                        c: cursor.c,
                        sequence: cursor.sequence,
                        position: cursor.query.map(|_| CommittedPosition {
                            offset: cursor.l,
                            timestamp: -1,
                            epoch: group.context.leader_epoch,
                        }),
                        timestamp: None,
                        native: Some((range, group.context, group.seal_end, group.source)),
                        scan: None,
                        continuation: None,
                        retry: None,
                    }));
                }
                cursor.cache_batch += 1;
                if cursor.cache_batch == MEMBERS {
                    cursor.cache_batch = 0;
                    cursor.cache_sequence = cursor
                        .cache_sequence
                        .checked_add(1)
                        .ok_or(AppendError::Damage)?;
                }
            }
            return Ok(ReadbackStep::Pending(cursor));
        }
        for _ in 0..max_cells.min(128) {
            if cursor.inventory_at == cursor.inventory_len {
                if !matches!(cursor.query, Some(PositionQuery::Timestamp(_))) {
                    return Err(AppendError::Damage);
                }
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
                    scan: None,
                    continuation: None,
                    retry: cursor.retry,
                }));
            }
            let metadata = self
                .partition
                .inventory
                .metadata_at(cursor.inventory_at)
                .ok_or(AppendError::Damage)?;
            cursor.inventory_at += 1;
            if metadata.generation > cursor.source_generation {
                continue;
            }
            let (end, sequence, c) = if metadata.generation == cursor.source_generation {
                (cursor.source_end, cursor.sequence, cursor.c)
            } else {
                if metadata.status != 3 {
                    return Err(AppendError::Damage);
                }
                (
                    metadata.terminal_seal_end,
                    metadata.terminal_group_sequence,
                    metadata.terminal_c,
                )
            };
            if c <= cursor.offset || metadata.base >= cursor.c {
                continue;
            }
            if !matches!(cursor.query, Some(PositionQuery::Timestamp(_)))
                && metadata.base > cursor.offset
            {
                return Err(AppendError::Damage);
            }
            let source = self
                .partition
                .inventory
                .key_for_generation(metadata.generation)
                .ok_or(AppendError::Damage)?;
            let row = self
                .partition
                .inventory
                .row(source)
                .ok_or(AppendError::Damage)?;
            let header = row.header();
            let predecessor = self
                .partition
                .inventory
                .key_for_generation(header.predecessor_generation)
                .and_then(|k| self.partition.inventory.row(k))
                .map(|row| crate::codec::framing_scan::FramingAnchor {
                    generation: row.metadata().generation,
                    c: row.metadata().terminal_c,
                    group_sequence: row.metadata().terminal_group_sequence,
                    leader_epoch: header.leader_epoch,
                });
            let timestamp = match cursor.query {
                Some(PositionQuery::Timestamp(t)) => Some(t),
                _ => None,
            };
            return Ok(ReadbackStep::Ready(ReadbackSelection {
                l: cursor.l,
                c: cursor.c,
                sequence: cursor.sequence,
                position: matches!(cursor.query, Some(PositionQuery::Earliest)).then_some(
                    CommittedPosition {
                        offset: cursor.l,
                        timestamp: -1,
                        epoch: header.leader_epoch,
                    },
                ),
                timestamp,
                native: None,
                scan: Some(segment_scan::Bounds {
                    source,
                    header,
                    predecessor,
                    end,
                    sequence,
                    c,
                    offset: cursor.offset,
                    timestamp,
                }),
                retry: cursor.retry,
                continuation: timestamp.map(|_| cursor),
            }));
        }
        Ok(ReadbackStep::Pending(cursor))
    }
    #[cfg(test)]
    pub(super) fn plan_readback(
        &self,
        selected: ReadbackSelection,
    ) -> Result<ReadbackPlan, AppendError> {
        self.plan_readback_with_hint(selected, None)
    }
    pub(super) fn plan_readback_with_hint(
        &self,
        selected: ReadbackSelection,
        hint: Option<segment_scan::Hint>,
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
        if selected.scan.is_some() {
            let source = selected.source().ok_or(AppendError::Damage)?;
            let pin = self.partition.pin(&self.io, source)?;
            let scope =
                owner.admit_storage(ctx.config().raw().limits.native_batch_bytes as usize)?;
            let representation = ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(
                    (size_of::<ReadbackPlan>()
                        + size_of::<CommittedReadback>()
                        + size_of::<ReadbackSelection>()
                        + size_of::<NativeValidator>()
                        + size_of::<crate::storage::replay_group::GroupReplay>())
                        as u64,
                    1,
                ))
                .map_err(|_| AppendError::Pressure)?;
            let work = run_scan(
                ctx.clone(),
                self.io.clone(),
                selected,
                scope,
                representation,
                pin,
                ScanOptions {
                    hint,
                    #[cfg(test)]
                    gate: SCAN_GATE.with(|slot| slot.borrow_mut().take()),
                },
            );
            let max = size_of_val(&work)
                .checked_add(IoAdapter::owned_frame_size::<Output, Work>())
                .ok_or(AppendError::Invalid)?;
            if max > 65_536 {
                return Err(AppendError::Invalid);
            }
            let permit = ctx.reserve_task(max).map_err(|_| AppendError::Pressure)?;
            let output = self.io.precharge_owned()?;
            return Ok(ReadbackPlan {
                io: self.io.clone(),
                output,
                permit,
                work: Box::pin(work),
            });
        }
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
struct ScanOptions {
    hint: Option<segment_scan::Hint>,
    #[cfg(test)]
    gate: Option<crate::io::publication::FixturePublicationGate>,
}
async fn run_scan(
    ctx: ShardContext,
    io: Rc<IoAdapter>,
    mut selected: ReadbackSelection,
    scope: AdmissionScope,
    representation: Lease,
    pin: crate::storage::segment_inventory::SegmentPin,
    options: ScanOptions,
) -> Output {
    #[cfg(test)]
    if let Some(gate) = options.gate {
        gate.owner_wait()
            .await
            .map_err(|e| AppendError::Io(crate::io::IoError::System(e)))?;
    }
    let bounds = selected.scan.take().ok_or(AppendError::Invalid)?;
    let found = segment_scan::run(&ctx, &io, &scope, pin, bounds, options.hint).await?;
    let mut native = None;
    let mut base = None;
    let mut last = None;
    let mut epoch = scope.epoch();
    let mut receipt = None;
    let mut scan_hint = None;
    if let Some(found) = found {
        if found.range.base < selected.l || found.range.last >= selected.c {
            return Err(AppendError::Damage);
        }
        if let Some((pid, producer_epoch, retry)) = selected.retry
            && (!super::driver::retry_matches(&found.range, pid, producer_epoch, retry)
                || found.range.max_timestamp != retry.max_timestamp)
        {
            return Err(AppendError::Damage);
        }
        base = Some(found.range.base);
        last = Some(found.range.last);
        epoch = found.receipt.leader_epoch;
        if found.position.is_some() {
            selected.position = found.position;
        }
        receipt = Some(found.receipt);
        scan_hint = Some(found.hint);
        native = Some(found.native);
        selected.continuation = None;
    } else if selected.timestamp.is_none() {
        return Err(AppendError::Damage);
    }
    Ok(CommittedReadback {
        position: selected.position,
        l: selected.l,
        c: selected.c,
        base_offset: base,
        last_offset: last,
        leader_epoch: epoch,
        group_sequence: selected.sequence,
        native,
        continuation: selected.continuation,
        receipt,
        scan_hint,
        _scope: scope,
        _representation: representation,
    })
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
        continuation: None,
        receipt: None,
        scan_hint: None,
        _scope: scope,
        _representation: representation,
    })
}
#[cfg(test)]
mod tests;
