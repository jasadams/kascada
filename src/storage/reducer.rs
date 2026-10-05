//! Charged owner-local deterministic state primitives, not an append engine.
//! The caller supplies durable authority and publishes only after its sync barrier.
use crate::{
    codec::{
        envelope::PartitionCommand,
        state::{ProducerRef, RetryRange},
    },
    resources::{Admission, Budget, Capacity, Count, Lease, Pool},
    runtime::ShardContext,
    shared::LeasedArc,
};
use std::{
    mem::size_of,
    sync::atomic::{AtomicU64, Ordering},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReducerError {
    Invalid,
    Sequence,
    Epoch,
    Overflow,
    Busy,
    Stale,
    Pressure,
    Owner,
    Offline,
}
type Result<T> = std::result::Result<T, ReducerError>;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerState {
    pub producer_id: i64,
    pub epoch: i16,
    pub next_sequence: i32,
    pub last_broker_time: i64,
    pub activity_revision: u64,
    ranges: [Option<RetryRange>; 5],
}
impl ProducerState {
    pub fn from_checkpoint(p: ProducerRef<'_>) -> Result<Self> {
        if p.producer_id < 0
            || p.epoch < 0
            || p.next_sequence < 0
            || p.activity_revision == 0
            || !(1..=5).contains(&p.retry_count)
        {
            return Err(ReducerError::Invalid);
        }
        let mut ranges = [None; 5];
        let mut previous: Option<RetryRange> = None;
        for (index, range) in p.retries().enumerate() {
            if index >= 5 {
                return Err(ReducerError::Invalid);
            }
            let r = range.map_err(|_| ReducerError::Invalid)?;
            if r.first_sequence < 0
                || r.last_sequence < 0
                || r.base < 0
                || r.last < r.base
                || r.last == i64::MAX
                || sequence_delta(r.first_sequence, r.last_sequence) != r.last - r.base
                || r.last - r.base >= 65536
            {
                return Err(ReducerError::Invalid);
            }
            if previous.is_some_and(|old| {
                old.last >= r.base || sequence_next(old.last_sequence) != r.first_sequence
            }) {
                return Err(ReducerError::Sequence);
            }
            ranges[index] = Some(r);
            previous = Some(r);
        }
        if previous.is_none_or(|r| sequence_next(r.last_sequence) != p.next_sequence) {
            return Err(ReducerError::Sequence);
        }
        if ranges.iter().flatten().count() != p.retry_count as usize {
            return Err(ReducerError::Invalid);
        }
        Ok(Self {
            producer_id: p.producer_id,
            epoch: p.epoch,
            next_sequence: p.next_sequence,
            last_broker_time: p.last_broker_time,
            activity_revision: p.activity_revision,
            ranges,
        })
    }
    pub fn ranges(&self) -> impl Iterator<Item = RetryRange> + '_ {
        self.ranges.iter().flatten().copied()
    }
    fn validate(&self, pid: i64) -> Result<()> {
        if self.producer_id != pid
            || pid < 0
            || self.epoch < 0
            || self.next_sequence < 0
            || self.activity_revision == 0
        {
            return Err(ReducerError::Invalid);
        }
        let mut ended = false;
        let mut previous: Option<RetryRange> = None;
        for range in self.ranges {
            let Some(r) = range else {
                ended = true;
                continue;
            };
            if ended
                || r.first_sequence < 0
                || r.last_sequence < 0
                || r.base < 0
                || r.last < r.base
                || r.last == i64::MAX
                || r.last - r.base >= 65536
                || sequence_delta(r.first_sequence, r.last_sequence) != r.last - r.base
            {
                return Err(ReducerError::Invalid);
            }
            if previous.is_some_and(|old| {
                old.last >= r.base || sequence_next(old.last_sequence) != r.first_sequence
            }) {
                return Err(ReducerError::Sequence);
            }
            previous = Some(r);
        }
        if previous.is_none_or(|last| sequence_next(last.last_sequence) != self.next_sequence) {
            return Err(ReducerError::Sequence);
        }
        Ok(())
    }
    fn last(&self) -> RetryRange {
        self.ranges().last().expect("validated nonempty state")
    }
}
fn sequence_next(seq: i32) -> i32 {
    ((i64::from(seq) + 1) % (1 << 31)) as i32
}
fn sequence_delta(first: i32, last: i32) -> i64 {
    (i64::from(last) - i64::from(first)).rem_euclid(1 << 31)
}
#[derive(Clone, Copy, Debug)]
pub struct BatchTransition {
    pub epoch: i16,
    pub first_sequence: i32,
    pub records: u32,
    pub base: i64,
    pub max_timestamp: i64,
    pub broker_time: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duplicate {
    Committed(RetryRange),
    Pending(RetryRange),
}
// Fixed charged output; boxing would introduce an unreserved allocation on admission.
#[allow(clippy::large_enum_variant)]
pub enum AdmissionResult {
    New(PreparedEffect),
    Duplicate(Duplicate),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// Pure fixed-five-range value, evaluated on the already funded owner stack.
#[allow(clippy::large_enum_variant)]
pub enum BatchReduction {
    New {
        state: ProducerState,
        activity: PartitionCommand,
    },
    Duplicate(RetryRange),
}
/// Pure fixed-five-range transition, reused by admission and recovery. The caller
/// has already bound validated native bytes to the supplied assigned batch fields.
pub fn reduce_batch(
    pid: i64,
    state_before: Option<ProducerState>,
    b: BatchTransition,
) -> Result<BatchReduction> {
    if pid < 0 {
        return Err(ReducerError::Invalid);
    }
    if b.epoch < 0 || b.first_sequence < 0 || b.records == 0 || b.records > 65536 || b.base < 0 {
        return Err(ReducerError::Invalid);
    }
    let end = b
        .base
        .checked_add(i64::from(b.records))
        .ok_or(ReducerError::Overflow)?;
    let last_seq = ((i64::from(b.first_sequence) + i64::from(b.records) - 1) % (1 << 31)) as i32;
    if let Some(state) = state_before {
        state.validate(pid)?;
        if b.epoch < state.epoch {
            return Err(ReducerError::Epoch);
        }
        if b.epoch == state.epoch {
            if let Some(r) = state
                .ranges()
                .find(|r| r.first_sequence == b.first_sequence && r.last_sequence == last_seq)
            {
                return Ok(BatchReduction::Duplicate(r));
            }
            if b.first_sequence != state.next_sequence {
                return Err(ReducerError::Sequence);
            }
        } else if b.first_sequence != 0 {
            return Err(ReducerError::Sequence);
        }
        if b.broker_time < state.last_broker_time || b.base <= state.last().last {
            return Err(ReducerError::Invalid);
        }
    }
    let revision = state_before.map_or(Ok(1), |s| {
        s.activity_revision
            .checked_add(1)
            .ok_or(ReducerError::Overflow)
    })?;
    let range = RetryRange {
        first_sequence: b.first_sequence,
        last_sequence: last_seq,
        base: b.base,
        last: end - 1,
        max_timestamp: b.max_timestamp,
    };
    let mut ranges = state_before
        .filter(|s| s.epoch == b.epoch)
        .map_or([None; 5], |s| s.ranges);
    let count = ranges.iter().flatten().count();
    if count == 5 {
        ranges.copy_within(1..5, 0);
        ranges[4] = Some(range);
    } else {
        ranges[count] = Some(range);
    }
    let after = ProducerState {
        producer_id: pid,
        epoch: b.epoch,
        next_sequence: sequence_next(last_seq),
        last_broker_time: b.broker_time,
        activity_revision: revision,
        ranges,
    };
    let command = PartitionCommand::ProducerActivity {
        producer_id: pid,
        epoch: b.epoch,
        batch_base_offset: b.base,
        batch_last_offset: end - 1,
        activity_revision: revision,
        assigned_broker_time_ms: b.broker_time,
    };
    Ok(BatchReduction::New {
        state: after,
        activity: command,
    })
}
pub fn replay_batch(
    pid: i64,
    state: Option<ProducerState>,
    batch: BatchTransition,
    activity: PartitionCommand,
) -> Result<ProducerState> {
    match reduce_batch(pid, state, batch)? {
        BatchReduction::New {
            state,
            activity: expected,
        } if expected == activity => Ok(state),
        _ => Err(ReducerError::Invalid),
    }
}
pub fn replay_expiry(pid: i64, state: ProducerState, command: PartitionCommand) -> Result<()> {
    state.validate(pid)?;
    match command {
        PartitionCommand::ProducerExpire {
            producer_id,
            expected_epoch,
            expected_last_offset,
            expected_activity_revision,
            expiration_broker_time_ms,
        } if producer_id == pid
            && expected_epoch == state.epoch
            && expected_last_offset == state.last().last
            && expected_activity_revision == state.activity_revision
            && expiration_broker_time_ms >= state.last_broker_time =>
        {
            Ok(())
        }
        _ => Err(ReducerError::Stale),
    }
}
/// Non-cloneable proposal. Credit survives caller cancellation until this value
/// is committed/dropped; dropping it does not silently undo speculative state.
pub struct PreparedEffect {
    instance: u64,
    generation: u64,
    ordinal: u64,
    after: Option<ProducerState>,
    command: PartitionCommand,
    expiry: bool,
    _entry: LeasedArc<Admission<2>>,
    _credit: Admission<2>,
}
impl PreparedEffect {
    pub fn command(&self) -> PartitionCommand {
        self.command
    }
    pub fn ordinal(&self) -> u64 {
        self.ordinal
    }
}
/// One precharged entry. A future owner table must retain one authoritative local
/// count budget per partition; constructing extra tables cannot authorize IDs.
pub struct ProducerEntry {
    ctx: ShardContext,
    pid: i64,
    operations: Budget,
    instance: u64,
    generation: u64,
    next: u64,
    committed_ordinal: u64,
    pending: u64,
    expiry: bool,
    offline: bool,
    committed: Option<ProducerState>,
    projected: Option<ProducerState>,
    _credit: LeasedArc<Admission<2>>,
}
static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
impl ProducerEntry {
    pub fn new(
        ctx: &ShardContext,
        partition: &Budget,
        operations: &Budget,
        pid: i64,
        state: Option<ProducerState>,
    ) -> Result<Self> {
        ctx.validate(&ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if pid < 0
            || partition.limit().items > ctx.config().raw().limits.producers_per_partition
            || operations.limit().items > ctx.config().raw().limits.partition_operations
        {
            return Err(ReducerError::Invalid);
        }
        if let Some(state) = state {
            state.validate(pid)?;
        }
        let credit = Admission::try_acquire(
            partition,
            Capacity::new(0, 1),
            [
                (ctx.counts().budget(Count::Producers), Capacity::new(0, 1)),
                (
                    ctx.memory().pool(Pool::Producer),
                    Capacity::new(size_of::<Self>() as u64, 1),
                ),
            ],
        )
        .map_err(|_| ReducerError::Pressure)?;
        let credit = LeasedArc::try_new(ctx.memory().pool(Pool::Producer), credit)
            .map_err(|_| ReducerError::Pressure)?;
        let instance = NEXT_INSTANCE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
            .map_err(|_| ReducerError::Overflow)?;
        Ok(Self {
            ctx: ctx.clone(),
            pid,
            operations: operations.clone(),
            instance,
            generation: 0,
            next: 0,
            committed_ordinal: 0,
            pending: 0,
            expiry: false,
            offline: false,
            committed: state,
            projected: state,
            _credit: credit,
        })
    }
    pub fn producer_id(&self) -> i64 {
        self.pid
    }
    pub(crate) fn owns_prepared_effect(&self, effect: &PreparedEffect) -> bool {
        !self.offline
            && self.ctx.validate_assignment(&self.ctx.token()).is_ok()
            && effect.instance == self.instance
            && effect.generation == self.generation
            && effect.ordinal > self.committed_ordinal
            && effect.ordinal <= self.next
            && self.pending != 0
    }
    pub fn committed(&self) -> Option<ProducerState> {
        self.committed
    }
    pub fn projected(&self) -> Option<ProducerState> {
        self.projected
    }
    pub fn is_offline(&self) -> bool {
        self.offline
    }
    pub fn pending(&self) -> u64 {
        self.pending
    }
    fn prepare(
        &mut self,
        after: Option<ProducerState>,
        command: PartitionCommand,
        expiry: bool,
    ) -> Result<PreparedEffect> {
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if self.offline {
            return Err(ReducerError::Offline);
        }
        if self.expiry || self.pending >= 64 {
            return Err(ReducerError::Busy);
        }
        let ordinal = self.next.checked_add(1).ok_or(ReducerError::Overflow)?;
        let credit = Admission::try_acquire(
            &self.operations,
            Capacity::new(0, 1),
            [
                (
                    self.ctx.counts().budget(Count::Operations),
                    Capacity::new(0, 1),
                ),
                (
                    self.ctx.memory().pool(Pool::Producer),
                    Capacity::new(size_of::<PreparedEffect>() as u64, 1),
                ),
            ],
        )
        .map_err(|_| ReducerError::Pressure)?;
        let entry = self
            ._credit
            .try_clone()
            .map_err(|_| ReducerError::Pressure)?;
        self.next = ordinal;
        self.pending += 1;
        self.projected = after;
        self.expiry = expiry;
        Ok(PreparedEffect {
            instance: self.instance,
            generation: self.generation,
            ordinal,
            after,
            command,
            expiry,
            _entry: entry,
            _credit: credit,
        })
    }
    pub fn admit_batch(&mut self, b: BatchTransition) -> Result<AdmissionResult> {
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if self.offline {
            return Err(ReducerError::Offline);
        }
        if self.expiry {
            return Err(ReducerError::Busy);
        }
        match reduce_batch(self.pid, self.projected, b)? {
            BatchReduction::New { state, activity } => self
                .prepare(Some(state), activity, false)
                .map(AdmissionResult::New),
            BatchReduction::Duplicate(range) => {
                let committed = self.committed.is_some_and(|state| {
                    state.epoch == b.epoch && state.ranges().any(|old| old == range)
                });
                Ok(AdmissionResult::Duplicate(if committed {
                    Duplicate::Committed(range)
                } else {
                    Duplicate::Pending(range)
                }))
            }
        }
    }
    /// Eligibility uses admitted durable broker time; replay uses exact witnesses
    /// and never consults a new clock/configuration or transient queue.
    pub fn admit_expiry(&mut self, broker_time: i64, idle_ms: u64) -> Result<PreparedEffect> {
        if self.offline {
            return Err(ReducerError::Offline);
        }
        if self.pending != 0 || self.expiry {
            return Err(ReducerError::Busy);
        }
        let state = self.committed.ok_or(ReducerError::Invalid)?;
        let elapsed = broker_time
            .checked_sub(state.last_broker_time)
            .ok_or(ReducerError::Overflow)?;
        if elapsed < 0 || (elapsed as u64) < idle_ms {
            return Err(ReducerError::Invalid);
        }
        self.prepare(
            None,
            PartitionCommand::ProducerExpire {
                producer_id: self.pid,
                expected_epoch: state.epoch,
                expected_last_offset: state.last().last,
                expected_activity_revision: state.activity_revision,
                expiration_broker_time_ms: broker_time,
            },
            true,
        )
    }
    /// Must be called only after the containing seal's real synchronization.
    // Refusal returns the original non-cloneable effect and all of its credit;
    // boxing an error here would add allocation exactly on a failure path.
    #[allow(clippy::result_large_err)]
    pub fn commit(
        &mut self,
        effect: PreparedEffect,
    ) -> std::result::Result<(), (PreparedEffect, ReducerError)> {
        if self.ctx.validate_assignment(&self.ctx.token()).is_err() {
            return Err((effect, ReducerError::Owner));
        }
        if effect.instance != self.instance
            || effect.generation != self.generation
            || Some(effect.ordinal) != self.committed_ordinal.checked_add(1)
            || self.pending == 0
        {
            return Err((effect, ReducerError::Stale));
        }
        self.committed = effect.after;
        self.committed_ordinal = effect.ordinal;
        self.pending -= 1;
        if effect.expiry {
            self.expiry = false;
        }
        Ok(())
    }
    /// Entire uncommitted chain is abandoned/offlined together, never one middle
    /// mutation. Already committed state stays unchanged; old effects are fenced.
    /// Admission remains Offline until canonical recovery constructs a new entry;
    /// this is not permission to reuse uncertain file positions or retry append.
    pub fn abort_all(&mut self) -> Result<()> {
        self.ctx
            .validate_assignment(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        let generation = self
            .generation
            .checked_add(1)
            .ok_or(ReducerError::Overflow)?;
        self.offline = true;
        self.generation = generation;
        self.next = 0;
        self.committed_ordinal = 0;
        self.pending = 0;
        self.expiry = false;
        self.projected = self.committed;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochPoint {
    pub epoch: i32,
    pub start: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochReduction {
    pub point: EpochPoint,
    pub replace_last: bool,
}
/// Pure ordering transition shared by live admission and historical replay.
/// The caller supplies checked source/authority, charged projection capacity and
/// its commitment boundary. This value grants none of those obligations.
pub fn reduce_epoch_start(
    previous: Option<EpochPoint>,
    point: EpochPoint,
    log_start: i64,
    c: i64,
) -> Result<EpochReduction> {
    if log_start < 0 || c < log_start || point.epoch < 0 || point.start != c {
        return Err(ReducerError::Epoch);
    }
    let replace_last = match previous {
        None if point.start == log_start => false,
        Some(old)
            if old.epoch >= 0
                && old.start >= 0
                && point.epoch > old.epoch
                && point.start >= old.start =>
        {
            point.start == old.start
        }
        _ => return Err(ReducerError::Epoch),
    };
    Ok(EpochReduction {
        point,
        replace_last,
    })
}
pub struct EpochSlot {
    pub(super) point: Option<EpochPoint>,
    pub(super) credit: Option<Admission<1>>,
}
impl EpochSlot {
    pub const fn empty() -> Self {
        Self {
            point: None,
            credit: None,
        }
    }
}
pub(super) struct EpochState {
    pub(super) length: usize,
    pub(super) local: Budget,
    pub(super) l: i64,
    pub(super) current: Option<i32>,
    pub(super) offline: bool,
}
impl EpochState {
    pub(super) fn new(local: Budget, l: i64) -> Self {
        Self {
            length: 0,
            local,
            l,
            current: None,
            offline: false,
        }
    }
    pub(super) fn prepare_epoch(
        &self,
        ctx: &ShardContext,
        slots: &[EpochSlot],
        epoch: i32,
        start: i64,
        authority_epoch: i32,
        c: i64,
    ) -> Result<Option<Admission<1>>> {
        if self.offline {
            return Err(ReducerError::Offline);
        }
        if epoch != authority_epoch || self.length > slots.len() {
            return Err(ReducerError::Epoch);
        }
        let previous = if self.length == 0 {
            None
        } else {
            Some(slots[self.length - 1].point.ok_or(ReducerError::Epoch)?)
        };
        if self.current != previous.map(|p| p.epoch) {
            return Err(ReducerError::Epoch);
        }
        let transition = reduce_epoch_start(previous, EpochPoint { epoch, start }, self.l, c)?;
        // A repeated empty epoch replaces the final same-start slot; count credit
        // transfers at completion rather than temporarily exceeding full capacity.
        let replace = transition.replace_last;
        if !replace && self.length == slots.len() {
            return Err(ReducerError::Pressure);
        }
        let credit = if replace {
            None
        } else {
            Some(
                Admission::try_acquire(
                    &self.local,
                    Capacity::new(0, 1),
                    [(ctx.counts().budget(Count::Epochs), Capacity::new(0, 1))],
                )
                .map_err(|_| ReducerError::Pressure)?,
            )
        };
        Ok(credit)
    }
    pub(super) fn validate_prune(&self, slots: &[EpochSlot], l: i64, c: i64) -> Result<()> {
        if self.offline {
            return Err(ReducerError::Offline);
        }
        if l < self.l
            || l > c
            || (self.length > 0 && slots[self.length - 1].point.unwrap().start > c)
        {
            return Err(ReducerError::Invalid);
        }
        Ok(())
    }
}
pub(super) fn step_epoch_change(
    state: &mut EpochState,
    slots: &mut [EpochSlot],
    kind: &mut ChangeKind,
    done: &mut bool,
    max_cells: usize,
) -> Result<bool> {
    for _ in 0..max_cells.min(128) {
        match kind {
            ChangeKind::Retire => {
                if state.length > 0 {
                    state.length -= 1;
                    slots[state.length] = EpochSlot::empty();
                } else {
                    state.offline = true;
                    *done = true;
                }
            }
            ChangeKind::Append { point, credit } => {
                if state.length > 0 && slots[state.length - 1].point.unwrap().start >= point.start {
                    state.length -= 1;
                    let old = slots[state.length].credit.take();
                    slots[state.length].point = None;
                    if credit.is_none() {
                        *credit = old;
                    }
                } else {
                    slots[state.length] = EpochSlot {
                        point: Some(*point),
                        credit: credit.take(),
                    };
                    state.length += 1;
                    state.current = Some(point.epoch);
                    *done = true;
                }
            }
            ChangeKind::Prune {
                l,
                index,
                anchor,
                clear,
                shift,
            } => {
                if *index < state.length {
                    if slots[*index].point.unwrap().start <= *l {
                        *anchor = *index;
                    }
                    *index += 1;
                } else if *anchor == 0 {
                    state.l = *l;
                    *done = true;
                } else if *clear < *anchor {
                    slots[*clear] = EpochSlot::empty();
                    *clear += 1;
                } else if *shift < state.length - *anchor {
                    let source = *shift + *anchor;
                    slots[*shift] = std::mem::replace(&mut slots[source], EpochSlot::empty());
                    *shift += 1;
                } else {
                    state.length -= *anchor;
                    state.l = *l;
                    *done = true;
                }
            }
        }
        if *done {
            return Ok(true);
        }
    }
    Ok(false)
}
/// Fixed caller-owned storage, funded before construction. No table allocation.
/// The borrowed lease must cover the actual caller-owned backing allocation
/// until that allocation retires, including after this view is dropped. Caller
/// initializes/owns backing; prepare validates empty cells incrementally. Before
/// ordinary retirement, drain begin_retire(); interrupted mutation fences this
/// view Offline and cannot become a healthy replacement projection.
pub struct EpochProjection<'a> {
    ctx: ShardContext,
    slots: &'a mut [EpochSlot],
    state: EpochState,
    _backing: &'a mut Lease,
}
impl<'a> EpochProjection<'a> {
    pub fn backing_bytes(capacity: usize) -> Result<u64> {
        size_of::<EpochSlot>()
            .checked_mul(capacity)
            .and_then(|v| v.checked_add(size_of::<Self>()))
            .and_then(|v| v.checked_add(size_of::<EpochInitializer<'a>>()))
            .and_then(|v| v.checked_add(size_of::<EpochChange<'a, 'a>>()))
            .and_then(|v| u64::try_from(v).ok())
            .ok_or(ReducerError::Overflow)
    }
    pub fn prepare(
        ctx: &ShardContext,
        slots: &'a mut [EpochSlot],
        backing: &'a mut Lease,
        local: Budget,
        l: i64,
    ) -> Result<EpochInitializer<'a>> {
        ctx.validate(&ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if slots.is_empty()
            || slots.len() as u64 > ctx.config().raw().limits.epochs_per_partition
            || local.limit().items > ctx.config().raw().limits.epochs_per_partition
            || l < 0
            || !backing
                .budget()
                .same_budget(ctx.memory().pool(Pool::Checkpoint))
            || backing.charge().bytes < Self::backing_bytes(slots.len())?
        {
            return Err(ReducerError::Invalid);
        }
        Ok(EpochInitializer {
            cursor: 0,
            projection: Some(Self {
                ctx: ctx.clone(),
                slots,
                state: EpochState::new(local, l),
                _backing: backing,
            }),
        })
    }
    pub fn len(&self) -> usize {
        self.state.length
    }
    pub fn is_empty(&self) -> bool {
        self.state.length == 0
    }
    pub fn point(&self, index: usize) -> Option<EpochPoint> {
        if index < self.state.length {
            self.slots[index].point
        } else {
            None
        }
    }
    pub fn current_epoch(&self) -> Option<i32> {
        self.state.current
    }
    pub fn log_start(&self) -> i64 {
        self.state.l
    }
    pub fn is_offline(&self) -> bool {
        self.state.offline
    }
    pub fn begin_committed_epoch(
        &mut self,
        epoch: i32,
        start: i64,
        authority_epoch: i32,
        c: i64,
    ) -> Result<EpochChange<'_, 'a>> {
        self.ctx
            .validate_assignment(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        let credit =
            self.state
                .prepare_epoch(&self.ctx, self.slots, epoch, start, authority_epoch, c)?;
        Ok(EpochChange {
            projection: self,
            kind: ChangeKind::Append {
                point: EpochPoint { epoch, start },
                credit,
            },
            done: false,
        })
    }
    pub fn begin_retire(&mut self) -> Result<EpochChange<'_, 'a>> {
        self.ctx
            .validate_assignment(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        Ok(EpochChange {
            projection: self,
            kind: ChangeKind::Retire,
            done: false,
        })
    }
    pub fn begin_prune(&mut self, l: i64, c: i64) -> Result<EpochChange<'_, 'a>> {
        self.ctx
            .validate_assignment(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        self.state.validate_prune(self.slots, l, c)?;
        Ok(EpochChange {
            projection: self,
            kind: ChangeKind::Prune {
                l,
                index: 0,
                anchor: 0,
                clear: 0,
                shift: 0,
            },
            done: false,
        })
    }
}
/// Resumable verification that supplied slots are fresh empty backing. The caller
/// must retain its lease through the actual backing allocation's final retirement.
pub struct EpochInitializer<'a> {
    projection: Option<EpochProjection<'a>>,
    cursor: usize,
}
impl<'a> EpochInitializer<'a> {
    pub fn step(&mut self, max_cells: usize) -> Result<bool> {
        self.projection
            .as_ref()
            .ok_or(ReducerError::Invalid)?
            .ctx
            .validate_assignment(&self.projection.as_ref().unwrap().ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if max_cells == 0 {
            return Err(ReducerError::Invalid);
        }
        let p = self.projection.as_ref().ok_or(ReducerError::Invalid)?;
        let end = (self.cursor + max_cells.min(128)).min(p.slots.len());
        for slot in &p.slots[self.cursor..end] {
            if slot.point.is_some() || slot.credit.is_some() {
                return Err(ReducerError::Invalid);
            }
        }
        self.cursor = end;
        Ok(end == p.slots.len())
    }
    pub fn finish(mut self) -> Result<EpochProjection<'a>> {
        let p = self.projection.take().ok_or(ReducerError::Invalid)?;
        if self.cursor != p.slots.len() {
            return Err(ReducerError::Busy);
        }
        p.ctx
            .validate(&p.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        Ok(p)
    }
}
pub(super) enum ChangeKind {
    Retire,
    Append {
        point: EpochPoint,
        credit: Option<Admission<1>>,
    },
    Prune {
        l: i64,
        index: usize,
        anchor: usize,
        clear: usize,
        shift: usize,
    },
}
pub struct EpochChange<'p, 's> {
    projection: &'p mut EpochProjection<'s>,
    kind: ChangeKind,
    done: bool,
}
impl EpochChange<'_, '_> {
    /// At most 128 fixed cells per turn (<64KiB), independent of history length.
    pub fn step(&mut self, max_cells: usize) -> Result<bool> {
        self.projection
            .ctx
            .validate_assignment(&self.projection.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if self.done {
            return Ok(true);
        }
        if max_cells == 0 {
            return Err(ReducerError::Invalid);
        }
        step_epoch_change(
            &mut self.projection.state,
            self.projection.slots,
            &mut self.kind,
            &mut self.done,
            max_cells,
        )
    }
}
impl Drop for EpochChange<'_, '_> {
    fn drop(&mut self) {
        if !self.done {
            self.projection.state.offline = true;
        }
    }
}
