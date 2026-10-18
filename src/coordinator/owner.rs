//! Sole-shard immutable projections and funded, constant-work final-pin custody.
#[path = "snapshot.rs"]
mod snapshot;
use super::reducer::{self, Before, Effect, Fence, Generation, Group, GroupState};
use crate::{
    buffer::{SharedBuffer, try_fixed_slots},
    codec::{
        CodecError,
        coordinator::{CommandRef, CommandType, KeyRef, NativeCommandRef},
        state::{Limits, RecordKind, RecordRef, ValueRef},
    },
    cpu::ValidatedNative,
    resources::{Capacity, Count, Lease, Pool},
    runtime::{OwnerToken, ShardContext, WorkerError},
    shared::LeasedArc,
};
pub(crate) use snapshot::{
    Capture as SnapshotCapture, RebaseBasis as SnapshotRebaseBasis, Rebased as SnapshotRebased,
    Restore as SnapshotRestore,
};
use std::{
    future::poll_fn,
    mem::{size_of, size_of_val},
    ops::Range,
    sync::{Mutex, OnceLock},
    task::{Poll, Waker},
};
type Result<T> = std::result::Result<T, CodecError>;
const ROOTS: usize = 36;
const GROUPS: usize = 64;
const OFFSETS: usize = 65536;
const FENCES: usize = 1024;
const TRANSACTIONS: usize = 64;
const CELLS: usize = 64;
const MAX_ROWS: usize = GROUPS + OFFSETS + FENCES + TRANSACTIONS;

/// Conservative work allowances, charged before each owner operation. CPU byte
/// statistics use the codec's accounting units, not literal source-read counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Work {
    pub turns: usize,
    pub reductions: usize,
    pub old_rows: usize,
    pub output_rows: usize,
    pub references: usize,
    pub lookup_references: usize,
    pub comparison_bytes: usize,
    pub copy_bytes: usize,
    pub descriptor_allowance: usize,
    pub decode_allowance: usize,
    pub schema_allowance: usize,
    pub fixed_source_allowance: usize,
    pub metadata_allowance: usize,
    pub finalization_references: usize,
    pub initialized_rows: usize,
    pub max_turn_cells: usize,
    pub max_turn_references: usize,
    pub max_turn_bytes: usize,
}
#[derive(Default)]
struct Turn {
    cells: usize,
    refs: usize,
    bytes: usize,
}
impl Turn {
    fn reserve(&mut self, refs: usize, bytes: usize) -> bool {
        if self.cells == CELLS || self.refs + refs > 192 || self.bytes + bytes > 131072 {
            return false;
        }
        self.cells += 1;
        self.refs += refs;
        self.bytes += bytes;
        true
    }
}
impl Work {
    fn observe(&mut self, turn: Turn) {
        self.turns += 1;
        self.max_turn_cells = self.max_turn_cells.max(turn.cells);
        self.max_turn_references = self.max_turn_references.max(turn.refs);
        self.max_turn_bytes = self.max_turn_bytes.max(turn.bytes);
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetirementWork {
    pub references: usize,
    pub bytes: usize,
    pub max_turn_references: usize,
    pub max_turn_bytes: usize,
    pub rows: usize,
    pub turns: usize,
    pub max_turn_rows: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Coordinates {
    pub source_generation: u64,
    pub group_sequence: u64,
    pub seal_end: u64,
    pub command_offset: i64,
    pub seal_c: i64,
}
struct Receipt {
    operation: [u8; 16],
    source_base: usize,
    range: Range<usize>,
    position: OnceLock<Coordinates>,
}
struct Source {
    input: SharedBuffer,
    _bytes: Lease,
}
struct Slice {
    source: LeasedArc<Source>,
    range: Range<usize>,
}
impl Slice {
    fn bytes(&self) -> &[u8] {
        &self.source.get().input.as_slice()[self.range.clone()]
    }
    fn clone_pin(&self) -> Result<Self> {
        Ok(Self {
            source: self.source.try_clone().map_err(|_| CodecError::Pressure)?,
            range: self.range.clone(),
        })
    }
    fn record(&self, kind: RecordKind) -> RecordRef<'_> {
        RecordRef::payload(kind, self.bytes())
    }
}
struct GroupIdentity {
    id: Slice,
    _count: LeasedArc<Lease>,
}
enum State {
    Initial {
        managed: bool,
        operation: [u8; 16],
        time: i64,
    },
    Record(Slice),
}
impl State {
    fn view(&self) -> GroupState<'_> {
        match self {
            Self::Initial {
                managed,
                operation,
                time,
            } => GroupState::Initial {
                managed: *managed,
                operation: *operation,
                broker_time: *time,
            },
            Self::Record(r) => GroupState::Record(r.record(RecordKind::GroupState)),
        }
    }
    fn clone_pin(&self) -> Result<Self> {
        Ok(match self {
            Self::Initial {
                managed,
                operation,
                time,
            } => Self::Initial {
                managed: *managed,
                operation: *operation,
                time: *time,
            },
            Self::Record(r) => Self::Record(r.clone_pin()?),
        })
    }
}
struct GroupRow {
    identity: LeasedArc<GroupIdentity>,
    generation: Generation,
    state: State,
    members: Option<LeasedArc<Lease>>,
}
impl GroupRow {
    fn view(&self) -> Group<'_> {
        Group {
            generation: self.generation,
            state: self.state.view(),
        }
    }
    fn clone_pin(&self) -> Result<Self> {
        Ok(Self {
            identity: self
                .identity
                .try_clone()
                .map_err(|_| CodecError::Pressure)?,
            generation: self.generation,
            state: self.state.clone_pin()?,
            members: self
                .members
                .as_ref()
                .map(|m| m.try_clone().map_err(|_| CodecError::Pressure))
                .transpose()?,
        })
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OffsetKey {
    group: u8,
    topic: [u8; 16],
    partition: i32,
}
impl Ord for OffsetKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.group, self.topic, self.partition.to_le_bytes()).cmp(&(
            other.group,
            other.topic,
            other.partition.to_le_bytes(),
        ))
    }
}
impl PartialOrd for OffsetKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
struct OffsetIdentity {
    key: OffsetKey,
    _count: LeasedArc<Lease>,
}
struct OffsetRow {
    identity: LeasedArc<OffsetIdentity>,
    value: Slice,
}
impl OffsetRow {
    fn clone_pin(&self) -> Result<Self> {
        Ok(Self {
            identity: self
                .identity
                .try_clone()
                .map_err(|_| CodecError::Pressure)?,
            value: self.value.clone_pin()?,
        })
    }
}
struct FenceRow {
    topic: [u8; 16],
    fence: Fence,
    receipt: LeasedArc<Receipt>,
}
impl FenceRow {
    fn clone_pin(&self) -> Result<Self> {
        Ok(Self {
            topic: self.topic,
            fence: self.fence,
            receipt: self.receipt.try_clone().map_err(|_| CodecError::Pressure)?,
        })
    }
}
struct TransactionIdentity {
    id: Slice,
    _count: LeasedArc<Lease>,
}
/// Canonical stable membership identity. Its key backing and count are truly
/// shared; later state/receipt source bytes remain separately fully charged.
struct Enrollment {
    keys: Slice,
    _count: Lease,
}
impl Enrollment {
    fn view(&self) -> Result<crate::codec::state::ArrayRef<'_>> {
        crate::codec::state::ArrayRef::new(
            crate::codec::state::ArrayKind::TransactionPartitions,
            self.keys.bytes(),
            Limits::default(),
        )
    }
}
struct TransactionRow {
    identity: LeasedArc<TransactionIdentity>,
    value: Slice,
    enrollment: Option<LeasedArc<Enrollment>>,
}
impl TransactionRow {
    fn view(&self) -> reducer::Transaction<'_> {
        reducer::Transaction(
            self.value.record(RecordKind::TransactionState),
            self.enrollment
                .as_ref()
                .map(|e| e.get().view().expect("qualified enrollment")),
        )
    }
    fn clone_pin(&self) -> Result<Self> {
        Ok(Self {
            identity: self
                .identity
                .try_clone()
                .map_err(|_| CodecError::Pressure)?,
            value: self.value.clone_pin()?,
            enrollment: self
                .enrollment
                .as_ref()
                .map(|v| v.try_clone().map_err(|_| CodecError::Pressure))
                .transpose()?,
        })
    }
}
enum Row {
    Group(GroupRow),
    Offset(OffsetRow),
    Fence(FenceRow),
    Transaction(TransactionRow),
}
impl Row {
    fn clone_pin(&self) -> Result<Self> {
        Ok(match self {
            Self::Group(r) => Self::Group(r.clone_pin()?),
            Self::Offset(r) => Self::Offset(r.clone_pin()?),
            Self::Fence(r) => Self::Fence(r.clone_pin()?),
            Self::Transaction(r) => Self::Transaction(r.clone_pin()?),
        })
    }
}
struct Backing {
    rows: Vec<Row>,
    _credit: Lease,
}
struct Retired {
    used: bool,
    backing: Option<Backing>,
}
struct CustodyState {
    closed: bool,
    cells: [Retired; ROOTS],
    waiter: Option<Waker>,
    work: RetirementWork,
}
struct Custody {
    state: Mutex<CustodyState>,
}
struct Root {
    version: u64,
    work: Work,
    backing: Option<Backing>,
    custody: LeasedArc<Custody>,
    cell: usize,
}
impl Drop for Root {
    fn drop(&mut self) {
        let wake = {
            let mut s = self
                .custody
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            assert!(s.cells[self.cell].used && s.cells[self.cell].backing.is_none());
            s.cells[self.cell].backing = self.backing.take();
            s.waiter.take()
        };
        if let Some(w) = wake {
            w.wake();
        }
    }
}
impl Root {
    fn rows(&self) -> &[Row] {
        &self.backing.as_ref().unwrap().rows
    }
}
async fn retire(custody: LeasedArc<Custody>) -> std::result::Result<(), WorkerError> {
    loop {
        let next = poll_fn(|cx| {
            let mut s = custody
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(i) = s.cells.iter().position(|c| c.backing.is_some()) {
                return Poll::Ready(Some((i, s.cells[i].backing.take().unwrap())));
            }
            if s.closed && s.cells.iter().all(|c| !c.used) {
                Poll::Ready(None)
            } else {
                s.waiter = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
        let Some((cell, mut backing)) = next else {
            return Ok(());
        };
        while !backing.rows.is_empty() {
            let before = backing.rows.len();
            // Conservative48-edge row allowance includes TransactionIdentity's
            // Source/SharedBuffer graph, independent state Source graph and the
            // extra Enrollment->Source/SharedBuffer/count graph. Each arc has
            // control/reference leases; each Source owns its byte lease. Four
            // rows fit192 edges, including unique nested final drops.
            for _ in 0..4 {
                if backing.rows.pop().is_none() {
                    break;
                }
            }
            {
                let mut state = custody
                    .get()
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let count = before - backing.rows.len();
                state.work.references += 48 * count;
                state.work.bytes += 8192 * count;
                state.work.max_turn_references = state.work.max_turn_references.max(48 * count);
                state.work.max_turn_bytes = state.work.max_turn_bytes.max(8192 * count);
                state.work.rows += count;
                state.work.turns += 1;
                state.work.max_turn_rows = state.work.max_turn_rows.max(count);
            }
            yield_turn().await;
        }
        drop(backing);
        {
            let mut s = custody
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            s.work.references += 16;
            s.work.bytes += 8192;
            s.work.turns += 1;
            s.work.max_turn_references = s.work.max_turn_references.max(16);
            s.work.max_turn_bytes = s.work.max_turn_bytes.max(8192);
            s.cells[cell].used = false;
        }
        yield_turn().await;
    }
}
async fn yield_turn() {
    let mut done = false;
    poll_fn(|cx| {
        if done {
            Poll::Ready(())
        } else {
            done = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}
struct RootBuilder {
    backing: Option<Backing>,
    custody: Option<LeasedArc<Custody>>,
    cell: usize,
    groups: usize,
    offsets: usize,
    fences: usize,
    members: usize,
    transactions: usize,
    transaction_members: usize,
}
impl Drop for RootBuilder {
    fn drop(&mut self) {
        if self.backing.is_some() {
            let root = Root {
                version: 0,
                work: Work::default(),
                backing: self.backing.take(),
                custody: self.custody.take().unwrap(),
                cell: self.cell,
            };
            drop(root);
        }
    }
}
impl RootBuilder {
    fn push(&mut self, row: Row) -> Result<()> {
        match &row {
            Row::Group(g) => {
                self.groups += 1;
                self.members += g.state.view().members(Limits::default())? as usize;
            }
            Row::Offset(_) => self.offsets += 1,
            Row::Fence(_) => self.fences += 1,
            Row::Transaction(t) => {
                self.transactions += 1;
                self.transaction_members += t.view().partitions()?.count as usize;
            }
        }
        if self.groups > GROUPS
            || self.offsets > OFFSETS
            || self.fences > FENCES
            || self.members > 1024
            || self.transactions > TRANSACTIONS
            || self.transaction_members > 8192
        {
            return Err(CodecError::Pressure);
        }
        let b = self.backing.as_mut().unwrap();
        if b.rows.len() == b.rows.capacity() {
            return Err(CodecError::Pressure);
        }
        b.rows.push(row);
        Ok(())
    }
    fn finish(
        mut self,
        version: u64,
        mut work: Work,
        budget: &crate::resources::Budget,
    ) -> Result<LeasedArc<Root>> {
        work.initialized_rows = self.backing.as_ref().unwrap().rows.len();
        let root = Root {
            version,
            work,
            backing: self.backing.take(),
            custody: self.custody.take().unwrap(),
            cell: self.cell,
        };
        LeasedArc::try_new(budget, root).map_err(|(_, _)| CodecError::Pressure)
    }
}
/// A query pins exactly one committed immutable version. Final drop transfers
/// backing custody in constant work; a local task performs actual row retirement.
pub struct CommittedState {
    root: LeasedArc<Root>,
}
/// A one-use live command capability. There is deliberately no production mint
/// before KAS-82/83 supply fresh allocation/native-marker issuer authority.
pub(crate) struct TransactionGrant {
    root: LeasedArc<Root>,
    source: SharedBuffer,
    range: Range<usize>,
    operation: [u8; 16],
}
#[cfg(test)]
impl CommittedState {
    pub(crate) fn transaction_fixture_grant(
        &self,
        proof: &ValidatedNative,
    ) -> Result<TransactionGrant> {
        let (source, range) = proof.source_pin().map_err(|_| CodecError::Pressure)?;
        let native = NativeCommandRef::parse(proof.source())?;
        let command = CommandRef::new(native.value, Limits::default().bytes)?;
        Ok(TransactionGrant {
            root: self.root.try_clone().map_err(|_| CodecError::Pressure)?,
            source,
            range,
            operation: command.operation,
        })
    }
}
impl CommittedState {
    pub fn transaction_row(&self, index: usize) -> Option<(&[u8], reducer::Transaction<'_>)> {
        let rows = self.root.get().rows();
        let start = rows.partition_point(|r| !matches!(r, Row::Transaction(_)));
        match rows.get(start.checked_add(index)?)? {
            Row::Transaction(t) => Some((t.identity.get().id.bytes(), t.view())),
            _ => None,
        }
    }
    pub fn work(&self) -> Work {
        self.root.get().work
    }
    pub fn retirement_pending(&self) -> usize {
        self.root
            .get()
            .custody
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cells
            .iter()
            .filter(|cell| cell.used)
            .count()
            .saturating_sub(1)
    }
    pub fn retirement_work(&self) -> RetirementWork {
        self.root
            .get()
            .custody
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .work
    }
    pub fn version(&self) -> u64 {
        self.root.get().version
    }
    pub fn group(&self, slot: u8) -> Option<(&[u8], Group<'_>)> {
        match self.root.get().rows().get(slot as usize) {
            Some(Row::Group(g)) => Some((g.identity.get().id.bytes(), g.view())),
            _ => None,
        }
    }
    /// A bounded caller walks this immutable captured root one row per turn.
    pub(crate) fn offset_row(&self, index: usize) -> Option<(u8, [u8; 16], i32, RecordRef<'_>)> {
        let rows = self.root.get().rows();
        let start = rows.partition_point(|r| matches!(r, Row::Group(_)));
        match rows.get(start.checked_add(index)?)? {
            Row::Offset(r) => {
                let key = r.identity.get().key;
                Some((
                    key.group,
                    key.topic,
                    key.partition,
                    r.value.record(RecordKind::OffsetValue),
                ))
            }
            _ => None,
        }
    }
    pub fn offset(&self, group: u8, topic: [u8; 16], partition: i32) -> Option<RecordRef<'_>> {
        if !matches!(self.fence(topic), Ok(None)) {
            return None;
        }
        let key = OffsetKey {
            group,
            topic,
            partition,
        };
        let rows = self.root.get().rows();
        let start = rows.partition_point(|r| matches!(r, Row::Group(_)));
        let end = start + rows[start..].partition_point(|r| matches!(r, Row::Offset(_)));
        rows[start..end]
            .binary_search_by_key(&key, |r| match r {
                Row::Offset(r) => r.identity.get().key,
                _ => unreachable!(),
            })
            .ok()
            .map(|i| match &rows[start + i] {
                Row::Offset(r) => r.value.record(RecordKind::OffsetValue),
                _ => unreachable!(),
            })
    }
    pub fn fence(&self, topic: [u8; 16]) -> Result<Option<(Fence, Coordinates)>> {
        let rows = self.root.get().rows();
        let start = rows.partition_point(|r| matches!(r, Row::Group(_) | Row::Offset(_)));
        let end = start + rows[start..].partition_point(|r| matches!(r, Row::Fence(_)));
        if let Ok(i) = rows[start..end].binary_search_by_key(&topic, |r| match r {
            Row::Fence(f) => f.topic,
            _ => unreachable!(),
        }) {
            let Row::Fence(f) = &rows[start + i] else {
                unreachable!()
            };
            return Ok(Some((
                f.fence,
                *f.receipt
                    .get()
                    .position
                    .get()
                    .ok_or(CodecError::Semantics)?,
            )));
        }
        Ok(None)
    }
}

pub(crate) struct Owner {
    ctx: ShardContext,
    token: OwnerToken,
    custody: LeasedArc<Custody>,
    pending: LeasedArc<Root>,
    committed: LeasedArc<Root>,
    offline: bool,
}
impl Owner {
    pub(crate) fn prepare(ctx: &ShardContext) -> Result<Self> {
        ctx.validate(&ctx.token())
            .map_err(|_| CodecError::Identity)?;
        let budget = ctx.memory().pool(Pool::Coordinator);
        let custody = LeasedArc::try_new(
            budget,
            Custody {
                state: Mutex::new(CustodyState {
                    closed: true,
                    cells: std::array::from_fn(|_| Retired {
                        used: false,
                        backing: None,
                    }),
                    waiter: None,
                    work: RetirementWork::default(),
                }),
            },
        )
        .map_err(|(_, _)| CodecError::Pressure)?;
        let future = retire(custody.try_clone().map_err(|_| CodecError::Pressure)?);
        let permit = ctx
            .reserve_task(size_of_val(&future))
            .map_err(|_| CodecError::Pressure)?;
        permit.launch(future).map_err(|_| CodecError::Pressure)?;
        let root = Self::builder(ctx, &custody, 1)?.finish(0, Work::default(), budget)?;
        let committed = root.try_clone().map_err(|_| CodecError::Pressure)?;
        custody
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed = false;
        Ok(Self {
            ctx: ctx.clone(),
            token: ctx.token(),
            custody,
            pending: root,
            committed,
            offline: false,
        })
    }
    fn builder(
        ctx: &ShardContext,
        custody: &LeasedArc<Custody>,
        capacity: usize,
    ) -> Result<RootBuilder> {
        let pin = custody.try_clone().map_err(|_| CodecError::Pressure)?;
        let credit = ctx
            .memory()
            .pool(Pool::Coordinator)
            .try_reserve(Capacity::new(
                (capacity * size_of::<Row>() + size_of::<(Vec<Row>, Lease)>()) as u64,
                1,
            ))
            .map_err(|_| CodecError::Pressure)?;
        let (rows, credit) = try_fixed_slots(capacity, credit).map_err(|_| CodecError::Pressure)?;
        let cell = {
            let mut s = custody
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let i = s
                .cells
                .iter()
                .position(|c| !c.used)
                .ok_or(CodecError::Pressure)?;
            s.cells[i].used = true;
            i
        };
        Ok(RootBuilder {
            backing: Some(Backing {
                rows,
                _credit: credit,
            }),
            custody: Some(pin),
            cell,
            groups: 0,
            offsets: 0,
            fences: 0,
            members: 0,
            transactions: 0,
            transaction_members: 0,
        })
    }
    pub(crate) fn pending_version(&self) -> u64 {
        self.pending.get().version
    }
    /// Canonical actor-only immutable view of the exact admitted projection.
    pub(crate) fn pending(&self) -> Result<CommittedState> {
        self.ctx
            .validate(&self.token)
            .map_err(|_| CodecError::Identity)?;
        if self.offline {
            return Err(CodecError::Identity);
        }
        Ok(CommittedState {
            root: self.pending.try_clone().map_err(|_| CodecError::Pressure)?,
        })
    }
    pub(crate) fn committed(&self) -> Result<CommittedState> {
        self.ctx
            .validate(&self.token)
            .map_err(|_| CodecError::Identity)?;
        Ok(CommittedState {
            root: self
                .committed
                .try_clone()
                .map_err(|_| CodecError::Pressure)?,
        })
    }
    pub(crate) fn begin(&self, proof: &ValidatedNative) -> Result<Cursor> {
        self.begin_authorized(proof, None, false)
    }
    pub(crate) fn begin_transaction(
        &self,
        proof: &ValidatedNative,
        grant: TransactionGrant,
    ) -> Result<Cursor> {
        self.begin_authorized(proof, Some(grant), false)
    }
    pub(crate) fn begin_replay(&self, proof: &ValidatedNative) -> Result<Cursor> {
        let scope = proof.scope().ok_or(CodecError::Identity)?;
        let (input, _) = proof.source_pin().map_err(|_| CodecError::Pressure)?;
        proof
            .check_stored(&self.ctx, scope, &input)
            .map_err(|_| CodecError::Identity)?;
        self.begin_authorized(proof, None, true)
    }
    fn begin_authorized(
        &self,
        proof: &ValidatedNative,
        grant: Option<TransactionGrant>,
        replay: bool,
    ) -> Result<Cursor> {
        if self.offline || proof.coordinator().is_none() {
            return Err(CodecError::Identity);
        }
        self.ctx
            .validate(&self.token)
            .map_err(|_| CodecError::Identity)?;
        let native = NativeCommandRef::parse(proof.source())?;
        let limits = Limits::default();
        let command = CommandRef::new(native.value, limits.bytes)?;
        let transaction = matches!(
            command.command_type,
            CommandType::TransactionTransition | CommandType::TransactionRetire
        );
        if transaction && !replay {
            let grant = grant.ok_or(CodecError::Identity)?;
            let (input, range) = proof.source_pin().map_err(|_| CodecError::Pressure)?;
            if !std::ptr::eq(grant.root.get(), self.pending.get())
                || grant.source.as_slice().as_ptr() != input.as_slice().as_ptr()
                || grant.range != range
                || grant.operation != command.operation
            {
                return Err(CodecError::Identity);
            }
        } else if grant.is_some() {
            return Err(CodecError::Identity);
        }
        let (input, range) = proof.source_pin().map_err(|_| CodecError::Pressure)?;
        let bytes = self
            .ctx
            .memory()
            .pool(Pool::Coordinator)
            .try_reserve(Capacity::new(input.capacity() as u64, 1))
            .map_err(|_| CodecError::Pressure)?;
        let source = LeasedArc::try_new(
            self.ctx.memory().pool(Pool::Coordinator),
            Source {
                input,
                _bytes: bytes,
            },
        )
        .map_err(|(_, _)| CodecError::Pressure)?;
        let base = source.get().input.as_slice().as_ptr() as usize;
        let key_range = (native.key.as_ptr() as usize - base)
            ..(native.key.as_ptr() as usize - base + native.key.len());
        let value_range = (native.value.as_ptr() as usize - base)
            ..(native.value.as_ptr() as usize - base + native.value.len());
        let receipt = LeasedArc::try_new(
            self.ctx.memory().pool(Pool::Coordinator),
            Receipt {
                operation: command.operation,
                source_base: proof.source().as_ptr() as usize,
                range,
                position: OnceLock::new(),
            },
        )
        .map_err(|(_, _)| CodecError::Pressure)?;
        let max = self
            .pending
            .get()
            .rows()
            .len()
            .checked_add(command.entry_count as usize + 1)
            .ok_or(CodecError::Overflow)?
            .min(MAX_ROWS);
        let builder = Self::builder(&self.ctx, &self.custody, max.max(1))?;
        Ok(Cursor {
            source,
            key_range,
            value_range,
            receipt,
            before: self.pending.try_clone().map_err(|_| CodecError::Pressure)?,
            builder: Some(builder),
            phase: Phase::GroupLookup,
            next_group: 0,
            compared: 0,
            group: None,
            new_group: None,
            new_group_inserted: false,
            old: 0,
            entry: 32,
            left: command.entry_count,
            next: None,
            transaction_slot: None,
            transaction_positions: [0; 3],
            transaction_checked: false,
            transaction_removed: false,
            work: Work::default(),
            version: self
                .pending
                .get()
                .version
                .checked_add(1)
                .ok_or(CodecError::Overflow)?,
        })
    }
    pub(crate) fn admit(
        &mut self,
        candidate: Candidate,
        binding: AppendBinding,
    ) -> Result<Prepared> {
        if self.offline
            || candidate.previous != self.pending.get().version
            || candidate.receipt.get().source_base != binding.source_base
            || candidate.receipt.get().range != binding.range
            || candidate.receipt.get().operation != binding.operation
        {
            return Err(CodecError::Semantics);
        }
        let pending = candidate
            .root
            .try_clone()
            .map_err(|_| CodecError::Pressure)?;
        self.pending = pending;
        Ok(Prepared {
            root: candidate.root,
            previous: candidate.previous,
            receipt: candidate.receipt,
            binding,
        })
    }
    pub(crate) fn publish(
        &mut self,
        prepared: Prepared,
        coordinates: Coordinates,
        binding: AppendBinding,
    ) -> Result<()> {
        if self.offline
            || prepared.previous != self.committed.get().version
            || prepared.binding != binding
            || coordinates.source_generation != binding.source_generation
            || coordinates.group_sequence != binding.group_sequence
            || coordinates.command_offset != binding.offset
            || coordinates.command_offset < 0
            || coordinates.seal_c <= coordinates.command_offset
        {
            self.offline = true;
            return Err(CodecError::Semantics);
        }
        if prepared.receipt.get().position.set(coordinates).is_err() {
            return Err(CodecError::Semantics);
        }
        self.committed = prepared.root;
        Ok(())
    }
    pub(crate) fn fence(&mut self) {
        self.offline = true;
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        let wake = {
            let mut s = self
                .custody
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            s.closed = true;
            s.waiter.take()
        };
        if let Some(w) = wake {
            w.wake();
        }
    }
}
/// Membership-bound identity, independently reconstructed from the completed frame.
#[derive(PartialEq, Eq)]
pub(crate) struct AppendBinding {
    source_base: usize,
    range: Range<usize>,
    operation: [u8; 16],
    source_generation: u64,
    group_sequence: u64,
    frame: usize,
    offset: i64,
}
impl AppendBinding {
    pub(crate) fn capture(
        proof: &ValidatedNative,
        source_generation: u64,
        group_sequence: u64,
        frame: usize,
        offset: i64,
    ) -> Result<Self> {
        if proof.coordinator().is_none() {
            return Err(CodecError::Identity);
        }
        let envelope = NativeCommandRef::parse(proof.source())?;
        let command = CommandRef::new(envelope.value, Limits::default().bytes)?;
        Ok(Self {
            source_base: proof.source().as_ptr() as usize,
            range: proof.source_range(),
            operation: command.operation,
            source_generation,
            group_sequence,
            frame,
            offset,
        })
    }
}
pub(crate) struct Prepared {
    root: LeasedArc<Root>,
    previous: u64,
    receipt: LeasedArc<Receipt>,
    binding: AppendBinding,
}
#[cfg(test)]
impl Prepared {
    pub(crate) fn replace_operation_fixture(&mut self) {
        self.binding.operation[0] ^= 1;
    }
}
pub(crate) struct Candidate {
    root: LeasedArc<Root>,
    previous: u64,
    receipt: LeasedArc<Receipt>,
}
enum Phase {
    GroupLookup,
    Merge,
}
pub(crate) struct Cursor {
    source: LeasedArc<Source>,
    key_range: Range<usize>,
    value_range: Range<usize>,
    receipt: LeasedArc<Receipt>,
    before: LeasedArc<Root>,
    builder: Option<RootBuilder>,
    phase: Phase,
    next_group: usize,
    compared: usize,
    group: Option<u8>,
    new_group: Option<GroupRow>,
    new_group_inserted: bool,
    old: usize,
    entry: usize,
    left: u32,
    next: Option<Row>,
    transaction_slot: Option<usize>,
    transaction_positions: [usize; 3],
    transaction_checked: bool,
    transaction_removed: bool,
    work: Work,
    version: u64,
}
#[allow(clippy::large_enum_variant)] // The fixed actor operand funds the complete resumable cursor.
pub(crate) enum Step {
    Pending(Cursor),
    Ready(Candidate),
}
impl Cursor {
    fn source_slice(&self, bytes: &[u8]) -> Result<Slice> {
        let base = self.source.get().input.as_slice().as_ptr() as usize;
        let start = (bytes.as_ptr() as usize)
            .checked_sub(base)
            .ok_or(CodecError::Identity)?;
        if start
            .checked_add(bytes.len())
            .is_none_or(|end| end > self.source.get().input.capacity())
        {
            return Err(CodecError::Identity);
        }
        Ok(Slice {
            source: self.source.try_clone().map_err(|_| CodecError::Pressure)?,
            range: start..start + bytes.len(),
        })
    }
    fn group_before(&self) -> Option<Group<'_>> {
        if let Some(g) = &self.new_group {
            return Some(g.view());
        }
        self.group
            .and_then(|i| match &self.before.get().rows()[i as usize] {
                Row::Group(g) => Some(g.view()),
                _ => None,
            })
    }
    fn key(&self) -> Result<KeyRef<'_>> {
        KeyRef::decode(
            &self.source.get().input.as_slice()[self.key_range.clone()],
            Limits::default(),
        )
    }
    fn command(&self) -> Result<CommandRef<'_>> {
        CommandRef::new(
            &self.source.get().input.as_slice()[self.value_range.clone()],
            Limits::default().bytes,
        )
    }
    fn next_row(&mut self, ctx: &ShardContext) -> Result<Option<Row>> {
        if self.left == 0 {
            return Ok(None);
        }
        let value = &self.source.get().input.as_slice()[self.value_range.clone()];
        let length =
            u32::from_le_bytes(value[self.entry..self.entry + 4].try_into().unwrap()) as usize;
        let end = self.entry + 4 + length;
        let command = self.command()?;
        let entry = RecordRef::nested(
            command.command_type.entry_kind(),
            &value[self.entry + 4..end],
        )?;
        let limits = Limits::default();
        let row = match command.command_type {
            CommandType::TransactionTransition | CommandType::TransactionRetire => {
                let old = self
                    .transaction_slot
                    .and_then(|i| match &self.before.get().rows()[i] {
                        Row::Transaction(t) => Some(t),
                        _ => None,
                    });
                let next =
                    reducer::transaction_transition(command, entry, old.map(TransactionRow::view))?;
                if let Some(next) = next {
                    let identity = if let Some(old) = old {
                        old.identity.try_clone().map_err(|_| CodecError::Pressure)?
                    } else {
                        let KeyRef::TransactionState(id) = self.key()? else {
                            return Err(CodecError::Identity);
                        };
                        let count = ctx
                            .counts()
                            .budget(Count::Transactions)
                            .try_reserve(Capacity::new(0, 1))
                            .map_err(|_| CodecError::Pressure)?;
                        LeasedArc::try_new(
                            ctx.memory().pool(Pool::Coordinator),
                            TransactionIdentity {
                                id: self.source_slice(id)?,
                                _count: LeasedArc::try_new(
                                    ctx.memory().pool(Pool::Coordinator),
                                    count,
                                )
                                .map_err(|_| CodecError::Pressure)?,
                            },
                        )
                        .map_err(|_| CodecError::Pressure)?
                    };
                    let count = next.partitions()?.count;
                    let enrollment = if count == 0 {
                        None
                    } else if reducer::byte_field(entry, 2)? != 2 {
                        old.ok_or(CodecError::Identity)?
                            .enrollment
                            .as_ref()
                            .map(|e| e.try_clone().map_err(|_| CodecError::Pressure))
                            .transpose()?
                    } else {
                        let count = ctx
                            .counts()
                            .budget(Count::TransactionMembers)
                            .try_reserve(Capacity::new(0, u64::from(count)))
                            .map_err(|_| CodecError::Pressure)?;
                        let field = next
                            .0
                            .fields()
                            .find(|f| f.as_ref().is_ok_and(|f| f.id == 12))
                            .ok_or(CodecError::MissingField)??;
                        Some(
                            LeasedArc::try_new(
                                ctx.memory().pool(Pool::Coordinator),
                                Enrollment {
                                    keys: self.source_slice(field.bytes)?,
                                    _count: count,
                                },
                            )
                            .map_err(|_| CodecError::Pressure)?,
                        )
                    };
                    Row::Transaction(TransactionRow {
                        identity,
                        value: self.source_slice(next.0.field_bytes())?,
                        enrollment,
                    })
                } else {
                    self.entry = end;
                    self.left -= 1;
                    self.transaction_removed = true;
                    return Ok(None);
                }
            }
            CommandType::IssuedGeneration
            | CommandType::CompletedAssignment
            | CommandType::TerminalGroup => {
                let Effect::Group(group) = reducer::reduce(
                    command,
                    entry,
                    Before {
                        group: self.group_before(),
                        offset: None,
                        fence: None,
                    },
                    limits,
                )?
                else {
                    return Err(CodecError::Semantics);
                };
                Row::Group(self.owned_group(ctx, group)?)
            }
            CommandType::OffsetCommitVector | CommandType::OffsetExpiryVector => {
                let ValueRef::Uuid(topic) = entry.field(2, limits)? else {
                    return Err(CodecError::Semantics);
                };
                let ValueRef::I32(partition) = entry.field(3, limits)? else {
                    return Err(CodecError::Semantics);
                };
                let key = OffsetKey {
                    group: self.group.unwrap_or(self.next_group as u8),
                    topic,
                    partition,
                };
                let rows = self.before.get().rows();
                let start = rows.partition_point(|r| matches!(r, Row::Group(_)));
                let last = start + rows[start..].partition_point(|r| matches!(r, Row::Offset(_)));
                let old = rows[start..last]
                    .binary_search_by_key(&key, |r| match r {
                        Row::Offset(o) => o.identity.get().key,
                        _ => unreachable!(),
                    })
                    .ok()
                    .map(|i| match &rows[start + i] {
                        Row::Offset(o) => o,
                        _ => unreachable!(),
                    });
                let fences_end =
                    last + rows[last..].partition_point(|r| matches!(r, Row::Fence(_)));
                let fence = rows[last..fences_end]
                    .binary_search_by_key(&topic, |r| match r {
                        Row::Fence(f) => f.topic,
                        _ => unreachable!(),
                    })
                    .ok()
                    .map(|i| match &rows[last + i] {
                        Row::Fence(f) => f.fence,
                        _ => unreachable!(),
                    });
                let Effect::Offset { initial, value } = reducer::reduce(
                    command,
                    entry,
                    Before {
                        group: self.group_before(),
                        offset: old.map(|o| o.value.record(RecordKind::OffsetValue)),
                        fence,
                    },
                    limits,
                )?
                else {
                    return Err(CodecError::Semantics);
                };
                let identity = match old {
                    Some(o) => o.identity.try_clone().map_err(|_| CodecError::Pressure)?,
                    None => {
                        let count = ctx
                            .counts()
                            .budget(Count::Offsets)
                            .try_reserve(Capacity::new(0, 1))
                            .map_err(|_| CodecError::Pressure)?;
                        LeasedArc::try_new(
                            ctx.memory().pool(Pool::Coordinator),
                            OffsetIdentity {
                                key,
                                _count: LeasedArc::try_new(
                                    ctx.memory().pool(Pool::Coordinator),
                                    count,
                                )
                                .map_err(|_| CodecError::Pressure)?,
                            },
                        )
                        .map_err(|(_, _)| CodecError::Pressure)?
                    }
                };
                let owned = self.source_slice(value.field_bytes())?;
                if let Some(group) = initial {
                    self.new_group = Some(self.owned_group(ctx, group)?);
                    self.group = Some(key.group);
                }
                Row::Offset(OffsetRow {
                    identity,
                    value: owned,
                })
            }
            CommandType::TopicIncarnationFence => {
                let KeyRef::TopicFence(topic) = self.key()? else {
                    return Err(CodecError::Identity);
                };
                let rows = self.before.get().rows();
                let start = rows.partition_point(|r| matches!(r, Row::Group(_) | Row::Offset(_)));
                let fences_end =
                    start + rows[start..].partition_point(|r| matches!(r, Row::Fence(_)));
                let old = rows[start..fences_end]
                    .binary_search_by_key(&topic, |r| match r {
                        Row::Fence(f) => f.topic,
                        _ => unreachable!(),
                    })
                    .ok()
                    .map(|i| match &rows[start + i] {
                        Row::Fence(f) => f.fence,
                        _ => unreachable!(),
                    });
                let Effect::Fence(fence) = reducer::reduce(
                    command,
                    entry,
                    Before {
                        group: None,
                        offset: None,
                        fence: old,
                    },
                    limits,
                )?
                else {
                    return Err(CodecError::Semantics);
                };
                Row::Fence(FenceRow {
                    topic,
                    fence,
                    receipt: self.receipt.try_clone().map_err(|_| CodecError::Pressure)?,
                })
            }
        };
        self.entry = end;
        self.left -= 1;
        Ok(Some(row))
    }
    fn owned_group(&self, ctx: &ShardContext, group: Group<'_>) -> Result<GroupRow> {
        let identity = if let Some(slot) = self.group {
            match &self.before.get().rows().get(slot as usize) {
                Some(Row::Group(g)) => g.identity.try_clone().map_err(|_| CodecError::Pressure)?,
                _ => return Err(CodecError::Semantics),
            }
        } else {
            if self.next_group >= GROUPS {
                return Err(CodecError::Pressure);
            }
            let id = self.key()?.group().ok_or(CodecError::Identity)?;
            let count = ctx
                .counts()
                .budget(Count::Groups)
                .try_reserve(Capacity::new(0, 1))
                .map_err(|_| CodecError::Pressure)?;
            LeasedArc::try_new(
                ctx.memory().pool(Pool::Coordinator),
                GroupIdentity {
                    id: self.source_slice(id)?,
                    _count: LeasedArc::try_new(ctx.memory().pool(Pool::Coordinator), count)
                        .map_err(|_| CodecError::Pressure)?,
                },
            )
            .map_err(|(_, _)| CodecError::Pressure)?
        };
        let old = self
            .group
            .and_then(|slot| match self.before.get().rows().get(slot as usize) {
                Some(Row::Group(g)) => Some(g),
                _ => None,
            });
        let state = match group.state {
            GroupState::Initial {
                managed,
                operation,
                broker_time,
            } => State::Initial {
                managed,
                operation,
                time: broker_time,
            },
            GroupState::Record(r) => {
                let bytes = r.field_bytes();
                let base = self.source.get().input.as_slice().as_ptr() as usize;
                if (bytes.as_ptr() as usize) >= base
                    && (bytes.as_ptr() as usize) - base + bytes.len()
                        <= self.source.get().input.capacity()
                {
                    State::Record(self.source_slice(bytes)?)
                } else {
                    old.ok_or(CodecError::Identity)?.state.clone_pin()?
                }
            }
        };
        let count = group.state.members(Limits::default())? as u64;
        let same = old.is_some_and(|g| match (&g.state, &state) {
            (State::Record(a), State::Record(b)) => a.bytes().as_ptr() == b.bytes().as_ptr(),
            (State::Initial { .. }, State::Initial { .. }) => true,
            _ => false,
        });
        let members = if same {
            old.unwrap()
                .members
                .as_ref()
                .map(|m| m.try_clone().map_err(|_| CodecError::Pressure))
                .transpose()?
        } else if count > 0 {
            let credit = ctx
                .counts()
                .budget(Count::Members)
                .try_reserve(Capacity::new(0, count))
                .map_err(|_| CodecError::Pressure)?;
            Some(
                LeasedArc::try_new(ctx.memory().pool(Pool::Coordinator), credit)
                    .map_err(|(_, _)| CodecError::Pressure)?,
            )
        } else {
            None
        };
        Ok(GroupRow {
            identity,
            generation: group.generation,
            state,
            members,
        })
    }
    fn pause(mut self, turn: Turn) -> Step {
        self.work.observe(turn);
        Step::Pending(self)
    }
    pub(crate) fn step(mut self, ctx: &ShardContext) -> Result<Step> {
        let mut turn = Turn::default();
        if matches!(self.phase, Phase::GroupLookup) {
            assert!(turn.reserve(2, 0));
            self.work.lookup_references += 2;
            let source = self.source.try_clone().map_err(|_| CodecError::Pressure)?;
            let key = KeyRef::decode(
                &source.get().input.as_slice()[self.key_range.clone()],
                Limits::default(),
            )?;
            if let Some(id) = key.group() {
                while self.next_group < self.before.get().rows().len() {
                    let Row::Group(group) = &self.before.get().rows()[self.next_group] else {
                        break;
                    };
                    if turn.cells == CELLS {
                        return Ok(self.pause(turn));
                    }
                    let old = group.identity.get().id.bytes();
                    let mut mismatch = old.len() != id.len();
                    if !mismatch {
                        while self.compared < id.len() && turn.bytes + 2 <= 65536 {
                            turn.bytes += 2;
                            self.work.comparison_bytes += 2;
                            if old[self.compared] != id[self.compared] {
                                mismatch = true;
                                break;
                            }
                            self.compared += 1;
                        }
                        if !mismatch && self.compared == id.len() {
                            self.group = Some(self.next_group as u8);
                            break;
                        }
                        if !mismatch {
                            return Ok(self.pause(turn));
                        }
                    }
                    self.next_group += 1;
                    self.compared = 0;
                    turn.cells += 1;
                }
            }
            if let KeyRef::TransactionState(id) = key {
                let rows = self.before.get().rows();
                let start = rows.partition_point(|r| !matches!(r, Row::Transaction(_)));
                self.next_group = self.next_group.max(start);
                while self.next_group < rows.len() {
                    let Row::Transaction(row) = &rows[self.next_group] else {
                        return Err(CodecError::Semantics);
                    };
                    if !turn.reserve(2, 65534) {
                        return Ok(self.pause(turn));
                    }
                    self.work.comparison_bytes += 65534;
                    if row.identity.get().id.bytes() == id {
                        self.transaction_slot = Some(self.next_group);
                        break;
                    }
                    self.next_group += 1;
                }
            }
            self.phase = Phase::Merge;
            // Never combine a maximum long-key scan with terminal reduction.
            return Ok(self.pause(turn));
        }
        loop {
            if self.work.reductions > 65536
                || self.work.old_rows > MAX_ROWS
                || self.work.output_rows > MAX_ROWS
                || self.work.references > 1583640
                || self.work.comparison_bytes > 8453886
            {
                return Err(CodecError::Pressure);
            }
            if self.next.is_none() && self.left > 0 {
                if matches!(
                    self.command()?.command_type,
                    CommandType::TransactionTransition | CommandType::TransactionRetire
                ) && !self.transaction_checked
                {
                    if !turn.reserve(16, 65536) {
                        return Ok(self.pause(turn));
                    }
                    let command = self.command()?;
                    let entry = command.entries().next().ok_or(CodecError::MissingField)??;
                    let old =
                        self.transaction_slot
                            .and_then(|i| match &self.before.get().rows()[i] {
                                Row::Transaction(t) => Some(t.view()),
                                _ => None,
                            });
                    let next = reducer::transaction_transition(command, entry, old)?;
                    let mut positions = self.transaction_positions;
                    let done = match next {
                        None => true,
                        Some(next) => reducer::transaction_members_step(
                            reducer::byte_field(entry, 2)?,
                            old,
                            next,
                            &mut positions,
                        )?,
                    };
                    self.transaction_positions = positions;
                    self.transaction_checked = done;
                    self.work.references += 16;
                    self.work.descriptor_allowance += 512;
                    self.work.decode_allowance += 128;
                    self.work.schema_allowance += 2048;
                    if !done {
                        return Ok(self.pause(turn));
                    }
                }
                let terminal = self.command()?.command_type == CommandType::TerminalGroup;
                let variable = if terminal { 65534 } else { 0 };
                if !turn.reserve(16, 768 + 4096 + variable) {
                    return Ok(self.pause(turn));
                }
                self.work.reductions += 1;
                self.work.references += 16;
                self.work.descriptor_allowance += 64;
                self.work.decode_allowance += 16;
                self.work.schema_allowance += 1024;
                self.work.fixed_source_allowance += 768;
                self.work.metadata_allowance += 4096;
                self.work.comparison_bytes += variable;
                self.next = self.next_row(ctx)?;
                continue;
            }
            if !self.new_group_inserted
                && let Some(group) = &self.new_group
            {
                let groups = self
                    .before
                    .get()
                    .rows()
                    .partition_point(|r| matches!(r, Row::Group(_)));
                if self.old == groups {
                    let bytes = 2 * size_of::<Row>();
                    if !turn.reserve(8, bytes) {
                        return Ok(self.pause(turn));
                    }
                    self.builder
                        .as_mut()
                        .unwrap()
                        .push(Row::Group(group.clone_pin()?))?;
                    self.new_group_inserted = true;
                    self.work.output_rows += 1;
                    self.work.references += 8;
                    self.work.copy_bytes += bytes;
                    continue;
                }
            }
            let old = self.before.get().rows().get(self.old);
            if self.transaction_removed && self.transaction_slot == Some(self.old) {
                if !turn.reserve(0, 0) {
                    return Ok(self.pause(turn));
                }
                self.old += 1;
                self.work.old_rows += 1;
                self.transaction_removed = false;
                continue;
            }
            if matches!(
                (old, self.next.as_ref()),
                (Some(Row::Transaction(_)), Some(Row::Transaction(_)))
            ) {
                if turn.cells != 0 {
                    return Ok(self.pause(turn));
                }
                if !turn.reserve(0, 65534) {
                    return Ok(self.pause(turn));
                }
                self.work.comparison_bytes += 65534;
            }
            let order = match (old, self.next.as_ref()) {
                (None, None) => {
                    if !turn.reserve(16, 8192) {
                        return Ok(self.pause(turn));
                    }
                    self.work.finalization_references = 16;
                    self.work.references += 16;
                    self.work.metadata_allowance += 8192;
                    self.work.observe(turn);
                    let previous = self.before.get().version;
                    let builder = self.builder.take().unwrap();
                    return Ok(Step::Ready(Candidate {
                        root: builder.finish(
                            self.version,
                            self.work,
                            ctx.memory().pool(Pool::Coordinator),
                        )?,
                        previous,
                        receipt: self.receipt.try_clone().map_err(|_| CodecError::Pressure)?,
                    }));
                }
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(a), Some(b)) => {
                    compare(a, b, self.group.unwrap_or(self.next_group as u8), self.old)
                }
            };
            let refs = if order == std::cmp::Ordering::Less {
                8
            } else {
                0
            };
            let bytes = 2 * size_of::<Row>();
            if !turn.reserve(refs, bytes) {
                return Ok(self.pause(turn));
            }
            let row = match order {
                std::cmp::Ordering::Less => {
                    let row = old.unwrap().clone_pin()?;
                    self.old += 1;
                    self.work.old_rows += 1;
                    row
                }
                std::cmp::Ordering::Equal => {
                    self.old += 1;
                    self.work.old_rows += 1;
                    self.next.take().unwrap()
                }
                std::cmp::Ordering::Greater => self.next.take().unwrap(),
            };
            self.builder.as_mut().unwrap().push(row)?;
            self.work.output_rows += 1;
            self.work.references += refs;
            self.work.copy_bytes += bytes;
        }
    }
}
fn compare(a: &Row, b: &Row, group: u8, old: usize) -> std::cmp::Ordering {
    match (a, b) {
        (Row::Group(_), Row::Group(_)) => old.cmp(&(group as usize)),
        (Row::Group(_), _) => std::cmp::Ordering::Less,
        (_, Row::Group(_)) => std::cmp::Ordering::Greater,
        (Row::Offset(a), Row::Offset(b)) => a.identity.get().key.cmp(&b.identity.get().key),
        (Row::Offset(_), Row::Fence(_)) => std::cmp::Ordering::Less,
        (Row::Fence(_), Row::Offset(_)) => std::cmp::Ordering::Greater,
        (Row::Fence(a), Row::Fence(b)) => a.topic.cmp(&b.topic),
        (Row::Transaction(a), Row::Transaction(b)) => {
            let a = a.identity.get().id.bytes();
            let b = b.identity.get().id.bytes();
            (a.len() as u32)
                .to_le_bytes()
                .cmp(&(b.len() as u32).to_le_bytes())
                .then_with(|| a.cmp(b))
        }
        (Row::Transaction(_), _) => std::cmp::Ordering::Greater,
        (_, Row::Transaction(_)) => std::cmp::Ordering::Less,
    }
}

#[cfg(test)]
impl CommittedState {
    /// Qualification-only complete raw view, including offsets masked by fences.
    /// Text allocation is fixture observation, never a production query path.
    pub(crate) fn fixture_source_allocations(&self) -> Vec<usize> {
        let mut sources = Vec::new();
        for row in self.root.get().rows() {
            match row {
                Row::Group(group) => {
                    sources.push(
                        group
                            .identity
                            .get()
                            .id
                            .source
                            .get()
                            .input
                            .as_slice()
                            .as_ptr() as usize,
                    );
                    if let State::Record(value) = &group.state {
                        sources.push(value.source.get().input.as_slice().as_ptr() as usize);
                    }
                }
                Row::Offset(offset) => {
                    sources.push(offset.value.source.get().input.as_slice().as_ptr() as usize)
                }
                Row::Fence(_) => (),
                Row::Transaction(t) => {
                    sources
                        .push(t.identity.get().id.source.get().input.as_slice().as_ptr() as usize);
                    sources.push(t.value.source.get().input.as_slice().as_ptr() as usize);
                }
            }
        }
        sources.sort_unstable();
        sources.dedup();
        sources
    }
    pub(crate) fn fixture_observation(&self) -> String {
        use std::fmt::Write;
        fn hex(bytes: &[u8]) -> String {
            bytes.iter().map(|b| format!("{b:02x}")).collect()
        }
        let mut out = format!("V {}\n", self.version());
        for row in self.root.get().rows() {
            match row {
                Row::Transaction(t) => {
                    writeln!(
                        out,
                        "T {} {}",
                        hex(t.identity.get().id.bytes()),
                        hex(t.value.bytes())
                    )
                    .unwrap();
                }
                Row::Group(g) => {
                    let id = hex(g.identity.get().id.bytes());
                    let v = g.generation;
                    writeln!(
                        out,
                        "G {id:?} {} {} {} {} {} {}",
                        v.issued,
                        v.completed,
                        v.status,
                        v.timeout_ms,
                        hex(&v.operation),
                        v.broker_time
                    )
                    .unwrap();
                    match g.state.view() {
                        GroupState::Initial {
                            managed,
                            operation,
                            broker_time,
                        } => {
                            writeln!(
                                out,
                                "I {id:?} {} {} {broker_time}",
                                u8::from(managed),
                                hex(&operation)
                            )
                            .unwrap();
                        }
                        GroupState::Record(record) => {
                            writeln!(out, "S {id:?} {}", hex(record.field_bytes())).unwrap();
                        }
                    }
                }
                Row::Offset(o) => {
                    let key = o.identity.get().key;
                    let (group, _) = self.group(key.group).unwrap();
                    writeln!(
                        out,
                        "O {:?} {} {} {}",
                        hex(group),
                        hex(&key.topic),
                        key.partition,
                        hex(o.value.record(RecordKind::OffsetValue).field_bytes())
                    )
                    .unwrap();
                }
                Row::Fence(f) => {
                    let v = f.fence;
                    let c = f.receipt.get().position.get().unwrap();
                    writeln!(
                        out,
                        "F {} {} {} {} {} {} {} {} {} {}",
                        hex(&f.topic),
                        hex(&v.operation),
                        v.version,
                        v.delete_revision,
                        v.broker_time,
                        u8::from(v.cleanup_complete),
                        c.source_generation,
                        c.group_sequence,
                        c.seal_end,
                        c.command_offset
                    )
                    .unwrap();
                    writeln!(out, "C {} {}", hex(&f.topic), c.seal_c).unwrap();
                }
            }
        }
        out
    }
}
