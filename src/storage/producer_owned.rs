//! Fixed-capacity producer table, not an allocator or checkpoint authority.
use super::reducer::{PreparedEffect, ProducerEntry, ProducerState, ReducerError};
use crate::{
    resources::{Budget, Capacity, Lease, Pool},
    runtime::{OwnerToken, ShardContext, WorkerError},
    shared::LeasedArc,
};
use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    mem::size_of,
    task::{Poll, Waker},
};
type Result<T> = std::result::Result<T, ReducerError>;
struct Slot {
    generation: u64,
    tombstone: bool,
    pid: i64,
    entry: Option<Box<ProducerEntry>>,
}
impl Slot {
    fn empty() -> Self {
        Self {
            generation: 0,
            tombstone: false,
            pid: -1,
            entry: None,
        }
    }
}
const RETIRE_CELL_BYTES: usize = size_of::<Slot>() + size_of::<ProducerEntry>();
const RETIRE_CELLS: usize = if 65_536 / RETIRE_CELL_BYTES < 128 {
    65_536 / RETIRE_CELL_BYTES
} else {
    128
};
const _: () = assert!(RETIRE_CELLS > 0);
struct Backing {
    slots: Vec<Slot>,
    _credit: Lease,
}
struct Control {
    owner: OwnerToken,
    closed: Cell<bool>,
    pending: Cell<bool>,
    capture: Cell<bool>,
    finished: Cell<bool>,
    retired: RefCell<Option<Backing>>,
    waiter: RefCell<Option<Waker>>,
}
impl Control {
    fn retire(&self, backing: Option<Backing>) {
        *self.retired.borrow_mut() = backing;
        self.finished.set(true);
        if let Some(w) = self.waiter.borrow_mut().take() {
            w.wake();
        }
    }
}
async fn retire(control: LeasedArc<Control>) -> std::result::Result<(), WorkerError> {
    let backing = poll_fn(|cx| {
        if control.get().finished.get() {
            Poll::Ready(control.get().retired.borrow_mut().take())
        } else {
            *control.get().waiter.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await;
    if let Some(mut b) = backing {
        while !b.slots.is_empty() {
            for _ in 0..RETIRE_CELLS {
                if b.slots.pop().is_none() {
                    break;
                }
            }
            if !b.slots.is_empty() {
                let mut yielded = false;
                poll_fn(|cx| {
                    if yielded {
                        Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await;
            }
        }
        drop(b);
    }
    Ok(())
}
pub struct OwnedProducerTable {
    ctx: ShardContext,
    control: LeasedArc<Control>,
    backing: Option<Backing>,
    producers: Budget,
    operations: Budget,
    version: u64,
    len: usize,
}
pub struct ProducerInitializer {
    table: Option<OwnedProducerTable>,
    capacity: usize,
}
struct Pin {
    control: LeasedArc<Control>,
    _credit: Lease,
}
pub struct ProducerKey {
    pin: Pin,
    index: usize,
    generation: u64,
    pid: i64,
}
pub struct ProducerVacancy {
    pin: Pin,
    index: usize,
    generation: u64,
    pid: i64,
    version: u64,
}
pub struct ProducerLookup {
    pin: Pin,
    pid: i64,
    version: u64,
    next: usize,
    visited: usize,
    vacancy: Option<usize>,
}
pub enum LookupStep {
    Pending(ProducerLookup),
    Found(ProducerKey),
    Vacant(ProducerVacancy),
}
struct Reservation {
    vacancy: ProducerVacancy,
    entry: Box<ProducerEntry>,
    _credit: Lease,
}
/// Not a live table row. Drop refunds its exact reservation and never inserts.
pub struct PreparedProducer {
    reservation: Option<Reservation>,
}
impl PreparedProducer {
    pub fn entry_mut(&mut self) -> &mut ProducerEntry {
        &mut self.reservation.as_mut().unwrap().entry
    }
}
impl Drop for PreparedProducer {
    fn drop(&mut self) {
        if let Some(r) = &self.reservation {
            r.vacancy.pin.control.get().pending.set(false);
        }
    }
}
impl ProducerKey {
    pub fn producer_id(&self) -> i64 {
        self.pid
    }
    pub fn try_clone(&self, ctx: &ShardContext) -> Result<Self> {
        ctx.validate(&ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        Ok(Self {
            pin: pin(ctx, &self.pin.control)?,
            index: self.index,
            generation: self.generation,
            pid: self.pid,
        })
    }
}
fn pin(ctx: &ShardContext, control: &LeasedArc<Control>) -> Result<Pin> {
    ctx.validate(&control.get().owner)
        .map_err(|_| ReducerError::Owner)?;
    if control.get().closed.get() {
        return Err(ReducerError::Offline);
    }
    let bytes = size_of::<ProducerLookup>()
        .max(size_of::<ProducerKey>())
        .max(size_of::<ProducerVacancy>())
        .max(size_of::<LookupStep>());
    let credit = ctx
        .memory()
        .pool(Pool::Producer)
        .try_reserve(Capacity::new(bytes as u64, 1))
        .map_err(|_| ReducerError::Pressure)?;
    let control = control.try_clone().map_err(|_| ReducerError::Pressure)?;
    Ok(Pin {
        control,
        _credit: credit,
    })
}
impl OwnedProducerTable {
    pub fn prepare(ctx: &ShardContext, operations: Budget) -> Result<ProducerInitializer> {
        ctx.validate(&ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if operations.limit().items > ctx.config().raw().limits.partition_operations {
            return Err(ReducerError::Invalid);
        }
        let limit = ctx.config().raw().limits.producers_per_partition;
        let capacity = usize::try_from(limit)
            .ok()
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_next_power_of_two())
            .ok_or(ReducerError::Overflow)?;
        let bytes = size_of::<Slot>()
            .checked_mul(capacity)
            .and_then(|n| n.checked_add(size_of::<Self>()))
            .and_then(|n| n.checked_add(size_of::<ProducerInitializer>()))
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(ReducerError::Overflow)?;
        let backing = ctx
            .memory()
            .pool(Pool::Producer)
            .try_reserve(Capacity::new(bytes, 1))
            .map_err(|_| ReducerError::Pressure)?;
        let control = LeasedArc::try_new(
            ctx.memory().pool(Pool::Producer),
            Control {
                owner: ctx.token(),
                closed: Cell::new(false),
                pending: Cell::new(false),
                capture: Cell::new(false),
                finished: Cell::new(false),
                retired: RefCell::new(None),
                waiter: RefCell::new(None),
            },
        )
        .map_err(|_| ReducerError::Pressure)?;
        let future = retire(control.try_clone().map_err(|_| ReducerError::Pressure)?);
        let permit = ctx
            .reserve_task(size_of_val(&future))
            .map_err(|_| ReducerError::Pressure)?;
        permit.launch(future).map_err(|_| ReducerError::Pressure)?;
        let producers =
            match Budget::try_new(ctx.memory().pool(Pool::Producer), Capacity::new(0, limit)) {
                Ok(p) => p,
                Err(_) => {
                    control.get().retire(None);
                    return Err(ReducerError::Pressure);
                }
            };
        let (slots, backing) = match crate::buffer::try_fixed_slots(capacity, backing) {
            Ok(backing) => backing,
            Err((_credit, _error)) => {
                control.get().retire(None);
                return Err(ReducerError::Pressure);
            }
        };
        Ok(ProducerInitializer {
            table: Some(Self {
                ctx: ctx.clone(),
                control,
                backing: Some(Backing {
                    slots,
                    _credit: backing,
                }),
                producers,
                operations,
                version: 0,
                len: 0,
            }),
            capacity,
        })
    }
    fn owner(&self) -> Result<()> {
        self.ctx
            .validate_assignment(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if self.control.get().closed.get() {
            return Err(ReducerError::Offline);
        }
        Ok(())
    }
    fn exact(&self, pin: &Pin) -> bool {
        std::ptr::eq(self.control.get(), pin.control.get())
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn begin_lookup(&self, pid: i64) -> Result<ProducerLookup> {
        self.owner()?;
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if pid < 0 {
            return Err(ReducerError::Invalid);
        }
        let next = (pid as u64 as usize) & (self.backing.as_ref().unwrap().slots.len() - 1);
        Ok(ProducerLookup {
            pin: pin(&self.ctx, &self.control)?,
            pid,
            version: self.version,
            next,
            visited: 0,
            vacancy: None,
        })
    }
    #[allow(clippy::result_large_err)]
    pub fn step_lookup(
        &self,
        mut cursor: ProducerLookup,
        max_cells: usize,
    ) -> std::result::Result<LookupStep, (ProducerLookup, ReducerError)> {
        if let Err(e) = self.owner() {
            return Err((cursor, e));
        }
        if !self.exact(&cursor.pin) || cursor.version != self.version {
            return Err((cursor, ReducerError::Stale));
        }
        if max_cells == 0 {
            return Err((cursor, ReducerError::Invalid));
        }
        let slots = &self.backing.as_ref().unwrap().slots;
        for _ in 0..max_cells.min(128) {
            let i = cursor.next;
            let s = &slots[i];
            cursor.visited += 1;
            cursor.next = (i + 1) & (slots.len() - 1);
            if s.entry.is_some() && s.pid == cursor.pid {
                return Ok(LookupStep::Found(ProducerKey {
                    pin: cursor.pin,
                    index: i,
                    generation: s.generation,
                    pid: cursor.pid,
                }));
            }
            if s.entry.is_none() {
                cursor.vacancy.get_or_insert(i);
                if !s.tombstone {
                    let v = cursor.vacancy.unwrap();
                    return Ok(LookupStep::Vacant(ProducerVacancy {
                        pin: cursor.pin,
                        index: v,
                        generation: slots[v].generation,
                        pid: cursor.pid,
                        version: cursor.version,
                    }));
                }
            }
            if cursor.visited == slots.len() {
                if let Some(v) = cursor.vacancy {
                    return Ok(LookupStep::Vacant(ProducerVacancy {
                        pin: cursor.pin,
                        index: v,
                        generation: slots[v].generation,
                        pid: cursor.pid,
                        version: cursor.version,
                    }));
                }
                return Err((cursor, ReducerError::Pressure));
            }
        }
        Ok(LookupStep::Pending(cursor))
    }
    /// Restore a qualified committed replay row before exposing an actor.
    pub(super) async fn restore_replayed(&mut self, pid: i64, state: ProducerState) -> Result<()> {
        let mut lookup = self.begin_lookup(pid)?;
        let vacancy = loop {
            match self.step_lookup(lookup, 128).map_err(|(_, e)| e)? {
                LookupStep::Pending(next) => {
                    lookup = next;
                    super::source_replay::turn().await;
                }
                LookupStep::Vacant(v) => break v,
                LookupStep::Found(_) => return Err(ReducerError::Invalid),
            }
        };
        let entry = ProducerEntry::new(
            &self.ctx,
            &self.producers,
            &self.operations,
            pid,
            Some(state),
        )?;
        let slot = &mut self.backing.as_mut().unwrap().slots[vacancy.index];
        if slot.entry.is_some() || vacancy.version != self.version {
            return Err(ReducerError::Stale);
        }
        slot.pid = pid;
        slot.entry = Some(Box::new(entry));
        self.version = self.version.checked_add(1).ok_or(ReducerError::Overflow)?;
        self.len += 1;
        Ok(())
    }
    pub fn get_mut(&mut self, key: &ProducerKey) -> Result<&mut ProducerEntry> {
        self.owner()?;
        if self.control.get().capture.get() {
            return Err(ReducerError::Busy);
        }
        if !self.exact(&key.pin) {
            return Err(ReducerError::Stale);
        }
        let s = &mut self.backing.as_mut().unwrap().slots[key.index];
        if s.generation != key.generation || s.pid != key.pid {
            return Err(ReducerError::Stale);
        }
        let entry = s.entry.as_deref_mut().ok_or(ReducerError::Stale)?;
        if entry.producer_id() != key.pid {
            return Err(ReducerError::Stale);
        }
        Ok(entry)
    }
    #[allow(clippy::result_large_err)]
    pub fn reserve_absent(
        &mut self,
        v: ProducerVacancy,
    ) -> std::result::Result<PreparedProducer, (ProducerVacancy, ReducerError)> {
        if let Err(e) = self.owner() {
            return Err((v, e));
        }
        if self.ctx.validate(&self.ctx.token()).is_err() {
            return Err((v, ReducerError::Owner));
        }
        if !self.exact(&v.pin) || v.version != self.version {
            return Err((v, ReducerError::Stale));
        }
        if self.control.get().pending.get() || self.control.get().capture.get() {
            return Err((v, ReducerError::Busy));
        }
        if self.len as u64 >= self.producers.limit().items {
            return Err((v, ReducerError::Pressure));
        }
        if self.version.checked_add(1).is_none() {
            return Err((v, ReducerError::Overflow));
        }
        let s = &self.backing.as_ref().unwrap().slots[v.index];
        if s.entry.is_some() || s.generation != v.generation {
            return Err((v, ReducerError::Stale));
        }
        let credit = match self
            .ctx
            .memory()
            .pool(Pool::Producer)
            .try_reserve(Capacity::new(
                size_of::<PreparedProducer>() as u64 + size_of::<Reservation>() as u64,
                1,
            )) {
            Ok(c) => c,
            Err(_) => return Err((v, ReducerError::Pressure)),
        };
        let entry =
            match ProducerEntry::new(&self.ctx, &self.producers, &self.operations, v.pid, None) {
                Ok(e) => e,
                Err(e) => return Err((v, e)),
            };
        self.control.get().pending.set(true);
        Ok(PreparedProducer {
            reservation: Some(Reservation {
                vacancy: v,
                entry: Box::new(entry),
                _credit: credit,
            }),
        })
    }
    #[allow(clippy::result_large_err)]
    pub fn install(
        &mut self,
        mut prepared: PreparedProducer,
        effect: PreparedEffect,
    ) -> std::result::Result<
        (ProducerKey, PreparedEffect),
        (PreparedProducer, PreparedEffect, ReducerError),
    > {
        if let Err(e) = self.owner() {
            return Err((prepared, effect, e));
        }
        if self.control.get().capture.get() {
            return Err((prepared, effect, ReducerError::Busy));
        }
        let r = prepared.reservation.as_ref().unwrap();
        let v = &r.vacancy;
        if !self.exact(&v.pin)
            || v.version != self.version
            || !self.control.get().pending.get()
            || r.entry.producer_id() != v.pid
            || r.entry.committed().is_some()
            || r.entry.pending() != 1
            || effect.ordinal() != 1
            || !r.entry.owns_prepared_effect(&effect)
        {
            return Err((prepared, effect, ReducerError::Stale));
        }
        let r = prepared.reservation.take().unwrap();
        let s = &mut self.backing.as_mut().unwrap().slots[r.vacancy.index];
        s.pid = r.vacancy.pid;
        s.entry = Some(r.entry);
        self.version += 1;
        self.len += 1;
        self.control.get().pending.set(false);
        Ok((
            ProducerKey {
                pin: r.vacancy.pin,
                index: r.vacancy.index,
                generation: r.vacancy.generation,
                pid: r.vacancy.pid,
            },
            effect,
        ))
    }
    /// Owner-local periodic cursor: at most eight physical cells, without a
    /// snapshot or allocation proportional to producer count. Mutations between
    /// turns are safe: each candidate is checked against its current slot.
    pub(super) fn scan_expiry(
        &self,
        next: &mut usize,
        broker_time: i64,
        idle_ms: u64,
    ) -> Result<Option<(ProducerKey, ProducerState)>> {
        self.owner()?;
        if self.control.get().pending.get() || self.control.get().capture.get() {
            return Err(ReducerError::Busy);
        }
        let slots = &self.backing.as_ref().unwrap().slots;
        for _ in 0..8 {
            if *next >= slots.len() {
                break;
            }
            let index = *next;
            *next += 1;
            let slot = &slots[index];
            let Some(entry) = &slot.entry else { continue };
            if entry.is_offline() {
                return Err(ReducerError::Offline);
            }
            if entry.pending() != 0 {
                continue;
            }
            let Some(state) = entry.committed() else {
                continue;
            };
            let Some(elapsed) = broker_time.checked_sub(state.last_broker_time) else {
                continue;
            };
            if elapsed < 0 || (elapsed as u64) < idle_ms {
                continue;
            }
            // Removal must remain infallible after the seal commits.
            slot.generation
                .checked_add(1)
                .ok_or(ReducerError::Overflow)?;
            self.version.checked_add(1).ok_or(ReducerError::Overflow)?;
            return Ok(Some((
                ProducerKey {
                    pin: pin(&self.ctx, &self.control)?,
                    index,
                    generation: slot.generation,
                    pid: slot.pid,
                },
                state,
            )));
        }
        Ok(None)
    }
    pub fn remove_expired(&mut self, key: &ProducerKey) -> Result<()> {
        self.owner()?;
        if self.control.get().pending.get() || self.control.get().capture.get() {
            return Err(ReducerError::Busy);
        }
        if !self.exact(&key.pin) {
            return Err(ReducerError::Stale);
        }
        let s = &mut self.backing.as_mut().unwrap().slots[key.index];
        if s.generation != key.generation || s.pid != key.pid {
            return Err(ReducerError::Stale);
        }
        let e = s.entry.as_ref().ok_or(ReducerError::Stale)?;
        if e.producer_id() != key.pid {
            return Err(ReducerError::Stale);
        }
        if e.pending() != 0 || e.committed().is_some() || e.projected().is_some() || e.is_offline()
        {
            return Err(ReducerError::Busy);
        }
        let generation = s.generation.checked_add(1).ok_or(ReducerError::Overflow)?;
        let version = self.version.checked_add(1).ok_or(ReducerError::Overflow)?;
        s.entry = None;
        s.pid = -1;
        s.tombstone = true;
        s.generation = generation;
        self.version = version;
        self.len -= 1;
        Ok(())
    }
}
impl Drop for OwnedProducerTable {
    fn drop(&mut self) {
        self.control.get().closed.set(true);
        self.control.get().retire(self.backing.take());
    }
}
impl ProducerInitializer {
    pub fn step(&mut self, max_cells: usize) -> Result<bool> {
        let t = self.table.as_mut().unwrap();
        t.owner()?;
        if max_cells == 0 {
            return Err(ReducerError::Invalid);
        }
        let slots = &mut t.backing.as_mut().unwrap().slots;
        for _ in 0..max_cells.min(128) {
            if slots.len() == self.capacity {
                break;
            }
            slots.push(Slot::empty());
        }
        Ok(slots.len() == self.capacity)
    }
    #[allow(clippy::result_large_err)]
    pub fn finish(mut self) -> std::result::Result<OwnedProducerTable, (Self, ReducerError)> {
        let t = self.table.as_ref().unwrap();
        if t.backing.as_ref().unwrap().slots.len() != self.capacity {
            return Err((self, ReducerError::Busy));
        }
        if let Err(e) = t.owner() {
            return Err((self, e));
        }
        Ok(self.table.take().unwrap())
    }
}
/// Funded alias and representation only; preparation never freezes live updates.
pub struct ProducerCapturePermit {
    control: LeasedArc<Control>,
    _credit: Lease,
}
/// Linear mutation exclusion, activated by the canonical owner after its barrier.
/// Contains no borrow of the live table and never travels to CPU workers.
pub struct ProducerCaptureCursor {
    permit: ProducerCapturePermit,
    version: u64,
    slots: usize,
    max_rows: usize,
    visited: usize,
    written: usize,
    retries: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerCaptureSummary {
    pub slots_visited: usize,
    pub rows: usize,
    pub retries: usize,
}
impl OwnedProducerTable {
    pub fn capture_row_capacity(&self) -> usize {
        self.len
    }
    pub fn capture_slot_capacity(&self) -> usize {
        self.backing.as_ref().unwrap().slots.len()
    }
    pub fn preclaim_committed_capture(&self) -> Result<ProducerCapturePermit> {
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        self.owner()?;
        let credit = self
            .ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<ProducerCapturePermit>() + size_of::<ProducerCaptureCursor>()) as u64,
                1,
            ))
            .map_err(|_| ReducerError::Pressure)?;
        let control = self
            .control
            .try_clone()
            .map_err(|_| ReducerError::Pressure)?;
        Ok(ProducerCapturePermit {
            control,
            _credit: credit,
        })
    }
    #[allow(clippy::result_large_err)]
    pub fn begin_committed_capture(
        &self,
        permit: ProducerCapturePermit,
    ) -> std::result::Result<ProducerCaptureCursor, (ProducerCapturePermit, ReducerError)> {
        if let Err(e) = self.owner() {
            return Err((permit, e));
        }
        if !std::ptr::eq(self.control.get(), permit.control.get()) {
            return Err((permit, ReducerError::Stale));
        }
        if self.control.get().capture.get() || self.control.get().pending.get() {
            return Err((permit, ReducerError::Busy));
        }
        self.control.get().capture.set(true);
        Ok(ProducerCaptureCursor {
            permit,
            version: self.version,
            slots: self.capture_slot_capacity(),
            max_rows: self.len,
            visited: 0,
            written: 0,
            retries: 0,
        })
    }
}
impl ProducerCaptureCursor {
    pub fn summary(&self) -> ProducerCaptureSummary {
        ProducerCaptureSummary {
            slots_visited: self.visited,
            rows: self.written,
            retries: self.retries,
        }
    }
    /// Charges sixteen conservative cell visits per actual slot, including
    /// source/entry/state, two five-retry traversals and destination. Output backing
    /// must already hold the captured row ceiling; push never reallocates.
    pub fn step(
        &mut self,
        table: &OwnedProducerTable,
        output: &mut impl crate::codec::storage_encode::CaptureSink<ProducerState>,
        max_cells: usize,
    ) -> Result<bool> {
        self.step_mapped(table, output, max_cells, |state| state)
    }
    pub fn step_encoded(
        &mut self,
        table: &OwnedProducerTable,
        output: &mut impl crate::codec::storage_encode::CaptureSink<
            crate::codec::storage_encode::OwnedProducer,
        >,
        max_cells: usize,
    ) -> Result<bool> {
        self.step_mapped(table, output, max_cells, |state| {
            let zero = crate::codec::state::RetryRange {
                first_sequence: 0,
                last_sequence: 0,
                base: 0,
                last: 0,
                max_timestamp: 0,
            };
            let mut retries = [zero; 5];
            let mut retry_count = 0;
            for r in state.ranges() {
                retries[retry_count] = r;
                retry_count += 1;
            }
            crate::codec::storage_encode::OwnedProducer {
                producer_id: state.producer_id,
                epoch: state.epoch,
                next_sequence: state.next_sequence,
                last_broker_time: state.last_broker_time,
                activity_revision: state.activity_revision,
                retries,
                retry_count,
            }
        })
    }
    fn step_mapped<T>(
        &mut self,
        table: &OwnedProducerTable,
        output: &mut impl crate::codec::storage_encode::CaptureSink<T>,
        max_cells: usize,
        map: impl Fn(ProducerState) -> T,
    ) -> Result<bool> {
        table.owner()?;
        if !std::ptr::eq(table.control.get(), self.permit.control.get())
            || table.version != self.version
            || !table.control.get().capture.get()
            || table.capture_slot_capacity() != self.slots
        {
            return Err(ReducerError::Stale);
        }
        if max_cells == 0 || output.len() != self.written || output.capacity() < self.max_rows {
            return Err(ReducerError::Invalid);
        }
        const CELL_BYTES: usize = size_of::<Slot>()
            + size_of::<ProducerState>()
            + 5 * size_of::<crate::codec::state::RetryRange>();
        let quantum = (max_cells.min(128) / 16).min(65_536 / CELL_BYTES);
        if quantum == 0 {
            return Err(ReducerError::Invalid);
        }
        for _ in 0..quantum {
            if self.visited == self.slots {
                break;
            }
            let slot = &table.backing.as_ref().unwrap().slots[self.visited];
            if let Some(entry) = &slot.entry {
                if entry.is_offline() {
                    return Err(ReducerError::Offline);
                }
                if entry.producer_id() != slot.pid {
                    return Err(ReducerError::Stale);
                }
                if let Some(state) = entry.committed() {
                    if state.producer_id != slot.pid || self.written == self.max_rows {
                        return Err(ReducerError::Stale);
                    }
                    self.retries = self
                        .retries
                        .checked_add(state.ranges().count())
                        .ok_or(ReducerError::Overflow)?;
                    output
                        .push_cell(map(state))
                        .map_err(|_| ReducerError::Pressure)?;
                    self.written += 1;
                }
            }
            self.visited += 1;
        }
        Ok(self.visited == self.slots)
    }
    #[allow(clippy::result_large_err)]
    pub fn finish(self) -> std::result::Result<ProducerCaptureSummary, (Self, ReducerError)> {
        if self.visited != self.slots {
            return Err((self, ReducerError::Busy));
        }
        Ok(self.summary())
    }
}
impl Drop for ProducerCaptureCursor {
    fn drop(&mut self) {
        self.permit.control.get().capture.set(false);
    }
}
#[cfg(test)]
mod tests;
