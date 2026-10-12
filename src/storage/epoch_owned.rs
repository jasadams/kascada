//! Owned epoch projection and precharged pending effects, not durable authority.
//! The canonical owner supplies its durable EpochGrant and actual sync barrier.
use super::reducer::{
    ChangeKind, EpochPoint, EpochSlot, EpochState, ReducerError, step_epoch_change,
};
use crate::{
    codec::envelope::PartitionCommand,
    resources::{Admission, Budget, Capacity, Lease, Pool},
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
struct Backing {
    slots: Vec<EpochSlot>,
    _credit: Lease,
}
struct Control {
    offline: Cell<bool>,
    pending: Cell<bool>,
    capture: Cell<bool>,
    retired: RefCell<Option<Backing>>,
    finished: Cell<bool>,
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
    if let Some(mut backing) = backing {
        while !backing.slots.is_empty() {
            for _ in 0..128 {
                if backing.slots.pop().is_none() {
                    break;
                }
            }
            if !backing.slots.is_empty() {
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
        drop(backing);
    }
    Ok(())
}
/// The allocation and its retirement task are funded before the first slot exists.
pub struct OwnedEpochProjection {
    ctx: ShardContext,
    state: EpochState,
    backing: Option<Backing>,
    control: LeasedArc<Control>,
    version: u64,
}
pub struct OwnedEpochInitializer {
    projection: Option<OwnedEpochProjection>,
    capacity: usize,
}
/// Linear, exact-projection effect. Dropping it fences that projection Offline.
pub struct PendingEpochStart {
    control: LeasedArc<Control>,
    owner: OwnerToken,
    version: u64,
    command: PartitionCommand,
    credit: Option<Admission<1>>,
    _backing: Lease,
    started: bool,
    armed: bool,
}
impl PendingEpochStart {
    pub fn command(&self) -> PartitionCommand {
        self.command
    }
    /// Canonical owner calls this at its irreversible IO dispatch boundary.
    #[allow(dead_code)] // Used by the subsequent canonical append driver.
    pub(crate) fn mark_io_started(&mut self) {
        self.started = true;
    }
}
impl Drop for PendingEpochStart {
    fn drop(&mut self) {
        if self.armed {
            self.control.get().offline.set(true);
            self.control.get().pending.set(false);
        }
    }
}
impl OwnedEpochProjection {
    pub fn prepare(
        ctx: &ShardContext,
        capacity: usize,
        local: Budget,
        l: i64,
    ) -> Result<OwnedEpochInitializer> {
        ctx.validate(&ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if capacity == 0
            || capacity as u64 > ctx.config().raw().limits.epochs_per_partition
            || local.limit().items > ctx.config().raw().limits.epochs_per_partition
            || l < 0
        {
            return Err(ReducerError::Invalid);
        }
        let bytes = size_of::<EpochSlot>()
            .checked_mul(capacity)
            .and_then(|n| n.checked_add(size_of::<Self>()))
            .and_then(|n| n.checked_add(size_of::<OwnedEpochInitializer>()))
            .and_then(|n| n.checked_add(size_of::<OwnedEpochChange<'_>>()))
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(ReducerError::Overflow)?;
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(bytes, 1))
            .map_err(|_| ReducerError::Pressure)?;
        let control = LeasedArc::try_new(
            ctx.memory().pool(Pool::Checkpoint),
            Control {
                offline: Cell::new(false),
                pending: Cell::new(false),
                capture: Cell::new(false),
                retired: RefCell::new(None),
                finished: Cell::new(false),
                waiter: RefCell::new(None),
            },
        )
        .map_err(|_| ReducerError::Pressure)?;
        let worker_control = control.try_clone().map_err(|_| ReducerError::Pressure)?;
        let future = retire(worker_control);
        let permit = ctx
            .reserve_task(size_of_val(&future))
            .map_err(|_| ReducerError::Pressure)?;
        permit.launch(future).map_err(|_| ReducerError::Pressure)?;
        let (slots, credit) = match crate::buffer::try_fixed_slots(capacity, credit) {
            Ok(backing) => backing,
            Err((_credit, _error)) => {
                control.get().retire(None);
                return Err(ReducerError::Pressure);
            }
        };
        Ok(OwnedEpochInitializer {
            projection: Some(Self {
                ctx: ctx.clone(),
                state: EpochState::new(local, l),
                backing: Some(Backing {
                    slots,
                    _credit: credit,
                }),
                control,
                version: 0,
            }),
            capacity,
        })
    }
    /// Copies one independently qualified committed point into paid empty backing.
    pub(super) fn restore_replayed(&mut self, point: EpochPoint, c: i64) -> Result<()> {
        self.check()?;
        let previous = self.state.length.checked_sub(1).and_then(|i| self.point(i));
        // Snapshot history is not a new EpochStart at current C. The first
        // retained point may precede L; later points are strictly ordered.
        if point.epoch < 0
            || point.start < 0
            || point.start > c
            || previous.is_none() && point.start > self.state.l
            || previous.is_some_and(|old| point.epoch <= old.epoch || point.start <= old.start)
            || self.state.length == self.backing.as_ref().unwrap().slots.len()
        {
            return Err(ReducerError::Invalid);
        }
        let credit = Admission::try_acquire(
            &self.state.local,
            Capacity::new(0, 1),
            [(
                self.ctx.counts().budget(crate::resources::Count::Epochs),
                Capacity::new(0, 1),
            )],
        )
        .map_err(|_| ReducerError::Pressure)?;
        self.backing.as_mut().unwrap().slots[self.state.length] = EpochSlot {
            point: Some(point),
            credit: Some(credit),
        };
        self.state.length += 1;
        self.state.current = Some(point.epoch);
        Ok(())
    }
    fn check(&self) -> Result<()> {
        self.ctx
            .validate_assignment(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if self.is_offline() {
            return Err(ReducerError::Offline);
        }
        if self.control.get().pending.get() || self.control.get().capture.get() {
            return Err(ReducerError::Busy);
        }
        Ok(())
    }
    pub fn len(&self) -> usize {
        self.state.length
    }
    pub fn is_empty(&self) -> bool {
        self.state.length == 0
    }
    pub fn point(&self, index: usize) -> Option<EpochPoint> {
        if index < self.state.length {
            self.backing.as_ref().unwrap().slots[index].point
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
        self.state.offline || self.control.get().offline.get()
    }
    /// Caller must already hold durable authority; this merely plans its effect.
    pub fn prepare_epoch(
        &mut self,
        epoch: i32,
        start: i64,
        authority_epoch: i32,
        c: i64,
        catalog_revision: u64,
    ) -> Result<PendingEpochStart> {
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        self.check()?;
        if catalog_revision == 0 {
            return Err(ReducerError::Invalid);
        }
        self.version.checked_add(1).ok_or(ReducerError::Overflow)?;
        let credit = self.state.prepare_epoch(
            &self.ctx,
            &self.backing.as_ref().unwrap().slots,
            epoch,
            start,
            authority_epoch,
            c,
        )?;
        let backing = self
            .ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(size_of::<PendingEpochStart>() as u64, 1))
            .map_err(|_| ReducerError::Pressure)?;
        let control = self
            .control
            .try_clone()
            .map_err(|_| ReducerError::Pressure)?;
        self.control.get().pending.set(true);
        Ok(PendingEpochStart {
            control,
            owner: self.ctx.token(),
            version: self.version,
            command: PartitionCommand::EpochStart {
                leader_epoch: epoch,
                start_offset: start,
                catalog_revision,
            },
            credit,
            _backing: backing,
            started: false,
            armed: true,
        })
    }
    fn matches(&self, effect: &PendingEpochStart) -> bool {
        std::ptr::eq(self.control.get(), effect.control.get())
            && effect.version == self.version
            && self.control.get().pending.get()
            && self.ctx.validate_assignment(&effect.owner).is_ok()
    }
    /// Requires the canonical owner's successful sync barrier. No fresh admission.
    #[allow(clippy::result_large_err)]
    pub fn commit_epoch(
        &mut self,
        mut effect: PendingEpochStart,
    ) -> std::result::Result<OwnedEpochChange<'_>, (PendingEpochStart, ReducerError)> {
        if self.control.get().capture.get() {
            return Err((effect, ReducerError::Busy));
        }
        if !self.matches(&effect) {
            return Err((effect, ReducerError::Stale));
        }
        if self.is_offline() {
            return Err((effect, ReducerError::Offline));
        }
        if !effect.started {
            return Err((effect, ReducerError::Invalid));
        }
        let PartitionCommand::EpochStart {
            leader_epoch,
            start_offset,
            ..
        } = effect.command
        else {
            unreachable!()
        };
        effect.armed = false;
        self.control.get().pending.set(false);
        Ok(OwnedEpochChange {
            projection: self,
            kind: ChangeKind::Append {
                point: EpochPoint {
                    epoch: leader_epoch,
                    start: start_offset,
                },
                credit: effect.credit.take(),
            },
            done: false,
            _effect: Some(effect),
        })
    }
    /// Only the canonical owner may refund a never-dispatched plan.
    #[allow(dead_code, clippy::result_large_err)] // Subsequent append-driver admission rollback.
    pub(crate) fn cancel_unattempted(
        &mut self,
        mut effect: PendingEpochStart,
    ) -> std::result::Result<(), (PendingEpochStart, ReducerError)> {
        if !self.matches(&effect) || effect.started {
            return Err((effect, ReducerError::Stale));
        }
        effect.armed = false;
        self.control.get().pending.set(false);
        Ok(())
    }
    pub fn begin_prune(&mut self, l: i64, c: i64) -> Result<OwnedEpochChange<'_>> {
        self.check()?;
        self.version.checked_add(1).ok_or(ReducerError::Overflow)?;
        self.state
            .validate_prune(&self.backing.as_ref().unwrap().slots, l, c)?;
        Ok(OwnedEpochChange {
            projection: self,
            kind: ChangeKind::Prune {
                l,
                index: 0,
                anchor: 0,
                clear: 0,
                shift: 0,
            },
            done: false,
            _effect: None,
        })
    }
}
impl Drop for OwnedEpochProjection {
    fn drop(&mut self) {
        self.control.get().offline.set(true);
        self.control.get().retire(self.backing.take());
    }
}
impl OwnedEpochInitializer {
    pub fn step(&mut self, max_cells: usize) -> Result<bool> {
        let p = self.projection.as_mut().ok_or(ReducerError::Invalid)?;
        p.ctx
            .validate_assignment(&p.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if max_cells == 0 {
            return Err(ReducerError::Invalid);
        }
        let slots = &mut p.backing.as_mut().unwrap().slots;
        for _ in 0..max_cells.min(128) {
            if slots.len() == self.capacity {
                break;
            }
            slots.push(EpochSlot::empty());
        }
        Ok(slots.len() == self.capacity)
    }
    #[allow(clippy::result_large_err)]
    pub fn finish(mut self) -> std::result::Result<OwnedEpochProjection, (Self, ReducerError)> {
        let p = self.projection.as_ref().unwrap();
        if p.backing.as_ref().unwrap().slots.len() != self.capacity {
            return Err((self, ReducerError::Busy));
        }
        if p.ctx.validate_assignment(&p.ctx.token()).is_err() {
            return Err((self, ReducerError::Owner));
        }
        Ok(self.projection.take().unwrap())
    }
}
pub struct OwnedEpochChange<'a> {
    projection: &'a mut OwnedEpochProjection,
    kind: ChangeKind,
    done: bool,
    _effect: Option<PendingEpochStart>,
}
impl OwnedEpochChange<'_> {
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
        let p = &mut self.projection;
        let done = step_epoch_change(
            &mut p.state,
            &mut p.backing.as_mut().unwrap().slots,
            &mut self.kind,
            &mut self.done,
            max_cells,
        )?;
        if done {
            p.version += 1;
        }
        Ok(done)
    }
}
impl Drop for OwnedEpochChange<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.projection.control.get().offline.set(true);
        }
    }
}
pub struct EpochCapturePermit {
    control: LeasedArc<Control>,
    _credit: Lease,
}
pub struct EpochCaptureCursor {
    permit: EpochCapturePermit,
    version: u64,
    length: usize,
    l: i64,
    epoch: Option<i32>,
    copied: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochCaptureSummary {
    pub rows: usize,
    pub l: i64,
    pub current_epoch: Option<i32>,
}
impl OwnedEpochProjection {
    pub fn preclaim_committed_capture(&self) -> Result<EpochCapturePermit> {
        self.ctx
            .validate(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        self.ctx
            .validate_assignment(&self.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if self.is_offline() {
            return Err(ReducerError::Offline);
        }
        let credit = self
            .ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<EpochCapturePermit>() + size_of::<EpochCaptureCursor>()) as u64,
                1,
            ))
            .map_err(|_| ReducerError::Pressure)?;
        let control = self
            .control
            .try_clone()
            .map_err(|_| ReducerError::Pressure)?;
        Ok(EpochCapturePermit {
            control,
            _credit: credit,
        })
    }
    #[allow(clippy::result_large_err)]
    pub fn begin_committed_capture(
        &self,
        permit: EpochCapturePermit,
    ) -> std::result::Result<EpochCaptureCursor, (EpochCapturePermit, ReducerError)> {
        if self.ctx.validate_assignment(&self.ctx.token()).is_err() {
            return Err((permit, ReducerError::Owner));
        }
        if self.is_offline() {
            return Err((permit, ReducerError::Offline));
        }
        if !std::ptr::eq(self.control.get(), permit.control.get()) {
            return Err((permit, ReducerError::Stale));
        }
        if self.control.get().capture.get() {
            return Err((permit, ReducerError::Busy));
        }
        self.control.get().capture.set(true);
        Ok(EpochCaptureCursor {
            permit,
            version: self.version,
            length: self.len(),
            l: self.log_start(),
            epoch: self.current_epoch(),
            copied: 0,
        })
    }
}
impl EpochCaptureCursor {
    pub fn summary(&self) -> EpochCaptureSummary {
        EpochCaptureSummary {
            rows: self.copied,
            l: self.l,
            current_epoch: self.epoch,
        }
    }
    pub fn step(
        &mut self,
        projection: &OwnedEpochProjection,
        output: &mut impl crate::codec::storage_encode::CaptureSink<crate::codec::state::EpochEntry>,
        max_cells: usize,
    ) -> Result<bool> {
        projection
            .ctx
            .validate_assignment(&projection.ctx.token())
            .map_err(|_| ReducerError::Owner)?;
        if projection.is_offline() {
            return Err(ReducerError::Offline);
        }
        if !std::ptr::eq(projection.control.get(), self.permit.control.get())
            || projection.version != self.version
            || !projection.control.get().capture.get()
            || projection.len() != self.length
        {
            return Err(ReducerError::Stale);
        }
        if max_cells == 0 || output.len() != self.copied || output.capacity() < self.length {
            return Err(ReducerError::Invalid);
        }
        const CELL_BYTES: usize =
            size_of::<EpochSlot>() + size_of::<crate::codec::state::EpochEntry>();
        let quantum = (max_cells.min(128) / 2).min(65_536 / CELL_BYTES);
        if quantum == 0 {
            return Err(ReducerError::Invalid);
        }
        for _ in 0..quantum {
            if self.copied == self.length {
                break;
            }
            let p = projection.point(self.copied).ok_or(ReducerError::Stale)?;
            output
                .push_cell(crate::codec::state::EpochEntry {
                    epoch: p.epoch,
                    start: p.start,
                })
                .map_err(|_| ReducerError::Pressure)?;
            self.copied += 1;
        }
        Ok(self.copied == self.length)
    }
    #[allow(clippy::result_large_err)]
    pub fn finish(self) -> std::result::Result<EpochCaptureSummary, (Self, ReducerError)> {
        if self.copied != self.length {
            return Err((self, ReducerError::Busy));
        }
        Ok(self.summary())
    }
}
impl Drop for EpochCaptureCursor {
    fn drop(&mut self) {
        self.permit.control.get().capture.set(false);
    }
}
#[cfg(test)]
mod tests;
