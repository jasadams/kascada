//! Local Kascada extension: fixed, preallocated reusable timer capabilities.
use super::TimerRuntime;
use crate::Runtime;
use std::{
    alloc::{Layout, alloc},
    any::Any,
    cell::RefCell,
    rc::Rc,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

/// A dormant, exclusively owned timer slot. Preparing can refuse; later
/// arm/disarm/poll operations never allocate timer storage.
#[derive(Debug)]
pub struct ReusableTimer {
    runtime: Rc<RefCell<TimerRuntime>>,
    index: usize,
}
#[derive(Debug)]
struct Slot {
    heap_index: usize,
    deadline: Option<Instant>,
    elapsed: bool,
    waker: Option<Waker>,
    position: Option<usize>,
    next_free: Option<usize>,
}
// Field order releases actual backing before the caller's funding payload.
pub(super) struct Arena {
    slots: Box<[Slot]>,
    len: usize,
    free: Option<usize>,
    _retention: Box<dyn Any>,
}
impl std::fmt::Debug for Arena {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReusableTimerArena")
            .field("capacity", &self.slots.len())
            .field("armed", &self.len)
            .finish()
    }
}
// Exact typed allocation: caller has charged the reported Layout before entering.
fn exact_array<T>(length: usize, mut init: impl FnMut(usize) -> T) -> Option<Box<[T]>> {
    let layout = Layout::array::<T>(length).ok()?;
    if layout.size() == 0 {
        return None;
    }
    // SAFETY: nonzero valid layout, checked before allocating, never resized.
    let ptr = unsafe { alloc(layout) }.cast::<T>();
    if ptr.is_null() {
        return None;
    }
    for index in 0..length {
        // SAFETY: each in-bounds cell is initialized once; these private init
        // closures cannot panic and the final Box owns the identical typed layout.
        unsafe {
            ptr.add(index).write(init(index));
        }
    }
    // SAFETY: all length cells initialized; Box uses the exact allocation layout.
    Some(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, length)) })
}
impl ReusableTimer {
    /// Maximum admitted reusable slots per runtime; initialization, retirement
    /// and one expiration turn each visit at most this many cells.
    pub const MAX_CAPACITY: usize = 128;
    /// Exact typed backing plus retained payload and inline arena representation.
    /// None means invalid capacity or arithmetic/layout overflow.
    pub fn allocation_bytes<T: 'static>(capacity: usize) -> Option<usize> {
        if capacity == 0 || capacity > Self::MAX_CAPACITY {
            return None;
        }
        Layout::array::<Slot>(capacity)
            .ok()?
            .size()
            .checked_add(std::mem::size_of::<T>())?
            .checked_add(std::mem::size_of::<Arena>())
    }
    /// Install once in the current runtime before preparing actors. The caller
    /// funds allocation using allocation_bytes and supplies its retained credit.
    /// Refusal returns the unchanged funding payload. Ordinary timers are untouched.
    pub fn install<T: 'static>(capacity: usize, retention: T) -> Result<(), T> {
        if Self::allocation_bytes::<T>(capacity).is_none() {
            return Err(retention);
        }
        Runtime::with_current(|rt| {
            let mut timers = rt.timer_runtime.borrow_mut();
            if timers.reusable.is_some() {
                return Err(retention);
            }
            let Some(slots) = exact_array(capacity, |i| Slot {
                heap_index: 0,
                deadline: None,
                elapsed: false,
                waker: None,
                position: None,
                next_free: (i + 1 < capacity).then_some(i + 1),
            }) else {
                return Err(retention);
            };
            // Retained credit's box is charged using its actual T layout. Handle
            // zero-sized T without invoking alloc with a zero layout.
            let retained = if std::mem::size_of::<T>() == 0 {
                Box::new(retention)
            } else {
                let layout = Layout::new::<T>();
                // SAFETY: exact valid nonzero T layout, checked/funded above.
                let ptr = unsafe { alloc(layout) }.cast::<T>();
                if ptr.is_null() {
                    return Err(retention);
                }
                // SAFETY: unique allocation initialized once and consumed by Box.
                unsafe {
                    ptr.write(retention);
                    Box::from_raw(ptr)
                }
            };
            timers.reusable = Some(Arena {
                slots,
                len: 0,
                free: Some(0),
                _retention: retained,
            });
            Ok(())
        })
    }
    /// Claim one dormant slot from the current runtime's installed arena.
    pub fn prepare() -> Option<Self> {
        Runtime::with_current(|rt| {
            let mut timers = rt.timer_runtime.borrow_mut();
            let arena = timers.reusable.as_mut()?;
            let index = arena.free?;
            arena.free = arena.slots[index].next_free.take();
            Some(Self {
                runtime: rt.timer_runtime.clone(),
                index,
            })
        })
    }
    /// Arm or replace the deadline using only the existing slot and heap cells.
    pub fn arm(&mut self, deadline: Instant) {
        let mut timers = self.runtime.borrow_mut();
        let arena = timers.reusable.as_mut().expect("installed timer arena");
        let position = arena.slots[self.index].position;
        let slot = &mut arena.slots[self.index];
        slot.deadline = Some(deadline);
        slot.elapsed = false;
        slot.waker = None;
        if let Some(position) = position {
            if position > 0 && arena.before(position, (position - 1) / 2) {
                arena.up(position);
            } else {
                arena.down(position);
            }
            return;
        }
        let position = arena.len;
        arena.slots[position].heap_index = self.index;
        arena.len += 1;
        arena.slots[self.index].position = Some(position);
        arena.up(position);
    }
    /// Remove any deadline and clear elapsed state without scheduling idle work.
    pub fn disarm(&mut self) {
        let mut timers = self.runtime.borrow_mut();
        let arena = timers.reusable.as_mut().expect("installed timer arena");
        arena.remove(self.index);
        let slot = &mut arena.slots[self.index];
        slot.deadline = None;
        slot.elapsed = false;
        slot.waker = None;
    }
    /// Latched readiness until rearm/disarm. A dormant timer remains Pending
    /// without registering a wakeup or contributing a runtime timeout.
    pub fn poll_elapsed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut timers = self.runtime.borrow_mut();
        let arena = timers.reusable.as_mut().expect("installed timer arena");
        if arena.slots[self.index]
            .deadline
            .is_some_and(|d| d <= Instant::now())
        {
            arena.remove(self.index);
            arena.slots[self.index].deadline = None;
            arena.slots[self.index].elapsed = true;
        }
        let slot = &mut arena.slots[self.index];
        if slot.elapsed {
            return Poll::Ready(());
        }
        if slot.deadline.is_some() && !slot.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker()))
        {
            slot.waker = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}
impl Drop for ReusableTimer {
    fn drop(&mut self) {
        self.disarm();
        let mut timers = self.runtime.borrow_mut();
        let arena = timers.reusable.as_mut().expect("installed timer arena");
        arena.slots[self.index].next_free = arena.free;
        arena.free = Some(self.index);
    }
}
impl Arena {
    fn before(&self, a: usize, b: usize) -> bool {
        let first = self.slots[a].heap_index;
        let second = self.slots[b].heap_index;
        (self.slots[first].deadline.unwrap(), first)
            < (self.slots[second].deadline.unwrap(), second)
    }
    fn swap(&mut self, a: usize, b: usize) {
        let first = self.slots[a].heap_index;
        let second = self.slots[b].heap_index;
        self.slots[a].heap_index = second;
        self.slots[b].heap_index = first;
        self.slots[second].position = Some(a);
        self.slots[first].position = Some(b);
    }
    fn up(&mut self, mut index: usize) {
        while index > 0 {
            let parent = (index - 1) / 2;
            if !self.before(index, parent) {
                break;
            }
            self.swap(index, parent);
            index = parent;
        }
    }
    fn down(&mut self, mut index: usize) {
        loop {
            let left = index * 2 + 1;
            if left >= self.len {
                break;
            }
            let right = left + 1;
            let next = if right < self.len && self.before(right, left) {
                right
            } else {
                left
            };
            if !self.before(next, index) {
                break;
            }
            self.swap(index, next);
            index = next;
        }
    }
    fn remove(&mut self, slot: usize) {
        let Some(position) = self.slots[slot].position.take() else {
            return;
        };
        self.len -= 1;
        if position == self.len {
            return;
        }
        let moved = self.slots[self.len].heap_index;
        self.slots[position].heap_index = moved;
        self.slots[moved].position = Some(position);
        if position > 0 && self.before(position, (position - 1) / 2) {
            self.up(position);
        } else {
            self.down(position);
        }
    }
    pub(super) fn min_timeout(&self) -> Option<Duration> {
        if self.len == 0 {
            return None;
        }
        Some(
            self.slots[self.slots[0].heap_index]
                .deadline
                .unwrap()
                .saturating_duration_since(Instant::now()),
        )
    }
    pub(super) fn wake(&mut self) {
        let now = Instant::now();
        // One expiration per runtime turn. At capacity128/depth7, each
        // comparison visits four slot/heap cells and each swap six; even two
        // comparisons plus a swap per level and fixed removal work fit128 cells.
        for _ in 0..1 {
            if self.len == 0 {
                break;
            }
            let index = self.slots[0].heap_index;
            if self.slots[index].deadline.unwrap() > now {
                break;
            }
            self.remove(index);
            let slot = &mut self.slots[index];
            slot.deadline = None;
            slot.elapsed = true;
            if let Some(waker) = slot.waker.take() {
                waker.wake();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn runtime() -> Runtime {
        let mut driver = compio_driver::ProactorBuilder::new();
        driver.driver_type(compio_driver::DriverType::Poll);
        Runtime::builder().with_proactor(driver).build().unwrap()
    }
    fn invariant(arena: &Arena) {
        assert!(arena.len <= arena.slots.len());
        for i in 0..arena.len {
            assert_eq!(arena.slots[arena.slots[i].heap_index].position, Some(i));
            if i > 0 {
                assert!(!arena.before(i, (i - 1) / 2));
            }
        }
        assert_eq!(
            arena.slots.iter().filter(|s| s.position.is_some()).count(),
            arena.len
        );
    }
    #[test]
    fn fixed_heap_rearm_disarm_equal_deadlines_and_dormant_exhaustion() {
        let rt = runtime();
        rt.block_on(async {
            ReusableTimer::install(128, ()).unwrap();
            let mut timers: Vec<_> = (0..128)
                .map(|_| ReusableTimer::prepare().unwrap())
                .collect();
            assert!(ReusableTimer::prepare().is_none());
            assert_eq!(rt.current_timeout(), None);
            let (slots, heap) = {
                let t = rt.timer_runtime.borrow();
                let a = t.reusable.as_ref().unwrap();
                (a.slots.as_ptr(), &a.slots[0].heap_index as *const usize)
            };
            let base = Instant::now() + Duration::from_secs(100);
            for round in 0..32 {
                for index in (0..128).rev() {
                    timers[index]
                        .arm(base + Duration::from_millis(((index * 17 + round) % 128) as u64));
                    invariant(rt.timer_runtime.borrow().reusable.as_ref().unwrap());
                }
                for index in (0..128).step_by(3) {
                    timers[index].disarm();
                }
                invariant(rt.timer_runtime.borrow().reusable.as_ref().unwrap());
            }
            for timer in &mut timers {
                timer.arm(base);
            }
            for index in (0..128).rev() {
                timers[index].disarm();
                invariant(rt.timer_runtime.borrow().reusable.as_ref().unwrap());
            }
            assert_eq!(rt.current_timeout(), None);
            let t = rt.timer_runtime.borrow();
            let a = t.reusable.as_ref().unwrap();
            assert_eq!(
                (a.slots.as_ptr(), &a.slots[0].heap_index as *const usize),
                (slots, heap)
            );
            drop(t);
            drop(timers.pop());
            assert!(ReusableTimer::prepare().is_some());
        });
    }
    #[test]
    fn real_deadline_is_latched_and_rearm_disarm_are_independent_of_ordinary_timer() {
        let rt = runtime();
        rt.block_on(async {
            ReusableTimer::install(2, ()).unwrap();
            let mut timer = ReusableTimer::prepare().unwrap();
            timer.arm(Instant::now() + Duration::from_millis(1));
            std::future::poll_fn(|cx| timer.poll_elapsed(cx)).await;
            assert!(
                timer
                    .poll_elapsed(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
            timer.disarm();
            assert!(
                timer
                    .poll_elapsed(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            timer.arm(Instant::now() + Duration::from_secs(100));
            super::super::sleep(Duration::from_millis(1)).await;
            assert!(
                timer
                    .poll_elapsed(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            timer.arm(Instant::now() - Duration::from_millis(1));
            assert!(
                timer
                    .poll_elapsed(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
            assert_eq!(rt.current_timeout(), None);
        });
    }
    #[test]
    fn due_expiration_is_one_bounded_cell_turn_and_remaining_timeout_stays_zero() {
        let rt = runtime();
        rt.block_on(async {
            ReusableTimer::install(128, ()).unwrap();
            let mut timers: Vec<_> = (0..128)
                .map(|_| ReusableTimer::prepare().unwrap())
                .collect();
            for timer in &mut timers {
                timer.arm(Instant::now() - Duration::from_millis(1));
            }
            for remaining in (0..128).rev() {
                let mut t = rt.timer_runtime.borrow_mut();
                t.reusable.as_mut().unwrap().wake();
                let arena = t.reusable.as_ref().unwrap();
                assert_eq!(arena.len, remaining);
                assert_eq!(
                    arena.slots.iter().filter(|s| s.elapsed).count(),
                    128 - remaining
                );
                invariant(arena);
                assert_eq!(
                    arena.min_timeout(),
                    (remaining > 0).then_some(Duration::ZERO)
                );
            }
            assert!(timers.iter_mut().all(|timer| {
                timer
                    .poll_elapsed(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            }));
        });
    }
    #[test]
    fn exact_retention_waits_for_last_timer_and_install_refusals_preserve_payload() {
        #[derive(Debug)]
        struct Retained(Rc<std::cell::Cell<usize>>);
        impl Drop for Retained {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1)
            }
        }
        let dropped = Rc::new(std::cell::Cell::new(0));
        let rt = runtime();
        let timer = rt.block_on(async {
            let refusal = ReusableTimer::install(129, Retained(dropped.clone())).unwrap_err();
            assert_eq!(dropped.get(), 0);
            drop(refusal);
            assert_eq!(dropped.get(), 1);
            ReusableTimer::install(1, Retained(dropped.clone())).unwrap();
            let refusal = ReusableTimer::install(1, Retained(dropped.clone())).unwrap_err();
            assert_eq!(dropped.get(), 1);
            drop(refusal);
            assert_eq!(dropped.get(), 2);
            ReusableTimer::prepare().unwrap()
        });
        drop(rt);
        assert_eq!(dropped.get(), 2);
        drop(timer);
        assert_eq!(dropped.get(), 3);
    }
}
