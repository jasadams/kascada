//! Fixed physical-retirement control. This module owns no FileHandle, task,
//! requester waker or Arc pointing back to itself.
use super::super::*;
use std::{
    mem::{align_of, size_of},
    sync::Arc,
    thread::ThreadId,
};

pub(in crate::io::publication) enum HelperResult {
    Finish(Result<(), StageFailure>),
}
struct Slot {
    result: Option<HelperResult>,
    retired: bool,
}
struct State {
    slots: [Slot; 3],
    native: bool,
    terminal: bool,
    loan: Option<Lease>,
    worker: Option<Waker>,
    custodian: Option<Waker>,
}
struct Control {
    runtime: OwnerToken,
    owner: ThreadId,
    state: Mutex<State>,
}
struct Backing {
    control: Control,
    _allocation: Lease,
}
/// The sole permanent strong root belongs to owner-local physical custody.
/// Helper references are distinct; the native reference lease is reusable only
/// on the owning thread after complete opcode disposal.
pub(in crate::io) struct PhysicalRoot {
    backing: Arc<Backing>,
    _reference: Lease,
}
pub(in crate::io) struct HelperGuard {
    backing: Arc<Backing>,
    index: usize,
    _reference: Lease,
}
pub(in crate::io) struct NativeGuard {
    backing: Arc<Backing>,
    reference: Option<Lease>,
}
fn wake(wakers: [Option<Waker>; 2]) {
    for waker in wakers.into_iter().flatten() {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
    }
}
impl PhysicalRoot {
    #[cfg(test)]
    pub(in crate::io::publication::session) fn backing_native_for_test(&self) -> bool {
        self.backing.control.state.lock().unwrap().native
    }
    pub(in crate::io) fn prepare(ctx: &ShardContext) -> Result<(Self, [HelperGuard; 3]), IoError> {
        let pool = ctx.memory().pool(Pool::Native);
        let allocation = pool.try_reserve(Capacity::new(
            (size_of::<Backing>() + 2 * size_of::<usize>() + align_of::<Backing>()) as u64,
            1,
        ))?;
        let reference = pool.try_reserve(Capacity::new(size_of::<Self>() as u64, 1))?;
        let loan = pool.try_reserve(Capacity::new(size_of::<NativeGuard>() as u64, 1))?;
        let mut references: [Option<Lease>; 3] = std::array::from_fn(|_| None);
        for item in &mut references {
            *item = Some(pool.try_reserve(Capacity::new(size_of::<HelperGuard>() as u64, 1))?);
        }
        let backing = Arc::new(Backing {
            control: Control {
                runtime: ctx.token(),
                owner: std::thread::current().id(),
                state: Mutex::new(State {
                    slots: std::array::from_fn(|_| Slot {
                        result: None,
                        retired: false,
                    }),
                    native: false,
                    terminal: false,
                    loan: Some(loan),
                    worker: None,
                    custodian: None,
                }),
            },
            _allocation: allocation,
        });
        let guards = std::array::from_fn(|index| HelperGuard {
            backing: Arc::clone(&backing),
            index,
            _reference: references[index]
                .take()
                .expect("preclaimed helper reference"),
        });
        Ok((
            Self {
                backing,
                _reference: reference,
            },
            guards,
        ))
    }
    pub(in crate::io) fn terminal(&self) {
        let wakers = {
            let mut state = self
                .backing
                .control
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.terminal = true;
            [state.worker.take(), state.custodian.take()]
        };
        wake(wakers);
    }
    pub(in crate::io) fn native(&self) -> std::io::Result<NativeGuard> {
        if self.backing.control.owner != std::thread::current().id() {
            return Err(std::io::Error::other(
                "foreign native retirement loan owner",
            ));
        }
        let mut state = self
            .backing
            .control
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.terminal || state.native {
            return Err(std::io::Error::other("native retirement loan unavailable"));
        }
        let reference = state
            .loan
            .take()
            .ok_or_else(|| std::io::Error::other("native retirement loan missing"))?;
        state.native = true;
        Ok(NativeGuard {
            backing: Arc::clone(&self.backing),
            reference: Some(reference),
        })
    }
    /// Only the independently tracked worker's poll waker may be registered.
    /// A semantic requester waker is deliberately never passed to this control.
    pub(in crate::io::publication) fn poll_helper(
        &self,
        index: usize,
        cx: &mut Context<'_>,
    ) -> Poll<Result<HelperResult, IoError>> {
        let mut state = self
            .backing
            .control
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let slot = &mut state.slots[index];
        if slot.retired {
            return Poll::Ready(slot.result.take().ok_or(IoError::TaskFailed));
        }
        state.worker = Some(cx.waker().clone());
        Poll::Pending
    }
    pub(in crate::io::publication) fn take_results(&self) -> [Option<HelperResult>; 3] {
        let mut state = self
            .backing
            .control
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        assert!(
            !state.native && state.slots.iter().all(|slot| slot.retired),
            "actual physical retirement"
        );
        std::array::from_fn(|index| state.slots[index].result.take())
    }
    pub(in crate::io) fn poll_retired(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self
            .backing
            .control
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.terminal && !state.native && state.slots.iter().all(|slot| slot.retired) {
            state.custodian = None;
            Poll::Ready(())
        } else {
            state.custodian = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
impl HelperGuard {
    pub(in crate::io::publication) fn report_failure(&self) {
        self.backing.control.runtime.report_helper_body_failure();
    }
    pub(in crate::io::publication) fn complete(&self, result: HelperResult) {
        let mut state = self
            .backing
            .control
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let slot = &mut state.slots[self.index];
        assert!(
            slot.result.is_none() && !slot.retired,
            "one immutable helper completion"
        );
        slot.result = Some(result);
        // Publication alone is not physical retirement. Guard Drop wakes only
        // after the boxed job and every other owned body field have retired.
    }
}
impl Drop for HelperGuard {
    fn drop(&mut self) {
        let wakers = {
            let mut state = self
                .backing
                .control
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.slots[self.index].retired = true;
            [state.worker.take(), state.custodian.take()]
        };
        wake(wakers);
        // This distinct reference remains funded until its actual Arc disposal.
        // It is never returned to a helper reference pool.
    }
}
impl Drop for NativeGuard {
    fn drop(&mut self) {
        if self.backing.control.owner != std::thread::current().id() {
            // Not a qualified owner-disposal path. Do not advertise physical
            // zero, return the reference for reuse, or invoke any wake callback.
            let mut state = self
                .backing
                .control
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.terminal = true;
            if let Some(reference) = self.reference.take() {
                reference.forfeit();
            }
            return;
        }
        let wakers = {
            let mut state = self
                .backing
                .control
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.native = false;
            state.loan = self.reference.take();
            [state.worker.take(), state.custodian.take()]
        };
        wake(wakers);
        // Private callbacks only enqueue owner tasks. Full Arc disposal finishes
        // before the next legal owner-thread borrow of this returned lease.
    }
}
