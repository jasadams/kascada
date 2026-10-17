//! Fixed qualification hold immediately before actual segment fdatasync.
//! All gate control and aliases are charged before append admission.
use crate::{
    resources::{Pool, ReserveError},
    runtime::ShardContext,
    shared::LeasedArc,
};
use std::{
    future::poll_fn,
    sync::Mutex,
    task::{Poll, Waker},
    time::Instant,
};
struct State {
    hold_before_write: bool,
    entered: bool,
    released: bool,
    entry_waiter: Option<Waker>,
    release_waiter: Option<Waker>,
    error: Option<i32>,
    injected_sync_error: Option<i32>,
    first_write: Option<super::super::transfer_tests::Script>,
    trace: Option<super::super::transfer_tests::Trace>,
    boundaries: [Option<Instant>; 5],
}
pub(crate) struct SyncGate(LeasedArc<Mutex<State>>);
impl SyncGate {
    pub(crate) fn prepare(ctx: &ShardContext) -> Result<Self, crate::io::IoError> {
        ctx.validate(&ctx.token())
            .map_err(|_| crate::io::IoError::Closed)?;
        LeasedArc::try_new(
            ctx.memory().pool(Pool::Native),
            Mutex::new(State {
                hold_before_write: false,
                entered: false,
                released: false,
                entry_waiter: None,
                release_waiter: None,
                error: None,
                injected_sync_error: None,
                first_write: None,
                trace: None,
                boundaries: [None; 5],
            }),
        )
        .map(Self)
        .map_err(|(_, e)| e.into())
    }
    pub(crate) fn inject_sync_error(&self, code: i32) {
        self.0.get().lock().unwrap().injected_sync_error = Some(code);
    }
    pub(super) fn take_sync_error(&self) -> Option<i32> {
        self.0.get().lock().unwrap().injected_sync_error.take()
    }
    pub(crate) fn hold_before_write(&self) {
        self.0.get().lock().unwrap().hold_before_write = true;
    }
    pub(super) fn holds_before_write(&self) -> bool {
        self.0.get().lock().unwrap().hold_before_write
    }
    /// Compose the existing finite transfer fixture before actor admission.
    pub(crate) fn inject_interrupted_short_write_error(&self) {
        use super::super::transfer_tests::{Script, Step};
        let (script, trace) = Script::new(&[
            Step::Error(libc::EINTR),
            Step::Limit(2),
            Step::Error(libc::EIO),
        ]);
        let mut state = self.0.get().lock().unwrap();
        assert!(!state.entered && state.first_write.is_none());
        state.first_write = Some(script);
        state.trace = Some(trace);
    }
    pub(super) fn take_first_write(&self) -> Option<super::super::transfer_tests::Script> {
        self.0.get().lock().unwrap().first_write.take()
    }
    pub(crate) fn write_attempt_offsets(&self) -> [u64; 3] {
        let state = self.0.get().lock().unwrap();
        let attempts = super::super::transfer_tests::observed(state.trace.as_ref().unwrap());
        assert_eq!(attempts.len(), 3);
        [attempts[0].offset, attempts[1].offset, attempts[2].offset]
    }
    pub(crate) fn try_clone(&self) -> Result<Self, ReserveError> {
        self.0.try_clone().map(Self)
    }
    pub(crate) async fn entered(&self) {
        poll_fn(|cx| {
            let mut state = self.0.get().lock().unwrap();
            if state.entered {
                Poll::Ready(())
            } else {
                state.entry_waiter = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
    pub(crate) fn is_entered(&self) -> bool {
        self.0.get().lock().unwrap().entered
    }
    pub(crate) fn failure_code(&self) -> Option<i32> {
        self.0.get().lock().unwrap().error
    }
    pub(super) fn record_error(&self, error: &std::io::Error) {
        self.0.get().lock().unwrap().error = error.raw_os_error();
    }
    pub(crate) fn release(&self) {
        let wake = {
            let mut state = self.0.get().lock().unwrap();
            state.released = true;
            state.release_waiter.take()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
    }
    pub(super) fn boundary(&self, index: usize) {
        self.0.get().lock().unwrap().boundaries[index] = Some(Instant::now());
    }
    /// Ready-to-lane, piece writes, injected hold, actual fdatasync; nanoseconds.
    pub(crate) fn timings_ns(&self) -> [u64; 4] {
        let state = self.0.get().lock().unwrap();
        std::array::from_fn(|i| {
            u64::try_from(
                state.boundaries[i + 1]
                    .unwrap()
                    .duration_since(state.boundaries[i].unwrap())
                    .as_nanos(),
            )
            .unwrap()
        })
    }
    pub(crate) async fn wait_release(&self) {
        let wake = {
            let mut state = self.0.get().lock().unwrap();
            state.entered = true;
            state.entry_waiter.take()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
        poll_fn(|cx| {
            let mut state = self.0.get().lock().unwrap();
            if state.released {
                Poll::Ready(())
            } else {
                state.release_waiter = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}
