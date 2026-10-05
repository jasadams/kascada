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
};
struct State {
    entered: bool,
    released: bool,
    entry_waiter: Option<Waker>,
    release_waiter: Option<Waker>,
    error: Option<i32>,
}
pub(crate) struct SyncGate(LeasedArc<Mutex<State>>);
impl SyncGate {
    pub(crate) fn prepare(ctx: &ShardContext) -> Result<Self, crate::io::IoError> {
        ctx.validate(&ctx.token())
            .map_err(|_| crate::io::IoError::Closed)?;
        LeasedArc::try_new(
            ctx.memory().pool(Pool::Native),
            Mutex::new(State {
                entered: false,
                released: false,
                entry_waiter: None,
                release_waiter: None,
                error: None,
            }),
        )
        .map(Self)
        .map_err(|(_, e)| e.into())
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
    pub(super) async fn wait_release(self) {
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
