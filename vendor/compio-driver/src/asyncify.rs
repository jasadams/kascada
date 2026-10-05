use std::{
    fmt, io,
    future::{Future, poll_fn},
    task::{Poll, Waker},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{JoinHandle, ThreadId},
    time::Duration,
};

use flume::{Sender, TrySendError, bounded};

/// An error that may be emitted when all worker threads are busy.
///
/// It simply contains the dispatchable value with a convenient [`fmt::Debug`]
/// and [`fmt::Display`] implementation.
#[derive(Copy, Clone, PartialEq, Eq)]
pub struct DispatchError<T>(pub T);

impl<T> DispatchError<T> {
    /// Consume the error, yielding the dispatchable that failed to be sent.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> fmt::Debug for DispatchError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        "DispatchError(..)".fmt(f)
    }
}

impl<T> fmt::Display for DispatchError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        "all threads are busy".fmt(f)
    }
}

impl<T> std::error::Error for DispatchError<T> {}

/// This blocking operation was refused before any helper could execute it.
///
/// Only the driver's definite never-dispatched completion creates this marker.
/// It is not evidence about a syscall error or an operation already accepted by
/// the pool. Callers may inspect it through `io::Error::get_ref` and downcast.
#[derive(Debug)]
pub struct HelperAdmissionRefused {
    _private: (),
}
impl fmt::Display for HelperAdmissionRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("helper admission refused before dispatch")
    }
}
impl std::error::Error for HelperAdmissionRefused {}

type BoxedDispatchable = Box<dyn Dispatchable + Send>;

/// A trait for dispatching a closure.
///
/// Used by [`AsyncifyPool`] to run closures in other threads.
///
/// It's implemented for all `FnOnce() + Send + 'static` but may also be
/// implemented for any other types that are `Send` and `'static`.
pub trait Dispatchable: Send + 'static {
    /// Run the dispatchable
    fn run(self: Box<Self>);
}

impl<F> Dispatchable for F
where
    F: FnOnce() + Send + 'static,
{
    fn run(self: Box<Self>) {
        (*self)()
    }
}

#[derive(Debug)]
enum Phase {
    Running,
    Joining,
    Joined(Option<String>),
}
#[derive(Debug)]
struct State {
    sender: Option<Sender<BoxedDispatchable>>,
    handles: Vec<JoinHandle<()>>,
    phase: Phase,
}
const CAPACITY_WAITERS: usize = 256;
#[derive(Debug)]
struct AvailabilityState {
    version: u64,
    closed: bool,
    occupied: [bool; CAPACITY_WAITERS],
    wakers: [Option<Waker>; CAPACITY_WAITERS],
}
#[derive(Debug)]
struct Availability(Mutex<AvailabilityState>);
impl Availability {
    fn changed(&self, closed: bool) {
        let wakes = {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            state.version = state.version.saturating_add(1);
            state.closed |= state.version == u64::MAX;
            state.closed |= closed;
            std::mem::replace(&mut state.wakers, std::array::from_fn(|_| None))
        };
        for waker in wakes.into_iter().flatten() {
            // A caller's waker cannot terminate the worker or suppress other
            // notifications while accepted helper jobs are still owned.
            let _ = catch_unwind(AssertUnwindSafe(|| waker.wake()));
        }
    }
}
/// Pre-reserved capacity notification. It carries no queued job or permission
/// to dispatch; callers retain their owned job when nonblocking dispatch refuses.
#[derive(Debug)]
pub struct CapacityWaiter {
    availability: Arc<Availability>,
    index: usize,
    version: u64,
}
impl CapacityWaiter {
    /// Snapshot before attempting dispatch, so a dequeue between refusal and
    /// registration cannot lose its wakeup.
    pub fn reset(&mut self) {
        self.version = self.availability.0.lock().unwrap_or_else(|e| e.into_inner()).version;
    }
    /// Park until capacity may have changed or explicit helper closure occurs.
    pub fn wait(&mut self) -> impl Future<Output=io::Result<()>> + '_ {
        poll_fn(|cx| {
            let mut state = self.availability.0.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed { return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "helper pool closed"))); }
            if state.version != self.version { return Poll::Ready(Ok(())); }
            state.wakers[self.index] = Some(cx.waker().clone());
            Poll::Pending
        })
    }
}
impl Drop for CapacityWaiter {
    fn drop(&mut self) {
        let mut state = self.availability.0.lock().unwrap_or_else(|e| e.into_inner());
        state.occupied[self.index] = false;
        state.wakers[self.index] = None;
    }
}

/// Fixed-pool observation. Queued includes accepted handoffs not yet executing,
/// which may already have left the physical channel. Counters are exact under
/// one short control lock; no history or per-job labels are retained.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolSnapshot {
    /// Accepted handoffs waiting to begin execution.
    pub queued: usize,
    /// Currently executing helper calls.
    pub running: usize,
    /// Accepted handoffs plus running calls.
    pub outstanding: usize,
    /// Maximum accepted handoff backlog.
    pub queued_high_water: usize,
    /// Maximum simultaneously executing calls.
    pub running_high_water: usize,
    /// Maximum accepted live calls.
    pub outstanding_high_water: usize,
    /// Saturating refused dispatch attempts.
    pub refusals: u64,
    /// Fixed prestarted helper count.
    pub workers: usize,
    /// Explicit shutdown has begun.
    pub closed: bool,
    /// A helper job has panicked.
    pub failed: bool,
}
struct Observation {
    snapshot: Mutex<PoolSnapshot>,
    failure_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}
impl fmt::Debug for Observation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Observation").finish_non_exhaustive()
    }
}
#[derive(Debug)]
struct PoolInner {
    state: Mutex<State>,
    joined: Condvar,
    closed: AtomicBool,
    panicked: Arc<AtomicBool>,
    thread_ids: Vec<ThreadId>,
    availability: Arc<Availability>,
    observation: Arc<Observation>,
    refused: std::sync::atomic::AtomicU64,
    control_contended: AtomicBool,
}
impl PoolInner {
    fn close_and_join(&self) -> io::Result<()> {
        // A helper must not wait for itself, or wait while another caller joins it.
        if self.thread_ids.contains(&std::thread::current().id()) {
            return Err(io::Error::other(
                "cannot join helper pool from its own helper",
            ));
        }
        let handles = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                match &state.phase {
                    Phase::Running => {
                        self.closed.store(true, Ordering::Release);
                        self.availability.changed(true);
                        state.sender.take(); // disconnect after every accepted queued job
                        state.phase = Phase::Joining;
                        break std::mem::take(&mut state.handles);
                    }
                    Phase::Joining => {
                        state = self.joined.wait(state).unwrap_or_else(|e| e.into_inner());
                    }
                    Phase::Joined(error) => return cached_result(error),
                }
            }
        };
        let mut failed = self.panicked.load(Ordering::Acquire);
        for handle in handles {
            failed |= handle.join().is_err();
        }
        failed |= self.panicked.load(Ordering::Acquire);
        let error = failed.then(|| {
            "helper job or worker panicked; accepted jobs drained and helpers joined".to_owned()
        });
        let result = cached_result(&error);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.phase = Phase::Joined(error);
        self.joined.notify_all();
        result
    }
}
fn cached_result(error: &Option<String>) -> io::Result<()> {
    match error {
        Some(message) => Err(io::Error::other(message.clone())),
        None => Ok(()),
    }
}
impl Drop for PoolInner {
    fn drop(&mut self) {
        // Self-join has no correct blocking destructor implementation. Retaining
        // the supervisor's pool handle until close_and_join avoids this misuse.
        // Fail-stop rather than detach live workers or report false cleanup.
        if self.thread_ids.contains(&std::thread::current().id()) {
            std::process::abort();
        }
        let _ = self.close_and_join();
    }
}

/// Fixed helper pool with bounded submissions and explicitly joined shutdown.
/// Workers are prestarted; at most `thread_limit` jobs execute and the same number
/// queue. `recv_timeout` remains source-compatible but workers do not expire.
#[derive(Debug, Clone)]
pub struct AsyncifyPool {
    inner: Arc<PoolInner>,
}
impl AsyncifyPool {
    /// Compatibility constructor. Prefer try_new to report startup errors.
    pub fn new(thread_limit: usize, recv_timeout: Duration) -> Self {
        Self::try_new(thread_limit, recv_timeout).expect("cannot start helper pool")
    }
    /// Prestart a fixed worker set, cleaning up already-started workers on failure.
    pub fn try_new(thread_limit: usize, _recv_timeout: Duration) -> io::Result<Self> {
        let (sender, receiver) = bounded::<BoxedDispatchable>(thread_limit);
        let availability = Arc::new(Availability(Mutex::new(AvailabilityState {
            version: 0, closed: false, occupied: [false; CAPACITY_WAITERS],
            wakers: std::array::from_fn(|_| None),
        })));
        let panicked = Arc::new(AtomicBool::new(false));
        let observation = Arc::new(Observation { snapshot: Mutex::new(PoolSnapshot { workers: thread_limit, ..PoolSnapshot::default() }), failure_hook: Mutex::new(None) });
        let mut handles = Vec::new();
        for index in 0..thread_limit {
            let receiver = receiver.clone();
            let panicked = panicked.clone();
            let availability = availability.clone();
            let observation = observation.clone();
            match std::thread::Builder::new()
                .name(format!("compio-helper-{index}"))
                .spawn(move || {
                    while let Ok(job) = receiver.recv() {
                        {
                            let mut m = observation.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                            m.queued -= 1;
                            m.running += 1;
                            m.running_high_water = m.running_high_water.max(m.running);
                        }
                        availability.changed(false);
                        let failed = catch_unwind(AssertUnwindSafe(|| job.run())).is_err();
                        {
                            let mut m = observation.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                            m.running -= 1;
                            m.outstanding -= 1;
                            m.failed |= failed;
                        }
                        if failed {
                            panicked.store(true, Ordering::Release);
                            let hook = observation.failure_hook.lock().unwrap_or_else(|e| e.into_inner()).clone();
                            if let Some(hook) = hook {
                                let _ = catch_unwind(AssertUnwindSafe(|| hook()));
                            }
                        }
                        availability.changed(false);
                    }
                }) {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    drop(sender);
                    for handle in handles {
                        let _ = handle.join();
                    }
                    return Err(error);
                }
            }
        }
        drop(receiver);
        let thread_ids = handles.iter().map(|h| h.thread().id()).collect();
        Ok(Self {
            inner: Arc::new(PoolInner {
                state: Mutex::new(State {
                    sender: Some(sender),
                    handles,
                    phase: Phase::Running,
                }),
                joined: Condvar::new(),
                closed: AtomicBool::new(false),
                panicked,
                thread_ids,
                availability,
                observation,
                refused: std::sync::atomic::AtomicU64::new(0),
                control_contended: AtomicBool::new(false),
            }),
        })
    }
    /// Configure a bounded supervisor lifecycle notification before admission.
    /// This callback is not a job front door and must contain no blocking work.
    pub fn set_failure_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.inner.observation.failure_hook.lock().unwrap_or_else(|e| e.into_inner()) = Some(hook);
    }
    /// Observe fixed control counters without allocation; lifecycle atomics are
    /// sampled independently of execution occupancy.
    pub fn snapshot(&self) -> PoolSnapshot {
        let mut m = *self.inner.observation.snapshot.lock().unwrap_or_else(|e| e.into_inner());
        m.refusals = self.inner.refused.load(Ordering::Relaxed);
        m.closed = self.is_closed();
        m.failed |= self.inner.panicked.load(Ordering::Acquire);
        // A sampler can cause try-lock admission refusal while the pool is idle.
        // Release of that reader must signal the precharged capacity waiters.
        self.inner.availability.changed(false);
        m
    }
    /// Reserve one fixed waiter slot before accepting an eventual close obligation.
    pub fn capacity_waiter(&self) -> io::Result<CapacityWaiter> {
        let mut state = self.inner.availability.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed { return Err(io::Error::new(io::ErrorKind::BrokenPipe, "helper pool closed")); }
        let index = state.occupied.iter().position(|used| !used)
            .ok_or_else(|| io::Error::new(io::ErrorKind::ResourceBusy, "helper capacity waiter slots exhausted"))?;
        state.occupied[index] = true;
        Ok(CapacityWaiter { availability: self.inner.availability.clone(), index, version: state.version })
    }
    /// Whether explicit close has begun; accepted jobs may still be draining.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }
    /// Reject after close; drain accepted jobs and join every worker. Concurrent
    /// callers wait for the same cached outcome. No timeout can cancel a syscall.
    pub fn close_and_join(&self) -> io::Result<()> {
        self.inner.close_and_join()
    }
    /// Called only after dispatch returns the intact, never-executed driver job.
    pub(crate) fn helper_admission_error(&self) -> io::Error {
        if self.is_closed() {
            io::Error::new(io::ErrorKind::BrokenPipe, "helper pool closed")
        } else {
            io::Error::new(io::ErrorKind::ResourceBusy, HelperAdmissionRefused { _private: () })
        }
    }
    /// Nonblocking admission: no thread creation, rendezvous, or owner-side wait.
    /// Full/closed/contended admission returns the original dispatchable intact.
    pub fn dispatch<D: Dispatchable>(&self, job: D) -> Result<(), DispatchError<D>> {
        let refuse = || { let _ = self.inner.refused.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_add(1))); };
        let state = match self.inner.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                self.inner.control_contended.swap(true, Ordering::AcqRel);
                // Close the race where the holder already released and signaled
                // before we marked contention. This one bounded second attempt
                // either owns the released lock or delegates its wake to a holder.
                match self.inner.state.try_lock() {
                    Ok(state) => state,
                    Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
                    Err(std::sync::TryLockError::WouldBlock) => {
                        refuse();
                        return Err(DispatchError(job));
                    }
                }
            }
        };
        let result = self.dispatch_locked(state, job);
        // Both control guards have released before notifying actual contenders.
        // A stable full-queue refusal does not notify itself and cannot busy-loop.
        self.notify_control_release();
        result
    }
    fn notify_control_release(&self) {
        if self.inner.control_contended.swap(false, Ordering::AcqRel) {
            self.inner.availability.changed(false);
        }
    }
    fn dispatch_locked<D: Dispatchable>(
        &self,
        state: std::sync::MutexGuard<'_, State>,
        job: D,
    ) -> Result<(), DispatchError<D>> {
        let refuse = || { let _ = self.inner.refused.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_add(1))); };
        let Some(sender) = state.sender.as_ref() else {
            refuse();
            return Err(DispatchError(job));
        };
        let mut m = match self.inner.observation.snapshot.try_lock() {
            Ok(m) => m,
            Err(_) => { refuse(); return Err(DispatchError(job)); },
        };
        // Include accepted receiver handoffs in the fixed 2*workers envelope.
        if m.outstanding >= m.workers.saturating_mul(2) {
            refuse();
            return Err(DispatchError(job));
        }
        match sender.try_send(Box::new(job) as BoxedDispatchable) {
            Ok(()) => {
                m.queued += 1;
                m.outstanding += 1;
                m.queued_high_water = m.queued_high_water.max(m.queued);
                m.outstanding_high_water = m.outstanding_high_water.max(m.outstanding);
                Ok(())
            },
            Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
                refuse();
                // SAFETY: this trait object was created immediately above from D.
                Err(DispatchError(*unsafe {
                    Box::from_raw(Box::into_raw(job).cast::<D>())
                }))
            }
        }
    }
}

#[cfg(test)]
mod pool_tests {
    use super::*;
    use std::sync::{Barrier, atomic::AtomicUsize, mpsc};
    use std::time::Instant;

    #[test]
    fn held_worker_full_queue_and_concurrent_close_drain_then_join() {
        let pool = AsyncifyPool::try_new(1, Duration::from_secs(60)).unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let count = Arc::new(AtomicUsize::new(0));
        let first = count.clone();
        pool.dispatch(move || {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
            first.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let second = count.clone();
        pool.dispatch(move || {
            second.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
        let rejected = count.clone();
        let before = Instant::now();
        let rejected = pool
            .dispatch(move || {
                rejected.fetch_add(100, Ordering::SeqCst);
            })
            .unwrap_err();
        assert!(before.elapsed() < Duration::from_secs(1));
        drop(rejected); // proves refused job was never executed
        let start = Arc::new(Barrier::new(3));
        let (done_tx, done_rx) = mpsc::channel();
        let mut joins = Vec::new();
        for _ in 0..2 {
            let (pool, start, done_tx) = (pool.clone(), start.clone(), done_tx.clone());
            joins.push(std::thread::spawn(move || {
                start.wait();
                let result = pool.close_and_join();
                done_tx.send(result).unwrap();
            }));
        }
        start.wait();
        assert!(done_rx.recv_timeout(Duration::from_millis(30)).is_err());
        release_tx.send(()).unwrap();
        for _ in 0..2 {
            done_rx
                .recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap();
        }
        for handle in joins {
            handle.join().unwrap();
        }
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert!(pool.is_closed());
        assert!(pool.dispatch(|| {}).is_err());
        pool.close_and_join().unwrap();
    }

    #[test]
    fn job_panic_is_recorded_without_detaching_or_losing_queued_work() {
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        pool.dispatch(move || {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
            panic!("deliberate helper job panic");
        })
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        pool.dispatch(move || done_tx.send(()).unwrap()).unwrap();
        release_tx.send(()).unwrap();
        assert!(pool.close_and_join().is_err());
        done_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(pool.close_and_join().is_err()); // cached idempotent outcome
    }

    #[test]
    fn last_external_drop_joins_and_zero_pool_refuses_owned_job() {
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        pool.dispatch(move || done_tx.send(()).unwrap()).unwrap();
        drop(pool);
        done_rx.try_recv().unwrap();
        let disabled = AsyncifyPool::try_new(0, Duration::ZERO).unwrap();
        assert!(
            disabled
                .dispatch(|| panic!("disabled helper executed"))
                .is_err()
        );
        disabled.close_and_join().unwrap();
    }

    #[test]
    fn observation_reader_release_wakes_idle_refused_dispatch_waiter() {
        struct WakeCount(std::sync::atomic::AtomicUsize);
        impl std::task::Wake for WakeCount {
            fn wake(self: Arc<Self>) { self.0.fetch_add(1, Ordering::Relaxed); }
        }
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let mut waiter = pool.capacity_waiter().unwrap();
        waiter.reset();
        let held = pool.inner.observation.snapshot.lock().unwrap();
        let original = pool.dispatch(|| {}).unwrap_err().into_inner();
        let wake = Arc::new(WakeCount(std::sync::atomic::AtomicUsize::new(0)));
        let waker = std::task::Waker::from(wake.clone());
        let mut cx = std::task::Context::from_waker(&waker);
        let mut wait = Box::pin(waiter.wait());
        assert!(std::future::Future::poll(wait.as_mut(), &mut cx).is_pending());
        let reader = pool.clone();
        let snapshot = std::thread::spawn(move || reader.snapshot());
        drop(held);
        let observed = snapshot.join().unwrap();
        assert_eq!(observed.queued, 0);
        assert_eq!(observed.running, 0);
        assert_eq!(observed.refusals, 1);
        assert!(wake.0.load(Ordering::Relaxed) > 0);
        assert!(std::future::Future::poll(wait.as_mut(), &mut cx).is_ready());
        drop(wait);
        pool.dispatch(original).unwrap();
        pool.close_and_join().unwrap();
    }
    #[test]
    fn actual_control_contender_is_woken_only_after_holder_release() {
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let mut waiter = pool.capacity_waiter().unwrap();
        let held = pool.inner.state.lock().unwrap();
        waiter.reset();
        let returned = pool.dispatch(|| {}).unwrap_err();
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut wait = Box::pin(waiter.wait());
        assert!(Future::poll(wait.as_mut(), &mut cx).is_pending());
        // Reproduce the public dispatch holder's exact unlock→notification order.
        drop(held);
        pool.notify_control_release();
        assert!(Future::poll(wait.as_mut(), &mut cx).is_ready());
        drop(wait);
        pool.dispatch(returned.into_inner()).unwrap();
        pool.close_and_join().unwrap();
    }
    #[test]
    fn stable_full_refusal_does_not_notify_itself() {
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        pool.dispatch(move || {
            started_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        }).unwrap();
        started_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        pool.dispatch(|| {}).unwrap();
        let mut waiter = pool.capacity_waiter().unwrap();
        waiter.reset();
        let returned = pool.dispatch(|| panic!("full pool ran refused input")).unwrap_err();
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut wait = Box::pin(waiter.wait());
        assert!(Future::poll(wait.as_mut(), &mut cx).is_pending());
        let _ = returned;
        drop(wait);
        release_tx.send(()).unwrap();
        pool.close_and_join().unwrap();
    }
    #[test]
    fn contender_without_control_lock_does_not_self_wake_or_run_input() {
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let mut waiter = pool.capacity_waiter().unwrap();
        let held = pool.inner.state.lock().unwrap();
        waiter.reset();
        let returned = pool.dispatch(|| panic!("refused input executed")).unwrap_err();
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut wait = Box::pin(waiter.wait());
        assert!(Future::poll(wait.as_mut(), &mut cx).is_pending());
        let _ = returned;
        drop(wait);
        drop(held);
        pool.close_and_join().unwrap();
    }
    #[test]
    fn typed_refusal_distinguishes_closed_pool_and_real_errors() {
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let error = pool.helper_admission_error();
        assert!(error.get_ref().unwrap().is::<HelperAdmissionRefused>());
        for error in [
            io::Error::from(io::ErrorKind::ResourceBusy),
            io::Error::from(io::ErrorKind::Interrupted),
            io::Error::new(io::ErrorKind::ResourceBusy, "helper admission refused before dispatch"),
        ] {
            assert!(!error.get_ref().is_some_and(|e| e.is::<HelperAdmissionRefused>()));
        }
        pool.close_and_join().unwrap();
        let error = pool.helper_admission_error();
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(!error.get_ref().unwrap().is::<HelperAdmissionRefused>());
    }
    #[cfg(not(stub))]
    fn check_driver_marker(driver_type: crate::DriverType) -> io::Result<()> {
        use compio_buf::BufResult;
        use crate::{Proactor, PushEntry, op::Asyncify};
        let pool = AsyncifyPool::try_new(1, Duration::ZERO)?;
        let mut driver = Proactor::builder().driver_type(driver_type)
            .reuse_thread_pool(pool.clone()).build()?;
        let held = pool.inner.state.lock().unwrap();
        let input = Box::new(vec![3u8, 1, 4, 1, 5]);
        let pointer = input.as_ptr() as usize;
        let runs = Arc::new(AtomicUsize::new(0));
        let job_runs = runs.clone();
        let operation = Asyncify::new(move || {
            job_runs.fetch_add(1, Ordering::SeqCst);
            BufResult(Ok(5), input)
        });
        let mut key = match driver.push(operation) {
            PushEntry::Pending(key) => key,
            PushEntry::Ready(_) => panic!("blocking refusal did not complete through driver"),
        };
        let deadline = Instant::now() + Duration::from_secs(3);
        let BufResult(result, mut returned) = loop {
            assert!(Instant::now() < deadline, "driver lost refused operation completion");
            driver.poll(Some(Duration::from_millis(1)))?;
            match driver.pop(key) {
                PushEntry::Pending(next) => key = next,
                PushEntry::Ready(result) => break result,
            }
        };
        let error = result.unwrap_err();
        assert!(error.get_ref().unwrap().is::<HelperAdmissionRefused>());
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert!(returned.data.is_none());
        drop(held);
        // The driver's terminal completion returned the original still-unrun
        // closure, including its exact owned backing. Execute it only now.
        let BufResult(_, input) = returned.f.take().unwrap()();
        assert_eq!(input.as_ptr() as usize, pointer);
        assert_eq!(input.as_slice(), &[3, 1, 4, 1, 5]);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        drop(driver);
        pool.close_and_join()?;
        Ok(())
    }
    #[cfg(polling)]
    #[test]
    fn polling_driver_returns_exact_unrun_operation_with_typed_refusal() {
        check_driver_marker(crate::DriverType::Poll).unwrap();
    }
    #[cfg(io_uring)]
    #[test]
    fn io_uring_driver_returns_exact_unrun_operation_with_typed_refusal() {
        check_driver_marker(crate::DriverType::IoUring).unwrap();
    }
    #[cfg(windows)]
    #[test]
    fn iocp_driver_returns_exact_unrun_operation_with_typed_refusal() {
        check_driver_marker(crate::DriverType::IOCP).unwrap();
    }
    #[test]
    fn helper_cannot_join_itself_but_supervisor_can_join_it() {
        let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let worker_pool = pool.clone();
        pool.dispatch(move || {
            done_tx.send(worker_pool.close_and_join().is_err()).unwrap();
        })
        .unwrap();
        assert!(done_rx.recv_timeout(Duration::from_secs(3)).unwrap());
        pool.close_and_join().unwrap();
    }
}
