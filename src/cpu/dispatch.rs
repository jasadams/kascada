//! Preclaimed dispatch custody; temporary queue contention is not quota pressure.
use super::*;
use futures_util::task::AtomicWaker;
use std::{
    cell::RefCell,
    ops::{Deref, DerefMut},
    rc::Rc,
    sync::{
        MutexGuard, TryLockError,
        atomic::{AtomicBool, Ordering},
    },
};

pub(super) struct WaitCell {
    pub(super) occupied: AtomicBool,
    wake: AtomicWaker,
}
impl WaitCell {
    pub(super) fn new() -> Self {
        Self {
            occupied: AtomicBool::new(false),
            wake: AtomicWaker::new(),
        }
    }
}
pub(super) struct QueueGuard<'a> {
    guard: Option<MutexGuard<'a, Queue>>,
    shared: &'a Shared,
}
impl Deref for QueueGuard<'_> {
    type Target = Queue;
    fn deref(&self) -> &Queue {
        self.guard.as_ref().unwrap()
    }
}
impl DerefMut for QueueGuard<'_> {
    fn deref_mut(&mut self) -> &mut Queue {
        self.guard.as_mut().unwrap()
    }
}
impl Drop for QueueGuard<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.shared.notify_dispatch();
    }
}
impl Shared {
    pub(super) fn queue_lock(&self) -> QueueGuard<'_> {
        let guard = self.queue.lock().unwrap_or_else(|error| {
            self.notification_failed.store(true, Ordering::Release);
            self.closed.store(true, Ordering::Release);
            self.wake_worker();
            error.into_inner()
        });
        QueueGuard {
            guard: Some(guard),
            shared: self,
        }
    }
    fn queue_try_lock(&self) -> Option<QueueGuard<'_>> {
        let guard = match self.queue.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return None,
            Err(TryLockError::Poisoned(error)) => {
                self.notification_failed.store(true, Ordering::Release);
                self.closed.store(true, Ordering::Release);
                self.wake_worker();
                error.into_inner()
            }
        };
        Some(QueueGuard {
            guard: Some(guard),
            shared: self,
        })
    }
    fn release_waiter(&self, slot: usize) -> bool {
        let cell = &self.waiters[slot];
        let wake = cell.wake.take();
        cell.occupied.store(false, Ordering::Release);
        catch_unwind(AssertUnwindSafe(|| drop(wake))).is_ok()
    }
    fn notify_dispatch(&self) {
        for cell in &self.waiters {
            if cell.occupied.load(Ordering::Acquire)
                && catch_unwind(AssertUnwindSafe(|| cell.wake.wake())).is_err()
            {
                self.notification_failed.store(true, Ordering::Release);
                self.wake_worker();
            }
        }
    }
    pub(super) fn wake_worker(&self) {
        if let Some(worker) = self.worker_thread.get() {
            worker.unpark();
        }
    }
}
pub(super) struct Ready {
    job: Option<Job>,
    cancelled: bool,
    wake: Option<Waker>,
    completion: LeasedArc<Completion>,
    _layout: Lease,
}
pub(super) struct DispatchBuilder {
    pub(super) ready: Rc<RefCell<Ready>>,
}
impl DispatchBuilder {
    #[cfg(test)]
    pub(super) fn layout_charge(&self) -> Capacity {
        self.ready.borrow()._layout.charge()
    }

    fn notify(&self, wake: Option<Waker>) {
        if let Some(wake) = wake
            && catch_unwind(AssertUnwindSafe(|| wake.wake())).is_err()
        {
            self.ready
                .borrow()
                .completion
                .get()
                .owner
                .report_cpu_notification_failure();
        }
    }

    pub(super) fn publish(self, job: Job) {
        let wake = {
            let mut ready = self.ready.borrow_mut();
            assert!(!ready.cancelled && ready.job.is_none());
            ready.job = Some(job);
            ready.wake.take()
        };
        self.notify(wake);
        // Drop is harmless once publication has transferred custody.
    }
}
impl Drop for DispatchBuilder {
    fn drop(&mut self) {
        let wake = {
            let mut ready = self.ready.borrow_mut();
            ready.cancelled = true;
            ready.wake.take()
        };
        self.notify(wake);
    }
}
struct DispatchWatcher {
    ready: Rc<RefCell<Ready>>,
    shared: LeasedArc<Shared>,
    completion: LeasedArc<Completion>,
    slot: Option<usize>,
    job: Option<Job>,
    dispatched: bool,
}
impl DispatchWatcher {
    fn unregister(&mut self) {
        if let Some(slot) = self.slot.take()
            && !self.shared.get().release_waiter(slot)
        {
            self.completion
                .get()
                .owner
                .report_cpu_notification_failure();
        }
    }
    fn terminal(&mut self, failure: CpuFailure) {
        self.unregister();
        if let Some(mut job) = self.job.take() {
            job.complete(Some(failure), false);
            let completion = job.retire();
            if !completion.get().retire_execution() {
                completion.get().owner.report_cpu_notification_failure();
            }
        }
        self.dispatched = true;
    }
}
impl Future for DispatchWatcher {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if !self.dispatched && self.job.is_none() {
            let mut ready = self.ready.borrow_mut();
            if let Some(job) = ready.job.take() {
                drop(ready);
                self.job = Some(job);
            } else if ready.cancelled {
                drop(ready);
                self.unregister();
                self.dispatched = true;
            } else {
                ready.wake = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        if !self.dispatched {
            let this = self.as_mut().get_mut();
            let shared = this.shared.get();
            shared.waiters[this.slot.unwrap()].wake.register(cx.waker());
            // Registration precedes recheck; all queue guard releases notify.
            let Some(mut queue) = shared.queue_try_lock() else {
                return Poll::Pending;
            };
            if queue.closed || queue.failed || shared.notification_failed.load(Ordering::Acquire) {
                let failure = if queue.failed || shared.notification_failed.load(Ordering::Acquire)
                {
                    CpuFailure::WorkerPanicked
                } else {
                    CpuFailure::Closed
                };
                drop(queue);
                this.terminal(failure);
            } else {
                assert!(
                    queue.len < shared.job_limit,
                    "credited CPU job fits bounded queue"
                );
                let index = (queue.head + queue.len) % MAX_JOBS;
                queue.jobs[index] = this.job.take();
                queue.len += 1;
                queue.queued_high_water = queue.queued_high_water.max(queue.len);
                drop(queue);
                shared.wake_worker();
                this.unregister();
                this.dispatched = true;
            }
        }
        let mut state = self
            .completion
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.terminal && state.execution_retired {
            Poll::Ready(Ok(()))
        } else {
            state.drain_waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
impl Drop for DispatchWatcher {
    fn drop(&mut self) {
        if let Some(job) = self.ready.borrow_mut().job.take() {
            self.job = Some(job);
        }
        self.terminal(CpuFailure::WorkerPanicked);
        let wake = self
            .completion
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain_waker
            .take();
        if catch_unwind(AssertUnwindSafe(|| drop(wake))).is_err() {
            self.completion
                .get()
                .owner
                .report_cpu_notification_failure();
        }
    }
}
impl CpuHandle {
    pub(super) fn prepare_dispatch(
        ctx: &ShardContext,
        shared: &LeasedArc<Shared>,
        job: &Job,
    ) -> Result<DispatchBuilder, CpuFailure> {
        let shared = shared.try_clone().map_err(|_| CpuFailure::Pressure)?;
        let completion = job
            .completion
            .try_clone()
            .map_err(|_| CpuFailure::Pressure)?;
        let layout = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (size_of::<RefCell<Ready>>()
                    + 2 * size_of::<usize>()
                    + size_of::<DispatchBuilder>()) as u64,
                1,
            ))
            .map_err(|_| CpuFailure::Pressure)?;
        let permit = ctx
            .reserve_task(size_of::<DispatchWatcher>())
            .map_err(|_| CpuFailure::Pressure)?;
        let ready_completion = completion.try_clone().map_err(|_| CpuFailure::Pressure)?;
        let slot = shared
            .get()
            .waiters
            .iter()
            .position(|cell| {
                cell.occupied
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            })
            .ok_or(CpuFailure::Pressure)?;
        let ready = Rc::new(RefCell::new(Ready {
            job: None,
            cancelled: false,
            wake: None,
            completion: ready_completion,
            _layout: layout,
        }));
        let watcher = DispatchWatcher {
            ready: ready.clone(),
            shared,
            completion,
            slot: Some(slot),
            job: None,
            dispatched: false,
        };
        permit.launch(watcher).map_err(|_| CpuFailure::Pressure)?;
        Ok(DispatchBuilder { ready })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BrokerConfig;
    use std::time::{Duration, Instant};
    fn standalone() -> (CpuPool, Arc<MemoryBudgets>, Arc<CountBudgets>) {
        let config = BrokerConfig::default().validate().unwrap();
        let memory = Arc::new(MemoryBudgets::new(&config));
        let counts = Arc::new(CountBudgets::new(&config));
        (
            CpuPool::start(&config, &memory, &counts).unwrap(),
            memory,
            counts,
        )
    }
    fn retired(pool: CpuPool, memory: Arc<MemoryBudgets>, counts: Arc<CountBudgets>) {
        drop(pool);
        for kind in Pool::ALL {
            assert_eq!(memory.pool(kind).used(), Capacity::ZERO);
        }
        for kind in Count::ALL {
            assert_eq!(counts.budget(kind).used(), Capacity::ZERO);
        }
    }
    #[test]
    fn poisoned_queue_is_recovered_and_supervised_instead_of_permanent_pending() {
        let (mut pool, memory, counts) = standalone();
        let handle = pool.handle().unwrap();
        let shared = handle.shared.get();
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _guard = shared.queue.lock().unwrap();
                panic!("qualification queue poison");
            }))
            .is_err()
        );
        // The worker can recover and hold the poisoned mutex concurrently.
        // This supervisor-side check may wait; dispatch itself must not block.
        drop(shared.queue_lock());
        assert!(shared.notification_failed.load(Ordering::Acquire));
        assert!(pool.close_and_join().is_err());
        drop(handle);
        retired(pool, memory, counts);
    }
    #[test]
    fn contended_poison_wakes_dispatch_to_terminal_failure_and_retires() {
        use crate::{
            runtime::Foundation,
            worker_config::{
                CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy,
                WorkerOptions, apply_current_affinity,
            },
        };
        use std::sync::{atomic::AtomicUsize, mpsc};
        struct CountWake(AtomicUsize);
        impl std::task::Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::AcqRel);
            }
        }
        let config = BrokerConfig::default().validate().unwrap();
        let workers = WorkerOptions {
            driver: match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
                Ok("native") => DriverMode::Native,
                _ => DriverMode::Polling,
            },
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(
            &config,
            CpuEnvironment {
                allowed_cpus: apply_current_affinity(None).unwrap(),
                visible_quotas: vec![],
                quota_discovery: QuotaDiscovery::VisibleHierarchy,
                provenance: "CPU poisoned dispatch contention fixture".into(),
            },
        )
        .unwrap();
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let mut foundation = Foundation::start(workers, move |ctx| {
            let done_tx = done_tx.clone();
            async move {
                if ctx.shard() == 0 {
                    let handle = ctx.cpu();
                    let input = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 9)
                        .unwrap()
                        .try_share(ctx.memory().pool(Pool::Ingress))
                        .unwrap();
                    let (job, receipt) = handle
                        .prepare(&ctx, CpuWork::Checksum { input, range: 0..9 })
                        .map_err(|(_, e)| WorkerError(e.to_string()))?;
                    // Keep the watcher local so its first poll is ordered against
                    // the held mutex, independently of executor scheduling.
                    let permit = ctx.reserve_task(size_of::<DispatchWatcher>()).unwrap();
                    let layout = ctx
                        .memory()
                        .pool(Pool::Native)
                        .try_reserve(Capacity::new(
                            (size_of::<RefCell<Ready>>()
                                + 2 * size_of::<usize>()
                                + size_of::<DispatchBuilder>()) as u64,
                            1,
                        ))
                        .unwrap();
                    let ready = Rc::new(RefCell::new(Ready {
                        job: None,
                        cancelled: false,
                        wake: None,
                        completion: job.completion.try_clone().unwrap(),
                        _layout: layout,
                    }));
                    let shared = handle.shared.try_clone().unwrap();
                    let slot = shared
                        .get()
                        .waiters
                        .iter()
                        .position(|cell| {
                            cell.occupied
                                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                        })
                        .unwrap();
                    let mut watcher = DispatchWatcher {
                        ready,
                        shared,
                        completion: job.completion.try_clone().unwrap(),
                        slot: Some(slot),
                        job: Some(job),
                        dispatched: false,
                    };
                    let held_shared = handle.shared.try_clone().unwrap();
                    let wakes = Arc::new(CountWake(AtomicUsize::new(0)));
                    let wake = Waker::from(wakes.clone());
                    thread::scope(|scope| {
                        let (held_tx, held_rx) = mpsc::sync_channel(0);
                        let (release_tx, release_rx) = mpsc::sync_channel(0);
                        let holder = scope.spawn(move || {
                            assert!(
                                catch_unwind(AssertUnwindSafe(|| {
                                    let _guard = held_shared.get().queue.lock().unwrap();
                                    panic!("qualification concurrent queue poison");
                                }))
                                .is_err()
                            );
                            let guard = held_shared.get().queue_lock();
                            held_tx.send(()).unwrap();
                            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                            drop(guard);
                        });
                        held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                        let mut cx = Context::from_waker(&wake);
                        assert!(Pin::new(&mut watcher).poll(&mut cx).is_pending());
                        assert!(watcher.job.is_some(), "contention retains accepted custody");
                        assert!(!watcher.dispatched);
                        assert_eq!(wakes.0.load(Ordering::Acquire), 0);
                        release_tx.send(()).unwrap();
                        holder.join().unwrap();
                        assert!(
                            wakes.0.load(Ordering::Acquire) > 0,
                            "unlock wakes pending dispatch"
                        );
                    });
                    watcher.await?;
                    drop(permit);
                    let completion = receipt.await;
                    assert!(matches!(
                        completion.value(),
                        CpuValue::Failed(CpuFailure::WorkerPanicked)
                    ));
                    drop(completion);
                    done_tx.send(()).unwrap();
                }
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        let done = done_rx.recv_timeout(Duration::from_secs(10));
        let report = foundation.drain(Duration::from_secs(10)).unwrap();
        done.unwrap();
        assert!(
            report.failure.is_some(),
            "queue poison must reach supervision"
        );
        for kind in Pool::ALL {
            assert_eq!(
                foundation.memory().pool(kind).used(),
                Capacity::ZERO,
                "{kind:?}"
            );
        }
        for kind in Count::ALL {
            assert_eq!(
                foundation.counts().budget(kind).used(),
                Capacity::ZERO,
                "{kind:?}"
            );
        }
    }
    #[test]
    fn queue_unlock_before_waiter_registration_is_rechecked_without_lost_wake() {
        let (mut pool, memory, counts) = standalone();
        let handle = pool.handle().unwrap();
        let shared = handle.shared.get();
        shared.waiters[0].occupied.store(true, Ordering::Release);
        drop(shared.queue_lock());
        shared.waiters[0].wake.register(Waker::noop());
        let deadline = Instant::now() + Duration::from_secs(10);
        // Actual dispatch performs this try-lock after registration. A release
        // before registration needs no remembered callback because recheck wins.
        loop {
            if let Some(guard) = shared.queue_try_lock() {
                drop(guard);
                break;
            }
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        shared.waiters[0].wake.take();
        shared.waiters[0].occupied.store(false, Ordering::Release);
        pool.close_and_join().unwrap();
        drop(handle);
        retired(pool, memory, counts);
    }
    #[test]
    fn final_close_wake_panic_reports_failure_after_actual_unlock() {
        struct PanicWake;
        impl std::task::Wake for PanicWake {
            fn wake(self: Arc<Self>) {
                panic!("qualification dispatch wake panic");
            }
        }
        let (mut pool, memory, counts) = standalone();
        let handle = pool.handle().unwrap();
        let shared = handle.shared.get();
        let mut queue = shared.queue_lock();
        shared.waiters[0].occupied.store(true, Ordering::Release);
        shared.waiters[0]
            .wake
            .register(&Waker::from(Arc::new(PanicWake)));
        queue.closed = true;
        shared.closed.store(true, Ordering::Release);
        drop(queue);
        assert!(shared.notification_failed.load(Ordering::Acquire));
        assert!(pool.close_and_join().is_err());
        shared.waiters[0].occupied.store(false, Ordering::Release);
        drop(handle);
        retired(pool, memory, counts);
    }
    #[test]
    fn panicking_waiter_destructor_cannot_leak_the_fixed_slot() {
        struct PanicDrop(AtomicBool);
        impl std::task::Wake for PanicDrop {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Release);
            }
        }
        impl Drop for PanicDrop {
            fn drop(&mut self) {
                panic!("qualification callback destructor");
            }
        }
        let (mut pool, memory, counts) = standalone();
        let handle = pool.handle().unwrap();
        let shared = handle.shared.get();
        let guard = shared.queue_lock();
        shared.waiters[0].occupied.store(true, Ordering::Release);
        let wake = Waker::from(Arc::new(PanicDrop(AtomicBool::new(false))));
        shared.waiters[0].wake.register(&wake);
        drop(wake);
        assert!(!shared.release_waiter(0));
        assert!(
            !shared.waiters[0].occupied.swap(true, Ordering::AcqRel),
            "slot reusable despite callback destructor panic"
        );
        assert!(shared.release_waiter(0));
        drop(guard);
        pool.close_and_join().unwrap();
        drop(handle);
        retired(pool, memory, counts);
    }
}
