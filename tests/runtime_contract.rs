//! Public lifecycle checks on real polling runtimes, not Kafka/storage/I/O-adapter proof.
use kascada::config::BrokerConfig;
use kascada::runtime::{Foundation, OwnerToken, Phase, ShardContext, Stop, WorkerError};
use kascada::worker_config::{
    CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy, ValidatedWorkers,
    WorkerOptions, apply_current_affinity,
};
use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::task::{Context, Poll};
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(5);

struct HeldHelper(Arc<(Mutex<bool>, Condvar)>);
impl Drop for HeldHelper {
    fn drop(&mut self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }
}

#[test]
fn startup_helper_tail_stays_funded_after_runtime_exit_until_actual_helper_join() {
    use kascada::resources::{Capacity, Count, Pool};
    let file = std::fs::File::open(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml")).unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let helper_gate = gate.clone();
    let returned = Arc::new(AtomicBool::new(false));
    let helper_returned = returned.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    // Cleanup must release the helper before Foundation's destructor joins it,
    // including assertion failures. Declare the release guard after Foundation.
    let mut foundation = Foundation::start(workers(1, None), move |ctx| {
        let (gate, returned, tx) = (helper_gate.clone(), helper_returned.clone(), tx.clone());
        let file = file.try_clone().unwrap();
        async move {
            ctx.file_helpers()
                .dispatch(move || {
                    file.sync_all().unwrap();
                    tx.try_send(()).unwrap();
                    let (lock, condition) = &*gate;
                    let mut released = lock.lock().unwrap();
                    while !*released {
                        released = condition.wait(released).unwrap();
                    }
                    returned.store(true, Ordering::Release);
                })
                .map_err(|_| error("held helper dispatch refused"))?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let release = HeldHelper(gate);
    rx.recv_timeout(DEADLINE).unwrap();
    assert!(foundation.drain(Duration::from_millis(20)).is_err());
    let start = std::time::Instant::now();
    while foundation.snapshot().runtimes_live != 0 && start.elapsed() < DEADLINE {
        std::thread::sleep(Duration::from_millis(1));
    }
    let snapshot = foundation.snapshot();
    assert_eq!(snapshot.runtimes_live, 0);
    assert_eq!(snapshot.owners_finished, 0);
    assert!(!returned.load(Ordering::Acquire));
    // One helper's fixed tail grant has nine allocation slots. The runtime is
    // gone, but its actual helper job and pool join are still outstanding.
    assert!(foundation.memory().pool(Pool::Native).used().items >= 9);
    drop(release);
    assert!(foundation.drain(DEADLINE).unwrap().failure.is_none());
    assert!(returned.load(Ordering::Acquire));
    assert_eq!(foundation.snapshot().owners_finished, 1);
    assert_eq!(
        foundation.memory().pool(Pool::Native).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::ZERO
    );
}
fn workers(shards: u64, operations: Option<u64>) -> ValidatedWorkers {
    let mut raw = BrokerConfig {
        shards,
        ..Default::default()
    };
    if let Some(n) = operations {
        raw.limits.operations = n;
        raw.limits.partition_operations = n;
        raw.limits.group_frames = n;
    }
    let config = raw.validate().unwrap();
    WorkerOptions { driver: DriverMode::Polling, startup_policy: StartupPolicy::Fail, affinity: None, cpu_policy: CpuPolicy::AllowSharing }
        .validate(&config, CpuEnvironment {
            allowed_cpus: apply_current_affinity(None).unwrap(), visible_quotas: vec![],
            quota_discovery: QuotaDiscovery::VisibleHierarchy,
            provenance: "runtime test actual CPU mask; injected unlimited quota snapshot, not quota qualification".into(),
        }).unwrap()
}
fn error(message: impl ToString) -> WorkerError {
    WorkerError(message.to_string())
}

#[test]
fn two_real_owners_keep_non_send_state_and_tasks_on_reported_threads() {
    let (tx, rx) = mpsc::sync_channel(16);
    let mut foundation = Foundation::start(workers(2, None), move |ctx| {
        let tx = tx.clone();
        let marker = Rc::new(Cell::new(0usize)); // constructed inside owner; !Send future
        async move {
            let initial = std::thread::current().id();
            for _ in 0..2 {
                let (marker, tx, child) = (marker.clone(), tx.clone(), ctx.clone());
                ctx.spawn(async move {
                    for _ in 0..3 {
                        compio::time::sleep(Duration::from_millis(1)).await;
                        marker.set(marker.get() + 1);
                    }
                    tx.try_send((child.shard(), initial, std::thread::current().id()))
                        .map_err(error)?;
                    Ok(())
                })
                .map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    assert_eq!(foundation.phase(), Phase::Ready);
    let reports = foundation.reports();
    assert_eq!(reports.len(), 2);
    assert_ne!(reports[0].thread, reports[1].thread);
    for report in &reports {
        assert_eq!(report.driver, DriverMode::Polling);
    }
    for _ in 0..4 {
        let (shard, initial, after) = rx.recv_timeout(DEADLINE).unwrap();
        assert_eq!(
            initial,
            reports.iter().find(|r| r.shard == shard).unwrap().thread
        );
        assert_eq!(after, initial);
    }
    let drained = foundation.drain(DEADLINE).unwrap();
    assert!(drained.failure.is_none());
    assert_eq!(foundation.phase(), Phase::Joined);
    assert!(foundation.token(0).is_none());
}

#[test]
fn wrong_shard_and_previous_runtime_tokens_are_rejected_without_reusing_authority() {
    let tokens = Arc::new(Mutex::new(None::<Vec<OwnerToken>>));
    let (tx, rx) = mpsc::sync_channel(2);
    let mut first = Foundation::start(workers(2, None), {
        let tokens = tokens.clone();
        move |ctx| {
            let (tokens, tx) = (tokens.clone(), tx.clone());
            async move {
                loop {
                    let snapshot = tokens.lock().unwrap().clone();
                    if let Some(all) = snapshot {
                        let own_valid = ctx.validate(&all[ctx.shard()]).is_ok();
                        let other_invalid = ctx.validate(&all[1 - ctx.shard()]).is_err();
                        tx.try_send((own_valid, other_invalid)).map_err(error)?;
                        break;
                    }
                    if ctx.is_closing() {
                        return Ok(());
                    }
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                ctx.stop()?.await;
                Ok(())
            }
        }
    })
    .unwrap();
    let old = first.token(0).unwrap();
    *tokens.lock().unwrap() = Some(vec![old.clone(), first.token(1).unwrap()]);
    for _ in 0..2 {
        assert_eq!(rx.recv_timeout(DEADLINE).unwrap(), (true, true));
    }
    first.drain(DEADLINE).unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut second = Foundation::start(workers(1, None), move |ctx| {
        let (old, tx) = (old.clone(), tx.clone());
        async move {
            tx.try_send((
                ctx.validate(&old).is_err(),
                ctx.validate(&ctx.token()).is_ok(),
            ))
            .map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    assert_eq!(rx.recv_timeout(DEADLINE).unwrap(), (true, true));
    second.drain(DEADLINE).unwrap();
}

async fn registered_stop(ctx: ShardContext, tx: mpsc::SyncSender<()>) -> Result<(), WorkerError> {
    let mut stop = std::pin::pin!(ctx.stop()?);
    let mut registered = false;
    std::future::poll_fn(|cx| {
        let polled = stop.as_mut().poll(cx);
        if polled.is_pending() && !registered {
            tx.try_send(()).unwrap();
            registered = true;
        }
        polled
    })
    .await;
    Ok(())
}

#[test]
fn close_wakes_root_and_every_polled_child_stop_waiter() {
    let (tx, rx) = mpsc::sync_channel(3);
    let completed = Arc::new(AtomicUsize::new(0));
    let mut foundation = Foundation::start(workers(1, Some(2)), {
        let completed = completed.clone();
        move |ctx| {
            let (tx, completed) = (tx.clone(), completed.clone());
            async move {
                for _ in 0..2 {
                    let (ctx_child, tx, completed) = (ctx.clone(), tx.clone(), completed.clone());
                    ctx.spawn(async move {
                        registered_stop(ctx_child, tx).await?;
                        completed.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .map_err(error)?;
                }
                registered_stop(ctx, tx).await?;
                completed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
    })
    .unwrap();
    for _ in 0..3 {
        rx.recv_timeout(DEADLINE).unwrap();
    }
    let drained = foundation.drain(DEADLINE).unwrap();
    assert!(drained.failure.is_none());
    assert_eq!(completed.load(Ordering::SeqCst), 3);
}

#[test]
fn bounded_stop_slots_and_task_handles_reject_pressure_and_reuse_dropped_slots() {
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(1, Some(2)), move |ctx| {
        let tx = tx.clone();
        async move {
            let mut stops = Vec::new();
            for _ in 0..3 {
                stops.push(ctx.stop()?);
            }
            let denied = ctx.stop().is_err();
            drop(stops.pop());
            let reused = ctx.stop().is_ok();
            drop(stops);
            for _ in 0..2 {
                let child = ctx.clone();
                ctx.spawn(async move {
                    child.stop()?.await;
                    Ok(())
                })
                .map_err(error)?;
            }
            let third_denied = ctx.spawn(async { Ok(()) }).is_err();
            tx.try_send((denied, reused, third_denied)).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    assert_eq!(rx.recv_timeout(DEADLINE).unwrap(), (true, true, true));
    assert!(foundation.drain(DEADLINE).unwrap().failure.is_none());
}

#[test]
fn drain_timeout_keeps_ownership_until_accepted_child_finishes() {
    let release = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(1, None), {
        let (release, completed) = (release.clone(), completed.clone());
        move |ctx| {
            let (release, completed, tx) = (release.clone(), completed.clone(), tx.clone());
            async move {
                let child = ctx.clone();
                ctx.spawn(async move {
                    child.stop()?.await;
                    while !release.load(Ordering::SeqCst) {
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                    completed.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .map_err(error)?;
                tx.try_send(()).map_err(error)?;
                ctx.stop()?.await;
                Ok(())
            }
        }
    })
    .unwrap();
    rx.recv_timeout(DEADLINE).unwrap();
    let timed_out = foundation.drain(Duration::ZERO).is_err();
    let closed_token = foundation.token(0).is_none();
    let completed_before_release = completed.load(Ordering::SeqCst);
    // Release before assertions: a failed oracle must not strand Foundation::Drop.
    release.store(true, Ordering::SeqCst);
    let drained = foundation.drain(DEADLINE).unwrap();
    assert!(timed_out);
    assert!(closed_token);
    assert!(!completed_before_release);
    assert!(completed.load(Ordering::SeqCst));
    assert!(drained.failure.is_none());
    assert_eq!(foundation.phase(), Phase::Joined);
}

#[test]
fn child_panic_closes_global_admission_and_drains_stop_woken_siblings() {
    let completed = Arc::new(AtomicBool::new(false));
    let trigger = Arc::new(AtomicBool::new(false));
    let (ready_tx, ready_rx) = mpsc::sync_channel(2);
    let mut foundation = Foundation::start(workers(2, None), {
        let (completed, trigger) = (completed.clone(), trigger.clone());
        move |ctx| {
            let (completed, trigger, ready_tx) =
                (completed.clone(), trigger.clone(), ready_tx.clone());
            async move {
                if ctx.shard() == 0 {
                    ctx.spawn(async move {
                        while !trigger.load(Ordering::SeqCst) {
                            compio::time::sleep(Duration::from_millis(1)).await;
                        }
                        panic!("intentional child poll panic");
                    })
                    .map_err(error)?;
                } else {
                    let child = ctx.clone();
                    ctx.spawn(async move {
                        child.stop()?.await;
                        completed.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                    .map_err(error)?;
                }
                ready_tx.try_send(()).map_err(error)?;
                ctx.stop()?.await;
                Ok(())
            }
        }
    })
    .unwrap();
    for _ in 0..2 {
        ready_rx.recv_timeout(DEADLINE).unwrap();
    }
    trigger.store(true, Ordering::SeqCst);
    // Waiting for global failure rather than initiating close is essential here.
    let start = std::time::Instant::now();
    while foundation.phase() == Phase::Ready && start.elapsed() < DEADLINE {
        std::thread::sleep(Duration::from_millis(1));
    }
    let failed = foundation.phase() == Phase::Failed;
    let closed = foundation.token(1).is_none();
    let drained = foundation.drain(DEADLINE).unwrap();
    assert!(failed);
    assert!(closed);
    assert!(drained.failure.is_some());
    assert!(completed.load(Ordering::SeqCst));
}

struct PanicOnDrop {
    stop: Stop,
}
impl Future for PanicOnDrop {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.stop).poll(cx).map(|()| Ok(()))
    }
}
impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("intentional root future destructor panic");
    }
}

#[test]
fn root_future_destructor_panic_does_not_cancel_admitted_children() {
    let completed = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(1, None), {
        let completed = completed.clone();
        move |ctx| {
            let (completed, tx, child) = (completed.clone(), tx.clone(), ctx.clone());
            ctx.spawn(async move {
                child.stop()?.await;
                completed.store(true, Ordering::SeqCst);
                Ok(())
            })
            .unwrap();
            tx.try_send(()).unwrap();
            PanicOnDrop {
                stop: ctx.stop().unwrap(),
            }
        }
    })
    .unwrap();
    rx.recv_timeout(DEADLINE).unwrap();
    let drained = foundation.drain(DEADLINE).unwrap();
    assert!(drained.failure.is_some());
    assert!(completed.load(Ordering::SeqCst));
    assert_eq!(foundation.phase(), Phase::Failed);
}

#[test]
fn partial_startup_affinity_failure_never_runs_factories_and_can_start_again() {
    let actual = apply_current_affinity(None).unwrap();
    let fake = (0..libc::CPU_SETSIZE as usize)
        .find(|cpu| !actual.contains(cpu))
        .expect("fixture requires a CPU outside the inherited mask");
    let mut snapshot = actual.clone();
    snapshot.push(fake);
    let config = BrokerConfig {
        shards: 2,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let invalid_actual =
        WorkerOptions {
            driver: DriverMode::Polling,
            startup_policy: StartupPolicy::Fail,
            affinity: Some(vec![actual[0], fake]),
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(
            &config,
            CpuEnvironment {
                allowed_cpus: snapshot,
                visible_quotas: vec![],
                quota_discovery: QuotaDiscovery::VisibleHierarchy,
                provenance:
                    "injected stale affinity snapshot; actual inherited mask rechecked by owners"
                        .into(),
            },
        )
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let rejected = Foundation::start(invalid_actual, {
        let calls = calls.clone();
        move |ctx| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                ctx.stop()?.await;
                Ok(())
            }
        }
    });
    let rejected = match rejected {
        Ok(mut runtime) => {
            runtime.drain(DEADLINE).unwrap();
            panic!("invalid actual affinity accepted")
        }
        Err(error) => error,
    };
    assert!(rejected.0.contains("affinity"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    // Returning from failed startup joins the verified sibling before this new run.
    let mut next = Foundation::start(workers(1, None), |ctx| async move {
        ctx.stop()?.await;
        Ok(())
    })
    .unwrap();
    assert!(next.drain(DEADLINE).unwrap().failure.is_none());
}

#[test]
fn ordinary_root_error_closes_and_drains_the_other_owners_child() {
    let trigger = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::sync_channel(2);
    let mut foundation = Foundation::start(workers(2, None), {
        let trigger = trigger.clone();
        let completed = completed.clone();
        move |ctx| {
            let (trigger, completed, tx) = (trigger.clone(), completed.clone(), tx.clone());
            async move {
                if ctx.shard() == 1 {
                    let child = ctx.clone();
                    ctx.spawn(async move {
                        child.stop()?.await;
                        completed.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                    .map_err(error)?;
                }
                tx.try_send(()).map_err(error)?;
                if ctx.shard() == 0 {
                    while !trigger.load(Ordering::SeqCst) {
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(error("intentional ordinary root error"))
                } else {
                    ctx.stop()?.await;
                    Ok(())
                }
            }
        }
    })
    .unwrap();
    for _ in 0..2 {
        rx.recv_timeout(DEADLINE).unwrap();
    }
    trigger.store(true, Ordering::SeqCst);
    let start = std::time::Instant::now();
    while foundation.phase() == Phase::Ready && start.elapsed() < DEADLINE {
        std::thread::sleep(Duration::from_millis(1));
    }
    let failed = foundation.phase() == Phase::Failed;
    let result = foundation.drain(DEADLINE).unwrap();
    assert!(failed);
    assert!(
        result
            .failure
            .unwrap()
            .0
            .contains("intentional ordinary root error")
    );
    assert!(completed.load(Ordering::SeqCst));
}

#[test]
fn child_future_destructor_panic_does_not_skip_other_admitted_children() {
    let completed = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(1, None), {
        let completed = completed.clone();
        move |ctx| {
            let (completed, tx) = (completed.clone(), tx.clone());
            async move {
                let child = ctx.clone();
                ctx.spawn(async move {
                    child.stop()?.await;
                    completed.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .map_err(error)?;
                ctx.spawn(PanicOnDrop { stop: ctx.stop()? })
                    .map_err(error)?;
                tx.try_send(()).map_err(error)?;
                ctx.stop()?.await;
                Ok(())
            }
        }
    })
    .unwrap();
    rx.recv_timeout(DEADLINE).unwrap();
    let result = foundation.drain(DEADLINE).unwrap();
    assert!(result.failure.is_some());
    assert!(completed.load(Ordering::SeqCst));
    assert_eq!(foundation.phase(), Phase::Failed);
}

struct OversizedRoot([u8; 70 * 1024]);
impl Future for OversizedRoot {
    type Output = Result<(), WorkerError>;
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        assert_eq!(self.0[0], 0);
        Poll::Ready(Ok(()))
    }
}
#[test]
fn oversized_root_future_is_rejected_before_factory_construction() {
    let calls = Arc::new(AtomicUsize::new(0));
    let result = Foundation::start(workers(1, None), {
        let calls = calls.clone();
        move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            OversizedRoot([0; 70 * 1024])
        }
    });
    let error = match result {
        Err(error) => error,
        Ok(mut runtime) => {
            runtime.drain(DEADLINE).unwrap();
            panic!("oversized future accepted")
        }
    };
    assert!(error.0.contains("representation allowance"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn every_owner_reuses_foundation_budgets_and_tracked_tasks_hold_global_credit() {
    use kascada::resources::{Budget, Capacity, Count, Pool};
    let (tx, rx) = mpsc::sync_channel(2);
    let release = Arc::new(AtomicBool::new(false));
    let owner_release = release.clone();
    let mut foundation = Foundation::start(workers(2, None), move |ctx| {
        let tx = tx.clone();
        let release = owner_release.clone();
        async move {
            while !release.load(Ordering::Acquire) {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let child = ctx.clone();
            ctx.spawn(async move {
                child.stop()?.await;
                Ok(())
            })
            .map_err(error)?;
            let memory: [Budget; 8] =
                std::array::from_fn(|i| ctx.memory().pool(Pool::ALL[i]).clone());
            let counts: [Budget; Count::ALL.len()] =
                std::array::from_fn(|i| ctx.counts().budget(Count::ALL[i]).clone());
            tx.try_send((ctx.shard(), memory, counts)).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let baseline = foundation.memory().pool(Pool::Native).used();
    release.store(true, Ordering::Release);
    let mut seen = [false; 2];
    for _ in 0..2 {
        let (shard, memory, counts) = rx.recv_timeout(DEADLINE).unwrap();
        assert!(!seen[shard]);
        seen[shard] = true;
        for (pool, owner) in Pool::ALL.into_iter().zip(memory) {
            assert!(foundation.memory().pool(pool).same_budget(&owner));
        }
        for (count, owner) in Count::ALL.into_iter().zip(counts) {
            assert!(foundation.counts().budget(count).same_budget(&owner));
        }
    }
    assert_eq!(seen, [true; 2]);
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::new(0, 2)
    );
    assert_eq!(
        foundation.memory().pool(Pool::Native).used().items,
        baseline.items + 2
    );
    assert!(foundation.memory().pool(Pool::Native).used().bytes > baseline.bytes);
    assert!(foundation.drain(DEADLINE).unwrap().failure.is_none());
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.memory().pool(Pool::Native).used(),
        Capacity::ZERO
    );
}
