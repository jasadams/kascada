//! Fixed-size production observation contracts; no broker health/durability claim.
use kascada::{
    config::BrokerConfig,
    resources::{Budget, Capacity, Count, Pool, Reservation, ReserveError},
    runtime::{Foundation, Phase, WorkerError},
    worker_config::{
        CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy, ValidatedWorkers,
        WorkerOptions, apply_current_affinity,
    },
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(5);
fn workers() -> ValidatedWorkers {
    let config = BrokerConfig {
        shards: 2,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        Ok(other) => panic!("invalid driver {other}"),
    };
    WorkerOptions {
        driver,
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
            provenance: "observation contract; actual affinity".into(),
        },
    )
    .unwrap()
}
fn reconciled(foundation: &Foundation) {
    for pool in Pool::ALL {
        assert_eq!(
            foundation.memory().pool(pool).snapshot().current,
            Capacity::ZERO
        );
    }
    for count in Count::ALL {
        assert_eq!(
            foundation.counts().budget(count).snapshot().current,
            Capacity::ZERO
        );
    }
}
#[test]
fn budget_observation_distinguishes_retirement_refusal_and_rollback_high_water() {
    let budget = Budget::new(Capacity::new(8, 2));
    assert_eq!(
        budget.check(Capacity::new(9, 0)),
        Err(ReserveError::Impossible)
    );
    assert_eq!(
        budget.snapshot().refusals.impossible,
        0,
        "pure preflight query is not an attempt"
    );
    assert!(matches!(
        budget.try_reserve(Capacity::new(9, 0)),
        Err(ReserveError::Impossible)
    ));
    let held = budget.try_reserve(Capacity::new(6, 1)).unwrap();
    assert!(matches!(
        budget.try_reserve(Capacity::new(3, 1)),
        Err(ReserveError::Exhausted)
    ));
    assert_eq!(budget.snapshot().current, Capacity::new(6, 1));
    assert_eq!(
        budget.snapshot().high_water,
        Capacity::new(6, 2),
        "item CAS rolled back after byte refusal"
    );
    assert!(matches!(
        budget.try_reserve(Capacity::new(0, 2)),
        Err(ReserveError::Exhausted)
    ));
    assert!(matches!(
        Reservation::try_acquire([(&budget, Capacity::ZERO), (&budget, Capacity::ZERO)]),
        Err(ReserveError::DuplicateBudget)
    ));
    drop(held);
    let exhausted = Budget::new(Capacity::new(1, 1));
    let blocker = exhausted.try_reserve(Capacity::new(1, 1)).unwrap();
    assert!(matches!(
        Reservation::try_acquire([
            (&budget, Capacity::new(8, 2)),
            (&exhausted, Capacity::new(1, 1))
        ]),
        Err(ReserveError::Exhausted)
    ));
    assert_eq!(budget.snapshot().current, Capacity::ZERO);
    let observed = budget.snapshot();
    assert_eq!(observed.high_water, Capacity::new(8, 2));
    assert_eq!(observed.refusals.impossible, 1);
    assert_eq!(observed.refusals.exhausted, 2);
    assert_eq!(observed.refusals.duplicate, 1);
    drop(blocker);
}
#[test]
fn cloned_budget_observations_are_bounded_under_concurrent_reservations() {
    let budget = Budget::new(Capacity::new(16, 4));
    let mut threads = Vec::new();
    for _ in 0..8 {
        let budget = budget.clone();
        threads.push(std::thread::spawn(move || {
            for _ in 0..1000 {
                let lease = budget.try_reserve(Capacity::new(4, 1));
                let snapshot = budget.snapshot();
                assert!(snapshot.current.bytes <= 16 && snapshot.current.items <= 4);
                assert!(snapshot.high_water.bytes <= 16 && snapshot.high_water.items <= 4);
                drop(lease);
            }
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(budget.snapshot().current, Capacity::ZERO);
    assert!(budget.snapshot().high_water.items > 0);
}
#[test]
fn runtime_readiness_is_explicitly_independent_of_quota_capacity() {
    let mut foundation = Foundation::start(workers(), |ctx| async move {
        ctx.stop()?.await;
        Ok(())
    })
    .unwrap();
    let ready = foundation.snapshot();
    assert_eq!(ready.phase, Phase::Ready);
    assert!(ready.runtime_ready && ready.admission_open);
    assert_eq!((ready.owners_configured, ready.owners_initialized), (2, 2));
    assert!(!ready.threads_joined && !ready.failure_present);
    assert_eq!(ready.runtimes_live, 2);
    let operations = foundation.counts().budget(Count::Operations);
    let exhausted = operations.try_reserve(operations.limit()).unwrap();
    assert!(matches!(
        operations.try_reserve(Capacity::new(0, 1)),
        Err(ReserveError::Exhausted)
    ));
    assert!(
        foundation.snapshot().admission_open,
        "gate is not spare-quota availability"
    );
    drop(exhausted);
    foundation.close();
    let closing = foundation.snapshot();
    assert_eq!(closing.phase, Phase::Closing);
    assert!(!closing.runtime_ready && !closing.admission_open);
    let report = foundation.drain(WAIT).unwrap();
    assert!(report.failure.is_none());
    assert!(report.owners.iter().all(|owner| {
        owner
            .helpers
            .is_some_and(|helper| helper.closed && helper.queued == 0 && helper.running == 0)
    }));
    let joined = foundation.snapshot();
    assert_eq!(joined.phase, Phase::Joined);
    assert!(joined.threads_joined);
    assert_eq!(joined.owners_finished, 2);
    assert_eq!(joined.runtimes_live, 0);
    assert!(!joined.runtime_ready && !joined.admission_open);
    reconciled(&foundation);
}
#[test]
fn timed_out_drain_reports_retained_owner_obligations_and_later_join() {
    let release = Arc::new(AtomicBool::new(false));
    let owner_release = release.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let release = owner_release.clone();
        let tx = tx.clone();
        async move {
            if ctx.shard() == 0 {
                ctx.spawn(async move {
                    while !release.load(Ordering::Acquire) {
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Ok(())
                })
                .map_err(|e| WorkerError(e.to_string()))?;
                let observed = ctx.snapshot();
                assert_eq!(observed.tasks, 1);
                assert_eq!(observed.tasks_high_water, 1);
                assert_eq!(observed.quota.current.items, 1);
                tx.try_send(()).unwrap();
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(WAIT).unwrap();
    let timeout = foundation.drain(Duration::ZERO);
    let blocked = foundation.snapshot();
    release.store(true, Ordering::Release); // release before any assertion/drop
    let joined = foundation.drain(WAIT).unwrap();
    assert!(timeout.is_err());
    assert_eq!(blocked.phase, Phase::Draining);
    assert!(!blocked.threads_joined && !blocked.runtime_ready && !blocked.admission_open);
    assert_eq!(blocked.drain_timeouts, 1);
    assert!(joined.failure.is_none());
    assert!(foundation.snapshot().threads_joined);
    assert_eq!(foundation.snapshot().drain_timeouts, 1);
    assert!(
        foundation
            .counts()
            .budget(Count::Operations)
            .snapshot()
            .high_water
            .items
            >= 1
    );
    reconciled(&foundation);
}
#[test]
fn child_failure_closes_admission_without_waiting_for_owner_reap() {
    let go = Arc::new(AtomicBool::new(false));
    let owner_go = go.clone();
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let go = owner_go.clone();
        async move {
            if ctx.shard() == 0 {
                ctx.spawn(async move {
                    while !go.load(Ordering::Acquire) {
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(WorkerError("observed child failure".into()))
                })
                .map_err(|e| WorkerError(e.to_string()))?;
            }
            // No manual reap; the lifecycle hook must wake this parked root.
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    go.store(true, Ordering::Release);
    let until = Instant::now() + WAIT;
    while foundation.snapshot().phase != Phase::Failed && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
    let failed = foundation.snapshot();
    let joined = foundation.drain(WAIT).unwrap();
    assert_eq!(failed.phase, Phase::Failed);
    assert!(failed.failure_present && !failed.admission_open && !failed.runtime_ready);
    assert!(joined.failure.is_some());
    assert!(
        foundation.snapshot().threads_joined,
        "failed join is still actual joined cleanup"
    );
    reconciled(&foundation);
}
#[test]
fn actual_helper_panic_closes_runtime_gate_and_reports_live_and_retired_occupancy() {
    let release = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));
    let queued_done = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::sync_channel(1);
    let (owner_release, owner_entered, owner_done) =
        (release.clone(), entered.clone(), queued_done.clone());
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let (release, entered, done, tx) = (
            owner_release.clone(),
            owner_entered.clone(),
            owner_done.clone(),
            tx.clone(),
        );
        async move {
            if ctx.shard() == 0 {
                let waiting_entered = entered.clone();
                let deadline = Instant::now() + WAIT;
                ctx.file_helpers()
                    .dispatch(move || {
                        entered.store(true, Ordering::Release);
                        while !release.load(Ordering::Acquire) && Instant::now() < deadline {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        panic!("observed real helper job failure");
                    })
                    .unwrap();
                while !waiting_entered.load(Ordering::Acquire) {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                ctx.file_helpers()
                    .dispatch(move || done.store(true, Ordering::Release))
                    .unwrap();
                let held = ctx.file_helpers().snapshot();
                assert_eq!((held.running, held.queued, held.outstanding), (1, 1, 2));
                assert!(ctx.file_helpers().dispatch(|| {}).is_err());
                tx.try_send(ctx.file_helpers().clone()).unwrap();
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let helper = rx.recv_timeout(WAIT).unwrap();
    release.store(true, Ordering::Release);
    let until = Instant::now() + WAIT;
    while foundation.phase() != Phase::Failed && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
    let failed = foundation.snapshot();
    let joined = foundation.drain(WAIT).unwrap();
    let retired = helper.snapshot();
    assert_eq!(
        joined.owners[0].helpers,
        Some(retired),
        "drain report must retain final helper lifetime counters"
    );
    drop(helper);
    assert!(queued_done.load(Ordering::Acquire));
    assert_eq!(failed.phase, Phase::Failed);
    assert!(!failed.admission_open && failed.failure_present);
    assert!(joined.failure.is_some());
    assert_eq!(
        (retired.running, retired.queued, retired.outstanding),
        (0, 0, 0)
    );
    assert_eq!(
        (retired.running_high_water, retired.outstanding_high_water),
        (1, 2)
    );
    assert!(retired.refusals >= 1 && retired.failed && retired.closed);
    reconciled(&foundation);
}

#[test]
fn io_observation_records_synchronous_enqueue_before_executor_poll() {
    let path = std::env::temp_dir().join(format!(
        "kascada-observation-io-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let owner_path = path.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let path = owner_path.clone();
        let tx = tx.clone();
        async move {
            if ctx.shard() == 0 {
                let io =
                    kascada::io::IoAdapter::new(&ctx).map_err(|e| WorkerError(e.to_string()))?;
                let receipt = io
                    .open(&path, true)
                    .map_err(|e| WorkerError(e.to_string()))?;
                let queued = io.snapshot();
                assert_eq!(queued.jobs.current.items, 1);
                assert_eq!(queued.lane_queued, 1);
                assert_eq!(queued.lane_queued_high_water, 1);
                assert_eq!(queued.lane_running, 0);
                drop(receipt); // accepted open/automatic close must remain tracked
                let deadline = Instant::now() + WAIT;
                loop {
                    ctx.reap().await?;
                    if ctx.counts().budget(Count::FileJobs).used().items == 0
                        && ctx.counts().budget(Count::FileDescriptors).used().items == 0
                    {
                        break;
                    }
                    if Instant::now() >= deadline {
                        return Err(WorkerError("observed file retirement deadline".into()));
                    }
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(io.snapshot().jobs.current, Capacity::ZERO);
                assert_eq!(io.snapshot().lane_queued, 0);
                assert_eq!(io.snapshot().lane_running_high_water, 1);
                drop(io);
                tx.try_send(()).unwrap();
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = rx.recv_timeout(WAIT);
    let drained = foundation.drain(WAIT).unwrap();
    let file_created = path.is_file();
    if file_created {
        std::fs::remove_file(path).unwrap();
    }
    done.unwrap();
    assert!(drained.failure.is_none());
    assert!(file_created);
    reconciled(&foundation);
}
