//! Actual worker execution credits are separate from funded observer controls.
use super::*;
use crate::{
    config::BrokerConfig,
    runtime::Foundation,
    worker_config::{
        CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy, WorkerOptions,
        apply_current_affinity,
    },
};
use std::{
    sync::mpsc,
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(10);
fn err(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn work(ctx: &ShardContext) -> CpuWork {
    let mut input = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 9).unwrap();
    input.as_mut_slice().copy_from_slice(b"123456789");
    CpuWork::Checksum {
        input: input.try_share(ctx.memory().pool(Pool::Ingress)).unwrap(),
        range: 0..9,
    }
}
async fn source_retired(ctx: &ShardContext, baseline: Capacity) -> Result<(), WorkerError> {
    let deadline = Instant::now() + WAIT;
    loop {
        let snapshot = ctx.cpu().snapshot();
        if snapshot.running == 0
            && snapshot.queued == 0
            && ctx.memory().pool(Pool::Ingress).used() == baseline
        {
            // Work's source has actually dropped, not merely published a result.
            // A separate owner turn lets the worker finish its remaining scalar fields.
            compio::time::sleep(Duration::from_millis(1)).await;
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(err("actual CPU source retirement deadline"));
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
}
fn check<F, U>(check: F)
where
    F: Fn(ShardContext) -> U + Send + Sync + 'static,
    U: Future<Output = Result<(), WorkerError>> + 'static,
{
    let raw = BrokerConfig::default();
    assert_eq!(raw.limits.validation_jobs_per_shard, 2);
    let config = raw.validate().unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        Ok(other) => panic!("unknown driver {other}"),
    };
    let workers = WorkerOptions {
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
            provenance: "actual worker execution-retirement fixture".into(),
        },
    )
    .unwrap();
    let check = Arc::new(check);
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (check, tx) = (check.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                check(ctx.clone()).await?;
                tx.try_send(()).map_err(err)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = rx.recv_timeout(WAIT);
    let report = foundation.drain(WAIT).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    done.unwrap();
    for pool in Pool::ALL {
        assert_eq!(
            foundation.memory().pool(pool).used(),
            Capacity::ZERO,
            "{pool:?}"
        );
    }
    for count in Count::ALL {
        assert_eq!(
            foundation.counts().budget(count).used(),
            Capacity::ZERO,
            "{count:?}"
        );
    }
}
fn assert_actual(result: &CpuCompletion) {
    assert!(!result.stats().cooperative);
    assert_ne!(result.stats().execution_thread, thread::current().id());
    assert!(matches!(result.value(), CpuValue::Checksum(0xe3069283)));
}
#[test]
fn consumed_actual_results_release_execution_quota_with_funded_observers_alive() {
    check(|ctx| async move {
        let baseline = ctx.memory().pool(Pool::Ingress).used();
        let first = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        let observer_one = first
            .completion
            .as_ref()
            .unwrap()
            .try_clone()
            .map_err(err)?;
        let result = first.await;
        assert_actual(&result);
        assert!(matches!(
            result.into_value(&ctx).map_err(err)?,
            CpuValue::Checksum(0xe3069283)
        ));
        source_retired(&ctx, baseline).await?;
        let second = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        let observer_two = second
            .completion
            .as_ref()
            .unwrap()
            .try_clone()
            .map_err(err)?;
        let result = second.await;
        assert_actual(&result);
        assert!(matches!(
            result.into_value(&ctx).map_err(err)?,
            CpuValue::Checksum(0xe3069283)
        ));
        source_retired(&ctx, baseline).await?;
        assert!(observer_one.get().state.lock().unwrap().terminal);
        assert!(observer_two.get().state.lock().unwrap().terminal);
        // No retry: old code deterministically retains both local execution slots.
        let third = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        let result = third.await;
        assert_actual(&result);
        drop(result);
        source_retired(&ctx, baseline).await?;
        drop((observer_one, observer_two));
        Ok(())
    });
}
#[test]
fn unconsumed_actual_results_keep_execution_quota_after_worker_source_retirement() {
    check(|ctx| async move {
        let baseline = ctx.memory().pool(Pool::Ingress).used();
        let first = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?
            .await;
        assert_actual(&first);
        source_retired(&ctx, baseline).await?;
        let second = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?
            .await;
        assert_actual(&second);
        source_retired(&ctx, baseline).await?;
        let input = work(&ctx);
        let address = input.input().unwrap().0.as_slice().as_ptr();
        let (input, failure) = match ctx.cpu().submit(&ctx, input) {
            Err(e) => e,
            Ok(_) => return Err(err("held results must exhaust local execution quota")),
        };
        assert_eq!(failure, CpuFailure::Pressure);
        assert_eq!(input.input().unwrap().0.as_slice().as_ptr(), address);
        drop(first);
        let third = ctx
            .cpu()
            .submit(&ctx, input)
            .map_err(|(_, e)| err(e))?
            .await;
        assert_actual(&third);
        drop((second, third));
        source_retired(&ctx, baseline).await?;
        Ok(())
    });
}

#[test]
fn dropped_unpolled_receipt_releases_quota_only_after_actual_execution_retires() {
    check(|ctx| async move {
        let baseline = ctx.memory().pool(Pool::Ingress).used();
        ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
        let receipt = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        let observer = receipt
            .completion
            .as_ref()
            .unwrap()
            .try_clone()
            .map_err(err)?;
        let deadline = Instant::now() + WAIT;
        while !ctx.cpu().shared.get().diagnostic.0.lock().unwrap().entered {
            if Instant::now() >= deadline {
                ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = false;
                ctx.cpu().shared.get().diagnostic.1.notify_all();
                return Err(err("actual held worker entry deadline"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(receipt); // Never polled; losing interest is not execution retirement.
        assert_eq!(ctx.cpu().snapshot().jobs.current.items, 1);
        assert_ne!(ctx.memory().pool(Pool::Ingress).used(), baseline);
        assert!(!observer.get().state.lock().unwrap().terminal);
        ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = false;
        ctx.cpu().shared.get().diagnostic.1.notify_all();
        source_retired(&ctx, baseline).await?;
        assert!(observer.get().state.lock().unwrap().terminal);
        assert_eq!(ctx.cpu().snapshot().jobs.current, Capacity::ZERO);
        let result = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?
            .await;
        assert_actual(&result);
        drop(result);
        source_retired(&ctx, baseline).await?;
        drop(observer);
        Ok(())
    });
}

/// Always release the actual worker hold, including fixture assertion unwind.
struct ReleaseRetirement(CpuHandle);
impl Drop for ReleaseRetirement {
    fn drop(&mut self) {
        let (lock, changed) = &self.0.shared.get().diagnostic;
        lock.lock().unwrap().retirement_hold = false;
        changed.notify_all();
    }
}
#[test]
fn terminal_result_and_watcher_wait_for_actual_job_retirement_before_direct_reuse() {
    check(|ctx| async move {
        let ingress = ctx.memory().pool(Pool::Ingress).used();
        let validation = ctx.memory().pool(Pool::Validation).used();
        let (lock, _) = &ctx.cpu().shared.get().diagnostic;
        lock.lock().unwrap().retirement_hold = true;
        let release = ReleaseRetirement(ctx.cpu().try_clone().map_err(err)?);
        let bytes = include_bytes!("../../tools/codec-fixtures/vectors/java-lz4.batch");
        let mut input =
            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).map_err(err)?;
        input.as_mut_slice().copy_from_slice(bytes);
        let mut receipt = ctx
            .cpu()
            .submit(
                &ctx,
                CpuWork::ValidateNative {
                    input: input
                        .try_share(ctx.memory().pool(Pool::Ingress))
                        .map_err(err)?,
                    range: 0..bytes.len(),
                    mode: NativeMode::Producer,
                    scope: None,
                },
            )
            .map_err(|(_, e)| err(e))?;
        let mut watcher = DrainWatcher {
            completion: receipt
                .completion
                .as_ref()
                .unwrap()
                .try_clone()
                .map_err(err)?,
        };
        let deadline = Instant::now() + WAIT;
        while !ctx
            .cpu()
            .shared
            .get()
            .diagnostic
            .0
            .lock()
            .unwrap()
            .retirement_entered
        {
            if Instant::now() >= deadline {
                return Err(err("actual post-publication retirement hold deadline"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        {
            let state = watcher.completion.get().state.lock().unwrap();
            assert!(state.terminal);
            assert!(!state.execution_retired);
            assert!(matches!(
                state.value.as_ref(),
                Some((CpuValue::Native(Ok(_)), _))
            ));
        }
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(Pin::new(&mut receipt).poll(&mut cx).is_pending());
        // The real supervised watcher has the sole runtime waker slot. Preserve
        // that original registration around this qualification-only direct poll.
        let original_drain_waker = watcher
            .completion
            .get()
            .state
            .lock()
            .unwrap()
            .drain_waker
            .take();
        assert!(Pin::new(&mut watcher).poll(&mut cx).is_pending());
        watcher.completion.get().state.lock().unwrap().drain_waker = original_drain_waker;
        assert_eq!(ctx.cpu().snapshot().running, 1);
        assert_eq!(ctx.cpu().snapshot().jobs.current.items, 1);
        assert_ne!(ctx.memory().pool(Pool::Ingress).used(), ingress);
        assert!(
            ctx.memory().pool(Pool::Validation).used().bytes >= validation.bytes + 16 * 1024 * 1024
        );
        drop(release);
        let result = receipt.await;
        assert!(!result.stats().cooperative);
        assert_ne!(result.stats().execution_thread, thread::current().id());
        assert!(
            watcher
                .completion
                .get()
                .state
                .lock()
                .unwrap()
                .execution_retired
        );
        assert_eq!(ctx.cpu().snapshot().running, 0);
        assert!(Pin::new(&mut watcher).poll(&mut cx).is_ready());
        assert!(matches!(
            result.into_value(&ctx).map_err(err)?,
            CpuValue::Native(Ok(_))
        ));
        assert_eq!(ctx.cpu().snapshot().jobs.current, Capacity::ZERO);
        assert_eq!(ctx.memory().pool(Pool::Ingress).used(), ingress);
        assert_eq!(ctx.memory().pool(Pool::Validation).used(), validation);
        // No owner sleep, source-retired polling, count retry, or watcher Drop:
        // every returned and consumed result directly precedes the next admission.
        for _ in 0..4 {
            let result = ctx
                .cpu()
                .submit(&ctx, work(&ctx))
                .map_err(|(_, e)| err(e))?
                .await;
            assert_actual(&result);
            assert!(matches!(
                result.into_value(&ctx).map_err(err)?,
                CpuValue::Checksum(0xe3069283)
            ));
            assert_eq!(ctx.cpu().snapshot().jobs.current, Capacity::ZERO);
            assert_eq!(ctx.memory().pool(Pool::Ingress).used(), ingress);
        }
        drop(watcher);
        Ok(())
    });
}

// External qualification thread owns the actual queue mutex. The shard must
// continue taking executor turns while accepted dispatch tasks wait on it.
pub(super) async fn held_queue(
    ctx: &ShardContext,
    close: bool,
) -> Result<(mpsc::SyncSender<()>, thread::JoinHandle<()>), WorkerError> {
    let handle = ctx.cpu().try_clone().map_err(err)?;
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let holder = thread::spawn(move || {
        let mut queue = handle.shared.get().queue_lock();
        entered_tx.try_send(()).unwrap();
        release_rx.recv_timeout(WAIT).unwrap();
        if close {
            queue.closed = true;
            handle
                .shared
                .get()
                .closed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        drop(queue);
        handle.shared.get().wake_worker();
    });
    let deadline = Instant::now() + WAIT;
    while entered_rx.try_recv().is_err() {
        if Instant::now() >= deadline {
            return Err(err("queue qualification hold deadline"));
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok((release_tx, holder))
}

#[test]
fn contended_dispatch_preserves_two_jobs_receipt_drop_and_shard_progress_without_false_pressure() {
    check(|ctx| async move {
        let baseline = ctx.memory().pool(Pool::Ingress).used();
        let (release, holder) = held_queue(&ctx, false).await?;
        let first = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        let second = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        drop(first);
        // This owner heartbeat runs while the actual queue remains locked.
        compio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(ctx.counts().budget(Count::ValidationJobs).used().items, 2);
        assert!(ctx.memory().pool(Pool::Ingress).used().bytes > baseline.bytes);
        assert_eq!(
            ctx.cpu()
                .shared
                .get()
                .waiters
                .iter()
                .filter(|cell| cell.occupied.load(std::sync::atomic::Ordering::Acquire))
                .count(),
            2
        );
        let (original, failure) = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .err()
            .expect("actual per-shard quota stays two");
        assert_eq!(failure, CpuFailure::Pressure);
        drop(original);
        release.try_send(()).map_err(err)?;
        let result = second.await;
        assert_actual(&result);
        let _ = result.into_value(&ctx).map_err(err)?;
        holder.join().map_err(err)?;
        source_retired(&ctx, baseline).await?;
        assert!(
            ctx.cpu()
                .shared
                .get()
                .waiters
                .iter()
                .all(|cell| !cell.occupied.load(std::sync::atomic::Ordering::Acquire))
        );
        Ok(())
    });
}

#[test]
fn contended_dispatch_close_wakes_owned_job_and_retires_original_resources() {
    check(|ctx| async move {
        let baseline = ctx.memory().pool(Pool::Ingress).used();
        let (release, holder) = held_queue(&ctx, true).await?;
        let receipt = ctx
            .cpu()
            .submit(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        compio::time::sleep(Duration::from_millis(5)).await;
        release.try_send(()).map_err(err)?;
        assert!(matches!(
            receipt.await.into_value(&ctx).map_err(err)?,
            CpuValue::Failed(CpuFailure::Closed)
        ));
        holder.join().map_err(err)?;
        source_retired(&ctx, baseline).await?;
        Ok(())
    });
}

#[test]
fn unpublished_dispatch_cancellation_unregisters_and_keeps_ready_backing_charged_to_last_alias() {
    check(|ctx| async move {
        let (job, receipt) = ctx
            .cpu()
            .prepare(&ctx, work(&ctx))
            .map_err(|(_, e)| err(e))?;
        let dispatch = CpuHandle::prepare_dispatch(&ctx, &ctx.cpu().shared, &job).map_err(err)?;
        let observer = receipt
            .completion
            .as_ref()
            .unwrap()
            .try_clone()
            .map_err(err)?;
        let layout = dispatch.layout_charge();
        let ready = dispatch.ready.clone();
        let charged = ctx.memory().pool(Pool::Native).used();
        let (original, reason) = job.refuse(CpuFailure::Cancelled);
        assert_eq!(reason, CpuFailure::Cancelled);
        drop(original);
        drop(receipt);
        drop(dispatch);
        let deadline = Instant::now() + WAIT;
        while ctx
            .cpu()
            .shared
            .get()
            .waiters
            .iter()
            .any(|cell| cell.occupied.load(std::sync::atomic::Ordering::Acquire))
        {
            if Instant::now() >= deadline {
                return Err(err("unpublished dispatch cancellation deadline"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        let retained = ctx.memory().pool(Pool::Native).used();
        assert!(
            retained.bytes < charged.bytes,
            "dispatch task/reference retires"
        );
        drop(ready);
        let released = retained.bytes - ctx.memory().pool(Pool::Native).used().bytes;
        assert_eq!(
            released,
            layout.bytes + LeasedArc::<Completion>::reference_charge().bytes,
            "exact final alias layout and completion reference refund"
        );
        drop(observer);
        Ok(())
    });
}
