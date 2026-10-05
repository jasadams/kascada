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
