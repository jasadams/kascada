//! Actual supervised task joins and bounded owner maintenance; no task mocks.
use super::*;
use crate::{
    config::BrokerConfig,
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::sync::mpsc;
const WAIT: Duration = Duration::from_secs(5);
fn workers() -> ValidatedWorkers {
    let config = BrokerConfig {
        shards: 1,
        ..Default::default()
    }
    .validate()
    .unwrap();
    WorkerOptions {
        driver: match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
            Ok("native") => DriverMode::Native,
            Ok("polling") | Err(_) => DriverMode::Polling,
            _ => panic!("driver"),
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
            quota_discovery: crate::worker_config::QuotaDiscovery::VisibleHierarchy,
            provenance: "real owner bounded retirement fixture".into(),
        },
    )
    .unwrap()
}
async fn turn() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
#[test]
fn completed_tasks_retain_credit_until_actual_bounded_join_and_running_prefix_is_fair() {
    let (sender, receiver) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let sender = sender.clone();
        async move {
            let baseline = ctx.counts().budget(Count::Operations).used();
            let native = ctx.memory().pool(Pool::Native).used();
            let release = Rc::new(Cell::new(false));
            for _ in 0..12 {
                let release = release.clone();
                ctx.spawn(async move {
                    while !release.get() {
                        turn().await;
                    }
                    Ok(())
                })
                .unwrap();
            }
            for _ in 0..12 {
                ctx.spawn(async { Ok(()) }).unwrap();
            }
            for _ in 0..4 {
                turn().await;
            }
            assert_eq!(ctx.snapshot().tasks, 24);
            assert_eq!(
                ctx.counts().budget(Count::Operations).used().items,
                baseline.items + 24
            );
            assert!(ctx.memory().pool(Pool::Native).used().items > native.items);
            assert_eq!(ctx.reap_bounded()?, 0); // first eight are still running
            assert_eq!(ctx.snapshot().tasks, 24);
            assert_eq!(ctx.local.reap_cursor.get(), 8);
            assert_eq!(ctx.reap_bounded()?, 4); // four pending then four real joins
            assert_eq!(ctx.snapshot().tasks, 20);
            assert_eq!(
                ctx.counts().budget(Count::Operations).used().items,
                baseline.items + 20
            );
            for _ in 0..4 {
                assert!(ctx.reap_bounded()? <= 8);
            }
            assert_eq!(ctx.snapshot().tasks, 12);
            // Running tasks remain owned even after repeated cursor wraps.
            assert_eq!(
                ctx.counts().budget(Count::Operations).used().items,
                baseline.items + 12
            );
            release.set(true);
            for _ in 0..4 {
                turn().await;
            }
            let n = ctx.reap_bounded()?;
            assert_eq!(n, 8);
            assert_eq!(ctx.snapshot().tasks, 4);
            assert_eq!(ctx.reap_bounded()?, 4);
            assert_eq!(ctx.snapshot().tasks, 0);
            assert_eq!(ctx.counts().budget(Count::Operations).used(), baseline);
            assert_eq!(ctx.memory().pool(Pool::Native).used(), native);
            sender.try_send(()).unwrap();
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    receiver.recv_timeout(WAIT).unwrap();
    let drained = foundation.drain(WAIT).unwrap();
    assert!(drained.failure.is_none());
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::ZERO
    );
}
#[test]
fn accepted_closing_maintenance_joins_finished_tasks_without_new_admission() {
    let (ready_tx, ready_rx) = mpsc::sync_channel(1);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let ready_tx = ready_tx.clone();
        let done_tx = done_tx.clone();
        async move {
            let before = ctx.counts().budget(Count::Operations).used();
            for _ in 0..10 {
                ctx.spawn(async { Ok(()) }).unwrap();
            }
            for _ in 0..4 {
                turn().await;
            }
            ready_tx.try_send(()).unwrap();
            ctx.stop()?.await;
            assert!(ctx.validate(&ctx.token()).is_err());
            assert!(ctx.validate_assignment(&ctx.token()).is_ok());
            assert_eq!(ctx.snapshot().tasks, 10);
            assert_eq!(ctx.reap_bounded()?, 8);
            assert_eq!(ctx.reap_bounded()?, 2);
            assert_eq!(ctx.counts().budget(Count::Operations).used(), before);
            done_tx.try_send(()).unwrap();
            Ok(())
        }
    })
    .unwrap();
    ready_rx.recv_timeout(WAIT).unwrap();
    let drained = foundation.drain(WAIT).unwrap();
    done_rx.recv_timeout(WAIT).unwrap();
    assert!(drained.failure.is_none());
}
#[test]
fn bounded_join_reports_the_actual_supervised_failure_and_still_retires_its_credit() {
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let tx = tx.clone();
        async move {
            let before = ctx.counts().budget(Count::Operations).used();
            ctx.spawn(async { Err(WorkerError("bounded retirement fixture failure".into())) })
                .unwrap();
            for _ in 0..4 {
                turn().await;
            }
            assert!(ctx.is_closing());
            assert_eq!(ctx.snapshot().tasks, 1);
            let failure = ctx.reap_bounded().unwrap_err();
            assert_eq!(failure.0, "bounded retirement fixture failure");
            assert_eq!(ctx.snapshot().tasks, 0);
            assert_eq!(ctx.counts().budget(Count::Operations).used(), before);
            tx.try_send(()).unwrap();
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(WAIT).unwrap();
    let drained = foundation.drain(WAIT).unwrap();
    assert_eq!(
        drained.failure.unwrap().0,
        "bounded retirement fixture failure"
    );
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::ZERO
    );
}
