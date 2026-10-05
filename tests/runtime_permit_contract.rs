//! Accepted task obligations can launch while admission is Closing.
use kascada::{
    config::BrokerConfig,
    resources::{Count, Pool},
    runtime::{Foundation, WorkerError},
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{sync::mpsc, time::Duration};
// Preserve the deliberately oversized future by value; no extra allocation on rejection.
#[allow(clippy::result_large_err)]
#[test]
fn precharged_obligation_launches_after_close_without_new_admission() {
    let config = BrokerConfig::default().validate().unwrap();
    let options = WorkerOptions {
        driver: match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
            Ok("native") => DriverMode::Native,
            Ok("polling") | Err(_) => DriverMode::Polling,
            _ => panic!("KASCADA_TEST_DRIVER must be native or polling"),
        },
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let (ready_tx, ready_rx) = mpsc::sync_channel(1);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(options, move |ctx| {
        let (ready, done) = (ready_tx.clone(), done_tx.clone());
        async move {
            for quota in [
                kascada::resources::Capacity::new(u64::MAX, 0),
                kascada::resources::Capacity::new(0, 1),
            ] {
                let partition = kascada::resources::Budget::new(quota);
                let native = ctx.memory().pool(Pool::Native).used();
                let operations = ctx.counts().budget(Count::Operations).used();
                assert!(ctx.reserve_partition_task(&partition, 8, 1024).is_err());
                assert_eq!(partition.used(), kascada::resources::Capacity::ZERO);
                assert_eq!(ctx.memory().pool(Pool::Native).used(), native);
                assert_eq!(ctx.counts().budget(Count::Operations).used(), operations);
            }
            let permit = ctx
                .reserve_task(1024)
                .map_err(|e| WorkerError(e.to_string()))?;
            let native = ctx.memory().pool(Pool::Native).used();
            let operations = ctx.counts().budget(Count::Operations).used();
            let data = [1u8; 2048];
            let oversized = async move {
                compio::time::sleep(Duration::from_millis(1)).await;
                std::hint::black_box(data);
                Ok(())
            };
            assert!(std::mem::size_of_val(&oversized) > 1024);
            let (permit, oversized, _) = permit
                .launch(oversized)
                .expect_err("oversize layout rejected before launch");
            assert_eq!(ctx.memory().pool(Pool::Native).used(), native);
            assert_eq!(ctx.counts().budget(Count::Operations).used(), operations);
            drop(oversized); // never submitted; the returned permit is reused below
            let mut builder = compio::driver::ProactorBuilder::new();
            builder
                .driver_type(compio::driver::DriverType::Poll)
                .thread_pool_limit(0);
            let nested = compio::runtime::Runtime::builder()
                .with_proactor(builder)
                .build()
                .unwrap();
            let obligation = async move {
                compio::time::sleep(Duration::from_millis(1)).await;
                done.try_send(()).unwrap();
                Ok(())
            };
            let (permit, obligation, _) = nested
                .enter(|| permit.launch(obligation))
                .expect_err("wrong runtime must preserve accepted obligation");
            drop(nested);
            ready.try_send(()).unwrap();
            ctx.stop()?.await;
            assert!(ctx.reserve_task(1024).is_err());
            let result = permit.launch(obligation);
            assert!(result.is_ok());
            Ok(())
        }
    })
    .unwrap();
    let expected = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    assert!(
        foundation
            .reports()
            .iter()
            .all(|owner| owner.driver == expected)
    );
    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let report = foundation.drain(Duration::from_secs(5)).unwrap();
    assert!(report.failure.is_none());
    done_rx.try_recv().unwrap();
    assert_eq!(
        foundation.counts().budget(Count::Operations).used().items,
        0
    );
    assert_eq!(foundation.memory().pool(Pool::Native).used().bytes, 0);
}
