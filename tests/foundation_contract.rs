//! Integrated foundation failure/drain contract; scratch I/O, not a broker log.
use kascada::{
    buffer::OwnedBuffer,
    config::BrokerConfig,
    cpu::{CpuValue, CpuWork},
    io::IoAdapter,
    resources::{Capacity, Count, Pool},
    runtime::{Foundation, WorkerError},
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

const WAIT: Duration = Duration::from_secs(10);
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn driver() -> DriverMode {
    match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        _ => panic!("invalid test driver"),
    }
}

#[test]
fn owner_failure_after_cpu_result_drains_accepted_peer_file_work_before_join() {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let directory = std::env::temp_dir().join(format!(
        "kascada-foundation-failure-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("scratch");
    let config = BrokerConfig {
        shards: 2,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let workers = WorkerOptions {
        driver: driver(),
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let fail = Arc::new(AtomicBool::new(false));
    let factory_fail = fail.clone();
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let release = Arc::new(Mutex::new(Some(release_rx)));
    let (ready_tx, ready_rx) = mpsc::sync_channel(1);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let factory_path = path.clone();
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (fail, release, ready, done, path) = (
            factory_fail.clone(),
            release.clone(),
            ready_tx.clone(),
            done_tx.clone(),
            factory_path.clone(),
        );
        async move {
            if ctx.shard() == 0 {
                let deadline = Instant::now() + WAIT;
                while !fail.load(Ordering::Acquire) {
                    if Instant::now() >= deadline {
                        return Err(error("failure gate timeout"));
                    }
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                return Err(error("intentional owner-zero fixture failure"));
            }
            let owner = std::thread::current().id();
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let open = io.open(&path, true).map_err(error)?;
            let file = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            ctx.reap().await?;
            let mut input =
                OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 9).map_err(error)?;
            input.as_mut_slice().copy_from_slice(b"123456789");
            let input = input
                .try_share(ctx.memory().pool(Pool::Ingress))
                .map_err(|(_, e)| error(e))?;
            let cpu = ctx
                .cpu()
                .submit(&ctx, CpuWork::Checksum { input, range: 0..9 })
                .map_err(|(_, e)| error(e))?
                .await;
            cpu.validate(&ctx).map_err(error)?;
            assert!(matches!(cpu.value(), CpuValue::Checksum(0xe3069283)));
            assert_ne!(cpu.stats().execution_thread, owner);
            drop(cpu);
            ctx.reap().await?;

            // Artificially hold the existing physical helper, not the owner.
            // Polling file work queues behind it; native work may complete,
            // but final close always remains owned until this helper returns.
            let release = release.lock().unwrap().take().unwrap();
            let (started_tx, started_rx) = mpsc::sync_channel(1);
            ctx.file_helpers()
                .dispatch(move || {
                    started_tx.try_send(()).unwrap();
                    release.recv_timeout(WAIT).unwrap();
                })
                .map_err(|_| error("helper admission"))?;
            let deadline = Instant::now() + WAIT;
            while started_rx.try_recv().is_err() {
                if Instant::now() >= deadline {
                    return Err(error("helper startup timeout"));
                }
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let mut bytes =
                OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Native), 9).map_err(error)?;
            bytes.as_mut_slice().copy_from_slice(b"123456789");
            let write = io.write_at(&file, bytes, 0).map_err(|(_, e)| error(e))?;
            let sync = io.sync(&file, true).map_err(error)?;
            ready.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            // Accepted completion remains consumable after the other owner fails.
            let completion = write.wait().map_err(error)?.await.map_err(error)?;
            write.validate_owner(&ctx).map_err(error)?;
            assert_eq!(completion.bytes_completed, 9);
            completion.result.map_err(error)?;
            drop(completion.buffer);
            drop(write);
            sync.wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            sync.validate_owner(&ctx).map_err(error)?;
            drop(sync);
            drop(file);
            drop(io);
            done.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    ready_rx.recv_timeout(WAIT).unwrap();
    fail.store(true, Ordering::Release);
    let deadline = Instant::now() + WAIT;
    while !foundation.snapshot().failure_present {
        assert!(
            Instant::now() < deadline,
            "owner failure was not propagated"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let failed = foundation.snapshot();
    assert!(!failed.admission_open && !failed.runtime_ready);
    // Timeout preserves ownership and FD credits; it does not abandon a worker.
    assert!(foundation.drain(Duration::from_millis(25)).is_err());
    assert_eq!(
        foundation
            .counts()
            .budget(Count::FileDescriptors)
            .used()
            .items,
        1
    );
    assert!(foundation.counts().budget(Count::Operations).used().items > 0);
    release_tx.try_send(()).unwrap();
    let report = foundation.drain(WAIT).unwrap();
    done_rx.recv_timeout(WAIT).unwrap();
    assert!(format!("{:?}", report.failure).contains("intentional owner-zero fixture failure"));
    assert!(report.owners.iter().all(|o| o.driver == driver()));
    let lifecycle = foundation.snapshot();
    assert!(lifecycle.threads_joined && lifecycle.failure_present);
    assert_eq!(lifecycle.runtimes_live, 0);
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
    assert_eq!(std::fs::read(path).unwrap(), b"123456789");
    std::fs::remove_dir_all(directory).unwrap();
}
