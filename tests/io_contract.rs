//! Real owned file operations on the selected pinned backend, not a log engine.
use kascada::{
    buffer::OwnedBuffer,
    config::BrokerConfig,
    io::IoAdapter,
    resources::{Capacity, Count, Pool},
    runtime::{Foundation, ShardContext, WorkerError},
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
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
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "kascada-file-contract-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn owner_check<F, Fut>(check: F)
where
    F: Fn(ShardContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), WorkerError>> + 'static,
{
    owner_check_config(BrokerConfig::default(), check);
}
fn owner_check_config<F, Fut>(raw: BrokerConfig, check: F)
where
    F: Fn(ShardContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), WorkerError>> + 'static,
{
    let config = raw.validate().unwrap();
    let workers = WorkerOptions {
        driver: driver(),
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let check = Arc::new(check);
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (check, tx) = (check.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                check(ctx.clone()).await?;
                tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = rx.recv_timeout(WAIT);
    let report = foundation.drain(WAIT).unwrap();
    done.unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    assert!(report.owners.iter().all(|o| o.driver == driver()));
    for count in [
        Count::FileJobs,
        Count::SyncJobs,
        Count::FileDescriptors,
        Count::CachedFiles,
        Count::Operations,
    ] {
        assert_eq!(
            foundation.counts().budget(count).used(),
            Capacity::ZERO,
            "{count:?}"
        );
    }
    for pool in [Pool::Ingress, Pool::Native, Pool::Response] {
        assert_eq!(
            foundation.memory().pool(pool).used(),
            Capacity::ZERO,
            "{pool:?}"
        );
    }
}
fn buffer(ctx: &ShardContext, data: &[u8]) -> OwnedBuffer {
    let mut b = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), data.len()).unwrap();
    b.as_mut_slice().copy_from_slice(data);
    b
}
async fn settle(ctx: &ShardContext) {
    let until = Instant::now() + WAIT;
    while ctx.counts().budget(Count::FileDescriptors).used().items != 0 {
        assert!(Instant::now() < until, "close deadline");
        compio::time::sleep(Duration::from_millis(1)).await;
        ctx.reap().await.unwrap();
    }
}
#[test]
fn real_positioned_io_sync_rename_directory_sync_and_independent_readback() {
    let fixture = Fixture::new();
    let path = fixture.0.clone();
    let owner_path = path.clone();
    owner_check(move |ctx| {
        let path = owner_path.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            assert!(
                IoAdapter::new(&ctx).is_err(),
                "one authoritative adapter per owner"
            );
            let open = io.open(&path.join("staged"), true).map_err(error)?;
            let file = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            let write = io
                .write_at(&file, buffer(&ctx, b"abc"), 7)
                .map_err(|(_, e)| error(e))?;
            let result = write.wait().map_err(error)?.await.map_err(error)?;
            result.result.unwrap();
            assert_eq!(result.bytes_completed, 3);
            let returned = result.buffer;
            assert_eq!(returned.as_slice(), b"abc");
            drop(returned);
            drop(write);
            let sync = io.sync(&file, true).map_err(error)?;
            sync.wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(sync);
            let read = io
                .read_at(&file, buffer(&ctx, &[0; 20]), 0)
                .map_err(|(_, e)| error(e))?;
            let result = read.wait().map_err(error)?.await.map_err(error)?;
            result.result.unwrap();
            assert_eq!(result.bytes_completed, 10);
            let b = result.buffer;
            assert_eq!(&b.as_slice()[..10], b"\0\0\0\0\0\0\0abc");
            drop(b);
            drop(read);
            let directory = io.open_directory(&path).map_err(error)?;
            let dir = directory
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(directory);
            let fsync = io.sync(&file, false).map_err(error)?;
            fsync
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(fsync);
            let rename = io
                .rename(&dir, "staged", &dir, "published")
                .map_err(error)?;
            rename
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(rename);
            let barrier = io.sync(&dir, false).map_err(error)?;
            barrier
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(barrier);
            drop(file);
            drop(dir);
            settle(&ctx).await;
            drop(io);
            Ok(())
        }
    });
    assert_eq!(
        std::fs::read(path.join("published")).unwrap(),
        b"\0\0\0\0\0\0\0abc"
    );
    assert!(!path.join("staged").exists());
}
#[test]
fn abandoned_receipts_still_write_sync_close_and_refund_after_terminal() {
    let fixture = Fixture::new();
    let path = fixture.0.join("write");
    let owner_path = path.clone();
    owner_check(move |ctx| {
        let path = owner_path.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let open = io.open(&path, true).map_err(error)?;
            let file = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            let write = io
                .write_at(&file, buffer(&ctx, b"actual owned bytes"), 0)
                .map_err(|(_, e)| error(e))?;
            drop(write);
            let sync = io.sync(&file, false).map_err(error)?;
            drop(sync);
            drop(file);
            assert!(ctx.counts().budget(Count::FileDescriptors).used().items > 0);
            settle(&ctx).await;
            drop(io);
            Ok(())
        }
    });
    assert_eq!(std::fs::read(path).unwrap(), b"actual owned bytes");
}
#[test]
fn real_errors_and_preflight_rejections_do_not_leak_or_fake_success() {
    let fixture = Fixture::new();
    let path = fixture.0.clone();
    owner_check(move |ctx| {
        let path = path.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            assert!(io.open(&PathBuf::from("bad\0name"), true).is_err());
            assert_eq!(ctx.counts().budget(Count::FileDescriptors).used().items, 0);
            let missing = io.open(&path.join("absent"), false).map_err(error)?;
            assert!(
                missing
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .is_err()
            );
            drop(missing);
            let open = io.open_directory(&path).map_err(error)?;
            let dir = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            let before = ctx.counts().budget(Count::FileJobs).used();
            let original = buffer(&ctx, b"x");
            let address = original.as_slice().as_ptr();
            let (returned, _) = io
                .write_at(&dir, original, u64::MAX)
                .err()
                .expect("overflow rejected");
            assert_eq!(returned.as_slice().as_ptr(), address);
            assert_eq!(returned.as_slice(), b"x");
            drop(returned);
            assert_eq!(ctx.counts().budget(Count::FileJobs).used(), before);
            let write = io
                .write_at(&dir, buffer(&ctx, b"x"), 0)
                .map_err(|(_, e)| error(e))?;
            let result = write.wait().map_err(error)?.await.map_err(error)?;
            assert!(result.result.is_err());
            assert_eq!(result.bytes_completed, 0);
            let b = result.buffer;
            assert_eq!(b.as_slice(), b"x");
            drop(b);
            drop(write);
            let rename = io.rename(&dir, "missing", &dir, "new").map_err(error)?;
            assert!(rename.wait().map_err(error)?.await.map_err(error)?.is_err());
            drop(rename);
            drop(dir);
            settle(&ctx).await;
            drop(io);
            Ok(())
        }
    });
}
#[test]
fn file_job_count_and_sync_count_are_bounded_before_launch() {
    let fixture = Fixture::new();
    let path = fixture.0.join("bounded");
    owner_check(move |ctx| {
        let path = path.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let open = io.open(&path, true).map_err(error)?;
            let file = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            compio::time::sleep(Duration::from_millis(1)).await;
            ctx.reap().await?;
            let mut reads = Vec::new();
            for _ in 0..ctx.config().raw().limits.file_jobs_per_shard {
                reads.push(
                    io.read_at(&file, buffer(&ctx, &[0; 1]), 0)
                        .map_err(|(_, e)| error(e))?,
                );
            }
            let used = ctx.counts().budget(Count::FileJobs).used();
            assert!(io.read_at(&file, buffer(&ctx, &[0; 1]), 0).is_err());
            assert_eq!(ctx.counts().budget(Count::FileJobs).used(), used);
            for read in reads {
                let result = read.wait().map_err(error)?.await.map_err(error)?;
                result.result.unwrap();
                assert_eq!(result.bytes_completed, 0);
                drop(result.buffer);
            }
            compio::time::sleep(Duration::from_millis(1)).await;
            ctx.reap().await?;
            let a = io.sync(&file, false).map_err(error)?;
            let b = io.sync(&file, false).map_err(error)?;
            assert_eq!(io.snapshot().sync_capacity, 2);
            let ready = ctx.counts().budget(Count::FileJobs);
            let held_ready = ready
                .try_reserve(Capacity::new(0, ready.limit().items - ready.used().items))
                .unwrap();
            let used = ready.used();
            assert!(io.sync(&file, false).is_err());
            assert_eq!(ready.used(), used);
            drop(held_ready);
            a.wait().map_err(error)?.await.map_err(error)?.unwrap();
            b.wait().map_err(error)?.await.map_err(error)?.unwrap();
            drop(a);
            drop(b);
            drop(file);
            settle(&ctx).await;
            drop(io);
            Ok(())
        }
    });
}
#[test]
fn close_obligation_parks_with_real_helper_saturation_then_drains() {
    let fixture = Fixture::new();
    let path = fixture.0.join("close");
    owner_check(move |ctx| {
        let path = path.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let open = io.open(&path, true).map_err(error)?;
            let file = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            let (release_tx, release_rx) = mpsc::sync_channel(1);
            let (started_tx, started_rx) = mpsc::sync_channel(1);
            let job = move || {
                started_tx.try_send(()).unwrap();
                release_rx.recv_timeout(WAIT).unwrap();
            };
            ctx.file_helpers()
                .dispatch(job)
                .map_err(|_| error("held helper dispatch"))?;
            let until = Instant::now() + WAIT;
            while started_rx.try_recv().is_err() {
                assert!(Instant::now() < until);
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            ctx.file_helpers()
                .dispatch(|| {})
                .map_err(|_| error("queued helper dispatch"))?;
            drop(file);
            compio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used().items,
                1,
                "FD must remain charged while owned close job cannot submit"
            );
            release_tx.try_send(()).unwrap();
            settle(&ctx).await;
            drop(io);
            Ok(())
        }
    });
}

#[test]
fn drain_deadline_preserves_close_descriptor_and_helper_lifetime_until_release() {
    let fixture = Fixture::new();
    let path = fixture.0.join("drain");
    let config = BrokerConfig::default().validate().unwrap();
    let workers = WorkerOptions {
        driver: driver(),
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let release = Arc::new(std::sync::Mutex::new(Some(release_rx)));
    let (ready_tx, ready_rx) = mpsc::sync_channel(1);
    let retired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let witness = retired.clone();
    // A lifetime witness owned by the held real helper job; root-directory
    // locking is a later responsibility and is not claimed by this test.
    struct Witness(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for Witness {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (path, release, ready, witness) = (
            path.clone(),
            release.clone(),
            ready_tx.clone(),
            witness.clone(),
        );
        async move {
            let witness = Witness(witness);
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let open = io.open(&path, true).map_err(error)?;
            let file = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            let release = release.lock().unwrap().take().unwrap();
            let (start_tx, start_rx) = mpsc::sync_channel(1);
            ctx.file_helpers()
                .dispatch(move || {
                    let _witness = witness;
                    start_tx.try_send(()).unwrap();
                    release.recv_timeout(WAIT).unwrap();
                })
                .map_err(|_| error("held helper"))?;
            let until = Instant::now() + WAIT;
            while start_rx.try_recv().is_err() {
                assert!(Instant::now() < until);
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            ctx.file_helpers()
                .dispatch(|| {})
                .map_err(|_| error("queued helper"))?;
            drop(file);
            drop(io);
            compio::time::sleep(Duration::from_millis(10)).await;
            ready.try_send(()).unwrap();
            ctx.stop()?.await;
            // Return the factory now: only its independently tracked close
            // obligation and owned helper job can prevent successful drain.
            Ok(())
        }
    })
    .unwrap();
    ready_rx.recv_timeout(WAIT).unwrap();
    assert!(foundation.drain(Duration::from_millis(20)).is_err());
    assert!(!retired.load(Ordering::Acquire));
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
    assert!(report.failure.is_none());
    assert!(retired.load(Ordering::Acquire));
    assert_eq!(
        foundation.counts().budget(Count::FileDescriptors).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.memory().pool(Pool::Native).used(),
        Capacity::ZERO
    );
}

#[test]
fn accepted_receipt_rejects_another_owner_before_state_application() {
    let fixture = Fixture::new();
    let path = fixture.0.join("owner");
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
    let (tx, rx) = mpsc::sync_channel(1);
    let rx = Arc::new(std::sync::Mutex::new(rx));
    let (checked_tx, checked_rx) = mpsc::sync_channel(1);
    let checked = Arc::new(std::sync::Mutex::new(checked_rx));
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (path, tx, rx, checked, checked_tx, done) = (
            path.clone(),
            tx.clone(),
            rx.clone(),
            checked.clone(),
            checked_tx.clone(),
            done_tx.clone(),
        );
        async move {
            if ctx.shard() == 0 {
                let io = IoAdapter::new(&ctx).map_err(error)?;
                let open = io.open(&path, true).map_err(error)?;
                let file = open
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(open);
                let receipt = io.sync(&file, false).map_err(error)?;
                receipt.validate_owner(&ctx).map_err(error)?;
                tx.try_send(receipt).map_err(|_| error("receipt handoff"))?;
                let until = Instant::now() + WAIT;
                while checked.lock().unwrap().try_recv().is_err() {
                    assert!(Instant::now() < until);
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                drop(file);
                settle(&ctx).await;
                drop(io);
                done.try_send(()).unwrap();
            } else {
                let until = Instant::now() + WAIT;
                let receipt = loop {
                    if let Ok(receipt) = rx.lock().unwrap().try_recv() {
                        break receipt;
                    }
                    assert!(Instant::now() < until);
                    compio::time::sleep(Duration::from_millis(1)).await;
                };
                assert!(matches!(
                    receipt.validate_owner(&ctx),
                    Err(kascada::io::IoError::StaleOwner)
                ));
                receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                checked_tx.try_send(()).unwrap();
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    done_rx.recv_timeout(WAIT).unwrap();
    let report = foundation.drain(WAIT).unwrap();
    assert!(report.failure.is_none());
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.memory().pool(Pool::Native).used(),
        Capacity::ZERO
    );
}

#[test]
fn local_file_byte_and_global_fd_limits_return_unchanged_admission_ownership() {
    let fixture = Fixture::new();
    let path = fixture.0.join("bounded");
    let mut raw = BrokerConfig::default();
    raw.pools[Pool::Native.index()].bytes = 4 * 1024 * 1024;
    owner_check_config(raw, move |ctx| {
        let path = path.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let count = ctx.config().raw().limits.file_descriptors;
            let all_fds = ctx
                .counts()
                .budget(Count::FileDescriptors)
                .try_reserve(Capacity::new(0, count))
                .map_err(error)?;
            let native = ctx.memory().pool(Pool::Native).used();
            let jobs = ctx.counts().budget(Count::FileJobs).used();
            assert!(io.open(&path, true).is_err());
            assert_eq!(ctx.memory().pool(Pool::Native).used(), native);
            assert_eq!(ctx.counts().budget(Count::FileJobs).used(), jobs);
            drop(all_fds);
            let open = io.open(&path, true).map_err(error)?;
            let file = open
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(open);
            compio::time::sleep(Duration::from_millis(1)).await;
            ctx.reap().await?;
            let capacity = ctx.config().pool_capacity(Pool::Native).bytes as usize + 1;
            let original =
                OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), capacity).unwrap();
            let address = original.as_slice().as_ptr();
            let native = ctx.memory().pool(Pool::Native).used();
            let (returned, _) = io
                .write_at(&file, original, 0)
                .err()
                .expect("owner byte cap rejects before any submission");
            assert_eq!(returned.as_slice().as_ptr(), address);
            assert_eq!(returned.capacity(), capacity);
            assert_eq!(ctx.memory().pool(Pool::Native).used(), native);
            assert_eq!(ctx.counts().budget(Count::FileJobs).used(), Capacity::ZERO);
            drop(returned);
            drop(file);
            settle(&ctx).await;
            drop(io);
            Ok(())
        }
    });
    assert_eq!(
        std::fs::metadata(fixture.0.join("bounded")).unwrap().len(),
        0
    );
}
