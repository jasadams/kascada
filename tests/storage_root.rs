//! Real local inode exclusion and supervised lifetime; no durable log/Serving claim.
use kascada::{
    buffer::OwnedBuffer,
    config::BrokerConfig,
    io::{IoAdapter, IoError},
    resources::{Capacity, Count, Pool},
    runtime::{Foundation, ShardContext, WorkerError},
    storage::root::RootLease,
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    future::Future,
    os::fd::AsRawFd,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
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
        _ => panic!("invalid driver"),
    }
}
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "kascada-root-contract-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        for p in [
            &self.0,
            &self.0.with_extension("old"),
            &self.0.with_extension("link"),
        ] {
            if p.is_symlink() {
                std::fs::remove_file(p).unwrap();
            } else if p.exists() {
                std::fs::remove_dir_all(p).unwrap();
            }
        }
    }
}
fn foundation<F, U>(factory: F) -> Foundation
where
    F: Fn(ShardContext) -> U + Send + Sync + 'static,
    U: Future<Output = Result<(), WorkerError>> + 'static,
{
    let cfg = BrokerConfig {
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
    .validate(&cfg, CpuEnvironment::discover().unwrap())
    .unwrap();
    Foundation::start(workers, factory).unwrap()
}
fn probe(path: &Path) -> bool {
    let f = std::fs::File::open(path).unwrap();
    // SAFETY: independent live directory descriptor; never unlock another OFD.
    unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) == 0 }
}
fn reconciled(f: &Foundation) {
    for c in [
        Count::Operations,
        Count::FileJobs,
        Count::FileDescriptors,
        Count::CachedFiles,
        Count::SyncJobs,
    ] {
        assert_eq!(f.counts().budget(c).used(), Capacity::ZERO, "{c:?}");
    }
    for p in [Pool::Native, Pool::Ingress, Pool::Response] {
        assert_eq!(f.memory().pool(p).used(), Capacity::ZERO, "{p:?}");
    }
}
async fn acquire(
    ctx: &ShardContext,
    io: &std::rc::Rc<IoAdapter>,
    path: &Path,
) -> Result<RootLease, WorkerError> {
    let r = RootLease::acquire(ctx, io, path).map_err(error)?;
    r.wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)
}
#[test]
fn directory_lock_survives_root_pin_retirement_until_actual_supervisor_join() {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<RootLease>();
    let fixture = Fixture::new();
    let path = fixture.0.clone();
    let p = path.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut f = foundation(move |ctx| {
        let (p, tx) = (p.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                let io = IoAdapter::new(&ctx).map_err(error)?;
                let root = acquire(&ctx, &io, &p).await?;
                assert!(root.identity().inode() > 0);
                assert!(matches!(
                    RootLease::acquire(&ctx, &io, &p),
                    Err(IoError::Admission(_))
                ));
                let copy = root.try_clone().unwrap();
                assert!(root.same_root(&copy));
                drop(copy);
                drop(root);
                let deadline = Instant::now() + WAIT;
                while ctx.counts().budget(Count::FileDescriptors).used().items != 1 {
                    assert!(Instant::now() < deadline);
                    ctx.reap().await?;
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                tx.send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    rx.recv_timeout(WAIT).unwrap();
    assert!(
        !probe(&path),
        "supervisor duplicate still owns flock after owner fd close"
    );
    assert_eq!(f.counts().budget(Count::FileDescriptors).used().items, 1);
    let report = f.drain(WAIT).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    assert!(report.owners.iter().all(|o| o.driver == driver()));
    assert!(probe(&path));
    reconciled(&f);
}
#[test]
fn root_is_shared_across_two_owners_and_actual_read_keeps_root_anchored() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("data"), b"real-root-data").unwrap();
    let p = fixture.0.clone();
    let (share_tx, share_rx) = mpsc::sync_channel(1);
    let share_rx = Arc::new(Mutex::new(share_rx));
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut f = foundation(move |ctx| {
        let (p, tx, rx, done) = (
            p.clone(),
            share_tx.clone(),
            share_rx.clone(),
            done_tx.clone(),
        );
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            if ctx.shard() == 0 {
                tx.send(acquire(&ctx, &io, &p).await?).map_err(error)?;
            } else {
                let deadline = Instant::now() + WAIT;
                let root = loop {
                    match rx.lock().unwrap().try_recv() {
                        Ok(r) => break r,
                        Err(mpsc::TryRecvError::Empty) => {}
                        Err(e) => return Err(error(e)),
                    }
                    assert!(Instant::now() < deadline);
                    compio::time::sleep(Duration::from_millis(1)).await;
                };
                root.validate(&ctx).map_err(error)?;
                let open = io.open_at(&root, "data", false).map_err(error)?;
                let file = open
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(open);
                drop(root);
                let b = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 14).unwrap();
                let r = io.read_at(&file, b, 0).map_err(|(_, e)| error(e))?;
                drop(file);
                let result = r.wait().map_err(error)?.await.map_err(error)?;
                result.result.as_ref().map_err(error)?;
                assert_eq!(result.buffer.as_slice(), b"real-root-data");
                drop(result);
                drop(r);
                done.send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    done_rx.recv_timeout(WAIT).unwrap();
    assert!(!probe(&fixture.0));
    assert!(f.drain(WAIT).unwrap().failure.is_none());
    assert!(probe(&fixture.0));
    reconciled(&f);
}
#[test]
fn symlink_refusal_rolls_back_registration_and_child_symlinks_are_rejected() {
    let fixture = Fixture::new();
    let link = fixture.0.with_extension("link");
    symlink(&fixture.0, &link).unwrap();
    std::fs::write(fixture.0.join("data"), b"x").unwrap();
    symlink("data", fixture.0.join("child-link")).unwrap();
    let (p, l) = (fixture.0.clone(), link);
    let (tx, rx) = mpsc::sync_channel(1);
    let mut f = foundation(move |ctx| {
        let (p, l, tx) = (p.clone(), l.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                let io = IoAdapter::new(&ctx).map_err(error)?;
                let r = RootLease::acquire(&ctx, &io, &l).map_err(error)?;
                assert!(
                    matches!(r.wait().map_err(error)?.await.map_err(error)?,Err(IoError::System(e)) if matches!(e.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)))
                );
                drop(r);
                let root = acquire(&ctx, &io, &p).await?;
                let r = io.open_at(&root, "child-link", false).map_err(error)?;
                assert!(
                    matches!(r.wait().map_err(error)?.await.map_err(error)?,Err(IoError::System(e)) if e.raw_os_error()==Some(libc::ELOOP))
                );
                drop(r);
                let budget = ctx.memory().pool(Pool::Native);
                let before = budget.used();
                let pressure = budget
                    .try_reserve(Capacity::new(budget.limit().bytes - before.bytes, 0))
                    .unwrap();
                let full = budget.used();
                assert!(root.try_clone().is_err());
                assert_eq!(budget.used(), full);
                drop(pressure);
                drop(root);
                tx.send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    rx.recv_timeout(WAIT).unwrap();
    assert!(f.drain(WAIT).unwrap().failure.is_none());
    reconciled(&f);
}
#[test]
fn root_path_replacement_does_not_redirect_open_to_new_inode() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("data"), b"old").unwrap();
    let p = fixture.0.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let (go_tx, go_rx) = mpsc::sync_channel(1);
    let go_rx = Arc::new(Mutex::new(go_rx));
    let mut f = foundation(move |ctx| {
        let (p, tx, go) = (p.clone(), tx.clone(), go_rx.clone());
        async move {
            if ctx.shard() == 0 {
                let io = IoAdapter::new(&ctx).map_err(error)?;
                let root = acquire(&ctx, &io, &p).await?;
                tx.send(()).map_err(error)?;
                let deadline = Instant::now() + WAIT;
                loop {
                    if go.lock().unwrap().try_recv().is_ok() {
                        break;
                    }
                    assert!(Instant::now() < deadline);
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                let r = io.open_at(&root, "data", false).map_err(error)?;
                assert!(
                    matches!(r.wait().map_err(error)?.await.map_err(error)?,Err(IoError::System(e)) if e.raw_os_error()==Some(libc::ESTALE))
                );
                drop(r);
                drop(root);
                tx.send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    rx.recv_timeout(WAIT).unwrap();
    let old = fixture.0.with_extension("old");
    std::fs::rename(&fixture.0, &old).unwrap();
    std::fs::create_dir(&fixture.0).unwrap();
    std::fs::write(fixture.0.join("data"), b"new").unwrap();
    go_tx.send(()).unwrap();
    rx.recv_timeout(WAIT).unwrap();
    assert!(!probe(&old));
    assert!(f.drain(WAIT).unwrap().failure.is_none());
    assert_eq!(std::fs::read(fixture.0.join("data")).unwrap(), b"new");
    reconciled(&f);
}
#[test]
fn cancelled_accepted_child_open_keeps_lock_and_handles_through_stalled_drain() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("data"), b"x").unwrap();
    let p = fixture.0.clone();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let owner_gate = gate.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut f = foundation(move |ctx| {
        let (p, gate, tx) = (p.clone(), owner_gate.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                let io = IoAdapter::new(&ctx).map_err(error)?;
                let root = acquire(&ctx, &io, &p).await?;
                let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let held = entered.clone();
                ctx.file_helpers()
                    .dispatch(move || {
                        held.store(true, Ordering::Release);
                        let (lock, cv) = &*gate;
                        let mut release = lock.lock().unwrap();
                        while !*release {
                            release = cv.wait(release).unwrap();
                        }
                    })
                    .map_err(error)?;
                let deadline = Instant::now() + WAIT;
                while !entered.load(Ordering::Acquire) {
                    assert!(Instant::now() < deadline);
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                let r = io.open_at(&root, "data", false).map_err(error)?;
                drop(r);
                drop(root);
                tx.send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    // Declared after Foundation so unwinding releases the diagnostic helper gate
    // before Foundation::drop joins any accepted helper work.
    struct GateRelease(Arc<(Mutex<bool>, Condvar)>);
    impl Drop for GateRelease {
        fn drop(&mut self) {
            *self.0.0.lock().unwrap() = true;
            self.0.1.notify_all();
        }
    }
    let _release = GateRelease(gate.clone());
    rx.recv_timeout(WAIT).unwrap();
    assert!(!probe(&fixture.0));
    assert!(f.drain(Duration::from_millis(20)).is_err());
    assert!(!probe(&fixture.0));
    assert!(f.counts().budget(Count::FileDescriptors).used().items >= 2);
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    assert!(f.drain(WAIT).unwrap().failure.is_none());
    assert!(probe(&fixture.0));
    reconciled(&f);
}

#[test]
fn abandoned_acquisition_still_installs_supervisor_lock_before_retiring_interest() {
    let fixture = Fixture::new();
    let p = fixture.0.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut f = foundation(move |ctx| {
        let (p, tx) = (p.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                let io = IoAdapter::new(&ctx).map_err(error)?;
                let receipt = RootLease::acquire(&ctx, &io, &p).map_err(error)?;
                // Drop all caller interest before this owner yields: accepted work
                // must acquire and supervise the lock rather than being cancelled.
                drop(receipt);
                let deadline = Instant::now() + WAIT;
                loop {
                    ctx.reap().await?;
                    if ctx.counts().budget(Count::FileDescriptors).used().items == 1 {
                        break;
                    }
                    assert!(Instant::now() < deadline);
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                tx.send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    rx.recv_timeout(WAIT).unwrap();
    assert!(!probe(&fixture.0));
    assert!(f.drain(WAIT).unwrap().failure.is_none());
    assert!(probe(&fixture.0));
    reconciled(&f);
}
