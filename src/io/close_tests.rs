use super::publication::tests::{Fixture as RootFixture, directory, error};
use super::*;
use publication::FixturePublicationGate;
use std::time::Duration;
/// Fixed qualification fields, never a production callback or syscall substitute.
pub(super) struct Fixture {
    gate: Option<FixturePublicationGate>,
    panic_before: bool,
    panic_after: bool,
    errno_after: Option<i32>,
}
impl Fixture {
    pub(super) fn before_close(&self) {
        if let Some(gate) = &self.gate {
            gate.helper_wait().unwrap();
        }
        assert!(
            !self.panic_before,
            "close fixture before raw descriptor transfer"
        );
    }
    pub(super) fn after_close(&self, terminal: CloseStatus) -> CloseStatus {
        assert!(
            !self.panic_after,
            "close fixture after actual close syscall"
        );
        match self.errno_after {
            Some(errno) => CloseStatus::Failed(errno),
            None => terminal,
        }
    }
}
async fn open(io: &Rc<IoAdapter>, path: &Path) -> Result<FileHandle, WorkerError> {
    let r = io.open(path, true).map_err(error)?;
    r.wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)
}
#[test]
fn dropped_external_waiter_preserves_private_pending_waiter_and_actual_close_credit() {
    let fixture = RootFixture::new();
    std::fs::write(fixture.0.join("rooted"), b"owned").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let r = io.open_directory_file(&dir, "rooted").map_err(error)?;
        let file = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(r);
        let identity = file.identity().map_err(error)?;
        let gate = FixturePublicationGate::new();
        *file.core.get().close_fixture.borrow_mut() = Some(Fixture {
            gate: Some(gate.clone()),
            panic_before: false,
            panic_after: false,
            errno_after: None,
        });
        let mut observer = file.observe_close().map_err(error)?.wait();
        poll_fn(|cx| {
            assert!(Pin::new(&mut observer).poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let before = ctx.counts().budget(Count::FileDescriptors).used();
        drop(file);
        gate.wait_entered().await;
        {
            let state = identity.control.get().state.lock().unwrap();
            assert!(
                state.task_waker.is_some()
                    && state.observer_waker.is_some()
                    && state.terminal.is_none()
            );
        }
        drop(observer);
        {
            let state = identity.control.get().state.lock().unwrap();
            assert!(
                state.task_waker.is_some()
                    && state.observer_waker.is_none()
                    && state.terminal.is_none()
            );
        }
        assert_eq!(ctx.counts().budget(Count::FileDescriptors).used(), before);
        let pool = ctx.memory().pool(Pool::Native);
        let used = pool.used();
        let limit = pool.limit();
        let pressure = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        gate.release();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if matches!(
                identity.control.get().state.lock().unwrap().terminal,
                Some(CloseStatus::Closed)
            ) {
                break;
            }
            assert!(std::time::Instant::now() < deadline);
            yield_owner().await;
        }
        assert_eq!(
            ctx.counts().budget(Count::FileDescriptors).used().items,
            before.items - 1
        );
        drop(pressure);
        Ok(())
    });
}

async fn yield_owner() {
    let mut first = true;
    poll_fn(|cx| {
        if first {
            first = false;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await
}

fn failed_close(panic_before: bool, panic_after: bool, errno_after: Option<i32>) {
    use crate::{
        config::BrokerConfig,
        runtime::Foundation,
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        mpsc,
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "kascada-close-terminal-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("owned"), b"actual rooted descriptor").unwrap();
    let config = BrokerConfig {
        shards: 1,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let options = WorkerOptions {
        driver: if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        },
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let owned = path.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(options, move |ctx| {
        let path = owned.clone();
        let tx = tx.clone();
        async move {
            let (root, io, dir) = directory(&ctx, &path).await?;
            let r = io.open_directory_file(&dir, "owned").map_err(error)?;
            let file = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let identity = file.identity().map_err(error)?;
            let internal_control=identity.control.try_clone().map_err(error)?;
            *file.core.get().close_fixture.borrow_mut() = Some(Fixture {
                gate: None,
                panic_before,
                panic_after,
                errno_after,
            });
            let observer = file.observe_close().map_err(error)?.wait();
            drop(file);
            let failed = match observer.await { Err(e) => e, Ok(_) => panic!("failed close cannot produce a witness") };
            if let Some(errno) = errno_after {
                assert!(matches!(failed,IoError::System(ref e) if e.raw_os_error()==Some(errno)));
                assert!(matches!(identity.control.get().state.lock().unwrap().terminal, Some(CloseStatus::Failed(e)) if e==errno));
            } else {
                assert!(matches!(failed, IoError::TaskFailed));
                assert!(ctx.validate(&ctx.token()).is_err());
                assert!(matches!(identity.control.get().state.lock().unwrap().terminal, Some(CloseStatus::TaskFailed)));
            }
            // External consumption never takes or clears the internal terminal.
            let internal = CloseTaskWait {
                control: internal_control,
                ctx: ctx.clone(),
            }
            .await;
            assert!(internal.is_err());
            assert!(
                identity
                    .control
                    .get()
                    .state
                    .lock()
                    .unwrap()
                    .terminal
                    .is_some()
            );
            drop((identity, dir, io, root));
            tx.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(
        report.failure.as_ref().is_some_and(|e| {
            let message = e.to_string();
            message.contains("descriptor close failed")
                || ((panic_before || panic_after)
                    && message == "file helper job panicked; completion may be unknown")
        }),
        "{:?}",
        report.failure
    );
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
    assert_eq!(
        std::fs::read(path.join("owned")).unwrap(),
        b"actual rooted descriptor"
    );
    std::fs::remove_dir_all(path).unwrap();
}
#[test]
fn helper_panic_before_raw_transfer_closes_owned_file_and_publishes_task_failed() {
    failed_close(true, false, None);
}
#[test]
fn helper_panic_after_actual_close_cannot_close_descriptor_twice() {
    failed_close(false, true, None);
}
#[test]
fn injected_post_syscall_errno_is_sticky_for_both_independent_waiters() {
    failed_close(false, false, Some(libc::EIO));
}

#[test]
fn panicking_external_wake_does_not_strand_internal_close_task() {
    struct Panics(std::sync::atomic::AtomicUsize);
    impl std::task::Wake for Panics {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            panic!("external wake fixture");
        }
    }
    let fixture = RootFixture::new();
    fixture.run(|ctx, path| async move {
        let io = IoAdapter::new(&ctx).map_err(error)?;
        let file = open(&io, &path.join("wake")).await?;
        let gate = FixturePublicationGate::new();
        *file.core.get().close_fixture.borrow_mut() = Some(Fixture {
            gate: Some(gate.clone()),
            panic_before: false,
            panic_after: false,
            errno_after: None,
        });
        let mut observer = file.observe_close().map_err(error)?.wait();
        let wake = std::sync::Arc::new(Panics(std::sync::atomic::AtomicUsize::new(0)));
        let waker = Waker::from(wake.clone());
        let identity = file.identity().map_err(error)?;
        assert!(
            Pin::new(&mut observer)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(file);
        gate.wait_entered().await;
        gate.release();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while wake.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            assert!(std::time::Instant::now() < deadline);
            yield_owner().await;
        }
        assert_eq!(wake.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(matches!(
            identity.control.get().state.lock().unwrap().terminal,
            Some(CloseStatus::Closed)
        ));
        let result = observer.await.map_err(error)?;
        drop((result, identity, io));
        Ok(())
    });
}

#[test]
fn accepted_rooted_close_drains_during_actual_closing_with_full_native_pressure() {
    use crate::{
        config::BrokerConfig,
        runtime::Foundation,
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    let fixture = RootFixture::new();
    std::fs::write(fixture.0.join("closing"), b"rooted closing").unwrap();
    let path = fixture.0.clone();
    let gate = FixturePublicationGate::new();
    let worker_gate = gate.clone();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let config = BrokerConfig {
        shards: 1,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let options = WorkerOptions {
        driver: if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        },
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let mut foundation = Foundation::start(options, move |ctx| {
        let path = path.clone();
        let gate = worker_gate.clone();
        let tx = tx.clone();
        async move {
            let (root, io, dir) = directory(&ctx, &path).await?;
            let r = io.open_directory_file(&dir, "closing").map_err(error)?;
            let file = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let identity = file.identity().map_err(error)?;
            *file.core.get().close_fixture.borrow_mut() = Some(Fixture {
                gate: Some(gate.clone()),
                panic_before: false,
                panic_after: false,
                errno_after: None,
            });
            let observer = file.observe_close().map_err(error)?.wait();
            drop(file);
            gate.wait_entered().await;
            let before = ctx.counts().budget(Count::FileDescriptors).used();
            let pool = ctx.memory().pool(Pool::Native);
            let used = pool.used();
            let limit = pool.limit();
            let pressure = pool
                .try_reserve(Capacity::new(
                    limit.bytes - used.bytes,
                    limit.items - used.items,
                ))
                .map_err(error)?;
            tx.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            assert!(ctx.is_closing());
            let witness = observer.await.map_err(error)?;
            assert!(witness.matches(&identity));
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used().items,
                before.items - 1
            );
            drop((witness, identity, pressure, dir, io, root));
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    foundation.close();
    gate.release();
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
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

impl FileHandle {
    pub(crate) fn fixture_hold_close(&self, gate: FixturePublicationGate) {
        self.fixture_close_error(gate, None);
    }
    pub(crate) fn fixture_close_error(
        &self,
        gate: FixturePublicationGate,
        errno_after: Option<i32>,
    ) {
        *self.core.get().close_fixture.borrow_mut() = Some(Fixture {
            gate: Some(gate),
            panic_before: false,
            panic_after: false,
            errno_after,
        });
    }
}

#[test]
fn unclaimed_close_observation_can_cancel_retry_and_claim_exactly_once() {
    let fixture = RootFixture::new();
    std::fs::write(fixture.0.join("rooted"), b"owned").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let receipt = io.open_directory_file(&dir, "rooted").map_err(error)?;
        let file = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(receipt);
        let identity = file.identity().map_err(error)?;
        let first = file.prepare_close_observation().map_err(error)?;
        assert!(first.available());
        drop(first); // Reversible preparation must not consume the sole claim.
        let one = file.prepare_close_observation().map_err(error)?;
        let two = file.prepare_close_observation().map_err(error)?;
        assert!(one.available() && two.available());
        let observer = one.claim().map_err(|(_, e)| error(e))?;
        assert!(!two.available());
        let (two, error_value) = match two.claim() {
            Err(failed) => failed,
            Ok(_) => panic!("duplicate unique close observation accepted"),
        };
        assert!(matches!(
            error_value,
            IoError::Admission(ReserveError::Exhausted)
        ));
        drop(two);
        let alias = file.try_clone().map_err(error)?;
        drop(file);
        let mut wait = observer.wait();
        poll_fn(|cx| {
            assert!(Pin::new(&mut wait).poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(alias);
        let witness = wait.await.map_err(error)?;
        assert!(witness.matches(&identity));
        Ok(())
    });
}
