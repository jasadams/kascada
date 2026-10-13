use super::*;
use crate::{
    config::BrokerConfig,
    io::publication::tests::{Fixture, directory, error},
    runtime::Foundation,
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{path::PathBuf, sync::Arc, time::Duration};
enum Event {
    Done,
    Close(std::sync::mpsc::SyncSender<()>),
    ClosedDispatchPool(std::sync::mpsc::SyncSender<compio::driver::AsyncifyPool>),
    RootProbe(PathBuf, std::sync::mpsc::SyncSender<bool>),
}
const WAIT: Duration = Duration::from_secs(20);

// Actual owners and pools are joined before any zero-budget assertion. Failure
// tests cannot use the ordinary publication fixture, which requires clean exit.
fn run<F, U>(fixture: &Fixture, failure: bool, f: F)
where
    F: Fn(ShardContext, PathBuf, std::sync::mpsc::SyncSender<Event>) -> U + Send + Sync + 'static,
    U: Future<Output = Result<(), WorkerError>> + 'static,
{
    let config = BrokerConfig {
        shards: 2,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let driver = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    let workers = WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let f = Arc::new(f);
    let path = fixture.0.clone();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (f, path, tx) = (f.clone(), path.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                f(ctx.clone(), path, tx.clone()).await?;
                tx.try_send(Event::Done).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    loop {
        match rx.recv_timeout(WAIT).unwrap() {
            Event::Done => break,
            Event::Close(ack) => {
                foundation.close();
                ack.send(()).unwrap();
            }
            Event::ClosedDispatchPool(ready) => {
                // Real closed pool injection runs on the fixture host, including
                // actual join, rather than blocking an owning shard executor.
                let pool = compio::driver::AsyncifyPool::try_new(1, WAIT).unwrap();
                pool.close_and_join().unwrap();
                ready.send(pool).unwrap();
            }
            Event::RootProbe(path, ack) => {
                use std::os::fd::AsRawFd;
                let root = std::fs::File::open(path).unwrap();
                // SAFETY: qualification host owns this independent directory FD.
                let blocked =
                    unsafe { libc::flock(root.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == -1;
                assert_eq!(
                    std::io::Error::last_os_error().raw_os_error(),
                    Some(libc::EWOULDBLOCK)
                );
                ack.send(blocked).unwrap();
            }
        }
    }
    let drained = foundation.drain(WAIT).unwrap();
    assert_eq!(drained.failure.is_some(), failure, "{:?}", drained.failure);
    for owner in &drained.owners {
        let helpers = owner.helpers.expect("actual helper join evidence");
        assert_eq!(helpers.outstanding, 0);
        assert_eq!(helpers.running, 0);
        assert_eq!(helpers.queued, 0);
        assert!(helpers.closed);
    }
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
async fn opened(io: &Rc<IoAdapter>, dir: &DirectoryHandle) -> Result<FileHandle, WorkerError> {
    let r = io.open_directory_file(dir, "orphan").map_err(error)?;
    r.wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)
}
fn prepared(io: &Rc<IoAdapter>, dir: &DirectoryHandle, file: &FileHandle) -> ReconciliationPermit {
    io.prepare_reconciliation(
        dir,
        &[],
        dir,
        [None, None, None],
        [
            Some(OrphanFile {
                file,
                name: "orphan",
            }),
            None,
            None,
        ],
    )
    .unwrap_or_else(|e| panic!("{e}"))
}
fn configure(
    permit: &ReconciliationPermit,
    gate: publication::FixturePublicationGate,
    panic_body: Option<bool>,
) {
    let mut helper = permit.control.get().helper.borrow_mut();
    let HelperInput::Reconciliation(body) = &mut helper.as_mut().unwrap().input else {
        unreachable!("reconciliation fixture input")
    };
    body.fixture = Some(Arc::new(FixtureReconciliationPlan {
        entry: Some(gate),
        barriers: None,
    }));
    body.panic_body = panic_body;
}
async fn pending_close(wait: &mut Pin<Box<CloseWait>>) {
    poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[test]
fn accepted_held_helper_survives_lost_interest_closing_pressure_and_preserves_fifo() {
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.0.join("partition")).unwrap();
    std::fs::write(fixture.0.join("partition/orphan"), b"orphan").unwrap();
    run(&fixture, false, |ctx, path, events| async move {
        let (root_lease, io, root_dir) = directory(&ctx, &path).await?;
        let r = io
            .open_descendant_directory(&root_dir, &["partition"])
            .map_err(error)?;
        let dir = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(r);
        let file = opened(&io, &dir).await?;
        let mut close = Box::pin(file.observe_close().map_err(error)?.wait());
        let first = io
            .prepare_reconciliation(
                &root_dir,
                &["partition"],
                &dir,
                [None, None, None],
                [
                    Some(OrphanFile {
                        file: &file,
                        name: "orphan",
                    }),
                    None,
                    None,
                ],
            )
            .map_err(error)?;
        let gate = publication::FixturePublicationGate::new();
        configure(&first, gate.clone(), None);
        let following = io
            .prepare_reconciliation(
                &root_dir,
                &["partition"],
                &dir,
                [None, None, None],
                [None, None, None],
            )
            .map_err(error)?;
        let first = first.execute().map_err(|(_, e)| error(e))?;
        gate.wait_entered().await;
        drop(first);
        drop(file);
        pending_close(&mut close).await;
        let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
        let operations = ctx.counts().budget(Count::Operations).used();
        drop((root_lease, root_dir));
        let (probe, locked) = std::sync::mpsc::sync_channel(1);
        events
            .send(Event::RootProbe(path.clone(), probe))
            .map_err(error)?;
        let deadline = std::time::Instant::now() + WAIT;
        loop {
            if let Ok(locked) = locked.try_recv() {
                assert!(locked);
                break;
            }
            assert!(std::time::Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            ctx.counts().budget(Count::FileDescriptors).used(),
            descriptors
        );
        assert_eq!(ctx.counts().budget(Count::Operations).used(), operations);
        assert_eq!(io.snapshot().sync_active, 1);
        assert_eq!(io.snapshot().sync_jobs.current.items, 2);
        assert_eq!(io.snapshot().jobs.current.items, 2);
        let (ack, closed) = std::sync::mpsc::sync_channel(1);
        events.send(Event::Close(ack)).map_err(error)?;
        while closed.try_recv().is_err() {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        let memory = ctx.memory().pool(Pool::Native);
        let remaining = memory.snapshot().limit.bytes - memory.used().bytes;
        let pressure = memory.try_reserve(Capacity::new(remaining, 0)).unwrap();
        let following = following.execute().map_err(|(_, e)| error(e))?;
        assert_eq!(io.snapshot().lane_queued, 1);
        assert_eq!(io.snapshot().lane_running, 1);
        let mut next = Box::pin(following.wait().map_err(error)?);
        poll_fn(|cx| {
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // Preparation rejects Closing; the preaccepted following task launches
        // under exhausted Native bytes and retains FIFO behind the held body.
        assert!(
            io.prepare_reconciliation(&dir, &[], &dir, [None, None, None], [None, None, None])
                .is_err()
        );
        gate.release();
        let result = next.await.map_err(error)?;
        assert!(result.failure.is_none());
        close.await.map_err(error)?;
        drop(pressure);
        assert_eq!(io.snapshot().sync_active, 0);
        assert!(!path.join("partition/orphan").exists());
        drop((dir, following, io));
        Ok(())
    });
}

#[test]
fn worker_panic_latches_public_failure_while_real_helper_and_pins_remain_held() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    run(&fixture, true, |ctx, path, _events| async move {
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let mut close = Box::pin(file.observe_close().map_err(error)?.wait());
        let permit = prepared(&io, &dir, &file);
        let control = permit.control.try_clone().map_err(error)?;
        let gate = publication::FixturePublicationGate::new();
        configure(&permit, gate.clone(), None);
        let receipt = permit.execute().map_err(|(_, e)| error(e))?;
        gate.wait_entered().await;
        control.get().panic_worker.set(true);
        control.get().task_waker.borrow_mut().take().unwrap().wake();
        assert!(matches!(
            receipt.wait().map_err(error)?.await,
            Err(IoError::TaskFailed)
        ));
        assert!(ctx.validate(&ctx.token()).is_err());
        assert_eq!(io.snapshot().sync_active, 1);
        drop(file);
        pending_close(&mut close).await;
        assert!(path.join("orphan").exists());
        gate.release();
        close.await.map_err(error)?;
        assert!(!path.join("orphan").exists());
        drop((control, receipt, root_lease, dir, io));
        Ok(())
    });
}

#[test]
fn actual_body_panics_before_and_after_unlink_are_terminal_unknown_without_witnesses() {
    for after in [false, true] {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
        run(&fixture, true, move |ctx, path, _events| async move {
            let (root_lease, io, dir) = directory(&ctx, &path).await?;
            let file = opened(&io, &dir).await?;
            let close = file.observe_close().map_err(error)?.wait();
            let permit = prepared(&io, &dir, &file);
            let gate = publication::FixturePublicationGate::new();
            configure(&permit, gate.clone(), Some(after));
            let delayed_unwind = publication::FixturePublicationGate::new();
            permit
                .control
                .get()
                .helper
                .borrow_mut()
                .as_mut()
                .unwrap()
                .token
                .delayed_unwind = Some(delayed_unwind.clone());
            let receipt = permit.execute().map_err(|(_, e)| error(e))?;
            gate.wait_entered().await;
            drop(file);
            gate.release();
            assert!(matches!(
                receipt.wait().map_err(error)?.await,
                Err(IoError::TaskFailed)
            ));
            delayed_unwind.wait_entered().await;
            // Outer asyncify catch/failure hook cannot have run while this gate
            // holds resumed unwind. The failed receipt must already be fenced.
            assert!(ctx.validate(&ctx.token()).is_err());
            let helpers = ctx.file_helpers().snapshot();
            assert!(helpers.running > 0);
            assert!(!helpers.failed);
            delayed_unwind.release();
            close.await.map_err(error)?;
            assert_eq!(path.join("orphan").exists(), !after);
            drop((receipt, root_lease, dir, io));
            Ok(())
        });
    }
}

#[test]
fn pool_closed_before_dispatch_returns_definite_no_mutation_failure() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    run(&fixture, false, |ctx, path, events| async move {
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let permit = prepared(&io, &dir, &file);
        let (ready, closed) = std::sync::mpsc::sync_channel(1);
        events
            .send(Event::ClosedDispatchPool(ready))
            .map_err(error)?;
        let deadline = std::time::Instant::now() + WAIT;
        let dispatch_pool = loop {
            if let Ok(pool) = closed.try_recv() {
                break pool;
            }
            assert!(std::time::Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        };
        assert!(dispatch_pool.is_closed());
        *permit.control.get().dispatch_pool.borrow_mut() = Some(dispatch_pool);
        let receipt = permit.execute().map_err(|(_, e)| error(e))?;
        let result = receipt.wait().map_err(error)?.await.map_err(error)?;
        let failure = result.failure.unwrap();
        assert_eq!(failure.action, ReconciliationAction::Ancestors);
        assert_eq!(failure.error.kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(failure.error.raw_os_error(), Some(libc::EPIPE));
        assert!(!failure.namespace_may_have_changed);
        assert!(result.existing.iter().all(Option::is_none));
        assert!(result.orphans.iter().all(Option::is_none));
        assert!(path.join("orphan").exists());
        drop((receipt, file, root_lease, dir, io));
        Ok(())
    });
}

#[test]
fn launch_refusal_restores_prepared_job_and_allows_exact_retry_without_mutation() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    run(&fixture, false, |ctx, path, _events| async move {
        eprintln!(
            "KAS-36 GNU debug test layout [helper box, owner, cell backing, cell alias, token alias, tracked frame, two boxed frames]: {:?}",
            custody_layout()
        );
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let permit = prepared(&io, &dir, &file);
        let original = {
            let mut custody = permit.control.get().custody.borrow_mut();
            // Deliberate launch-frame mismatch exercises the actual TaskPermit
            // refusal branch without introducing a production refusal hook.
            custody
                .as_mut()
                .unwrap()
                .job
                .permit
                .replace(ctx.reserve_task(0).map_err(error)?)
                .unwrap()
        };
        let permit = match permit.execute() {
            Err((permit, IoError::Admission(ReserveError::Impossible))) => permit,
            _ => panic!("exact launch refusal expected"),
        };
        assert!(path.join("orphan").exists());
        assert!(permit.control.get().helper.borrow().is_some());
        assert!(!permit.completion.get().state.lock().unwrap().finished);
        assert!(io.lanes.queue.borrow().is_empty());
        assert_eq!(io.snapshot().sync_active, 0);
        let rejected = permit
            .control
            .get()
            .custody
            .borrow_mut()
            .as_mut()
            .unwrap()
            .job
            .permit
            .replace(original)
            .unwrap();
        drop(rejected);
        let receipt = permit.execute().map_err(|(_, e)| error(e))?;
        let result = receipt.wait().map_err(error)?.await.map_err(error)?;
        assert!(result.failure.is_none());
        assert!(result.orphans[0].is_some());
        assert!(!path.join("orphan").exists());
        drop((result, receipt, file, root_lease, dir, io));
        Ok(())
    });
}

#[test]
fn public_waker_panic_overrides_untaken_success_without_losing_physical_result_custody() {
    struct PanicWake;
    impl std::task::Wake for PanicWake {
        fn wake(self: Arc<Self>) {
            panic!("qualification public wake panic");
        }
    }
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    run(&fixture, true, |ctx, path, _events| async move {
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let close = file.observe_close().map_err(error)?.wait();
        let permit = prepared(&io, &dir, &file);
        let gate = publication::FixturePublicationGate::new();
        configure(&permit, gate.clone(), None);
        let receipt = permit.execute().map_err(|(_, e)| error(e))?;
        gate.wait_entered().await;
        let mut wait = Box::pin(receipt.wait().map_err(error)?);
        let wake = Waker::from(Arc::new(PanicWake));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&wake))
                .is_pending()
        );
        drop(file);
        gate.release();
        let deadline = std::time::Instant::now() + WAIT;
        while !ctx.is_closing() {
            assert!(std::time::Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(matches!(wait.await, Err(IoError::TaskFailed)));
        close.await.map_err(error)?;
        assert!(!path.join("orphan").exists());
        drop((receipt, root_lease, dir, io));
        Ok(())
    });
}

#[test]
fn observer_panic_before_first_dispatch_cannot_retract_accepted_body() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    run(&fixture, true, |ctx, path, _events| async move {
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let close = file.observe_close().map_err(error)?.wait();
        let permit = prepared(&io, &dir, &file);
        let gate = publication::FixturePublicationGate::new();
        configure(&permit, gate.clone(), None);
        permit.control.get().panic_worker.set(true);
        let receipt = permit.execute().map_err(|(_, e)| error(e))?;
        assert!(matches!(
            receipt.wait().map_err(error)?.await,
            Err(IoError::TaskFailed)
        ));
        assert!(ctx.is_closing());
        gate.wait_entered().await;
        assert!(path.join("orphan").exists());
        assert_eq!(io.snapshot().sync_active, 1);
        drop(file);
        gate.release();
        close.await.map_err(error)?;
        assert!(!path.join("orphan").exists());
        drop((receipt, root_lease, dir, io));
        Ok(())
    });
}

#[test]
fn pool_capacity_wait_keeps_accepted_job_and_pins_until_actual_dispatch() {
    struct Held(publication::FixturePublicationGate);
    impl Dispatchable for Held {
        fn run(self: Box<Self>) {
            self.0.helper_wait().unwrap();
        }
    }
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    run(&fixture, false, |ctx, path, _events| async move {
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let mut close = Box::pin(file.observe_close().map_err(error)?.wait());
        let permit = prepared(&io, &dir, &file);
        let running = publication::FixturePublicationGate::new();
        let queued = publication::FixturePublicationGate::new();
        assert!(ctx.file_helpers().dispatch(Held(running.clone())).is_ok());
        running.wait_entered().await;
        assert!(ctx.file_helpers().dispatch(Held(queued.clone())).is_ok());
        let before_refusals = ctx.file_helpers().snapshot().refusals;
        let receipt = permit.execute().map_err(|(_, e)| error(e))?;
        drop(receipt);
        drop(file);
        let deadline = std::time::Instant::now() + WAIT;
        while ctx.file_helpers().snapshot().refusals <= before_refusals {
            assert!(std::time::Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        let held = ctx.file_helpers().snapshot();
        assert_eq!((held.running, held.queued, held.outstanding), (1, 1, 2));
        assert_eq!(io.snapshot().sync_active, 1);
        assert_eq!(io.snapshot().jobs.current.items, 1);
        pending_close(&mut close).await;
        assert!(path.join("orphan").exists());
        running.release();
        queued.wait_entered().await;
        queued.release();
        close.await.map_err(error)?;
        assert!(!path.join("orphan").exists());
        let helpers = ctx.file_helpers().snapshot();
        assert!(helpers.outstanding_high_water <= 2);
        assert!(helpers.running_high_water <= 1);
        assert!(helpers.queued_high_water <= helpers.outstanding_high_water);
        // Queued includes receiver handoffs, not just the physical channel.
        // A handoff can free its channel slot before becoming running, so its
        // lifetime high-water may reach two. The held snapshot above verifies
        // the exact one-running/one-queued capacity-refusal boundary instead.
        drop((root_lease, dir, io));
        Ok(())
    });
}

#[test]
fn partial_prepare_verification_fd_refusal_refunds_task_cell_and_pins_exactly() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    run(&fixture, false, |ctx, path, _events| async move {
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let mut settled = ctx.file_helpers().capacity_waiter().map_err(error)?;
        compio::time::timeout(WAIT, async {
            loop {
                settled.reset();
                if ctx.file_helpers().snapshot().outstanding == 0 {
                    break;
                }
                settled.wait().await.map_err(error)?;
            }
            Ok::<(), WorkerError>(())
        })
        .await
        .map_err(error)??;
        drop(settled);
        let descriptors = ctx.counts().budget(Count::FileDescriptors);
        let remaining = descriptors.snapshot().limit.items - descriptors.used().items;
        let pressure = descriptors
            .try_reserve(Capacity::new(0, remaining))
            .unwrap();
        let before_native = ctx.memory().pool(Pool::Native).used();
        let before_operations = ctx.counts().budget(Count::Operations).used();
        let before_jobs = ctx.counts().budget(Count::FileJobs).used();
        let before_fds = descriptors.used();
        assert_eq!(ctx.file_helpers().snapshot().outstanding, 0);
        assert!(matches!(
            io.prepare_reconciliation(
                &dir,
                &[],
                &dir,
                [None, None, None],
                [
                    Some(OrphanFile {
                        file: &file,
                        name: "orphan"
                    }),
                    None,
                    None
                ]
            ),
            Err(IoError::Admission(ReserveError::Exhausted))
        ));
        assert_eq!(ctx.memory().pool(Pool::Native).used(), before_native);
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            before_operations
        );
        assert_eq!(ctx.counts().budget(Count::FileJobs).used(), before_jobs);
        assert_eq!(descriptors.used(), before_fds);
        assert_eq!(ctx.file_helpers().snapshot().outstanding, 0);
        assert_eq!(io.snapshot().jobs.current.items, 0);
        assert_eq!(io.snapshot().sync_active, 0);
        assert_eq!(io.snapshot().lane_queued, 0);
        assert!(path.join("orphan").exists());
        drop(pressure);
        let receipt = prepared(&io, &dir, &file)
            .execute()
            .map_err(|(_, e)| error(e))?;
        let result = receipt.wait().map_err(error)?.await.map_err(error)?;
        assert!(result.failure.is_none());
        assert!(result.orphans[0].is_some());
        assert!(!path.join("orphan").exists());
        drop((result, receipt, file, root_lease, dir, io));
        Ok(())
    });
}

#[test]
fn read_only_resync_body_panics_at_file_or_name_barrier_never_deliver_witnesses() {
    for barrier in [FixtureBarrier::File, FixtureBarrier::Name] {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("orphan"), b"required stable bytes").unwrap();
        run(&fixture, true, move |ctx, path, _| async move {
            let (root, io, dir) = directory(&ctx, &path).await?;
            let file = opened(&io, &dir).await?;
            let close = file.observe_close().map_err(error)?.wait();
            let permit = io
                .prepare_reconciliation(
                    &dir,
                    &[],
                    &dir,
                    [
                        Some(ExistingFile {
                            file: &file,
                            name: "orphan",
                        }),
                        None,
                        None,
                    ],
                    [None, None, None],
                )
                .map_err(error)?;
            let gate = publication::FixturePublicationGate::new();
            {
                let mut helper = permit.control.get().helper.borrow_mut();
                let HelperInput::Reconciliation(body) = &mut helper.as_mut().unwrap().input else {
                    unreachable!()
                };
                body.fixture = Some(
                    FixtureReconciliation {
                        target: Some(("orphan".to_owned(), barrier)),
                        gate: Some(gate.clone()),
                        fail: false,
                        panic: true,
                        trace: Default::default(),
                    }
                    .into_shared(),
                );
            }
            let receipt = permit.execute().map_err(|(_, e)| error(e))?;
            gate.wait_entered().await;
            drop(file);
            let mut close = Box::pin(close);
            pending_close(&mut close).await;
            assert_eq!(io.snapshot().sync_active, 1);
            gate.release();
            assert!(matches!(
                receipt.wait().map_err(error)?.await,
                Err(IoError::TaskFailed)
            ));
            close.await.map_err(error)?;
            assert_eq!(
                std::fs::read(path.join("orphan")).unwrap(),
                b"required stable bytes"
            );
            drop((receipt, root, dir, io));
            Ok(())
        });
    }
}

#[test]
fn truncate_body_panic_after_mutation_is_unknown_without_witness_and_closes_actual_pins() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), [7u8; 200]).unwrap();
    run(&fixture, true, |ctx, path, _events| async move {
        let (root_lease, io, dir) = directory(&ctx, &path).await?;
        let file = opened(&io, &dir).await?;
        let mut close = Box::pin(file.observe_close().map_err(error)?.wait());
        let gate = publication::FixturePublicationGate::new();
        FIXTURE.with(|f| {
            *f.borrow_mut() = Some(
                FixtureReconciliation {
                    target: Some(("orphan".to_owned(), FixtureBarrier::Truncated)),
                    gate: Some(gate.clone()),
                    fail: false,
                    panic: true,
                    trace: Default::default(),
                }
                .into_shared(),
            )
        });
        let permit = io
            .prepare_reconciliation(
                &dir,
                &[],
                &dir,
                [
                    Some(ExistingFile {
                        file: &file,
                        name: "orphan",
                    }),
                    None,
                    None,
                ],
                [None, None, None],
            )
            .map_err(error)?
            .truncate_existing(200, 160)
            .map_err(error)?;
        FIXTURE.with(|f| *f.borrow_mut() = None);
        let receipt = permit.execute().map_err(|(_, e)| error(e))?;
        gate.wait_entered().await;
        drop(file);
        pending_close(&mut close).await;
        assert_eq!(io.snapshot().sync_active, 1);
        gate.release();
        assert!(matches!(
            receipt.wait().map_err(error)?.await,
            Err(IoError::TaskFailed)
        ));
        assert!(ctx.validate(&ctx.token()).is_err());
        close.await.map_err(error)?;
        drop((receipt, root_lease, dir, io));
        Ok(())
    });
    assert_eq!(std::fs::read(fixture.0.join("orphan")).unwrap(), [7u8; 160]);
}

#[test]
fn truncate_program_pressure_refuses_before_dispatch_and_stale_length_never_mutates() {
    for pressure in [true, false] {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("orphan"), [7u8; 200]).unwrap();
        run(&fixture, false, move |ctx, path, _events| async move {
            let (root_lease, io, dir) = directory(&ctx, &path).await?;
            let file = opened(&io, &dir).await?;
            let close = file.observe_close().map_err(error)?.wait();
            let permit = io
                .prepare_reconciliation(
                    &dir,
                    &[],
                    &dir,
                    [
                        Some(ExistingFile {
                            file: &file,
                            name: "orphan",
                        }),
                        None,
                        None,
                    ],
                    [None, None, None],
                )
                .map_err(error)?;
            if pressure {
                let pool = ctx.memory().pool(Pool::Native);
                let used = pool.used();
                let fill = pool
                    .try_reserve(Capacity::new(pool.limit().bytes - used.bytes, 0))
                    .unwrap();
                assert!(permit.truncate_existing(200, 160).is_err());
                drop(fill);
            } else {
                let receipt = permit
                    .truncate_existing(201, 160)
                    .map_err(error)?
                    .execute()
                    .map_err(|(_, e)| error(e))?;
                let done = receipt.wait().map_err(error)?.await.map_err(error)?;
                assert!(done.failure.is_some());
                assert!(done.existing.iter().all(Option::is_none));
                assert!(!done.failure.as_ref().unwrap().namespace_may_have_changed);
                drop((done, receipt));
            }
            drop(file);
            close.await.map_err(error)?;
            drop((root_lease, dir, io));
            Ok(())
        });
        assert_eq!(std::fs::read(fixture.0.join("orphan")).unwrap(), [7u8; 200]);
    }
}
