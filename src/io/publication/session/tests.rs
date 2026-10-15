use super::super::tests::{Fixture, directory, error, input, plan};
use super::*;
use std::time::Duration;

async fn old_file(io: &Rc<IoAdapter>, dir: &DirectoryHandle) -> Result<FileHandle, WorkerError> {
    let receipt = io
        .open_directory_file(dir, "partition.state")
        .map_err(error)?;
    receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)
}
// Helper replies can wake the owner before RootChildJob drops its boxed inputs.
// Observe actual helper retirement before measuring incremental preflight credit.
async fn startup_helpers_retired(ctx: &ShardContext) -> Result<(), WorkerError> {
    let mut waiter = ctx.file_helpers().capacity_waiter().map_err(error)?;
    compio::time::timeout(Duration::from_secs(10), async {
        loop {
            waiter.reset();
            if ctx.file_helpers().snapshot().outstanding == 0 {
                return Ok(());
            }
            waiter.wait().await.map_err(error)?;
        }
    })
    .await
    .map_err(error)?
}

fn files(ctx: &ShardContext) -> [SessionFile<'static>; 3] {
    [
        SessionFile {
            temporary: ".intent.tmp",
            final_name: "partition.state",
            policy: PublicationPolicy::ReplacePartitionState,
            buffer: input(ctx, b"intent"),
        },
        SessionFile {
            temporary: ".header.tmp",
            final_name: "segment-3",
            policy: PublicationPolicy::NewGeneration,
            buffer: input(ctx, b"immutable header"),
        },
        SessionFile {
            temporary: ".final.tmp",
            final_name: "partition.state",
            policy: PublicationPolicy::ReplacePartitionState,
            buffer: input(ctx, b"final"),
        },
    ]
}
fn prepare(
    io: &Rc<IoAdapter>,
    dir: &DirectoryHandle,
    old: &FileHandle,
) -> PublicationSessionPermit {
    io.prepare_publication_session(
        dir,
        files(&io.ctx),
        StatePredecessor::capture(dir, old).unwrap(),
    )
    .unwrap_or_else(|(_, _, e)| panic!("{e}"))
}
async fn stage(
    session: &mut PublicationSession,
    index: usize,
) -> Result<PublicationCompletion, WorkerError> {
    session.request_next(index).map_err(error)?;
    poll_fn(|cx| session.poll_stage(index, cx))
        .await
        .map_err(error)
}
fn fixture() -> Fixture {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("partition.state"), b"old").unwrap();
    fixture
}
#[test]
fn three_stages_are_exact_monotonic_and_park_outside_fifo() {
    let fixture = fixture();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        let old_id = old.identity().map_err(error)?;
        let old_close = old.observe_close().map_err(error)?;
        let permit = prepare(&io, &dir, &old);
        let intent_id = permit.file_identity(0).map_err(error)?;
        let intent_close = permit.observe_candidate_close(0).map_err(error)?;
        let mut session = permit.start();
        assert!(matches!(session.request_next(1), Err(IoError::Invalid)));
        let mut intent = stage(&mut session, 0)
            .await?
            .result
            .map_err(|e| error(e.error))?;
        assert!(intent.take_displaced().unwrap().matches(&old_id));
        assert_eq!(io.snapshot().sync_active, 0);
        // A real unrelated publication can enter while the session is parked.
        let receipt = plan(
            &io,
            &dir,
            &[],
            ".other.tmp",
            "other",
            PublicationPolicy::NewGeneration,
            b"other",
        )
        .execute();
        let other = receipt.wait().map_err(error)?.await.map_err(error)?;
        other.result.map_err(|e| error(e.error))?;
        assert!(session.owner.get().results.borrow()[1].is_none());
        assert!(session.owner.get().work.borrow()[1].is_some());
        let header = stage(&mut session, 1).await?;
        assert_eq!(header.buffer.as_slice(), b"immutable header");
        let header = header.result.map_err(|e| error(e.error))?;
        let mut final_state = stage(&mut session, 2)
            .await?
            .result
            .map_err(|e| error(e.error))?;
        assert!(final_state.take_displaced().unwrap().matches(&intent_id));
        drop(old);
        drop(intent);
        assert!(old_close.wait().await.map_err(error)?.matches(&old_id));
        assert!(
            intent_close
                .wait()
                .await
                .map_err(error)?
                .matches(&intent_id)
        );
        drop((header, final_state, session));
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"final"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("segment-3")).unwrap(),
        b"immutable header"
    );
    assert!(!fixture.0.join(".intent.tmp").exists());
}
#[test]
fn saturated_native_after_preclaim_requires_no_new_admission() {
    let fixture = fixture();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        let permit = prepare(&io, &dir, &old);
        let pool = ctx.memory().pool(Pool::Native);
        let used = pool.used();
        let limit = pool.limit();
        let pressure = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        let mut session = permit.start();
        for index in 0..3 {
            stage(&mut session, index)
                .await?
                .result
                .map_err(|e| error(e.error))?;
        }
        drop((pressure, session));
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"final"
    );
}
#[test]
fn preflight_pressure_returns_exact_buffers_and_predecessor() {
    let fixture = fixture();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        startup_helpers_retired(&ctx).await?;
        let identity = old.identity().map_err(error)?;
        let predecessor = StatePredecessor::capture(&dir, &old).map_err(error)?;
        let file_plans = files(&ctx);
        let pointers = file_plans
            .each_ref()
            .map(|file| file.buffer.as_slice().as_ptr());
        let pool = ctx.memory().pool(Pool::Native);
        let used = pool.used();
        let limit = pool.limit();
        let pressure = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        let (buffers, predecessor, error_value) =
            match io.prepare_publication_session(&dir, file_plans, predecessor) {
                Ok(_) => panic!("unfunded session"),
                Err(returned) => returned,
            };
        assert!(matches!(
            error_value,
            IoError::Admission(ReserveError::Exhausted)
        ));
        assert_eq!(
            buffers.each_ref().map(|buffer| buffer.as_slice().as_ptr()),
            pointers
        );
        assert!(predecessor.retirement.matches(&identity));
        drop(pressure);
        let [a, b, c] = buffers;
        let mut requests = files(&ctx);
        requests[0].buffer = a;
        requests[1].buffer = b;
        requests[2].buffer = c;
        // Enough credit to construct only a prefix of the fixed physical plan,
        // including early file cores. Refusal still returns all original bytes
        // and predecessor; no partially accepted worker or task remains.
        let baseline = pool.used();
        // Initial worker/custody tasks, helper box and Finish/native control
        // consume nine items. The first path/candidate/Open cell adds seven;
        // the next path/descriptor backing adds two before close-box refusal.
        let partial_items = 2 + 1 + 6 + (1 + 5 + 1) + 2;
        let pressure = pool
            .try_reserve(Capacity::new(
                0,
                limit.items - baseline.items - partial_items,
            ))
            .map_err(error)?;
        let (buffers, predecessor, error_value) =
            match io.prepare_publication_session(&dir, requests, predecessor) {
                Ok(_) => panic!("partial preflight unexpectedly funded"),
                Err(returned) => returned,
            };
        assert!(matches!(
            error_value,
            IoError::Admission(ReserveError::Exhausted)
        ));
        assert_eq!(
            buffers.each_ref().map(|buffer| buffer.as_slice().as_ptr()),
            pointers
        );
        assert!(predecessor.retirement.matches(&identity));
        drop(pressure);
        assert_eq!(pool.used(), baseline);

        let [a, b, c] = buffers;
        let mut returned = files(&ctx); // discard the redundant fixture buffers below.
        returned[0].buffer = a;
        returned[1].buffer = b;
        returned[2].buffer = c;
        let permit = io
            .prepare_publication_session(&dir, returned, predecessor)
            .unwrap_or_else(|(_, _, e)| panic!("{e}"));
        drop(permit); // Reversible abandonment never creates a temporary.
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"old"
    );
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 1);
}
fn dropped_interest_qualification(open: bool) {
    let fixture = fixture();
    fixture.run(move |ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        let gate = FixturePublicationGate::new();
        let permit = prepare(&io, &dir, &old).fixture_pause(0, gate.clone(), open);
        let mut session = permit.start();
        session.request_next(0).map_err(error)?;
        gate.wait_entered().await;
        let held = io.snapshot();
        assert_eq!(held.sync_active, 1);
        let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
        let native = ctx.memory().pool(Pool::Native).used();
        assert_eq!(
            !session.owner.get().opens[0]
                .as_ref()
                .unwrap()
                .consumed
                .get(),
            open
        );
        drop(session);
        compio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(io.snapshot().sync_active, 1);
        assert_eq!(
            ctx.counts().budget(Count::FileDescriptors).used(),
            descriptors
        );
        assert_eq!(
            ctx.memory().pool(Pool::Native).used(),
            Capacity::new(
                native.bytes - LeasedArc::<Owner>::reference_charge().bytes,
                native.items,
            )
        );
        if open {
            assert!(std::fs::read(path.join(".intent.tmp")).unwrap().is_empty());
        }
        gate.release();
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"intent"
    );
    assert!(!fixture.0.join("segment-3").exists());
    assert!(!fixture.0.join(".final.tmp").exists());
}
#[test]
fn dropped_interest_drains_current_helper_and_never_starts_later_stage() {
    dropped_interest_qualification(false);
}
#[test]
fn dropped_interest_while_shared_open_held_retains_funding_and_stops_later_stages() {
    dropped_interest_qualification(true);
}
#[test]
fn failed_stage_returns_exact_prefix_and_stops_future_files() {
    let fixture = fixture();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        let mut session = prepare(&io, &dir, &old)
            .fixture_fail(1, FixturePublicationFault::DirectorySync)
            .unwrap()
            .start();
        stage(&mut session, 0)
            .await?
            .result
            .map_err(|e| error(e.error))?;
        let done = stage(&mut session, 1).await?;
        assert_eq!(done.bytes_completed, b"immutable header".len());
        assert_eq!(done.buffer.as_slice(), b"immutable header");
        let failure = done
            .result
            .err()
            .expect("injected EIO after actual file write/sync/rename");
        assert_eq!(failure.stage, PublicationStage::DirectorySynchronization);
        assert!(failure.mutation_attempted && failure.artifact.is_some());
        drop((failure, session));
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"intent"
    );
    assert!(fixture.0.join("segment-3").exists());
    assert!(!fixture.0.join(".final.tmp").exists());
}

/// Expected task panic uses its own supervisor fixture: the ordinary primitive
/// fixture continues to reject every unexpected supervisor failure.
fn panic_qualification(
    open: bool,
    native: bool,
    helper: bool,
    stored: bool,
    capacity: bool,
    fifo: bool,
) {
    use crate::{
        config::BrokerConfig,
        runtime::Foundation,
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    let fixture = fixture();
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
    let path = fixture.0.clone();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(options, move |ctx| {
        let path = path.clone();
        let tx = tx.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let old = old_file(&io, &dir).await?;
            let gate = FixturePublicationGate::new();
            let blocker = FixturePublicationGate::new();
            let queued = FixturePublicationGate::new();
            let _release_gate = gate.release_on_drop();
            let _release_blocker = blocker.release_on_drop();
            let _release_queued = queued.release_on_drop();
            struct Block(FixturePublicationGate);
            impl Dispatchable for Block {
                fn run(self: Box<Self>) {
                    self.0.helper_wait().unwrap();
                }
            }
            let permit = if native {
                let mut permit = prepare(&io, &dir, &old);
                permit
                    .fixture_pause_after(0, FixturePublicationBoundary::Write, gate.clone())
                    .map_err(error)?;
                permit
            } else {
                prepare(&io, &dir, &old).fixture_pause(0, gate.clone(), open)
            };
            let paths = permit.owner.get().bindings.borrow()[0]
                .as_ref()
                .unwrap()
                ._paths
                .charge();
            let mut session = permit.start();
            // Independently preaccepted IO cannot overtake the active physical
            // stage even if its worker unwinds before receiving a helper result.
            let following = plan(
                &io,
                &dir,
                &[],
                ".following.tmp",
                "following",
                PublicationPolicy::NewGeneration,
                b"following",
            );
            let mut leading = if fifo {
                let mut permit = plan(
                    &io,
                    &dir,
                    &[],
                    ".leading.tmp",
                    "leading",
                    PublicationPolicy::NewGeneration,
                    b"leading",
                );
                permit.plan.work.open_pause = Some(blocker.clone());
                let receipt = permit.execute();
                blocker.wait_entered().await;
                Some(receipt)
            } else {
                None
            };
            let refusals = ctx.file_helpers().snapshot().refusals;
            if capacity {
                assert!(ctx.file_helpers().dispatch(Block(blocker.clone())).is_ok());
                blocker.wait_entered().await;
                assert!(ctx.file_helpers().dispatch(Block(queued.clone())).is_ok());
            }
            session.request_next(0).map_err(error)?;
            if fifo {
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while session.owner.get().opens[0]
                    .as_ref()
                    .unwrap()
                    .pending
                    .borrow()
                    .is_none()
                {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "Open accepted before FIFO wait"
                    );
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                assert!(!path.join(".intent.tmp").exists());
            } else if capacity {
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while ctx.file_helpers().snapshot().refusals <= refusals {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "actual Open dispatch refusal"
                    );
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                assert!(
                    session.owner.get().opens[0]
                        .as_ref()
                        .unwrap()
                        .pending
                        .borrow()
                        .is_some()
                );
                assert!(!path.join(".intent.tmp").exists());
            } else {
                gate.wait_entered().await;
            }
            let mut native_release = None;
            if native {
                assert_eq!(std::fs::read(path.join(".intent.tmp")).unwrap(), b"intent");
                ctx.file_helpers()
                    .dispatch(Block(blocker.clone()))
                    .map_err(|_| error("fixture helper queue full"))?;
                let submitted = FixturePublicationGate::new();
                native_release = Some(submitted.release_on_drop());
                *session.owner.get().native_submission.borrow_mut() = Some(submitted.clone());
                gate.release();
                blocker.wait_entered().await;
                compio::time::timeout(Duration::from_secs(5), submitted.wait_entered())
                    .await
                    .expect("actual opcode not submitted");
                // Deliberately let the controller miss the original transient
                // observation window. The worker's exact poll boundary retains
                // the submitted opcode, even if completion becomes ready.
                compio::time::sleep(Duration::from_millis(10)).await;
                assert!(session.owner.get().physical.backing_native_for_test());
            }
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            if open && !native {
                assert!(session.owner.get().opens[0].is_some());
                assert!(
                    !session.owner.get().opens[0]
                        .as_ref()
                        .unwrap()
                        .cell
                        .retired_for_test()
                );
                if !capacity && !fifo {
                    assert!(std::fs::read(path.join(".intent.tmp")).unwrap().is_empty());
                }
            }
            assert!(paths.bytes > 0);
            if helper {
                gate.fixture_panic_after_release();
                gate.release();
            } else {
                if stored {
                    gate.release();
                    // Keep this owner test turn until the real helper retires,
                    // so its queued worker cannot take the successful payload.
                    // No executor/production path uses this bounded test barrier.
                    let deadline = std::time::Instant::now() + Duration::from_secs(5);
                    while !session.owner.get().opens[0]
                        .as_ref()
                        .unwrap()
                        .cell
                        .retired_for_test()
                    {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "Open helper retirement"
                        );
                        std::thread::yield_now();
                    }
                }
                session.fixture_panic_worker();
            }
            let result = poll_fn(|cx| session.poll_stage(0, cx)).await;
            drop(native_release);
            if helper {
                assert!(ctx.validate(&ctx.token()).is_err());
                let done = result.map_err(error)?;
                let failure = done
                    .result
                    .as_ref()
                    .err()
                    .expect("helper panic must fail publication");
                assert_eq!(failure.error.to_string(), IoError::TaskFailed.to_string());
                assert!(failure.mutation_attempted);
                assert_eq!(
                    failure.stage,
                    if open {
                        PublicationStage::ExclusiveCreation
                    } else {
                        PublicationStage::Rename
                    }
                );
                drop((done.buffer, done.result));
            } else {
                assert!(matches!(result, Err(IoError::TaskFailed)));
            }
            // Retain the semantic Session while its independent custodian holds
            // actual helper/native work, exact descriptor and path obligations.
            if !helper && !stored {
                assert_eq!(
                    session.owner.get().bindings.borrow()[0]
                        .as_ref()
                        .unwrap()
                        ._paths
                        .charge(),
                    paths
                );
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used(),
                    descriptors
                );
                assert_eq!(io.snapshot().sync_active, 1);
            }
            let mut r = following.execute();
            if !helper && !stored {
                poll_fn(|cx| {
                    assert!(r.poll_owned(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            if fifo {
                assert!(
                    session.owner.get().opens[0]
                        .as_ref()
                        .unwrap()
                        .pending
                        .borrow()
                        .is_some()
                );
                blocker.release();
                let leading = leading.take().unwrap();
                let done = leading.wait().map_err(error)?.await.map_err(error)?;
                done.result.map_err(|e| error(e.error))?;
                gate.wait_entered().await;
                assert!(std::fs::read(path.join(".intent.tmp")).unwrap().is_empty());
                gate.release();
            } else if capacity {
                assert!(
                    session.owner.get().opens[0]
                        .as_ref()
                        .unwrap()
                        .pending
                        .borrow()
                        .is_some()
                );
                blocker.release();
                queued.wait_entered().await;
                queued.release();
                gate.wait_entered().await;
                assert!(std::fs::read(path.join(".intent.tmp")).unwrap().is_empty());
                gate.release();
            } else if native {
                blocker.release();
            } else {
                gate.release();
            }
            let completed = r.wait().map_err(error)?.await.map_err(error)?;
            completed.result.map_err(|e| error(e.error))?;
            drop((completed.buffer, r, session, old, dir, io, _root));
            tx.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(
        report.failure.as_ref().is_some_and(|e| if helper {
            e.to_string() == "file helper job panicked; completion may be unknown"
        } else {
            e.to_string().contains("local task panicked")
        }),
        "{:?}",
        report.failure
    );
    for owner in &report.owners {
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
    assert_eq!(
        std::fs::read(fixture.0.join("following")).unwrap(),
        b"following"
    );
    if open {
        assert_eq!(
            std::fs::read(fixture.0.join("partition.state")).unwrap(),
            b"old"
        );
        let temporary = std::fs::read(fixture.0.join(".intent.tmp")).unwrap();
        if native {
            assert_eq!(temporary, b"intent");
        } else {
            assert!(temporary.is_empty());
        }
    } else {
        assert_eq!(
            std::fs::read(fixture.0.join("partition.state")).unwrap(),
            b"intent"
        );
    }
    assert!(!fixture.0.join("segment-3").exists());
}
#[test]
fn worker_unwind_while_open_helper_held_retains_descriptors_paths_and_fifo() {
    panic_qualification(true, false, false, false, false, false);
}
#[test]
fn worker_unwind_after_shared_open_success_stored_adopts_exact_candidate_for_close() {
    panic_qualification(true, false, false, true, false, false);
}
#[test]
fn worker_unwind_during_shared_open_capacity_wait_keeps_input_until_real_dispatch() {
    panic_qualification(true, false, false, false, true, false);
}
#[test]
fn worker_unwind_during_shared_open_fifo_wait_keeps_input_until_lane_entry() {
    panic_qualification(true, false, false, false, false, true);
}
#[test]
fn worker_unwind_while_finish_helper_held_retains_descriptors_paths_and_fifo() {
    panic_qualification(false, false, false, false, false, false);
}
#[test]
fn worker_unwind_after_actual_source_opcode_submission_drains_driver_disposal() {
    panic_qualification(true, true, false, false, false, false);
}

fn closing_qualification(held_open: bool) {
    use crate::{
        config::BrokerConfig,
        runtime::Foundation,
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    let fixture = fixture();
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
    let path = fixture.0.clone();
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(options, move |ctx| {
        let path = path.clone();
        let ready_tx = ready_tx.clone();
        let done_tx = done_tx.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let old = old_file(&io, &dir).await?;
            let gate = FixturePublicationGate::new();
            let permit = if held_open {
                prepare(&io, &dir, &old).fixture_pause(0, gate.clone(), true)
            } else {
                prepare(&io, &dir, &old)
            };
            let mut permit = Some(permit);
            let mut session = if held_open {
                let mut session = permit.take().unwrap().start();
                session.request_next(0).map_err(error)?;
                gate.wait_entered().await;
                assert!(session.owner.get().opens[0].is_some());
                Some(session)
            } else {
                None
            };
            let pool = ctx.memory().pool(Pool::Native);
            let used = pool.used();
            let limit = pool.limit();
            let pressure = pool
                .try_reserve(Capacity::new(
                    limit.bytes - used.bytes,
                    limit.items - used.items,
                ))
                .map_err(error)?;
            ready_tx.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            let mut session = session
                .take()
                .unwrap_or_else(|| permit.take().unwrap().start());
            if held_open {
                assert_eq!(io.snapshot().sync_active, 1);
                assert!(session.owner.get().opens[0].is_some());
                gate.release();
                poll_fn(|cx| session.poll_stage(0, cx))
                    .await
                    .map_err(error)?
                    .result
                    .map_err(|e| error(e.error))?;
            }
            for index in usize::from(held_open)..3 {
                stage(&mut session, index)
                    .await?
                    .result
                    .map_err(|e| error(e.error))?;
            }
            drop((pressure, session, old, dir, io, _root));
            done_tx.try_send(()).map_err(error)?;
            Ok(())
        }
    })
    .unwrap();
    ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    foundation.close();
    done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    for owner in &report.owners {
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
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"final"
    );
}

#[test]
fn actual_closing_with_full_native_drains_preaccepted_three_stage_session() {
    closing_qualification(false);
}
#[test]
fn actual_closing_with_full_native_drains_held_shared_open() {
    closing_qualification(true);
}

#[test]
fn concrete_preflight_ledger_compares_same_three_physical_plans() {
    let fixture = fixture();
    fixture.run(|ctx,path| async move {
        let (_root,io,dir)=directory(&ctx,&path).await?;
        let old=old_file(&io,&dir).await?;
        startup_helpers_retired(&ctx).await?;
        let before=ctx.memory().pool(Pool::Native).used();
        let original=StatePredecessor::capture(&dir,&old).map_err(error)?;
        let first=io.prepare_state_replacement(&dir,".intent.tmp",input(&ctx,b"intent"),original).unwrap_or_else(|(_,_,e)|panic!("{e}"));
        let (prospective,observer)=first.prepare_state_predecessor().map_err(error)?;
        let middle=plan(&io,&dir,&[],".header.tmp","segment-3",PublicationPolicy::NewGeneration,b"immutable header");
        let final_state=io.prepare_state_replacement(&dir,".final.tmp",input(&ctx,b"final"),prospective).unwrap_or_else(|(_,_,e)|panic!("{e}"));
        let standalone=ctx.memory().pool(Pool::Native).used();
        drop((first,middle,final_state,observer));
        assert_eq!(ctx.memory().pool(Pool::Native).used(),before);
        let original=StatePredecessor::capture(&dir,&old).map_err(error)?;
        let session=io.prepare_publication_session(&dir,files(&ctx),original).unwrap_or_else(|(_,_,e)|panic!("{e}"));
        let observer=session.observe_candidate_close(0).map_err(error)?;
        let shared=ctx.memory().pool(Pool::Native).used();
        eprintln!("SESSION_LEDGER standalone={} items/{} bytes; session={} items/{} bytes; workerOuter={} inner={} custody={} Source={} WriteRawOp={} SyncRawOp={}",standalone.items-before.items,standalone.bytes-before.bytes,shared.items-before.items,shared.bytes-before.bytes,size_of::<Worker>(),inner_size(),retire_size(),size_of::<PositionedSource>(),compio::driver::opcode_allocation_bytes::<op::WriteAt<compio::buf::Slice<IoOwned>,PositionedSource>>(),compio::driver::opcode_allocation_bytes::<op::Sync<PositionedSource>>());
        // Independent source classification: two predecessor representation/name
        // leases; each candidate has FD backing, close box/task/control and core.
        let predecessors = 2 * 2;
        let candidate_backings = 3 * 5;
        let paths = 3;
        // Finish/native allocation + root/native/three helper representations,
        // plus three independently retained single-slot Open cell backings.
        let physical_custody = 1 + 1 + 1 + 3 + 3 /* Open cells */;
        let session_items = predecessors + candidate_backings + paths + 1 /* helper allocation */
            + physical_custody + 2 /* worker/custody tasks */ + 1 /* Owner backing */;
        let standalone_items = predecessors + candidate_backings + paths
            + 3 * (1 /* helper allocation */ + 1 /* task */ + 1 /* completion backing */
                + 2 /* Open/Finish completion backings */);
        assert_eq!(standalone.items-before.items,standalone_items);
        assert_eq!(shared.items-before.items,session_items);
        assert_eq!(standalone.items-shared.items,2);
        #[cfg(all(target_arch = "x86_64", target_os = "linux", target_env = "gnu"))]
        {
            struct BeforeGrowthObservation {
                _state: std::sync::Mutex<crate::io::CloseState>,
                _claimed: std::sync::atomic::AtomicBool,
                _owner: crate::runtime::OwnerToken,
                _root: Option<crate::storage::root::RootInode>,
            }
            assert_eq!(size_of::<crate::io::CloseControl>(), size_of::<BeforeGrowthObservation>() + 8);
            // KAS-70 adds an OwnerToken and a test-only delay gate to each
            // Open HelperToken (24 bytes in this GNU test build).
            // The standalone three-plan accounting also carries tokens in
            // three helper boxes (3*48=144 bytes). The session funds the same
            // tokens in its Work/Owner frames and boxes, plus its PhysicalRoot
            // token (304 bytes total); alias/backing item counts are unchanged.
            // Three candidates each retain one CloseControl. Its in-place
            // AtomicU64 growth-obligation observation adds eight funded bytes
            // per candidate; task, helper and descriptor counts are unchanged.
            assert_eq!(standalone.bytes-before.bytes,796520);
            // KAS-76's test-only submission latch is an inline RefCell with
            // one optional gate reference, funded as part of the Owner backing.
            let submission_latch = size_of::<RefCell<Option<FixturePublicationGate>>>() as u64;
            assert_eq!(shared.bytes-before.bytes,543072 + submission_latch);
        }
        drop((session,observer));
        assert_eq!(ctx.memory().pool(Pool::Native).used(),before);
        Ok(())
    });
}

#[test]
fn two_partition_preflights_keep_work_counts_independent_and_refund_exactly() {
    let fixture = Fixture::new();
    for name in ["one", "two"] {
        std::fs::create_dir(fixture.0.join(name)).unwrap();
        std::fs::write(fixture.0.join(name).join("partition.state"), b"old").unwrap();
    }
    fixture.run(|ctx, path| async move {
        let (_root, io, root_dir) = directory(&ctx, &path).await?;
        let open_dir = |name| {
            io.open_descendant_directory(&root_dir, &[name])
                .map_err(error)
        };
        let first = open_dir("one")?
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let second = open_dir("two")?
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let old_first = old_file(&io, &first).await?;
        let old_second = old_file(&io, &second).await?;
        startup_helpers_retired(&ctx).await?;
        let pool = ctx.memory().pool(Pool::Native);
        let before = pool.used();
        let counts_before = Count::ALL.map(|c| ctx.counts().budget(c).used());
        let first_permit = prepare(&io, &first, &old_first);
        let first_observer = first_permit.observe_candidate_close(0).map_err(error)?;
        let one = pool.used();
        let second_permit = prepare(&io, &second, &old_second);
        let second_observer = second_permit.observe_candidate_close(0).map_err(error)?;
        let two = pool.used();
        assert_eq!(two.bytes - before.bytes, 2 * (one.bytes - before.bytes));
        assert_eq!(two.items - before.items, 2 * (one.items - before.items));
        assert_eq!(two.items - before.items, 70);
        #[cfg(all(target_arch = "x86_64", target_os = "linux", target_env = "gnu"))]
        assert_eq!(
            two.bytes - before.bytes,
            1086144 + 2 * size_of::<RefCell<Option<FixturePublicationGate>>>() as u64
        );
        eprintln!(
            "TWO_PARTITION_LEDGER {} items/{} bytes",
            two.items - before.items,
            two.bytes - before.bytes
        );
        for (count, expected) in [
            (Count::FileJobs, 2),
            (Count::FileDescriptors, 8),
            (Count::CachedFiles, 6),
            (Count::Operations, 10),
        ] {
            assert_eq!(
                ctx.counts().budget(count).used().items - counts_before[count as usize].items,
                expected,
                "{count:?}"
            );
        }
        // Both complete bundles are held before any state transition. Dropping
        // preflight interest performs no I/O and refunds every reservation.
        drop((first_permit, first_observer, second_permit, second_observer));
        assert_eq!(pool.used(), before);
        assert_eq!(
            Count::ALL.map(|c| ctx.counts().budget(c).used()),
            counts_before
        );
        Ok(())
    });
    for name in ["one", "two"] {
        assert_eq!(
            std::fs::read(fixture.0.join(name).join("partition.state")).unwrap(),
            b"old"
        );
        assert!(!fixture.0.join(name).join(".intent.tmp").exists());
    }
}

thread_local! {
    static REENTER: RefCell<Option<Box<dyn Fn()>>> = RefCell::new(None);
}
struct Reenter;
impl std::task::Wake for Reenter {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        REENTER.with(|callback| callback.borrow().as_ref().expect("owner callback")());
    }
}
#[test]
fn semantic_waker_can_take_stage_and_reentrantly_request_and_poll_next() {
    let fixture = fixture();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        let session = Rc::new(RefCell::new(prepare(&io, &dir, &old).start()));
        let results = Rc::new(RefCell::new(std::array::from_fn::<_, 3, _>(|_| None)));
        let current = Rc::new(Cell::new(0));
        let waker = Waker::from(std::sync::Arc::new(Reenter));
        REENTER.with(|slot| {
            let (session, results, current, waker) = (
                session.clone(),
                results.clone(),
                current.clone(),
                waker.clone(),
            );
            *slot.borrow_mut() = Some(Box::new(move || {
                let index = current.get();
                let mut session = session.borrow_mut();
                let mut context = Context::from_waker(&waker);
                let result = match session.poll_stage(index, &mut context) {
                    Poll::Ready(Ok(result)) => result,
                    _ => panic!("wake before stage result"),
                };
                assert!(result.result.is_ok());
                results.borrow_mut()[index] = Some(result);
                current.set(index + 1);
                if index < 2 {
                    session.request_next(index + 1).unwrap();
                    assert!(session.poll_stage(index + 1, &mut context).is_pending());
                }
            }));
        });
        session.borrow_mut().request_next(0).map_err(error)?;
        assert!(
            session
                .borrow_mut()
                .poll_stage(0, &mut Context::from_waker(&waker))
                .is_pending()
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while current.get() != 3 {
            assert!(std::time::Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        REENTER.with(|slot| drop(slot.borrow_mut().take()));
        drop((results, session));
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"final"
    );
}

#[test]
fn actual_open_helper_body_panic_retires_owned_descriptors_paths_and_fifo() {
    panic_qualification(true, false, true, false, false, false);
}
#[test]
fn actual_finish_helper_body_panic_retires_owned_descriptors_paths_and_fifo() {
    panic_qualification(false, false, true, false, false, false);
}
