//! Physical remaining-stage programs only; these tests mint no resume authority.
use super::super::tests::{Fixture, directory, error, input, plan};
use super::*;
use std::time::Duration;

fn fixture() -> Fixture {
    let f = Fixture::new();
    std::fs::write(f.0.join("partition.state"), b"persisted intent").unwrap();
    f
}
async fn old_file(io: &Rc<IoAdapter>, dir: &DirectoryHandle) -> Result<FileHandle, WorkerError> {
    io.open_directory_file(dir, "partition.state")
        .map_err(error)?
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)
}
fn files(ctx: &ShardContext, missing: bool) -> RemainingSession<'static> {
    let state = SessionFile {
        temporary: ".resume-state.tmp",
        final_name: "partition.state",
        policy: PublicationPolicy::ReplacePartitionState,
        buffer: input(ctx, b"final state"),
    };
    if missing {
        RemainingSession::MissingHeader([
            SessionFile {
                temporary: ".resume-header.tmp",
                final_name: "segment-3",
                policy: PublicationPolicy::NewGeneration,
                buffer: input(ctx, b"complete header"),
            },
            state,
        ])
    } else {
        RemainingSession::ExistingHeader(state)
    }
}
fn prepare(
    io: &Rc<IoAdapter>,
    dir: &DirectoryHandle,
    old: &FileHandle,
    missing: bool,
) -> PublicationSessionPermit {
    io.prepare_remaining_publication_session(
        dir,
        files(&io.ctx, missing),
        StatePredecessor::capture(dir, old).unwrap(),
    )
    .unwrap_or_else(|(_, _, e)| panic!("{e}"))
}
async fn stage(
    s: &mut PublicationSession,
    index: usize,
) -> Result<PublicationCompletion, WorkerError> {
    s.request_next(index).map_err(error)?;
    poll_fn(|cx| s.poll_stage(index, cx)).await.map_err(error)
}

#[test]
fn remaining_one_and_two_stages_retire_exact_predecessor_and_candidate() {
    for missing in [false, true] {
        let f = fixture();
        if !missing {
            std::fs::write(f.0.join("segment-3"), b"previously qualified header").unwrap();
        }
        f.run(move |ctx, path| async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let old = old_file(&io, &dir).await?;
            let old_id = old.identity().map_err(error)?;
            let old_close = old.observe_close().map_err(error)?;
            let permit = prepare(&io, &dir, &old, missing);
            let count = if missing { 2 } else { 1 };
            assert!(matches!(permit.file_identity(count), Err(IoError::Invalid)));
            assert!(matches!(
                permit.observe_candidate_close(count),
                Err(IoError::Invalid)
            ));
            let final_id = permit.file_identity(count - 1).map_err(error)?;
            let final_close = permit.observe_candidate_close(count - 1).map_err(error)?;
            let mut session = permit.start();
            if missing {
                assert!(matches!(session.request_next(1), Err(IoError::Invalid)));
                let header = stage(&mut session, 0).await?;
                assert_eq!(header.buffer.as_slice(), b"complete header");
                let mut header = header.result.map_err(|e| error(e.error))?;
                assert!(header.take_displaced().is_none());
                assert_eq!(io.snapshot().sync_active, 0);
            }
            let done = stage(&mut session, count - 1).await?;
            assert_eq!(done.buffer.as_slice(), b"final state");
            let mut published = done.result.map_err(|e| error(e.error))?;
            assert!(published.take_displaced().unwrap().matches(&old_id));
            assert!(matches!(session.request_next(count), Err(IoError::Invalid)));
            drop(old);
            assert!(old_close.wait().await.map_err(error)?.matches(&old_id));
            drop((published, session));
            assert!(final_close.wait().await.map_err(error)?.matches(&final_id));
            Ok(())
        });
        assert_eq!(
            std::fs::read(f.0.join("partition.state")).unwrap(),
            b"final state"
        );
        assert_eq!(
            std::fs::read(f.0.join("segment-3")).unwrap(),
            if missing {
                b"complete header".as_slice()
            } else {
                b"previously qualified header".as_slice()
            }
        );
        assert!(!f.0.join(".resume-state.tmp").exists());
    }
}

#[test]
fn pressure_and_role_refusal_return_original_program_and_predecessor() {
    for missing in [false, true] {
        let f = fixture();
        f.run(move |ctx, path| async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let old = old_file(&io, &dir).await?;
            let old_id = old.identity().map_err(error)?;
            let predecessor = StatePredecessor::capture(&dir, &old).map_err(error)?;
            let request = files(&ctx, missing);
            let pointers = match &request {
                RemainingSession::MissingHeader(f) => [
                    Some(f[0].buffer.as_slice().as_ptr()),
                    Some(f[1].buffer.as_slice().as_ptr()),
                ],
                RemainingSession::ExistingHeader(f) => [Some(f.buffer.as_slice().as_ptr()), None],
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
            let (mut returned, predecessor, e) =
                match io.prepare_remaining_publication_session(&dir, request, predecessor) {
                    Ok(_) => panic!("unfunded plan"),
                    Err(e) => e,
                };
            assert!(matches!(e, IoError::Admission(ReserveError::Exhausted)));
            assert!(predecessor.retirement.matches(&old_id));
            match &mut returned {
                RemainingSession::MissingHeader(f) => {
                    assert_eq!(
                        [
                            Some(f[0].buffer.as_slice().as_ptr()),
                            Some(f[1].buffer.as_slice().as_ptr())
                        ],
                        pointers
                    );
                    assert_eq!(
                        (f[0].temporary, f[0].final_name),
                        (".resume-header.tmp", "segment-3")
                    );
                    f[0].policy = PublicationPolicy::ReplacePartitionState;
                }
                RemainingSession::ExistingHeader(f) => {
                    assert_eq!([Some(f.buffer.as_slice().as_ptr()), None], pointers);
                    assert_eq!(
                        (f.temporary, f.final_name),
                        (".resume-state.tmp", "partition.state")
                    );
                    f.policy = PublicationPolicy::NewGeneration;
                }
            }
            drop(pressure);
            let (_, predecessor, e) =
                match io.prepare_remaining_publication_session(&dir, returned, predecessor) {
                    Ok(_) => panic!("wrong stage role accepted"),
                    Err(e) => e,
                };
            assert!(matches!(e, IoError::Invalid));
            assert!(predecessor.retirement.matches(&old_id));
            Ok(())
        });
        assert_eq!(
            std::fs::read(f.0.join("partition.state")).unwrap(),
            b"persisted intent"
        );
        assert_eq!(std::fs::read_dir(&f.0).unwrap().count(), 1);
    }
}

#[test]
fn remaining_failure_preserves_prefix_and_never_starts_future_stage() {
    for missing in [false, true] {
        let f = fixture();
        f.run(move |ctx, path| async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let old = old_file(&io, &dir).await?;
            let mut session = prepare(&io, &dir, &old, missing)
                .fixture_fail(0, FixturePublicationFault::DirectorySync)
                .map_err(error)?
                .start();
            let done = stage(&mut session, 0).await?;
            assert_eq!(
                done.buffer.as_slice(),
                if missing {
                    b"complete header".as_slice()
                } else {
                    b"final state".as_slice()
                }
            );
            let failure = done
                .result
                .err()
                .expect("injected EIO after actual write/fsync/rename");
            assert_eq!(failure.stage, PublicationStage::DirectorySynchronization);
            assert!(failure.mutation_attempted && failure.artifact.is_some());
            assert!(session.owner.get().results.borrow()[1].is_none());
            drop(session);
            Ok(())
        });
        assert_eq!(
            std::fs::read(f.0.join("partition.state")).unwrap(),
            if missing {
                b"persisted intent".as_slice()
            } else {
                b"final state".as_slice()
            }
        );
        assert_eq!(f.0.join("segment-3").exists(), missing);
        assert!(!f.0.join(".resume-state.tmp").exists());
    }
}

#[test]
fn remaining_lost_interest_drains_current_helper_and_stops_unrequested_state() {
    let f = fixture();
    f.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        let gate = FixturePublicationGate::new();
        let permit = prepare(&io, &dir, &old, true).fixture_pause(0, gate.clone(), false);
        let mut session = permit.start();
        session.request_next(0).map_err(error)?;
        gate.wait_entered().await;
        assert_eq!(io.snapshot().sync_active, 1);
        drop(session);
        compio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(io.snapshot().sync_active, 1);
        gate.release();
        Ok(())
    });
    assert_eq!(
        std::fs::read(f.0.join("partition.state")).unwrap(),
        b"persisted intent"
    );
    assert_eq!(
        std::fs::read(f.0.join("segment-3")).unwrap(),
        b"complete header"
    );
    assert!(!f.0.join(".resume-state.tmp").exists());
}

fn remaining_panic(missing: bool, helper: bool) {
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
            let permit = prepare(&io, &dir, &old, missing).fixture_pause(0, gate.clone(), true);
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
            session.request_next(0).map_err(error)?;
            gate.wait_entered().await;
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            assert!(paths.bytes > 0);
            if helper {
                gate.fixture_panic_after_release();
                gate.release();
            } else {
                session.fixture_panic_worker();
            }
            let result = poll_fn(|cx| session.poll_stage(0, cx)).await;
            if helper {
                let done = result.map_err(error)?;
                let failure = done
                    .result
                    .as_ref()
                    .err()
                    .expect("helper panic must fail publication");
                assert_eq!(failure.error.to_string(), IoError::TaskFailed.to_string());
                assert!(failure.mutation_attempted);
                assert_eq!(failure.stage, PublicationStage::ExclusiveCreation);
                drop((done.buffer, done.result));
            } else {
                assert!(matches!(result, Err(IoError::TaskFailed)));
            }
            // Retain the semantic Session while its independent custodian holds
            // actual helper/native work, exact descriptor and path obligations.
            if !helper {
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
            if !helper {
                poll_fn(|cx| {
                    assert!(r.poll_owned(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            gate.release();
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
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"persisted intent"
    );
    let temporary = std::fs::read(fixture.0.join(if missing {
        ".resume-header.tmp"
    } else {
        ".resume-state.tmp"
    }))
    .unwrap();
    assert!(temporary.is_empty());
    assert!(!fixture.0.join("segment-3").exists());
}
#[test]
fn remaining_actual_helper_panic_stops_prefix_and_retires_custody() {
    for missing in [false, true] {
        remaining_panic(missing, true);
    }
}
#[test]
fn remaining_worker_panic_holds_running_helper_until_physical_retirement() {
    for missing in [false, true] {
        remaining_panic(missing, false);
    }
}

fn remaining_closing(missing: bool) {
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
            let permit = prepare(&io, &dir, &old, missing);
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
            let mut session = permit.start();
            for index in 0..if missing { 2 } else { 1 } {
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
        b"final state"
    );
}

#[test]
fn remaining_closing_full_native_drains_both_preaccepted_programs() {
    for missing in [false, true] {
        remaining_closing(missing);
    }
}

#[test]
fn existing_immutable_header_is_not_overwritten_or_used_to_skip_stage() {
    let f = fixture();
    std::fs::write(f.0.join("segment-3"), b"foreign existing header").unwrap();
    f.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let old = old_file(&io, &dir).await?;
        let mut session = prepare(&io, &dir, &old, true).start();
        let done = stage(&mut session, 0).await?;
        let failure = done
            .result
            .err()
            .expect("no-replace must reject existing header");
        assert_eq!(failure.stage, PublicationStage::Rename);
        assert!(failure.mutation_attempted && failure.artifact.is_some());
        assert_eq!(done.bytes_completed, b"complete header".len());
        drop(session);
        Ok(())
    });
    assert_eq!(
        std::fs::read(f.0.join("segment-3")).unwrap(),
        b"foreign existing header"
    );
    assert_eq!(
        std::fs::read(f.0.join("partition.state")).unwrap(),
        b"persisted intent"
    );
    assert!(!f.0.join(".resume-state.tmp").exists());
}

#[test]
fn concrete_remaining_preclaim_layout_is_reported_without_peak_fit_claim() {
    for missing in [false, true] {
        let f = fixture();
        f.run(move |ctx,path| async move {
            let (_root,io,dir)=directory(&ctx,&path).await?;
            let old=old_file(&io,&dir).await?;
            let request=files(&ctx,missing);
            let predecessor=StatePredecessor::capture(&dir,&old).map_err(error)?;
            let pool=ctx.memory().pool(Pool::Native);
            let before=pool.used();
            let permit=io.prepare_remaining_publication_session(&dir,request,predecessor)
                .unwrap_or_else(|(_,_,e)|panic!("{e}"));
            let after=pool.used();
            eprintln!("remaining_count={} retained_preclaim_native_bytes_delta={} items_delta={} used={after:?}; excludes earlier original buffers/predecessor, transient six-guard preparation peak",if missing {2}else{1},after.bytes-before.bytes,after.items-before.items);
            drop(permit); Ok(())
        });
        assert_eq!(std::fs::read_dir(&f.0).unwrap().count(), 1);
    }
}
