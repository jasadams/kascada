//! Independent retained-checkpoint hint qualification; no import authority.
//! Independent discovery qualification. Literal files are namespace hints only.
use super::*;
use crate::storage::creation::tests::{Fixture, check};

fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
async fn directory(io: &Rc<IoAdapter>, root: &RootLease) -> Result<DirectoryHandle, WorkerError> {
    let receipt = io.root_directory(root).map_err(error)?;
    let result = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    Ok(result)
}
async fn settle(ctx: &ShardContext) -> Result<(), WorkerError> {
    for _ in 0..128 {
        ctx.reap_bounded().map_err(error)?;
        yield_owner().await;
    }
    // Creation/root helpers may have published their result before their actual
    // epilogue and alias retirement. Owner yields alone are not that witness.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while ctx.snapshot().helpers.outstanding != 0 {
        assert!(std::time::Instant::now() < deadline);
        ctx.reap_bounded().map_err(error)?;
        yield_owner().await;
    }
    for _ in 0..128 {
        ctx.reap_bounded().map_err(error)?;
        yield_owner().await;
    }
    Ok(())
}
fn checkpoint(generation: u64) -> String {
    format!("checkpoint-{generation:016x}")
}

#[test]
fn maximum_combined_inventory_repeats_and_output_keeps_its_paid_backing() {
    let fixture = Fixture::new();
    let mut known: Vec<String> = (0..512)
        .map(|i| format!("segment-{:016x}", 1000 + i))
        .collect();
    known.extend([
        ".c.tmp".into(),
        ".p.tmp".into(),
        ".s.tmp".into(),
        checkpoint(9000),
        "partition.state".into(),
    ]);
    known.sort();
    assert_eq!(known.len(), 517);
    for name in &known {
        std::fs::write(fixture.0.join(name), b"unchanged known hint").unwrap();
    }
    for generation in (1..=128).rev() {
        std::fs::write(
            fixture.0.join(checkpoint(generation)),
            b"unqualified retained hint",
        )
        .unwrap();
    }
    check(&fixture.0, 1, 7, 1, move |ctx, io, root, _, _| {
        let known = known.clone();
        async move {
            let dir = directory(&io, &root).await?;
            settle(&ctx).await?;
            let baseline = ctx.memory().pool(Pool::Native).used();
            let operation_baseline = io.local.used();
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            let expected: Vec<&str> = known.iter().map(String::as_str).collect();
            for _ in 0..2 {
                let receipt = io
                    .discover_retained_checkpoints(&dir, &expected, 9000, 128)
                    .await
                    .map_err(error)?;
                let hints = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                assert_eq!(hints.known().len(), 517);
                assert_eq!(hints.known().count(), 517);
                assert!((0..517).all(|i| hints.known().contains(i)));
                assert!(!hints.known().contains(517));
                assert_eq!(
                    hints.candidate_generations(),
                    &(1..=128).collect::<Vec<_>>()
                );
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used(),
                    descriptors,
                    "successful output must follow actual cursor close"
                );
                drop(receipt);
                settle(&ctx).await?;
                assert_eq!(hints.candidates._credit.charge(), Capacity::new(1024, 1));
                assert_eq!(
                    ctx.memory().pool(Pool::Native).used(),
                    Capacity::new(baseline.bytes + 1024, baseline.items + 1),
                    "only the escaped candidate backing remains after scanner joins"
                );
                assert_eq!(
                    io.local.used(),
                    operation_baseline,
                    "output backing remains Native-funded after its IO operation retires"
                );
                drop(hints);
                settle(&ctx).await?;
                assert_eq!(ctx.memory().pool(Pool::Native).used(), baseline);
            }
            Ok(())
        }
    });
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 645);
    for generation in 1..=128 {
        assert_eq!(
            std::fs::read(fixture.0.join(checkpoint(generation))).unwrap(),
            b"unqualified retained hint"
        );
    }
}

#[test]
fn canonical_generation_boundaries_and_known_checkpoint_priority() {
    let fixture = Fixture::new();
    for generation in [1, 128, u64::MAX] {
        std::fs::write(fixture.0.join(checkpoint(generation)), b"hint").unwrap();
    }
    check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
        let dir = directory(&io, &root).await?;
        let receipt = io
            .discover_retained_checkpoints(&dir, &["checkpoint-0000000000000080"], u64::MAX, 2)
            .await
            .map_err(error)?;
        let hints = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        assert_eq!(hints.known().count(), 1);
        assert_eq!(hints.candidate_generations(), &[1, u64::MAX]);
        drop((hints, receipt));
        settle(&ctx).await?;
        Ok(())
    });
}

#[test]
fn malformed_unknown_overbound_and_nonregular_candidates_fail_without_mutation() {
    for (name, high_water, kind) in [
        ("checkpoint-0000000000000000", 128, 0),
        ("checkpoint-000000000000000A", 128, 0),
        ("checkpoint-0000000000000002", 1, 0),
        ("checkpoint-0000000000000001.tmp", 128, 0),
        ("checkpoint-000000000000001", 128, 0),
        ("foreign", 128, 0),
        ("checkpoint-0000000000000001", 128, 1),
        ("checkpoint-0000000000000001", 128, 2),
        ("checkpoint-0000000000000001", 128, 3),
    ] {
        let fixture = Fixture::new();
        let outside = Fixture::new();
        match kind {
            1 => std::os::unix::fs::symlink("missing", fixture.0.join(name)).unwrap(),
            2 => std::fs::create_dir(fixture.0.join(name)).unwrap(),
            3 => {
                std::fs::write(outside.0.join("original"), b"hard link").unwrap();
                std::fs::hard_link(outside.0.join("original"), fixture.0.join(name)).unwrap();
            }
            _ => std::fs::write(fixture.0.join(name), b"unchanged").unwrap(),
        }
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, _, _| async move {
            let dir = directory(&io, &root).await?;
            let receipt = io
                .discover_retained_checkpoints(&dir, &["known-absent"], high_water, 1)
                .await
                .map_err(error)?;
            assert!(
                receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .is_err()
            );
            drop(receipt);
            settle(&ctx).await?;
            Ok(())
        });
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 1);
        if kind == 0 {
            assert_eq!(std::fs::read(fixture.0.join(name)).unwrap(), b"unchanged");
        }
    }
    let fixture = Fixture::new();
    for generation in 1..=129 {
        std::fs::write(fixture.0.join(checkpoint(generation)), b"hint").unwrap();
    }
    check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
        let dir = directory(&io, &root).await?;
        let receipt = io
            .discover_retained_checkpoints(&dir, &["known-absent"], 129, 128)
            .await
            .map_err(error)?;
        assert!(
            receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .is_err()
        );
        drop(receipt);
        settle(&ctx).await?;
        Ok(())
    });
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 129);
}

#[test]
fn invalid_policy_and_total_envelope_refuse_before_opening() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
        let dir = directory(&io, &root).await?;
        settle(&ctx).await?;
        let baseline = ctx.memory().pool(Pool::Native).used();
        let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
        for (high_water, limit) in [(0, 1), (1, 0), (1, 129)] {
            assert!(matches!(
                io.discover_retained_checkpoints(&dir, &["known"], high_water, limit)
                    .await,
                Err(IoError::Invalid)
            ));
        }
        let names: Vec<String> = (0..518).map(|i| format!("n{i:04}")).collect();
        let expected: Vec<&str> = names.iter().map(String::as_str).collect();
        assert!(matches!(
            io.discover_retained_checkpoints(&dir, &expected, 1000, 128)
                .await,
            Err(IoError::Invalid)
        ));
        assert_eq!(ctx.memory().pool(Pool::Native).used(), baseline);
        assert_eq!(
            ctx.counts().budget(Count::FileDescriptors).used(),
            descriptors
        );
        Ok(())
    });
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn funded_sort_handles_reverse_duplicates_and_abandoned_work() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        settle(&ctx).await?;
        let pool = ctx.memory().pool(Pool::Native);
        let baseline = pool.used();
        for mode in 0..3 {
            let credit = pool.try_reserve(Capacity::new(1024, 1)).map_err(error)?;
            let mut candidates = PaidCandidates {
                values: (1..=128).rev().collect(),
                _credit: credit,
            };
            if mode == 1 {
                candidates.values[127] = 128;
            }
            if mode == 2 {
                let mut future = Box::pin(sort_candidates(&mut candidates));
                poll_fn(|cx| {
                    assert!(future.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                drop(future);
                assert_eq!(
                    pool.used(),
                    Capacity::new(baseline.bytes + 1024, baseline.items + 1)
                );
            } else {
                let result = sort_candidates(&mut candidates).await;
                if mode == 0 {
                    result.map_err(error)?;
                    assert_eq!(candidates.values, (1..=128).collect::<Vec<_>>());
                } else {
                    assert!(result.is_err());
                }
            }
            drop(candidates);
            assert_eq!(pool.used(), baseline);
        }
        Ok(())
    });
}

#[test]
fn partial_candidate_initializer_drop_and_refusal_retire_paid_buffer() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
        let dir = directory(&io, &root).await?;
        settle(&ctx).await?;
        let baseline = ctx.memory().pool(Pool::Native).used();
        let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
        let names: Vec<String> = (0..517).map(|i| format!("n{i:04}")).collect();
        let expected: Vec<&str> = names.iter().map(String::as_str).collect();
        for force_refusal in [false, true] {
            INITIALIZED_GUARDS.with(|count| count.set(0));
            let mut future = Box::pin(io.discover_retained_checkpoints(&dir, &expected, 1000, 128));
            poll_fn(|cx| {
                assert!(future.as_mut().poll(cx).is_pending());
                if INITIALIZED_GUARDS.with(Cell::get) == 64 {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            let pool = ctx.memory().pool(Pool::Native);
            let used = pool.used();
            let limit = pool.limit();
            let pressure = pool
                .try_reserve(Capacity::new(
                    limit.bytes - used.bytes,
                    limit.items - used.items,
                ))
                .unwrap();
            if force_refusal {
                assert!(matches!(
                    poll_fn(|cx| future.as_mut().poll(cx)).await,
                    Err(IoError::Admission(_))
                ));
            }
            drop(future);
            settle(&ctx).await?;
            drop(pressure);
            assert_eq!(ctx.memory().pool(Pool::Native).used(), baseline);
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used(),
                descriptors
            );
        }
        Ok(())
    });
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
}

// Held actual first helper after publication keeps the Open result and paid
// candidates in its real slot. No synthetic descriptor or retirement witness.
fn held_candidate_custody(mode: u8) {
    use crate::{
        config::BrokerConfig,
        io::publication::{FixturePublicationGate, tests::directory as helper_directory},
        runtime::Foundation,
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("known"), b"original known").unwrap();
    std::fs::write(fixture.0.join(checkpoint(1)), b"original candidate").unwrap();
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
            let (root, io, dir) = helper_directory(&ctx, &path).await?;
            let mut builder = Builder::with_candidates(
                &io,
                &dir,
                1,
                6,
                Some(CandidatePolicy {
                    high_water: 1,
                    limit: 1,
                }),
            )
            .map_err(error)?;
            builder.push("known", 0);
            for _ in 0..2 {
                builder.push_slot();
            }
            let (owner, observer, task) = builder.physical().map_err(error)?;
            *owner.get().physical.get().fixture.lock().unwrap() = Some(Hook {
                index: 0,
                gate: gate.clone(),
                after_publish: true,
                panic: mode == 2,
            });
            let preparing = start_preparation(owner, task).map_err(error)?;
            let owner = preparing.owner.as_ref().unwrap();
            for index in 0..2 {
                add_guard(owner, index).map_err(error)?;
            }
            let evidence = owner.try_clone().map_err(error)?;
            let OwnedOperation { completion, output } = io.precharge_owned().map_err(error)?;
            launch(
                preparing,
                observer,
                Output::Retained(TerminalGuard { output }),
            )
            .map_err(error)?;
            let mut receipt = Receipt { completion };
            gate.wait_entered().await;
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            {
                let state = evidence.get().physical.get().state.lock().unwrap();
                assert_eq!(state.active, 1);
                assert!(!state.slots[0].retired);
                let result = state.slots[0].result.as_ref().unwrap().as_ref().unwrap();
                assert!(result.opened.is_some());
                let candidates = result.cursor.candidates.as_ref().unwrap();
                assert_eq!(candidates.values, [1]);
                assert_eq!(candidates._credit.charge(), Capacity::new(8, 1));
            }
            poll_fn(|cx| {
                assert!(receipt.poll_owned(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            if mode == 0 {
                let pool = ctx.memory().pool(Pool::Native);
                let used = pool.used();
                let limit = pool.limit();
                let pressure = pool
                    .try_reserve(Capacity::new(
                        limit.bytes - used.bytes,
                        limit.items - used.items,
                    ))
                    .unwrap();
                tx.try_send(()).map_err(error)?;
                ctx.stop()?.await;
                assert!(ctx.is_closing());
                let hints = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                assert_eq!(hints.known().count(), 1);
                assert_eq!(hints.candidate_generations(), &[1]);
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used().items,
                    descriptors.items - 2
                );
                drop((hints, receipt, pressure));
            } else if mode == 1 {
                drop(receipt);
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used(),
                    descriptors
                );
                gate.release();
            } else {
                gate.release();
                let result = receipt.wait().map_err(error)?.await.map_err(error)?;
                assert!(matches!(result, Err(IoError::TaskFailed)));
                drop(receipt);
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while evidence.get().custody.borrow().is_some()
                || ctx.counts().budget(Count::FileDescriptors).used().items > descriptors.items - 2
            {
                assert!(std::time::Instant::now() < deadline);
                yield_owner().await;
            }
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used().items,
                descriptors.items - 2
            );
            drop((evidence, dir, io, root));
            if mode != 0 {
                tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
    if mode == 0 {
        foundation.close();
        gate.release();
    }
    let report = foundation
        .drain(std::time::Duration::from_secs(10))
        .unwrap();
    if mode == 2 {
        assert!(
            report.failure.as_ref().is_some_and(
                |e| e.to_string() == "file helper job panicked; completion may be unknown"
            ),
            "{:?}",
            report.failure
        );
    } else {
        assert!(report.failure.is_none(), "{:?}", report.failure);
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
        std::fs::read(fixture.0.join("known")).unwrap(),
        b"original known"
    );
    assert_eq!(
        std::fs::read(fixture.0.join(checkpoint(1))).unwrap(),
        b"original candidate"
    );
}
#[test]
fn actual_closing_full_native_keeps_candidates_until_cursor_close() {
    held_candidate_custody(0);
}
#[test]
fn dropped_interest_retains_actual_candidate_helper_custody() {
    held_candidate_custody(1);
}
#[test]
fn actual_postpublication_helper_panic_retires_unconsumed_paid_candidate_result() {
    held_candidate_custody(2);
}
