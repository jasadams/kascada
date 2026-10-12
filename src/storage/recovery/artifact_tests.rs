use super::*;
use crate::{config::BrokerConfig, resources::Count, storage::creation::tests::check_with_config};
use std::task::Poll;

async fn directory(
    ctx: &crate::runtime::ShardContext,
    io: &Rc<IoAdapter>,
    root: &crate::storage::root::RootLease,
) -> std::result::Result<DirectoryHandle, WorkerError> {
    let receipt = io.root_directory(root).map_err(error)?;
    let dir = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    receipt.validate_owner(ctx).map_err(error)?;
    Ok(dir)
}
fn images(f: &Fixture) -> Vec<(String, Vec<u8>)> {
    let mut images: Vec<_> = std::fs::read_dir(&f.0)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().into_string().unwrap(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    images.sort();
    images
}
#[test]
fn opaque_foreign_orphan_and_interrupted_images_remain_accounted_across_restarts() {
    let f = fixture("none");
    let source = std::fs::read(f.0.join("segment-0000000000000001.log")).unwrap();
    let mut foreign = source.clone();
    // Foreign identity/damaged header must remain opaque even under a canonical
    // orphan name; neither its records nor its claimed generation become data.
    foreign[32] ^= 0x55;
    foreign.extend_from_slice(&[0x90; 517]);
    std::fs::write(f.0.join("segment-00000000000000ff.log"), &foreign).unwrap();
    std::fs::write(
        f.0.join("checkpoint-0000000000000002"),
        b"foreign checkpoint",
    )
    .unwrap();
    std::fs::write(f.0.join("interrupted-publication.tmp"), &source[..117]).unwrap();
    std::fs::write(f.0.join("arbitrary"), []).unwrap();
    let before = images(&f);
    let bytes = before.iter().map(|(_, b)| b.len() as u64).sum::<u64>();
    let artifacts = foreign.len() as u64 + 18 + 117;
    for boot in [1, 2, 3] {
        let mut config = BrokerConfig {
            shards: 1,
            ..Default::default()
        };
        config.limits.cached_file_handles = 5;
        check_with_config(
            &f.0,
            boot,
            7,
            boot,
            config,
            move |ctx, io, root, owner, _| async move {
                let dir = directory(&ctx, &io, &root).await?;
                let replay = replay_stable(
                    owner,
                    io,
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?
                .await
                .map_err(error)?;
                assert!(replay.accounted());
                assert_eq!(replay.artifact_count(), 4);
                assert_eq!(replay.imported(), 10);
                assert_eq!(replay.workspace().anchor().unwrap().c, 9);
                assert_eq!(
                    replay
                        .workspace()
                        .producer(42)
                        .unwrap()
                        .unwrap()
                        .next_sequence,
                    7
                );
                assert_eq!(ctx.disk().ordinary_used(), Capacity::new(bytes, 10));
                assert_eq!(ctx.disk().category_used(DiskClass::Temporary), artifacts);
                assert_eq!(ctx.counts().budget(Count::CachedFiles).used().items, 5);
                drop(replay);
                for _ in 0..2048 {
                    ctx.reap_bounded().map_err(error)?;
                    turn().await;
                }
                assert_eq!(ctx.disk().ordinary_used(), Capacity::new(bytes, 10));
                assert_eq!(ctx.counts().budget(Count::CachedFiles).used().items, 2);
                Ok(())
            },
        );
        assert_eq!(images(&f), before);
    }
}
#[test]
fn artifact_ceiling_and_nonregular_aliases_refuse_without_fallback_or_mutation() {
    for mode in 0..6 {
        let f = fixture("none");
        match mode {
            0 | 1 => {
                for n in 0..(128 + mode) {
                    std::fs::write(f.0.join(format!("artifact-{n:03}")), [n as u8; 3]).unwrap();
                }
            }
            2 => std::os::unix::fs::symlink("partition.state", f.0.join("artifact-link")).unwrap(),
            3 => {
                std::fs::hard_link(f.0.join("partition.state"), f.0.join("artifact-link")).unwrap()
            }
            4 => std::fs::create_dir(f.0.join("artifact-dir")).unwrap(),
            _ => {
                use std::os::unix::ffi::OsStrExt;
                std::fs::write(
                    f.0.join(std::ffi::OsStr::from_bytes(b"artifact-\xff")),
                    [0; 3],
                )
                .unwrap();
            }
        }
        let state = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let result = replay_stable(
                owner,
                io,
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await;
            if mode == 0 {
                let result = result.map_err(error)?;
                assert_eq!(result.artifact_count(), 128);
                assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 384);
                assert_eq!(ctx.disk().ordinary_used().items, 134);
            } else {
                assert!(result.is_err());
            }
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), state);
        assert_eq!(
            std::fs::read_dir(&f.0).unwrap().count(),
            if mode <= 1 { 134 + mode } else { 7 }
        );
    }
}
#[test]
fn authority_validation_and_source_corruption_never_use_artifact_fallback() {
    for mode in 0..3 {
        let f = fixture("none");
        std::fs::copy(
            f.0.join("checkpoint-0000000000000007"),
            f.0.join("checkpoint-0000000000000002"),
        )
        .unwrap();
        let name = match mode {
            0 => "partition.state",
            1 => "checkpoint-0000000000000007",
            _ => "segment-0000000000000001.log",
        };
        let mut bad = std::fs::read(f.0.join(name)).unwrap();
        bad[0] ^= 1;
        std::fs::write(f.0.join(name), bad).unwrap();
        let before = images(&f);
        let artifact_bytes = std::fs::metadata(f.0.join("checkpoint-0000000000000002"))
            .unwrap()
            .len();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            assert!(
                replay_stable(
                    owner,
                    io,
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0
                    }
                )
                .map_err(error)?
                .await
                .is_err()
            );
            assert_eq!(
                ctx.disk().category_used(DiskClass::Temporary),
                if mode == 2 { artifact_bytes } else { 0 }
            );
            Ok(())
        });
        assert_eq!(images(&f), before);
    }
}
#[test]
fn partial_artifact_disk_pressure_and_entered_drop_never_refund_physical_extents() {
    for mode in 0..4 {
        let f = fixture("none");
        std::fs::write(f.0.join("artifact-a"), [0x41; 17]).unwrap();
        std::fs::write(f.0.join("artifact-b"), [0x42; 29]).unwrap();
        let before = images(&f);
        let authority_bytes = before
            .iter()
            .filter(|(name, _)| name == "partition.state" || name == "checkpoint-0000000000000007")
            .map(|(_, b)| b.len() as u64)
            .sum::<u64>();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let cached = ctx.counts().budget(Count::CachedFiles).used();
            let hold = if mode != 0 {
                None
            } else {
                Some(
                    ctx.disk()
                        .try_preclaim_object(
                            DiskClass::Temporary,
                            ctx.config().raw().disk.temporary_bytes - 17,
                        )
                        .unwrap(),
                )
            };
            let gate = crate::io::publication::FixturePublicationGate::new();
            if mode >= 2 {
                crate::storage::reconciliation_custody::ARTIFACT_GATE
                    .with(|cell| *cell.borrow_mut() = Some(gate.clone()));
            }
            let mut future = Box::pin(
                replay_stable(
                    owner,
                    io,
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?,
            );
            let mut resource_hold = None;
            if mode != 0 {
                std::future::poll_fn(|cx| {
                    assert!(matches!(future.as_mut().poll(cx), Poll::Pending));
                    if (mode == 1 && ctx.disk().category_used(DiskClass::Temporary) == 17)
                        || (mode >= 2 && gate.entered())
                    {
                        Poll::Ready(())
                    } else {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await;
                if mode == 1 {
                    drop(future);
                } else {
                    // All accepted helper/close tasks retire while the owner
                    // stays paused before its next open; freed headroom cannot
                    // race the saturation oracle.
                    for _ in 0..2048 {
                        ctx.reap_bounded().map_err(error)?;
                        turn().await;
                    }
                    assert_eq!(ctx.snapshot().helpers.outstanding, 0);
                    assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 17);
                    let budget = if mode == 2 {
                        ctx.memory().pool(Pool::Native)
                    } else {
                        ctx.counts().budget(Count::FileDescriptors)
                    };
                    let used = budget.used();
                    let limit = budget.limit();
                    resource_hold = Some(
                        budget
                            .try_reserve(Capacity::new(
                                limit.bytes - used.bytes,
                                limit.items - used.items,
                            ))
                            .unwrap(),
                    );
                    gate.release();
                    assert!(future.await.is_err());
                }
            } else {
                assert!(future.await.is_err());
            }
            crate::storage::reconciliation_custody::ARTIFACT_GATE
                .with(|cell| cell.borrow_mut().take());
            drop(resource_hold);
            drop(hold);
            for _ in 0..4096 {
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 17);
            assert_eq!(
                ctx.disk().ordinary_used(),
                Capacity::new(authority_bytes + 17, 3)
            );
            assert_eq!(ctx.counts().budget(Count::CachedFiles).used(), cached);
            assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 0);
            assert_eq!(ctx.snapshot().helpers.outstanding, 0);
            Ok(())
        });
        assert_eq!(images(&f), before);
    }
}

const CRASH_ROOT: &str = "KASCADA_ARTIFACT_CRASH_ROOT";
const CRASH_STAGE: &str = "KASCADA_ARTIFACT_CRASH_STAGE";
const CRASH_CHILD: &str = "storage::recovery::tests::artifacts::artifact_crash_child_entrypoint";
#[test]
fn artifact_crash_child_entrypoint() {
    use crate::io::publication::{
        FixturePublicationBoundary, FixturePublicationGate, PublicationPolicy,
    };
    use std::io::Write;
    let Some(path) = std::env::var_os(CRASH_ROOT) else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let stage: usize = std::env::var(CRASH_STAGE).unwrap().parse().unwrap();
    let source = std::fs::read(path.join("segment-0000000000000001.log")).unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let notifier = std::thread::spawn(move || {
        rx.recv_timeout(std::time::Duration::from_secs(20)).unwrap();
        let mut out = std::io::stdout().lock();
        writeln!(out, "ARTIFACT-READY").unwrap();
        out.flush().unwrap();
    });
    check(&path, 1, 7, 1, move |ctx, io, root, _owner, _| {
        let (source, tx) = (source.clone(), tx.clone());
        async move {
            let dir = directory(&ctx, &io, &root).await?;
            let mut buffer =
                crate::buffer::OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Native), 117)
                    .map_err(error)?;
            buffer.as_mut_slice().copy_from_slice(&source[..117]);
            // Qualification-only canonical publication interrupted before rename;
            // this never supplies State/inventory or append authority.
            let mut permit = io
                .prepare_publication(
                    &dir,
                    &[],
                    "interrupted-helper.tmp",
                    "unpublished-orphan",
                    PublicationPolicy::NewGeneration,
                    buffer,
                )
                .map_err(|(_, e)| error(e))?;
            let _disk = ctx
                .disk()
                .try_preclaim_object(DiskClass::Temporary, 117)
                .map_err(error)?
                .bind_file_identity(permit.file_identity().map_err(error)?)
                .retain();
            let gate = FixturePublicationGate::new();
            permit.fixture_pause_after(
                if stage == 0 {
                    FixturePublicationBoundary::Write
                } else {
                    FixturePublicationBoundary::FileSync
                },
                gate.clone(),
            );
            let receipt = permit.execute();
            gate.wait_entered().await;
            tx.try_send(()).map_err(error)?;
            receipt.wait().map_err(error)?.await.map_err(error)?;
            Err(error("artifact child must be killed before publication"))
        }
    });
    notifier.join().unwrap();
}
#[test]
fn actual_sigkill_publication_artifacts_reconstruct_exact_extents_without_adoption() {
    use std::{
        io::BufRead,
        os::unix::process::ExitStatusExt,
        process::{Command, Stdio},
    };
    for stage in [0, 1] {
        let f = fixture("none");
        let original = images(&f);
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CRASH_CHILD, "--nocapture"])
            .env(CRASH_ROOT, &f.0)
            .env(CRASH_STAGE, stage.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            for line in std::io::BufReader::new(stdout).lines() {
                if line.unwrap().contains("ARTIFACT-READY") {
                    let _ = tx.try_send(());
                    break;
                }
            }
        });
        let ready = rx.recv_timeout(std::time::Duration::from_secs(25));
        child.kill().unwrap();
        let status = child.wait().unwrap();
        reader.join().unwrap();
        ready.unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert_eq!(
            std::fs::metadata(f.0.join("interrupted-helper.tmp"))
                .unwrap()
                .len(),
            117
        );
        assert!(!f.0.join("unpublished-orphan").exists());
        let after = images(&f);
        let bytes = after.iter().map(|(_, b)| b.len() as u64).sum::<u64>();
        for boot in [2, 3] {
            check(
                &f.0,
                boot,
                7,
                boot,
                move |ctx, io, root, owner, _| async move {
                    let dir = directory(&ctx, &io, &root).await?;
                    let result = replay_stable(
                        owner,
                        io,
                        &dir,
                        Origin {
                            epoch: 7,
                            broker_time: 0,
                        },
                    )
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                    assert_eq!(result.artifact_count(), 1);
                    assert_eq!(result.workspace().anchor().unwrap().c, 9);
                    assert_eq!(ctx.disk().ordinary_used(), Capacity::new(bytes, 7));
                    assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 117);
                    Ok(())
                },
            );
            assert_eq!(images(&f), after);
        }
        for (name, image) in original {
            assert_eq!(std::fs::read(f.0.join(name)).unwrap(), image);
        }
    }
}
