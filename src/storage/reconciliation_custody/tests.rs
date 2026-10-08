use super::*;
use crate::{
    codec::envelope::SnapshotKind,
    resources::Count,
    runtime::{ShardContext, WorkerError},
    storage::snapshot_inspection::{QualifiedSnapshot, SnapshotInspection},
    storage::{
        creation::tests::{Fixture, check},
        root::RootLease,
    },
};
use std::{future::poll_fn, task::Poll};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
const STATE: &[u8] = include_bytes!(
    "../../../docs/evidence/kas-18/current-integrated/multiroll-polling/java-none-multiroll-partition.state"
);
async fn inspect(
    c: &ReconciliationCustody,
    io: &Rc<IoAdapter>,
) -> Result<QualifiedSnapshot, WorkerError> {
    SnapshotInspection::prepare(
        c.owner(),
        io.clone(),
        c.file(c.state_key().unwrap()).unwrap().file(),
        SnapshotKind::State,
    )
    .map_err(error)?
    .inspect()
    .await
    .map_err(error)
}
fn fixture() -> Fixture {
    let f = Fixture::new();
    // Host-created fresh inputs, never opened by a live actor/preparer.
    std::fs::write(f.0.join("partition.state"), STATE).unwrap();
    std::fs::write(f.0.join("a.log"), b"actual-log-bytes").unwrap();
    std::fs::write(f.0.join("b.checkpoint"), b"checkpoint-accounting-only").unwrap();
    f
}
async fn prepare(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &RootLease,
    owner: PartitionOwner,
    capacity: usize,
) -> Result<ReconciliationCustody, WorkerError> {
    let receipt = io.root_directory(root).map_err(error)?;
    let dir = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    receipt.validate_owner(ctx).map_err(error)?;
    drop(receipt);
    ReconciliationCustody::prepare(owner, io.clone(), &dir, capacity).map_err(|r| error(r.error))
}
#[test]
fn fresh_two_phase_once_opened_pairs_exact_metadata_and_aliases() {
    let f = fixture();
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(f.0.join("a.log")).unwrap();
    let actual = (m.dev(), m.ino(), m.len());
    check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| {
        async move {
            let mut c = prepare(&ctx, &io, &root, owner, 4).await?;
            let state = c.import_next().map_err(error)?.await.map_err(error)?;
            assert_eq!(c.state_key(), Some(state));
            assert!(!c.accounted());
            assert_eq!(c.imported(), 1);
            let state_inode = c.metadata(state).unwrap();
            assert_eq!(state_inode.length, STATE.len() as u64);
            assert_eq!(state_inode.links, 1);
            assert_eq!(
                c.file(state).unwrap().disk().charge(),
                Capacity::new(STATE.len() as u64, 1)
            );
            assert_eq!(
                ctx.disk().category_used(DiskClass::Checkpoint),
                STATE.len() as u64
            );
            c.set_remaining_selection(
                &inspect(&c, &io).await?,
                &[
                    ImportSelection {
                        name: "a.log",
                        class: DiskClass::Log,
                    },
                    ImportSelection {
                        name: "b.checkpoint",
                        class: DiskClass::Checkpoint,
                    },
                ],
            )
            .map_err(error)?
            .await
            .map_err(error)?;
            let a = c.import_next().map_err(error)?.await.map_err(error)?;
            let b = c.import_next().map_err(error)?.await.map_err(error)?;
            assert!(c.accounted());
            assert_eq!(c.imported(), 3);
            assert!(std::ptr::eq(c.file(a).unwrap(), c.file(a).unwrap()));
            assert!(!std::ptr::eq(c.file(a).unwrap(), c.file(b).unwrap()));
            assert!(
                c.file(ImportedKey {
                    custody: c.nonce + 1,
                    index: 0
                })
                .is_none()
            );
            let seen = c.metadata(a).unwrap();
            assert_eq!((seen.device, seen.inode, seen.length), actual);
            let retained = ctx.disk().ordinary_used();
            assert_eq!(retained, Capacity::new(STATE.len() as u64 + 16 + 26, 3));
            drop(c);
            for _ in 0..128 {
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().ordinary_used(), retained); // Closing is not physical removal.
            assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 0);
            Ok(())
        }
    });
}
#[test]
fn disk_pressure_after_open_retains_unresolved_and_prior_pair() {
    let f = fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut c = prepare(&ctx, &io, &root, owner, 3).await?;
        let state = c.import_next().map_err(error)?.await.map_err(error)?;
        c.set_remaining_selection(
            &inspect(&c, &io).await?,
            &[ImportSelection {
                name: "a.log",
                class: DiskClass::Log,
            }],
        )
        .map_err(error)?
        .await
        .map_err(error)?;
        let limit = ctx.config().disk_limits().log_bytes;
        let held = ctx
            .disk()
            .try_preclaim_object(DiskClass::Log, limit)
            .map_err(error)?;
        assert!(matches!(
            c.import_next().map_err(error)?.await,
            Err(ImportError::Pressure)
        ));
        assert!(c.failed && !c.accounted());
        assert!(c.file(state).is_some());
        let unresolved = &c.entries()[1];
        assert!(unresolved.unresolved.is_some());
        assert_eq!(unresolved.metadata.unwrap().length, 16);
        assert!(unresolved.stored.is_none());
        assert!(c.import_next().is_err());
        drop(held);
        assert_eq!(
            ctx.disk().ordinary_used(),
            Capacity::new(STATE.len() as u64, 1)
        );
        drop(c);
        Ok(())
    });
}
#[test]
fn malformed_selection_and_missing_file_do_not_release_accounted_state() {
    for mode in 0..3 {
        let f = fixture();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let mut c = prepare(&ctx, &io, &root, owner, 4).await?;
            let key = c.import_next().map_err(error)?.await.map_err(error)?;
            if mode == 0 {
                assert!(
                    c.set_remaining_selection(
                        &inspect(&c, &io).await?,
                        &[ImportSelection {
                            name: "partition.state",
                            class: DiskClass::Log
                        }]
                    )
                    .map_err(error)?
                    .await
                    .is_err()
                );
            } else if mode == 1 {
                assert!(
                    c.set_remaining_selection(
                        &inspect(&c, &io).await?,
                        &[
                            ImportSelection {
                                name: "b.checkpoint",
                                class: DiskClass::Checkpoint
                            },
                            ImportSelection {
                                name: "a.log",
                                class: DiskClass::Log
                            }
                        ]
                    )
                    .map_err(error)?
                    .await
                    .is_err()
                );
            } else {
                c.set_remaining_selection(
                    &inspect(&c, &io).await?,
                    &[ImportSelection {
                        name: "missing",
                        class: DiskClass::Log,
                    }],
                )
                .map_err(error)?
                .await
                .map_err(error)?;
                assert!(c.import_next().map_err(error)?.await.is_err());
            }
            assert!(!c.accounted());
            assert!(c.file(key).is_some());
            assert_eq!(
                ctx.disk().ordinary_used(),
                Capacity::new(STATE.len() as u64, 1)
            );
            drop(c);
            Ok(())
        });
    }
}
#[test]
fn accepted_import_cancellation_is_sticky_and_actual_io_retires() {
    let f = fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut c = prepare(&ctx, &io, &root, owner, 2).await?;
        {
            let mut work = std::pin::pin!(c.import_next().map_err(error)?);
            poll_fn(|cx| {
                assert!(work.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(c.failed && !c.accounted());
        assert!(c.import_next().is_err());
        drop(c);
        // Dropping interest leaves accepted I/O owned by its adapter task.
        // Self-waking owner turns do not establish helper-thread completion.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while ctx.counts().budget(Count::FileJobs).used().items != 0 {
            ctx.reap_bounded().map_err(error)?;
            assert!(
                std::time::Instant::now() < deadline,
                "cancelled import did not retire: {:?}",
                ctx.snapshot()
            );
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 0);
        Ok(())
    });
}
#[test]
fn prepare_pressure_returns_exact_healthy_owner_before_any_open() {
    let f = fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let r = io.root_directory(&root).map_err(error)?;
        let dir = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(r);
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let used = pool.used();
        let limit = pool.limit();
        let held = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        let refused = match ReconciliationCustody::prepare(owner, io.clone(), &dir, 645) {
            Ok(_) => panic!("pressure"),
            Err(r) => r,
        };
        assert!(matches!(refused.error, ImportError::Pressure));
        refused.owner.verify_storage().map_err(error)?;
        assert_eq!(ctx.disk().ordinary_used(), Capacity::ZERO);
        drop(held);
        let mut c = ReconciliationCustody::prepare(refused.owner, io.clone(), &dir, 1)
            .map_err(|r| error(r.error))?;
        c.import_next().map_err(error)?.await.map_err(error)?;
        c.set_remaining_selection(&inspect(&c, &io).await?, &[])
            .map_err(error)?
            .await
            .map_err(error)?;
        assert!(c.accounted());
        drop(c);
        Ok(())
    });
}
#[test]
fn symlink_directory_and_hardlink_refuse_without_losing_state_ledger() {
    for mode in 0..3 {
        let f = fixture();
        std::fs::remove_file(f.0.join("a.log")).unwrap();
        match mode {
            0 => std::os::unix::fs::symlink("b.checkpoint", f.0.join("a.log")).unwrap(),
            1 => std::fs::create_dir(f.0.join("a.log")).unwrap(),
            _ => std::fs::hard_link(f.0.join("b.checkpoint"), f.0.join("a.log")).unwrap(),
        };
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let mut c = prepare(&ctx, &io, &root, owner, 3).await?;
            let state = c.import_next().map_err(error)?.await.map_err(error)?;
            let snapshot = inspect(&c, &io).await?;
            c.set_remaining_selection(
                &snapshot,
                &[ImportSelection {
                    name: "a.log",
                    class: DiskClass::Log,
                }],
            )
            .map_err(error)?
            .await
            .map_err(error)?;
            assert!(c.import_next().map_err(error)?.await.is_err());
            assert!(c.failed && !c.accounted());
            assert!(c.file(state).is_some());
            assert_eq!(
                ctx.disk().ordinary_used(),
                Capacity::new(STATE.len() as u64, 1)
            );
            drop(c);
            Ok(())
        });
    }
}
#[test]
fn maximum_selection_partial_cancellation_uses_paid_bounded_retirement() {
    let f = fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut c = prepare(&ctx, &io, &root, owner, 645).await?;
        c.import_next().map_err(error)?.await.map_err(error)?;
        let snapshot = inspect(&c, &io).await?;
        let names: Vec<String> = (0..644).map(|i| format!("segment-{i:016x}.log")).collect(); // Caller-owned test inputs.
        let selection: Vec<_> = names
            .iter()
            .map(|name| ImportSelection {
                name,
                class: DiskClass::Log,
            })
            .collect();
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let before = pool.used();
        {
            let mut work = std::pin::pin!(
                c.set_remaining_selection(&snapshot, &selection)
                    .map_err(error)?
            );
            poll_fn(|cx| {
                assert!(work.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(c.failed && !c.accounted());
        assert_eq!(c.entries().len(), 17); //16 copied cells, no unbounded initializer.
        assert_eq!(pool.used(), before); // Cancelled cursor's actual frame retired.
        drop(snapshot);
        drop(c);
        for _ in 0..128 {
            ctx.reap_bounded().map_err(error)?;
            turn().await;
        }
        assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 0);
        assert_eq!(
            ctx.disk().ordinary_used(),
            Capacity::new(STATE.len() as u64, 1)
        );
        Ok(())
    });
}
#[test]
fn full_maximum_selection_is_copied_without_new_admission_or_opening() {
    let f = fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut c = prepare(&ctx, &io, &root, owner, 645).await?;
        c.import_next().map_err(error)?.await.map_err(error)?;
        let snapshot = inspect(&c, &io).await?;
        let names: Vec<String> = (0..644).map(|i| format!("segment-{i:016x}.log")).collect();
        let selection: Vec<_> = names
            .iter()
            .map(|name| ImportSelection {
                name,
                class: DiskClass::Log,
            })
            .collect();
        let retire_size = size_of_val(&retire(c.retirement.try_clone().map_err(error)?));
        let checkpoint = ctx.memory().pool(Pool::Checkpoint);
        let work = c
            .set_remaining_selection(&snapshot, &selection)
            .map_err(error)?;
        let used = checkpoint.used();
        let limit = checkpoint.limit();
        let held = checkpoint
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        work.await.map_err(error)?;
        assert_eq!(c.entries().len(), 645);
        assert!(c.sealed && !c.accounted());
        assert_eq!(c.imported(), 1);
        assert_eq!(
            ctx.disk().ordinary_used(),
            Capacity::new(STATE.len() as u64, 1)
        );
        eprintln!(
            "custody Entry={} fixed645={} metadata={} Payload={} privateRetireFrame={}",
            size_of::<Entry>(),
            645 * size_of::<Entry>()
                + size_of::<ReconciliationCustody>()
                + size_of::<Backing>()
                + size_of::<Payload>()
                + size_of::<ImportRefusal>(),
            size_of::<FileMetadata>(),
            size_of::<Payload>(),
            retire_size
        );
        drop(held);
        drop(snapshot);
        drop(c);
        Ok(())
    });
}

#[test]
fn unsupported_small_profile_refuses_exact_owner_before_import_allocations() {
    for byte_small in [false, true] {
        let f = fixture();
        let mut config = crate::config::BrokerConfig {
            shards: 2,
            ..Default::default()
        };
        if byte_small {
            config.limits.cooperative_bytes = 1;
        } else {
            config.limits.cooperative_records = 1;
        }
        crate::storage::creation::tests::check_with_config(
            &f.0,
            1,
            7,
            1,
            config,
            |ctx, io, root, owner, _| async move {
                let r = io.root_directory(&root).map_err(error)?;
                let dir = r
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(r);
                let before = ctx.memory().pool(Pool::Checkpoint).used();
                let refused = match ReconciliationCustody::prepare(owner, io.clone(), &dir, 645) {
                    Ok(_) => panic!("small profile"),
                    Err(r) => r,
                };
                assert!(matches!(refused.error, ImportError::Invalid));
                refused.owner.verify_storage().map_err(error)?;
                assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), before);
                assert_eq!(ctx.disk().ordinary_used(), Capacity::ZERO);
                Ok(())
            },
        );
    }
}
