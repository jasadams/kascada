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
            wait_actual_file_jobs(&ctx).await?;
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
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while ctx.counts().budget(Count::FileJobs).used().items != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "accepted IO did not retire"
            );
            ctx.reap_bounded().map_err(error)?;
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        wait_actual_file_jobs(&ctx).await?;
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
        wait_actual_file_jobs(&ctx).await?;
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

// Executor quanta bound owner CPU work, not helper syscall latency. Keep the
// zero-resource oracle, but await actual retirement under an explicit deadline.
async fn wait_actual_file_jobs(ctx: &ShardContext) -> Result<(), WorkerError> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while ctx.counts().budget(Count::FileJobs).used().items != 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "actual file jobs did not retire"
        );
        ctx.reap_bounded().map_err(error)?;
        turn().await;
    }
    Ok(())
}
const SEALED_NAME: &str = "segment-0000000000000001.log";
const SEALED_BYTES: &[u8] = include_bytes!(
    "../../../tools/storage-fixtures/framing-scan/java-none-multiroll-segment-0000000000000001.log"
);
fn sealed_fixture() -> Fixture {
    let f = fixture();
    std::fs::write(f.0.join(SEALED_NAME), SEALED_BYTES).unwrap();
    f
}
async fn sealed_inputs_named(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &RootLease,
    owner: PartitionOwner,
    name: &str,
) -> Result<(ReconciliationCustody, QualifiedSnapshot, ImportedKey), WorkerError> {
    let mut c = prepare(ctx, io, root, owner, 2).await?;
    c.import_next().map_err(error)?.await.map_err(error)?;
    let snapshot = inspect(&c, io).await?;
    c.set_remaining_selection(
        &snapshot,
        &[ImportSelection {
            name,
            class: DiskClass::Log,
        }],
    )
    .map_err(error)?
    .await
    .map_err(error)?;
    let key = c.import_next().map_err(error)?.await.map_err(error)?;
    Ok((c, snapshot, key))
}
async fn sealed_inputs(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &RootLease,
    owner: PartitionOwner,
) -> Result<(ReconciliationCustody, QualifiedSnapshot, ImportedKey), WorkerError> {
    sealed_inputs_named(ctx, io, root, owner, SEALED_NAME).await
}
async fn empty_workspace(
    ctx: &ShardContext,
) -> Result<crate::storage::replay_workspace::ReplayWorkspace, WorkerError> {
    let mut init = crate::storage::replay_workspace::ReplayWorkspace::prepare(
        ctx,
        crate::codec::state::Limits {
            producers: 16,
            epochs: 16,
            ..Default::default()
        },
        7,
        0,
    )
    .map_err(error)?;
    while !init.step(128).map_err(error)? {
        turn().await;
    }
    init.finish().map_err(|_| error("workspace finish"))
}
#[test]
fn sealed_owning_qualification_preserves_exact_identity_bytes_and_charges() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
        let identity = c.file(key).unwrap().file().identity().map_err(error)?;
        let metadata = c.metadata(key).unwrap();
        let nonce = c.nonce;
        let backing = c.backing.as_ref().unwrap().entries.as_ptr();
        let charges = ctx.disk().ordinary_used();
        let log = ctx.disk().category_used(DiskClass::Log);
        let mut operation = c
            .prepare_sealed(snapshot, key)
            .map_err(|r| error(r.error))?;
        let mut workspace = empty_workspace(&ctx).await?;
        operation
            .qualify(&mut workspace)
            .map_err(error)?
            .await
            .map_err(error)?;
        let sealed = operation.finish().map_err(|_| error("finish"))?;
        assert_eq!(sealed.generation(), 1);
        assert_eq!(sealed.metadata(), metadata);
        assert_eq!(sealed.header().as_slice(), &SEALED_BYTES[..160]);
        let q = &sealed.qualification;
        assert_eq!(q.custody.nonce, nonce);
        assert_eq!(
            q.custody.backing.as_ref().unwrap().entries.as_ptr(),
            backing
        );
        assert!(q.proof.as_ref().unwrap().identity.matches(&identity));
        assert!(
            q.custody
                .file(key)
                .unwrap()
                .file()
                .matches_identity(&identity)
        );
        assert_eq!(q.proof.as_ref().unwrap().terminal.anchor.c, 3);
        assert_eq!(ctx.disk().ordinary_used(), charges);
        assert_eq!(ctx.disk().category_used(DiskClass::Log), log);
        drop(sealed);
        drop(identity);
        for _ in 0..128 {
            ctx.reap_bounded().map_err(error)?;
            turn().await;
        }
        assert_eq!(ctx.disk().ordinary_used(), charges);
        wait_actual_file_jobs(&ctx).await?;
        assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 0);
        Ok(())
    });
    assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
    assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), STATE);
    let oracle = std::process::Command::new("python3").arg("-c").arg(
        "import sys\nfrom pathlib import Path\nsys.path.insert(0, sys.argv[2])\nfrom checkpoint_oracle import state_control\nfrom storage_oracle import segment\np=Path(sys.argv[1])\nb=(p/'segment-0000000000000001.log').read_bytes()\ns=state_control((p/'partition.state').read_bytes())['state']['inventory'][0]\nh=segment(b[:160])\nassert s == dict(generation=1,base=0,status=3,terminal_c=3,end=len(b),sequence=2)\nassert h['generation']==1 and h['base']==0 and h['predecessor']==0 and h['epoch']==7\n"
    ).arg(&f.0).arg(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tools")).output().unwrap();
    assert!(
        oracle.status.success(),
        "{}",
        String::from_utf8_lossy(&oracle.stderr)
    );
}
#[test]
fn sealed_preaccept_pressure_wrong_key_and_alias_return_original_custody() {
    for mode in 0..4 {
        let f = sealed_fixture();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
            let identity = c.file(key).unwrap().file().identity().map_err(error)?;
            let charges = ctx.disk().ordinary_used();
            let nonce = c.nonce;
            let backing = c.backing.as_ref().unwrap().entries.as_ptr();
            let pool = ctx.memory().pool(Pool::Checkpoint);
            let held = if mode == 0 {
                let used = pool.used();
                let limit = pool.limit();
                Some(
                    pool.try_reserve(Capacity::new(
                        limit.bytes - used.bytes,
                        limit.items - used.items,
                    ))
                    .map_err(error)?,
                )
            } else {
                None
            };
            let alias = if mode == 1 {
                Some(c.file(key).unwrap().file().try_clone().map_err(error)?)
            } else {
                None
            };
            let supplied = if mode == 2 {
                ImportedKey {
                    custody: nonce + 1,
                    index: key.index,
                }
            } else if mode == 3 {
                c.state_key().unwrap()
            } else {
                key
            };
            let refused = match c.prepare_sealed(snapshot, supplied) {
                Ok(_) => panic!("refusal"),
                Err(r) => r,
            };
            assert_eq!(refused.custody.nonce, nonce);
            assert_eq!(
                refused.custody.backing.as_ref().unwrap().entries.as_ptr(),
                backing
            );
            assert!(
                refused
                    .custody
                    .file(key)
                    .unwrap()
                    .file()
                    .matches_identity(&identity)
            );
            assert_eq!(ctx.disk().ordinary_used(), charges);
            refused.custody.owner().verify_storage().map_err(error)?;
            drop(held);
            drop(alias);
            let q = refused
                .custody
                .prepare_sealed(refused.snapshot, key)
                .map_err(|r| error(r.error))?;
            assert!(q.finish().is_err(), "unqualified operation cannot transfer");
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), STATE);
    }
}
#[test]
fn sealed_preaccepted_read_and_detached_actual_io_block_acceptance() {
    for unknown in [false, true] {
        let f = sealed_fixture();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
            let buffer = crate::buffer::OwnedBuffer::try_zeroed(
                ctx.memory().pool(Pool::Checkpoint),
                SEALED_BYTES.len(),
            )
            .map_err(error)?;
            let permit = io
                .prepare_read_at(c.file(key).unwrap().file(), buffer, 0)
                .map_err(|(_, e)| error(e))?;
            let refused = match c.prepare_sealed(snapshot, key) {
                Ok(_) => panic!("accepted pin must refuse"),
                Err(r) => r,
            };
            let receipt = if unknown {
                permit.fixture_execute_unknown_read()
            } else {
                permit.execute()
            };
            drop(receipt); // Interest loss leaves the actual task's canonical pin.
            let mut refused = match refused.custody.prepare_sealed(refused.snapshot, key) {
                Ok(_) => panic!("detached IO has not yet run"),
                Err(r) => r,
            };
            let charges = ctx.disk().ordinary_used();
            let mut accepted = None;
            // Owner turns do not establish completion of detached actual I/O.
            // Retry the exact transfer until its canonical pin retires, with a
            // wall-time bound that still fails if retirement never happens.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                ctx.reap_bounded().map_err(error)?;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
                match refused.custody.prepare_sealed(refused.snapshot, key) {
                    Ok(q) => {
                        accepted = Some(q);
                        break;
                    }
                    Err(r) => refused = r,
                }
            }
            assert!(
                accepted.is_some(),
                "only actual task retirement permits transfer"
            );
            assert_eq!(ctx.disk().ordinary_used(), charges);
            drop(accepted);
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
    }
}
#[test]
fn sealed_entered_cancellation_retains_failed_custody_and_actual_retirement() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
        let charges = ctx.disk().ordinary_used();
        let mut q = c
            .prepare_sealed(snapshot, key)
            .map_err(|r| error(r.error))?;
        let mut workspace = empty_workspace(&ctx).await?;
        {
            let mut work = std::pin::pin!(q.qualify(&mut workspace).map_err(error)?);
            poll_fn(|cx| {
                assert!(work.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(q.failed && q.proof.is_none());
        assert!(q.qualify(&mut workspace).is_err());
        let q = match q.finish() {
            Ok(_) => panic!("cancelled"),
            Err(q) => q,
        };
        assert_eq!(ctx.disk().ordinary_used(), charges);
        drop(q);
        for _ in 0..128 {
            ctx.reap_bounded().map_err(error)?;
            turn().await;
        }
        assert_eq!(ctx.disk().ordinary_used(), charges);
        wait_actual_file_jobs(&ctx).await?;
        assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 0);
        Ok(())
    });
    assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
    assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), STATE);
}

#[test]
fn sealed_outstanding_owned_growth_and_following_claim_block_acceptance() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
        let original = ctx.disk().ordinary_used();
        let pending = c
            .file(key)
            .unwrap()
            .disk()
            .preclaim_owned_growth(ctx.disk(), 7)
            .map_err(error)?;
        let following = pending.preclaim_following(ctx.disk(), 11).map_err(error)?;
        let refused = match c.prepare_sealed(snapshot, key) {
            Ok(_) => panic!("growth pending"),
            Err(r) => r,
        };
        drop(pending);
        let refused = match refused.custody.prepare_sealed(refused.snapshot, key) {
            Ok(_) => panic!("following growth pending"),
            Err(r) => r,
        };
        assert_eq!(ctx.disk().ordinary_used().bytes, original.bytes + 11);
        drop(following);
        assert_eq!(ctx.disk().ordinary_used(), original);
        let q = refused
            .custody
            .prepare_sealed(refused.snapshot, key)
            .map_err(|r| error(r.error))?;
        drop(q);
        Ok(())
    });
    assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
}

#[test]
fn sealed_namespace_alias_and_fenced_owner_refuse_without_custody_mutation() {
    for mode in 0..2 {
        let f = sealed_fixture();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let (mut c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
            let charges = ctx.disk().ordinary_used();
            let alias = if mode == 0 {
                Some(c.directory().try_clone().map_err(error)?)
            } else {
                c.owner.as_mut().unwrap().fence();
                None
            };
            let refused = match c.prepare_sealed(snapshot, key) {
                Ok(_) => panic!("namespace or owner"),
                Err(r) => r,
            };
            assert_eq!(ctx.disk().ordinary_used(), charges);
            assert!(refused.custody.file(key).is_some());
            drop(alias);
            drop(refused);
            Ok(())
        });
    }
}
#[test]
fn sealed_changed_source_or_stale_current_state_produces_no_token() {
    for mode in 0..2 {
        let f = sealed_fixture();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
            let target = if mode == 0 {
                key
            } else {
                c.state_key().unwrap()
            };
            let bytes = if mode == 0 { SEALED_BYTES } else { STATE };
            let mut buffer = crate::buffer::OwnedBuffer::try_zeroed(
                ctx.memory().pool(Pool::Checkpoint),
                bytes.len(),
            )
            .map_err(error)?;
            buffer.as_mut_slice().copy_from_slice(bytes);
            // Same-length modification after the supplied qualification. Source
            // CRC failure or state reinspection must detect it, not stat length.
            buffer.as_mut_slice()[bytes.len() - 1] ^= 1;
            let receipt = io
                .write_at(c.file(target).unwrap().file(), buffer, 0)
                .map_err(|(_, e)| error(e))?;
            let done = receipt.wait().map_err(error)?.await.map_err(error)?;
            done.result.as_ref().map_err(error)?;
            assert_eq!(done.bytes_completed, bytes.len());
            drop(receipt);
            drop(done);
            let charges = ctx.disk().ordinary_used();
            let mut q = c
                .prepare_sealed(snapshot, key)
                .map_err(|r| error(r.error))?;
            let mut workspace = empty_workspace(&ctx).await?;
            assert!(q.qualify(&mut workspace).map_err(error)?.await.is_err());
            assert!(q.failed && q.proof.is_none());
            assert!(q.finish().is_err());
            assert_eq!(ctx.disk().ordinary_used(), charges);
            Ok(())
        });
        let mut expected = if mode == 0 { SEALED_BYTES } else { STATE }.to_vec();
        let at = expected.len() - 1;
        expected[at] ^= 1;
        assert_eq!(
            std::fs::read(f.0.join(if mode == 0 {
                SEALED_NAME
            } else {
                "partition.state"
            }))
            .unwrap(),
            expected
        );
    }
}

#[test]
fn sealed_active_preparing_and_named_terminal_mismatch_refuse() {
    const ACTIVE: &[u8] = include_bytes!(
        "../../../docs/evidence/kas-17/checkpoint-actor/artifacts/none.partition.state"
    );
    const PREPARING: &[u8] = include_bytes!(
        "../../../docs/evidence/kas-18/current-integrated/crash-native/java-lz4-stage0-intent-state"
    );
    for mode in 0..3 {
        let f = sealed_fixture();
        std::fs::write(
            f.0.join("partition.state"),
            if mode == 0 { ACTIVE } else { PREPARING },
        )
        .unwrap();
        if mode == 1 {
            std::fs::write(f.0.join("segment-0000000000000003.log"), &include_bytes!("../../../tools/storage-fixtures/framing-scan/java-lz4-multiroll-segment-0000000000000003.log")[..160]).unwrap();
        }
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let (c, snapshot, key) = sealed_inputs_named(
                &ctx,
                &io,
                &root,
                owner,
                if mode == 1 {
                    "segment-0000000000000003.log"
                } else {
                    SEALED_NAME
                },
            )
            .await?;
            let charges = ctx.disk().ordinary_used();
            match c.prepare_sealed(snapshot, key) {
                Err(r) => {
                    assert!(mode != 2);
                    assert!(r.custody.file(key).is_some());
                }
                Ok(mut q) => {
                    assert_eq!(mode, 2);
                    let mut workspace = empty_workspace(&ctx).await?;
                    assert!(
                        q.qualify(&mut workspace).map_err(error)?.await.is_err(),
                        "named Sealed terminal belongs to different source bytes"
                    );
                    assert!(q.finish().is_err());
                }
            }
            assert_eq!(ctx.disk().ordinary_used(), charges);
            Ok(())
        });
    }
}
#[test]
fn sealed_same_bytes_replaced_name_is_not_adopted_as_original_inode() {
    let f = sealed_fixture();
    std::fs::write(f.0.join("replacement"), SEALED_BYTES).unwrap();
    let path = f.0.clone();
    check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| {
        let path = path.clone();
        async move {
            let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
            // Controlled hostile namespace replacement through actual async IO;
            // equal bytes/generation/length cannot substitute the owned inode.
            let receipt = io.open_directory(&path).map_err(error)?;
            let directory = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(receipt);
            for (from, to) in [(SEALED_NAME, "displaced"), ("replacement", SEALED_NAME)] {
                let r = io.rename(&directory, from, &directory, to).map_err(error)?;
                r.wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(r);
            }
            drop(directory);
            let charges = ctx.disk().ordinary_used();
            let mut q = c
                .prepare_sealed(snapshot, key)
                .map_err(|r| error(r.error))?;
            let mut workspace = empty_workspace(&ctx).await?;
            assert!(q.qualify(&mut workspace).map_err(error)?.await.is_err());
            assert!(q.finish().is_err());
            assert_eq!(ctx.disk().ordinary_used(), charges);
            Ok(())
        }
    });
    use std::os::unix::fs::MetadataExt;
    assert_ne!(
        std::fs::metadata(f.0.join(SEALED_NAME)).unwrap().ino(),
        std::fs::metadata(f.0.join("displaced")).unwrap().ino()
    );
    assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
    assert_eq!(std::fs::read(f.0.join("displaced")).unwrap(), SEALED_BYTES);
}

#[test]
fn sealed_qualification_frame_pressure_and_unpolled_drop_are_reversible() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
        let mut q = c
            .prepare_sealed(snapshot, key)
            .map_err(|r| error(r.error))?;
        let mut workspace = empty_workspace(&ctx).await?;
        drop(q.qualify(&mut workspace).map_err(error)?);
        assert!(!q.failed && q.proof.is_none());
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let before = pool.used();
        let limit = pool.limit();
        let pressure = pool
            .try_reserve(Capacity::new(
                limit.bytes - before.bytes,
                limit.items - before.items,
            ))
            .map_err(error)?;
        assert!(matches!(
            q.qualify(&mut workspace),
            Err(ImportError::Pressure)
        ));
        assert!(!q.failed && q.proof.is_none());
        drop(pressure);
        assert_eq!(pool.used(), before);
        q.qualify(&mut workspace)
            .map_err(error)?
            .await
            .map_err(error)?;
        assert!(q.finish().is_ok());
        Ok(())
    });
}

#[test]
fn sealed_identical_named_state_through_another_incarnation_cannot_substitute_proof() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let (c, original, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
        let receipt = io
            .open_directory_file(c.directory(), "partition.state")
            .map_err(error)?;
        let foreign = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(receipt);
        let snapshot =
            SnapshotInspection::prepare(c.owner(), io.clone(), &foreign, SnapshotKind::State)
                .map_err(error)?
                .inspect()
                .await
                .map_err(error)?;
        assert_eq!(snapshot.sha256(), original.sha256());
        assert_eq!(snapshot.metadata(), original.metadata());
        let charges = ctx.disk().ordinary_used();
        let refused = match c.prepare_sealed(snapshot, key) {
            Ok(_) => panic!("distinct FileCore proof"),
            Err(r) => r,
        };
        assert_eq!(ctx.disk().ordinary_used(), charges);
        assert!(refused.custody.file(key).is_some());
        drop(foreign);
        drop(refused.snapshot);
        let q = refused
            .custody
            .prepare_sealed(original, key)
            .map_err(|r| error(r.error))?;
        drop(q);
        Ok(())
    });
    assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), STATE);
}

#[test]
fn sealed_finish_after_owner_fence_refuses_and_retains_original_qualification() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let (c, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
        let identity = c.file(key).unwrap().file().identity().map_err(error)?;
        let backing = c.backing.as_ref().unwrap().entries.as_ptr();
        let charges = ctx.disk().ordinary_used();
        let mut q = c
            .prepare_sealed(snapshot, key)
            .map_err(|r| error(r.error))?;
        let mut workspace = empty_workspace(&ctx).await?;
        q.qualify(&mut workspace)
            .map_err(error)?
            .await
            .map_err(error)?;
        assert!(q.proof.is_some() && !q.failed);
        q.custody.owner.as_mut().unwrap().fence();
        let q = match q.finish() {
            Ok(_) => panic!("fenced owner must not issue SealedCustody"),
            Err(q) => q,
        };
        assert_eq!(
            q.custody.backing.as_ref().unwrap().entries.as_ptr(),
            backing
        );
        assert!(
            q.custody
                .file(key)
                .unwrap()
                .file()
                .matches_identity(&identity)
        );
        assert!(q.proof.as_ref().unwrap().identity.matches(&identity));
        assert_eq!(ctx.disk().ordinary_used(), charges);
        drop(q);
        drop(identity);
        for _ in 0..128 {
            ctx.reap_bounded().map_err(error)?;
            turn().await;
        }
        wait_actual_file_jobs(&ctx).await?;
        assert_eq!(ctx.disk().ordinary_used(), charges);
        Ok(())
    });
    assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
    assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), STATE);
}
