use super::*;
use crate::storage::retained_object::DescriptorState;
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
            sealed
                .retained
                .as_ref()
                .unwrap()
                .stored()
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
            .preclaim_owned_growth(ctx.disk(), c.file(key).unwrap().disk().charge().bytes, 7)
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

async fn retained_inputs(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &RootLease,
    owner: PartitionOwner,
) -> Result<SealedCustody, WorkerError> {
    let (c, snapshot, key) = sealed_inputs(ctx, io, root, owner).await?;
    let mut q = c
        .prepare_sealed(snapshot, key)
        .map_err(|r| error(r.error))?;
    let mut workspace = empty_workspace(ctx).await?;
    q.qualify(&mut workspace)
        .map_err(error)?
        .await
        .map_err(error)?;
    q.finish().map_err(|_| error("qualified finish"))
}
#[test]
fn retained_same_inode_reopens_reads_and_keeps_one_physical_ledger() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut sealed = retained_inputs(&ctx, &io, &root, owner).await?;
        let charges = ctx.disk().ordinary_used();
        let log = ctx.disk().category_used(DiskClass::Log);
        let objects = ctx.disk().ordinary_used().items;
        let initial_fds = ctx.counts().budget(Count::FileDescriptors).used();
        let metadata = sealed.metadata();
        let old = sealed
            .retained
            .as_ref()
            .unwrap()
            .stored()
            .unwrap()
            .file()
            .identity()
            .map_err(error)?;
        for _ in 0..3 {
            sealed.begin_close().map_err(error)?;
            assert!(sealed.try_pin().is_err());
            assert!(sealed.reopen().is_err());
            sealed
                .complete_close()
                .map_err(error)?
                .await
                .map_err(error)?;
            wait_actual_file_jobs(&ctx).await?;
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used().items,
                initial_fds.items - 1
            );
            assert_eq!(ctx.disk().ordinary_used(), charges);
            assert_eq!(ctx.disk().ordinary_used().items, objects);
            sealed.reopen().map_err(error)?.await.map_err(error)?;
            assert_eq!(sealed.metadata(), metadata);
            assert!(
                !sealed
                    .retained
                    .as_ref()
                    .unwrap()
                    .stored()
                    .unwrap()
                    .file()
                    .matches_identity(&old)
            );
            assert!(
                sealed
                    .retained
                    .as_ref()
                    .unwrap()
                    .stored()
                    .unwrap()
                    .file()
                    .matches_identity(
                        sealed
                            .retained
                            .as_ref()
                            .unwrap()
                            .stored()
                            .unwrap()
                            .disk()
                            .file_identity()
                            .unwrap()
                    )
            );
            let pin = sealed.try_pin().map_err(error)?;
            let buffer = crate::buffer::OwnedBuffer::try_zeroed(
                ctx.memory().pool(Pool::Checkpoint),
                SEALED_BYTES.len(),
            )
            .map_err(error)?;
            let receipt = pin.read_at(buffer, 0).map_err(|(_, e)| error(e))?.execute();
            let result = receipt.wait().map_err(error)?.await.map_err(error)?;
            result.result.as_ref().map_err(error)?;
            assert_eq!(result.bytes_completed, SEALED_BYTES.len());
            assert_eq!(result.buffer.as_slice(), SEALED_BYTES);
            drop((receipt, result, pin));
            wait_actual_file_jobs(&ctx).await?;
            assert_eq!(ctx.disk().ordinary_used(), charges);
            assert_eq!(ctx.disk().category_used(DiskClass::Log), log);
            assert_eq!(ctx.disk().ordinary_used().items, objects);
        }
        drop((sealed, old));
        wait_actual_file_jobs(&ctx).await?;
        assert_eq!(ctx.disk().ordinary_used(), charges);
        Ok(())
    });
    assert_eq!(std::fs::read(f.0.join(SEALED_NAME)).unwrap(), SEALED_BYTES);
}
#[test]
fn retained_reopen_refuses_missing_replacement_links_and_qualified_byte_damage() {
    for mode in 0..7 {
        let f = sealed_fixture();
        let path = f.0.clone();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| {
            let path = path.clone();
            async move {
                let mut sealed = retained_inputs(&ctx, &io, &root, owner).await?;
                let charges = ctx.disk().ordinary_used();
                sealed.begin_close().map_err(error)?;
                sealed
                    .complete_close()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let name = path.join(SEALED_NAME);
                // Deliberate host tampering violates the cooperating-owner
                // exclusion contract; exact rooted qualification must refuse.
                match mode {
                    0 => {
                        std::fs::remove_file(&name).unwrap();
                    }
                    1 => {
                        std::fs::rename(&name, path.join("old")).unwrap();
                        std::fs::write(&name, SEALED_BYTES).unwrap();
                    }
                    2 => {
                        std::fs::hard_link(&name, path.join("alias")).unwrap();
                    }
                    3 => {
                        let mut b = SEALED_BYTES.to_vec();
                        b[0] ^= 1;
                        std::fs::write(&name, b).unwrap();
                    }
                    4 => {
                        let mut b = SEALED_BYTES.to_vec();
                        let n = b.len();
                        b[n - 1] ^= 1;
                        std::fs::write(&name, b).unwrap();
                    }
                    5 => {
                        std::fs::write(&name, &SEALED_BYTES[..SEALED_BYTES.len() - 1]).unwrap();
                    }
                    _ => {
                        std::fs::rename(&name, path.join("old")).unwrap();
                        std::os::unix::fs::symlink("old", &name).unwrap();
                    }
                }
                assert!(sealed.reopen().map_err(error)?.await.is_err());
                assert!(matches!(
                    *sealed.retained.as_ref().unwrap().descriptor(),
                    DescriptorState::Quarantined
                ));
                assert!(sealed.try_pin().is_err());
                assert!(sealed.reopen().is_err());
                assert!(sealed.begin_close().is_err());
                assert_eq!(ctx.disk().ordinary_used(), charges);
                assert_eq!(
                    sealed.retained.as_ref().unwrap().disk().charge(),
                    Capacity::new(SEALED_BYTES.len() as u64, 1)
                );
                drop(sealed);
                wait_actual_file_jobs(&ctx).await?;
                assert_eq!(ctx.disk().ordinary_used(), charges);
                Ok(())
            }
        });
    }
}
#[test]
fn retained_read_admission_and_detached_interest_block_close_until_actual_retirement() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut sealed = retained_inputs(&ctx, &io, &root, owner).await?;
        let pin = sealed.try_pin().map_err(error)?;
        let buffer =
            crate::buffer::OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), 32)
                .map_err(error)?;
        let permit = pin.read_at(buffer, 0).map_err(|(_, e)| error(e))?;
        drop(pin);
        assert!(sealed.begin_close().is_err());
        let receipt = permit.fixture_execute_unknown_read();
        drop(receipt);
        assert!(sealed.begin_close().is_err());
        wait_actual_file_jobs(&ctx).await?;
        sealed.begin_close().map_err(error)?;
        sealed
            .complete_close()
            .map_err(error)?
            .await
            .map_err(error)?;
        sealed.reopen().map_err(error)?.await.map_err(error)?;
        drop(sealed);
        Ok(())
    });
}
#[test]
fn retained_transition_pressure_unpolled_drop_and_owner_fence_preserve_custody() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut sealed = retained_inputs(&ctx, &io, &root, owner).await?;
        let charges = ctx.disk().ordinary_used();
        let checkpoint = ctx.memory().pool(Pool::Checkpoint);
        let held = checkpoint
            .try_reserve(Capacity::new(
                checkpoint.limit().bytes - checkpoint.used().bytes,
                0,
            ))
            .map_err(error)?;
        assert!(sealed.try_pin().is_err());
        drop(held);
        let native = ctx.memory().pool(Pool::Native);
        let held = native
            .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
            .map_err(error)?;
        assert!(sealed.begin_close().is_err());
        assert!(matches!(
            *sealed.retained.as_ref().unwrap().descriptor(),
            DescriptorState::Open
        ));
        drop(held);
        sealed.begin_close().map_err(error)?;
        let close = sealed.complete_close().map_err(error)?;
        drop(close);
        assert!(matches!(
            *sealed.retained.as_ref().unwrap().descriptor(),
            DescriptorState::Closing(_)
        ));
        sealed
            .complete_close()
            .map_err(error)?
            .await
            .map_err(error)?;
        let reopen = sealed.reopen().map_err(error)?;
        drop(reopen);
        assert!(matches!(
            *sealed.retained.as_ref().unwrap().descriptor(),
            DescriptorState::Closed(_)
        ));
        let held = native
            .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
            .map_err(error)?;
        assert!(sealed.reopen().map_err(error)?.await.is_err());
        assert!(matches!(
            *sealed.retained.as_ref().unwrap().descriptor(),
            DescriptorState::Closed(_)
        ));
        drop(held);
        sealed.reopen().map_err(error)?.await.map_err(error)?;
        sealed.qualification.custody.owner.as_mut().unwrap().fence();
        assert!(sealed.try_pin().is_err());
        assert!(sealed.begin_close().is_err());
        assert!(sealed.reopen().is_err());
        assert_eq!(ctx.disk().ordinary_used(), charges);
        drop(sealed);
        Ok(())
    });
}
#[test]
fn retained_actual_close_held_helper_cancel_drop_and_pressure_keep_physical_charge() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut sealed = retained_inputs(&ctx, &io, &root, owner).await?;
        let gate = crate::io::publication::FixturePublicationGate::new();
        sealed
            .retained
            .as_ref()
            .unwrap()
            .stored()
            .unwrap()
            .file()
            .fixture_hold_close(gate.clone());
        let charges = ctx.disk().ordinary_used();
        let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
        sealed.begin_close().map_err(error)?;
        gate.wait_entered().await;
        {
            let mut close = std::pin::pin!(sealed.complete_close().map_err(error)?);
            poll_fn(|cx| {
                assert!(close.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(matches!(
            *sealed.retained.as_ref().unwrap().descriptor(),
            DescriptorState::Closing(_)
        ));
        assert!(sealed.try_pin().is_err());
        assert!(sealed.reopen().is_err());
        let native = ctx.memory().pool(Pool::Native);
        let held = native
            .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
            .map_err(error)?;
        assert_eq!(
            ctx.counts().budget(Count::FileDescriptors).used(),
            descriptors
        );
        assert_eq!(ctx.disk().ordinary_used(), charges);
        drop(sealed); // original retirement retains disk and disposes state/root.
        for _ in 0..32 {
            ctx.reap_bounded().map_err(error)?;
            turn().await;
        }
        assert!(!gate.entered() || ctx.counts().budget(Count::FileDescriptors).used().items > 0);
        assert_eq!(ctx.disk().ordinary_used(), charges);
        gate.release();
        drop(held);
        wait_actual_file_jobs(&ctx).await?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while ctx.counts().budget(Count::FileDescriptors).used().items >= descriptors.items {
            assert!(
                std::time::Instant::now() < deadline,
                "actual close descriptor retirement"
            );
            ctx.reap_bounded().map_err(error)?;
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(ctx.disk().ordinary_used(), charges);
        Ok(())
    });
}

#[test]
fn retained_entered_reopen_cancellation_quarantines_and_retires_candidate() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let mut sealed = retained_inputs(&ctx, &io, &root, owner).await?;
        let charges = ctx.disk().ordinary_used();
        sealed.begin_close().map_err(error)?;
        sealed
            .complete_close()
            .map_err(error)?
            .await
            .map_err(error)?;
        let closed_fds = ctx.counts().budget(Count::FileDescriptors).used();
        {
            let mut opener = std::pin::pin!(sealed.reopen().map_err(error)?);
            poll_fn(|cx| {
                assert!(opener.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(matches!(
            *sealed.retained.as_ref().unwrap().descriptor(),
            DescriptorState::Quarantined
        ));
        assert!(sealed.reopen().is_err());
        assert!(sealed.try_pin().is_err());
        assert_eq!(ctx.disk().ordinary_used(), charges);
        // Accepted adapter operation owns its candidate after caller loss.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while ctx.counts().budget(Count::FileDescriptors).used() != closed_fds {
            assert!(
                std::time::Instant::now() < deadline,
                "canceled candidate actual retirement"
            );
            ctx.reap_bounded().map_err(error)?;
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(ctx.disk().ordinary_used(), charges);
        drop(sealed);
        Ok(())
    });
}

#[test]
fn retained_close_observation_drains_during_actual_runtime_closing() {
    retained_closing_case(false);
}
#[test]
fn retained_failed_close_quarantines_without_refund_or_reopen() {
    retained_closing_case(true);
}
fn retained_closing_case(failed: bool) {
    use crate::{
        config::BrokerConfig,
        identity::{AssignmentGeneration, LeaderEpoch},
        routing::{Binding, Partitions},
        runtime::Foundation,
        storage::{AuthorityInput, AuthorityLifecycle, TopicLimits, creation::tests::definition},
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    use std::{sync::mpsc, time::Duration};
    let f = sealed_fixture();
    let path = f.0.clone();
    let gate = crate::io::publication::FixturePublicationGate::new();
    let worker_gate = gate.clone();
    let (tx, rx) = mpsc::sync_channel(1);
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
        let (path, gate, tx) = (path.clone(), worker_gate.clone(), tx.clone());
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let r = RootLease::acquire(&ctx, &io, &path).map_err(error)?;
            let root = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let intent = definition();
            let binding = Binding {
                partition: intent.identity.partition,
                owner: ctx.token(),
                assignment: AssignmentGeneration::new(1).unwrap(),
                config: intent.config_revision,
                epoch: LeaderEpoch::new(7).unwrap(),
            };
            let mut routes = Partitions::<1>::new(&ctx).map_err(error)?;
            routes.insert(&ctx, binding.clone()).map_err(error)?;
            let authority = AuthorityInput::new(
                root.identity(),
                intent.identity,
                binding.assignment,
                binding.config,
                binding.epoch,
                intent.catalog_revision,
                1,
                intent.operation,
                AuthorityLifecycle::Preparing,
            )
            .map_err(error)?;
            let owner = PartitionOwner::bind(
                &ctx,
                root.try_clone().map_err(error)?,
                routes
                    .claim_storage(&ctx, binding.partition)
                    .map_err(error)?,
                authority,
                TopicLimits {
                    native_bytes: 1048576,
                    expanded_bytes: 16777216,
                    records: 65536,
                },
            )
            .map_err(error)?;
            let mut sealed = retained_inputs(&ctx, &io, &root, owner).await?;
            sealed
                .retained
                .as_ref()
                .unwrap()
                .stored()
                .unwrap()
                .file()
                .fixture_close_error(gate.clone(), failed.then_some(libc::EIO));
            let charges = ctx.disk().ordinary_used();
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            sealed.begin_close().map_err(error)?;
            gate.wait_entered().await;
            let pool = ctx.memory().pool(Pool::Native);
            let held = pool
                .try_reserve(Capacity::new(pool.limit().bytes - pool.used().bytes, 0))
                .map_err(error)?;
            // Fund the observer future before admission actually closes.
            let close = sealed.complete_close().map_err(error)?;
            tx.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            let result = close.await;
            if failed {
                assert!(result.is_err());
                assert!(matches!(
                    *sealed.retained.as_ref().unwrap().descriptor(),
                    DescriptorState::Quarantined
                ));
            } else {
                result.map_err(error)?;
                assert!(matches!(
                    *sealed.retained.as_ref().unwrap().descriptor(),
                    DescriptorState::Closed(_)
                ));
            }
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used().items,
                descriptors.items - 1
            );
            assert_eq!(ctx.disk().ordinary_used(), charges);
            assert!(sealed.reopen().is_err());
            assert!(sealed.try_pin().is_err());
            drop((held, sealed, io, root));
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    foundation.close();
    gate.release();
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    if failed {
        assert!(
            report
                .failure
                .as_ref()
                .is_some_and(|e| e.0.contains("descriptor close failed")),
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
}

#[test]
fn retained_primitive_uses_private_qualification_without_owner_bundle_or_wrapper() {
    let f = sealed_fixture();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let (custody, snapshot, key) = sealed_inputs(&ctx, &io, &root, owner).await?;
        let mut qualification = custody
            .prepare_sealed(snapshot, key)
            .map_err(|r| error(r.error))?;
        let mut unqualified = qualification.custody.entries_mut()[key.index].stored.take();
        let original = unqualified
            .as_ref()
            .unwrap()
            .file()
            .identity()
            .map_err(error)?;
        assert!(RetainedObject::adopt(&qualification, &mut unqualified).is_err());
        assert!(
            unqualified
                .as_ref()
                .unwrap()
                .file()
                .matches_identity(&original)
        );
        qualification.custody.entries_mut()[key.index].stored = unqualified;
        drop(original);
        let mut workspace = empty_workspace(&ctx).await?;
        qualification
            .qualify(&mut workspace)
            .map_err(error)?
            .await
            .map_err(error)?;
        // Intentionally bypass SealedCustody: the same primitive needs only a
        // private qualified borrow and the exact original file/ledger pair.
        let mut stored = qualification.custody.entries_mut()[key.index].stored.take();
        let old = stored.as_ref().unwrap().file().identity().map_err(error)?;
        let alias = stored.as_ref().unwrap().file().try_clone().map_err(error)?;
        assert!(RetainedObject::adopt(&qualification, &mut stored).is_err());
        assert!(stored.as_ref().unwrap().file().matches_identity(&old));
        drop(alias);
        let mut object = RetainedObject::adopt(&qualification, &mut stored).map_err(error)?;
        assert!(stored.is_none());
        let charges = ctx.disk().ordinary_used();
        let log = ctx.disk().category_used(DiskClass::Log);
        let logical_key = qualification.key;
        let header = qualification.proof.as_ref().unwrap().header;
        let work = async {
            let native = ctx.memory().pool(Pool::Native);
            let held = native
                .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                .map_err(error)?;
            assert!(object.begin_close(&qualification).is_err());
            assert!(matches!(object.descriptor(), DescriptorState::Open));
            drop(held);
            let checkpoint = ctx.memory().pool(Pool::Checkpoint);
            let held = checkpoint
                .try_reserve(Capacity::new(
                    checkpoint.limit().bytes - checkpoint.used().bytes,
                    0,
                ))
                .map_err(error)?;
            assert!(object.close(&qualification).is_err());
            assert!(matches!(object.descriptor(), DescriptorState::Open));
            assert_eq!(ctx.disk().ordinary_used(), charges);
            drop(held);
            // An admitted but unpolled actor close future has no mutation.
            drop(object.close(&qualification).map_err(error)?);
            assert!(matches!(object.descriptor(), DescriptorState::Open));
            for _ in 0..3 {
                // Another caller key cannot borrow or mutate this object even
                // when its generation and immutable source bytes agree.
                qualification.key.custody += 1;
                assert!(object.try_pin(&qualification).is_err());
                assert!(object.begin_close(&qualification).is_err());
                qualification.key = logical_key;
                object.begin_close(&qualification).map_err(error)?;
                object
                    .complete_close(&qualification)
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(
                    object.disk().charge(),
                    Capacity::new(SEALED_BYTES.len() as u64, 1)
                );
                assert_eq!(ctx.disk().ordinary_used(), charges);
                object
                    .reopen(&qualification)
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert!(!object.stored().unwrap().file().matches_identity(&old));
                let pin = object.try_pin(&qualification).map_err(error)?;
                let buffer = crate::buffer::OwnedBuffer::try_zeroed(
                    ctx.memory().pool(Pool::Checkpoint),
                    SEALED_BYTES.len(),
                )
                .map_err(error)?;
                let receipt = pin.read_at(buffer, 0).map_err(|(_, e)| error(e))?.execute();
                let result = receipt.wait().map_err(error)?.await.map_err(error)?;
                result.result.as_ref().map_err(error)?;
                assert_eq!(result.bytes_completed, SEALED_BYTES.len());
                assert_eq!(result.buffer.as_slice(), SEALED_BYTES);
                drop((receipt, result, pin));
                wait_actual_file_jobs(&ctx).await?;
                assert_eq!(qualification.key, logical_key);
                assert_eq!(
                    qualification.proof.as_ref().unwrap().header.as_slice(),
                    header.as_slice()
                );
                assert_eq!(ctx.disk().ordinary_used(), charges);
                assert_eq!(ctx.disk().category_used(DiskClass::Log), log);
            }
            Ok::<_, WorkerError>(())
        }
        .await;
        qualification.custody.entries_mut()[key.index].retained = Some(object);
        work?;
        drop((old, workspace, qualification));
        wait_actual_file_jobs(&ctx).await?;
        assert_eq!(ctx.disk().ordinary_used(), charges);
        Ok(())
    });
}
