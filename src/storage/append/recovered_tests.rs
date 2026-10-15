//! Supplied authority fixtures and real files; no catalog or Serving claim.
use super::tests::{actor_native, launch_test, wait_test};
use super::*;
use crate::runtime::WorkerError;
use crate::storage::{
    authority::qualification,
    creation::tests::{Fixture, check},
};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
const IMAGES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/docs/evidence/kas-18/current-integrated/multiroll-polling"
);
fn fixture(codec: &str) -> Fixture {
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.0.join("data")).unwrap();
    for name in [
        "partition.state",
        "checkpoint-0000000000000007",
        "segment-0000000000000001.log",
        "segment-0000000000000003.log",
        "segment-0000000000000005.log",
        "segment-0000000000000006.log",
    ] {
        std::fs::copy(
            format!("{IMAGES}/java-{codec}-multiroll-{name}"),
            fixture.0.join("data").join(name),
        )
        .unwrap();
    }
    std::fs::write(fixture.0.join("data/.preserved"), [9u8; 17]).unwrap();
    fixture
}
fn batch(codec: &str, sequence: i32) -> Vec<u8> {
    let mut bytes = if codec == "none" {
        include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").to_vec()
    } else {
        include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").to_vec()
    };
    bytes[51..53].copy_from_slice(&2i16.to_be_bytes());
    bytes[53..57].copy_from_slice(&sequence.to_be_bytes());
    let crc = crc32c::crc32c(&bytes[21..]);
    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
    bytes
}
#[test]
fn recovered_actor_preserves_retries_reads_first_receipt_checkpoint_and_roll() {
    for codec in ["none", "lz4"] {
        let fixture = fixture(codec);
        let next = Arc::new(batch(codec, 7));
        let retry = Arc::new(batch(codec, 4));
        let output = Arc::new(Mutex::new(None));
        let result = output.clone();
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, _| {
            let (next, retry, output) = (next.clone(), retry.clone(), output.clone());
            let task_ctx = ctx.clone();
            async move {
                let work = async move {
                    let ctx = task_ctx;
                    // Durable grants reside outside the partition inventory.
                    let grants = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let receipt = io.root_directory(&root).map_err(error)?;
                    let root_dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let receipt = io
                        .open_descendant_directory(&root_dir, &["data"])
                        .map_err(error)?;
                    let dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let binding = owner.binding().clone();
                    let handle = AppendHandle::recover(
                        owner,
                        io.clone(),
                        &root_dir,
                        &["data"],
                        &dir,
                        RecoveryOrigin {
                            epoch: 7,
                            broker_time: 0,
                        },
                        grants,
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    assert_eq!(
                        ctx.disk().category_used(crate::disk::DiskClass::Temporary),
                        17
                    );
                    assert_eq!(
                        handle.frontiers(),
                        AppendFrontiers {
                            l: 0,
                            a: 9,
                            d: 9,
                            c: 9,
                            source_generation: 6,
                            source_position: 160,
                            group_sequence: 4
                        }
                    );
                    let old = handle
                        .readback(7)
                        .map_err(|e| error(("old read prepare", e)))?
                        .await
                        .map_err(|e| error(("old read", e)))?;
                    assert_eq!(
                        (old.base_offset, old.last_offset, old.c),
                        (Some(6), Some(8), 9)
                    );
                    assert_eq!(&old.native().unwrap()[61..], &retry[61..]);
                    drop(old);
                    let proof = actor_native(&ctx, &handle, &retry).await?;
                    let duplicate = handle
                        .submit(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(5),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                    assert_eq!(
                        (
                            duplicate.base_offset,
                            duplicate.last_offset,
                            duplicate.group_sequence
                        ),
                        (6, 8, 4)
                    );
                    assert_eq!(handle.frontiers().c, 9);
                    let proof = actor_native(&ctx, &handle, &next).await?;
                    let committed = handle
                        .submit(
                            proof,
                            binding,
                            Instant::now() + std::time::Duration::from_secs(5),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                    assert_eq!(
                        (
                            committed.base_offset,
                            committed.last_offset,
                            committed.leader_epoch,
                            committed.group_sequence
                        ),
                        (9, 11, 7, 5)
                    );
                    let cp = handle
                        .checkpoint([61; 16])
                        .map_err(|e| error(("checkpoint prepare", e)))?
                        .await
                        .map_err(|e| error(("checkpoint", e)))?;
                    assert_eq!(
                        (
                            cp.generation,
                            cp.state_revision,
                            cp.checkpoint_revision,
                            cp.c
                        ),
                        (8, 13, 4, 12)
                    );
                    let mut rolled = None;
                    for _ in 0..32 {
                        match handle.roll([62; 16]).map_err(error)?.await {
                            Ok(done) => {
                                rolled = Some(done);
                                break;
                            }
                            Err(AppendError::Pressure) => {
                                compio::time::sleep(std::time::Duration::from_millis(1)).await
                            }
                            Err(e) => return Err(error(e)),
                        }
                    }
                    let rolled = rolled.ok_or_else(|| error("roll retirement remained busy"))?;
                    assert_eq!(
                        (rolled.old_generation, rolled.generation, rolled.c),
                        (6, 9, 12)
                    );
                    let old = handle
                        .readback(0)
                        .map_err(|e| error(("last read prepare", e)))?
                        .await
                        .map_err(|e| error(("last read", e)))?;
                    assert_eq!((old.base_offset, old.last_offset), (Some(0), Some(2)));
                    drop(old);
                    *output.lock().unwrap() = Some(committed);
                    drop(handle);
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
        let receipt = result.lock().unwrap().unwrap();
        let image = std::fs::read(fixture.0.join("data/segment-0000000000000006.log")).unwrap();
        assert_eq!(image.len() as u64, receipt.seal_end);
        assert_eq!(
            <[u8; 32]>::from(Sha256::digest(&image[160..])),
            receipt.image_sha256
        );
        // Independent host byte oracle: header offsets and unchanged native record bytes.
        let source = batch(codec, 7);
        assert_eq!(i64::from_be_bytes(image[192..200].try_into().unwrap()), 9);
        assert_eq!(i32::from_be_bytes(image[204..208].try_into().unwrap()), 7);
        assert_eq!(&image[253..192 + source.len()], &source[61..]);
        let cp = std::fs::read(fixture.0.join("data/checkpoint-0000000000000008")).unwrap();
        let field = |id: u16| {
            let mut at = 112;
            loop {
                let key = u16::from_le_bytes(cp[at..at + 2].try_into().unwrap());
                let len = u32::from_le_bytes(cp[at + 4..at + 8].try_into().unwrap()) as usize;
                if key == id {
                    break &cp[at + 8..at + 8 + len];
                }
                at += 8 + len;
            }
        };
        assert_eq!(i64::from_le_bytes(field(2).try_into().unwrap()), 12);
        let epochs = field(4);
        assert_eq!(u32::from_le_bytes(epochs[..4].try_into().unwrap()), 1);
        assert_eq!(i32::from_le_bytes(epochs[4..8].try_into().unwrap()), 7);
        assert_eq!(i64::from_le_bytes(epochs[8..16].try_into().unwrap()), 0);
        let producers = field(5);
        assert_eq!(u32::from_le_bytes(producers[..4].try_into().unwrap()), 1);
        assert_eq!(i64::from_le_bytes(producers[4..12].try_into().unwrap()), 42);
        assert_eq!(i16::from_le_bytes(producers[12..14].try_into().unwrap()), 2);
        assert_eq!(
            i32::from_le_bytes(producers[16..20].try_into().unwrap()),
            10
        );
        assert_eq!(u64::from_le_bytes(producers[28..36].try_into().unwrap()), 4);
        assert_eq!(u32::from_le_bytes(producers[36..40].try_into().unwrap()), 4);
        assert_eq!(
            i32::from_le_bytes(producers[136..140].try_into().unwrap()),
            7
        );
        assert_eq!(
            i32::from_le_bytes(producers[140..144].try_into().unwrap()),
            9
        );
        assert_eq!(
            i64::from_le_bytes(producers[144..152].try_into().unwrap()),
            9
        );
        assert_eq!(
            i64::from_le_bytes(producers[152..160].try_into().unwrap()),
            11
        );
        assert_eq!(
            std::fs::read(fixture.0.join("data/.preserved")).unwrap(),
            [9; 17]
        );
        // A second fresh runtime restores the published checkpoint and rolled inventory.
        check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| {
            let task_ctx = ctx.clone();
            async move {
                let work = async move {
                    let ctx = task_ctx;
                    let grants = qualification::issue(&ctx, &io, &owner, 42, 46, true).await?;
                    let receipt = io.root_directory(&root).map_err(error)?;
                    let root_dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let receipt = io
                        .open_descendant_directory(&root_dir, &["data"])
                        .map_err(error)?;
                    let dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let handle = AppendHandle::recover(
                        owner,
                        io,
                        &root_dir,
                        &["data"],
                        &dir,
                        RecoveryOrigin {
                            epoch: 7,
                            broker_time: 0,
                        },
                        grants,
                    )
                    .await
                    .map_err(error)?;
                    assert_eq!(
                        (
                            handle.frontiers().a,
                            handle.frontiers().c,
                            handle.frontiers().d,
                            handle.frontiers().source_generation,
                            handle.frontiers().group_sequence
                        ),
                        (12, 12, 12, 9, 5)
                    );
                    let read = handle
                        .readback(10)
                        .map_err(|e| error(("reopened read prepare", e)))?
                        .await
                        .map_err(|e| error(("reopened read", e)))?;
                    assert_eq!((read.base_offset, read.last_offset), (Some(9), Some(11)));
                    drop(read);
                    drop(handle);
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
    }
}

#[test]
fn recovered_actor_dropped_reply_and_pressure_retain_actual_accepted_sync() {
    use crate::resources::Count;
    let fixture = fixture("none");
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| {
        let task_ctx = ctx.clone();
        async move {
            let work = async move {
                let ctx = task_ctx;
                let (epoch, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let receipt = io.root_directory(&root).map_err(error)?;
                let root_dir = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                let receipt = io
                    .open_descendant_directory(&root_dir, &["data"])
                    .map_err(error)?;
                let dir = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                let binding = owner.binding().clone();
                let recovered = super::super::recovery::replay_and_resynchronize_stable(
                    owner,
                    io.clone(),
                    &root_dir,
                    &["data"],
                    &dir,
                    RecoveryOrigin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?
                .await
                .map_err(error)?;
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let handle = AppendHandle::start_recovered_sync_fixture(
                    recovered,
                    io.clone(),
                    epoch,
                    known,
                    5,
                    gate.try_clone().map_err(error)?,
                )
                .await
                .map_err(error)?;
                let proof = actor_native(&ctx, &handle, &batch("none", 7)).await?;
                let ticket = handle
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                gate.entered().await;
                let before = handle.frontiers();
                assert_eq!((before.a, before.c, before.d), (12, 9, 9));
                let budget = ctx.counts().budget(Count::FileJobs);
                let held = budget
                    .try_reserve(Capacity::new(0, budget.limit().items - budget.used().items))
                    .map_err(error)?;
                drop(ticket); // Caller cannot infer physical outcome from loss of interest.
                for _ in 0..4 {
                    yield_turn().await;
                }
                assert_eq!(handle.frontiers(), before);
                assert_eq!(io.snapshot().sync_active, 1);
                assert_eq!(budget.used().items, budget.limit().items);
                gate.release();
                let flushed = handle.flush().map_err(error)?.await.map_err(error)?;
                assert_eq!(
                    (flushed.a, flushed.c, flushed.d, flushed.group_sequence),
                    (12, 12, 12, 5)
                );
                drop(held);
                drop(handle);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
}

#[test]
fn recovered_custody_refuses_excluded_producer_authority_and_late_writer_pressure() {
    for mode in 0..5 {
        let pressure = mode == 1 || mode >= 3;
        let fixture = fixture("none");
        let original = std::fs::read(fixture.0.join("data/partition.state")).unwrap();
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
            let task_ctx = ctx.clone();
            async move {
                let work = async move {
                    let ctx = task_ctx;
                    let wrong = if mode == 2 {
                        let mut binding = owner.binding().clone();
                        binding.assignment = crate::identity::AssignmentGeneration::new(2).unwrap();
                        let mut routes =
                            crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
                        routes.insert(&ctx, binding.clone()).map_err(error)?;
                        let authority = crate::storage::AuthorityInput::new(
                            root.identity(),
                            intent.identity,
                            binding.assignment,
                            binding.config,
                            binding.epoch,
                            intent.catalog_revision,
                            1,
                            intent.operation,
                            crate::storage::AuthorityLifecycle::Preparing,
                        )
                        .map_err(error)?;
                        Some(
                            crate::storage::PartitionOwner::bind(
                                &ctx,
                                root.try_clone().map_err(error)?,
                                routes
                                    .claim_storage(&ctx, binding.partition)
                                    .map_err(error)?,
                                authority,
                                crate::storage::TopicLimits {
                                    native_bytes: 1048576,
                                    expanded_bytes: 16777216,
                                    records: 65536,
                                },
                            )
                            .map_err(error)?,
                        )
                    } else {
                        None
                    };
                    let (epoch, known) = qualification::issue(
                        &ctx,
                        &io,
                        wrong.as_ref().unwrap_or(&owner),
                        if pressure || mode == 2 { 42 } else { 43 },
                        46,
                        false,
                    )
                    .await?;
                    drop(wrong);
                    let receipt = io.root_directory(&root).map_err(error)?;
                    let root_dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let receipt = io
                        .open_descendant_directory(&root_dir, &["data"])
                        .map_err(error)?;
                    let dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    if mode == 4 {
                        let pool = ctx.memory().pool(Pool::Native);
                        let held = pool
                            .try_reserve(Capacity::new(pool.limit().bytes - pool.used().bytes, 0))
                            .map_err(error)?;
                        let result = AppendHandle::recover(
                            owner,
                            io,
                            &root_dir,
                            &["data"],
                            &dir,
                            RecoveryOrigin {
                                epoch: 7,
                                broker_time: 0,
                            },
                            (epoch, known),
                        )
                        .await;
                        assert!(
                            matches!(result, Err(AppendError::Pressure)),
                            "public early recovery must preserve Pressure: {:?}",
                            result.err()
                        );
                        drop(held);
                        return Ok(());
                    }
                    let recovered = super::super::recovery::replay_and_resynchronize_stable(
                        owner,
                        io.clone(),
                        &root_dir,
                        &["data"],
                        &dir,
                        RecoveryOrigin {
                            epoch: 7,
                            broker_time: 0,
                        },
                    )
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                    let pool = ctx.memory().pool(if mode == 3 {
                        Pool::Checkpoint
                    } else {
                        Pool::Native
                    });
                    let held = if pressure {
                        Some(
                            pool.try_reserve(Capacity::new(
                                pool.limit().bytes - pool.used().bytes,
                                0,
                            ))
                            .map_err(error)?,
                        )
                    } else {
                        None
                    };
                    let result = AppendHandle::start_recovered(recovered, io, epoch, known).await;
                    if mode == 2 {
                        assert!(matches!(
                            result,
                            Err(AppendError::Ownership(StorageError::Scope))
                        ));
                    } else if pressure {
                        let error = result.err().expect("pressure must refuse");
                        assert!(
                            matches!(
                                error,
                                AppendError::Pressure
                                    | AppendError::Reducer(ReducerError::Pressure)
                            ),
                            "{error:?}"
                        );
                    } else {
                        assert!(matches!(
                            result,
                            Err(AppendError::Ownership(StorageError::UnknownProducer))
                        ));
                    }
                    drop(held);
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
        assert_eq!(
            std::fs::read(fixture.0.join("data/partition.state")).unwrap(),
            original
        );
        assert_eq!(
            std::fs::metadata(fixture.0.join("data/segment-0000000000000006.log"))
                .unwrap()
                .len(),
            160
        );
    }
}

#[test]
fn recovered_actor_unknown_checkpoint_publication_stays_offline() {
    let fixture = fixture("none");
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| {
        let task_ctx = ctx.clone();
        async move {
            let work = async move {
                let ctx = task_ctx;
                let (epoch, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let receipt = io.root_directory(&root).map_err(error)?;
                let root_dir = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                let receipt = io
                    .open_descendant_directory(&root_dir, &["data"])
                    .map_err(error)?;
                let dir = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                let binding = owner.binding().clone();
                let recovered = super::super::recovery::replay_and_resynchronize_stable(
                    owner,
                    io.clone(),
                    &root_dir,
                    &["data"],
                    &dir,
                    RecoveryOrigin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?
                .await
                .map_err(error)?;
                let handle = AppendHandle::start_recovered_checkpoint_fixture(
                    recovered,
                    io.clone(),
                    epoch,
                    known,
                    super::checkpoint::PublicationFixture {
                        fault: Some((
                            2,
                            crate::io::publication::FixturePublicationFault::DirectorySync,
                        )),
                        pause: None,
                        after_burn: None,
                    },
                )
                .await
                .map_err(error)?;
                let proof = actor_native(&ctx, &handle, &batch("none", 7)).await?;
                let ticket = handle
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                let receipt = ticket.await.map_err(|e| error(e.error))?;
                assert_eq!((receipt.base_offset, receipt.last_offset), (9, 11));
                let before = handle.frontiers();
                assert!(matches!(
                    handle.checkpoint([70; 16]).map_err(error)?.await,
                    Err(AppendError::Offline)
                ));
                assert_eq!(handle.frontiers(), before);
                assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                drop(handle);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
}

#[test]
fn recovered_history_evicts_oldest_129th_group_without_changing_paid_backing() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let mut history = RecoveredHistory::prepare(&ctx).map_err(error)?;
        let paid = (
            history.groups.as_ptr(),
            history.groups.capacity(),
            history.credit.charge(),
        );
        for sequence in 1..=128 {
            history
                .seal(
                    1,
                    crate::codec::envelope::CommitSeal {
                        group_sequence: sequence,
                        previous_seal_end: 160,
                        first_frame_ordinal: 0,
                        data_frame_count: 1,
                        previous_c: 0,
                        next_c: 0,
                        seal_end: 296,
                        leader_epoch: 7,
                        rolling_group_crc: 0,
                    },
                )
                .map_err(error)?;
        }
        history
            .seal(
                1,
                crate::codec::envelope::CommitSeal {
                    group_sequence: 129,
                    previous_seal_end: 160,
                    first_frame_ordinal: 0,
                    data_frame_count: 1,
                    previous_c: 0,
                    next_c: 0,
                    seal_end: 296,
                    leader_epoch: 7,
                    rolling_group_crc: 0,
                },
            )
            .map_err(error)?;
        assert_eq!(history.groups.len(), 128);
        assert_eq!(history.groups[0].context.group_sequence, 2);
        assert_eq!(history.groups[127].context.group_sequence, 129);
        assert_eq!(
            (
                history.groups.as_ptr(),
                history.groups.capacity(),
                history.credit.charge()
            ),
            paid
        );
        drop(history);
        drop(owner);
        Ok(())
    });
}

#[test]
fn recovered_source_history_admission_pressure_is_retryable_before_launch() {
    let fixture = fixture("none");
    let original = std::fs::read(fixture.0.join("data/partition.state")).unwrap();
    check(&fixture.0, 1, 7, 1, |ctx, io, _, owner, _| {
        let task_ctx = ctx.clone();
        async move {
            let work = async move {
                let ctx = task_ctx;
                let mut init = crate::storage::replay_workspace::ReplayWorkspace::prepare(
                    &ctx,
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
                    yield_turn().await;
                }
                let mut workspace = init
                    .finish()
                    .map_err(|_| error("workspace initialization incomplete"))?;
                let mut reader = crate::storage::source_replay::SourceReplay::prepare(
                    &owner,
                    io,
                    &mut workspace,
                )
                .map_err(error)?;
                let pool = ctx.memory().pool(Pool::Native);
                let held = pool
                    .try_reserve(Capacity::new(pool.limit().bytes - pool.used().bytes, 0))
                    .map_err(error)?;
                assert!(matches!(
                    reader.capture_writer_history(),
                    Err(crate::storage::source_replay::ReplayError::Pressure(_))
                ));
                assert!(reader.take_writer_history().is_none());
                drop(held);
                reader.capture_writer_history().map_err(error)?;
                assert!(reader.take_writer_history().is_some());
                drop(reader);
                drop(workspace);
                drop(owner);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
    assert_eq!(
        std::fs::read(fixture.0.join("data/partition.state")).unwrap(),
        original
    );
    assert_eq!(
        std::fs::metadata(fixture.0.join("data/segment-0000000000000006.log"))
            .unwrap()
            .len(),
        160
    );
}
