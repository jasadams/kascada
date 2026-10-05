//! Actual positioned writes with controlled error fixtures, not power-loss proof.
use super::*;
use crate::{
    codec::envelope::PartitionCommand,
    cpu::{
        CpuFailure, CpuValue, CpuWork, FrameGroupContext, FrameGroupInput, ValidatedNative,
        framing::FrameInput,
    },
    storage::{
        PartitionOwner,
        creation::tests::{Fixture, check},
    },
};
use std::sync::{Arc, atomic::AtomicBool};
use std::time::{Duration, Instant};
const WAIT: Duration = Duration::from_secs(10);
pub(super) struct Pause {
    entered: Arc<AtomicBool>,
    released: Arc<AtomicBool>,
}
impl Pause {
    pub(super) async fn wait(self) {
        self.entered.store(true, Ordering::Release);
        let deadline = Instant::now() + WAIT;
        while !self.released.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
#[derive(Default)]
pub(super) struct Hooks {
    pub(super) first_write: Option<transfer_tests::Script>,
    pub(super) before_sync: Option<Pause>,
    pub(super) sync_error: Option<i32>,
    pub(super) sync_gate: Option<qualification::SyncGate>,
}
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
async fn file(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &RootLease,
    name: &str,
) -> Result<FileHandle, WorkerError> {
    let r = io.root_directory(root).map_err(error)?;
    let directory = r
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(r);
    let buffer =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), 160).map_err(error)?;
    let p = io
        .prepare_publication(
            &directory,
            &[],
            &format!(".{name}.tmp"),
            name,
            publication::PublicationPolicy::NewGeneration,
            buffer,
        )
        .map_err(|(_, e)| error(e))?;
    let r = p.execute();
    let result = r.wait().map_err(error)?.await.map_err(error)?;
    drop(r);
    let (file, directory, witness) = result.result.map_err(|e| error(e.error))?.into_parts();
    drop(directory);
    drop(witness);
    Ok(file)
}
async fn native(
    ctx: &ShardContext,
    owner: &PartitionOwner,
    bytes: &[u8],
) -> Result<ValidatedNative, WorkerError> {
    let mut buffer = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len() + 16)
        .map_err(error)?;
    buffer.as_mut_slice()[8..bytes.len() + 8].copy_from_slice(bytes);
    let mut source = buffer
        .try_share(ctx.memory().pool(Pool::Ingress))
        .map_err(|(_, e)| error(e))?;
    let mut attempts = 0;
    let r = loop {
        match owner.validate_native(source, 8..bytes.len() + 8) {
            Ok(r) => break r,
            Err((s, _, crate::storage::StorageError::Cpu(CpuFailure::Pressure)))
                if attempts < 4 =>
            {
                source = s;
                attempts += 1;
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            Err((_, _, e)) => return Err(error(e)),
        }
    };
    match r.await.into_value(ctx).map_err(error)? {
        CpuValue::Native(Ok(v)) => Ok(v),
        _ => Err(error("native")),
    }
}
async fn group(
    ctx: &ShardContext,
    owner: &PartitionOwner,
    bytes: &[u8],
    start: u64,
) -> Result<FramedGroup, WorkerError> {
    let proof = native(ctx, owner, bytes).await?;
    let summary = proof.summary();
    let command = PartitionCommand::ProducerActivity {
        producer_id: summary.producer_id(),
        epoch: summary.producer_epoch(),
        batch_base_offset: 0,
        batch_last_offset: summary.records() as i64 - 1,
        activity_revision: 1,
        assigned_broker_time_ms: 1010,
    };
    let mut entries = std::array::from_fn(|_| None);
    entries[0] = Some(FrameInput::Native {
        validated: proof,
        base_offset: 0,
        companion_effect: Some(0),
    });
    entries[1] = Some(FrameInput::Command {
        command,
        effect_index: Some(0),
    });
    let input = FrameGroupInput::prepare(
        ctx,
        owner.admit_storage(0).map_err(error)?,
        FrameGroupContext {
            group_sequence: 1,
            previous_seal_end: start,
            first_frame_ordinal: 0,
            previous_c: 0,
            next_c: 3,
            leader_epoch: 7,
        },
        entries,
    )
    .map_err(|(_, _, e)| error(e))?;
    let r = ctx
        .cpu()
        .submit(ctx, CpuWork::FrameGroup { input })
        .map_err(|(_, e)| error(e))?;
    match r.await.into_value(ctx).map_err(error)? {
        CpuValue::FramedGroup(Ok(g)) => Ok(g),
        _ => Err(error("framing")),
    }
}
fn image(group: &FramedGroup) -> Vec<u8> {
    (0..group.piece_count())
        .flat_map(|i| group.piece(i).unwrap().iter().copied())
        .collect()
}
const NONE: &[u8] = include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
const LZ4: &[u8] = include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch");
#[test]
fn none_and_lz4_write_exact_readonly_parts_and_seal_then_sync_without_new_admission() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        for (name, bytes) in [("none", NONE), ("lz4", LZ4)] {
            let file = file(&ctx, &io, &root, name).await?;
            let mut builder = io
                .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
                .map_err(|(_, e)| error(e))?;
            assert_eq!(builder.extent(), 104);
            assert_eq!(io.snapshot().sync_capacity, 2);
            assert_eq!(io.snapshot().sync_active, 0);
            let g = group(&ctx, &owner, bytes, 160).await?;
            let expected = image(&g);
            let source = g.piece(1).unwrap().as_ptr();
            builder.grow(g.image_len() as u64 - 104).map_err(error)?;
            let expected_identity = builder.identity().try_clone().map_err(error)?;
            let permit = builder.bind(g).map_err(|(_, _, e)| error(e))?;
            let pool = ctx.memory().pool(Pool::Native);
            let pressure = pool
                .try_reserve(Capacity::new(pool.limit().bytes - pool.used().bytes, 0))
                .map_err(error)?;
            let r = permit.execute();
            let done = r.wait().map_err(error)?.await.map_err(error)?;
            done.result.as_ref().map_err(error)?;
            assert_eq!(done.failed_stage, None);
            assert_eq!(done.bytes_completed, expected.len());
            assert_eq!(done.group.piece(1).unwrap().as_ptr(), source);
            assert_eq!(done.group.piece(1).unwrap(), &bytes[61..]);
            assert!(done.identity.matches(&expected_identity));
            drop(pressure);
            assert_eq!(
                &std::fs::read(root_path(&root, name)).map_err(error)?[160..],
                expected
            );
            drop(done);
            drop(r);
        }
        Ok(())
    });
}

fn root_path(root: &RootLease, name: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(format!("/proc/self/fd/{}/{}", root.descriptor().fd, name))
}
#[test]
fn extent_pressure_and_binding_refusal_preserve_inputs_before_mutation() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let file = file(&ctx, &io, &root, "refusal").await?;
        let mut builder = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        let g = group(&ctx, &owner, LZ4, 160).await?;
        let original = g.piece(1).unwrap().as_ptr();
        let rollback_before = io.local.used();
        let growth = builder
            .reserve_extent(g.image_len() as u64 - 104)
            .map_err(error)?;
        drop(growth);
        assert_eq!(io.local.used(), rollback_before);
        assert_eq!(builder.extent(), 104);
        let before = io.local.used();
        let pressure = io
            .local
            .try_reserve(Capacity::new(io.local.limit().bytes - before.bytes, 0))
            .map_err(error)?;
        assert!(matches!(
            builder.grow(g.image_len() as u64 - 104),
            Err(IoError::Admission(ReserveError::Exhausted))
        ));
        assert_eq!(builder.extent(), 104);
        drop(pressure);
        assert_eq!(io.local.used(), before);
        let (mut builder, g, _) = match builder.bind(g) {
            Err(e) => e,
            Ok(_) => panic!("incomplete extent"),
        };
        assert_eq!(g.piece(1).unwrap().as_ptr(), original);
        builder.grow(g.image_len() as u64 - 104).map_err(error)?;
        builder.binding.as_mut().unwrap().start = 161;
        let (mut builder, g, _) = match builder.bind(g) {
            Err(e) => e,
            Ok(_) => panic!("wrong start"),
        };
        assert_eq!(g.piece(1).unwrap().as_ptr(), original);
        assert_eq!(
            std::fs::metadata(root_path(&root, "refusal"))
                .map_err(error)?
                .len(),
            160
        );
        builder.binding.as_mut().unwrap().start = 160;
        let r = builder.bind(g).map_err(|(_, _, e)| error(e))?.execute();
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        done.result.as_ref().map_err(error)?;
        drop(done);
        drop(r);
        Ok(())
    });
}
#[test]
fn interrupted_short_prefix_and_unknown_error_retain_whole_group_and_exact_stage() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let file = file(&ctx, &io, &root, "partial").await?;
        let mut builder = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        let g = group(&ctx, &owner, LZ4, 160).await?;
        let expected = image(&g);
        let pointer = g.piece(1).unwrap().as_ptr();
        builder.grow(g.image_len() as u64 - 104).map_err(error)?;
        let (script, trace) = transfer_tests::Script::new(&[
            transfer_tests::Step::Error(libc::EINTR),
            transfer_tests::Step::Limit(2),
            transfer_tests::Step::Error(libc::EIO),
        ]);
        let r = builder
            .bind(g)
            .map_err(|(_, _, e)| error(e))?
            .execute_inner(Some(Hooks {
                first_write: Some(script),
                ..Default::default()
            }));
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(
            done.result.as_ref().unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
        assert_eq!(done.bytes_completed, 2);
        assert_eq!(
            done.failed_stage,
            Some(AppendPartsStage::Write { piece: 0 })
        );
        assert_eq!(done.group.piece(1).unwrap().as_ptr(), pointer);
        assert_eq!(image(&done.group), expected);
        let attempts = transfer_tests::observed(&trace);
        assert_eq!(
            attempts.iter().map(|a| a.offset).collect::<Vec<_>>(),
            [160, 160, 162]
        );
        assert_eq!(
            &std::fs::read(root_path(&root, "partial")).map_err(error)?[160..],
            &expected[..2]
        );
        drop(done);
        drop(r);
        Ok(())
    });
}
#[test]
fn actual_all_piece_writes_then_injected_sync_eintr_is_terminal_and_retains_image() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let file = file(&ctx, &io, &root, "sync-error").await?;
        let mut builder = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        let g = group(&ctx, &owner, NONE, 160).await?;
        let length = g.image_len();
        builder.grow(length as u64 - 104).map_err(error)?;
        let r = builder
            .bind(g)
            .map_err(|(_, _, e)| error(e))?
            .execute_inner(Some(Hooks {
                sync_error: Some(libc::EINTR),
                ..Default::default()
            }));
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(
            done.result.as_ref().unwrap_err().raw_os_error(),
            Some(libc::EINTR)
        );
        assert_eq!(done.bytes_completed, length);
        assert_eq!(done.failed_stage, Some(AppendPartsStage::Synchronization));
        assert_eq!(
            &std::fs::read(root_path(&root, "sync-error")).map_err(error)?[160..],
            image(&done.group)
        );
        drop(done);
        drop(r);
        Ok(())
    });
}
#[test]
fn abandoned_interest_retains_actual_job_and_shared_lane_until_sync_and_catalog_retire() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let file = file(&ctx, &io, &root, "detached").await?;
        let mut first = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        let collecting = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        assert_eq!(io.snapshot().sync_active, 0);
        let g = group(&ctx, &owner, LZ4, 160).await?;
        let total = g.image_len();
        first.grow(total as u64 - 104).map_err(error)?;
        let entered = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        let r = first
            .bind(g)
            .map_err(|(_, _, e)| error(e))?
            .execute_inner(Some(Hooks {
                before_sync: Some(Pause {
                    entered: entered.clone(),
                    released: released.clone(),
                }),
                ..Default::default()
            }));
        drop(r);
        let deadline = Instant::now() + WAIT;
        while !entered.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(io.snapshot().sync_active, 1);
        assert!(ctx.memory().pool(Pool::Ingress).used().bytes > 0);
        let catalog = io.sync(&file, false).map_err(error)?;
        assert!(io.snapshot().lane_queued > 0);
        assert_eq!(io.snapshot().sync_active, 1);
        drop(collecting);
        released.store(true, Ordering::Release);
        catalog
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(catalog);
        yield_continuation().await;
        assert_eq!(io.snapshot().sync_active, 0);
        assert_eq!(io.snapshot().sync_capacity, 2);
        assert_eq!(
            std::fs::metadata(root_path(&root, "detached"))
                .map_err(error)?
                .len(),
            160 + total as u64
        );
        Ok(())
    });
}
#[test]
fn distinct_canonical_scope_refuses_even_with_same_partition_root_epoch_and_file() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let file = file(&ctx, &io, &root, "foreign").await?;
        let mut builder = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes
            .insert(&ctx, owner.binding().clone())
            .map_err(error)?;
        let foreign = PartitionOwner::bind(
            &ctx,
            root.try_clone().map_err(error)?,
            routes
                .claim_storage(&ctx, owner.identity().partition)
                .map_err(error)?,
            owner.authority(),
            crate::storage::TopicLimits {
                native_bytes: 1048576,
                expanded_bytes: 16777216,
                records: 65536,
            },
        )
        .map_err(error)?;
        let g = group(&ctx, &foreign, LZ4, 160).await?;
        let pointer = g.piece(1).unwrap().as_ptr();
        builder.grow(g.image_len() as u64 - 104).map_err(error)?;
        let used = io.local.used();
        let (builder, g, _) = match builder.bind(g) {
            Err(e) => e,
            Ok(_) => panic!("foreign canonical scope"),
        };
        assert_eq!(g.piece(1).unwrap().as_ptr(), pointer);
        assert_eq!(io.local.used(), used);
        assert_eq!(
            std::fs::metadata(root_path(&root, "foreign"))
                .map_err(error)?
                .len(),
            160
        );
        drop(builder);
        drop(g);
        drop(foreign);
        drop(routes);
        Ok(())
    });
}

#[test]
fn accepted_bind_and_piece_sync_execute_in_actual_closing_with_all_pools_saturated() {
    use crate::{
        config::BrokerConfig,
        io::IoAdapter,
        runtime::Foundation,
        storage::{AuthorityInput, AuthorityLifecycle, TopicLimits, root::RootLease},
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    use std::time::Duration;
    let fixture = Fixture::new();
    let path = fixture.0.clone();
    let config = BrokerConfig::default().validate().unwrap();
    let mode = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    let workers = WorkerOptions {
        driver: mode,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (sender, path) = (sender.clone(), path.clone());
        async move {
            if ctx.shard() != 0 {
                ctx.stop()?.await;
                return Ok(());
            }
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let acquire = RootLease::acquire(&ctx, &io, &path).map_err(error)?;
            let root = acquire
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(acquire);
            let intent = crate::storage::creation::tests::definition();
            let binding = crate::routing::Binding {
                partition: intent.identity.partition,
                owner: ctx.token(),
                assignment: crate::identity::AssignmentGeneration::new(1).unwrap(),
                config: intent.config_revision,
                epoch: intent.creation_epoch,
            };
            let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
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
            let file = file(&ctx, &io, &root, "closing").await?;
            let mut builder = io
                .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
                .map_err(|(_, e)| error(e))?;
            let group = group(&ctx, &owner, LZ4, 160).await?;
            let source = group.piece(1).unwrap().as_ptr();
            let length = group.image_len();
            builder.grow(length as u64 - 104).map_err(error)?;
            let stop = ctx.stop()?;
            let mut pressure = [None, None];
            for (index, pool) in [Pool::Native, Pool::Validation].into_iter().enumerate() {
                let budget = ctx.memory().pool(pool);
                let used = budget.used();
                let limit = budget.limit();
                pressure[index] = Some(
                    budget
                        .try_reserve(Capacity::new(limit.bytes - used.bytes, 0))
                        .map_err(error)?,
                );
            }
            let jobs = ctx.counts().budget(Count::FileJobs);
            let jobs_pressure = jobs
                .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
                .map_err(error)?;
            sender.try_send(()).map_err(error)?;
            stop.await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            let r = builder.bind(group).map_err(|(_, _, e)| error(e))?.execute();
            let done = r.wait().map_err(error)?.await.map_err(error)?;
            done.result.as_ref().map_err(error)?;
            assert_eq!(done.bytes_completed, length);
            assert_eq!(done.failed_stage, None);
            assert_eq!(done.group.piece(1).unwrap().as_ptr(), source);
            drop(done);
            drop(r);
            drop(file);
            drop(jobs_pressure);
            drop(pressure);
            drop(owner);
            drop(routes);
            drop(root);
            drop(io);
            Ok(())
        }
    })
    .unwrap();
    receiver.recv_timeout(Duration::from_secs(10)).unwrap();
    foundation.close();
    let result = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(result.failure.is_none(), "{:?}", result.failure);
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
fn dropped_unbound_builder_cancels_parked_task_without_entering_fifo_or_mutating_file() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let file = file(&ctx, &io, &root, "unbound").await?;
        yield_continuation().await;
        let baseline = io.local.used();
        let builder = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        assert_eq!(io.snapshot().sync_active, 0);
        assert_eq!(io.snapshot().lane_queued, 0);
        yield_continuation().await;
        drop(builder);
        let deadline = Instant::now() + WAIT;
        while io.local.used() != baseline {
            assert!(Instant::now() < deadline);
            yield_continuation().await;
        }
        assert_eq!(io.snapshot().sync_active, 0);
        assert_eq!(io.snapshot().lane_queued, 0);
        assert_eq!(
            std::fs::metadata(root_path(&root, "unbound"))
                .map_err(error)?
                .len(),
            160
        );
        Ok(())
    });
}
#[test]
fn retired_binding_while_queued_returns_unchanged_group_with_zero_write_prefix() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let file = file(&ctx, &io, &root, "fenced").await?;
        let entered = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        let pause = Pause {
            entered: entered.clone(),
            released: released.clone(),
        };
        let blocker = io
            .prepare::<()>(io.reserve(0, false).map_err(error)?)
            .map_err(error)?;
        let blocker = io.start(blocker, async move { pause.wait().await });
        let mut builder = io
            .preclaim_append_parts(&file, &root, owner.admit_storage(0).map_err(error)?, 160)
            .map_err(|(_, e)| error(e))?;
        let g = group(&ctx, &owner, LZ4, 160).await?;
        let original = g.piece(1).unwrap().as_ptr();
        builder.grow(g.image_len() as u64 - 104).map_err(error)?;
        let mut r = builder.bind(g).map_err(|(_, _, e)| error(e))?.execute();
        let deadline = Instant::now() + WAIT;
        while !entered.load(Ordering::Acquire) || io.snapshot().lane_queued == 0 {
            assert!(Instant::now() < deadline);
            yield_continuation().await;
        }
        drop(owner);
        released.store(true, Ordering::Release);
        blocker.wait().map_err(error)?.await.map_err(error)?;
        drop(blocker);
        let done = poll_fn(|cx| r.poll_owned(cx)).await.map_err(error)?;
        assert_eq!(done.bytes_completed, 0);
        assert_eq!(done.failed_stage, Some(AppendPartsStage::Binding));
        assert_eq!(
            done.result.as_ref().unwrap_err().raw_os_error(),
            Some(libc::ESTALE)
        );
        assert_eq!(done.group.piece(1).unwrap().as_ptr(), original);
        assert_eq!(
            std::fs::metadata(root_path(&root, "fenced"))
                .map_err(error)?
                .len(),
            160
        );
        assert!(matches!(
            poll_fn(|cx| r.poll_owned(cx)).await,
            Err(IoError::Consumed)
        ));
        drop(done);
        drop(r);
        Ok(())
    });
}
