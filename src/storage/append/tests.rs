//! Core stage qualification with actual canonical files and actual fdatasync.
//! These tests drive the same private stages the actor owns; no Serving claim.
use super::*;
use crate::{
    buffer::OwnedBuffer,
    cpu::CpuValue,
    runtime::{ShardContext, WorkerError},
    storage::{
        PartitionOwner,
        authority::qualification as producer_authority,
        creation::CreationIntent,
        creation::{
            qualification as creation,
            tests::{Fixture, check},
        },
        root::RootLease,
    },
};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
struct ReleaseGate<'a>(&'a crate::io::append_parts::qualification::SyncGate);
impl Drop for ReleaseGate<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}
async fn retire_preparation_tasks(ctx: &ShardContext) -> Result<(), WorkerError> {
    let visits = (ctx.config().raw().limits.operations / ctx.config().raw().shards).div_ceil(8);
    for _ in 0..visits {
        ctx.reap_bounded()?;
        yield_turn().await;
    }
    Ok(())
}
pub(crate) struct TestControl {
    result: std::cell::RefCell<Option<Result<(), WorkerError>>>,
    waker: std::cell::RefCell<Option<std::task::Waker>>,
}
// The existing funded output reference also owns the fixture's terminal guard.
// A panicking work future cannot leave wait_test asleep without an outcome.
struct TestRetirement {
    output: crate::shared::LeasedArc<TestControl>,
    active: bool,
}
impl Drop for TestRetirement {
    fn drop(&mut self) {
        if self.active {
            *self.output.get().result.borrow_mut() = Some(Err(WorkerError(
                "qualification task retired without publishing a result".into(),
            )));
            if let Some(waker) = self.output.get().waker.borrow_mut().take() {
                waker.wake();
            }
        }
    }
}
pub(crate) fn launch_test(
    ctx: &ShardContext,
    work: impl std::future::Future<Output = Result<(), WorkerError>> + 'static,
) -> Result<crate::shared::LeasedArc<TestControl>, WorkerError> {
    let control = crate::shared::LeasedArc::try_new(
        ctx.memory().pool(Pool::Native),
        TestControl {
            result: std::cell::RefCell::new(None),
            waker: std::cell::RefCell::new(None),
        },
    )
    .map_err(|(_, e)| error(e))?;
    let output = control.try_clone().map_err(error)?;
    let mut retirement = TestRetirement {
        output,
        active: true,
    };
    // Fund both the original work allocation and the small launch wrapper before
    // pinning: passing the two-group qualification future inline duplicates its
    // debug-build stack storage through the generic task-launch boundary.
    let permit = ctx.reserve_task(size_of_val(&work) + 1024).map_err(error)?;
    let work = Box::pin(work);
    let future = async move {
        *retirement.output.get().result.borrow_mut() = Some(work.await);
        retirement.active = false;
        if let Some(w) = retirement.output.get().waker.borrow_mut().take() {
            w.wake();
        }
        Ok(())
    };
    assert!(size_of_val(&future) <= 1024);
    permit.launch(future).map_err(|(_, _, e)| error(e))?;
    Ok(control)
}
pub(crate) async fn wait_test(
    control: crate::shared::LeasedArc<TestControl>,
) -> Result<(), WorkerError> {
    poll_fn(|cx| {
        if let Some(result) = control.get().result.borrow_mut().take() {
            Poll::Ready(result)
        } else {
            *control.get().waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await
}
pub(crate) async fn prepared(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &RootLease,
    mut owner: PartitionOwner,
    intent: CreationIntent,
) -> Result<PreparedPartition, WorkerError> {
    let mut grant = creation::persist_and_issue(ctx, io, root, &owner, intent)
        .await
        .map_err(error)?;
    for attempt in 0..4 {
        let permit = owner
            .prepare_empty(grant, io)
            .map_err(|(_, _, e)| error(e))?;
        let r = permit.execute();
        let result = r.wait().map_err(error)?.await.map_err(error)?;
        drop(r);
        match result {
            Ok(p) => return Ok(p),
            Err(f) => match f.into_refusal() {
                Ok((o, g, _)) if attempt < 3 => {
                    owner = o;
                    grant = g;
                    compio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                Ok((_, _, e)) => return Err(error(e)),
                Err(f) => return Err(error(f.error)),
            },
        }
    }
    unreachable!()
}
pub(super) async fn native(core: &Core, bytes: &[u8]) -> Result<ValidatedNative, WorkerError> {
    let ctx = core.partition.owner().context();
    let mut input =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).map_err(error)?;
    input.as_mut_slice().copy_from_slice(bytes);
    let mut input = input
        .try_share(ctx.memory().pool(Pool::Ingress))
        .map_err(|(_, e)| error(e))?;
    for attempt in 0..4 {
        match core
            .partition
            .owner()
            .validate_native(input, 0..bytes.len())
        {
            Ok(r) => {
                return match r.await.into_value(ctx).map_err(error)? {
                    CpuValue::Native(Ok(n)) => Ok(n),
                    _ => Err(error("native proof")),
                };
            }
            Err((i, _, StorageError::Cpu(CpuFailure::Pressure))) if attempt < 3 => {
                input = i;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err((_, _, e)) => return Err(error(e)),
        }
    }
    unreachable!()
}
pub(super) async fn group(core: &Core) -> Result<Group, WorkerError> {
    for attempt in 0..4 {
        match core.group(None) {
            Ok(g) => return Ok(g),
            Err(AppendError::Pressure | AppendError::Cpu(CpuFailure::Pressure)) if attempt < 3 => {
                compio::time::sleep(std::time::Duration::from_millis(1)).await
            }
            Err(e) => return Err(error(e)),
        }
    }
    unreachable!()
}
pub(super) async fn sync(
    core: &mut Core,
    group: Group,
) -> Result<(PublishedGroup, AppendPartsCompletion), WorkerError> {
    let context = group.cpu.context();
    let frame_count = group.cpu.frame_count();
    let mut publish = PublishedGroup {
        source_generation: group.source_generation,
        committed_broker_time: group.committed_broker_time,
        context,
        effects: group.effects,
        effect_count: group.effect_count,
        epoch: group.epoch,
        batches: group.batches,
        frame_count,
        _credit: group._credit,
    };
    let ctx = core.partition.owner().context().clone();
    let framed = match group
        .cpu
        .freeze_and_dispatch(&ctx)
        .await
        .into_value(&ctx)
        .map_err(error)?
    {
        CpuValue::FramedGroup(Ok(g)) => g,
        other => {
            return Err(error(format!(
                "framing result: {}",
                matches!(other, CpuValue::Failed(_))
            )));
        }
    };
    let permit = group.io.bind(framed).map_err(|(_, _, e)| error(e))?;
    group
        .growth
        .merge(
            core.partition
                .inventory
                .row_mut(core.partition.writer.source)
                .unwrap()
                .stored_mut()
                .disk_mut(),
        )
        .map_err(|(_, e)| error(e))?;
    if let Some(e) = publish.epoch.as_mut() {
        e.mark_io_started();
    }
    let r = permit.execute();
    let done = r.wait().map_err(error)?.await.map_err(error)?;
    drop(r);
    done.result.as_ref().map_err(error)?;
    Ok((publish, done))
}
pub(super) fn record(
    core: &mut Core,
    mut p: PublishedGroup,
    done: AppendPartsCompletion,
) -> Result<(), WorkerError> {
    let record = core.publish(&mut p, &done).map_err(error)?;
    core.history.push(record);
    Ok(())
}

#[test]
fn canonical_epoch_gate_and_native_activity_publish_after_real_sync() {
    for (name, bytes) in [
        (
            "java-none",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
        ),
        (
            "java-lz4",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
        ),
    ] {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let (_, known) =
                        producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let mut core = Core::<CanonicalCustody>::prepare(partition, io, Some(known))
                        .await
                        .map_err(error)?;
                    let epoch = core.initial_epoch().map_err(error)?;
                    let (p, done) = sync(&mut core, epoch).await?;
                    assert_eq!(
                        (
                            core.frontiers.d,
                            core.frontiers.c,
                            core.epochs.current_epoch()
                        ),
                        (0, 0, None)
                    );
                    record(&mut core, p, done)?;
                    assert_eq!(
                        (
                            core.frontiers.source_position,
                            core.frontiers.group_sequence,
                            core.epochs.current_epoch()
                        ),
                        (320, 1, Some(7))
                    );
                    let proof = native(&core, bytes).await?;
                    let mut g = group(&core).await?;
                    let binding = core.partition.owner().binding().clone();
                    assert!(matches!(
                        core.admit(
                            &mut g,
                            proof,
                            &binding,
                            1234,
                            Instant::now() + std::time::Duration::from_secs(5)
                        )
                        .await
                        .map_err(|(_, e)| error(e))?,
                        Admission::New(_)
                    ));
                    assert_eq!(
                        (core.frontiers.a, core.frontiers.d, core.frontiers.c),
                        (3, 0, 0)
                    );
                    assert_eq!(core.committed_broker_time, intent.broker_time);
                    assert!(matches!(
                        core.checkpoint_boundary(),
                        Err(AppendError::NotReady)
                    ));
                    // Capture C before the physical sync/publication. Executing
                    // this linear plan later must keep the original empty view.
                    let empty = match core
                        .step_readback(core.begin_readback(0).map_err(error)?, 64)
                        .map_err(error)?
                    {
                        readback::ReadbackStep::Ready(selection) => {
                            core.plan_readback(selection).map_err(error)?
                        }
                        _ => return Err(error("empty C should require no history scan")),
                    };
                    assert!(matches!(core.begin_readback(1), Err(AppendError::Invalid)));
                    let (p, done) = sync(&mut core, g).await?;
                    assert_eq!(
                        (core.frontiers.a, core.frontiers.d, core.frontiers.c),
                        (3, 0, 0)
                    );
                    assert_eq!(core.producers.len(), 1);
                    record(&mut core, p, done)?;
                    assert_eq!(core.committed_broker_time, 1234);
                    let boundary = core.checkpoint_boundary().map_err(error)?;
                    assert_eq!(
                        (
                            boundary.c,
                            boundary.broker_time,
                            boundary.source.group_sequence
                        ),
                        (3, 1234, 2)
                    );
                    assert_eq!(
                        boundary.source.byte_position,
                        core.frontiers.source_position
                    );
                    let empty_receipt = empty.execute();
                    let empty = empty_receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    assert_eq!(
                        (empty.l, empty.c, empty.base_offset, empty.last_offset),
                        (0, 0, None, None)
                    );
                    assert!(empty.native().is_none());
                    drop(empty);
                    drop(empty_receipt);
                    for offset in 0..=3 {
                        let mut cursor = core.begin_readback(offset).map_err(error)?;
                        let selection = loop {
                            match core.step_readback(cursor, 1).map_err(error)? {
                                readback::ReadbackStep::Ready(selection) => break selection,
                                readback::ReadbackStep::Pending(next) => {
                                    cursor = next;
                                    yield_turn().await;
                                }
                            }
                        };
                        let receipt = core.plan_readback(selection).map_err(error)?.execute();
                        let read = receipt
                            .wait()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .map_err(error)?;
                        assert_eq!(
                            (read.l, read.c, read.leader_epoch, read.group_sequence),
                            (0, 3, 7, 2)
                        );
                        if offset == 3 {
                            assert_eq!((read.base_offset, read.last_offset), (None, None));
                            assert!(read.native().is_none());
                        } else {
                            assert_eq!((read.base_offset, read.last_offset), (Some(0), Some(2)));
                            let native = read.native().unwrap();
                            assert_eq!(&native[61..], &bytes[61..]);
                            assert_eq!(i64::from_be_bytes(native[..8].try_into().unwrap()), 0);
                            assert_eq!(i32::from_be_bytes(native[12..16].try_into().unwrap()), 7);
                        }
                        drop(read);
                        drop(receipt);
                    }
                    assert_eq!(
                        (core.frontiers.a, core.frontiers.d, core.frontiers.c),
                        (3, 3, 3)
                    );
                    let mut cursor = core.producers.begin_lookup(42).map_err(error)?;
                    let key = loop {
                        match core
                            .producers
                            .step_lookup(cursor, 128)
                            .map_err(|(_, e)| error(e))?
                        {
                            LookupStep::Found(k) => break k,
                            LookupStep::Pending(c) => {
                                cursor = c;
                                yield_turn().await;
                            }
                            _ => return Err(error("producer absent")),
                        }
                    };
                    let state = core
                        .producers
                        .get_mut(&key)
                        .map_err(error)?
                        .committed()
                        .unwrap();
                    assert_eq!(
                        (
                            state.epoch,
                            state.next_sequence,
                            state.last_broker_time,
                            state.activity_revision
                        ),
                        (2, 1, 1234, 1)
                    );
                    let duplicate = native(&core, bytes).await?;
                    let mut g = group(&core).await?;
                    assert!(matches!(
                        core.admit(
                            &mut g,
                            duplicate,
                            &binding,
                            9999,
                            Instant::now() + std::time::Duration::from_secs(5)
                        )
                        .await
                        .map_err(|(_, e)| error(e))?,
                        Admission::Duplicate {
                            duplicate: Duplicate::Committed(_),
                            ..
                        }
                    ));
                    assert_eq!(g.cpu.frame_count(), 0);
                    assert_eq!(core.broker_time, 1234);
                    assert_eq!(core.committed_broker_time, 1234);
                    assert_eq!(
                        core.producers
                            .get_mut(&key)
                            .map_err(error)?
                            .committed()
                            .unwrap()
                            .activity_revision,
                        1
                    );
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
        // Locate by exact fixed preparation final name after every owner/helper joins.
        let log = std::fs::read_dir(&fixture.0)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.is_dir())
            .unwrap()
            .join("segment-0000000000000001.log");
        let image = std::fs::read(&log).unwrap();
        assert_eq!(&image[320..324], b"KFR1");
        assert_eq!(&image[352 + 61..352 + bytes.len()], &bytes[61..]);
        if let Some(directory) = std::env::var_os("KASCADA_APPEND_EVIDENCE_DIR") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{name}.framed.log")), &image).unwrap();
            std::fs::write(
                directory.join(format!("{name}.framed.batch")),
                &image[352..352 + bytes.len()],
            )
            .unwrap();
        }
    }
}

#[test]
fn startup_pressure_returns_exact_prepared_files_and_known_authority_for_retry() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let identity = partition.disk[0]
                    .file_identity()
                    .unwrap()
                    .try_clone()
                    .map_err(error)?;
                let disk = ctx.disk().ordinary_used();
                let retained = partition.retained_capacity();
                let producer = ctx.memory().pool(Pool::Producer);
                let held = producer
                    .try_reserve(Capacity::new(
                        producer.limit().bytes - producer.used().bytes,
                        0,
                    ))
                    .unwrap();
                let failure =
                    match Core::<CanonicalCustody>::prepare(partition, io.clone(), Some(known))
                        .await
                    {
                        Err(failure) => failure,
                        Ok(_) => return Err(error("producer backing pressure ignored")),
                    };
                assert!(matches!(
                    failure.error,
                    AppendError::Reducer(ReducerError::Pressure)
                ));
                assert_eq!(
                    failure.partition.owner().phase(),
                    crate::storage::Phase::Nonserving
                );
                assert_eq!(failure.partition.retained_capacity(), retained);
                assert!(identity.matches(failure.partition.disk[0].file_identity().unwrap()));
                assert_eq!(ctx.disk().ordinary_used(), disk);
                failure
                    .known
                    .as_ref()
                    .unwrap()
                    .check(failure.partition.owner(), 42)
                    .map_err(error)?;
                drop(held);
                let (partition, known, _) = failure.into_parts();
                let core = Core::<CanonicalCustody>::prepare(partition, io, known)
                    .await
                    .map_err(error)?;
                assert_eq!(core.frontiers.source_position, 160);
                assert_eq!(core.frontiers.group_sequence, 0);
                assert_eq!(ctx.disk().ordinary_used(), disk);
                assert!(identity.matches(core.partition.writer_disk().file_identity().unwrap()));
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
    let log = std::fs::read_dir(&fixture.0)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("segment-0000000000000001.log");
    assert_eq!(std::fs::metadata(log).unwrap().len(), 160);
}

pub(super) async fn actor_native(
    ctx: &ShardContext,
    handle: &AppendHandle,
    bytes: &[u8],
) -> Result<ValidatedNative, WorkerError> {
    let mut input =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).map_err(error)?;
    input.as_mut_slice().copy_from_slice(bytes);
    actor_native_input(ctx, handle, input).await
}
pub(super) async fn actor_native_input(
    ctx: &ShardContext,
    handle: &AppendHandle,
    input: OwnedBuffer,
) -> Result<ValidatedNative, WorkerError> {
    let mut input = input
        .try_share(ctx.memory().pool(Pool::Ingress))
        .map_err(|(_, e)| error(e))?;
    for attempt in 0..4 {
        let length = input.as_slice().len();
        match handle.validate_native(input, 0..length) {
            Ok(r) => {
                return match r.await.into_value(ctx).map_err(error)? {
                    CpuValue::Native(Ok(n)) => Ok(n),
                    _ => Err(error("native proof")),
                };
            }
            Err((i, _, StorageError::Cpu(CpuFailure::Pressure))) if attempt < 3 => {
                input = i;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err((_, _, e)) => return Err(error(e)),
        }
    }
    unreachable!()
}

#[test]
fn real_librdkafka_native_batches_commit_without_a_producer_activity_command() {
    for (name, bytes) in [
        (
            "librdkafka-none",
            include_bytes!("../../../tools/codec-fixtures/vectors/librdkafka-none.batch")
                .as_slice(),
        ),
        (
            "librdkafka-lz4",
            include_bytes!("../../../tools/codec-fixtures/vectors/librdkafka-lz4.batch").as_slice(),
        ),
    ] {
        let fixture = Fixture::new();
        let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
        let output = observed.clone();
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
            let output = output.clone();
            async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let handle = AppendHandle::start(partition, io).await.map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    let proof = actor_native(&ctx, &handle, bytes).await?;
                    assert_eq!(proof.summary().producer_id(), -1);
                    let receipt = handle
                        .submit(
                            proof,
                            binding,
                            Instant::now() + std::time::Duration::from_secs(5),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|r| error(r.error))?;
                    assert_eq!(
                        (
                            receipt.base_offset,
                            receipt.last_offset,
                            receipt.group_sequence
                        ),
                        (0, 2, 2)
                    );
                    let read = handle.readback(1).map_err(error)?.await.map_err(error)?;
                    assert_eq!(
                        (read.c, read.base_offset, read.last_offset),
                        (3, Some(0), Some(2))
                    );
                    assert_eq!(&read.native().unwrap()[61..], &bytes[61..]);
                    *output.lock().unwrap() = Some(receipt);
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
        let log = std::fs::read_dir(&fixture.0)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.is_dir())
            .unwrap()
            .join("segment-0000000000000001.log");
        let image = std::fs::read(log).unwrap();
        let receipt = observed.lock().unwrap().take().unwrap();
        assert_eq!(image.len() as u64, receipt.seal_end);
        assert_eq!(image.len(), 320 + 32 + bytes.len() + 104);
        assert_eq!(u16::from_le_bytes(image[324..326].try_into().unwrap()), 1);
        let seal = 352 + bytes.len();
        assert_eq!(
            u16::from_le_bytes(image[seal + 4..seal + 6].try_into().unwrap()),
            3
        );
        assert_eq!(&image[413..352 + bytes.len()], &bytes[61..]);
        use sha2::Digest;
        assert_eq!(
            <[u8; 32]>::from(sha2::Sha256::digest(&image[320..])),
            receipt.image_sha256
        );
        if let Some(directory) = std::env::var_os("KASCADA_LIBRDKAFKA_APPEND_EVIDENCE_DIR") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{name}.framed.log")), &image).unwrap();
            std::fs::write(
                directory.join(format!("{name}.framed.batch")),
                &image[352..seal],
            )
            .unwrap();
        }
    }
}

#[test]
fn two_partition_owners_share_fifo_io_without_bypassing_an_older_ready_group() {
    let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice();
    let second_bytes =
        include_bytes!("../../../tools/codec-fixtures/vectors/boundaries/native-limit.batch")
            .as_slice();
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let second_root = root.try_clone().map_err(error)?;
                retire_preparation_tasks(&ctx).await?;
                let mut second_intent = intent;
                second_intent.identity.partition = crate::identity::PartitionId::new(
                    intent.identity.partition.cluster(),
                    intent.identity.partition.topic(),
                    1,
                )
                .map_err(error)?;
                second_intent.operation = [6; 16];
                let mut second_binding = binding.clone();
                second_binding.partition = second_intent.identity.partition;
                let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
                routes.insert(&ctx, second_binding.clone()).map_err(error)?;
                let authority = crate::storage::AuthorityInput::new(
                    second_root.identity(),
                    second_intent.identity,
                    second_binding.assignment,
                    second_binding.config,
                    second_binding.epoch,
                    second_intent.catalog_revision,
                    1,
                    second_intent.operation,
                    crate::storage::AuthorityLifecycle::Preparing,
                )
                .map_err(error)?;
                let second_owner = PartitionOwner::bind(
                    &ctx,
                    second_root.try_clone().map_err(error)?,
                    routes
                        .claim_storage(&ctx, second_binding.partition)
                        .map_err(error)?,
                    authority,
                    crate::storage::TopicLimits {
                        native_bytes: 1_048_576,
                        expanded_bytes: 16_777_216,
                        records: 65_536,
                    },
                )
                .map_err(error)?;
                let second_partition =
                    prepared(&ctx, &io, &second_root, second_owner, second_intent).await?;
                retire_preparation_tasks(&ctx).await?;
                let first_gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let second_gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let _release_first = ReleaseGate(&first_gate);
                let _release_second = ReleaseGate(&second_gate);
                let first = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    2,
                    first_gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                first.ready().await.map_err(error)?;
                let second = AppendHandle::start_sync_fixture(
                    second_partition,
                    io.clone(),
                    None,
                    2,
                    second_gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                second.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &first, bytes).await?;
                let first_ticket = first
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                first_gate.entered().await;
                let proof = actor_native(&ctx, &second, second_bytes).await?;
                let second_ticket = second
                    .submit(
                        proof,
                        second_binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                let deadline = Instant::now() + std::time::Duration::from_secs(5);
                while io.snapshot().lane_queued == 0 {
                    assert!(Instant::now() < deadline);
                    yield_turn().await;
                }
                let mut next =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                        .map_err(error)?;
                next.as_mut_slice().copy_from_slice(bytes);
                next.as_mut_slice()[53..57].copy_from_slice(&1i32.to_be_bytes());
                let crc = crc32c::crc32c(&next.as_slice()[21..]);
                next.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                let proof = actor_native_input(&ctx, &first, next).await?;
                let mut next_ticket = first
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                while first.frontiers().a != 6 {
                    let status = std::future::Future::poll(
                        std::pin::Pin::new(&mut next_ticket),
                        &mut std::task::Context::from_waker(std::task::Waker::noop()),
                    );
                    match status {
                        Poll::Pending => {}
                        Poll::Ready(Ok(result)) => panic!(
                            "two_partition_owners_share_fifo_io_without_bypassing_an_older_ready_group: next_ticket terminal before A6: success {result:?}, frontiers={:?}",
                            first.frontiers()
                        ),
                        Poll::Ready(Err(rejection)) => panic!(
                            "two_partition_owners_share_fifo_io_without_bypassing_an_older_ready_group: next_ticket terminal before A6: error {:?}, original_native_returned={}, frontiers={:?}",
                            rejection.error,
                            rejection.native.is_some(),
                            first.frontiers()
                        ),
                    }
                    assert!(Instant::now() < deadline);
                    yield_turn().await;
                }
                compio::time::sleep(std::time::Duration::from_millis(3)).await;
                assert_eq!(
                    (
                        first.frontiers().c,
                        second.frontiers().c,
                        second.frontiers().a
                    ),
                    (0, 0, 1)
                );
                first_gate.release();
                first_ticket.await.map_err(|r| error(r.error))?;
                second_gate.entered().await;
                while io.snapshot().lane_queued == 0 {
                    assert!(Instant::now() < deadline);
                    yield_turn().await;
                }
                assert_eq!((first.frontiers().c, second.frontiers().c), (3, 0));
                assert_eq!(io.snapshot().lane_running, 1);
                assert_eq!(io.snapshot().sync_active, 1);
                second_gate.release();
                let committed_second = second_ticket.await.map_err(|r| error(r.error))?;
                let committed_next = next_ticket.await.map_err(|r| error(r.error))?;
                assert_eq!(
                    (
                        committed_second.base_offset,
                        committed_second.last_offset,
                        committed_second.group_sequence
                    ),
                    (0, 0, 2)
                );
                assert_eq!(
                    (
                        committed_next.base_offset,
                        committed_next.last_offset,
                        committed_next.group_sequence
                    ),
                    (3, 5, 3)
                );
                assert_eq!((first.frontiers().c, second.frontiers().c), (6, 1));
                assert_eq!(io.snapshot().lane_running_high_water, 1);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn authority_loss_after_actual_sync_keeps_group_unpublished_and_refuses_reuse() {
    let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice();
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let mut core = Core::<CanonicalCustody>::prepare(partition, io, Some(known))
                    .await
                    .map_err(error)?;
                let epoch = core.initial_epoch().map_err(error)?;
                let (p, done) = sync(&mut core, epoch).await?;
                record(&mut core, p, done)?;
                let proof = native(&core, bytes).await?;
                let retry = native(&core, bytes).await?;
                let retry_pointer = retry.source().as_ptr();
                let binding = core.partition.owner().binding().clone();
                let mut group = group(&core).await?;
                assert!(matches!(
                    core.admit(
                        &mut group,
                        proof,
                        &binding,
                        1234,
                        Instant::now() + std::time::Duration::from_secs(5)
                    )
                    .await
                    .map_err(|(_, e)| error(e))?,
                    Admission::New(_)
                ));
                let (mut pending, completed) = sync(&mut core, group).await?;
                assert!(completed.result.is_ok());
                assert_eq!(completed.bytes_completed, completed.group.image_len());
                core.partition.owner_mut().fence();
                assert!(core.publish(&mut pending, &completed).is_err());
                assert_eq!(
                    (
                        core.frontiers.a,
                        core.frontiers.d,
                        core.frontiers.c,
                        core.history.len()
                    ),
                    (3, 0, 0, 1)
                );
                assert_eq!(pending.effect_count, 1);
                assert!(pending.effects[0].is_some());
                let (retry, _) = match core.begin_admission(
                    retry,
                    binding,
                    1235,
                    Instant::now() + std::time::Duration::from_secs(5),
                    None,
                ) {
                    Err(rejected) => rejected,
                    Ok(_) => return Err(error("fenced owner accepted retry")),
                };
                assert_eq!(retry.source().as_ptr(), retry_pointer);
                drop(retry);
                drop(pending);
                drop(completed);
                // Activated canonical custody has no restoration conversion.
                // The uncertain image remains charged beyond its committed anchor.
                assert!(
                    core.partition.writer_disk().charge().bytes
                        > core.partition.committed.byte_position
                );
                assert_eq!(
                    core.partition.owner().phase(),
                    crate::storage::Phase::Offline
                );
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn actor_preaccept_refusals_return_exact_native_source_without_assignment() {
    let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice();
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_known(partition, io, known)
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let pointer = proof.source().as_ptr();
                let (proof, rejected) = match handle.submit(proof, binding.clone(), Instant::now())
                {
                    Err(rejected) => rejected,
                    Ok(_) => return Err(error("expired native admitted")),
                };
                assert!(matches!(rejected, AppendError::Expired));
                assert_eq!(proof.source().as_ptr(), pointer);
                assert_eq!(proof.source(), bytes);
                let mut foreign = binding.clone();
                foreign.config = crate::identity::ConfigVersion::new(2).unwrap();
                let (proof, _) = match handle.submit(
                    proof,
                    foreign,
                    Instant::now() + std::time::Duration::from_secs(5),
                ) {
                    Err(rejected) => rejected,
                    Ok(_) => return Err(error("foreign configuration admitted")),
                };
                assert_eq!(proof.source().as_ptr(), pointer);
                assert_eq!(proof.source(), bytes);
                drop(proof);
                let mut unknown =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                        .map_err(error)?;
                unknown.as_mut_slice().copy_from_slice(bytes);
                unknown.as_mut_slice()[43..51].copy_from_slice(&100i64.to_be_bytes());
                let crc = crc32c::crc32c(&unknown.as_slice()[21..]);
                unknown.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                let proof = actor_native_input(&ctx, &handle, unknown).await?;
                let pointer = proof.source().as_ptr();
                let rejected = handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .expect_err("unknown producer authority cannot succeed");
                assert!(matches!(
                    rejected.error,
                    AppendError::Ownership(StorageError::UnknownProducer)
                ));
                let proof = rejected.native.expect("unaccepted source returned");
                assert_eq!(proof.source().as_ptr(), pointer);
                assert_eq!(proof.summary().producer_id(), 100);
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().d,
                        handle.frontiers().c,
                        handle.frontiers().source_position
                    ),
                    (0, 0, 0, 320)
                );
                drop(proof);
                // A later authorized send still succeeds through the canonical path.
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let receipt = handle
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                assert_eq!((receipt.base_offset, receipt.last_offset), (0, 2));
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn actual_closing_drains_preaccepted_sync_under_full_native_and_file_job_pressure() {
    let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice();
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            // The bounded tracked qualification task keeps accepted work alive when
            // this root factory returns and check() actually closes the Foundation.
            let task_ctx = ctx.clone();
            let gate =
                crate::io::append_parts::qualification::SyncGate::prepare(&ctx).map_err(error)?;
            let observer = gate.try_clone().map_err(error)?;
            let actor_gate = gate.try_clone().map_err(error)?;
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    2,
                    actor_gate,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let ticket = handle
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                let deadline = Instant::now() + std::time::Duration::from_secs(5);
                while !gate.is_entered() {
                    assert!(Instant::now() < deadline);
                    yield_turn().await;
                }
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 0));
                let native = ctx.memory().pool(Pool::Native);
                let held_native = native
                    .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                    .map_err(error)?;
                let jobs = ctx.counts().budget(crate::resources::Count::FileJobs);
                let held_jobs = jobs
                    .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
                    .map_err(error)?;
                ctx.stop()?.await;
                assert!(ctx.is_closing());
                assert!(ctx.validate(&ctx.token()).is_err());
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 0));
                gate.release();
                let receipt = ticket.await.map_err(|r| error(r.error))?;
                assert_eq!((receipt.base_offset, receipt.last_offset), (0, 2));
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().d,
                        handle.frontiers().c
                    ),
                    (3, 3, 3)
                );
                assert!(matches!(handle.flush(), Err(AppendError::Closed)));
                drop(held_jobs);
                drop(held_native);
                Ok(())
            };
            ctx.reserve_task(size_of_val(&work))
                .map_err(error)?
                .launch(work)
                .map_err(|(_, _, e)| error(e))?;
            observer.entered().await;
            Ok(())
        },
    );
}

#[test]
fn held_sync_keeps_pending_duplicates_and_next_group_ordered_after_interest_loss() {
    let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice();
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let _release = ReleaseGate(&gate);
                let actor_gate = gate.try_clone().map_err(error)?;
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    2,
                    actor_gate,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let mut first = handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                gate.entered().await;
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().d,
                        handle.frontiers().c
                    ),
                    (3, 0, 0)
                );
                assert_eq!(io.snapshot().sync_active, 1);
                assert!(
                    std::future::Future::poll(
                        std::pin::Pin::new(&mut first),
                        &mut std::task::Context::from_waker(std::task::Waker::noop())
                    )
                    .is_pending()
                );
                drop(first);
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let mut duplicate = handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                let mut next =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                        .map_err(error)?;
                next.as_mut_slice().copy_from_slice(bytes);
                next.as_mut_slice()[53..57].copy_from_slice(&1i32.to_be_bytes());
                let crc = crc32c::crc32c(&next.as_slice()[21..]);
                next.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                let proof = actor_native_input(&ctx, &handle, next).await?;
                let mut second = handle
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                let deadline = Instant::now() + std::time::Duration::from_secs(5);
                while handle.frontiers().a != 6 {
                    let status = std::future::Future::poll(
                        std::pin::Pin::new(&mut second),
                        &mut std::task::Context::from_waker(std::task::Waker::noop()),
                    );
                    match status {
                        Poll::Pending => {}
                        Poll::Ready(Ok(result)) => panic!(
                            "held_sync_keeps_pending_duplicates_and_next_group_ordered_after_interest_loss: second terminal before A6: success {result:?}, frontiers={:?}",
                            handle.frontiers()
                        ),
                        Poll::Ready(Err(rejection)) => panic!(
                            "held_sync_keeps_pending_duplicates_and_next_group_ordered_after_interest_loss: second terminal before A6: error {:?}, original_native_returned={}, frontiers={:?}",
                            rejection.error,
                            rejection.native.is_some(),
                            handle.frontiers()
                        ),
                    }
                    assert!(Instant::now() < deadline);
                    yield_turn().await;
                }
                let mut flush = handle.flush().map_err(error)?;
                compio::time::sleep(std::time::Duration::from_millis(3)).await;
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().d,
                        handle.frontiers().c
                    ),
                    (6, 0, 0)
                );
                let duplicate_status = std::future::Future::poll(
                    std::pin::Pin::new(&mut duplicate),
                    &mut std::task::Context::from_waker(std::task::Waker::noop()),
                );
                match duplicate_status {
                    Poll::Pending => {}
                    Poll::Ready(Ok(result)) => panic!(
                        "duplicate must remain pending before held sync release: success {result:?}"
                    ),
                    Poll::Ready(Err(rejection)) => panic!(
                        "duplicate must remain pending before held sync release: error {:?}, original_native_returned={}",
                        rejection.error,
                        rejection.native.is_some()
                    ),
                }
                let second_status = std::future::Future::poll(
                    std::pin::Pin::new(&mut second),
                    &mut std::task::Context::from_waker(std::task::Waker::noop()),
                );
                match second_status {
                    Poll::Pending => {}
                    Poll::Ready(Ok(result)) => panic!(
                        "second must remain pending before held sync release: success {result:?}"
                    ),
                    Poll::Ready(Err(rejection)) => panic!(
                        "second must remain pending before held sync release: error {:?}, original_native_returned={}",
                        rejection.error,
                        rejection.native.is_some()
                    ),
                }
                let flush_status = std::future::Future::poll(
                    std::pin::Pin::new(&mut flush),
                    &mut std::task::Context::from_waker(std::task::Waker::noop()),
                );
                assert!(
                    flush_status.is_pending(),
                    "flush must remain pending before held sync release: {flush_status:?}"
                );
                let empty = handle.readback(0).map_err(error)?.await.map_err(error)?;
                assert_eq!(empty.c, 0);
                assert!(empty.native().is_none());
                drop(empty);
                gate.release();
                let duplicate = duplicate.await.map_err(|r| error(r.error))?;
                let second = second.await.map_err(|r| error(r.error))?;
                assert_eq!(
                    (
                        duplicate.base_offset,
                        duplicate.last_offset,
                        duplicate.group_sequence
                    ),
                    (0, 2, 2)
                );
                assert_eq!(
                    (
                        second.base_offset,
                        second.last_offset,
                        second.group_sequence
                    ),
                    (3, 5, 3)
                );
                let frontiers = flush.await.map_err(error)?;
                assert_eq!(
                    (
                        frontiers.a,
                        frontiers.d,
                        frontiers.c,
                        frontiers.group_sequence
                    ),
                    (6, 6, 6, 3)
                );
                let read = handle.readback(4).map_err(error)?.await.map_err(error)?;
                assert_eq!(
                    (read.base_offset, read.last_offset, read.c),
                    (Some(3), Some(5), 6)
                );
                assert_eq!(&read.native().unwrap()[61..], &bytes[61..]);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn actor_readback_uses_committed_native_bytes_and_fences_actual_corruption() {
    for (bytes, damage_header) in [
        (
            include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
            false,
        ),
        (
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
            false,
        ),
        (
            include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
            true,
        ),
        (
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
            true,
        ),
    ] {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let (_, known) =
                        producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    // Qualification-only canonical pin for actual media damage.
                    // It is never exposed by the production append handle.
                    let file = partition.files[0].try_clone().map_err(error)?;
                    let handle = AppendHandle::start_known(partition, io.clone(), known)
                        .await
                        .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    let empty = handle.readback(0).map_err(error)?.await.map_err(error)?;
                    assert_eq!((empty.l, empty.c), (0, 0));
                    assert!(empty.native().is_none());
                    drop(empty);
                    let proof = actor_native(&ctx, &handle, bytes).await?;
                    handle
                        .submit(
                            proof,
                            binding,
                            Instant::now() + std::time::Duration::from_secs(5),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|r| error(r.error))?;
                    let read = handle.readback(1).map_err(error)?.await.map_err(error)?;
                    assert_eq!(
                        (read.l, read.c, read.base_offset, read.last_offset),
                        (0, 3, Some(0), Some(2))
                    );
                    assert_eq!(&read.native().unwrap()[61..], &bytes[61..]);
                    drop(read);
                    let response = ctx.memory().pool(Pool::Response);
                    let held = response
                        .try_reserve(Capacity::new(
                            response.limit().bytes - response.used().bytes,
                            0,
                        ))
                        .map_err(error)?;
                    let refused = handle
                        .position(PositionQuery::Timestamp(1001))
                        .map_err(error)?
                        .await;
                    assert!(matches!(refused, Err(AppendError::Pressure)));
                    assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 3));
                    drop(held);
                    drop(
                        handle
                            .position(PositionQuery::Timestamp(1001))
                            .map_err(error)?,
                    );
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    let position = handle
                        .position(PositionQuery::Timestamp(1001))
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(
                        position.position.unwrap(),
                        CommittedPosition {
                            offset: 2,
                            timestamp: 1010,
                            epoch: 7
                        }
                    );
                    drop(position);
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    // Flip one real stored payload byte through canonical positioned
                    // IO; successful media reads must still fail Stored validation.
                    let mut damaged = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 1)
                        .map_err(error)?;
                    let index = if damage_header { 0 } else { bytes.len() - 1 };
                    damaged.as_mut_slice()[0] = bytes[index] ^ 1;
                    let write = io
                        .write_at(&file, damaged, 352 + index as u64)
                        .map_err(|(_, e)| error(e))?;
                    let completed = write.wait().map_err(error)?.await.map_err(error)?;
                    completed.result.map_err(error)?;
                    assert_eq!(completed.bytes_completed, 1);
                    drop(completed.buffer);
                    drop(write);
                    assert!(matches!(
                        handle
                            .position(PositionQuery::Timestamp(1001))
                            .map_err(error)?
                            .await,
                        Err(AppendError::Damage)
                    ));
                    assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 3));
                    assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
    }
}
#[test]
fn actor_receipts_bind_actual_canonical_sync_and_committed_retry() {
    for (name, bytes) in [
        (
            "java-none",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
        ),
        (
            "java-lz4",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
        ),
    ] {
        let fixture = Fixture::new();
        let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
        let output = observed.clone();
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
            let output = output.clone();
            async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let (_, known) =
                        producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let handle = AppendHandle::start_known(partition, io.clone(), known)
                        .await
                        .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    assert_eq!(
                        (
                            handle.frontiers().c,
                            handle.frontiers().group_sequence,
                            handle.frontiers().source_position
                        ),
                        (0, 1, 320)
                    );
                    let proof = actor_native(&ctx, &handle, bytes).await?;
                    let ticket = handle
                        .submit(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(5),
                        )
                        .map_err(|(_, e)| error(e))?;
                    let committed = ticket.await.map_err(|r| error(r.error))?;
                    assert_eq!(
                        (
                            committed.base_offset,
                            committed.last_offset,
                            committed.group_sequence,
                            committed.leader_epoch
                        ),
                        (0, 2, 2, 7)
                    );
                    assert_eq!(
                        (
                            handle.frontiers().a,
                            handle.frontiers().c,
                            handle.frontiers().d
                        ),
                        (3, 3, 3)
                    );
                    let proof = actor_native(&ctx, &handle, bytes).await?;
                    let duplicate = handle
                        .submit(
                            proof,
                            binding,
                            Instant::now() + std::time::Duration::from_secs(5),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|r| error(r.error))?;
                    assert_eq!(duplicate, committed);
                    let flush = handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!((flush.c, flush.group_sequence), (3, 2));
                    assert_eq!(io.snapshot().sync_active, 0);
                    *output.lock().unwrap() = Some(committed);
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
        let log = std::fs::read_dir(&fixture.0)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.is_dir())
            .unwrap()
            .join("segment-0000000000000001.log");
        let image = std::fs::read(&log).unwrap();
        let committed = observed.lock().unwrap().unwrap();
        assert_eq!(committed.seal_end, image.len() as u64);
        use sha2::Digest;
        assert_eq!(
            committed.image_sha256,
            <[u8; 32]>::from(sha2::Sha256::digest(&image[320..]))
        );
        assert_eq!(&image[352 + 61..352 + bytes.len()], &bytes[61..]);
        if let Some(directory) = std::env::var_os("KASCADA_ACTOR_EVIDENCE_DIR") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{name}.framed.log")), &image).unwrap();
            std::fs::write(
                directory.join(format!("{name}.framed.batch")),
                &image[352..352 + bytes.len()],
            )
            .unwrap();
        }
    }
}

#[test]
fn actual_qualification_task_panic_wakes_fixture_waiter_and_retires_on_joins() {
    use crate::{
        config::BrokerConfig,
        resources::Count,
        runtime::Foundation,
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    let config = BrokerConfig {
        shards: 1,
        ..BrokerConfig::default()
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
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let tx = tx.clone();
        async move {
            let source =
                OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 4096).map_err(error)?;
            let control = launch_test(&ctx, async move {
                let _source = source;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
                panic!("actual qualification work panic before publishing result");
            })?;
            let result = wait_test(control).await;
            assert!(result.as_ref().is_err_and(
                |e| e.to_string() == "qualification task retired without publishing a result"
            ));
            tx.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let notified = rx.recv_timeout(std::time::Duration::from_secs(10));
    let report = foundation
        .drain(std::time::Duration::from_secs(10))
        .unwrap();
    assert!(
        report
            .failure
            .as_ref()
            .is_some_and(|e| e.to_string().contains("local task panicked")),
        "{:?}",
        report.failure
    );
    notified.unwrap();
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
fn actual_pending_duplicate_bypasses_unused_append_plan_under_full_file_jobs() {
    use crate::resources::Count;
    let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice();
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let _release = ReleaseGate(&gate);
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    2,
                    gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let first = handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                gate.entered().await;
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let budget = ctx.counts().budget(Count::FileJobs);
                let available = budget.limit().items - budget.used().items;
                assert!(available > 0);
                let held = budget
                    .try_reserve(Capacity::new(0, available))
                    .map_err(error)?;
                assert_eq!(budget.used().items, budget.limit().items);
                let before = handle.frontiers();
                let mut duplicate = handle
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                compio::time::sleep(std::time::Duration::from_millis(3)).await;
                let status = std::future::Future::poll(
                    std::pin::Pin::new(&mut duplicate),
                    &mut std::task::Context::from_waker(std::task::Waker::noop()),
                );
                match status {
                    Poll::Pending => {}
                    Poll::Ready(Ok(result)) => {
                        panic!("duplicate succeeded before actual held sync: {result:?}")
                    }
                    Poll::Ready(Err(rejection)) => panic!(
                        "duplicate demanded unused append plan: {:?}, original_native_returned={}",
                        rejection.error,
                        rejection.native.is_some()
                    ),
                }
                assert_eq!(handle.frontiers(), before);
                assert_eq!((before.a, before.d, before.c), (3, 0, 0));
                assert_eq!(io.snapshot().sync_active, 1);
                assert_eq!(budget.used().items, budget.limit().items);
                gate.release();
                let original = first.await.map_err(|r| error(r.error))?;
                // Keep all spare FileJobs unavailable through duplicate recognition
                // and its exact committed receipt; no third validation is required.
                let duplicate = duplicate.await.map_err(|r| error(r.error))?;
                assert_eq!(
                    (
                        original.base_offset,
                        original.last_offset,
                        original.group_sequence
                    ),
                    (0, 2, 2)
                );
                assert_eq!(
                    (
                        duplicate.base_offset,
                        duplicate.last_offset,
                        duplicate.group_sequence
                    ),
                    (0, 2, 2)
                );
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().d,
                        handle.frontiers().c
                    ),
                    (3, 3, 3)
                );
                drop(held);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn canonical_initial_phase_refusal_restores_actual_original_custody_before_dispatch() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let partition = prepared(&ctx, &io, &root, owner, intent).await?;
            let evidence = *partition.evidence();
            let original = [
                partition.files[0].identity().map_err(error)?,
                partition.files[1].identity().map_err(error)?,
                partition.files[2].identity().map_err(error)?,
            ];
            let disk = ctx.disk().ordinary_used();
            let (mut core, permit) = Core::<PreparedPartition>::prepare(partition, io, None)
                .await
                .map_err(error)?;
            let initial = core.initial_epoch().map_err(error)?;
            let core = match core.into_initial(permit) {
                Ok(core) => core,
                Err((_, _, e)) => return Err(error(e)),
            };
            // This is the exact unpolled startup phase held by ActorTask. There is
            // no Core<InitialInventory> IO-driving implementation or descriptor view.
            let failure =
                driver::start_failure(core.restore(), Some(initial), AppendError::Pressure);
            assert_eq!(*failure.partition.evidence(), evidence);
            assert_eq!(
                failure.partition.owner().phase(),
                crate::storage::Phase::Nonserving
            );
            for (index, expected) in original.iter().enumerate() {
                assert!(failure.partition.files[index].matches_identity(expected));
                assert!(expected.matches(failure.partition.disk[index].file_identity().unwrap()));
            }
            assert_eq!(failure.partition.retained_capacity(), Capacity::new(724, 3));
            assert_eq!(ctx.disk().ordinary_used(), disk);
            drop(original);
            drop(failure);
            retire_preparation_tasks(&ctx).await?;
            Ok(())
        },
    );
}

#[test]
fn producer_lifecycle_expiry_pressure_and_real_sync_preserve_committed_custody() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let mut core = Core::<CanonicalCustody>::prepare(partition, io, Some(known))
                    .await
                    .map_err(error)?;
                let epoch = core.initial_epoch().map_err(error)?;
                let (p, done) = sync(&mut core, epoch).await?;
                record(&mut core, p, done)?;
                let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                let proof = native(&core, bytes).await?;
                let mut g = group(&core).await?;
                let binding = core.partition.owner().binding().clone();
                core.admit(
                    &mut g,
                    proof,
                    &binding,
                    1000,
                    Instant::now() + std::time::Duration::from_secs(5),
                )
                .await
                .map_err(|(_, e)| error(e))?;
                let (p, done) = sync(&mut core, g).await?;
                record(&mut core, p, done)?;
                let time = 1000 + ctx.config().raw().topic.producer_expiration_ms as i64;
                let mut next = 40;
                let (key, state) = core
                    .producers
                    .scan_expiry(&mut next, time, 1)
                    .map_err(error)?
                    .unwrap();
                let pool = ctx.memory().pool(Pool::Native);
                let held = pool
                    .try_reserve(Capacity::new(pool.limit().bytes - pool.used().bytes, 0))
                    .map_err(error)?;
                assert!(matches!(
                    core.expiry_group(key, state, time),
                    Err(AppendError::Pressure)
                ));
                drop(held);
                next = 40;
                let (key, state) = core
                    .producers
                    .scan_expiry(&mut next, time, 1)
                    .map_err(error)?
                    .unwrap();
                assert_eq!(core.producers.get_mut(&key).map_err(error)?.pending(), 0);
                let retained = key.try_clone(&ctx).map_err(error)?;
                let g = core.expiry_group(key, state, time).map_err(error)?;
                assert_eq!(
                    core.producers
                        .get_mut(&retained)
                        .map_err(error)?
                        .committed(),
                    Some(state)
                );
                assert!(matches!(
                    core.producers.remove_expired(&retained),
                    Err(ReducerError::Busy)
                ));
                let (p, done) = sync(&mut core, g).await?;
                // Real durable bytes still cannot mutate the owner before its terminal
                // is applied; caller interest is not the commitment boundary.
                assert_eq!(core.producers.len(), 1);
                assert_eq!(
                    core.producers
                        .get_mut(&retained)
                        .map_err(error)?
                        .committed(),
                    Some(state)
                );
                record(&mut core, p, done)?;
                assert_eq!(core.producers.len(), 0);
                assert!(matches!(
                    core.producers.get_mut(&retained),
                    Err(ReducerError::Stale)
                ));
                assert_eq!((core.frontiers.c, core.committed_broker_time), (3, time));
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn producer_lifecycle_270_committed_expiries_cross_descriptor_history_limit() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 312, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let mut core = Core::<CanonicalCustody>::prepare(partition, io, Some(known))
                    .await
                    .map_err(error)?;
                let epoch = core.initial_epoch().map_err(error)?;
                let (p, done) = sync(&mut core, epoch).await?;
                record(&mut core, p, done)?;
                let mut bytes =
                    *include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                let idle = ctx.config().raw().topic.producer_expiration_ms as i64;
                for n in 0..270 {
                    // Core stages do not run the actor's bounded task reaper.
                    retire_preparation_tasks(&ctx).await?;
                    bytes[43..51].copy_from_slice(&(42i64 + n).to_be_bytes());
                    let crc = crc32c::crc32c(&bytes[21..]);
                    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
                    let time = 1000 + n * (idle + 1);
                    let proof = native(&core, &bytes).await?;
                    let mut g = group(&core).await?;
                    let binding = core.partition.owner().binding().clone();
                    core.admit(
                        &mut g,
                        proof,
                        &binding,
                        time,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .await
                    .map_err(|(_, e)| error(e))?;
                    let (p, done) = sync(&mut core, g).await?;
                    record(&mut core, p, done)?;
                    let mut next = 0;
                    let (key, state) = loop {
                        if let Some(candidate) = core
                            .producers
                            .scan_expiry(&mut next, time + idle, idle as u64)
                            .map_err(error)?
                        {
                            break candidate;
                        }
                        assert!(next < core.producers.capture_slot_capacity());
                        yield_turn().await;
                    };
                    assert_eq!(key.producer_id(), 42 + n);
                    let g = core.expiry_group(key, state, time + idle).map_err(error)?;
                    let (p, done) = sync(&mut core, g).await?;
                    record(&mut core, p, done)?;
                    assert_eq!(core.producers.len(), 0);
                    assert_eq!(core.frontiers.c, (n + 1) * 3);
                }
                assert_eq!(core.frontiers.group_sequence, 541);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn producer_lifecycle_expiry_and_native_admission_progress_without_pipeline_idle() {
    let fixture = Fixture::new();
    let mut config = crate::config::BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    config.topic.producer_expiration_ms = 100;
    crate::storage::creation::tests::check_with_config(
        &fixture.0,
        1,
        7,
        1,
        config,
        |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 0, 100, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let _release = ReleaseGate(&gate);
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io,
                    Some(known),
                    3,
                    gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let batch = |pid: i64, sequence: i32| {
                    let mut bytes =
                        *include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                    bytes[43..51].copy_from_slice(&pid.to_be_bytes());
                    bytes[53..57].copy_from_slice(&sequence.to_be_bytes());
                    let crc = crc32c::crc32c(&bytes[21..]);
                    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
                    bytes
                };
                let bytes = batch(0, 0);
                let proof = actor_native(&ctx, &handle, &bytes).await?;
                let original = handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                assert_eq!(original.group_sequence, 2);
                // Hold the predecessor's real sync while the next accepted group
                // collects. Expiry must get a turn even though that pipeline has
                // no fully idle gap and further native work stays queued.
                let proof = actor_native(&ctx, &handle, &batch(1, 0)).await?;
                let predecessor = handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                gate.entered().await;
                let proof = actor_native(&ctx, &handle, &batch(1, 3)).await?;
                let successor = handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?;
                let deadline = Instant::now() + std::time::Duration::from_secs(5);
                while handle.frontiers().a != 9 {
                    assert!(Instant::now() < deadline, "successor was not collected");
                    yield_turn().await;
                }
                compio::time::sleep(std::time::Duration::from_millis(150)).await;
                let mut queued = Vec::new();
                for pid in 2..10 {
                    let proof = actor_native(&ctx, &handle, &batch(pid, 0)).await?;
                    queued.push(
                        handle
                            .submit(
                                proof,
                                binding.clone(),
                                Instant::now() + std::time::Duration::from_secs(5),
                            )
                            .map_err(|(_, e)| error(e))?,
                    );
                }
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (9, 3));
                gate.release();
                assert_eq!(
                    predecessor
                        .await
                        .map_err(|r| error(r.error))?
                        .group_sequence,
                    3
                );
                assert_eq!(
                    successor.await.map_err(|r| error(r.error))?.group_sequence,
                    4
                );
                let mut receipts = Vec::new();
                for request in queued {
                    receipts.push(request.await.map_err(|r| error(r.error))?);
                }
                // Row0 is the first scan cell: its canonical expiry must commit
                // as group5 before the first queued native joins group6. The
                // old idle-only scheduler instead accepts that native as group5.
                assert_eq!(receipts[0].group_sequence, 6);
                // PID1 is also idle after its successor commits. A second
                // expiry quantum must follow the first native turn, then yield
                // again: expiry5/native6/expiry7/native8.
                assert_eq!(receipts[1].group_sequence, 8);
                for (n, receipt) in receipts.iter().enumerate() {
                    assert_eq!(receipt.base_offset, 9 + n as i64 * 3);
                    assert!(receipt.group_sequence >= 6);
                }
                assert_eq!(handle.frontiers().c, 33, "native work must also progress");
                // The original native bytes now append anew, independently
                // proving row0 was removed rather than only a control counter.
                let proof = actor_native(&ctx, &handle, &bytes).await?;
                let retried = handle
                    .submit(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                assert_eq!(retried.base_offset, 33);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}
