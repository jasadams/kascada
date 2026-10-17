//! Real accepted metadata custody, not a positioned syscall/kernel stall proof.
use super::*;
use crate::{
    config::BrokerConfig,
    disk::DiskClass,
    identity::{AssignmentGeneration, LeaderEpoch},
    resources::Count,
    routing::{Binding, Partitions},
    runtime::{Foundation, WorkerError},
    storage::{
        AuthorityInput, AuthorityLifecycle, TopicLimits,
        creation::tests::{Fixture, definition},
        root::RootLease,
    },
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    future::poll_fn,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(10);
const IMAGE: &[u8] = include_bytes!(
    "../../../tools/storage-fixtures/framing-scan/java-none-multiroll-segment-0000000000000001.log"
);
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
struct Release(Arc<(Mutex<bool>, Condvar)>);
impl Drop for Release {
    fn drop(&mut self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }
}
async fn settle(ctx: &ShardContext) -> std::result::Result<(), WorkerError> {
    let end = Instant::now() + WAIT;
    while ctx.snapshot().helpers.outstanding != 0 {
        assert!(Instant::now() < end);
        ctx.reap_bounded()?;
        turn().await;
    }
    for _ in 0..128 {
        ctx.reap_bounded()?;
        turn().await;
    }
    Ok(())
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Fence,
    Drop,
    Closing,
    Pressure,
}

fn exercise(case: Case) {
    let fixture = Fixture::new();
    // Independent host copy, no live actor inode reopened or ledger duplicated.
    std::fs::write(fixture.0.join("source"), &IMAGE[..SEGMENT_LEN]).unwrap();
    let helper_file = Arc::new(std::fs::File::open(fixture.0.join("source")).unwrap());
    let path = fixture.0.clone();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let worker_gate = gate.clone();
    let entered = Arc::new(AtomicBool::new(false));
    let helper_entered = entered.clone();
    let body_completed = Arc::new(AtomicBool::new(false));
    let helper_completed = body_completed.clone();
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
        let (path, gate, entered, retired, tx) = (
            path.clone(),
            worker_gate.clone(),
            helper_entered.clone(),
            helper_completed.clone(),
            tx.clone(),
        );
        let helper_file = helper_file.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let receipt = RootLease::acquire(&ctx, &io, &path).map_err(error)?;
            let root = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(receipt);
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
            let mut owner = PartitionOwner::bind(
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
            let receipt = io.open_at(&root, "source", false).map_err(error)?;
            let handle = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            let disk = ctx
                .disk()
                .try_preclaim_object(DiskClass::Log, SEGMENT_LEN as u64)
                .map_err(error)?
                .bind_file_identity(handle.identity().map_err(error)?)
                .retain();
            let stored = StoredFile::bound(handle, disk);
            let mut init = ReplayWorkspace::prepare(
                &ctx,
                crate::codec::state::Limits {
                    producers: 1,
                    epochs: 1,
                    ..Default::default()
                },
                7,
                0,
            )
            .map_err(error)?;
            while !init.step(128).map_err(error)? {
                turn().await;
            }
            let mut workspace = init.finish().ok().unwrap();
            let mut reader =
                SourceReplay::prepare(&owner, io.clone(), &mut workspace).map_err(error)?;
            reader
                .begin_source(
                    &stored,
                    InventoryEntry {
                        generation: 1,
                        base: 0,
                        status: 1,
                        terminal_c: -1,
                        terminal_group_sequence: 0,
                        terminal_seal_end: 0,
                    },
                )
                .map_err(error)?;
            let accepted = owner.admit_replay().map_err(error)?;
            assert!(accepted.same(&reader.scope));
            let closing_proof = if case == Case::Closing {
                let mut bytes =
                    include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch")
                        .to_vec();
                bytes[12..16].copy_from_slice(&7i32.to_be_bytes());
                let mut input =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), bytes.len())
                        .map_err(error)?;
                input.as_mut_slice().copy_from_slice(&bytes);
                let input = input
                    .try_share(ctx.memory().pool(Pool::Checkpoint))
                    .map_err(|(_, e)| error(e))?;
                let scope = accepted.for_replay_work(&ctx, bytes.len()).map_err(error)?;
                let receipt = ctx
                    .cpu()
                    .submit(
                        &ctx,
                        CpuWork::ValidateNative {
                            input,
                            range: 0..bytes.len(),
                            mode: crate::codec::native::NativeMode::Stored,
                            scope: Some(scope),
                        },
                    )
                    .map_err(|(_, e)| error(e))?;
                let CpuValue::Native(Ok(proof)) = receipt.await.into_value(&ctx).map_err(error)?
                else {
                    return Err(error("Closing Stored proof fixture"));
                };
                Some(proof)
            } else {
                None
            };
            settle(&ctx).await?;
            let mut retained_descriptors = None;
            if case == Case::Pressure {
                let budget = ctx.memory().pool(Pool::Native);
                let baseline = budget.used();
                let limit = budget.limit();
                let pressure = budget
                    .try_reserve(Capacity::new(
                        limit.bytes - baseline.bytes,
                        limit.items - baseline.items,
                    ))
                    .unwrap();
                let result = reader.next_boundary().map_err(error)?.await;
                assert!(matches!(
                    result,
                    Err(ReplayError::Io(IoError::Admission(_)))
                ));
                assert!(reader.workspace().is_err());
                assert!(reader.next_boundary().is_err());
                assert_eq!(ctx.snapshot().helpers.outstanding, 0);
                drop(pressure);
                settle(&ctx).await?;
                assert_eq!(
                    budget.used(),
                    baseline,
                    "failed admission refunds all temporary Native custody"
                );
                tx.try_send(()).map_err(error)?;
            } else {
                let held_gate = gate.clone();
                let observed_entered = entered.clone();
                let helper_fd_credit = ctx
                    .counts()
                    .budget(Count::FileDescriptors)
                    .try_reserve(Capacity::new(0, 1))
                    .map_err(error)?;
                let file = helper_file.try_clone().map_err(error)?;
                // Direct dispatch is a lifetime fixture, not a generic helper-tail
                // capacity claim. Its actual closure/lease bytes are precharged.
                let helper = move || {
                    file.sync_all().unwrap();
                    entered.store(true, Ordering::Release);
                    let mut released = held_gate.0.lock().unwrap();
                    while !*released {
                        released = held_gate.1.wait(released).unwrap();
                    }
                    drop(file);
                    drop(helper_fd_credit);
                    retired.store(true, Ordering::Release);
                };
                let credit = ctx
                    .memory()
                    .pool(Pool::Native)
                    .try_reserve(Capacity::new(
                        (size_of_val(&helper) + size_of::<Lease>()) as u64,
                        1,
                    ))
                    .map_err(error)?;
                ctx.file_helpers()
                    .dispatch(move || {
                        helper();
                        drop(credit);
                    })
                    .map_err(|_| error("held helper refused"))?;
                let end = Instant::now() + WAIT;
                while ctx.snapshot().helpers.running != 1
                    || !observed_entered.load(Ordering::Acquire)
                {
                    assert!(Instant::now() < end);
                    turn().await;
                }
                let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
                {
                    let mut future = std::pin::pin!(reader.next_boundary().map_err(error)?);
                    poll_fn(|cx| {
                        assert!(future.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    })
                    .await;
                    while ctx.snapshot().helpers.queued == 0 {
                        assert!(Instant::now() < end);
                        turn().await;
                    }
                    assert_eq!(ctx.snapshot().helpers.running, 1);
                    assert_eq!(ctx.snapshot().helpers.outstanding, 2);
                    if case == Case::Drop {
                        retained_descriptors =
                            Some(ctx.counts().budget(Count::FileDescriptors).used());
                    }
                    if case == Case::Fence {
                        owner.fence();
                        assert!(matches!(
                            accepted.validate_accepted(&ctx),
                            Err(CpuFailure::Closed)
                        ));
                        *gate.0.lock().unwrap() = true;
                        gate.1.notify_all();
                        assert!(matches!(
                            future.await,
                            Err(ReplayError::Cpu(CpuFailure::Closed))
                        ));
                        // The pinned future's borrow ends at its lexical scope below.
                        tx.try_send(()).map_err(error)?;
                    } else if case == Case::Closing {
                        tx.try_send(()).map_err(error)?;
                        ctx.stop()?.await;
                        assert!(ctx.is_closing());
                        // Exact route remains accepted; subsequent new read may refuse.
                        accepted.validate_accepted(&ctx).map_err(error)?;
                        assert!(accepted.validate(&ctx).is_err());
                        assert!(owner.admit_storage(0).is_err());
                        let proof = closing_proof.as_ref().unwrap();
                        let (input, range) = proof.source_pin().map_err(error)?;
                        proof.check_stored(&ctx, &accepted, &input).map_err(error)?;
                        let scope = accepted
                            .for_replay_work(&ctx, input.as_slice().len())
                            .map_err(error)?;
                        assert!(matches!(
                            ctx.cpu().submit(
                                &ctx,
                                CpuWork::ValidateNative {
                                    input,
                                    range,
                                    mode: crate::codec::native::NativeMode::Stored,
                                    scope: Some(scope)
                                }
                            ),
                            Err((_, CpuFailure::Closed))
                        ));
                        assert!(matches!(future.await, Err(ReplayError::Io(_))));
                    } else {
                        assert!(
                            ctx.counts().budget(Count::FileDescriptors).used().items
                                >= descriptors.items
                        );
                    }
                }
                if case == Case::Drop {
                    // Exiting the preceding lexical scope drops the actual
                    // pin! temporary, not merely a Pin<&mut Future> view.
                    assert!(
                        reader.workspace().is_err(),
                        "cancelled accepted reader quarantines its projection"
                    );
                    assert!(reader.next_boundary().is_err());
                }
            }
            drop(reader);
            drop(workspace);
            drop(stored);
            drop((accepted, owner, routes, root, io));
            if case == Case::Drop {
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used(),
                    retained_descriptors.unwrap(),
                    "metadata retains the original file/root after all requester custody is dropped"
                );
                assert_eq!(ctx.snapshot().helpers.outstanding, 2);
                tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    // Release before Foundation Drop can join, including assertion failures.
    let release = Release(gate);
    rx.recv_timeout(WAIT).unwrap();
    if case == Case::Drop {
        assert!(!body_completed.load(Ordering::Acquire));
        assert!(foundation.drain(Duration::from_millis(20)).is_err());
        assert!(
            foundation
                .counts()
                .budget(Count::FileDescriptors)
                .used()
                .items
                > 0
        );
        assert!(foundation.memory().pool(Pool::Native).used().items > 0);
    } else if case == Case::Closing {
        foundation.close();
    }
    drop(release);
    let report = foundation.drain(WAIT).unwrap();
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
        std::fs::read(fixture.0.join("source")).unwrap(),
        &IMAGE[..SEGMENT_LEN]
    );
}
#[test]
fn accepted_metadata_await_refuses_exact_scope_fence() {
    exercise(Case::Fence);
}
#[test]
fn dropped_reader_interest_retains_accepted_metadata_until_actual_join() {
    exercise(Case::Drop);
}
#[test]
fn closing_retains_accepted_scope_and_drains_metadata_before_new_read_refusal() {
    exercise(Case::Closing);
}
#[test]
fn full_native_pre_read_admission_refuses_sticky_and_refunds() {
    exercise(Case::Pressure);
}
