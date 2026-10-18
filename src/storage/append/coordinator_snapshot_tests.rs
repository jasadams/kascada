//! Canonical internal snapshot fault/admission qualification. Hooks only pause or
//! fail actual existing operations; no snapshot/reducer/publication substitute.
use super::{
    coordinator_tests::{native, qualified},
    tests::{launch_test, prepared, wait_test},
    *,
};
use crate::io::publication::{FixturePublicationFault as Fault, FixturePublicationGate as Gate};
use crate::{
    runtime::{ShardContext, WorkerError},
    storage::creation::tests::{Fixture, check},
};
use std::time::Duration;
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
async fn bounded<T>(
    future: impl std::future::Future<Output = T>,
    phase: &str,
) -> Result<T, WorkerError> {
    use std::{future::poll_fn, task::Poll};
    let mut future = std::pin::pin!(future);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(result) = poll_fn(|cx| {
            Poll::Ready(match future.as_mut().poll(cx) {
                Poll::Ready(value) => Some(value),
                Poll::Pending => None,
            })
        })
        .await
        {
            return Ok(result);
        }
        if Instant::now() >= deadline {
            return Err(error(format!("deadline in {phase}")));
        }
        yield_turn().await;
    }
}
async fn gate_before<T>(
    gate: &Gate,
    future: &mut (impl std::future::Future<Output = Result<T, AppendError>> + Unpin),
    phase: &str,
) -> Result<(), WorkerError> {
    use std::{future::poll_fn, pin::Pin, task::Poll};
    let deadline = Instant::now() + Duration::from_secs(5);
    while !gate.entered() {
        if let Some(result) = poll_fn(|cx| {
            Poll::Ready(match Pin::new(&mut *future).poll(cx) {
                Poll::Ready(value) => Some(value),
                Poll::Pending => None,
            })
        })
        .await
        {
            return Err(error(format!(
                "{phase} completed before gate: {:?}",
                result.err()
            )));
        }
        if Instant::now() >= deadline {
            return Err(error(format!("gate deadline in {phase}")));
        }
        yield_turn().await;
    }
    Ok(())
}
// prepared() persists one independently encoded creation intent at the root.
// It is catalog authority only; it remains physically charged across snapshots.
struct FixtureLedger {
    steady_items: u64,
    catalog_bytes: u64,
}
impl FixtureLedger {
    fn capture(ctx: &ShardContext) -> Self {
        let catalog_bytes = ctx.disk().category_used(crate::disk::DiskClass::Catalog);
        assert_eq!(
            catalog_bytes,
            crate::storage::creation::qualification::LENGTH as u64
        );
        let steady_items = ctx.disk().ordinary_used().items;
        let catalog_intents = 1;
        let required_metadata = 2; // partition.state and required checkpoint
        let sources = 1;
        assert_eq!(steady_items, catalog_intents + required_metadata + sources);
        Self {
            steady_items,
            catalog_bytes,
        }
    }
    fn check_catalog(&self, ctx: &ShardContext) {
        assert_eq!(
            ctx.disk().category_used(crate::disk::DiskClass::Catalog),
            self.catalog_bytes
        );
    }
}
fn fixture_intent(path: &std::path::Path) {
    let bytes = std::fs::read(path.join(crate::storage::creation::qualification::NAME)).unwrap();
    assert_eq!(bytes.len(), crate::storage::creation::qualification::LENGTH);
}
struct Release(Gate);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

fn publication_failure(stage: usize, fault: Fault) {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_checkpoint_fixture(
                    partition,
                    io,
                    None,
                    checkpoint::PublicationFixture {
                        fault: Some((stage, fault)),
                        pause: None,
                        after_burn: None,
                    },
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof =
                    qualified(&ctx, &handle, &native("coordinator-standalone-vector")).await?;
                handle
                    .submit_coordinator(proof, binding, Instant::now() + Duration::from_secs(30))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let expected = old.fixture_observation();
                let disk = ctx.disk().ordinary_used();
                metadata_chain::fixture_failure_observed();
                assert!(matches!(
                    bounded(
                        handle.checkpoint([81; 16]).map_err(error)?,
                        "injected publication"
                    )
                    .await?,
                    Err(AppendError::Offline)
                ));
                use crate::io::publication::PublicationStage;
                let expected_stage = match fault {
                    Fault::Write => PublicationStage::Write,
                    Fault::FileSync => PublicationStage::FileSynchronization,
                    Fault::Rename => PublicationStage::Rename,
                    Fault::DirectorySync => PublicationStage::DirectorySynchronization,
                    Fault::AncestorSync => unreachable!(),
                };
                assert_eq!(
                    metadata_chain::fixture_failure_observed(),
                    Some((stage, expected_stage, libc::EIO)),
                    "fault must execute at its exact selected operation, not fail earlier"
                );
                assert_eq!(handle.frontiers().c, 1);
                assert_eq!(old.fixture_observation(), expected);
                assert!(
                    ctx.disk().ordinary_used().bytes >= disk.bytes,
                    "uncertain publication refunded required bytes"
                );
                assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                drop((old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
    let dir = fixture
        .0
        .join("topic-02020202020202020202020202020202-partition-0000000000");
    assert!(dir.join("segment-0000000000000001.log").exists());
    assert!(
        dir.join("checkpoint-0000000000000002").exists(),
        "unknown snapshot outcome granted reclaim authority"
    );
}
macro_rules! fault_test {
    ($name:ident, $stage:expr, $fault:ident) => {
        #[test]
        fn $name() {
            publication_failure($stage, Fault::$fault);
        }
    };
}
fault_test!(
    internal_snapshot_burn_write_unknown_retains_authority,
    0,
    Write
);
fault_test!(
    internal_snapshot_burn_fsync_unknown_retains_authority,
    0,
    FileSync
);
fault_test!(
    internal_snapshot_burn_rename_unknown_retains_authority,
    0,
    Rename
);
fault_test!(
    internal_snapshot_burn_dirsync_unknown_retains_authority,
    0,
    DirectorySync
);
fault_test!(
    internal_snapshot_checkpoint_write_unknown_retains_authority,
    1,
    Write
);
fault_test!(
    internal_snapshot_checkpoint_fsync_unknown_retains_authority,
    1,
    FileSync
);
fault_test!(
    internal_snapshot_checkpoint_rename_unknown_retains_authority,
    1,
    Rename
);
fault_test!(
    internal_snapshot_checkpoint_dirsync_unknown_retains_authority,
    1,
    DirectorySync
);
fault_test!(
    internal_snapshot_final_write_unknown_retains_authority,
    2,
    Write
);
fault_test!(
    internal_snapshot_final_fsync_unknown_retains_authority,
    2,
    FileSync
);
fault_test!(
    internal_snapshot_final_rename_unknown_retains_authority,
    2,
    Rename
);
fault_test!(
    internal_snapshot_final_dirsync_unknown_retains_authority,
    2,
    DirectorySync
);

#[test]
fn internal_snapshot_capture_allocation_pressure_releases_and_retries_without_namespace_change() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io).await.map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof =
                    qualified(&ctx, &handle, &native("coordinator-standalone-vector")).await?;
                handle
                    .submit_coordinator(proof, binding, Instant::now() + Duration::from_secs(30))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let expected = old.fixture_observation();
                let disk = ctx.disk().ordinary_used();
                let gate = Gate::new();
                let _release = Release(gate.clone());
                handle.pause_source(driver::SourceBoundary::CheckpointCapture, gate.clone());
                let mut ticket = handle.checkpoint([82; 16]).map_err(error)?;
                gate_before(&gate, &mut ticket, "capture admission").await?;
                let budget = ctx.memory().pool(Pool::Checkpoint);
                let hold = budget
                    .try_reserve(crate::resources::Capacity::new(
                        budget.limit().bytes - budget.used().bytes,
                        0,
                    ))
                    .map_err(error)?;
                gate.release();
                assert!(matches!(ticket.await, Err(AppendError::Pressure)));
                assert_eq!(ctx.disk().ordinary_used(), disk);
                assert_eq!(handle.frontiers().c, 1);
                assert_eq!(
                    handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .fixture_observation(),
                    expected
                );
                drop(hold);
                let checkpoint = handle
                    .checkpoint([82; 16])
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!((checkpoint.generation, checkpoint.c), (3, 1));
                drop((old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}

#[derive(Clone, Copy)]
enum Pressure {
    Helpers,
    Descriptors,
    Checkpoint,
}
fn prepublication_pressure(kind: Pressure) {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io).await.map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof =
                    qualified(&ctx, &handle, &native("coordinator-standalone-vector")).await?;
                handle
                    .submit_coordinator(proof, binding, Instant::now() + Duration::from_secs(30))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let expected = old.fixture_observation();
                let disk = ctx.disk().ordinary_used();
                let hold = match kind {
                    Pressure::Checkpoint => {
                        let budget = ctx.memory().pool(Pool::Checkpoint);
                        budget.try_reserve(crate::resources::Capacity::new(
                            budget.limit().bytes - budget.used().bytes,
                            0,
                        ))
                    }
                    Pressure::Helpers | Pressure::Descriptors => {
                        let count = match kind {
                            Pressure::Helpers => crate::resources::Count::FileJobs,
                            _ => crate::resources::Count::FileDescriptors,
                        };
                        let budget = ctx.counts().budget(count);
                        budget.try_reserve(crate::resources::Capacity::new(
                            0,
                            budget.limit().items - budget.used().items,
                        ))
                    }
                }
                .map_err(error)?;
                let refusal = handle.checkpoint([83; 16]).map_err(error)?.await;
                assert!(
                    refusal.as_ref().is_err_and(|error| matches!(
                        error,
                        AppendError::Pressure
                            | AppendError::Cpu(crate::cpu::CpuFailure::Pressure)
                            | AppendError::Io(crate::io::IoError::Admission(
                                crate::resources::ReserveError::Exhausted
                            ))
                    )),
                    "{refusal:?}"
                );
                assert_eq!(ctx.disk().ordinary_used(), disk);
                assert_eq!(handle.frontiers().c, 1);
                assert_eq!(old.fixture_observation(), expected);
                drop(hold);
                let done = handle
                    .checkpoint([83; 16])
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!((done.generation, done.c), (3, 1));
                assert_eq!(
                    handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .version(),
                    1
                );
                drop((old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
#[test]
fn internal_snapshot_helper_admission_pressure_is_reversible() {
    prepublication_pressure(Pressure::Helpers);
}
#[test]
fn internal_snapshot_descriptor_admission_pressure_is_reversible() {
    prepublication_pressure(Pressure::Descriptors);
}
#[test]
fn internal_snapshot_checkpoint_credit_pressure_is_reversible() {
    prepublication_pressure(Pressure::Checkpoint);
}

fn accepted_outcome(detached: bool, closing: bool) {
    use crate::io::publication::FixturePublicationBoundary as Boundary;
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = Gate::new();
                let _release = Release(gate.clone());
                let handle = AppendHandle::start_checkpoint_fixture(
                    partition,
                    io,
                    None,
                    checkpoint::PublicationFixture {
                        fault: None,
                        pause: Some((2, Boundary::DirectorySync, gate.clone())),
                        after_burn: None,
                    },
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let ledger = FixtureLedger::capture(&ctx);
                let proof =
                    qualified(&ctx, &handle, &native("coordinator-standalone-vector")).await?;
                handle
                    .submit_coordinator(proof, binding, Instant::now() + Duration::from_secs(30))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let old_sources = old.fixture_source_allocations();
                let old_observation = old.fixture_observation();
                let mut ticket = handle.checkpoint([84; 16]).map_err(error)?;
                gate_before(&gate, &mut ticket, "accepted publication").await?;
                use std::{future::Future, pin::Pin, task::Poll};
                std::future::poll_fn(|cx| {
                    assert!(
                        Pin::new(&mut ticket).poll(cx).is_pending(),
                        "checkpoint escaped final namespace barrier"
                    );
                    Poll::Ready(())
                })
                .await;
                let native = ctx.memory().pool(Pool::Native);
                let held_native = native
                    .try_reserve(crate::resources::Capacity::new(
                        native.limit().bytes - native.used().bytes,
                        0,
                    ))
                    .map_err(error)?;
                let jobs = ctx.counts().budget(crate::resources::Count::FileJobs);
                let held_jobs = jobs
                    .try_reserve(crate::resources::Capacity::new(
                        0,
                        jobs.limit().items - jobs.used().items,
                    ))
                    .map_err(error)?;
                if closing {
                    handle.fixture_stop();
                }
                let ticket = if detached {
                    drop(ticket);
                    None
                } else {
                    Some(ticket)
                };
                gate.release();
                if let Some(ticket) = ticket {
                    let cp = bounded(ticket, "checkpoint completion")
                        .await?
                        .map_err(error)?;
                    assert_eq!((cp.generation, cp.c), (3, 1));
                }
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    let installed = if closing {
                        handle.fixture_retired()
                    } else {
                        handle
                            .coordinator_state()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .fixture_source_allocations()
                            != old_sources
                    };
                    if installed
                        && ctx.disk().ordinary_used().items == ledger.steady_items
                        && ctx.disk().category_used(crate::disk::DiskClass::Temporary) == 0
                    {
                        break;
                    }
                    if Instant::now() >= deadline {
                        return Err(error(
                            "accepted snapshot failed to finish/refund under pressure",
                        ));
                    }
                    yield_turn().await;
                }
                assert_eq!(old.fixture_observation(), old_observation);
                ledger.check_catalog(&ctx);
                drop((held_jobs, held_native, old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
    fixture_intent(&fixture.0);
    let dir = fixture
        .0
        .join("topic-02020202020202020202020202020202-partition-0000000000");
    assert!(dir.join("checkpoint-0000000000000003").exists());
    assert!(!dir.join("checkpoint-0000000000000002").exists());
    assert!(dir.join("segment-0000000000000001.log").exists());
}
#[test]
fn internal_snapshot_lost_reply_finishes_accepted_root_and_reclaim_under_pressure() {
    accepted_outcome(true, false);
}
#[test]
fn internal_snapshot_shutdown_drains_accepted_publication_and_reclaim_under_pressure() {
    accepted_outcome(false, true);
}

#[test]
fn internal_snapshot_shutdown_before_publication_retires_prebuilt_custody_without_namespace_mutation()
 {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io).await.map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof =
                    qualified(&ctx, &handle, &native("coordinator-standalone-vector")).await?;
                handle
                    .submit_coordinator(proof, binding, Instant::now() + Duration::from_secs(30))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let expected = old.fixture_observation();
                let disk = ctx.disk().ordinary_used();
                let coordinator_before = ctx.memory().pool(Pool::Coordinator).used();
                let gate = Gate::new();
                let _release = Release(gate.clone());
                handle.pause_source(
                    driver::SourceBoundary::CheckpointPrepublication,
                    gate.clone(),
                );
                let mut ticket = handle.checkpoint([85; 16]).map_err(error)?;
                gate_before(&gate, &mut ticket, "prebuilt rebase").await?;
                assert!(
                    ctx.memory().pool(Pool::Coordinator).used().bytes > coordinator_before.bytes,
                    "candidate root must actually be allocated"
                );
                handle.fixture_stop();
                gate.release();
                assert!(matches!(
                    bounded(ticket, "prepublication shutdown reply").await?,
                    Err(AppendError::Closed)
                ));
                let deadline = Instant::now() + Duration::from_secs(30);
                while !handle.fixture_retired() {
                    if Instant::now() >= deadline {
                        return Err(error("prepublication shutdown failed to retire"));
                    }
                    yield_turn().await;
                }
                assert_eq!(old.fixture_observation(), expected);
                assert_eq!(ctx.disk().ordinary_used(), disk);
                let deadline = Instant::now() + Duration::from_secs(5);
                while ctx.memory().pool(Pool::Coordinator).used().bytes > coordinator_before.bytes {
                    assert!(
                        Instant::now() < deadline,
                        "prebuilt candidate did not refund"
                    );
                    ctx.reap_bounded().map_err(error)?;
                    yield_turn().await;
                }
                drop((old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
    let dir = fixture
        .0
        .join("topic-02020202020202020202020202020202-partition-0000000000");
    assert!(dir.join("checkpoint-0000000000000002").exists());
    assert!(!dir.join("checkpoint-0000000000000003").exists());
}

#[test]
fn internal_snapshot_excluded_source_held_read_keeps_paid_custody_and_exact_captured_view() {
    use crate::io::publication::FixturePublicationBoundary as Boundary;
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let publication = Gate::new();
                let _pub_release = Release(publication.clone());
                let read_gate = Gate::new();
                let _read_release = Release(read_gate.clone());
                let handle = AppendHandle::start_checkpoint_fixture(
                    partition,
                    io,
                    None,
                    checkpoint::PublicationFixture {
                        fault: None,
                        pause: Some((2, Boundary::DirectorySync, publication.clone())),
                        after_burn: None,
                    },
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let ledger = FixtureLedger::capture(&ctx);
                for (index, bytes) in super::coordinator_recovery_tests::commands()
                    .into_iter()
                    .enumerate()
                {
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + Duration::from_secs(30),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                    if index == 9 {
                        handle.roll([86; 16]).map_err(error)?.await.map_err(error)?;
                    }
                }
                checkpoint::fixture_reclaim_reset();
                let mut ticket = handle.checkpoint([87; 16]).map_err(error)?;
                gate_before(&publication, &mut ticket, "held-read publication").await?;
                // Offset0 is beyond the recent128 descriptors, so canonical scan
                // owns an actual source pin rather than a cached native copy.
                readback::fixture_pause_scan(read_gate.clone());
                let mut read = handle.readback(0).map_err(error)?;
                gate_before(&read_gate, &mut read, "held-read scan").await?;
                publication.release();
                let cp = bounded(ticket, "checkpoint completion")
                    .await?
                    .map_err(error)?;
                assert_eq!((cp.l, cp.c), (10, 141));
                let deadline = Instant::now() + Duration::from_secs(30);
                // Wait for the old checkpoint's removal and the excluded source's
                // namespace operation. Its actual descriptor is STILL read-pinned.
                while checkpoint::fixture_reclaim_progress().0 != 3
                    || !checkpoint::fixture_state_retired()
                {
                    if Instant::now() >= deadline {
                        return Err(error(
                            "excluded namespace operations did not complete while read held",
                        ));
                    }
                    yield_turn().await;
                }
                assert_eq!(
                    ctx.disk().ordinary_used().items,
                    ledger.steady_items + 1,
                    "held source refunded before actual close"
                );
                let held = ctx.disk().ordinary_used();
                let source_bytes = checkpoint::fixture_reclaim_source_bytes();
                assert!(source_bytes > 0);
                read_gate.release();
                let result = bounded(read, "held read completion")
                    .await?
                    .map_err(error)?;
                assert_eq!((result.l, result.c, result.base_offset), (0, 141, Some(0)));
                assert!(result.native().is_some());
                drop(result);
                loop {
                    if ctx.disk().ordinary_used().items == ledger.steady_items {
                        break;
                    }
                    if Instant::now() >= deadline {
                        return Err(error("released read source never retired"));
                    }
                    yield_turn().await;
                }
                assert_eq!(
                    ctx.disk().ordinary_used().bytes,
                    held.bytes - source_bytes,
                    "only actual last-alias close refunds exact source charge"
                );
                let frontiers = handle.flush().map_err(error)?.await.map_err(error)?;
                assert_eq!((frontiers.l, frontiers.c), (10, 141));
                ledger.check_catalog(&ctx);
                drop((handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}

fn disposal_failure(code: u8) {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io).await.map_err(error)?;
                handle.ready().await.map_err(error)?;
                let ledger = FixtureLedger::capture(&ctx);
                let first = native("coordinator-standalone-vector");
                let proof = qualified(&ctx, &handle, &first).await?;
                handle
                    .submit_coordinator(
                        proof,
                        binding.clone(),
                        Instant::now() + Duration::from_secs(30),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                handle.roll([88; 16]).map_err(error)?.await.map_err(error)?;
                let next = super::coordinator_tests::vector(b"next", &[1], 0, 3000);
                let proof = qualified(&ctx, &handle, &next).await?;
                handle
                    .submit_coordinator(proof, binding, Instant::now() + Duration::from_secs(30))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let observation = old.fixture_observation();
                checkpoint::fixture_reclaim_failure(code);
                let cp = handle
                    .checkpoint([89; 16])
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!((cp.generation, cp.l, cp.c), (4, 1, 2));
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    match handle.flush() {
                        Err(AppendError::Offline) => break,
                        Ok(ticket) => {
                            if matches!(ticket.await, Err(AppendError::Offline)) {
                                break;
                            }
                        }
                        Err(e) => return Err(error(e)),
                    }
                    if Instant::now() >= deadline {
                        return Err(error("failed accepted disposal did not fence"));
                    }
                    yield_turn().await;
                }
                assert_eq!(handle.frontiers().c, 2);
                use crate::io::publication::UnlinkStage;
                assert_eq!(
                    checkpoint::fixture_reclaim_progress().1,
                    Some((
                        if code <= 2 { 1 } else { 2 },
                        if code % 2 == 1 {
                            UnlinkStage::Unlink
                        } else {
                            UnlinkStage::DirectorySynchronization
                        },
                        libc::EIO
                    )),
                    "selected exact removal must execute and report its syscall boundary"
                );
                assert_eq!(old.fixture_observation(), observation);
                assert!(
                    ctx.disk().ordinary_used().items >= 4,
                    "unlink or directory-sync failure fabricated namespace/close refund"
                );
                ledger.check_catalog(&ctx);
                drop((old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
    fixture_intent(&fixture.0);
    let dir = fixture
        .0
        .join("topic-02020202020202020202020202020202-partition-0000000000");
    assert!(dir.join("checkpoint-0000000000000004").exists());
    assert!(dir.join("segment-0000000000000003.log").exists());
    assert_eq!(dir.join("segment-0000000000000001.log").exists(), code != 4);
    assert_eq!(dir.join("checkpoint-0000000000000002").exists(), code == 1);
}
#[test]
fn internal_snapshot_checkpoint_unlink_failure_keeps_paid_unknown_custody() {
    disposal_failure(1);
}
#[test]
fn internal_snapshot_checkpoint_directory_sync_failure_keeps_paid_unknown_custody() {
    disposal_failure(2);
}
#[test]
fn internal_snapshot_source_unlink_failure_keeps_paid_unknown_custody() {
    disposal_failure(3);
}
#[test]
fn internal_snapshot_source_directory_sync_failure_keeps_paid_unknown_custody() {
    disposal_failure(4);
}

#[test]
fn internal_snapshot_drain_advances_anchor_across_source_and_transfers_exact_close_responsibility()
{
    struct SyncRelease(crate::io::append_parts::qualification::SyncGate);
    impl Drop for SyncRelease {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let _release = SyncRelease(gate.try_clone().map_err(error)?);
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io,
                    None,
                    3,
                    gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let ledger = FixtureLedger::capture(&ctx);
                let proof =
                    qualified(&ctx, &handle, &native("coordinator-standalone-vector")).await?;
                handle
                    .submit_coordinator(
                        proof,
                        binding.clone(),
                        Instant::now() + Duration::from_secs(30),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                handle.roll([90; 16]).map_err(error)?.await.map_err(error)?;
                let next = super::coordinator_tests::vector(b"next", &[1], 0, 3000);
                let proof = qualified(&ctx, &handle, &next).await?;
                let append = handle
                    .submit_coordinator(proof, binding, Instant::now() + Duration::from_secs(30))
                    .map_err(|(_, e)| error(e))?;
                gate.entered().await;
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (2, 1));
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let checkpoint = handle.checkpoint([91; 16]).map_err(error)?;
                gate.release();
                append.await.map_err(|e| error(e.error))?;
                let cp = checkpoint.await.map_err(error)?;
                assert_eq!((cp.generation, cp.l, cp.c), (4, 1, 2));
                assert_eq!(old.version(), 1);
                assert_eq!(
                    handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .version(),
                    2
                );
                let deadline = Instant::now() + Duration::from_secs(30);
                while ctx.disk().ordinary_used().items != ledger.steady_items
                    || ctx.disk().category_used(crate::disk::DiskClass::Temporary) != 0
                {
                    if Instant::now() >= deadline {
                        return Err(error("cross-source drained checkpoint did not retire"));
                    }
                    yield_turn().await;
                }
                assert_eq!(handle.flush().map_err(error)?.await.map_err(error)?.c, 2);
                ledger.check_catalog(&ctx);
                drop((old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
    fixture_intent(&fixture.0);
    let dir = fixture
        .0
        .join("topic-02020202020202020202020202020202-partition-0000000000");
    assert!(!dir.join("segment-0000000000000001.log").exists());
    assert!(dir.join("segment-0000000000000003.log").exists());
}

#[test]
fn internal_snapshot_nonempty_rebase_preserves_original_group_slots_and_offset_lookup() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io).await.map_err(error)?;
                handle.ready().await.map_err(error)?;
                for (group, operation) in [(b"z".as_slice(), 4000), (b"a".as_slice(), 4001)] {
                    let bytes =
                        super::coordinator_tests::vector(group, &[1, 256, 257], 0, operation);
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + Duration::from_secs(30),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                }
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let old_sources = old.fixture_source_allocations();
                let topic = super::coordinator_tests::topic();
                let expected: Vec<_> = [0, 1]
                    .into_iter()
                    .flat_map(|slot| {
                        [1, 256, 257]
                            .into_iter()
                            .map(move |partition| (slot, partition))
                    })
                    .map(|(slot, partition)| {
                        (
                            slot,
                            partition,
                            old.offset(slot, topic, partition)
                                .unwrap()
                                .field_bytes()
                                .to_vec(),
                        )
                    })
                    .collect();
                assert_eq!(old.group(0).unwrap().0, b"z");
                assert_eq!(old.group(1).unwrap().0, b"a");
                let cp = bounded(
                    handle.checkpoint([90; 16]).map_err(error)?,
                    "nonempty reordered rebase",
                )
                .await?
                .map_err(error)?;
                assert_eq!((cp.l, cp.c), (0, 2));
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(state.version(), 2);
                assert_eq!(state.group(0).unwrap().0, b"z");
                assert_eq!(state.group(1).unwrap().0, b"a");
                for (slot, partition, bytes) in expected {
                    assert_eq!(
                        state.offset(slot, topic, partition).unwrap().field_bytes(),
                        bytes
                    );
                }
                let sources = state.fixture_source_allocations();
                assert_eq!(sources.len(), 1);
                assert!(sources.iter().all(|source| !old_sources.contains(source)));
                assert_eq!(old.group(0).unwrap().0, b"z");
                drop((state, old, handle, root));
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
