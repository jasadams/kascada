//! Real supervisor Closing after burn, with the entire metadata chain preaccepted.
use super::*;
use crate::storage::{
    append::tests::{actor_native, prepared},
    authority::qualification as producer_authority,
    creation::tests::{Fixture, check},
};
use std::time::Duration;
fn error(e: impl std::fmt::Debug) -> crate::runtime::WorkerError {
    crate::runtime::WorkerError(format!("{e:?}"))
}
struct Release(crate::io::publication::FixturePublicationGate);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[test]
fn actual_closing_drains_burned_checkpoint_under_full_native_and_file_jobs() {
    let fixture = Fixture::new();
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tools/codec-fixtures/vectors/java-lz4.batch"
    ))
    .as_slice();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let gate = crate::io::publication::FixturePublicationGate::new();
            let observer = gate.clone();
            let worker_ctx = ctx.clone();
            let work = async move {
                let ctx = worker_ctx;
                let _release = Release(gate.clone());
                let stop = ctx.stop()?;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_checkpoint_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    PublicationFixture {
                        fault: None,
                        pause: None,
                        after_burn: Some(gate.clone()),
                    },
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, bytes).await?;
                handle
                    .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                let ticket = handle.checkpoint([6; 16]).map_err(error)?;
                let deadline = Instant::now() + Duration::from_secs(5);
                while !gate.entered() {
                    assert!(Instant::now() < deadline);
                    yield_turn().await;
                }
                // The actual burn barrier has finished and released its physical IO
                // lane. CP and final-state permits already hold all ordinary resources.
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 3));
                assert_eq!(io.snapshot().sync_active, 0);
                let native = ctx.memory().pool(Pool::Native);
                let held_native = native
                    .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                    .map_err(error)?;
                let jobs = ctx.counts().budget(Count::FileJobs);
                let held_jobs = jobs
                    .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
                    .map_err(error)?;
                stop.await;
                assert!(ctx.is_closing());
                assert!(ctx.validate(&ctx.token()).is_err());
                gate.release();
                let checkpoint = ticket.await.map_err(error)?;
                assert_eq!(
                    (
                        checkpoint.generation,
                        checkpoint.state_revision,
                        checkpoint.checkpoint_revision,
                        checkpoint.c
                    ),
                    (3, 3, 2, 3)
                );
                assert_eq!(
                    (
                        checkpoint.source.generation,
                        checkpoint.source.group_sequence
                    ),
                    (1, 2)
                );
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().d,
                        handle.frontiers().c
                    ),
                    (3, 3, 3)
                );
                assert!(matches!(
                    handle.checkpoint([7; 16]),
                    Err(AppendError::Closed)
                ));
                drop(held_jobs);
                drop(held_native);
                Ok(())
            };
            ctx.reserve_task(size_of_val(&work))
                .map_err(error)?
                .launch(work)
                .map_err(|(_, _, e)| error(e))?;
            observer.wait_entered().await;
            Ok(())
        },
    );
}
