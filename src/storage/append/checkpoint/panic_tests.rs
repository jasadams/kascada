//! Actual supervised panic after durable generation burn; no recovery claim.
use super::*;
use crate::{
    config::BrokerConfig,
    identity::AssignmentGeneration,
    resources::Count,
    routing::Partitions,
    runtime::{Foundation, WorkerError},
    storage::{
        AuthorityInput, AuthorityLifecycle, PartitionOwner, TopicLimits,
        append::tests::{actor_native, prepared},
        creation::tests::{Fixture, definition},
    },
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::time::Duration;
fn error(e: impl std::fmt::Display) -> WorkerError {
    WorkerError(e.to_string())
}
struct Release(crate::io::publication::FixturePublicationGate);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}
fn qualify(panic_task: bool) {
    let fixture = Fixture::new();
    let config = BrokerConfig {
        shards: 1,
        ..BrokerConfig::default()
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
    let path = fixture.0.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(options, move |ctx| {
        let path = path.clone();
        let sender = sender.clone();
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let receipt =
                crate::storage::root::RootLease::acquire(&ctx, &io, &path).map_err(error)?;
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
                epoch: intent.creation_epoch,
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
            let (_, known) =
                crate::storage::authority::qualification::issue(&ctx, &io, &owner, 42, 46, false)
                    .await?;
            let partition = prepared(&ctx, &io, &root, owner, intent).await?;
            let gate = crate::io::publication::FixturePublicationGate::new();
            let release = Release(gate.clone());
            let handle = AppendHandle::start_checkpoint_panic_fixture(
                partition,
                io.clone(),
                Some(known),
                PublicationFixture {
                    fault: None,
                    pause: None,
                    after_burn: Some(gate.clone()),
                },
                panic_task,
            )
            .await
            .map_err(error)?;
            handle.ready().await.map_err(error)?;
            let proof = actor_native(
                &ctx,
                &handle,
                include_bytes!("../../../../tools/codec-fixtures/vectors/java-lz4.batch"),
            )
            .await?;
            let committed = handle
                .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                .map_err(|(_, e)| error(e))?
                .await
                .map_err(|r| error(r.error))?;
            assert_eq!(committed.last_offset, 2);
            let mut ticket = handle.checkpoint([6; 16]).map_err(error)?;
            let deadline = Instant::now() + Duration::from_secs(5);
            while !gate.entered() {
                assert!(Instant::now() < deadline, "actual burn barrier must finish");
                super::super::yield_turn().await;
            }
            assert_eq!(
                (
                    handle.frontiers().a,
                    handle.frontiers().d,
                    handle.frontiers().c
                ),
                (3, 3, 3)
            );
            poll_fn(|cx| {
                assert!(
                    Pin::new(&mut ticket).poll(cx).is_pending(),
                    "burn alone cannot acknowledge checkpoint"
                );
                Poll::Ready(())
            })
            .await;
            if panic_task {
                gate.release();
            } else {
                handle.fixture_panic();
            }
            assert!(
                matches!(ticket.await, Err(AppendError::Offline)),
                "actual panic cannot acknowledge checkpoint"
            );
            assert_eq!(handle.frontiers().c, 3);
            assert!(matches!(
                handle.checkpoint([7; 16]),
                Err(AppendError::Offline | AppendError::Closed)
            ));
            gate.release();
            drop((handle, release, gate));
            sender.send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    receiver.recv_timeout(Duration::from_secs(10)).unwrap();
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(
        report
            .failure
            .as_ref()
            .is_some_and(|e| e.to_string().contains("local task panicked")),
        "{:?}",
        report.failure
    );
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
    let directory = fixture
        .0
        .join("topic-02020202020202020202020202020202-partition-0000000000");
    let literal = include_str!("../../../../tests/fixtures/kas-17/burn-state.hex");
    let hex = literal.split_whitespace().collect::<String>();
    let expected = hex
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        std::fs::read(directory.join("partition.state")).unwrap(),
        expected
    );
    assert!(!directory.join("checkpoint-0000000000000003").exists());
    assert!(directory.join("checkpoint-0000000000000002").is_file());
}
#[test]
fn actual_checkpoint_actor_panic_fences_and_drains_burned_chain() {
    qualify(false);
}
#[test]
fn actual_checkpoint_metadata_task_panic_fences_and_retires_on_joins() {
    qualify(true);
}
