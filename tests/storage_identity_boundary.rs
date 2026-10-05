//! Negative identity boundaries for real roots and opaque native capabilities.
//! Authority here is labelled fixture input, never a durable catalog grant.
use kascada::{
    buffer::OwnedBuffer,
    codec::{envelope::StorageIdentity, native::NativeMode},
    config::BrokerConfig,
    cpu::{CpuFailure, CpuValue, CpuWork, ValidatedNative},
    identity::{
        AssignmentGeneration, BrokerUuid, ClusterId, ConfigVersion, DirectoryId, LeaderEpoch,
        PartitionId, TopicId,
    },
    io::IoAdapter,
    resources::{Capacity, Count, Pool},
    routing::{Binding, Partitions},
    runtime::{Foundation, ShardContext, WorkerError},
    storage::{
        AuthorityInput, AuthorityLifecycle, PartitionOwner, StorageError, TopicLimits,
        root::{RootInode, RootLease},
    },
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(10);
const BATCH: &[u8] =
    include_bytes!("../tools/codec-fixtures/vectors/boundaries/expanded-limit.batch");
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn start<F, U>(factory: F) -> Foundation
where
    F: Fn(ShardContext) -> U + Send + Sync + 'static,
    U: Future<Output = Result<(), WorkerError>> + 'static,
{
    let config = BrokerConfig {
        shards: 2,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        _ => panic!("invalid driver"),
    };
    let workers = WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    Foundation::start(workers, factory).unwrap()
}
fn finish(f: &mut Foundation) {
    let report = f.drain(WAIT).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    for p in Pool::ALL {
        assert_eq!(f.memory().pool(p).used(), Capacity::ZERO, "{p:?}");
    }
    for c in Count::ALL {
        assert_eq!(f.counts().budget(c).used(), Capacity::ZERO, "{c:?}");
    }
}
async fn receive<T>(bridge: &Mutex<Option<T>>) -> Result<T, WorkerError> {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(value) = bridge.lock().unwrap().take() {
            return Ok(value);
        }
        if Instant::now() >= deadline {
            return Err(error("fixture transfer deadline"));
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
}
async fn proof(ctx: &ShardContext) -> Result<ValidatedNative, WorkerError> {
    let mut input =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), BATCH.len()).map_err(error)?;
    input.as_mut_slice().copy_from_slice(BATCH);
    let input = input
        .try_share(ctx.memory().pool(Pool::Ingress))
        .map_err(|(_, e)| error(e))?;
    let receipt = ctx
        .cpu()
        .submit(
            ctx,
            CpuWork::ValidateNative {
                input,
                range: 0..BATCH.len(),
                mode: NativeMode::Producer,
                scope: None,
            },
        )
        .map_err(|(_, e)| error(e))?;
    match receipt.await.into_value(ctx).map_err(error)? {
        CpuValue::Native(Ok(value)) => Ok(value),
        _ => Err(error("fixture native proof")),
    }
}
fn refuse(ctx: &ShardContext, proof: ValidatedNative) -> ValidatedNative {
    let original_pointer = proof.source().as_ptr();
    let (work, failure) = ctx
        .cpu()
        .submit(
            ctx,
            CpuWork::AssignNative {
                validated: proof,
                base_offset: 9,
                leader_epoch: 7,
            },
        )
        .err()
        .expect("foreign proof must refuse");
    assert_eq!(failure, CpuFailure::StaleOwner);
    match work {
        CpuWork::AssignNative { validated, .. } => {
            assert_eq!(validated.source().as_ptr(), original_pointer);
            assert_eq!(validated.source(), BATCH);
            validated
        }
        _ => panic!("refusal must return original capability"),
    }
}
#[test]
fn foreign_owner_returns_exact_native_capability_without_assignment() {
    let bridge = Arc::new(Mutex::new(None));
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut f = start(move |ctx| {
        let (bridge, done) = (bridge.clone(), done_tx.clone());
        async move {
            if ctx.shard() == 0 {
                *bridge.lock().unwrap() = Some(proof(&ctx).await?);
            } else {
                let value = receive(&bridge).await?;
                drop(refuse(&ctx, value));
                done.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    let result = done_rx.recv_timeout(WAIT);
    finish(&mut f);
    result.unwrap();
}
#[test]
fn fresh_runtime_returns_original_native_capability_and_old_credits_retire() {
    let bridge = Arc::new(Mutex::new(None));
    let first_bridge = bridge.clone();
    let (ready_tx, ready_rx) = mpsc::sync_channel(1);
    let mut first = start(move |ctx| {
        let (bridge, ready) = (first_bridge.clone(), ready_tx.clone());
        async move {
            if ctx.shard() == 0 {
                *bridge.lock().unwrap() = Some(proof(&ctx).await?);
                ready.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    ready_rx.recv_timeout(WAIT).unwrap();
    assert!(first.drain(WAIT).unwrap().failure.is_none());
    assert!(first.memory().pool(Pool::Ingress).used().bytes > 0);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut second = start(move |ctx| {
        let (bridge, done) = (bridge.clone(), done_tx.clone());
        async move {
            if ctx.shard() == 0 {
                let value = receive(&bridge).await?;
                drop(refuse(&ctx, value));
                done.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    let result = done_rx.recv_timeout(WAIT);
    finish(&mut second);
    result.unwrap();
    finish(&mut first);
}
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "kascada-kas14-identity-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
async fn root(ctx: &ShardContext, path: &std::path::Path) -> Result<RootLease, WorkerError> {
    let io = IoAdapter::new(ctx).map_err(error)?;
    let receipt = RootLease::acquire(ctx, &io, path).map_err(error)?;
    receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)
}
#[test]
fn authority_for_a_different_live_root_inode_cannot_bind_and_claim_rolls_back() {
    let first_folder = Fixture::new();
    let second_folder = Fixture::new();
    let path = first_folder.0.clone();
    let (identity_tx, identity_rx) = mpsc::sync_channel(1);
    let mut first = start(move |ctx| {
        let (path, identity) = (path.clone(), identity_tx.clone());
        async move {
            if ctx.shard() == 0 {
                let root = root(&ctx, &path).await?;
                identity.try_send(root.identity()).map_err(error)?;
                drop(root);
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    let wrong_root: RootInode = identity_rx.recv_timeout(WAIT).unwrap();
    finish(&mut first);
    // Keep the old directory alive: the filesystem cannot reuse its inode.
    let path = second_folder.0.clone();
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut second = start(move |ctx| {
        let (path, done) = (path.clone(), done_tx.clone());
        async move {
            if ctx.shard() == 0 {
                let root = root(&ctx, &path).await?;
                assert_ne!(root.identity(), wrong_root);
                let binding = Binding {
                    partition: PartitionId::new(
                        ClusterId::new(1).unwrap(),
                        TopicId::new(2).unwrap(),
                        0,
                    )
                    .unwrap(),
                    owner: ctx.token(),
                    assignment: AssignmentGeneration::new(1).unwrap(),
                    config: ConfigVersion::new(1).unwrap(),
                    epoch: LeaderEpoch::new(7).unwrap(),
                };
                let mut partitions = Partitions::<1>::new(&ctx).map_err(error)?;
                partitions.insert(&ctx, binding.clone()).map_err(error)?;
                let authority = AuthorityInput::new(
                    wrong_root,
                    StorageIdentity {
                        partition: binding.partition,
                        broker: BrokerUuid::new(3).unwrap(),
                        directory: DirectoryId::new(4).unwrap(),
                    },
                    binding.assignment,
                    binding.config,
                    binding.epoch,
                    9,
                    1,
                    [5; 16],
                    AuthorityLifecycle::Preparing,
                )
                .map_err(error)?;
                let claim = partitions
                    .claim_storage(&ctx, binding.partition)
                    .map_err(error)?;
                assert!(matches!(
                    PartitionOwner::bind(
                        &ctx,
                        root,
                        claim,
                        authority,
                        TopicLimits {
                            native_bytes: 1048576,
                            expanded_bytes: 16777216,
                            records: 65536
                        }
                    ),
                    Err(StorageError::Identity)
                ));
                drop(
                    partitions
                        .claim_storage(&ctx, binding.partition)
                        .map_err(error)?,
                );
                done.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    });
    let result = done_rx.recv_timeout(WAIT);
    finish(&mut second);
    result.unwrap();
}
