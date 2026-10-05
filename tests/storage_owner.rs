//! Real root/CPU ownership checks. Supplied authority is a labelled fixture,
//! not a catalog transaction or proof of durable append.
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
        root::RootLease,
    },
    worker_config::{
        CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy, WorkerOptions,
        apply_current_affinity,
    },
};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(10);
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn binding(ctx: &ShardContext, index: i32) -> Binding {
    Binding {
        partition: PartitionId::new(ClusterId::new(1).unwrap(), TopicId::new(2).unwrap(), index)
            .unwrap(),
        owner: ctx.token(),
        assignment: AssignmentGeneration::new(1).unwrap(),
        config: ConfigVersion::new(1).unwrap(),
        epoch: LeaderEpoch::new(7).unwrap(),
    }
}
fn authority(root: &RootLease, b: &Binding) -> AuthorityInput {
    AuthorityInput::new(
        root.identity(),
        StorageIdentity {
            partition: b.partition,
            broker: BrokerUuid::new(3).unwrap(),
            directory: DirectoryId::new(4).unwrap(),
        },
        b.assignment,
        b.config,
        b.epoch,
        9,
        1,
        [5; 16],
        AuthorityLifecycle::Preparing,
    )
    .unwrap()
}
fn limits() -> TopicLimits {
    TopicLimits {
        native_bytes: 1048576,
        expanded_bytes: 16777216,
        records: 65536,
    }
}
fn input(ctx: &ShardContext, bytes: &[u8]) -> kascada::buffer::SharedBuffer {
    let mut buffer =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).unwrap();
    buffer.as_mut_slice().copy_from_slice(bytes);
    buffer.try_share(ctx.memory().pool(Pool::Ingress)).unwrap()
}
fn check<F, Fut>(f: F)
where
    F: Fn(ShardContext, PathBuf) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), WorkerError>> + 'static,
{
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let path = std::env::temp_dir().join(format!(
        "kascada-kas14-owner-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    let mut raw = BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    raw.limits.cooperative_bytes = 65536;
    raw.limits.cooperative_records = 256;
    let config = raw.validate().unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        Ok(x) => panic!("invalid driver{x}"),
    };
    let workers = WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(
        &config,
        CpuEnvironment {
            allowed_cpus: apply_current_affinity(None).unwrap(),
            visible_quotas: vec![],
            quota_discovery: QuotaDiscovery::VisibleHierarchy,
            provenance: "real affinity; injected quota snapshot for contract checks".into(),
        },
    )
    .unwrap();
    let f = Arc::new(f);
    let folder = path.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let f = f.clone();
        let path = folder.clone();
        let tx = tx.clone();
        async move {
            if ctx.shard() == 0 {
                f(ctx.clone(), path).await?;
                tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = rx.recv_timeout(WAIT);
    let drain = foundation.drain(WAIT).unwrap();
    assert!(drain.failure.is_none(), "{:?}", drain.failure);
    done.unwrap();
    for p in Pool::ALL {
        assert_eq!(foundation.memory().pool(p).used(), Capacity::ZERO, "{p:?}");
    }
    for c in Count::ALL {
        assert_eq!(
            foundation.counts().budget(c).used(),
            Capacity::ZERO,
            "{c:?}"
        );
    }
    std::fs::remove_dir_all(path).unwrap();
}
async fn root(
    ctx: &ShardContext,
    path: &std::path::Path,
) -> Result<(RootLease, std::rc::Rc<IoAdapter>), WorkerError> {
    let io = IoAdapter::new(ctx).map_err(error)?;
    let r = RootLease::acquire(ctx, &io, path).map_err(error)?;
    let root = r
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(r);
    Ok((root, io))
}
async fn validate(
    owner: &PartitionOwner,
    ctx: &ShardContext,
    bytes: &[u8],
) -> Result<ValidatedNative, WorkerError> {
    let r = owner
        .validate_native(input(ctx, bytes), 0..bytes.len())
        .map_err(|(_, _, e)| error(e))?;
    match r.await.into_value(ctx).map_err(error)? {
        CpuValue::Native(Ok(proof)) => Ok(proof),
        _ => Err(error("native validation failed")),
    }
}

#[test]
fn scope_and_epoch_checks_preserve_proof_and_exact_source() {
    check(|ctx, path| async move {
        let (root, _io) = root(&ctx, &path).await?;
        let mut routes = Partitions::<2>::new(&ctx).unwrap();
        let b = binding(&ctx, 0);
        let other = binding(&ctx, 1);
        routes.insert(&ctx, b.clone()).unwrap();
        routes.insert(&ctx, other.clone()).unwrap();
        let owner = PartitionOwner::bind(
            &ctx,
            root.try_clone().unwrap(),
            routes.claim_storage(&ctx, b.partition).unwrap(),
            authority(&root, &b),
            limits(),
        )
        .unwrap();
        let second = PartitionOwner::bind(
            &ctx,
            root.try_clone().unwrap(),
            routes.claim_storage(&ctx, other.partition).unwrap(),
            authority(&root, &other),
            limits(),
        )
        .unwrap();
        assert!(routes.claim_storage(&ctx, b.partition).is_err());
        let bytes =
            include_bytes!("../tools/codec-fixtures/vectors/boundaries/expanded-limit.batch");
        let proof = validate(&owner, &ctx, bytes).await?;
        assert_eq!(proof.source(), bytes);
        let (proof, e) = second
            .plan_assignment(proof, &other, 100)
            .err()
            .expect("foreign partition scope");
        assert!(matches!(e, StorageError::Scope));
        let mut stale = b.clone();
        stale.config = ConfigVersion::new(2).unwrap();
        let (proof, e) = owner
            .plan_assignment(proof, &stale, 100)
            .err()
            .expect("stale config");
        assert!(matches!(e, StorageError::Scope));
        let (work, e) = ctx
            .cpu()
            .submit(
                &ctx,
                CpuWork::AssignNative {
                    validated: proof,
                    base_offset: 100,
                    leader_epoch: 8,
                },
            )
            .err()
            .expect("scoped epoch fence");
        assert_eq!(e, CpuFailure::InvalidInput);
        let CpuWork::AssignNative {
            validated: proof, ..
        } = work
        else {
            unreachable!()
        };
        let r = owner
            .plan_assignment(proof, &b, 100)
            .map_err(|(_, e)| error(e))?;
        let result = r.await;
        result.validate(&ctx).map_err(error)?;
        match result.value() {
            CpuValue::NativeHeader(Ok(batch)) => {
                owner.check_assigned(batch).map_err(error)?;
                assert_eq!(batch.payload(), &bytes[61..]);
                assert_eq!(
                    i64::from_be_bytes(batch.header()[..8].try_into().unwrap()),
                    100
                );
            }
            _ => return Err(error("assigned source")),
        }
        drop(result);
        drop(second);
        drop(owner);
        drop(routes);
        drop(root);
        Ok(())
    });
}
#[test]
fn partition_pending_bytes_hold_through_proof_and_refusal_returns_original() {
    check(|ctx, path| async move {
        let (root, _io) = root(&ctx, &path).await?;
        let mut routes = Partitions::<1>::new(&ctx).unwrap();
        let b = binding(&ctx, 0);
        routes.insert(&ctx, b.clone()).unwrap();
        let owner = PartitionOwner::bind(
            &ctx,
            root.try_clone().unwrap(),
            routes.claim_storage(&ctx, b.partition).unwrap(),
            authority(&root, &b),
            limits(),
        )
        .unwrap();
        let bytes = include_bytes!("../tools/codec-fixtures/vectors/boundaries/native-limit.batch");
        let baseline = ctx.counts().budget(Count::Operations).used().items;
        let mut proofs = Vec::with_capacity(3);
        for _ in 0..3 {
            proofs.push(validate(&owner, &ctx, bytes).await?);
        }
        let before = ctx.counts().budget(Count::Operations).used();
        assert!(before.items >= baseline + 3);
        let (returned, range, e) = owner
            .validate_native(input(&ctx, bytes), 0..bytes.len())
            .err()
            .expect("partition byte limit");
        assert!(matches!(e, StorageError::Pressure(_)));
        assert_eq!(range, 0..bytes.len());
        assert_eq!(returned.as_slice(), bytes);
        assert_eq!(ctx.counts().budget(Count::Operations).used(), before);
        drop(returned);
        drop(proofs.pop());
        proofs.push(validate(&owner, &ctx, bytes).await?);
        drop(proofs);
        let deadline = Instant::now() + WAIT;
        while ctx.counts().budget(Count::Operations).used().items > baseline {
            assert!(Instant::now() < deadline);
            ctx.reap().await.map_err(error)?;
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(owner);
        drop(routes);
        drop(root);
        Ok(())
    });
}
#[test]
fn unknown_producer_and_foreign_authority_are_not_successful_admission() {
    check(|ctx, path| async move {
        let (root, _io) = root(&ctx, &path).await?;
        let mut routes = Partitions::<1>::new(&ctx).unwrap();
        let b = binding(&ctx, 0);
        routes.insert(&ctx, b.clone()).unwrap();
        let wrong = AuthorityInput::new(
            root.identity(),
            StorageIdentity {
                partition: binding(&ctx, 1).partition,
                broker: BrokerUuid::new(3).unwrap(),
                directory: DirectoryId::new(4).unwrap(),
            },
            b.assignment,
            b.config,
            b.epoch,
            9,
            1,
            [5; 16],
            AuthorityLifecycle::Preparing,
        )
        .unwrap();
        assert!(matches!(
            PartitionOwner::bind(
                &ctx,
                root.try_clone().unwrap(),
                routes.claim_storage(&ctx, b.partition).unwrap(),
                wrong,
                limits()
            ),
            Err(StorageError::Identity)
        ));
        let mut owner = PartitionOwner::bind(
            &ctx,
            root.try_clone().unwrap(),
            routes.claim_storage(&ctx, b.partition).unwrap(),
            authority(&root, &b),
            limits(),
        )
        .unwrap();
        let bytes = include_bytes!("../tools/codec-fixtures/vectors/java-none.batch");
        let proof = validate(&owner, &ctx, bytes).await?;
        let (proof, e) = owner
            .plan_assignment(proof, &b, 0)
            .err()
            .expect("unknown producer");
        assert!(matches!(e, StorageError::UnknownProducer));
        assert_eq!(proof.summary().producer_id(), 42);
        assert_eq!(proof.source(), bytes);
        drop(proof);
        owner.fence();
        let (_, _, e) = owner
            .validate_native(input(&ctx, bytes), 0..bytes.len())
            .err()
            .expect("fenced owner");
        assert!(matches!(e, StorageError::Cpu(CpuFailure::Closed)));
        drop(owner);
        drop(routes);
        drop(root);
        Ok(())
    });
}

// Stored validation remains a diagnostic capability and cannot authorize broker
// assignment; only producer-mode validation may enter that CPU operation.
#[test]
fn stored_proof_cannot_be_used_as_producer_assignment() {
    check(|ctx, _| async move {
        let bytes = include_bytes!("../tools/codec-fixtures/vectors/boundaries/native-limit.batch");
        let r = ctx
            .cpu()
            .submit(
                &ctx,
                CpuWork::ValidateNative {
                    input: input(&ctx, bytes),
                    range: 0..bytes.len(),
                    mode: NativeMode::Producer,
                    scope: None,
                },
            )
            .map_err(|(_, e)| error(e))?;
        let proof = match r.await.into_value(&ctx).map_err(error)? {
            CpuValue::Native(Ok(proof)) => proof,
            _ => return Err(error("producer proof")),
        };
        let r = ctx
            .cpu()
            .submit(
                &ctx,
                CpuWork::AssignNative {
                    validated: proof,
                    base_offset: 10,
                    leader_epoch: 7,
                },
            )
            .map_err(|(_, e)| error(e))?;
        let assigned = match r.await.into_value(&ctx).map_err(error)? {
            CpuValue::NativeHeader(Ok(batch)) => batch,
            _ => return Err(error("assigned batch")),
        };
        let mut stored = Vec::with_capacity(bytes.len());
        stored.extend_from_slice(assigned.header());
        stored.extend_from_slice(assigned.payload());
        drop(assigned);
        let r = ctx
            .cpu()
            .submit(
                &ctx,
                CpuWork::ValidateNative {
                    input: input(&ctx, &stored),
                    range: 0..stored.len(),
                    mode: NativeMode::Stored,
                    scope: None,
                },
            )
            .map_err(|(_, e)| error(e))?;
        let proof = match r.await.into_value(&ctx).map_err(error)? {
            CpuValue::Native(Ok(proof)) => proof,
            _ => return Err(error("stored proof")),
        };
        let (work, failure) = ctx
            .cpu()
            .submit(
                &ctx,
                CpuWork::AssignNative {
                    validated: proof,
                    base_offset: 20,
                    leader_epoch: 7,
                },
            )
            .err()
            .expect("stored capability cannot assign");
        assert_eq!(failure, CpuFailure::InvalidInput);
        match work {
            CpuWork::AssignNative { validated, .. } => assert_eq!(validated.source(), stored),
            _ => return Err(error("returned proof")),
        }
        Ok(())
    });
}
