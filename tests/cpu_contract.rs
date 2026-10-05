//! Real fixed CPU worker and owned cooperative-task checks, not a codec or broker.
use kascada::{
    buffer::OwnedBuffer,
    config::BrokerConfig,
    cpu::{CpuCompletion, CpuFailure, CpuReceipt, CpuValue, CpuWork},
    resources::{Capacity, Count, Pool},
    runtime::{Foundation, ShardContext, WorkerError},
    worker_config::{
        CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy, ValidatedWorkers,
        WorkerOptions, apply_current_affinity,
    },
};
use std::{
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(10);
fn driver() -> DriverMode {
    match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        Ok(other) => panic!("invalid driver {other}"),
    }
}
fn workers() -> ValidatedWorkers {
    workers_with_steps(4, 1)
}
fn workers_with_steps(bytes: u64, records: u64) -> ValidatedWorkers {
    workers_with_snapshot(bytes, records, None)
}
fn workers_with_snapshot(bytes: u64, records: u64, snapshot: Option<u64>) -> ValidatedWorkers {
    let mut raw = BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    if let Some(snapshot) = snapshot {
        raw.limits.snapshot_jobs = 1;
        raw.limits.snapshot_staging_bytes = snapshot;
    }
    raw.limits.cooperative_bytes = bytes;
    raw.limits.cooperative_records = records;
    let config = raw.validate().unwrap();
    WorkerOptions {
        driver: driver(),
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
            provenance: "actual affinity; injected quota snapshot, adapter contract only".into(),
        },
    )
    .unwrap()
}
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn work(ctx: &ShardContext, bytes: &[u8], serialize: bool) -> CpuWork {
    let mut input = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).unwrap();
    input.as_mut_slice().copy_from_slice(bytes);
    let input = input.try_share(ctx.memory().pool(Pool::Ingress)).unwrap();
    if serialize {
        CpuWork::SerializeU64 {
            input,
            range: 0..bytes.len(),
        }
    } else {
        CpuWork::Checksum {
            input,
            range: 0..bytes.len(),
        }
    }
}
async fn submit(ctx: &ShardContext, mut work: CpuWork) -> Result<CpuReceipt, WorkerError> {
    let until = Instant::now() + WAIT;
    loop {
        match ctx.cpu().submit(ctx, work) {
            Ok(receipt) => return Ok(receipt),
            Err((returned, CpuFailure::Pressure)) if Instant::now() < until => {
                work = returned;
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            Err((_, e)) => return Err(error(e)),
        }
    }
}
fn owner_check<F, Fut>(check: F)
where
    F: Fn(ShardContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), WorkerError>> + 'static,
{
    owner_check_with(workers(), check)
}
fn owner_check_with<F, Fut>(workers: ValidatedWorkers, check: F)
where
    F: Fn(ShardContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), WorkerError>> + 'static,
{
    let check = Arc::new(check);
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (check, tx) = (check.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                check(ctx.clone()).await?;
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
    assert!(drain.owners.iter().all(|o| o.driver == driver()));
    for pool in Pool::ALL {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
    assert_eq!(
        foundation.counts().budget(Count::ValidationJobs).used(),
        Capacity::ZERO
    );
    for count in Count::ALL {
        assert_eq!(foundation.counts().budget(count).used(), Capacity::ZERO);
    }
}
#[path = "support/storage_fixtures.rs"]
mod storage_fixtures;
use storage_fixtures::literal as storage_fixture;
#[test]
fn typed_documents_validate_off_owner_and_refund_all_workspaces() {
    use kascada::{codec::state::RecordKind, cpu::CoordinatorDocument};
    let states = Arc::new([
        (
            RecordKind::PartitionState,
            storage_fixture("fresh-partition-state-payload"),
        ),
        (
            RecordKind::Checkpoint,
            storage_fixture("populated-checkpoint-payload"),
        ),
        (
            RecordKind::Checkpoint,
            storage_fixture("internal-checkpoint")[112..].to_vec(),
        ),
    ]);
    let snapshot = Arc::new(storage_fixture("coordinator-final-snapshot"));
    let commands = Arc::new(
        [
            "issued",
            "completed",
            "terminal",
            "offset-commit",
            "offset-expiry",
            "topic-fence",
            "issued-again",
            "old-admitted-commit",
            "offset-recreate",
            "deleted",
            "standalone-vector",
            "standalone-deleted",
        ]
        .map(|name| {
            (
                storage_fixture(&format!("coordinator-{name}-key")),
                storage_fixture(&format!("coordinator-{name}")),
            )
        }),
    );
    owner_check_with(workers_with_steps(65536, 1), move |ctx| {
        let (states, snapshot, commands) = (states.clone(), snapshot.clone(), commands.clone());
        async move {
            for (kind, bytes) in states.iter() {
                let CpuWork::Checksum { input, range } = work(&ctx, bytes, false) else {
                    unreachable!()
                };
                let receipt = submit(
                    &ctx,
                    CpuWork::ValidateState {
                        input,
                        range,
                        kind: *kind,
                        nested: false,
                    },
                )
                .await?;
                let result = receipt.await;
                result.validate(&ctx).map_err(error)?;
                match result.value() {
                    CpuValue::State(value) => assert_eq!(*value, Ok(*kind)),
                    _ => panic!("state result"),
                }
                assert_ne!(result.stats().execution_thread, std::thread::current().id());
                assert!(result.stats().yields > 0);
                drop(result);
            }
            let CpuWork::Checksum { input, range } = work(&ctx, &snapshot, false) else {
                unreachable!()
            };
            let result = submit(
                &ctx,
                CpuWork::ValidateCoordinator {
                    input,
                    range,
                    document: CoordinatorDocument::Snapshot,
                },
            )
            .await?
            .await;
            match result.value() {
                CpuValue::Coordinator(value) => assert_eq!(*value, Ok(None)),
                _ => panic!("snapshot result"),
            };
            drop(result);
            for (key, value) in commands.iter() {
                let mut buffer = OwnedBuffer::try_zeroed(
                    ctx.memory().pool(Pool::Ingress),
                    key.len() + value.len(),
                )
                .unwrap();
                buffer.as_mut_slice()[..key.len()].copy_from_slice(key);
                buffer.as_mut_slice()[key.len()..].copy_from_slice(value);
                let input = buffer.try_share(ctx.memory().pool(Pool::Ingress)).unwrap();
                let result = submit(
                    &ctx,
                    CpuWork::ValidateCoordinator {
                        input,
                        range: key.len()..key.len() + value.len(),
                        document: CoordinatorDocument::Command {
                            key_range: 0..key.len(),
                        },
                    },
                )
                .await?
                .await;
                match result.value() {
                    CpuValue::Coordinator(value) => assert!(value.is_ok(), "command: {value:?}"),
                    _ => panic!("command result"),
                };
                drop(result);
            }
            let CpuWork::Checksum { input, range } = work(&ctx, &states[0].1, false) else {
                unreachable!()
            };
            assert!(matches!(
                ctx.cpu().submit_cooperative(
                    &ctx,
                    CpuWork::ValidateState {
                        input,
                        range,
                        kind: states[0].0,
                        nested: false
                    }
                ),
                Err((CpuWork::ValidateState { .. }, CpuFailure::OffloadRequired))
            ));
            Ok(())
        }
    });
}
#[test]
fn sha_and_crc_run_on_worker_with_bounded_progress_and_known_digest() {
    owner_check(|ctx| async move {
        let CpuWork::Checksum { input, range } = work(&ctx, b"123456789", false) else {
            unreachable!()
        };
        let result = submit(&ctx, CpuWork::Digest { input, range }).await?.await;
        result.validate(&ctx).map_err(error)?;
        match result.value() {
            CpuValue::Digests(d) => {
                assert_eq!(d.crc32c, 0xe3069283);
                assert_eq!(
                    d.sha256,
                    [
                        0x15, 0xe2, 0xb0, 0xd3, 0xc3, 0x38, 0x91, 0xeb, 0xb0, 0xf1, 0xef, 0x60,
                        0x9e, 0xc4, 0x19, 0x42, 0x0c, 0x20, 0xe3, 0x20, 0xce, 0x94, 0xc6, 0x5f,
                        0xbc, 0x8c, 0x33, 0x12, 0x44, 0x8e, 0xb2, 0x25
                    ]
                );
            }
            _ => panic!("digest result"),
        }
        assert_eq!((result.stats().bytes, result.stats().yields), (9, 4));
        assert_ne!(result.stats().execution_thread, std::thread::current().id());
        drop(result);
        Ok(())
    });
}
#[test]
fn framed_checksum_excludes_only_checksum_field_and_runs_off_owner() {
    owner_check(|ctx| async move {
        let bytes = storage_fixture("epoch-frame");
        let CpuWork::Checksum { input, range } = work(&ctx, &bytes[32..], false) else {
            unreachable!()
        };
        let result = submit(
            &ctx,
            CpuWork::FrameChecksum {
                input,
                range,
                header: bytes[..32].try_into().unwrap(),
            },
        )
        .await?
        .await;
        result.validate(&ctx).map_err(error)?;
        assert!(matches!(result.value(), CpuValue::Checksum(0x8bc2a57f)));
        assert_ne!(result.stats().execution_thread, std::thread::current().id());
        drop(result);
        Ok(())
    });
}
#[test]
fn real_java_batches_validate_on_cpu_worker_with_charged_lz4_scratch() {
    owner_check_with(workers_with_steps(64, 1), |ctx| async move {
        for bytes in [
            include_bytes!("../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
            include_bytes!("../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
        ] {
            let CpuWork::Checksum { input, range } = work(&ctx, bytes, false) else {
                unreachable!()
            };
            let result = submit(
                &ctx,
                CpuWork::ValidateNative {
                    input,
                    range,
                    mode: kascada::codec::native::NativeMode::Producer,
                    scope: None,
                },
            )
            .await?
            .await;
            result.validate(&ctx).map_err(error)?;
            assert!(result.stats().yields > 1);
            assert_eq!(result.stats().records, 3);
            assert_ne!(result.stats().execution_thread, std::thread::current().id());
            let validated = match result.into_value(&ctx).map_err(error)? {
                CpuValue::Native(Ok(proof)) => proof,
                _ => panic!("native result"),
            };
            let result = submit(
                &ctx,
                CpuWork::AssignNative {
                    validated,
                    base_offset: 100,
                    leader_epoch: 9,
                },
            )
            .await?
            .await;
            result.validate(&ctx).map_err(error)?;
            match result.value() {
                CpuValue::NativeHeader(Ok(assigned)) => {
                    let header = assigned.header();
                    assert_eq!(assigned.payload(), &bytes[61..]);
                    assert_eq!(i64::from_be_bytes(header[..8].try_into().unwrap()), 100);
                    assert_eq!(i32::from_be_bytes(header[12..16].try_into().unwrap()), 9);
                    // CRC-covered payload/producer identity/compression stay untouched.
                    assert_eq!(&header[43..], &bytes[43..61]);
                    assert_eq!(&header[21..35], &bytes[21..35]);
                    assert_eq!(
                        u32::from_be_bytes(header[17..21].try_into().unwrap()),
                        crc32c::crc32c(bytes.get(21..).unwrap())
                    );
                }
                _ => panic!("header plan"),
            }
            assert!(result.stats().yields > 1);
            assert_ne!(result.stats().execution_thread, std::thread::current().id());
            drop(result);
        }
        Ok(())
    });
}
#[test]
fn actual_java_expansion_limit_runs_with_precharged_scratch_and_bounded_steps() {
    owner_check_with(workers_with_steps(65536, 256), |ctx| async move {
        let bytes =
            include_bytes!("../tools/codec-fixtures/vectors/boundaries/expanded-limit.batch");
        let CpuWork::Checksum { input, range } = work(&ctx, bytes, false) else {
            unreachable!()
        };
        let result = submit(
            &ctx,
            CpuWork::ValidateNative {
                input,
                range,
                mode: kascada::codec::native::NativeMode::Producer,
                scope: None,
            },
        )
        .await?
        .await;
        result.validate(&ctx).map_err(error)?;
        match result.value() {
            CpuValue::Native(Ok(summary)) => {
                assert_eq!(summary.summary().expanded_bytes(), 16 * 1024 * 1024)
            }
            _ => panic!("actual reference expansion limit"),
        }
        assert!(result.stats().yields > 256);
        assert!(
            ctx.memory()
                .pool(Pool::Validation)
                .snapshot()
                .high_water
                .bytes
                >= 16 * 1024 * 1024
        );
        assert_ne!(result.stats().execution_thread, std::thread::current().id());
        drop(result);
        Ok(())
    });
}
#[test]
fn snapshot_hash_admission_uses_snapshot_budget_above_expansion_ceiling() {
    owner_check_with(
        workers_with_snapshot(65536, 256, Some(20 * 1024 * 1024)),
        |ctx| async move {
            let size = 17 * 1024 * 1024;
            let input = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), size)
                .unwrap()
                .try_share(ctx.memory().pool(Pool::Checkpoint))
                .unwrap();
            let result = submit(
                &ctx,
                CpuWork::Digest {
                    input,
                    range: 0..size,
                },
            )
            .await?
            .await;
            result.validate(&ctx).map_err(error)?;
            // Independent hashlib SHA256 of exactly17MiB zeros.
            match result.value() {
                CpuValue::Digests(value) => assert_eq!(
                    value.sha256,
                    [
                        0x22, 0x42, 0x7f, 0xd5, 0xe2, 0x4f, 0x19, 0x89, 0xaf, 0xef, 0xbd, 0xa7,
                        0x5c, 0x8d, 0xaf, 0x74, 0xaa, 0x02, 0xa1, 0xd4, 0xb2, 0xba, 0x47, 0xda,
                        0xe7, 0x55, 0xb2, 0x75, 0xd3, 0x5d, 0xa5, 0xcf
                    ]
                ),
                _ => panic!("snapshot hash result"),
            }
            assert_eq!(result.stats().bytes, size);
            assert!(result.stats().yields > 256);
            drop(result);
            Ok(())
        },
    );
}
#[test]
fn checksum_and_serialization_match_independent_golden_values_off_owner() {
    owner_check(|ctx| async move {
        let owner = std::thread::current().id();
        let checksum = submit(&ctx, work(&ctx, b"123456789", false)).await?.await;
        checksum.validate(&ctx).map_err(error)?;
        assert!(matches!(checksum.value(), CpuValue::Checksum(0xe3069283)));
        let stats = checksum.stats();
        assert_eq!(stats.bytes, 9);
        assert_eq!(stats.yields, 2);
        assert!(!stats.cooperative);
        assert_ne!(stats.execution_thread, owner);
        assert_eq!(ctx.counts().budget(Count::ValidationJobs).used().items, 1);
        drop(checksum);
        let serialized = submit(
            &ctx,
            work(
                &ctx,
                &[1, 0, 0, 0, 0, 0, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1],
                true,
            ),
        )
        .await?
        .await;
        serialized.validate(&ctx).map_err(error)?;
        match serialized.value() {
            CpuValue::Serialized(bytes) => assert_eq!(
                bytes.as_slice(),
                &[0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8]
            ),
            _ => panic!("serializer did not return output"),
        };
        assert_eq!(serialized.stats().records, 2);
        assert_eq!(serialized.stats().yields, 3);
        assert_ne!(serialized.stats().execution_thread, owner);
        drop(serialized);
        // The owner-tracked offload watcher also owns the completion leaf until
        // it observes terminal. Wait for that independent retirement, then reap.
        let until = Instant::now() + WAIT;
        while ctx.counts().budget(Count::ValidationJobs).used().items != 0 {
            if Instant::now() > until {
                return Err(error("CPU watcher retirement deadline"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        ctx.reap().await?;
        assert_eq!(
            ctx.counts().budget(Count::ValidationJobs).used(),
            Capacity::ZERO
        );
        Ok(())
    });
}
#[test]
fn two_owners_share_one_prestarted_cpu_worker_and_global_result_count() {
    let (tx, rx) = mpsc::sync_channel(2);
    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release_owners = release.clone();
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let (tx, release) = (tx.clone(), release_owners.clone());
        async move {
            let owner = std::thread::current().id();
            let one = submit(&ctx, work(&ctx, b"1", false)).await?;
            let two = submit(&ctx, work(&ctx, b"2", false)).await?;
            let refused = ctx.cpu().submit(&ctx, work(&ctx, b"3", false));
            assert!(matches!(refused, Err((_, CpuFailure::Pressure))));
            let (first, second) = (one.await, two.await);
            assert_eq!(
                first.stats().execution_thread,
                second.stats().execution_thread
            );
            assert_ne!(first.stats().execution_thread, owner);
            tx.try_send((ctx.shard(), first.stats().execution_thread))
                .map_err(error)?;
            let until = Instant::now() + WAIT;
            while !release.load(std::sync::atomic::Ordering::Acquire) {
                if Instant::now() > until {
                    return Err(error("fixture deadline"));
                }
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(first);
            drop(second);
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let a = rx.recv_timeout(WAIT);
    let b = rx.recv_timeout(WAIT);
    let used = foundation.counts().budget(Count::ValidationJobs).used();
    release.store(true, std::sync::atomic::Ordering::Release);
    let drain = foundation.drain(WAIT).unwrap();
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a.0, b.0);
    assert_eq!(a.1, b.1);
    assert_eq!(used.items, 4);
    assert!(drain.failure.is_none());
    assert_eq!(
        foundation.counts().budget(Count::ValidationJobs).used(),
        Capacity::ZERO
    );
}
#[test]
fn cooperative_owned_jobs_yield_and_survive_dropped_waiters() {
    owner_check(|ctx| async move {
        let owner = std::thread::current().id();
        let input = [0u8; 32];
        let one = ctx
            .cpu()
            .submit_cooperative(&ctx, work(&ctx, &input, false))
            .map_err(|(_, e)| error(e))?;
        let two = ctx
            .cpu()
            .submit_cooperative(&ctx, work(&ctx, &input, true))
            .map_err(|(_, e)| error(e))?;
        assert_eq!(ctx.counts().budget(Count::ValidationJobs).used().items, 2);
        assert_eq!(ctx.counts().budget(Count::Operations).used().items, 2);
        drop(one);
        assert_eq!(ctx.counts().budget(Count::ValidationJobs).used().items, 2);
        let completed = two.await;
        assert_eq!(completed.stats().execution_thread, owner);
        assert!(completed.stats().cooperative);
        assert_eq!(completed.stats().bytes, 32);
        assert_eq!(completed.stats().records, 4);
        assert_eq!(completed.stats().yields, 7);
        let until = Instant::now() + WAIT;
        while ctx.counts().budget(Count::ValidationJobs).used().items != 1 {
            if Instant::now() > until {
                return Err(error("dropped job failed to finish"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(ctx.memory().pool(Pool::Validation).used().bytes > 0);
        drop(completed);
        ctx.reap().await?;
        assert_eq!(
            ctx.counts().budget(Count::ValidationJobs).used(),
            Capacity::ZERO
        );
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            Capacity::ZERO
        );
        Ok(())
    });
}
#[test]
fn invalid_serialization_refuses_owned_input_without_leaking_admission() {
    owner_check(|ctx| async move {
        let input = work(&ctx, b"1234567", true);
        let pointer = match &input {
            CpuWork::SerializeU64 { input, .. } => input.as_slice().as_ptr(),
            _ => unreachable!(),
        };
        let before = ctx.memory().pool(Pool::Native).used();
        let (returned, error) = match ctx.cpu().submit(&ctx, input) {
            Err(refusal) => refusal,
            Ok(_) => panic!("invalid serialization admitted"),
        };
        assert_eq!(error, CpuFailure::InvalidInput);
        match returned {
            CpuWork::SerializeU64 { input, .. } => {
                assert_eq!(input.as_slice().as_ptr(), pointer);
                assert_eq!(input.as_slice(), b"1234567");
            }
            _ => panic!("work type changed"),
        };
        assert_eq!(
            ctx.counts().budget(Count::ValidationJobs).used(),
            Capacity::ZERO
        );
        assert_eq!(ctx.memory().pool(Pool::Native).used(), before);
        Ok(())
    });
}

#[test]
fn completed_cpu_callbacks_reject_another_owner_and_a_fresh_runtime() {
    use std::sync::Mutex;
    let bridge = Arc::new(Mutex::new(None::<CpuCompletion>));
    let (tx, rx) = mpsc::sync_channel(1);
    let mut first = Foundation::start(workers(), move |ctx| {
        let (bridge, tx) = (bridge.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                let completion = submit(&ctx, work(&ctx, b"123456789", false)).await?.await;
                completion.validate(&ctx).map_err(error)?;
                *bridge.lock().unwrap() = Some(completion);
            } else {
                let until = Instant::now() + WAIT;
                loop {
                    let completion = bridge.lock().unwrap().take();
                    if let Some(completion) = completion {
                        assert_eq!(completion.validate(&ctx), Err(CpuFailure::StaleOwner));
                        tx.try_send((completion, ctx.cpu().try_clone().unwrap()))
                            .map_err(|_| error("fixture transfer"))?;
                        break;
                    }
                    if Instant::now() > until {
                        return Err(error("fixture deadline"));
                    }
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let retained = rx.recv_timeout(WAIT);
    let old_drain = first.drain(WAIT).unwrap();
    assert!(old_drain.failure.is_none());
    let old = Arc::new(Mutex::new(Some(retained.unwrap())));
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut second = Foundation::start(workers(), move |ctx| {
        let (old, done_tx) = (old.clone(), done_tx.clone());
        async move {
            if ctx.shard() == 0 {
                let (completion, handle) = old.lock().unwrap().take().unwrap();
                assert_eq!(completion.validate(&ctx), Err(CpuFailure::StaleOwner));
                assert!(matches!(
                    handle.submit(&ctx, work(&ctx, b"x", false)),
                    Err((_, CpuFailure::WrongPool))
                ));
                drop(completion);
                drop(handle);
                done_tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = done_rx.recv_timeout(WAIT);
    let drained = second.drain(WAIT).unwrap();
    done.unwrap();
    assert!(drained.failure.is_none());
    for foundation in [&first, &second] {
        assert_eq!(
            foundation.counts().budget(Count::ValidationJobs).used(),
            Capacity::ZERO
        );
        for pool in [Pool::Ingress, Pool::Native, Pool::Validation] {
            assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
        }
    }
}

#[test]
fn permanently_oversized_local_execution_plan_is_invalid_not_retry_pressure() {
    let mut raw = BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    raw.pools[Pool::Ingress.index()].bytes = 64 * 1024 * 1024;
    raw.limits.expanded_batch_bytes = 32 * 1024 * 1024;
    let config = raw.validate().unwrap();
    let checked = WorkerOptions {
        driver: driver(),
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
            provenance: "oversized CPU plan fixture".into(),
        },
    )
    .unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(checked, move |ctx| {
        let tx = tx.clone();
        async move {
            if ctx.shard() == 0 {
                let input = OwnedBuffer::try_zeroed(
                    ctx.memory().pool(Pool::Ingress),
                    32 * 1024 * 1024 - 1024,
                )
                .unwrap()
                .try_share(ctx.memory().pool(Pool::Ingress))
                .unwrap();
                let pointer = input.as_slice().as_ptr();
                let length = input.capacity();
                let range = 0..length;
                match ctx.cpu().submit(&ctx, CpuWork::Checksum { input, range }) {
                    Err((CpuWork::Checksum { input, range }, CpuFailure::InvalidInput)) => {
                        assert_eq!(input.as_slice().as_ptr(), pointer);
                        assert_eq!(range, 0..length);
                        assert_eq!(input.capacity(), length);
                        assert_eq!(input.as_slice()[0], 0);
                        assert_eq!(input.as_slice()[length - 1], 0);
                    }
                    _ => panic!("oversized plan must conserve the original immutable work"),
                }
                assert_eq!(
                    ctx.counts().budget(Count::ValidationJobs).used(),
                    Capacity::ZERO
                );
                assert_eq!(
                    ctx.counts().budget(Count::Operations).used(),
                    Capacity::ZERO
                );
                tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = rx.recv_timeout(WAIT);
    let drain = foundation.drain(WAIT).unwrap();
    done.unwrap();
    assert!(drain.failure.is_none());
    for pool in [Pool::Ingress, Pool::Validation, Pool::Native] {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
}

#[test]
fn cooperative_record_limit_yields_even_when_the_byte_allowance_would_fit_every_record() {
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers_with_steps(64 * 1024, 1), move |ctx| {
        let tx = tx.clone();
        async move {
            if ctx.shard() == 0 {
                let result = ctx
                    .cpu()
                    .submit_cooperative(&ctx, work(&ctx, &[0u8; 24], true))
                    .map_err(|(_, e)| error(e))?
                    .await;
                assert!(result.stats().cooperative);
                assert_eq!(result.stats().bytes, 24);
                assert_eq!(result.stats().records, 3);
                assert_eq!(result.stats().yields, 2);
                assert_eq!(result.stats().execution_thread, std::thread::current().id());
                match result.value() {
                    CpuValue::Serialized(buffer) => assert_eq!(buffer.as_slice(), &[0u8; 24]),
                    _ => panic!("serialization output missing"),
                };
                drop(result);
                tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = rx.recv_timeout(WAIT);
    let drain = foundation.drain(WAIT).unwrap();
    done.unwrap();
    assert!(drain.failure.is_none());
    assert_eq!(
        foundation.counts().budget(Count::ValidationJobs).used(),
        Capacity::ZERO
    );
    for pool in [Pool::Ingress, Pool::Validation, Pool::Native] {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
}

#[test]
fn retained_native_proofs_do_not_pin_finished_cpu_job_slots() {
    owner_check_with(workers_with_steps(64, 1), |ctx| async move {
        let bytes = include_bytes!("../tools/codec-fixtures/vectors/java-none.batch");
        let mut proofs = Vec::with_capacity(4);
        for _ in 0..4 {
            let CpuWork::Checksum { input, range } = work(&ctx, bytes, false) else {
                unreachable!()
            };
            let result = submit(
                &ctx,
                CpuWork::ValidateNative {
                    input,
                    range,
                    mode: kascada::codec::native::NativeMode::Producer,
                    scope: None,
                },
            )
            .await?
            .await;
            match result.into_value(&ctx).map_err(error)? {
                CpuValue::Native(Ok(proof)) => proofs.push(proof),
                _ => panic!("real Java validation proof"),
            }
        }
        let proof = proofs.pop().unwrap();
        let result = submit(
            &ctx,
            CpuWork::AssignNative {
                validated: proof,
                base_offset: 100,
                leader_epoch: 7,
            },
        )
        .await?
        .await;
        result.validate(&ctx).map_err(error)?;
        match result.value() {
            CpuValue::NativeHeader(Ok(assigned)) => assert_eq!(assigned.payload(), &bytes[61..]),
            _ => panic!("retained proofs must permit assignment"),
        }
        drop(result);
        drop(proofs);
        Ok(())
    });
}
