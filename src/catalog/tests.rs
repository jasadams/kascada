use super::*;
use crate::{
    config::BrokerConfig,
    identity::AssignmentGeneration,
    io::IoAdapter,
    routing::Binding,
    runtime::Foundation,
    storage::{
        AuthorityInput, AuthorityLifecycle, PartitionOwner, TopicLimits, creation::CreationGrant,
    },
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    future::Future,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::atomic::AtomicU64,
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(30);
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let p = std::env::temp_dir().join(format!(
            "kascada-catalog-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn run<F, U>(&self, f: F)
    where
        F: Fn(ShardContext, PathBuf) -> U + Send + Sync + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        run(&self.0, BrokerConfig::default(), f);
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn run<F, U>(path: &Path, config: BrokerConfig, f: F)
where
    F: Fn(ShardContext, PathBuf) -> U + Send + Sync + 'static,
    U: Future<Output = Result<(), WorkerError>> + 'static,
{
    let config = config.validate().unwrap();
    let options = WorkerOptions {
        driver: if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        },
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    };
    let workers = options
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap();
    let f = Arc::new(f);
    let path = path.to_path_buf();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (f, path, tx) = (f.clone(), path.clone(), tx.clone());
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
    let drained = foundation.drain(WAIT).unwrap();
    assert!(drained.failure.is_none(), "{:?}", drained.failure);
    done.unwrap();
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
fn identity() -> CatalogIdentity {
    CatalogIdentity {
        cluster: ClusterId::new(11).unwrap(),
        broker: BrokerUuid::new(22).unwrap(),
        broker_id: 0,
        directory: DirectoryId::new(33).unwrap(),
    }
}
fn definition(name: &str, id: u128, op: u8, partitions: u32) -> TopicDefinition {
    TopicDefinition {
        name: name.into(),
        id: TopicId::new(id).unwrap(),
        partitions,
        config: TopicConfig {
            max_message_bytes: 1024 * 1024,
            retention_ms: -1,
            retention_bytes: None,
            segment_bytes: 64 * 1024 * 1024,
            segment_ms: 60000,
        },
        operation: [op; 16],
        broker_time: 1234,
    }
}
fn format() -> OpenMode {
    OpenMode::Format {
        identity: identity(),
        internal_topic: definition("__coordinator", 44, 1, 4),
    }
}
fn existing() -> OpenMode {
    OpenMode::Existing {
        identity: identity(),
    }
}
fn view(r: CatalogResult) -> CatalogView {
    if let CatalogResult::View(v) = r {
        v
    } else {
        panic!("expected view")
    }
}
async fn root(ctx: &ShardContext, path: &Path) -> Result<(RootLease, Rc<IoAdapter>), WorkerError> {
    let io = IoAdapter::new(ctx).map_err(error)?;
    let receipt = RootLease::acquire(ctx, &io, path).map_err(error)?;
    let r = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    Ok((r, io))
}
async fn start(
    ctx: &ShardContext,
    path: &Path,
    mode: OpenMode,
) -> Result<(RootLease, Rc<IoAdapter>, Catalog, CatalogView), WorkerError> {
    let (root, io) = root(ctx, path).await?;
    let (catalog, receipt) = Catalog::start(ctx, &root, mode).map_err(error)?;
    let v = view(receipt.await.map_err(error)?);
    Ok((root, io, catalog, v))
}
async fn call(c: &Catalog, cmd: Command) -> Result<CatalogResult, WorkerError> {
    c.submit(cmd).map_err(error)?.await.map_err(error)
}

#[test]
fn compiled_sqlite_settings_schema_identity_and_exact_intents_reopen() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (root, _io, c, v) = start(&ctx, &path, format()).await?;
        assert_eq!(v.preconditions.revision, 1);
        assert_eq!(v.preconditions.incarnation, 1);
        assert_eq!(v.coordinator_buckets, 4);
        assert_eq!(v.topics.len(), 1);
        let p = v.preconditions;
        drop(v);
        match call(&c, Command::Qualification).await? {
            CatalogResult::Qualification(q) => {
                assert_eq!(
                    (
                        q.journal_mode.as_str(),
                        q.synchronous,
                        q.foreign_keys,
                        q.mmap_size
                    ),
                    ("delete", 3, 1, 0)
                );
                assert_eq!(q.cache_size, -4096);
                assert_eq!(q.page_size, 4096);
                assert!(q.max_page_count * q.page_size < 16 * 1024 * 1024);
                assert!(!q.source_id.is_empty());
                assert!(!q.compile_options.is_empty());
                assert_eq!(q.hard_heap_limit,4*1024*1024);
                assert!(q.heap_used>0&&q.heap_high_water<=q.hard_heap_limit);
                println!("SQLite qualification: version={} source_id={} options={:?} journal={} synchronous={} foreign_keys={} mmap={} cache={} page_size={} max_pages={} hard_heap={} used={} high_water={}",q.version,q.source_id,q.compile_options,q.journal_mode,q.synchronous,q.foreign_keys,q.mmap_size,q.cache_size,q.page_size,q.max_page_count,q.hard_heap_limit,q.heap_used,q.heap_high_water);
            }
            _ => panic!("qualification"),
        }
        let v = view(
            call(
                &c,
                Command::CreateTopic {
                    expected: p,
                    definition: definition("events", 55, 2, 2),
                },
            )
            .await?,
        );
        assert_eq!(v.preconditions.revision, 2);
        assert_eq!(v.topics.len(), 2);
        let p = v.preconditions;
        drop(v);
        let r = call(
            &c,
            Command::RecoverCreation {
                expected: p,
                topic: TopicId::new(55).unwrap(),
                partition: 1,
                operation: [2; 16],
            },
        )
        .await?;
        if let CatalogResult::Creation(r) = r {
            assert_eq!(r.intent().identity.partition.index(), 1);
            assert_eq!(r.intent().generation_high_water, 2);
            assert_eq!(r.intent().broker_time, 1234);
        } else {
            panic!("creation")
        }
        assert!(Catalog::start(&ctx, &root, existing()).is_err());
        drop(c);
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (_root, _io, c, v) = start(&ctx, &path, existing()).await?;
        assert_eq!(v.preconditions.identity, identity());
        assert_eq!(v.preconditions.revision, 2);
        assert_eq!(
            v.topics
                .iter()
                .find(|t| t.definition.name == "events")
                .unwrap()
                .definition,
            definition("events", 55, 2, 2)
        );
        let p = v.preconditions;
        drop(v);
        let v = view(
            call(
                &c,
                Command::BeginBoot {
                    expected: p,
                    operation: [3; 16],
                },
            )
            .await?,
        );
        assert_eq!(
            (v.preconditions.revision, v.preconditions.incarnation),
            (3, 2)
        );
        drop(v);
        drop(c);
        Ok(())
    });
}
#[test]
fn stale_wrong_identity_conflicting_intent_and_pid_no_reuse() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (_root, _io, c, v) = start(&ctx, &path, format()).await?;
        let p = v.preconditions;
        drop(v);
        let mut foreign = p;
        foreign.identity.directory = DirectoryId::new(99).unwrap();
        assert!(matches!(
            c.submit(Command::CreateTopic {
                expected: foreign,
                definition: definition("bad", 55, 2, 1)
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Identity)
        ));
        let v = view(
            call(
                &c,
                Command::CreateTopic {
                    expected: p,
                    definition: definition("events", 55, 2, 1),
                },
            )
            .await?,
        );
        let p2 = v.preconditions;
        drop(v);
        assert!(matches!(
            c.submit(Command::CreateTopic {
                expected: p,
                definition: definition("stale", 66, 3, 1)
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Stale)
        ));
        assert!(matches!(
            c.submit(Command::CreateTopic {
                expected: p2,
                definition: definition("changed", 55, 2, 1)
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Conflict)
        ));
        let v = view(
            call(
                &c,
                Command::CreateTopic {
                    expected: p,
                    definition: definition("events", 55, 2, 1),
                },
            )
            .await?,
        );
        assert_eq!(v.preconditions, p2);
        drop(v);
        match call(
            &c,
            Command::ReserveProducerIds {
                expected: p2,
                operation: [4; 16],
                count: 3,
            },
        )
        .await?
        {
            CatalogResult::ProducerRange(r) => assert_eq!((r.first, r.last, r.revision), (0, 2, 3)),
            _ => panic!("range"),
        }
        match call(
            &c,
            Command::ReserveProducerIds {
                expected: p2,
                operation: [4; 16],
                count: 3,
            },
        )
        .await?
        {
            CatalogResult::ProducerRange(r) => assert_eq!((r.first, r.last, r.revision), (0, 2, 3)),
            _ => panic!("retry"),
        }
        let v = view(call(&c, Command::View).await?);
        let p3 = v.preconditions;
        drop(v);
        match call(
            &c,
            Command::ReserveProducerIds {
                expected: p3,
                operation: [5; 16],
                count: 2,
            },
        )
        .await?
        {
            CatalogResult::ProducerRange(r) => assert_eq!((r.first, r.last), (3, 4)),
            _ => panic!("next"),
        }
        drop(c);
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (_root, _io, c, v) = start(&ctx, &path, existing()).await?;
        assert_eq!(v.producer_high_water, 4);
        let p = v.preconditions;
        drop(v);
        match call(
            &c,
            Command::ReserveProducerIds {
                expected: p,
                operation: [6; 16],
                count: 1,
            },
        )
        .await?
        {
            CatalogResult::ProducerRange(r) => assert_eq!((r.first, r.last), (5, 5)),
            _ => panic!("reopen range"),
        }
        drop(c);
        Ok(())
    });
}
#[test]
fn lost_reply_recovers_same_committed_identity_and_bounds_live_views() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (root, _io, c, v) = start(&ctx, &path, format()).await?;
        let p = v.preconditions;
        drop(v);
        drop(
            c.submit(Command::CreateTopic {
                expected: p,
                definition: definition("lost", 55, 2, 1),
            })
            .map_err(error)?,
        );
        let v = view(call(&c, Command::View).await?);
        assert_eq!(v.preconditions.revision, 2);
        let p = v.preconditions;
        drop(v);
        let v = view(
            call(
                &c,
                Command::CreateTopic {
                    expected: p,
                    definition: definition("lost", 55, 2, 1),
                },
            )
            .await?,
        );
        assert_eq!(v.preconditions.revision, 2);
        drop(v);
        let mut views = Vec::new();
        for _ in 0..4 {
            views.push(view(call(&c, Command::View).await?));
        }
        assert!(matches!(
            c.submit(Command::View),
            Err(CatalogError::Pressure(_))
        ));
        assert_eq!(ctx.counts().budget(Count::CatalogViews).used().items, 4);
        views.clear();
        let q = call(&c, Command::View).await?;
        drop(q);
        assert_eq!(
            ctx.disk().category_used(crate::disk::DiskClass::Catalog),
            ctx.config().disk_limits().catalog_journal_bytes
        );
        drop(root);
        drop(c);
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
        assert_eq!(
            v.topics
                .iter()
                .filter(|t| t.definition.id == TopicId::new(55).unwrap())
                .count(),
            1
        );
        drop(v);
        drop(c);
        Ok(())
    });
}
#[test]
fn actual_transaction_rollback_fences_and_reopen_observes_no_guessed_commit() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
        let p = v.preconditions;
        drop(v);
        drop(call(&c, Command::FixtureRollback).await?);
        assert!(matches!(
            c.submit(Command::CreateTopic {
                expected: p,
                definition: definition("rolledback", 55, 2, 1)
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Unknown)
        ));
        assert!(matches!(c.submit(Command::View), Err(CatalogError::Closed)));
        drop(c);
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
        assert_eq!(v.preconditions.revision, 1);
        assert_eq!(v.topics.len(), 1);
        drop(v);
        drop(c);
        Ok(())
    });
}
#[test]
fn schema_foreign_identity_missing_catalog_and_nonempty_format_fail_closed() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (r, _io) = root(&ctx, &path).await?;
        let (c, receipt) = Catalog::start(&ctx, &r, existing()).map_err(error)?;
        assert!(receipt.await.is_err());
        drop(c);
        Ok(())
    });
    assert!(!f.0.join("catalog.sqlite").exists());
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
        drop(v);
        drop(c);
        Ok(())
    });
    let db = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
    db.pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .unwrap();
    drop(db);
    f.run(|ctx, path| async move {
        let (r, _i) = root(&ctx, &path).await?;
        let (c, out) = Catalog::start(&ctx, &r, existing()).map_err(error)?;
        assert!(matches!(out.await, Err(CatalogError::Schema)));
        drop(c);
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (r, _i) = root(&ctx, &path).await?;
        let (c, out) = Catalog::start(&ctx, &r, format()).map_err(error)?;
        assert!(matches!(out.await, Err(CatalogError::Conflict)));
        drop(c);
        Ok(())
    });
    let db = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
    db.pragma_update(None, "user_version", SCHEMA_VERSION)
        .unwrap();
    drop(db);
    f.run(|ctx, path| async move {
        let (r, _i) = root(&ctx, &path).await?;
        let mut i = identity();
        i.cluster = ClusterId::new(100).unwrap();
        let (c, out) =
            Catalog::start(&ctx, &r, OpenMode::Existing { identity: i }).map_err(error)?;
        assert!(matches!(out.await, Err(CatalogError::Identity)));
        drop(c);
        Ok(())
    });
}
#[test]
fn creation_grant_requires_exact_current_owner_and_feeds_canonical_preparer() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (root, io, c, v) = start(&ctx, &path, format()).await?;
        let p = v.preconditions;
        drop(v);
        let receipt = call(
            &c,
            Command::RecoverCreation {
                expected: p,
                topic: TopicId::new(44).unwrap(),
                partition: 0,
                operation: [1; 16],
            },
        )
        .await?;
        let receipt = if let CatalogResult::Creation(r) = receipt {
            r
        } else {
            panic!("receipt")
        };
        let intent = *receipt.intent();
        let binding = Binding {
            partition: intent.identity.partition,
            owner: ctx.token(),
            assignment: AssignmentGeneration::new(1).unwrap(),
            config: intent.config_revision,
            epoch: intent.creation_epoch,
        };
        let authority = AuthorityInput::new(
            root.identity(),
            intent.identity,
            binding.assignment,
            binding.config,
            binding.epoch,
            intent.catalog_revision,
            p.incarnation,
            intent.operation,
            AuthorityLifecycle::Preparing,
        )
        .map_err(error)?;
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes.insert(&ctx, binding.clone()).map_err(error)?;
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
        let mut receipt = receipt;
        let files_before = std::fs::read_dir(&path).map_err(error)?.count();
        for mismatch in 0..7 {
            let original = receipt.intent;
            let original_boot = receipt.boot;
            let original_revision = receipt.observed_revision;
            match mismatch {
                0 => receipt.intent.operation = [99; 16],
                1 => {
                    receipt.intent.config_revision = crate::identity::ConfigVersion::new(2).unwrap()
                }
                2 => receipt.intent.creation_epoch = crate::identity::LeaderEpoch::new(1).unwrap(),
                3 => receipt.boot += 1,
                4 => receipt.observed_revision += 1,
                5 => receipt.intent.catalog_revision += 1,
                _ => receipt.intent.identity.directory = DirectoryId::new(999).unwrap(),
            }
            receipt = match CreationGrant::from_catalog(&ctx, &owner, receipt) {
                Err((returned, _)) => returned,
                Ok(_) => panic!("mismatched production grant accepted"),
            };
            assert_eq!(
                std::fs::read_dir(&path).map_err(error)?.count(),
                files_before
            );
            receipt.intent = original;
            receipt.boot = original_boot;
            receipt.observed_revision = original_revision;
        }
        receipt = compio::runtime::Runtime::new()
            .map_err(error)?
            .block_on(async {
                match CreationGrant::from_catalog(&ctx, &owner, receipt) {
                    Err((returned, _)) => returned,
                    Ok(_) => panic!("foreign runtime accepted"),
                }
            });
        assert_eq!(
            std::fs::read_dir(&path).map_err(error)?.count(),
            files_before
        );
        for mismatch in 0..4 {
            let mut other_routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
            let mut other_binding = binding.clone();
            let mut other_identity = intent.identity;
            if mismatch == 0 {
                other_identity.directory = DirectoryId::new(999).unwrap();
            }
            if mismatch == 1 {
                other_binding.config = crate::identity::ConfigVersion::new(2).unwrap();
            }
            if mismatch == 2 {
                other_binding.epoch = crate::identity::LeaderEpoch::new(1).unwrap();
            }
            other_routes
                .insert(&ctx, other_binding.clone())
                .map_err(error)?;
            let authority = AuthorityInput::new(
                root.identity(),
                other_identity,
                other_binding.assignment,
                other_binding.config,
                other_binding.epoch,
                intent.catalog_revision,
                p.incarnation,
                intent.operation,
                AuthorityLifecycle::Preparing,
            )
            .map_err(error)?;
            let other_owner = PartitionOwner::bind(
                &ctx,
                root.try_clone().map_err(error)?,
                other_routes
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
            if mismatch == 3 {
                assert!(other_routes.fence(binding.partition));
            }
            receipt = match CreationGrant::from_catalog(&ctx, &other_owner, receipt) {
                Err((returned, _)) => returned,
                Ok(_) => panic!("foreign/stale owner accepted"),
            };
            assert!(receipt.current());
            assert_eq!(*receipt.intent(), intent);
            assert_eq!(
                std::fs::read_dir(&path).map_err(error)?.count(),
                files_before
            );
        }
        let grant =
            CreationGrant::from_catalog(&ctx, &owner, receipt).map_err(|(_, e)| error(e))?;
        let permit = owner
            .prepare_empty(grant, &io)
            .map_err(|(_, _, e)| error(e))?;
        let prepared = permit
            .execute()
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(|e| error(e.error))?;
        let evidence = *prepared.evidence();
        let v = view(
            call(
                &c,
                Command::RecordPrepared {
                    expected: p,
                    operation: [8; 16],
                    evidence,
                },
            )
            .await?,
        );
        assert_eq!(v.topics[0].prepared_partitions, 1);
        drop(v);
        drop(prepared);
        drop(c);
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
        assert_eq!(v.topics[0].prepared_partitions, 1);
        drop(v);
        drop(c);
        Ok(())
    });
}

#[test]
#[ignore = "explicit crash harness subprocess only"]
fn crash_child() {
    let path = PathBuf::from(std::env::var_os("KASCADA_CATALOG_CHILD_ROOT").unwrap());
    let marker = PathBuf::from(std::env::var_os("KASCADA_CATALOG_CHILD_MARKER").unwrap());
    let after = std::env::var("KASCADA_CATALOG_CHILD_STAGE").unwrap() == "after";
    run(&path, BrokerConfig::default(), move |ctx, path| {
        let marker = marker.clone();
        async move {
            let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
            let p = v.preconditions;
            drop(v);
            drop(
                call(
                    &c,
                    Command::FixturePause {
                        marker,
                        after_commit: after,
                    },
                )
                .await?,
            );
            drop(
                call(
                    &c,
                    Command::CreateTopic {
                        expected: p,
                        definition: definition("crash", 55, 2, 1),
                    },
                )
                .await?,
            );
            panic!("crash child must be killed")
        }
    });
}
#[test]
fn process_kill_before_commit_hot_journal_and_after_commit_lost_response() {
    for after in [false, true] {
        let f = Fixture::new();
        f.run(|ctx, path| async move {
            let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
            drop(v);
            drop(c);
            Ok(())
        });
        let marker = f.0.with_extension("marker");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "catalog::tests::crash_child",
                "--ignored",
                "--nocapture",
            ])
            .env("KASCADA_CATALOG_CHILD_ROOT", &f.0)
            .env("KASCADA_CATALOG_CHILD_MARKER", &marker)
            .env(
                "KASCADA_CATALOG_CHILD_STAGE",
                if after { "after" } else { "before" },
            )
            .spawn()
            .unwrap();
        let deadline = Instant::now() + WAIT;
        while !marker.exists() {
            if let Some(s) = child.try_wait().unwrap() {
                panic!("child exited {s}")
            };
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("child boundary timeout")
            };
            std::thread::sleep(Duration::from_millis(5));
        }
        // Actual second-process exclusion while the SQL worker is paused.
        let directory = std::fs::File::open(&f.0).unwrap();
        assert_eq!(
            unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            -1
        );
        if !after {
            assert!(f.0.join("catalog.sqlite-journal").metadata().unwrap().len() > 512);
        }
        child.kill().unwrap();
        let status = child.wait().unwrap();
        assert!(!status.success());
        std::fs::remove_file(marker).unwrap();
        f.run(move |ctx, path| async move {
            let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
            assert_eq!(v.preconditions.revision, if after { 2 } else { 1 });
            assert_eq!(v.topics.iter().any(|t| t.definition.name == "crash"), after);
            let p = v.preconditions;
            drop(v);
            let out = c
                .submit(Command::RecoverCreation {
                    expected: p,
                    topic: TopicId::new(55).unwrap(),
                    partition: 0,
                    operation: [2; 16],
                })
                .map_err(error)?
                .await;
            if after {
                let r = if let CatalogResult::Creation(r) = out.map_err(error)? {
                    r
                } else {
                    panic!("recovery receipt")
                };
                assert_eq!(r.intent().operation, [2; 16]);
                assert_eq!(r.intent().generation_high_water, 2);
            } else {
                assert!(matches!(out, Err(CatalogError::Conflict)));
            }
            drop(c);
            Ok(())
        });
    }
}

#[test]
fn pending_commands_are_bounded_and_abandoned_owner_keeps_root_until_join() {
    let f = Fixture::new();
    let gate = Arc::new(FixtureGate::new());
    let closed = Arc::new(AtomicBool::new(false));
    let observer_gate = gate.clone();
    let observer_closed = closed.clone();
    let path = f.0.clone();
    let observer = std::thread::spawn(move || {
        let deadline = Instant::now() + WAIT;
        while !observer_closed.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        let directory = std::fs::File::open(&path).unwrap();
        assert_eq!(
            unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            -1
        );
        observer_gate.release();
        loop {
            if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    f.run(move |ctx, path| {
        let gate = gate.clone();
        let closed = closed.clone();
        async move {
            let (root, io, mut c, v) = start(&ctx, &path, format()).await?;
            let p = v.preconditions;
            drop(v);
            let receipt = call(
                &c,
                Command::RecoverCreation {
                    expected: p,
                    topic: TopicId::new(44).unwrap(),
                    partition: 0,
                    operation: [1; 16],
                },
            )
            .await?;
            let receipt = if let CatalogResult::Creation(r) = receipt {
                r
            } else {
                panic!("creation")
            };
            assert!(receipt.current());
            drop(call(&c, Command::FixtureHold { gate: gate.clone() }).await?);
            let mut receipts = Vec::new();
            receipts.push(
                c.submit(Command::CreateTopic {
                    expected: p,
                    definition: definition("held", 55, 2, 1),
                })
                .map_err(error)?,
            );
            let deadline = Instant::now() + WAIT;
            while !gate.entered.load(Ordering::Acquire) {
                assert!(Instant::now() < deadline);
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(!receipt.current());
            drop(receipt);
            for _ in 0..3 {
                receipts.push(c.submit(Command::View).map_err(error)?);
            }
            assert!(matches!(
                c.submit(Command::View),
                Err(CatalogError::Pressure(_))
            ));
            assert_eq!(ctx.counts().budget(Count::CatalogCommands).used().items, 4);
            assert!(
                c.commands.used().bytes <= ctx.config().raw().limits.catalog_command_result_bytes
            );
            c.close();
            drop(receipts);
            drop(root);
            drop(io);
            drop(c);
            closed.store(true, Ordering::Release);
            Ok(())
        }
    });
    observer.join().unwrap();
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
        assert!(v.topics.iter().any(|t| t.definition.name == "held"));
        drop(v);
        drop(c);
        Ok(())
    });
}
#[test]
fn row_and_byte_limits_refuse_before_mutation_and_receipts_fence_on_boot_or_close() {
    let f = Fixture::new();
    let mut config = BrokerConfig::default();
    config.limits.topics = 2;
    run(&f.0, config, |ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
        let p = v.preconditions;
        drop(v);
        let receipt = call(
            &c,
            Command::RecoverCreation {
                expected: p,
                topic: TopicId::new(44).unwrap(),
                partition: 0,
                operation: [1; 16],
            },
        )
        .await?;
        let receipt = if let CatalogResult::Creation(r) = receipt {
            r
        } else {
            panic!("receipt")
        };
        assert!(receipt.current());
        let v = view(
            call(
                &c,
                Command::BeginBoot {
                    expected: p,
                    operation: [2; 16],
                },
            )
            .await?,
        );
        let p2 = v.preconditions;
        drop(v);
        assert!(!receipt.current());
        drop(receipt);
        let retry = view(
            call(
                &c,
                Command::BeginBoot {
                    expected: p,
                    operation: [2; 16],
                },
            )
            .await?,
        );
        assert_eq!(retry.preconditions, p2);
        drop(retry);
        let mut huge = definition("huge", 55, 3, 1);
        huge.name.reserve(8 * 1024 * 1024);
        assert!(matches!(
            c.submit(Command::CreateTopic {
                expected: p2,
                definition: huge
            }),
            Err(CatalogError::Pressure(_))
        ));
        let v = view(
            call(
                &c,
                Command::CreateTopic {
                    expected: p2,
                    definition: definition("bounded", 55, 3, 1),
                },
            )
            .await?,
        );
        let p3 = v.preconditions;
        drop(v);
        assert!(matches!(
            c.submit(Command::CreateTopic {
                expected: p3,
                definition: definition("overflow", 66, 4, 1)
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Exhausted)
        ));
        let v = view(call(&c, Command::View).await?);
        assert_eq!(v.preconditions, p3);
        assert_eq!(v.topics.len(), 2);
        drop(v);
        let receipt = call(
            &c,
            Command::RecoverCreation {
                expected: p3,
                topic: TopicId::new(55).unwrap(),
                partition: 0,
                operation: [3; 16],
            },
        )
        .await?;
        let receipt = if let CatalogResult::Creation(r) = receipt {
            r
        } else {
            panic!("receipt")
        };
        assert!(receipt.current());
        drop(c);
        assert!(!receipt.current());
        drop(receipt);
        Ok(())
    });
}

#[test]
fn sqlite_allocator_failure_fences_without_mutating_authority_and_reopens() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
        drop(v);
        let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        assert!(matches!(
            c.submit(Command::FixtureHeapPressure {
                observed: observed.clone()
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Unknown)
        ));
        assert!(
            observed.load(std::sync::atomic::Ordering::Acquire),
            "actual SQLITE_NOMEM required"
        );
        assert!(matches!(c.submit(Command::View), Err(CatalogError::Closed)));
        drop(c);
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
        assert_eq!(v.preconditions.revision, 1);
        drop(v);
        drop(c);
        Ok(())
    });
}
#[test]
fn pathname_symlink_hardlink_renamed_and_deleted_roots_refuse_authority() {
    for hardlink in [false, true] {
        let f = Fixture::new();
        f.run(|ctx, path| async move {
            let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
            drop(v);
            drop(c);
            Ok(())
        });
        let db = f.0.join("catalog.sqlite");
        let other = f.0.join("linked.sqlite");
        if hardlink {
            std::fs::hard_link(&db, &other).unwrap();
        } else {
            std::fs::rename(&db, &other).unwrap();
            std::os::unix::fs::symlink(&other, &db).unwrap();
        }
        f.run(|ctx, path| async move {
            let (r, _i) = root(&ctx, &path).await?;
            let (c, out) = Catalog::start(&ctx, &r, existing()).map_err(error)?;
            assert!(matches!(out.await, Err(CatalogError::Identity)));
            drop(c);
            Ok(())
        });
    }
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
        drop(v);
        std::fs::rename(&path, path.with_extension("moved")).map_err(error)?;
        assert!(matches!(
            c.submit(Command::View).map_err(error)?.await,
            Err(CatalogError::Unknown)
        ));
        drop(c);
        Ok(())
    });
    std::fs::rename(f.0.with_extension("moved"), &f.0).unwrap();
    f.run(|ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
        drop(v);
        std::fs::remove_file(path.join("catalog.sqlite")).map_err(error)?;
        assert!(matches!(
            c.submit(Command::View).map_err(error)?.await,
            Err(CatalogError::Unknown)
        ));
        drop(c);
        Ok(())
    });
    assert!(!f.0.join("catalog.sqlite").exists());
}
#[test]
fn operation_history_and_partition_rows_have_explicit_no_wrap_exhaustion() {
    let f = Fixture::new();
    let mut config = BrokerConfig::default();
    config.limits.operations = 32;
    run(&f.0, config, |ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
        let mut p = v.preconditions;
        drop(v);
        for op in 2..=32 {
            let result = call(
                &c,
                Command::ReserveProducerIds {
                    expected: p,
                    operation: [op; 16],
                    count: 1,
                },
            )
            .await?;
            let r = if let CatalogResult::ProducerRange(r) = result {
                r
            } else {
                panic!("range")
            };
            assert_eq!(r.first, i64::from(op) - 2);
            p.revision = r.revision;
        }
        assert!(matches!(
            c.submit(Command::ReserveProducerIds {
                expected: p,
                operation: [33; 16],
                count: 1
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Exhausted)
        ));
        let v = view(call(&c, Command::View).await?);
        assert_eq!(v.preconditions.revision, 32);
        assert_eq!(v.producer_high_water, 30);
        drop(v);
        drop(c);
        Ok(())
    });
    let f = Fixture::new();
    let mut config = BrokerConfig::default();
    config.limits.partitions = 4;
    config.limits.partitions_per_session = 4;
    run(&f.0, config, |ctx, path| async move {
        let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
        let p = v.preconditions;
        drop(v);
        assert!(matches!(
            c.submit(Command::CreateTopic {
                expected: p,
                definition: definition("too-many", 55, 2, 1)
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Exhausted)
        ));
        let v = view(call(&c, Command::View).await?);
        assert_eq!(v.preconditions, p);
        assert_eq!(v.topics.len(), 1);
        drop(v);
        drop(c);
        Ok(())
    });
}

#[test]
fn corrupted_producer_ranges_and_unsupported_retention_refuse_reopen() {
    for corruption in 0..4 {
        let f = Fixture::new();
        f.run(|ctx, path| async move {
            let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
            let p = v.preconditions;
            drop(v);
            call(
                &c,
                Command::ReserveProducerIds {
                    expected: p,
                    operation: [77; 16],
                    count: 3,
                },
            )
            .await?;
            drop(c);
            Ok(())
        });
        let db = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
        db.execute(
            match corruption {
                0 => "UPDATE authority SET producer_high=0",
                1 => "UPDATE operations SET first_pid=1 WHERE kind=2",
                2 => "UPDATE topics SET retention_ms=1",
                _ => "UPDATE topics SET retention_bytes=1024",
            },
            [],
        )
        .unwrap();
        drop(db);
        f.run(|ctx, path| async move {
            let (r, _i) = root(&ctx, &path).await?;
            let (c, out) = Catalog::start(&ctx, &r, existing()).map_err(error)?;
            assert!(matches!(out.await, Err(CatalogError::Schema)));
            drop(c);
            Ok(())
        });
    }
}
#[test]
fn finite_retention_refuses_format_and_create_without_authority_change() {
    for bytes in [false, true] {
        let f = Fixture::new();
        f.run(move |ctx, path| async move {
            let (r, _i) = root(&ctx, &path).await?;
            let mut d = definition("__coordinator", 44, 1, 4);
            if bytes {
                d.config.retention_bytes = Some(1024);
            } else {
                d.config.retention_ms = 1000;
            }
            assert!(matches!(
                Catalog::start(
                    &ctx,
                    &r,
                    OpenMode::Format {
                        identity: identity(),
                        internal_topic: d
                    }
                ),
                Err(CatalogError::Invalid)
            ));
            assert_eq!(std::fs::read_dir(&path).map_err(error)?.count(), 0);
            let (c, out) = Catalog::start(&ctx, &r, format()).map_err(error)?;
            let p = view(out.await.map_err(error)?).preconditions;
            let mut d = definition("finite", 55, 2, 1);
            if bytes {
                d.config.retention_bytes = Some(1024);
            } else {
                d.config.retention_ms = 1000;
            }
            assert!(matches!(
                c.submit(Command::CreateTopic {
                    expected: p,
                    definition: d
                }),
                Err(CatalogError::Invalid)
            ));
            let v = view(call(&c, Command::View).await?);
            assert_eq!(v.preconditions, p);
            assert_eq!(v.topics.len(), 1);
            drop(v);
            drop(c);
            Ok(())
        });
    }
}

#[test]
fn activation_and_bootstrap_completion_cannot_use_counts_without_exact_receipts() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (_root, _io, c, v) = start(&ctx, &path, format()).await?;
        let expected = v.preconditions();
        drop(v);
        assert!(matches!(
            c.submit(Command::ActivateTopic {
                expected,
                topic: TopicId::new(44).unwrap(),
                operation: [90; 16],
                receipts: Vec::new()
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Conflict)
        ));
        assert!(matches!(
            c.submit(Command::FinishBoot {
                expected,
                operation: [91; 16]
            })
            .map_err(error)?
            .await,
            Err(CatalogError::Conflict)
        ));
        let v = view(call(&c, Command::View).await?);
        assert_eq!(v.preconditions(), expected);
        assert!(v.is_bootstrapping());
        assert!(!v.topics()[0].is_active());
        drop(v);
        drop(c);
        Ok(())
    });
}

#[test]
fn issued_authority_tracks_durable_lost_receipt_recovery_and_fencing() {
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (_root, _io, mut c, v) = start(&ctx, &path, format()).await?;
        let expected = v.preconditions();
        drop(v);
        let authority = c.producer_authority(expected).map_err(error)?;
        let receipt = call(
            &c,
            Command::RecoverCreation {
                expected,
                topic: TopicId::new(44).unwrap(),
                partition: 0,
                operation: [1; 16],
            },
        )
        .await?;
        let CatalogResult::Creation(receipt) = receipt else {
            panic!("creation");
        };
        let intent = *receipt.intent();
        drop(receipt);
        let binding = Binding {
            partition: intent.identity.partition,
            owner: ctx.token(),
            assignment: AssignmentGeneration::new(1).unwrap(),
            config: intent.config_revision,
            epoch: intent.creation_epoch,
        };
        let input = AuthorityInput::new(
            _root.identity(),
            intent.identity,
            binding.assignment,
            binding.config,
            binding.epoch,
            intent.catalog_revision,
            expected.incarnation,
            intent.operation,
            AuthorityLifecycle::Preparing,
        )
        .map_err(error)?;
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes.insert(&ctx, binding.clone()).map_err(error)?;
        let owner = PartitionOwner::bind(
            &ctx,
            _root.try_clone().map_err(error)?,
            routes
                .claim_storage(&ctx, binding.partition)
                .map_err(error)?,
            input,
            TopicLimits {
                native_bytes: 1048576,
                expanded_bytes: 16777216,
                records: 65536,
            },
        )
        .map_err(error)?;
        let known =
            crate::storage::authority::KnownProducerAuthority::catalog(&owner, authority.clone())
                .map_err(error)?;
        assert!(matches!(
            known.check(&owner, 0),
            Err(crate::storage::StorageError::UnknownProducer)
        ));

        let identity = crate::codec::envelope::StorageIdentity {
            partition: crate::identity::PartitionId::new(
                identity().cluster,
                TopicId::new(44).unwrap(),
                0,
            )
            .unwrap(),
            broker: identity().broker,
            directory: identity().directory,
        };
        assert!(matches!(
            authority.check(identity, expected.incarnation, 0),
            Err(CatalogError::Invalid)
        ));
        let receipt = c
            .submit(Command::ReserveProducerIds {
                expected,
                operation: [59; 16],
                count: 1,
            })
            .map_err(error)?;
        drop(receipt);
        let view = view(call(&c, Command::View).await?);
        assert_eq!(view.producer_high_water(), 0);
        drop(view);
        known.check(&owner, 0).map_err(error)?;
        assert!(matches!(
            known.check(&owner, 1),
            Err(crate::storage::StorageError::UnknownProducer)
        ));
        authority
            .check(identity, expected.incarnation, 0)
            .map_err(error)?;
        assert!(matches!(
            authority.check(identity, expected.incarnation, 1),
            Err(CatalogError::Invalid)
        ));
        assert!(matches!(
            authority.check(identity, expected.incarnation + 1, 0),
            Err(CatalogError::Stale)
        ));
        let mut foreign = identity;
        foreign.broker = BrokerUuid::new(99).unwrap();
        assert!(matches!(
            authority.check(foreign, expected.incarnation, 0),
            Err(CatalogError::Stale)
        ));
        let mut foreign_expected = expected;
        foreign_expected.identity.broker = BrokerUuid::new(99).unwrap();
        assert!(matches!(
            c.producer_authority(foreign_expected),
            Err(CatalogError::Stale)
        ));
        c.close();
        assert!(matches!(
            known.check(&owner, 0),
            Err(crate::storage::StorageError::Scope)
        ));

        assert!(matches!(
            authority.check(identity, expected.incarnation, 0),
            Err(CatalogError::Stale)
        ));
        Ok(())
    });
    f.run(|ctx, path| async move {
        let (_root, _io, c, v) = start(&ctx, &path, existing()).await?;
        let expected = v.preconditions();
        assert_eq!(v.producer_high_water(), 0);
        drop(v);
        let authority = c.producer_authority(expected).map_err(error)?;
        let storage = crate::codec::envelope::StorageIdentity {
            partition: crate::identity::PartitionId::new(
                identity().cluster,
                TopicId::new(44).unwrap(),
                0,
            )
            .unwrap(),
            broker: identity().broker,
            directory: identity().directory,
        };
        authority
            .check(storage, expected.incarnation, 0)
            .map_err(error)?;
        match call(
            &c,
            Command::ReserveProducerIds {
                expected,
                operation: [60; 16],
                count: 1,
            },
        )
        .await?
        {
            CatalogResult::ProducerRange(range) => {
                assert_eq!((range.first(), range.last()), (1, 1))
            }
            _ => panic!("range"),
        }
        drop(c);
        Ok(())
    });
}

#[test]
#[ignore = "explicit producer crash harness subprocess only"]
fn producer_allocation_crash_child() {
    let path = PathBuf::from(std::env::var_os("KASCADA_CATALOG_CHILD_ROOT").unwrap());
    let marker = PathBuf::from(std::env::var_os("KASCADA_CATALOG_CHILD_MARKER").unwrap());
    let after = std::env::var("KASCADA_CATALOG_CHILD_STAGE").unwrap() == "after";
    run(&path, BrokerConfig::default(), move |ctx, path| {
        let marker = marker.clone();
        async move {
            let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
            let expected = v.preconditions();
            drop(v);
            drop(
                call(
                    &c,
                    Command::FixturePause {
                        marker,
                        after_commit: after,
                    },
                )
                .await?,
            );
            drop(
                call(
                    &c,
                    Command::ReserveProducerIds {
                        expected,
                        operation: [59; 16],
                        count: 1,
                    },
                )
                .await?,
            );
            panic!("crash child must be killed");
        }
    });
}
#[test]
fn producer_allocation_process_kill_before_commit_and_lost_reply_never_reuses_committed_id() {
    for after in [false, true] {
        let f = Fixture::new();
        f.run(|ctx, path| async move {
            let (_r, _i, c, v) = start(&ctx, &path, format()).await?;
            drop(v);
            drop(c);
            Ok(())
        });
        let marker = f.0.with_extension("marker");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "catalog::tests::producer_allocation_crash_child",
                "--ignored",
                "--nocapture",
            ])
            .env("KASCADA_CATALOG_CHILD_ROOT", &f.0)
            .env("KASCADA_CATALOG_CHILD_MARKER", &marker)
            .env(
                "KASCADA_CATALOG_CHILD_STAGE",
                if after { "after" } else { "before" },
            )
            .spawn()
            .unwrap();
        let deadline = Instant::now() + WAIT;
        while !marker.exists() {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("child exited {status}");
            }
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("child boundary timeout");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        if !after {
            assert!(f.0.join("catalog.sqlite-journal").metadata().unwrap().len() > 512);
        }
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        std::fs::remove_file(marker).unwrap();
        f.run(move |ctx, path| async move {
            let (_r, _i, c, v) = start(&ctx, &path, existing()).await?;
            assert_eq!(v.producer_high_water(), if after { 0 } else { -1 });
            let expected = v.preconditions();
            drop(v);
            let CatalogResult::ProducerRange(range) = call(
                &c,
                Command::ReserveProducerIds {
                    expected,
                    operation: [60; 16],
                    count: 1,
                },
            )
            .await?
            else {
                panic!("range");
            };
            assert_eq!(range.first(), if after { 1 } else { 0 });
            drop(range);
            drop(c);
            Ok(())
        });
    }
}

#[test]
fn catalog_issued_pid_enters_canonical_actor_and_stale_epoch_unknown_and_closed_issuer_refuse() {
    use crate::storage::{
        StorageError,
        append::{AppendError, AppendHandle},
        authority::KnownProducerAuthority,
        reducer::ReducerError,
    };
    let f = Fixture::new();
    f.run(|ctx, path| async move {
        let (root, io, mut c, v) = start(&ctx, &path, format()).await?;
        let expected = v.preconditions();
        drop(v);
        let v = view(
            call(
                &c,
                Command::CreateTopic {
                    expected,
                    definition: definition("producer-user", 55, 5, 1),
                },
            )
            .await?,
        );
        let expected = v.preconditions();
        drop(v);
        let CatalogResult::ProducerRange(range) = call(
            &c,
            Command::ReserveProducerIds {
                expected,
                operation: [59; 16],
                count: 1,
            },
        )
        .await?
        else {
            panic!("range");
        };
        assert_eq!(range.first(), 0);
        drop(range);
        let v = view(call(&c, Command::View).await?);
        let expected = v.preconditions();
        drop(v);
        let producers = c.producer_authority(expected).map_err(error)?;
        let CatalogResult::Creation(receipt) = call(
            &c,
            Command::RecoverCreation {
                expected,
                topic: TopicId::new(55).unwrap(),
                partition: 0,
                operation: [5; 16],
            },
        )
        .await?
        else {
            panic!("creation");
        };
        let intent = *receipt.intent();
        let binding = Binding {
            partition: intent.identity.partition,
            owner: ctx.token(),
            assignment: AssignmentGeneration::new(1).unwrap(),
            config: intent.config_revision,
            epoch: intent.creation_epoch,
        };
        let input = AuthorityInput::new(
            root.identity(),
            intent.identity,
            binding.assignment,
            binding.config,
            binding.epoch,
            intent.catalog_revision,
            expected.incarnation,
            intent.operation,
            AuthorityLifecycle::Preparing,
        )
        .map_err(error)?;
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes.insert(&ctx, binding.clone()).map_err(error)?;
        let owner = PartitionOwner::bind(
            &ctx,
            root.try_clone().map_err(error)?,
            routes
                .claim_storage(&ctx, binding.partition)
                .map_err(error)?,
            input,
            TopicLimits {
                native_bytes: 1048576,
                expanded_bytes: 16777216,
                records: 65536,
            },
        )
        .map_err(error)?;
        let known = KnownProducerAuthority::catalog(&owner, producers).map_err(error)?;
        let grant =
            CreationGrant::from_catalog(&ctx, &owner, receipt).map_err(|(_, e)| error(e))?;
        let permit = owner
            .prepare_empty(grant, &io)
            .map_err(|(_, _, e)| error(e))?;
        let receipt = permit.execute();
        let prepared = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(|e| error(e.error))?;
        drop(receipt);
        let handle = AppendHandle::start_known(prepared, io.clone(), known)
            .await
            .map_err(|e| error(e.error))?;
        handle.ready().await.map_err(error)?;
        async fn proof(
            ctx: &ShardContext,
            handle: &AppendHandle,
            pid: i64,
            epoch: i16,
            sequence: i32,
        ) -> Result<crate::cpu::ValidatedNative, WorkerError> {
            let source = include_bytes!("../../tools/codec-fixtures/vectors/java-lz4.batch");
            let mut bytes = crate::buffer::OwnedBuffer::try_zeroed(
                ctx.memory().pool(Pool::Ingress),
                source.len(),
            )
            .map_err(error)?;
            bytes.as_mut_slice().copy_from_slice(source);
            bytes.as_mut_slice()[43..51].copy_from_slice(&pid.to_be_bytes());
            bytes.as_mut_slice()[51..53].copy_from_slice(&epoch.to_be_bytes());
            bytes.as_mut_slice()[53..57].copy_from_slice(&sequence.to_be_bytes());
            let crc = crc32c::crc32c(&bytes.as_slice()[21..]);
            bytes.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
            let bytes = bytes
                .try_share(ctx.memory().pool(Pool::Ingress))
                .map_err(|(_, e)| error(e))?;
            let result = handle
                .validate_native(bytes, 0..source.len())
                .map_err(|(_, _, e)| error(e))?
                .await
                .into_value(ctx)
                .map_err(error)?;
            match result {
                crate::cpu::CpuValue::Native(Ok(proof)) => Ok(proof),
                _ => Err(error("native proof")),
            }
        }
        let first = handle
            .submit(
                proof(&ctx, &handle, 0, 1, 0).await?,
                binding.clone(),
                Instant::now() + WAIT,
            )
            .map_err(|(_, e)| error(e))?
            .await
            .map_err(|e| error(e.error))?;
        assert_eq!((first.base_offset, first.last_offset), (0, 2));
        for (pid, epoch, sequence, closed) in [(0, 0, 3, false), (1, 1, 0, false), (0, 1, 3, true)]
        {
            if closed {
                c.close();
            }
            let rejected = handle.submit(
                proof(&ctx, &handle, pid, epoch, sequence).await?,
                binding.clone(),
                Instant::now() + WAIT,
            );
            let rejected = match rejected {
                Ok(ticket) => ticket.await.expect_err("authority refusal"),
                Err((proof, error)) => {
                    assert!(closed, "only catalog closure may refuse before membership");
                    crate::storage::append::AppendRejection {
                        error,
                        native: Some(proof),
                    }
                }
            };
            match (pid, closed) {
                (_, true) => assert!(matches!(
                    rejected.error,
                    AppendError::Ownership(StorageError::Scope)
                )),
                (1, _) => assert!(matches!(
                    rejected.error,
                    AppendError::Ownership(StorageError::UnknownProducer)
                )),
                _ => assert!(matches!(
                    rejected.error,
                    AppendError::Reducer(ReducerError::Epoch)
                )),
            }
            assert_eq!(handle.frontiers().c, 3);
            assert_eq!(handle.frontiers().a, 3);
        }
        drop(handle);
        drop(c);
        Ok(())
    });
}

#[test]
fn coordinator_catalog_role_consumption_fences_supplied_owner_and_preexisting_proof() {
    coordinator_catalog_role_consumption(false);
}
#[test]
fn coordinator_catalog_role_credit_pressure_preserves_receipt_and_retry() {
    coordinator_catalog_role_consumption(true);
}
fn coordinator_catalog_role_consumption(exhaust_role_credit: bool) {
    let f = Fixture::new();
    f.run(move |ctx, path| async move {
        let (root, io, c, v) = start(
            &ctx,
            &path,
            OpenMode::Format {
                identity: identity(),
                internal_topic: definition("__coordinator", 44, 1, 1),
            },
        )
        .await?;
        let expected = v.preconditions();
        drop(v);
        let CatalogResult::Creation(mut receipt) = call(
            &c,
            Command::RecoverCreation {
                expected,
                topic: TopicId::new(44).unwrap(),
                partition: 0,
                operation: [1; 16],
            },
        )
        .await?
        else {
            panic!()
        };
        let intent = *receipt.intent();
        let binding = Binding {
            partition: intent.identity.partition,
            owner: ctx.token(),
            assignment: AssignmentGeneration::new(1).unwrap(),
            config: intent.config_revision,
            epoch: intent.creation_epoch,
        };
        let authority = AuthorityInput::new(
            root.identity(),
            intent.identity,
            binding.assignment,
            binding.config,
            binding.epoch,
            intent.catalog_revision,
            expected.incarnation,
            intent.operation,
            AuthorityLifecycle::Preparing,
        )
        .map_err(error)?;
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes.insert(&ctx, binding.clone()).map_err(error)?;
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
        assert!(owner.coordinator_role().is_err());
        if exhaust_role_credit {
            let namespace = || {
                let mut entries: Vec<_> = std::fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect();
                entries.sort();
                entries
            };
            let before = namespace();
            let fence = std::sync::Arc::as_ptr(&receipt.fence);
            let observed_revision = receipt.observed_revision;
            let budget = ctx.memory().pool(Pool::Native);
            let held = budget
                .try_reserve(Capacity::new(budget.limit().bytes - budget.used().bytes, 0))
                .map_err(error)?;
            assert!(matches!(
                owner.install_catalog_role(&receipt),
                Err(crate::storage::StorageError::Pressure(_))
            ));
            let (returned, refusal) = match CreationGrant::from_catalog(&ctx, &owner, receipt) {
                Ok(_) => panic!("unfunded catalog role accepted"),
                Err(refusal) => refusal,
            };
            assert!(matches!(
                refusal,
                crate::storage::creation::CreationError::Pressure(_)
            ));
            assert_eq!(std::sync::Arc::as_ptr(&returned.fence), fence);
            assert_eq!(returned.observed_revision, observed_revision);
            assert_eq!(returned.intent().identity, intent.identity);
            assert_eq!(returned.intent().operation, intent.operation);
            assert!(returned.root.same_root(&root));
            assert!(returned.current());
            assert!(owner.coordinator_role().is_err());
            assert_eq!(namespace(), before);
            receipt = returned;
            drop(held);
            // Retry consumes the exact returned receipt after role credit is available.
            owner.install_catalog_role(&receipt).map_err(error)?;
            assert_eq!(owner.coordinator_role().map_err(error)?, Some((0, 1)));
            assert_eq!(namespace(), before);
        }
        let bytes = include_bytes!("../../tools/codec-fixtures/vectors/java-none.batch");
        let mut input =
            crate::buffer::OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                .map_err(error)?;
        input.as_mut_slice().copy_from_slice(bytes);
        let input = input
            .try_share(ctx.memory().pool(Pool::Ingress))
            .map_err(|(_, e)| error(e))?;
        let result = owner
            .validate_native(input, 0..bytes.len())
            .map_err(|(_, _, e)| error(e))?
            .await
            .into_value(&ctx)
            .map_err(error)?;
        let crate::cpu::CpuValue::Native(Ok(proof)) = result else {
            panic!()
        };
        assert!(owner.check_native(&proof, &binding).is_err());
        owner.install_catalog_role(&receipt).map_err(error)?;
        owner.install_catalog_role(&receipt).map_err(error)?;
        assert_eq!(owner.coordinator_role().map_err(error)?, Some((0, 1)));
        let original = receipt.internal_topic;
        receipt.internal_topic = TopicId::new(999).unwrap();
        assert!(owner.install_catalog_role(&receipt).is_err());
        receipt.internal_topic = original;
        let grant =
            CreationGrant::from_catalog(&ctx, &owner, receipt).map_err(|(_, e)| error(e))?;
        assert!(owner.check_native(&proof, &binding).is_err());
        drop(proof);
        let response = owner
            .prepare_empty(grant, &io)
            .map_err(|(_, _, e)| error(e))?
            .execute();
        let prepared = response
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(|e| error(e.error))?;
        drop(response);
        let evidence = *prepared.evidence();
        let v = view(
            call(
                &c,
                Command::RecordPrepared {
                    expected,
                    operation: [6; 16],
                    evidence,
                },
            )
            .await?,
        );
        let current = v.preconditions();
        drop(v);
        let v = view(
            call(
                &c,
                Command::ActivateTopic {
                    expected: current,
                    topic: TopicId::new(44).unwrap(),
                    operation: [7; 16],
                    receipts: vec![evidence],
                },
            )
            .await?,
        );
        let current = v.preconditions();
        drop(v);
        drop(prepared);
        drop(routes);
        let CatalogResult::Storage(storage) = call(
            &c,
            Command::RecoverStorage {
                expected: current,
                topic: TopicId::new(44).unwrap(),
                partition: 0,
                operation: [1; 16],
            },
        )
        .await?
        else {
            panic!()
        };
        let binding = Binding {
            partition: intent.identity.partition,
            owner: ctx.token(),
            assignment: AssignmentGeneration::new(2).unwrap(),
            config: intent.config_revision,
            epoch: storage.epoch(),
        };
        let authority = AuthorityInput::new(
            root.identity(),
            intent.identity,
            binding.assignment,
            binding.config,
            binding.epoch,
            intent.catalog_revision,
            current.incarnation,
            intent.operation,
            AuthorityLifecycle::Active,
        )
        .map_err(error)?;
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes.insert(&ctx, binding.clone()).map_err(error)?;
        let recovered_owner = PartitionOwner::bind(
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
        assert!(recovered_owner.coordinator_role().is_err());
        let epoch = crate::storage::authority::EpochGrant::catalog(&recovered_owner, storage)
            .map_err(error)?;
        assert_eq!(
            recovered_owner.coordinator_role().map_err(error)?,
            Some((0, 1))
        );
        drop(epoch);
        drop(recovered_owner);
        drop(routes);
        drop(c);
        drop(root);
        drop(io);
        Ok(())
    });
}
