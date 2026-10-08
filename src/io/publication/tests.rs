use super::*;
use crate::{
    config::BrokerConfig,
    runtime::Foundation,
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::Duration,
};
const WAIT: Duration = Duration::from_secs(10);
/// Qualification-only owner pause after a real completed fsync. This is a
/// controlled lost-stage/path-replacement boundary, not a physical kernel stall.
pub(super) struct AfterSyncPause {
    started: mpsc::SyncSender<()>,
    ready: Arc<std::sync::atomic::AtomicBool>,
}
impl AfterSyncPause {
    pub(super) async fn wait(self) {
        self.started.try_send(()).unwrap();
        let deadline = std::time::Instant::now() + WAIT;
        while !self.ready.load(Ordering::Acquire) {
            assert!(std::time::Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
pub(in crate::io) fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
pub(in crate::io) struct Fixture(pub(in crate::io) PathBuf);
impl Fixture {
    pub(in crate::io) fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "kascada-publication-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    pub(in crate::io) fn run<F, U>(&self, f: F)
    where
        F: Fn(ShardContext, PathBuf) -> U + Send + Sync + 'static,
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
        let path = self.0.clone();
        let f = Arc::new(f);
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
        let drain = foundation.drain(WAIT).unwrap();
        assert!(drain.failure.is_none(), "{:?}", drain.failure);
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
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
        let old = self.0.with_extension("old");
        if old.exists() {
            std::fs::remove_dir_all(old).unwrap();
        }
    }
}
pub(in crate::io) async fn directory(
    ctx: &ShardContext,
    path: &Path,
) -> Result<(RootLease, Rc<IoAdapter>, DirectoryHandle), WorkerError> {
    let io = IoAdapter::new(ctx).map_err(error)?;
    let receipt = RootLease::acquire(ctx, &io, path).map_err(error)?;
    let root = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    let receipt = io.root_directory(&root).map_err(error)?;
    let dir = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    Ok((root, io, dir))
}
pub(super) fn input(ctx: &ShardContext, bytes: &[u8]) -> OwnedBuffer {
    let mut buffer =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), bytes.len()).unwrap();
    buffer.as_mut_slice().copy_from_slice(bytes);
    buffer
}
pub(super) fn plan(
    io: &Rc<IoAdapter>,
    dir: &DirectoryHandle,
    ancestors: &[&str],
    temporary: &str,
    final_name: &str,
    policy: PublicationPolicy,
    bytes: &[u8],
) -> PublicationPermit {
    io.prepare_publication(
        dir,
        ancestors,
        temporary,
        final_name,
        policy,
        input(&io.ctx, bytes),
    )
    .unwrap_or_else(|(_, error)| panic!("{error}"))
}

#[test]
fn namespace_publication_reopens_exact_bytes_and_deliberately_replaces_state() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let p = plan(
            &io,
            &dir,
            &["topic", "partition"],
            ".segment-1.tmp",
            "segment-1",
            PublicationPolicy::NewGeneration,
            b"canonical segment bytes",
        );
        let receipt = p.execute();
        let result = receipt.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(result.bytes_completed, 23);
        assert_eq!(result.buffer.as_slice(), b"canonical segment bytes");
        let artifact = result.result.map_err(|e| error(e.error))?;
        assert!(artifact.directory.same_root(&dir));
        let p = plan(
            &io,
            &artifact.directory,
            &[],
            ".state-1.tmp",
            "partition.state",
            PublicationPolicy::NewPartitionState,
            b"state revision one",
        );
        let r = p.execute();
        let result = r.wait().map_err(error)?.await.map_err(error)?;
        let state = result.result.map_err(|e| error(e.error))?;
        let predecessor =
            StatePredecessor::capture(&artifact.directory, &state.file).map_err(error)?;
        let p = io
            .prepare_state_replacement(
                &artifact.directory,
                ".state-2.tmp",
                input(&ctx, b"state revision two"),
                predecessor,
            )
            .unwrap_or_else(|(_, _, e)| panic!("{e}"));
        let r = p.execute();
        let result = r.wait().map_err(error)?.await.map_err(error)?;
        result.result.map_err(|e| error(e.error))?;
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("topic/partition/segment-1")).unwrap(),
        b"canonical segment bytes"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("topic/partition/partition.state")).unwrap(),
        b"state revision two"
    );
    assert!(!fixture.0.join("topic/partition/.segment-1.tmp").exists());
}

#[test]
fn generation_collision_preserves_old_file_and_retains_new_artifact_for_reconciliation() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("segment-1"), b"existing generation").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let p = plan(
            &io,
            &dir,
            &[],
            ".segment-1.tmp",
            "segment-1",
            PublicationPolicy::NewGeneration,
            b"new bytes",
        );
        let r = p.execute();
        let result = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(result.bytes_completed, 9);
        let failure = match result.result {
            Err(failure) => failure,
            Ok(_) => panic!("overwrote immutable name"),
        };
        assert_eq!(failure.stage, PublicationStage::Rename);
        assert_eq!(failure.error.raw_os_error(), Some(libc::EEXIST));
        assert!(failure.mutation_attempted);
        assert!(failure.artifact.is_some());
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("segment-1")).unwrap(),
        b"existing generation"
    );
    assert_eq!(
        std::fs::read(fixture.0.join(".segment-1.tmp")).unwrap(),
        b"new bytes"
    );
}

#[test]
fn whole_plan_refuses_before_mutation_and_returns_original_buffer_under_ready_job_pressure() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let first = plan(
            &io,
            &dir,
            &[],
            ".one.tmp",
            "one",
            PublicationPolicy::NewGeneration,
            b"one",
        );
        let second = plan(
            &io,
            &dir,
            &[],
            ".two.tmp",
            "two",
            PublicationPolicy::NewGeneration,
            b"two",
        );
        assert_eq!(io.snapshot().sync_jobs.current.items, 2);
        assert_eq!(io.snapshot().sync_capacity, 2);
        assert_eq!(io.snapshot().sync_active, 0);
        let jobs = ctx.counts().budget(Count::FileJobs);
        let _pressure = jobs
            .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
            .unwrap();
        let before = ctx.counts().budget(Count::FileDescriptors).used();
        let buffer = input(&ctx, b"returned original buffer");
        let (buffer, refusal) = match io.prepare_publication(
            &dir,
            &["never-created"],
            ".three.tmp",
            "three",
            PublicationPolicy::NewGeneration,
            buffer,
        ) {
            Err(e) => e,
            Ok(_) => panic!("ignored ready-job pressure"),
        };
        assert!(matches!(
            refusal,
            IoError::Admission(ReserveError::Exhausted)
        ));
        assert_eq!(buffer.as_slice(), b"returned original buffer");
        assert_eq!(ctx.counts().budget(Count::FileDescriptors).used(), before);
        // An accepted plan completes while every remaining ready-job count is
        // occupied. It borrows existing shared sync capacity, with no new admission.
        let receipt = first.execute();
        let result = receipt.wait().map_err(error)?.await.map_err(error)?;
        result.result.map_err(|e| error(e.error))?;
        drop(second);
        Ok(())
    });
    assert_eq!(std::fs::read(fixture.0.join("one")).unwrap(), b"one");
    assert!(!fixture.0.join("two").exists());
    assert!(!fixture.0.join("never-created").exists());
}

#[test]
fn reusable_sync_capacity_pressure_refuses_adapter_before_any_namespace_work() {
    let fixture = Fixture::new();
    fixture.run(|ctx, _path| async move {
        let sync = ctx.counts().budget(Count::SyncJobs);
        let held = sync
            .try_reserve(Capacity::new(0, sync.limit().items - sync.used().items))
            .unwrap();
        let before = sync.used();
        assert!(matches!(
            IoAdapter::new(&ctx),
            Err(IoError::Admission(ReserveError::Exhausted))
        ));
        assert_eq!(sync.used(), before);
        assert_eq!(ctx.file_helpers().snapshot().outstanding, 0);
        drop(held);
        // Construction refusal returned the singleton and every partial pool
        // claim; retry succeeds before any file operation has been submitted.
        let io = IoAdapter::new(&ctx).map_err(error)?;
        assert_eq!(io.snapshot().sync_capacity, 2);
        assert_eq!(io.snapshot().sync_active, 0);
        assert_eq!(io.snapshot().jobs.current.items, 0);
        Ok(())
    });
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn accepted_cancellation_does_not_cancel_publication_or_release_live_resources() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let p = plan(
            &io,
            &dir,
            &["cancelled"],
            ".one.tmp",
            "one",
            PublicationPolicy::NewGeneration,
            b"accepted without waiting",
        );
        drop(p.execute());
        assert_eq!(io.snapshot().sync_capacity, 2);
        assert_eq!(io.snapshot().sync_active, 0);
        assert!(io.snapshot().jobs.current.items >= 1);
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("cancelled/one")).unwrap(),
        b"accepted without waiting"
    );
}

#[test]
fn symlink_ancestor_is_rejected_and_existing_temporary_is_never_truncated() {
    let fixture = Fixture::new();
    std::os::unix::fs::symlink(".", fixture.0.join("link")).unwrap();
    std::fs::write(fixture.0.join(".existing.tmp"), b"must survive").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        for (ancestors, temporary, expected_stage) in [
            (
                &["link"][..],
                ".new.tmp",
                PublicationStage::AncestorCreation,
            ),
            (
                &[][..],
                ".existing.tmp",
                PublicationStage::ExclusiveCreation,
            ),
        ] {
            let p = plan(
                &io,
                &dir,
                ancestors,
                temporary,
                "one",
                PublicationPolicy::NewGeneration,
                b"new bytes",
            );
            let r = p.execute();
            let result = r.wait().map_err(error)?.await.map_err(error)?;
            let failure = match result.result {
                Err(failure) => failure,
                Ok(_) => panic!("unsafe namespace accepted"),
            };
            assert_eq!(failure.stage, expected_stage);
            assert_eq!(result.bytes_completed, 0);
            assert!(failure.artifact.is_none());
        }
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join(".existing.tmp")).unwrap(),
        b"must survive"
    );
    assert!(!fixture.0.join("one").exists());
    assert!(!fixture.0.join(".new.tmp").exists());
}

#[test]
fn invalid_policy_components_and_depth_refuse_without_reserving_stage_capacity() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let before = io.snapshot();
        for (ancestors, final_name, policy) in [
            (&[".."][..], "segment-1", PublicationPolicy::NewGeneration),
            (&["a"; 9][..], "segment-1", PublicationPolicy::NewGeneration),
            (
                &[][..],
                "segment-1",
                PublicationPolicy::ReplacePartitionState,
            ),
            (&[][..], "partition.state", PublicationPolicy::NewGeneration),
        ] {
            let (buffer, refusal) = match io.prepare_publication(
                &dir,
                ancestors,
                ".tmp",
                final_name,
                policy,
                input(&ctx, b"untouched"),
            ) {
                Err(e) => e,
                Ok(_) => panic!("invalid plan"),
            };
            assert!(matches!(refusal, IoError::Invalid));
            assert_eq!(buffer.as_slice(), b"untouched");
            assert_eq!(io.snapshot().jobs.current, before.jobs.current);
            assert_eq!(io.snapshot().sync_jobs.current, before.sync_jobs.current);
        }
        Ok(())
    });
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
}

/// The observer must release accepted helper work even if an assertion unwinds.
/// A helper deadline is a second safeguard if the observer never gets scheduled.
#[derive(Clone)]
struct HelperBarrier(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
impl HelperBarrier {
    fn new() -> Self {
        Self(Arc::new((
            std::sync::Mutex::new(false),
            std::sync::Condvar::new(),
        )))
    }
    fn release(&self) {
        let (mutex, condition) = &*self.0;
        *mutex.lock().unwrap_or_else(|e| e.into_inner()) = true;
        condition.notify_all();
    }
    fn wait(&self) {
        let (mutex, condition) = &*self.0;
        let ready = mutex.lock().unwrap();
        let (ready, _) = condition
            .wait_timeout_while(ready, WAIT, |ready| !*ready)
            .unwrap();
        let released = *ready;
        drop(ready);
        assert!(
            released,
            "test helper barrier was not released before its deadline"
        );
    }
}
struct ReleaseHelperBarrier(HelperBarrier);
impl Drop for ReleaseHelperBarrier {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[test]
fn helper_barrier_observer_failure_releases_accepted_work() {
    let gate = HelperBarrier::new();
    let helper_gate = gate.clone();
    let helper = std::thread::spawn(move || helper_gate.wait());
    let result = std::panic::catch_unwind(move || {
        let _release = ReleaseHelperBarrier(gate);
        panic!("injected observer failure before explicit release");
    });
    assert!(result.is_err());
    helper
        .join()
        .expect("observer failure stranded accepted helper work");
}

#[test]
fn helper_barrier_exposes_no_early_completion_and_cancellation_keeps_accepted_work() {
    let fixture = Fixture::new();
    let gate = HelperBarrier::new();
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let (pending_tx, pending_rx) = mpsc::sync_channel(1);
    let host_gate = gate.clone();
    let host_path = fixture.0.clone();
    let observer = std::thread::spawn(move || {
        let _release = ReleaseHelperBarrier(host_gate);
        started_rx.recv_timeout(WAIT).unwrap();
        pending_rx.recv_timeout(WAIT).unwrap();
        assert!(!host_path.join("delayed").exists());
    });
    fixture.run(move |ctx, path| {
        let gate = gate.clone();
        let started_tx = started_tx.clone();
        let pending_tx = pending_tx.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            // Outstanding==2 must identify the fixture gate and publication,
            // not a root/directory helper tail left over from setup. Retain only
            // the root lifetime task before introducing controlled contention.
            let deadline = std::time::Instant::now() + WAIT;
            loop {
                ctx.reap_bounded()?;
                let owner = ctx.snapshot();
                if owner.tasks == 1
                    && owner.helpers.outstanding == 0
                    && io.snapshot().jobs.current.items == 0
                {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "publication fixture setup did not retire: {owner:?}"
                );
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let permit = plan(
                &io,
                &dir,
                &["delayed"],
                ".one.tmp",
                "one",
                PublicationPolicy::NewGeneration,
                b"accepted behind helper barrier",
            );
            // Qualification-only helper contention, not a claimed kernel stall.
            let mut helper = move || {
                started_tx.try_send(()).unwrap();
                gate.wait();
            };
            let deadline = std::time::Instant::now() + WAIT;
            loop {
                match ctx.file_helpers().dispatch(helper) {
                    Ok(()) => break,
                    Err(compio::driver::DispatchError(returned)) => {
                        helper = returned;
                        assert!(
                            std::time::Instant::now() < deadline,
                            "test helper admission deadline"
                        );
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
            let receipt = permit.execute();
            let deadline = std::time::Instant::now() + WAIT;
            while ctx.file_helpers().snapshot().outstanding != 2 {
                assert!(std::time::Instant::now() < deadline);
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let mut wait = receipt.wait().map_err(error)?;
            poll_fn(|cx| {
                assert!(matches!(Pin::new(&mut wait).poll(cx), Poll::Pending));
                Poll::Ready(())
            })
            .await;
            drop(wait);
            drop(receipt);
            assert_eq!(io.snapshot().sync_capacity, 2);
            assert_eq!(io.snapshot().sync_active, 1);
            pending_tx.try_send(()).map_err(error)?;
            Ok(())
        }
    });
    observer.join().unwrap();
    assert_eq!(
        std::fs::read(fixture.0.join("delayed/one")).unwrap(),
        b"accepted behind helper barrier"
    );
}

#[test]
fn replaced_root_path_refuses_before_creation_in_both_old_and_new_namespaces() {
    use std::sync::atomic::AtomicBool;
    let fixture = Fixture::new();
    let (tx, rx) = mpsc::sync_channel(1);
    let ready = Arc::new(AtomicBool::new(false));
    let host_ready = ready.clone();
    let host_path = fixture.0.clone();
    let host = std::thread::spawn(move || {
        rx.recv_timeout(WAIT).unwrap();
        std::fs::rename(&host_path, host_path.with_extension("old")).unwrap();
        std::fs::create_dir(&host_path).unwrap();
        host_ready.store(true, Ordering::Release);
    });
    fixture.run(move |ctx, path| {
        let tx = tx.clone();
        let ready = ready.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let permit = plan(
                &io,
                &dir,
                &["must-not-exist"],
                ".one.tmp",
                "one",
                PublicationPolicy::NewGeneration,
                b"not published",
            );
            tx.try_send(()).map_err(error)?;
            let deadline = std::time::Instant::now() + WAIT;
            while !ready.load(Ordering::Acquire) {
                assert!(std::time::Instant::now() < deadline);
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let receipt = permit.execute();
            let result = receipt.wait().map_err(error)?.await.map_err(error)?;
            let failure = match result.result {
                Err(failure) => failure,
                Ok(_) => panic!("replaced root pathname accepted"),
            };
            assert_eq!(failure.stage, PublicationStage::RootVerification);
            assert_eq!(failure.error.raw_os_error(), Some(libc::ESTALE));
            assert!(!failure.mutation_attempted);
            assert_eq!(result.bytes_completed, 0);
            Ok(())
        }
    });
    host.join().unwrap();
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
    assert_eq!(
        std::fs::read_dir(fixture.0.with_extension("old"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn three_file_bundle_uses_one_serial_sync_allowance_and_one_pinned_destination() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let other = plan(
            &io,
            &dir,
            &[],
            ".unused.tmp",
            "unused",
            PublicationPolicy::NewGeneration,
            b"unused",
        );
        let descriptors = ctx.counts().budget(Count::FileDescriptors).used().items;
        let permit = io
            .prepare_publication_bundle(
                &dir,
                &["topic", "partition"],
                [
                    Some(PublicationFile {
                        temporary: ".segment-1.tmp",
                        final_name: "segment-1",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"segment"),
                    }),
                    Some(PublicationFile {
                        temporary: ".checkpoint-2.tmp",
                        final_name: "checkpoint-2",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"checkpoint"),
                    }),
                    Some(PublicationFile {
                        temporary: ".state.tmp",
                        final_name: "partition.state",
                        policy: PublicationPolicy::NewPartitionState,
                        buffer: input(&ctx, b"state"),
                    }),
                ],
            )
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        assert_eq!(io.snapshot().sync_jobs.current.items, 2);
        assert_eq!(io.snapshot().sync_active, 0);
        // Two common descendants, three files, one reusable verification FD.
        assert_eq!(
            ctx.counts().budget(Count::FileDescriptors).used().items - descriptors,
            6
        );
        let descriptor_budget = ctx.counts().budget(Count::FileDescriptors);
        let remaining = descriptor_budget.snapshot().limit.items - descriptor_budget.used().items;
        let _pressure = descriptor_budget
            .try_reserve(Capacity::new(0, remaining))
            .unwrap();
        let r = permit.execute();
        let result = r.wait().map_err(error)?.await.map_err(error)?;
        for (index, file) in result.files.iter().enumerate() {
            if let Some(file) = file
                && let Err(failure) = &file.result
            {
                panic!(
                    "bundle file {index} failed at {:?}: {}",
                    failure.stage, failure.error
                );
            }
        }
        assert_eq!(result.succeeded, 3);
        assert!(result.mutation_attempted);
        assert!(result.untouched.iter().all(Option::is_none));
        let mut destination: Option<PublishedFile> = None;
        for completed in result.files {
            let completed = completed.expect("all files completed");
            let artifact = completed.result.map_err(|e| error(e.error))?;
            if let Some(previous) = &destination {
                assert!(std::ptr::eq(
                    artifact.directory.file.core.get(),
                    previous.directory.file.core.get()
                ));
            } else {
                destination = Some(artifact);
            }
        }
        drop(other);
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("topic/partition/segment-1")).unwrap(),
        b"segment"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("topic/partition/checkpoint-2")).unwrap(),
        b"checkpoint"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("topic/partition/partition.state")).unwrap(),
        b"state"
    );
    assert!(!fixture.0.join("unused").exists());
}

#[test]
fn bundle_stops_on_failure_preserving_prior_files_current_artifact_and_untouched_state() {
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.0.join("partition")).unwrap();
    std::fs::write(
        fixture.0.join("partition/checkpoint-2"),
        b"existing checkpoint",
    )
    .unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let permit = io
            .prepare_publication_bundle(
                &dir,
                &["partition"],
                [
                    Some(PublicationFile {
                        temporary: ".segment.tmp",
                        final_name: "segment-1",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"segment"),
                    }),
                    Some(PublicationFile {
                        temporary: ".checkpoint.tmp",
                        final_name: "checkpoint-2",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"new checkpoint"),
                    }),
                    Some(PublicationFile {
                        temporary: ".state.tmp",
                        final_name: "partition.state",
                        policy: PublicationPolicy::NewPartitionState,
                        buffer: input(&ctx, b"untouched state"),
                    }),
                ],
            )
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let r = permit.execute();
        let mut result = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(result.succeeded, 1);
        assert!(result.mutation_attempted);
        assert!(result.files[0].as_ref().unwrap().result.is_ok());
        let second = result.files[1].take().unwrap();
        let failure = match second.result {
            Err(e) => e,
            Ok(_) => panic!("collision overwritten"),
        };
        assert_eq!(failure.stage, PublicationStage::Rename);
        assert!(failure.artifact.is_some());
        assert!(result.files[2].is_none());
        assert_eq!(
            result.untouched[2].as_ref().unwrap().as_slice(),
            b"untouched state"
        );
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition/segment-1")).unwrap(),
        b"segment"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("partition/checkpoint-2")).unwrap(),
        b"existing checkpoint"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("partition/.checkpoint.tmp")).unwrap(),
        b"new checkpoint"
    );
    assert!(!fixture.0.join("partition/partition.state").exists());
    assert!(!fixture.0.join("partition/.state.tmp").exists());
}

#[test]
fn root_replacement_after_file_sync_reports_mutation_and_retains_synced_temp_artifact() {
    use std::sync::atomic::AtomicBool;
    let fixture = Fixture::new();
    let (started, rx) = mpsc::sync_channel(1);
    let ready = Arc::new(AtomicBool::new(false));
    let host_ready = ready.clone();
    let host_path = fixture.0.clone();
    let host = std::thread::spawn(move || {
        rx.recv_timeout(WAIT).unwrap();
        std::fs::rename(&host_path, host_path.with_extension("old")).unwrap();
        std::fs::create_dir(&host_path).unwrap();
        host_ready.store(true, Ordering::Release);
    });
    fixture.run(move |ctx, path| {
        let started = started.clone();
        let ready = ready.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let mut permit = plan(
                &io,
                &dir,
                &["partition"],
                ".one.tmp",
                "one",
                PublicationPolicy::NewGeneration,
                b"synced temporary bytes",
            );
            permit.resources.after_file_sync = Some(AfterSyncPause { started, ready });
            let r = permit.execute();
            let result = r.wait().map_err(error)?.await.map_err(error)?;
            assert_eq!(result.bytes_completed, b"synced temporary bytes".len());
            let failure = match result.result {
                Err(failure) => failure,
                Ok(_) => panic!("renamed root accepted after fsync"),
            };
            assert_eq!(failure.stage, PublicationStage::RootVerification);
            assert_eq!(failure.error.raw_os_error(), Some(libc::ESTALE));
            assert!(failure.mutation_attempted);
            assert!(failure.artifact.is_some());
            Ok(())
        }
    });
    host.join().unwrap();
    assert_eq!(
        std::fs::read(fixture.0.with_extension("old").join("partition/.one.tmp")).unwrap(),
        b"synced temporary bytes"
    );
    assert!(
        !fixture
            .0
            .with_extension("old")
            .join("partition/one")
            .exists()
    );
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn exact_close_observer_waits_for_all_handle_clones_and_never_steals_private_close_result() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let permit = plan(
            &io,
            &dir,
            &[],
            ".one.tmp",
            "one",
            PublicationPolicy::NewGeneration,
            b"one",
        );
        let identity = permit.file_identity().map_err(error)?;
        let r = permit.execute();
        let completed = r.wait().map_err(error)?.await.map_err(error)?;
        let (file, directory, publication) =
            completed.result.map_err(|e| error(e.error))?.into_parts();
        assert!(publication.matches(&identity));
        let observation = file.observe_close().map_err(error)?;
        assert!(matches!(
            file.observe_close(),
            Err(IoError::Admission(ReserveError::Exhausted))
        ));
        let last_handle = file.try_clone().map_err(error)?;
        drop(file);
        let mut wait = observation.wait();
        poll_fn(|cx| {
            assert!(matches!(Pin::new(&mut wait).poll(cx), Poll::Pending));
            Poll::Ready(())
        })
        .await;
        drop(last_handle);
        let close = wait.await.map_err(error)?;
        assert!(close.matches(&identity));
        close.validate_owner(&ctx).map_err(error)?;
        drop(directory);
        Ok(())
    });
    assert_eq!(std::fs::read(fixture.0.join("one")).unwrap(), b"one");
}

#[test]
fn exact_unlink_and_close_witnesses_conserve_bound_physical_disk_credits() {
    use crate::disk::DiskClass;
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let permit = io
            .prepare_publication_bundle(
                &dir,
                &[],
                [
                    Some(PublicationFile {
                        temporary: ".one.tmp",
                        final_name: "one",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"original"),
                    }),
                    Some(PublicationFile {
                        temporary: ".two.tmp",
                        final_name: "two",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"other"),
                    }),
                    None,
                ],
            )
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let [Some(first_identity), Some(second_identity), None] =
            permit.file_identities().map_err(error)?
        else {
            panic!("wrong identity inventory");
        };
        let first_pending = ctx
            .disk()
            .try_preclaim_object(DiskClass::Temporary, 8)
            .map_err(error)?
            .preclaim_destination(ctx.disk(), DiskClass::Log)
            .unwrap_or_else(|(_, e)| panic!("{e}"))
            .bind_file_identity(first_identity);
        let second_pending = ctx
            .disk()
            .try_preclaim_object(DiskClass::Temporary, 5)
            .map_err(error)?
            .preclaim_destination(ctx.disk(), DiskClass::Log)
            .unwrap_or_else(|(_, e)| panic!("{e}"))
            .bind_file_identity(second_identity);
        // Retain before the first operation that can create physical objects.
        let mut first_disk = first_pending.retain();
        let mut second_disk = second_pending.retain();
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(13, 2));
        assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 13);
        assert_eq!(ctx.disk().category_used(DiskClass::Log), 13);
        let r = permit.execute();
        let mut completed = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(completed.succeeded, 2);
        let (first, first_directory, first_publication) = completed.files[0]
            .take()
            .unwrap()
            .result
            .map_err(|e| error(e.error))?
            .into_parts();
        let (second, second_directory, second_publication) = completed.files[1]
            .take()
            .unwrap()
            .result
            .map_err(|e| error(e.error))?
            .into_parts();
        first_disk
            .resolve_published(first_publication)
            .unwrap_or_else(|_| panic!("wrong publication witness"));
        second_disk
            .resolve_published(second_publication)
            .unwrap_or_else(|_| panic!("wrong publication witness"));
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(13, 2));
        assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
        let first_close = first.observe_close().map_err(error)?;
        let permit = io
            .prepare_orphan_unlink(&first_directory, "one", &first)
            .map_err(error)?;
        let r = permit.execute();
        let namespace = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(|e| error(e.error))?;
        assert!(namespace.matches(first_disk.file_identity().unwrap()));
        // Namespace removal alone leaves both object/byte charges held.
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(13, 2));
        let last_reader = first.try_clone().map_err(error)?;
        drop(first);
        let mut close_wait = first_close.wait();
        poll_fn(|cx| {
            assert!(matches!(Pin::new(&mut close_wait).poll(cx), Poll::Pending));
            Poll::Ready(())
        })
        .await;
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(13, 2));
        drop(last_reader);
        let close = close_wait.await.map_err(error)?;
        assert!(namespace.matches_close(&close));
        let (returned_second, namespace, close) =
            second_disk.confirm_removed(namespace, close).unwrap_err();
        second_disk = returned_second;
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(13, 2));
        assert!(first_disk.confirm_removed(namespace, close).is_ok());
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(5, 1));
        let second_close = second.observe_close().map_err(error)?;
        let r = io
            .prepare_orphan_unlink(&second_directory, "two", &second)
            .map_err(error)?
            .execute();
        let namespace = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(|e| error(e.error))?;
        drop(second);
        let close = second_close.wait().await.map_err(error)?;
        assert!(second_disk.confirm_removed(namespace, close).is_ok());
        assert_eq!(ctx.disk().ordinary_used(), Capacity::ZERO);
        assert_eq!(ctx.disk().emergency_used(), Capacity::ZERO);
        assert_eq!(ctx.disk().category_used(DiskClass::Log), 0);
        Ok(())
    });
    assert!(!fixture.0.join("one").exists());
    assert!(!fixture.0.join("two").exists());
}

#[test]
fn cancelled_unlink_keeps_accepted_helper_and_exact_descriptor_lifetime() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let r = plan(
            &io,
            &dir,
            &[],
            ".one.tmp",
            "one",
            PublicationPolicy::NewGeneration,
            b"one",
        )
        .execute();
        let completed = r.wait().map_err(error)?.await.map_err(error)?;
        let (file, directory, _) = completed.result.map_err(|e| error(e.error))?.into_parts();
        let identity = file.identity().map_err(error)?;
        let close = file.observe_close().map_err(error)?;
        let cleanup = io
            .prepare_orphan_unlink(&directory, "one", &file)
            .map_err(error)?;
        drop(cleanup.execute());
        assert_eq!(io.snapshot().sync_capacity, 2);
        assert_eq!(io.snapshot().sync_active, 0);
        assert!(io.snapshot().jobs.current.items >= 1);
        drop(file);
        let witness = close.wait().await.map_err(error)?;
        assert!(witness.matches(&identity));
        Ok(())
    });
    assert!(!fixture.0.join("one").exists());
}

#[test]
fn no_create_reconciliation_and_wrong_inode_or_symlink_unlink_never_mutate_namespace() {
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.0.join("existing")).unwrap();
    std::fs::write(fixture.0.join("existing/one"), b"one").unwrap();
    std::fs::write(fixture.0.join("existing/two"), b"two").unwrap();
    std::os::unix::fs::symlink("one", fixture.0.join("existing/link")).unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, root_directory) = directory(&ctx, &path).await?;
        let r = io
            .open_descendant_directory(&root_directory, &["missing"])
            .map_err(error)?;
        let missing = r.wait().map_err(error)?.await.map_err(error)?;
        assert!(
            matches!(missing, Err(IoError::System(e)) if e.raw_os_error() == Some(libc::ENOENT))
        );
        let r = io
            .open_descendant_directory(&root_directory, &["existing"])
            .map_err(error)?;
        let directory = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let r = io
            .open_directory_file(&directory, "absent")
            .map_err(error)?;
        assert!(
            matches!(r.wait().map_err(error)?.await.map_err(error)?, Err(IoError::System(e))
            if e.raw_os_error() == Some(libc::ENOENT))
        );
        let r = io.open_directory_file(&directory, "one").map_err(error)?;
        let source = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        for (name, errno) in [("two", libc::ESTALE), ("link", libc::EINVAL)] {
            let r = io
                .prepare_orphan_unlink(&directory, name, &source)
                .map_err(error)?
                .execute();
            let failure = match r.wait().map_err(error)?.await.map_err(error)? {
                Err(e) => e,
                Ok(_) => panic!("foreign inode removed"),
            };
            assert_eq!(failure.stage, UnlinkStage::IdentityVerification);
            assert_eq!(failure.error.raw_os_error(), Some(errno));
            assert!(!failure.namespace_may_have_changed);
        }
        let buffer = input(&ctx, b"\0\0\0");
        let r = io
            .read_at(&source, buffer, 0)
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let result = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(result.buffer.as_slice(), b"one");
        let r = io.sync(&source, false).map_err(error)?;
        r.wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let r = io.sync_directory(&directory).map_err(error)?;
        r.wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("existing/one")).unwrap(),
        b"one"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("existing/two")).unwrap(),
        b"two"
    );
    assert!(fixture.0.join("existing/link").is_symlink());
    assert!(!fixture.0.join("missing").exists());
    assert!(!fixture.0.join("existing/absent").exists());
}

#[test]
fn hardlinked_orphan_is_rejected_before_unlink_and_no_retirement_witness_is_fabricated() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("one"), b"one").unwrap();
    std::fs::hard_link(fixture.0.join("one"), fixture.0.join("another-link")).unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let r = io.open_directory_file(&dir, "one").map_err(error)?;
        let file = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let r = io
            .prepare_orphan_unlink(&dir, "one", &file)
            .map_err(error)?
            .execute();
        let failure = match r.wait().map_err(error)?.await.map_err(error)? {
            Err(e) => e,
            Ok(_) => panic!("multiple-link file treated as retired"),
        };
        assert_eq!(failure.error.raw_os_error(), Some(libc::EMLINK));
        assert!(!failure.namespace_may_have_changed);
        Ok(())
    });
    assert!(fixture.0.join("one").exists());
    assert!(fixture.0.join("another-link").exists());
}

#[test]
fn private_owned_orchestration_waits_for_nested_publication_without_holding_io_lane() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let permit = plan(
            &io,
            &dir,
            &[],
            ".one.tmp",
            "one",
            PublicationPolicy::NewGeneration,
            b"one",
        );
        let output = io.precharge_owned().map_err(error)?;
        let task = ctx.reserve_task(64 * 1024).map_err(error)?;
        let r = io.start_owned(output, task, async move {
            let r = permit.execute();
            r.wait().expect("one nested waiter").await
        });
        assert_eq!(io.snapshot().lane_running, 0);
        let nested = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        assert!(nested.result.is_ok());
        Ok(())
    });
    assert_eq!(std::fs::read(fixture.0.join("one")).unwrap(), b"one");
}

#[test]
fn exclusive_initial_state_and_each_single_file_failure_preserve_uncertainty() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("partition.state"), b"old").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let r = plan(
            &io,
            &dir,
            &[],
            ".state.tmp",
            "partition.state",
            PublicationPolicy::NewPartitionState,
            b"new",
        )
        .execute();
        let completed = r.wait().map_err(error)?.await.map_err(error)?;
        let failure = completed
            .result
            .err()
            .expect("initial state cannot replace");
        assert_eq!(failure.stage, PublicationStage::Rename);
        assert_eq!(failure.error.raw_os_error(), Some(libc::EEXIST));
        for (i, fault) in [
            FixturePublicationFault::AncestorSync,
            FixturePublicationFault::Write,
            FixturePublicationFault::FileSync,
            FixturePublicationFault::Rename,
            FixturePublicationFault::DirectorySync,
        ]
        .into_iter()
        .enumerate()
        {
            let temporary = format!(".failure-{i}");
            let final_name = format!("failure-{i}");
            let permit = plan(
                &io,
                &dir,
                &["child"],
                &temporary,
                &final_name,
                PublicationPolicy::NewGeneration,
                b"payload",
            )
            .fixture_fail(fault);
            let r = permit.execute();
            let completed = r.wait().map_err(error)?.await.map_err(error)?;
            let failure = completed
                .result
                .err()
                .expect("injected actual boundary failure");
            assert!(failure.mutation_attempted);
            assert_eq!(failure.error.raw_os_error(), Some(libc::EIO));
        }
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"old"
    );
}

#[test]
fn single_file_pause_retains_accepted_work_after_dropped_interest() {
    let fixture = Fixture::new();
    let gate = FixturePublicationGate::new();
    let host_gate = gate.clone();
    let host = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + WAIT;
        while !host_gate.entered() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        host_gate.release();
    });
    fixture.run(move |ctx, path| {
        let gate = gate.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let mut permit = plan(
                &io,
                &dir,
                &[],
                ".pause.tmp",
                "pause",
                PublicationPolicy::NewGeneration,
                b"payload",
            );
            permit.fixture_pause_after(FixturePublicationBoundary::Write, gate);
            drop(permit.execute());
            Ok(())
        }
    });
    host.join().unwrap();
    assert_eq!(std::fs::read(fixture.0.join("pause")).unwrap(), b"payload");
}

#[test]
fn serial_reconciliation_preclaims_one_lane_and_releases_exact_orphan_refs() {
    use crate::io::{ExistingFile, OrphanFile};
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.0.join("partition")).unwrap();
    std::fs::write(fixture.0.join("partition/known"), b"known").unwrap();
    std::fs::write(fixture.0.join("partition/.orphan"), b"orphan").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, root) = directory(&ctx, &path).await?;
        let r = io
            .open_descendant_directory(&root, &["partition"])
            .map_err(error)?;
        let dir = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let r = io.open_directory_file(&dir, "known").map_err(error)?;
        let known = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let r = io.open_directory_file(&dir, ".orphan").map_err(error)?;
        let orphan = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let known_id = known.identity().map_err(error)?;
        let orphan_id = orphan.identity().map_err(error)?;
        let observer = orphan.observe_close().map_err(error)?;
        let missing = plan(
            &io,
            &dir,
            &[],
            ".new.tmp",
            "new",
            PublicationPolicy::NewGeneration,
            b"new",
        );
        let permit = io
            .prepare_reconciliation(
                &root,
                &["partition"],
                &dir,
                [
                    Some(ExistingFile {
                        file: &known,
                        name: "known",
                    }),
                    None,
                    None,
                ],
                [
                    Some(OrphanFile {
                        file: &orphan,
                        name: ".orphan",
                    }),
                    None,
                    None,
                ],
            )
            .map_err(error)?;
        assert_eq!(io.snapshot().sync_jobs.current.items, 2);
        assert_eq!(io.snapshot().sync_active, 0);
        let descriptor_budget = ctx.counts().budget(Count::FileDescriptors);
        let remaining = descriptor_budget.snapshot().limit.items - descriptor_budget.used().items;
        let _pressure = descriptor_budget
            .try_reserve(Capacity::new(0, remaining))
            .unwrap();
        let r = permit.execute().map_err(|(_, e)| error(e))?;
        let mut completed = r.wait().map_err(error)?.await.map_err(error)?;
        assert!(completed.failure.is_none());
        assert!(completed.existing[0].take().unwrap().matches(&known_id));
        let namespace = completed.orphans[0].take().unwrap();
        assert!(namespace.matches(&orphan_id));
        drop(orphan);
        let physical = observer.wait().await.map_err(error)?;
        assert!(namespace.matches_close(&physical));
        let r = missing.execute();
        assert!(
            r.wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .result
                .is_ok()
        );
        Ok(())
    });
    assert!(!fixture.0.join("partition/.orphan").exists());
    assert_eq!(
        std::fs::read(fixture.0.join("partition/known")).unwrap(),
        b"known"
    );
}

#[test]
fn unstarted_bundle_witness_refunds_only_exact_unused_disk_plan() {
    use crate::disk::DiskClass;
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("collision"), b"old").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let permit = io
            .prepare_publication_bundle(
                &dir,
                &[],
                [
                    Some(PublicationFile {
                        temporary: ".collision.tmp",
                        final_name: "collision",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"attempt"),
                    }),
                    Some(PublicationFile {
                        temporary: ".unused.tmp",
                        final_name: "unused",
                        policy: PublicationPolicy::NewGeneration,
                        buffer: input(&ctx, b"unused"),
                    }),
                    None,
                ],
            )
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let mut identities = permit.file_identities().map_err(error)?;
        let attempted = ctx
            .disk()
            .try_preclaim_object(DiskClass::Temporary, 7)
            .map_err(error)?
            .bind_file_identity(identities[0].take().unwrap())
            .retain();
        let unused = ctx
            .disk()
            .try_preclaim_object(DiskClass::Temporary, 6)
            .map_err(error)?
            .bind_file_identity(identities[1].take().unwrap())
            .retain();
        let r = permit.execute();
        let mut completed = r.wait().map_err(error)?.await.map_err(error)?;
        assert!(completed.unattempted[0].is_none());
        let witness = completed.unattempted[1].take().unwrap();
        let (attempted, witness) = attempted.confirm_unattempted(witness).unwrap_err();
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(13, 2));
        assert!(unused.confirm_unattempted(witness).is_ok());
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(7, 1));
        let artifact = completed.files[0]
            .take()
            .unwrap()
            .result
            .err()
            .unwrap()
            .artifact
            .unwrap();
        let close = artifact.file.observe_close().map_err(error)?;
        let r = io
            .prepare_orphan_unlink(&artifact.directory, ".collision.tmp", &artifact.file)
            .map_err(error)?
            .execute();
        let namespace = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(|e| error(e.error))?;
        drop(artifact);
        let physical = close.wait().await.map_err(error)?;
        assert!(attempted.confirm_removed(namespace, physical).is_ok());
        assert_eq!(ctx.disk().ordinary_used(), Capacity::ZERO);
        Ok(())
    });
    assert!(!fixture.0.join(".unused.tmp").exists());
}

#[test]
fn unlink_directory_sync_error_never_yields_namespace_retirement() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let r = io.open_directory_file(&dir, "orphan").map_err(error)?;
        let file = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let r = io.file_metadata(&file).map_err(error)?;
        let metadata = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        assert_eq!(metadata.length, 6);
        assert_eq!(metadata.links, 1);
        let close = file.observe_close().map_err(error)?;
        let mut permit = io
            .prepare_orphan_unlink(&dir, "orphan", &file)
            .map_err(error)?;
        permit.fail_directory_sync = true;
        let r = permit.execute();
        let outcome = r.wait().map_err(error)?.await.map_err(error)?;
        let failure = match outcome {
            Err(failure) => failure,
            Ok(_) => panic!("failed directory barrier produced proof"),
        };
        assert_eq!(failure.stage, UnlinkStage::DirectorySynchronization);
        assert!(failure.namespace_may_have_changed);
        assert_eq!(failure.error.raw_os_error(), Some(libc::EIO));
        drop(file);
        let _physical = close.wait().await.map_err(error)?;
        Ok(())
    });
    assert!(!fixture.0.join("orphan").exists());
}

#[test]
fn sparse_bundle_first_present_file_owns_ancestry_and_state_remains_last() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        for (ancestor, checkpoint) in [("partial", true), ("state-only", false)] {
            let requests = [
                None,
                checkpoint.then(|| PublicationFile {
                    temporary: ".cp.tmp",
                    final_name: "checkpoint",
                    policy: PublicationPolicy::NewGeneration,
                    buffer: input(&ctx, b"checkpoint"),
                }),
                Some(PublicationFile {
                    temporary: ".state.tmp",
                    final_name: "partition.state",
                    policy: PublicationPolicy::NewPartitionState,
                    buffer: input(&ctx, b"state"),
                }),
            ];
            let permit = io
                .prepare_publication_bundle(&dir, &[ancestor], requests)
                .unwrap_or_else(|(_, e)| panic!("{e}"));
            let r = permit.execute();
            let completed = r.wait().map_err(error)?.await.map_err(error)?;
            assert_eq!(completed.succeeded, if checkpoint { 2 } else { 1 });
            assert!(completed.files[0].is_none());
            assert!(completed.files[1].is_some() == checkpoint);
            assert!(completed.files[2].as_ref().unwrap().result.is_ok());
            assert!(completed.unattempted.iter().all(Option::is_none));
        }
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partial/checkpoint")).unwrap(),
        b"checkpoint"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("partial/partition.state")).unwrap(),
        b"state"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("state-only/partition.state")).unwrap(),
        b"state"
    );
    assert!(!fixture.0.join("partition.state").exists());
}

#[test]
fn cancelled_serial_reconciliation_still_unlinks_and_retires_exact_fd() {
    use crate::io::OrphanFile;
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("orphan"), b"orphan").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let r = io.open_directory_file(&dir, "orphan").map_err(error)?;
        let file = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let observer = file.observe_close().map_err(error)?;
        let permit = io
            .prepare_reconciliation(
                &dir,
                &[],
                &dir,
                [None, None, None],
                [
                    Some(OrphanFile {
                        file: &file,
                        name: "orphan",
                    }),
                    None,
                    None,
                ],
            )
            .map_err(error)?;
        drop(permit.execute().map_err(|(_, e)| error(e))?);
        drop(file);
        let _closed = observer.wait().await.map_err(error)?;
        Ok(())
    });
    assert!(!fixture.0.join("orphan").exists());
}

#[test]
fn reconciliation_preserves_durable_prefix_and_rejects_wrong_physical_directory() {
    use crate::io::{OrphanFile, ReconciliationAction};
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.0.join("partition")).unwrap();
    std::fs::create_dir(fixture.0.join("other")).unwrap();
    for name in ["one", "two", "three"] {
        std::fs::write(fixture.0.join("partition").join(name), name.as_bytes()).unwrap();
    }
    std::fs::write(fixture.0.join("other/foreign"), b"foreign").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, root) = directory(&ctx, &path).await?;
        let r = io
            .open_descendant_directory(&root, &["partition"])
            .map_err(error)?;
        let dir = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let r = io
            .open_descendant_directory(&root, &["other"])
            .map_err(error)?;
        let other = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let mut files: [Option<FileHandle>; 3] = std::array::from_fn(|_| None);
        for (slot, name) in files.iter_mut().zip(["one", "two", "three"]) {
            let r = io.open_directory_file(&dir, name).map_err(error)?;
            *slot = Some(
                r.wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?,
            );
        }
        let mismatch = io
            .prepare_reconciliation(
                &root,
                &["partition"],
                &other,
                [None, None, None],
                [
                    Some(OrphanFile {
                        file: files[0].as_ref().unwrap(),
                        name: "one",
                    }),
                    None,
                    None,
                ],
            )
            .map_err(error)?;
        let r = mismatch.execute().map_err(|(_, e)| error(e))?;
        let mut completed = r.wait().map_err(error)?.await.map_err(error)?;
        let failure = completed.failure.take().unwrap();
        assert_eq!(failure.action, ReconciliationAction::Ancestors);
        assert_eq!(failure.error.raw_os_error(), Some(libc::ESTALE));
        assert!(!failure.namespace_may_have_changed);
        assert!(completed.orphans.iter().all(Option::is_none));
        let identity = files[0].as_ref().unwrap().identity().map_err(error)?;
        let permit = io
            .prepare_reconciliation(
                &root,
                &["partition"],
                &dir,
                [None, None, None],
                [
                    Some(OrphanFile {
                        file: files[0].as_ref().unwrap(),
                        name: "one",
                    }),
                    Some(OrphanFile {
                        file: files[1].as_ref().unwrap(),
                        name: "absent",
                    }),
                    Some(OrphanFile {
                        file: files[2].as_ref().unwrap(),
                        name: "three",
                    }),
                ],
            )
            .map_err(error)?;
        let r = permit.execute().map_err(|(_, e)| error(e))?;
        let mut completed = r.wait().map_err(error)?.await.map_err(error)?;
        let failure = completed.failure.take().unwrap();
        assert_eq!(failure.action, ReconciliationAction::Orphan(1));
        assert_eq!(failure.error.raw_os_error(), Some(libc::ENOENT));
        assert!(failure.namespace_may_have_changed);
        assert!(completed.orphans[0].take().unwrap().matches(&identity));
        assert!(completed.orphans[1].is_none() && completed.orphans[2].is_none());
        Ok(())
    });
    assert!(!fixture.0.join("partition/one").exists());
    assert_eq!(
        std::fs::read(fixture.0.join("partition/two")).unwrap(),
        b"two"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("partition/three")).unwrap(),
        b"three"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("other/foreign")).unwrap(),
        b"foreign"
    );
}

#[test]
fn polling_driver_never_dispatched_write_parks_without_losing_owned_suffix() {
    if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        return;
    }
    use std::sync::{Condvar, Mutex};
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("target"), b"old").unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let host_gate = gate.clone();
    let (pending_tx, pending_rx) = mpsc::sync_channel(1);
    let host = std::thread::spawn(move || {
        pending_rx.recv_timeout(WAIT).unwrap();
        let (mutex, cv) = &*host_gate;
        *mutex.lock().unwrap() = true;
        cv.notify_all();
    });
    fixture.run(move |ctx, path| {
        let gate = gate.clone();
        let pending_tx = pending_tx.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let r = io.open_directory_file(&dir, "target").map_err(error)?;
            let file = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            let accepted = io
                .write_at(&file, input(&ctx, b"new payload"), 0)
                .unwrap_or_else(|(_, e)| panic!("{e}"));
            let workers = ctx.file_helpers().snapshot().workers;
            let deadline = std::time::Instant::now() + WAIT;
            while ctx.file_helpers().snapshot().outstanding < workers * 2 {
                assert!(std::time::Instant::now() < deadline);
                let gate = gate.clone();
                if ctx
                    .file_helpers()
                    .dispatch(move || {
                        let (mutex, cv) = &*gate;
                        let mut released = mutex.lock().unwrap();
                        while !*released {
                            let (next, timeout) = cv.wait_timeout(released, WAIT).unwrap();
                            assert!(!timeout.timed_out());
                            released = next;
                        }
                    })
                    .is_err()
                {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            let refusals = ctx.file_helpers().snapshot().refusals;
            compio::time::sleep(Duration::from_millis(5)).await;
            let mut wait = accepted.wait().map_err(error)?;
            poll_fn(|cx| {
                assert!(matches!(Pin::new(&mut wait).poll(cx), Poll::Pending));
                Poll::Ready(())
            })
            .await;
            assert!(ctx.file_helpers().snapshot().refusals > refusals);
            assert_eq!(io.snapshot().jobs.current.items, 1);
            pending_tx.try_send(()).map_err(error)?;
            let completed = wait.await.map_err(error)?;
            completed.result.map_err(error)?;
            assert_eq!(completed.bytes_completed, 11);
            assert_eq!(completed.buffer.as_slice(), b"new payload");
            let r = io.sync(&file, false).map_err(error)?;
            r.wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            Ok(())
        }
    });
    host.join().unwrap();
    assert_eq!(
        std::fs::read(fixture.0.join("target")).unwrap(),
        b"new payload"
    );
}

#[test]
fn three_preaccepted_plans_bind_prospective_state_and_refund_only_displacement_plus_actual_close() {
    use crate::disk::DiskClass;
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let initial = plan(
            &io,
            &dir,
            &[],
            ".initial.tmp",
            "partition.state",
            PublicationPolicy::NewPartitionState,
            b"old",
        );
        let mut old_disk = ctx
            .disk()
            .try_preclaim_object(DiskClass::Temporary, 3)
            .map_err(error)?
            .preclaim_destination(ctx.disk(), DiskClass::Checkpoint)
            .unwrap_or_else(|(_, e)| panic!("{e}"))
            .bind_file_identity(initial.file_identity().map_err(error)?)
            .retain();
        let r = initial.execute();
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        let (old, old_directory, publication) =
            done.result.map_err(|e| error(e.error))?.into_parts();
        old_disk
            .resolve_published(publication)
            .unwrap_or_else(|_| panic!("publication identity"));
        let old_reader = old.try_clone().map_err(error)?;
        let old_close = old.observe_close().map_err(error)?;
        let old_predecessor = StatePredecessor::capture(&old_directory, &old).map_err(error)?;
        let burn = io
            .prepare_state_replacement(&dir, ".burn.tmp", input(&ctx, b"burn"), old_predecessor)
            .unwrap_or_else(|(_, _, e)| panic!("{e}"));
        let (burn_predecessor, burn_close) = burn.prepare_state_predecessor().map_err(error)?;
        let checkpoint = plan(
            &io,
            &dir,
            &[],
            ".checkpoint.tmp",
            "checkpoint-3",
            PublicationPolicy::NewGeneration,
            b"checkpoint",
        );
        let final_state = io
            .prepare_state_replacement(
                &dir,
                ".reference.tmp",
                input(&ctx, b"reference"),
                burn_predecessor,
            )
            .unwrap_or_else(|(_, _, e)| panic!("{e}"));
        let (unused_final_predecessor, final_close) =
            final_state.prepare_state_predecessor().map_err(error)?;
        let burn_identity = burn.file_identity().map_err(error)?;
        let final_identity = final_state.file_identity().map_err(error)?;
        // Three independently accepted ready plans share startup sync capacity.
        assert_eq!(io.snapshot().sync_jobs.current.items, 2);
        assert_eq!(io.snapshot().sync_active, 0);
        let used = ctx.memory().pool(Pool::Native).used();
        let limit = ctx.memory().pool(Pool::Native).limit();
        let pressure = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        assert!(old.matches_identity(old_disk.file_identity().unwrap()));
        assert!(!old.matches_identity(&burn_identity));
        let r = burn.execute();
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        let mut burn = done.result.map_err(|e| error(e.error))?;
        let retirement = burn
            .take_displaced()
            .expect("actual durable old-state displacement");
        assert!(retirement.matches(old_disk.file_identity().unwrap()));
        drop(old);
        let mut close = old_close.wait();
        poll_fn(|cx| {
            assert!(Pin::new(&mut close).poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(3, 1));
        drop(old_reader);
        let physical_close = close.await.map_err(error)?;
        assert!(old_disk.confirm_removed(retirement, physical_close).is_ok());
        assert_eq!(ctx.disk().ordinary_used(), Capacity::ZERO);
        let r = checkpoint.execute();
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        done.result.map_err(|e| error(e.error))?;
        let r = final_state.execute();
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        let mut final_state = done.result.map_err(|e| error(e.error))?;
        let displaced_burn = final_state
            .take_displaced()
            .expect("prospective predecessor resolved exactly");
        assert!(displaced_burn.matches(&burn_identity));
        drop(burn);
        assert!(displaced_burn.matches_close(&burn_close.wait().await.map_err(error)?));
        drop(unused_final_predecessor);
        // Exact unlink plan for the last candidate is ordinary cleanup, so
        // release the fixture pressure before admitting it.
        drop(pressure);
        let cleanup = io
            .prepare_orphan_unlink(&dir, "partition.state", &final_state.file)
            .map_err(error)?;
        let r = cleanup.execute();
        let retired = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(|e| error(e.error))?;
        assert!(retired.matches(&final_identity));
        drop(final_state);
        assert!(retired.matches_close(&final_close.wait().await.map_err(error)?));
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("checkpoint-3")).unwrap(),
        b"checkpoint"
    );
    assert!(!fixture.0.join("partition.state").exists());
}

#[test]
fn guarded_state_replacement_rejects_wrong_inode_symlink_and_extra_link_before_temp_creation() {
    for variant in 0..3 {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("opened"), b"canonical").unwrap();
        if variant == 0 {
            std::fs::write(fixture.0.join("partition.state"), b"foreign").unwrap();
        }
        if variant == 1 {
            std::os::unix::fs::symlink("opened", fixture.0.join("partition.state")).unwrap();
        }
        if variant == 2 {
            std::fs::hard_link(fixture.0.join("opened"), fixture.0.join("partition.state"))
                .unwrap();
        }
        fixture.run(|ctx, path| async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let r = io.open_directory_file(&dir, "opened").map_err(error)?;
            let file = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            let predecessor = StatePredecessor::capture(&dir, &file).map_err(error)?;
            let p = io
                .prepare_state_replacement(&dir, ".new.tmp", input(&ctx, b"new"), predecessor)
                .unwrap_or_else(|(_, _, e)| panic!("{e}"));
            let r = p.execute();
            let done = r.wait().map_err(error)?.await.map_err(error)?;
            let failure = done.result.err().expect("foreign predecessor rejected");
            assert_eq!(failure.stage, PublicationStage::IdentityVerification);
            assert!(!failure.mutation_attempted);
            assert!(failure.artifact.is_none());
            assert!(failure.predecessor.is_some());
            assert_eq!(done.bytes_completed, 0);
            Ok(())
        });
        assert!(!fixture.0.join(".new.tmp").exists());
        assert_eq!(
            std::fs::read(fixture.0.join("opened")).unwrap(),
            b"canonical"
        );
    }
}

#[test]
fn replacement_rechecks_predecessor_after_actual_file_sync_and_retains_unknown_artifact() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("partition.state"), b"old").unwrap();
    let host_path = fixture.0.clone();
    let (started, entered) = mpsc::sync_channel(1);
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let host_ready = ready.clone();
    let host = std::thread::spawn(move || {
        entered.recv_timeout(WAIT).unwrap();
        std::fs::rename(
            host_path.join("partition.state"),
            host_path.join("retained-old"),
        )
        .unwrap();
        std::fs::write(host_path.join("partition.state"), b"foreign replacement").unwrap();
        host_ready.store(true, Ordering::Release);
    });
    fixture.run(move |ctx, path| {
        let started = started.clone();
        let ready = ready.clone();
        async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let r = io
                .open_directory_file(&dir, "partition.state")
                .map_err(error)?;
            let old = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            let predecessor = StatePredecessor::capture(&dir, &old).map_err(error)?;
            let mut p = io
                .prepare_state_replacement(&dir, ".new.tmp", input(&ctx, b"new bytes"), predecessor)
                .unwrap_or_else(|(_, _, e)| panic!("{e}"));
            p.resources.after_file_sync = Some(AfterSyncPause { started, ready });
            let r = p.execute();
            let done = r.wait().map_err(error)?.await.map_err(error)?;
            let failure = done.result.err().expect("changed predecessor rejected");
            assert_eq!(failure.stage, PublicationStage::IdentityVerification);
            assert_eq!(failure.error.raw_os_error(), Some(libc::ESTALE));
            assert!(failure.mutation_attempted);
            assert!(failure.artifact.is_some());
            assert!(failure.predecessor.is_some());
            assert_eq!(done.bytes_completed, 9);
            Ok(())
        }
    });
    host.join().unwrap();
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"foreign replacement"
    );
    assert_eq!(
        std::fs::read(fixture.0.join("retained-old")).unwrap(),
        b"old"
    );
    assert_eq!(
        std::fs::read(fixture.0.join(".new.tmp")).unwrap(),
        b"new bytes"
    );
}

#[test]
fn uncertain_replacement_directory_sync_has_no_displacement_proof_and_cancelled_interest_keeps_pins()
 {
    for cancel in [false, true] {
        let fixture = Fixture::new();
        std::fs::write(fixture.0.join("partition.state"), b"old").unwrap();
        fixture.run(move |ctx, path| async move {
            let (_root, io, dir) = directory(&ctx, &path).await?;
            let r = io
                .open_directory_file(&dir, "partition.state")
                .map_err(error)?;
            let old = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            let old_identity = old.identity().map_err(error)?;
            let observation = old.observe_close().map_err(error)?;
            let predecessor = StatePredecessor::capture(&dir, &old).map_err(error)?;
            let p = io
                .prepare_state_replacement(&dir, ".new.tmp", input(&ctx, b"new"), predecessor)
                .unwrap_or_else(|(_, _, e)| panic!("{e}"));
            if cancel {
                let gate = FixturePublicationGate::new();
                let mut p = p;
                p.fixture_pause_after(FixturePublicationBoundary::Rename, gate.clone());
                let r = p.execute();
                while !gate.entered() {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                assert!(
                    poll_fn(|cx| {
                        let pending = Pin::new(&mut r.wait().unwrap()).poll(cx).is_pending();
                        Poll::Ready(pending)
                    })
                    .await
                );
                drop(r);
                drop(old);
                let mut close = observation.wait();
                poll_fn(|cx| {
                    assert!(Pin::new(&mut close).poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                gate.release();
                assert!(close.await.map_err(error)?.matches(&old_identity));
            } else {
                let p = p.fixture_fail(FixturePublicationFault::DirectorySync);
                let r = p.execute();
                let done = r.wait().map_err(error)?.await.map_err(error)?;
                let failure = done
                    .result
                    .err()
                    .expect("uncertain replacement is not success");
                assert_eq!(failure.stage, PublicationStage::DirectorySynchronization);
                assert!(failure.mutation_attempted);
                assert!(failure.artifact.is_some());
                assert!(failure.predecessor.is_some());
                drop(old);
                let mut close = observation.wait();
                poll_fn(|cx| {
                    assert!(Pin::new(&mut close).poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                drop(failure);
                assert!(close.await.map_err(error)?.matches(&old_identity));
            }
            Ok(())
        });
        assert_eq!(
            std::fs::read(fixture.0.join("partition.state")).unwrap(),
            b"new"
        );
    }
}

#[test]
fn guarded_preflight_pressure_returns_exact_predecessor_and_buffer_and_legacy_replace_is_unsupported()
 {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("partition.state"), b"old").unwrap();
    fixture.run(|ctx, path| async move {
        let (_root, io, dir) = directory(&ctx, &path).await?;
        let r = io
            .open_directory_file(&dir, "partition.state")
            .map_err(error)?;
        let old = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        let identity = old.identity().map_err(error)?;
        let predecessor = StatePredecessor::capture(&dir, &old).map_err(error)?;
        let buffer = input(&ctx, b"exact original buffer");
        let original_pointer = buffer.as_slice().as_ptr();
        let used = ctx.memory().pool(Pool::Native).used();
        let limit = ctx.memory().pool(Pool::Native).limit();
        let pressure = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        let (buffer, predecessor, failure) =
            match io.prepare_state_replacement(&dir, ".new.tmp", buffer, predecessor) {
                Err(failure) => failure,
                Ok(_) => panic!("unfunded preflight accepted"),
            };
        assert!(matches!(
            failure,
            IoError::Admission(ReserveError::Exhausted)
        ));
        assert_eq!(buffer.as_slice().as_ptr(), original_pointer);
        assert_eq!(buffer.as_slice(), b"exact original buffer");
        assert!(predecessor.retirement.matches(&identity));
        assert!(predecessor.check_name.is_some());
        drop(pressure);
        let snapshot = io.snapshot();
        let (buffer, failure) = match io.prepare_publication(
            &dir,
            &[],
            ".unsafe.tmp",
            "partition.state",
            PublicationPolicy::ReplacePartitionState,
            buffer,
        ) {
            Err(failure) => failure,
            Ok(_) => panic!("unguarded replacement remains supported"),
        };
        assert!(matches!(failure, IoError::Invalid));
        assert_eq!(io.snapshot().jobs, snapshot.jobs);
        let p = io
            .prepare_state_replacement(&dir, ".new.tmp", buffer, predecessor)
            .unwrap_or_else(|(_, _, e)| panic!("{e}"));
        let r = p.execute();
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        let mut published = done.result.map_err(|e| error(e.error))?;
        assert!(published.take_displaced().unwrap().matches(&identity));
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("partition.state")).unwrap(),
        b"exact original buffer"
    );
    assert!(!fixture.0.join(".unsafe.tmp").exists());
}
