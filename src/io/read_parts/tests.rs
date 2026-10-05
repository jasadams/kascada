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
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(10);
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "kascada-preaccepted-read-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn run<F, U>(&self, f: F)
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
        let mode = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        };
        let options = WorkerOptions {
            driver: mode,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap();
        let f = Arc::new(f);
        let path = self.0.clone();
        let (done, rx) = mpsc::sync_channel(1);
        let mut foundation = Foundation::start(options, move |ctx| {
            let (f, path, done) = (f.clone(), path.clone(), done.clone());
            async move {
                if ctx.shard() == 0 {
                    f(ctx.clone(), path).await?;
                    done.try_send(()).map_err(error)?;
                }
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        let completed = rx.recv_timeout(WAIT);
        let report = foundation.drain(WAIT).unwrap();
        assert!(report.failure.is_none(), "{:?}", report.failure);
        completed.unwrap();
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
    }
}
fn input(ctx: &ShardContext, bytes: &[u8]) -> OwnedBuffer {
    let mut b = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).unwrap();
    b.as_mut_slice().copy_from_slice(bytes);
    b
}
async fn opened(io: &Rc<IoAdapter>, path: &Path) -> Result<FileHandle, WorkerError> {
    let receipt = io.open(path, false).map_err(error)?;
    let handle = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    Ok(handle)
}
#[test]
fn preflight_pressure_and_overflow_return_original_buffer_without_reading() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("data"), b"abcdef").unwrap();
    fixture.run(|ctx, path| async move {
        let io = IoAdapter::new(&ctx).map_err(error)?;
        let file = opened(&io, &path.join("data")).await?;
        let b = input(&ctx, b"----");
        let pointer = b.as_slice().as_ptr();
        let (b, e) = match io.prepare_read_at(&file, b, u64::MAX) {
            Err(e) => e,
            Ok(_) => panic!("overflow accepted"),
        };
        assert!(matches!(e, IoError::Invalid));
        assert_eq!(b.as_slice().as_ptr(), pointer);
        assert_eq!(b.as_slice(), b"----");
        let counts = ctx.counts().budget(Count::FileJobs);
        let pressure = counts
            .try_reserve(Capacity::new(0, counts.limit().items - counts.used().items))
            .map_err(error)?;
        let (b, e) = match io.prepare_read_at(&file, b, 0) {
            Err(e) => e,
            Ok(_) => panic!("pressure accepted"),
        };
        assert!(matches!(e, IoError::Admission(_)));
        assert_eq!(b.as_slice().as_ptr(), pointer);
        assert_eq!(b.as_slice(), b"----");
        drop(pressure);
        let permit = io.prepare_read_at(&file, b, 1).map_err(|(_, e)| error(e))?;
        let identity = file.identity().map_err(error)?;
        assert!(permit.identity().matches(&identity));
        drop(identity);
        // Drop a never-executed accepted plan: no file opcode or outstanding task.
        let before = io.snapshot().jobs.current;
        drop(permit);
        assert!(io.snapshot().jobs.current.bytes < before.bytes);
        drop(file);
        drop(io);
        Ok(())
    });
}
#[test]
fn actual_short_reads_continue_original_capacity_then_report_eof_prefix() {
    use super::super::transfer_tests::{Script, Step};
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("data"), b"abcdef").unwrap();
    fixture.run(|ctx, path| async move {
        let io = IoAdapter::new(&ctx).map_err(error)?;
        let file = opened(&io, &path.join("data")).await?;
        let b = input(&ctx, b"........");
        let pointer = b.as_slice().as_ptr();
        let permit = io.prepare_read_at(&file, b, 1).map_err(|(_, e)| error(e))?;
        let (script, trace) = Script::new(&[
            Step::Limit(2),
            Step::Error(libc::EINTR),
            Step::Limit(1),
            Step::Full,
        ]);
        let r = permit.execute_inner(Some(script), None);
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(done.buffer.as_slice().as_ptr(), pointer);
        assert_eq!(done.bytes_completed, 5);
        assert!(done.result.is_ok());
        assert_eq!(done.buffer.as_slice(), b"bcdef...");
        {
            let trace = trace.lock().unwrap();
            assert_eq!(trace.1, 5);
            assert_eq!(trace.0[1].unwrap().offset, 3);
            assert_eq!(trace.0[2].unwrap().offset, 3);
            assert_eq!(trace.0[4].unwrap().offset, 6);
        }
        drop(done);
        drop(r);
        let r = io
            .prepare_read_at(&file, input(&ctx, b""), 0)
            .map_err(|(_, e)| error(e))?
            .execute();
        let done = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(done.bytes_completed, 0);
        assert!(done.result.is_ok());
        drop(done);
        drop(r);
        drop(file);
        drop(io);
        Ok(())
    });
}
#[test]
fn detached_read_interest_keeps_canonical_descriptor_and_source_until_actual_completion() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("data"), b"abcdef").unwrap();
    fixture.run(|ctx, path| async move {
        let io = IoAdapter::new(&ctx).map_err(error)?;
        let file = opened(&io, &path.join("data")).await?;
        let baseline = ctx.memory().pool(Pool::Ingress).used();
        let (tx, rx) = mpsc::sync_channel(1);
        let ready = Arc::new(AtomicBool::new(false));
        let buffer = input(&ctx, b"......");
        let retained = ctx.memory().pool(Pool::Ingress).used();
        let r = io
            .prepare_read_at(&file, buffer, 0)
            .map_err(|(_, e)| error(e))?
            .execute_inner(
                None,
                Some(Pause {
                    entered: tx,
                    ready: ready.clone(),
                }),
            );
        drop(file);
        drop(r);
        let deadline = Instant::now() + WAIT;
        loop {
            if rx.try_recv().is_ok() {
                break;
            }
            assert!(Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(ctx.memory().pool(Pool::Ingress).used(), retained);
        assert!(ctx.counts().budget(Count::FileDescriptors).used().items > 0);
        ready.store(true, Ordering::Release);
        while ctx.memory().pool(Pool::Ingress).used() != baseline {
            assert!(Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
            ctx.reap().await.map_err(error)?;
        }
        drop(io);
        Ok(())
    });
}

pub(super) struct Pause {
    entered: mpsc::SyncSender<()>,
    ready: Arc<AtomicBool>,
}
impl Pause {
    pub(super) async fn wait(self) {
        self.entered.try_send(()).unwrap();
        let deadline = Instant::now() + WAIT;
        while !self.ready.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline);
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
#[test]
fn accepted_read_executes_under_actual_closing_and_full_ordinary_pressure() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("data"), b"abcdef").unwrap();
    let config = BrokerConfig {
        shards: 2,
        ..Default::default()
    }
    .validate()
    .unwrap();
    let mode = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    let workers = WorkerOptions {
        driver: mode,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let path = fixture.0.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (tx, path) = (tx.clone(), path.clone());
        async move {
            if ctx.shard() != 0 {
                ctx.stop()?.await;
                return Ok(());
            }
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let file = opened(&io, &path.join("data")).await?;
            let b = input(&ctx, b"....");
            let pointer = b.as_slice().as_ptr();
            let permit = io.prepare_read_at(&file, b, 1).map_err(|(_, e)| error(e))?;
            drop(file);
            let memory = ctx.memory().pool(Pool::Native);
            let pressure = memory
                .try_reserve(Capacity::new(memory.limit().bytes - memory.used().bytes, 0))
                .map_err(error)?;
            let jobs = ctx.counts().budget(Count::FileJobs);
            let jobs_pressure = jobs
                .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
                .map_err(error)?;
            let stop = ctx.stop()?;
            tx.try_send(()).map_err(error)?;
            stop.await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            let receipt = permit.execute();
            let done = receipt.wait().map_err(error)?.await.map_err(error)?;
            done.result.as_ref().map_err(error)?;
            assert_eq!(done.bytes_completed, 4);
            assert_eq!(done.buffer.as_slice(), b"bcde");
            assert_eq!(done.buffer.as_slice().as_ptr(), pointer);
            drop(done);
            drop(receipt);
            drop(jobs_pressure);
            drop(pressure);
            drop(io);
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(WAIT).unwrap();
    foundation.close();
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
}
