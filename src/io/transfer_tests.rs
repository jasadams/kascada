//! Scripted errors qualify continuation semantics; positive steps perform actual
//! positioned syscalls. They do not simulate device or power-loss durability.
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
#[derive(Clone, Copy)]
pub(super) enum Step {
    Full,
    Limit(usize),
    Error(i32),
    KindInterrupted,
    Pause,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Attempt {
    pub(super) offset: u64,
    pub(super) used: usize,
    pub(super) end: usize,
}
pub(super) type Trace = Arc<Mutex<([Option<Attempt>; 64], usize)>>;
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
pub(super) struct Script {
    steps: [Step; 32],
    count: usize,
    cursor: usize,
    trace: Trace,
    pause: Option<Pause>,
    pub(super) before_sync: Option<Pause>,
}
impl Script {
    pub(super) fn new(input: &[Step]) -> (Self, Trace) {
        assert!(input.len() <= 32);
        let trace = Arc::new(Mutex::new(([None; 64], 0)));
        let mut steps = [Step::Full; 32];
        steps[..input.len()].copy_from_slice(input);
        (
            Self {
                steps,
                count: input.len(),
                cursor: 0,
                trace: trace.clone(),
                pause: None,
                before_sync: None,
            },
            trace,
        )
    }
    pub(super) fn dispatch_refused(&mut self) {
        self.cursor -= 1;
        let mut trace = self.trace.lock().unwrap();
        trace.1 -= 1;
        let slot = trace.1;
        trace.0[slot] = None;
    }
    pub(super) async fn next(
        &mut self,
        offset: u64,
        used: usize,
        length: usize,
    ) -> (usize, Option<std::io::Error>) {
        let step = loop {
            let step = if self.cursor < self.count {
                self.steps[self.cursor]
            } else {
                Step::Full
            };
            self.cursor += 1;
            if matches!(step, Step::Pause) {
                self.pause.take().expect("fixture pause").wait().await;
            } else {
                break step;
            }
        };
        let end = match step {
            Step::Limit(n) => {
                assert!(n > 0);
                used.saturating_add(n).min(length)
            }
            _ => length,
        };
        let mut trace = self.trace.lock().unwrap();
        let slot = trace.1;
        assert!(slot < 64);
        trace.0[slot] = Some(Attempt { offset, used, end });
        trace.1 += 1;
        drop(trace);
        (
            end,
            match step {
                Step::Error(code) => Some(std::io::Error::from_raw_os_error(code)),
                Step::KindInterrupted => {
                    Some(std::io::Error::from(std::io::ErrorKind::Interrupted))
                }
                _ => None,
            },
        )
    }
}
pub(super) fn observed(trace: &Trace) -> Vec<Attempt> {
    let t = trace.lock().unwrap();
    t.0[..t.1].iter().map(|v| v.unwrap()).collect()
}
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "kascada-transfer-{}-{}",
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
fn scripted(
    io: &Rc<IoAdapter>,
    file: &FileHandle,
    buffer: OwnedBuffer,
    offset: u64,
    write: bool,
    script: Script,
) -> Receipt<FileCompletion> {
    file.validate(io).unwrap();
    offset.checked_add(buffer.capacity() as u64).unwrap();
    let prepared = io
        .prepare(io.reserve(buffer.capacity() as u64, false).unwrap())
        .unwrap();
    let handle = file.try_clone().unwrap();
    let mut waiter = io.ctx.file_helpers().capacity_waiter().unwrap();
    io.start(prepared, async move {
        transfer_steps(&handle, buffer, offset, write, &mut waiter, Some(script)).await
    })
}
#[test]
fn interrupted_short_write_reuses_exact_suffix_and_terminal_error_prefix() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let io = IoAdapter::new(&ctx).map_err(error)?;
        let r = io.open(&path.join("prefix"), true).map_err(error)?;
        let file = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(r);
        let (script, trace) = Script::new(&[
            Step::Limit(2),
            Step::Error(libc::EINTR),
            Step::Limit(1),
            Step::Error(libc::EINTR),
            Step::Error(libc::EIO),
        ]);
        let r = scripted(&io, &file, input(&ctx, b"abcdef"), 5, true, script);
        let completed = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(completed.bytes_completed, 3);
        assert_eq!(
            completed.result.unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
        assert_eq!(completed.buffer.as_slice(), b"abcdef");
        assert_eq!(
            observed(&trace),
            [
                Attempt {
                    offset: 5,
                    used: 0,
                    end: 2
                },
                Attempt {
                    offset: 7,
                    used: 2,
                    end: 6
                },
                Attempt {
                    offset: 7,
                    used: 2,
                    end: 3
                },
                Attempt {
                    offset: 8,
                    used: 3,
                    end: 6
                },
                Attempt {
                    offset: 8,
                    used: 3,
                    end: 6
                }
            ]
        );
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("prefix")).unwrap(),
        b"\0\0\0\0\0abc"
    );
}
#[test]
fn raw_interrupt_cap_resets_after_progress_and_kind_only_interrupt_is_terminal() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("read"), b"abc").unwrap();
    fixture.run(|ctx, path| async move {
        let io = IoAdapter::new(&ctx).map_err(error)?;
        let r = io.open(&path.join("read"), false).map_err(error)?;
        let file = r
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(r);
        let mut steps = vec![Step::Error(libc::EINTR); 8];
        steps.push(Step::Limit(1));
        steps.extend([Step::Error(libc::EINTR); 8]);
        steps.push(Step::Full);
        let (script, trace) = Script::new(&steps);
        let r = scripted(&io, &file, input(&ctx, b"000"), 0, false, script);
        let completed = r.wait().map_err(error)?.await.map_err(error)?;
        completed.result.as_ref().map_err(error)?;
        assert_eq!(completed.bytes_completed, 3);
        assert_eq!(completed.buffer.as_slice(), b"abc");
        assert_eq!(observed(&trace).len(), 18);
        let (script, trace) = Script::new(&[Step::Error(libc::EINTR); 9]);
        let r = scripted(&io, &file, input(&ctx, b"000"), 0, false, script);
        let completed = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(completed.bytes_completed, 0);
        assert_eq!(
            completed.result.unwrap_err().raw_os_error(),
            Some(libc::EINTR)
        );
        assert_eq!(observed(&trace).len(), 9);
        let (script, trace) = Script::new(&[Step::KindInterrupted, Step::Full]);
        let r = scripted(&io, &file, input(&ctx, b"000"), 0, false, script);
        let completed = r.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(completed.bytes_completed, 0);
        assert_eq!(
            completed.result.unwrap_err().kind(),
            std::io::ErrorKind::Interrupted
        );
        assert_eq!(observed(&trace).len(), 1);
        Ok(())
    });
}
#[test]
fn accepted_continuation_keeps_operation_credit_buffer_and_descriptor_after_owner_drop() {
    let fixture = Fixture::new();
    let (entered, rx) = mpsc::sync_channel(1);
    let ready = Arc::new(AtomicBool::new(false));
    let host_ready = ready.clone();
    let (observed_tx, observed_rx) = mpsc::sync_channel(1);
    let host = std::thread::spawn(move || {
        rx.recv_timeout(WAIT).unwrap();
        observed_rx.recv_timeout(WAIT).unwrap();
        host_ready.store(true, Ordering::Release);
    });
    fixture.run(move |ctx, path| {
        let (entered, ready, observed_tx) = (entered.clone(), ready.clone(), observed_tx.clone());
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let r = io.open(&path.join("retained"), true).map_err(error)?;
            let file = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let close = file.observe_close().map_err(error)?;
            let (mut script, trace) = Script::new(&[
                Step::Limit(2),
                Step::Error(libc::EINTR),
                Step::Pause,
                Step::Full,
            ]);
            script.pause = Some(Pause { entered, ready });
            let r = scripted(&io, &file, input(&ctx, b"retained"), 0, true, script);
            drop(file);
            while observed(&trace).len() < 2 {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(io.snapshot().jobs.current.items, 1);
            assert_eq!(ctx.counts().budget(Count::FileDescriptors).used().items, 1);
            let mut close_wait = close.wait();
            poll_fn(|cx| {
                assert!(Pin::new(&mut close_wait).poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let native = ctx.memory().pool(Pool::Native);
            let held = native
                .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                .unwrap();
            observed_tx.try_send(()).unwrap();
            let completed = r.wait().map_err(error)?.await.map_err(error)?;
            completed.result.as_ref().map_err(error)?;
            assert_eq!(completed.bytes_completed, 8);
            drop(completed);
            drop(r);
            drop(held);
            close_wait.await.map_err(error)?;
            assert_eq!(
                observed(&trace)
                    .iter()
                    .map(|v| v.offset)
                    .collect::<Vec<_>>(),
                [0, 2, 2]
            );
            Ok(())
        }
    });
    host.join().unwrap();
    assert_eq!(
        std::fs::read(fixture.0.join("retained")).unwrap(),
        b"retained"
    );
}
#[test]
fn preaccepted_write_fdatasync_needs_no_postwrite_admission_and_survives_lost_interest() {
    let fixture = Fixture::new();
    let (entered, rx) = mpsc::sync_channel(1);
    let ready = Arc::new(AtomicBool::new(false));
    let host_ready = ready.clone();
    let (observed_tx, observed_rx) = mpsc::sync_channel(1);
    let host = std::thread::spawn(move || {
        rx.recv_timeout(WAIT).unwrap();
        observed_rx.recv_timeout(WAIT).unwrap();
        host_ready.store(true, Ordering::Release);
    });
    fixture.run(move |ctx, path| {
        let (entered, ready, observed_tx) = (entered.clone(), ready.clone(), observed_tx.clone());
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let r = io.open(&path.join("chain"), true).map_err(error)?;
            let file = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let close = file.observe_close().map_err(error)?;
            let permit = io
                .prepare_write_and_sync(&file, input(&ctx, b"durable chain"), 0, true)
                .unwrap_or_else(|(_, e)| panic!("{e}"));
            assert_eq!(io.snapshot().jobs.current.items, 1);
            assert_eq!(io.snapshot().sync_capacity, 2);
            assert_eq!(io.snapshot().sync_active, 0);
            let (mut script, _) =
                Script::new(&[Step::Limit(2), Step::Error(libc::EINTR), Step::Full]);
            script.before_sync = Some(Pause { entered, ready });
            let r = permit.execute_inner(Some(script));
            drop(file);
            compio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(io.snapshot().sync_capacity, 2);
            assert_eq!(io.snapshot().sync_active, 1);
            assert_eq!(ctx.counts().budget(Count::FileDescriptors).used().items, 1);
            let mut close_wait = close.wait();
            poll_fn(|cx| {
                assert!(Pin::new(&mut close_wait).poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let native = ctx.memory().pool(Pool::Native);
            let held = native
                .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                .unwrap();
            drop(r);
            observed_tx.try_send(()).unwrap();
            close_wait.await.map_err(error)?;
            drop(held);
            assert_eq!(io.snapshot().sync_capacity, 2);
            assert_eq!(io.snapshot().sync_active, 0);
            Ok(())
        }
    });
    host.join().unwrap();
    assert_eq!(
        std::fs::read(fixture.0.join("chain")).unwrap(),
        b"durable chain"
    );
}

#[test]
fn write_sync_returns_stage_prefix_and_real_success_and_refuses_before_write() {
    let fixture = Fixture::new();
    fixture.run(|ctx, path| async move {
        let io = IoAdapter::new(&ctx).map_err(error)?;
        let open = io.open(&path.join("stage"), true).map_err(error)?;
        let file = open
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(open);
        let one = io
            .prepare_write_and_sync(&file, input(&ctx, b"one"), 0, true)
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let two = io
            .prepare_write_and_sync(&file, input(&ctx, b"two"), 0, true)
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let ready = ctx.counts().budget(Count::FileJobs);
        let held_ready = ready
            .try_reserve(Capacity::new(0, ready.limit().items - ready.used().items))
            .unwrap();
        let before = ready.used();
        let (buffer, _) = match io.prepare_write_and_sync(&file, input(&ctx, b"unchanged"), 0, true)
        {
            Err(refusal) => refusal,
            Ok(_) => panic!("ready job capacity exceeded"),
        };
        assert_eq!(buffer.as_slice(), b"unchanged");
        assert_eq!(ctx.counts().budget(Count::FileJobs).used(), before);
        drop(one);
        drop(two);
        drop(held_ready);
        let permit = io
            .prepare_write_and_sync(&file, input(&ctx, b"abcdef"), 3, true)
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let (mut script, _) = Script::new(&[Step::Limit(2), Step::Error(libc::EIO)]);
        let (entered, rx) = mpsc::sync_channel(1);
        script.before_sync = Some(Pause {
            entered,
            ready: Arc::new(AtomicBool::new(false)),
        });
        let receipt = permit.execute_inner(Some(script));
        let completed = receipt.wait().map_err(error)?.await.map_err(error)?;
        assert_eq!(completed.failed_stage, Some(WriteSyncStage::Write));
        assert_eq!(completed.bytes_completed, 2);
        assert_eq!(
            completed.result.unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
        assert!(
            matches!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected)),
            "partial failed write reached sync stage"
        );
        let permit = io
            .prepare_write_and_sync(&file, input(&ctx, b"abcdef"), 3, true)
            .unwrap_or_else(|(_, e)| panic!("{e}"));
        let receipt = permit.execute();
        let completed = receipt.wait().map_err(error)?.await.map_err(error)?;
        assert!(completed.result.is_ok());
        assert_eq!(completed.failed_stage, None);
        assert_eq!(completed.bytes_completed, 6);
        assert_eq!(completed.buffer.as_slice(), b"abcdef");
        Ok(())
    });
    assert_eq!(
        std::fs::read(fixture.0.join("stage")).unwrap(),
        b"\0\0\0abcdef"
    );
}
