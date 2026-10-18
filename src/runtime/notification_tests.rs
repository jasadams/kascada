//! Actual supervised shutdown visits every waiter after a user callback panic.
use super::*;
use crate::{
    config::BrokerConfig,
    resources::{Capacity, Count, Pool},
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    sync::{atomic::AtomicUsize, mpsc},
    task::Wake,
};
struct ObservedWake {
    count: AtomicUsize,
    panic: bool,
}
impl Wake for ObservedWake {
    fn wake(self: Arc<Self>) {
        self.count.fetch_add(1, Ordering::AcqRel);
        assert!(!self.panic, "actual stop notification panic");
    }
}
#[test]
fn panicking_stop_callback_does_not_skip_other_waiters_or_trap_supervised_joins() {
    let config = BrokerConfig {
        shards: 1,
        ..BrokerConfig::default()
    }
    .validate()
    .unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        _ => DriverMode::Polling,
    };
    let workers = WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let first = Arc::new(ObservedWake {
        count: AtomicUsize::new(0),
        panic: true,
    });
    let second = Arc::new(ObservedWake {
        count: AtomicUsize::new(0),
        panic: false,
    });
    let close_completed = Arc::new(Mutex::new((false, None::<Waker>)));
    let worker_close_completed = close_completed.clone();
    let (tx, rx) = mpsc::sync_channel(1);
    let (observe_first, observe_second) = (first.clone(), second.clone());
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (first, second, tx) = (observe_first.clone(), observe_second.clone(), tx.clone());
        let close_completed = worker_close_completed.clone();
        async move {
            let mut first_stop = ctx.stop()?;
            let mut second_stop = ctx.stop()?;
            let first_waker = Waker::from(first);
            let second_waker = Waker::from(second);
            assert!(
                Pin::new(&mut first_stop)
                    .poll(&mut Context::from_waker(&first_waker))
                    .is_pending()
            );
            assert!(
                Pin::new(&mut second_stop)
                    .poll(&mut Context::from_waker(&second_waker))
                    .is_pending()
            );
            // Publish readiness only once this SAME third Stop has registered the
            // actual executor waker, then continue polling it through completion.
            let mut third_stop = ctx.stop()?;
            let mut announced = false;
            std::future::poll_fn(|cx| {
                let result = Pin::new(&mut third_stop).poll(cx);
                if result.is_pending() && !announced {
                    tx.try_send(()).expect("host ready receiver remains live");
                    announced = true;
                }
                result
            })
            .await;
            assert!(announced);
            // Keep the original registrations live until the host finishes its
            // complete callback walk, including the caught first callback panic.
            std::future::poll_fn(|cx| {
                let mut gate = close_completed.lock().unwrap();
                if gate.0 {
                    Poll::Ready(())
                } else {
                    gate.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await;
            assert!(
                Pin::new(&mut first_stop)
                    .poll(&mut Context::from_waker(&first_waker))
                    .is_ready()
            );
            assert!(
                Pin::new(&mut second_stop)
                    .poll(&mut Context::from_waker(&second_waker))
                    .is_ready()
            );
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    foundation.close();
    let wake = {
        let mut gate = close_completed.lock().unwrap();
        gate.0 = true;
        gate.1.take()
    };
    if let Some(wake) = wake {
        wake.wake();
    }
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(
        report
            .failure
            .as_ref()
            .is_some_and(|e| e.to_string() == "stop notification panicked"),
        "{:?}",
        report.failure
    );
    assert_eq!(first.count.load(Ordering::Acquire), 1);
    assert_eq!(second.count.load(Ordering::Acquire), 1);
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

fn one_owner_workers() -> crate::worker_config::ValidatedWorkers {
    let config = BrokerConfig {
        shards: 1,
        ..BrokerConfig::default()
    }
    .validate()
    .unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        _ => DriverMode::Polling,
    };
    WorkerOptions {
        driver,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap()
}
fn assert_joined_zero(foundation: &Foundation) {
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
#[test]
fn poisoned_stop_registration_does_not_trap_cpu_fallback_or_actual_joins() {
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(one_owner_workers(), move |ctx| {
        let tx = tx.clone();
        async move {
            let signal = &ctx.token.run.stops[ctx.shard()];
            let poisoned = catch_unwind(AssertUnwindSafe(|| {
                let _guard = signal.0.lock().unwrap();
                panic!("actual stop registration poison");
            }));
            assert!(poisoned.is_err());
            assert!(signal.0.is_poisoned());
            // The same fallback invoked by CPU retirement destructors must contain
            // notification failures and close admission even with a poisoned lock.
            ctx.token.report_cpu_notification_failure();
            ctx.stop()?.await;
            assert!(ctx.is_closing());
            tx.try_send(()).map_err(|e| WorkerError(e.to_string()))?;
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert_eq!(
        report.failure.unwrap().to_string(),
        "CPU completion waker panicked"
    );
    assert_joined_zero(&foundation);
}

struct TerminalDropWake {
    drops: Arc<AtomicUsize>,
    panic: bool,
}
impl Wake for TerminalDropWake {
    fn wake(self: Arc<Self>) {
        // This registration belongs solely to terminal destruction. A wake is
        // observable as a count mismatch rather than risking a double panic.
        self.drops.fetch_add(100, Ordering::AcqRel);
    }
}
impl Drop for TerminalDropWake {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::AcqRel);
        assert!(!self.panic, "actual terminal callback destructor panic");
    }
}
#[test]
fn terminal_cleanup_retires_every_waker_outside_poisoned_lock_before_actual_joins() {
    let (tx, rx) = mpsc::sync_channel(1);
    let proceed = Arc::new(AtomicBool::new(false));
    let drops = Arc::new(AtomicUsize::new(0));
    let (owner_proceed, owner_drops) = (proceed.clone(), drops.clone());
    let mut foundation = Foundation::start(one_owner_workers(), move |ctx| {
        let (tx, proceed, drops) = (tx.clone(), owner_proceed.clone(), owner_drops.clone());
        async move {
            tx.try_send(()).map_err(|e| WorkerError(e.to_string()))?;
            ctx.stop()?.await;
            // Install only after the host's request callbacks are fully finished:
            // these registrations must be destroyed by terminal worker cleanup.
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while !proceed.load(Ordering::Acquire) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "terminal cleanup host handoff"
                );
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let signal = &ctx.token.run.stops[ctx.shard()];
            let poisoned = catch_unwind(AssertUnwindSafe(|| {
                let mut guard = signal.0.lock().unwrap();
                assert!(guard.slots.len() >= 2);
                for (index, panic) in [true, false].into_iter().enumerate() {
                    assert!(guard.slots[index].waker.is_none());
                    guard.slots[index].waker = Some(Waker::from(Arc::new(TerminalDropWake {
                        drops: drops.clone(),
                        panic,
                    })));
                }
                panic!("actual terminal stop mutex poison");
            }));
            assert!(poisoned.is_err());
            assert!(signal.0.is_poisoned());
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    foundation.close();
    proceed.store(true, Ordering::Release);
    let report = foundation.drain(Duration::from_secs(10)).unwrap();
    assert_eq!(
        report.failure.unwrap().to_string(),
        "stop callback retirement panicked"
    );
    assert_eq!(drops.load(Ordering::Acquire), 2);
    assert_joined_zero(&foundation);
}
