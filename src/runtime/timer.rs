//! Preaccepted, reusable canonical collection deadline. No durable authority.
use super::{OwnerToken, ShardContext};
use crate::resources::{Capacity, Lease, MemoryBudgets, Pool, ReserveError};
use compio::time::ReusableTimer;
use std::{
    task::{Context, Poll},
    time::Instant,
};

pub(crate) fn install_startup(memory: &MemoryBudgets, partitions: u64) -> Result<(), ReserveError> {
    let capacity = usize::try_from(partitions)
        .map_err(|_| ReserveError::Impossible)?
        .min(ReusableTimer::MAX_CAPACITY);
    let bytes =
        ReusableTimer::allocation_bytes::<Lease>(capacity).ok_or(ReserveError::Impossible)?;
    let credit = memory
        .pool(Pool::Native)
        .try_reserve(Capacity::new(bytes as u64, 1))?;
    ReusableTimer::install(capacity, credit).map_err(|_| ReserveError::Exhausted)
}
/// Linear private actor timer: all storage and slot capacity predate acceptance.
pub(crate) struct CollectionTimer {
    timer: ReusableTimer,
    ctx: ShardContext,
    owner: OwnerToken,
    _credit: Lease,
}
impl CollectionTimer {
    pub(crate) fn prepare(ctx: &ShardContext) -> Result<Self, ReserveError> {
        ctx.validate(&ctx.token())
            .map_err(|_| ReserveError::Exhausted)?;
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<Self>() as u64, 1))?;
        let timer = ReusableTimer::prepare().ok_or(ReserveError::Exhausted)?;
        Ok(Self {
            timer,
            ctx: ctx.clone(),
            owner: ctx.token(),
            _credit: credit,
        })
    }
    fn validate(&self) {
        self.ctx
            .validate_assignment(&self.owner)
            .expect("canonical timer owner");
    }
    pub(crate) fn arm(&mut self, deadline: Instant) {
        self.validate();
        self.timer.arm(deadline);
    }
    pub(crate) fn disarm(&mut self) {
        self.validate();
        self.timer.disarm();
    }
    pub(crate) fn poll_elapsed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.validate();
        self.timer.poll_elapsed(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::BrokerConfig,
        resources::Count,
        runtime::{Foundation, WorkerError},
        storage::creation::tests::{Fixture, check},
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    use std::time::Duration;
    #[test]
    fn dormant_slot_exhaustion_refunds_prepare_and_real_deadline_latches_without_new_credit() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
            let before = ctx.memory().pool(Pool::Native).used();
            let mut timers: Vec<_> = (0..128)
                .map(|_| CollectionTimer::prepare(&ctx).unwrap())
                .collect();
            let full = ctx.memory().pool(Pool::Native).used();
            assert!(matches!(
                CollectionTimer::prepare(&ctx),
                Err(ReserveError::Exhausted)
            ));
            assert_eq!(ctx.memory().pool(Pool::Native).used(), full);
            assert_eq!(compio::runtime::Runtime::current().current_timeout(), None);
            let timer = &mut timers[0];
            timer.arm(Instant::now() + Duration::from_millis(1));
            std::future::poll_fn(|cx| timer.poll_elapsed(cx)).await;
            assert!(
                timer
                    .poll_elapsed(&mut Context::from_waker(std::task::Waker::noop()))
                    .is_ready()
            );
            let after_deadline = ctx.memory().pool(Pool::Native).used();
            // The real wait also lets previously completed fixture I/O tasks
            // retire; timer arm/poll must never grow either charged dimension.
            assert!(after_deadline.bytes <= full.bytes);
            assert!(after_deadline.items <= full.items);
            timer.disarm();
            assert!(
                timer
                    .poll_elapsed(&mut Context::from_waker(std::task::Waker::noop()))
                    .is_pending()
            );
            assert_eq!(compio::runtime::Runtime::current().current_timeout(), None);
            drop(timers);
            assert_eq!(
                ctx.memory().pool(Pool::Native).used(),
                Capacity::new(
                    after_deadline.bytes - 128 * size_of::<CollectionTimer>() as u64,
                    after_deadline.items - 128,
                )
            );
            assert!(ctx.memory().pool(Pool::Native).used().bytes <= before.bytes);
            Ok(())
        });
    }
    #[test]
    fn preaccepted_timer_arms_after_actual_closing_with_native_pressure_and_retires_on_joins() {
        let raw = BrokerConfig {
            shards: 1,
            ..BrokerConfig::default()
        };
        let config = raw.validate().unwrap();
        let driver = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        };
        let workers = WorkerOptions {
            driver,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap();
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let mut foundation = Foundation::start(workers, move |ctx| {
            let sender = sender.clone();
            async move {
                let mut timer = CollectionTimer::prepare(&ctx).unwrap();
                let stop = ctx.stop()?;
                let native = ctx.memory().pool(Pool::Native);
                let pressure = native
                    .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                    .unwrap();
                sender
                    .try_send(())
                    .map_err(|e| WorkerError(e.to_string()))?;
                stop.await;
                assert!(ctx.is_closing());
                assert!(ctx.validate(&ctx.token()).is_err());
                timer.arm(Instant::now() + Duration::from_millis(1));
                std::future::poll_fn(|cx| timer.poll_elapsed(cx)).await;
                timer.disarm();
                drop(timer);
                drop(pressure);
                Ok(())
            }
        })
        .unwrap();
        receiver.recv_timeout(Duration::from_secs(10)).unwrap();
        foundation.close();
        let result = foundation.drain(Duration::from_secs(10)).unwrap();
        assert!(result.failure.is_none(), "{:?}", result.failure);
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
