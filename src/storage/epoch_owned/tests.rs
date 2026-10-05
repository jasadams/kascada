use super::*;
use crate::{
    config::BrokerConfig,
    resources::Count,
    runtime::Foundation,
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, WorkerOptions},
};
use std::{
    sync::{Arc, mpsc},
    time::Duration,
};
fn owner(f: impl Fn(&ShardContext) + Send + Sync + 'static) {
    let config = BrokerConfig::default().validate().unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        _ => panic!("bad driver"),
    };
    let options = WorkerOptions {
        driver,
        cpu_policy: CpuPolicy::AllowSharing,
        ..Default::default()
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let f = Arc::new(f);
    let mut foundation = Foundation::start(options, move |ctx| {
        let f = f.clone();
        let tx = tx.clone();
        async move {
            f(&ctx);
            tx.send(()).unwrap();
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    assert!(
        foundation
            .reports()
            .iter()
            .all(|report| report.driver == driver)
    );
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let report = foundation.drain(Duration::from_secs(5)).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    for pool in Pool::ALL {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
    for count in Count::ALL {
        assert_eq!(foundation.counts().budget(count).used().items, 0);
    }
}
fn projection(ctx: &ShardContext, capacity: usize, local: Budget) -> OwnedEpochProjection {
    let mut init = OwnedEpochProjection::prepare(ctx, capacity, local, 0).unwrap();
    while !init.step(1).unwrap() {}
    init.finish().unwrap_or_else(|(_, e)| panic!("{e:?}"))
}
fn commit(p: &mut OwnedEpochProjection, epoch: i32, start: i64) {
    let mut effect = p.prepare_epoch(epoch, start, epoch, start, 1).unwrap();
    effect.mark_io_started();
    let mut change = p
        .commit_epoch(effect)
        .unwrap_or_else(|(_, e)| panic!("{e:?}"));
    while !change.step(1).unwrap() {}
}
#[test]
fn reserved_commit_same_c_replacement_at_full_capacity_and_prune() {
    owner(|ctx| {
        let local = Budget::new(Capacity::new(0, 2));
        let mut p = projection(ctx, 2, local.clone());
        commit(&mut p, 7, 0);
        commit(&mut p, 8, 3);
        let before = ctx.counts().budget(Count::Epochs).used();
        let mut effect = p.prepare_epoch(9, 3, 9, 3, 1).unwrap();
        assert_eq!(local.used().items, 2);
        effect.mark_io_started();
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let used = pool.used();
        let limit = pool.limit();
        let saturation = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .unwrap();
        let mut change = p
            .commit_epoch(effect)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert!(!change.step(1).unwrap());
        assert!(change.step(1).unwrap());
        drop(change);
        assert_eq!(p.current_epoch(), Some(9));
        assert_eq!(local.used().items, 2);
        assert_eq!(ctx.counts().budget(Count::Epochs).used(), before);
        drop(saturation);
        let mut prune = p.begin_prune(3, 3).unwrap();
        while !prune.step(1).unwrap() {}
        drop(prune);
        assert_eq!(p.point(0), Some(EpochPoint { epoch: 9, start: 3 }));
        assert_eq!(local.used().items, 1);
        drop(p);
    });
}
#[test]
fn exact_effect_identity_and_pre_io_cancellation() {
    owner(|ctx| {
        let mut a = projection(ctx, 2, Budget::new(Capacity::new(0, 2)));
        let mut b = projection(ctx, 2, Budget::new(Capacity::new(0, 2)));
        let mut effect = a.prepare_epoch(7, 0, 7, 0, 1).unwrap();
        effect.mark_io_started();
        let (effect, error) = match b.commit_epoch(effect) {
            Err(e) => e,
            Ok(_) => panic!("foreign accepted"),
        };
        assert_eq!(error, ReducerError::Stale);
        assert!(!b.is_offline());
        assert!(!a.is_offline());
        let (effect, error) = a.cancel_unattempted(effect).unwrap_err();
        assert_eq!(error, ReducerError::Stale);
        let mut change = a
            .commit_epoch(effect)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        while !change.step(1).unwrap() {}
        drop(change);
        let effect = a.prepare_epoch(8, 0, 8, 0, 1).unwrap();
        a.cancel_unattempted(effect)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert!(!a.is_offline());
        assert_eq!(a.current_epoch(), Some(7));
        commit(&mut a, 8, 0);
    });
}
#[test]
fn cancelled_initializer_and_projection_drop_retire_real_backing() {
    owner(|ctx| {
        let before = ctx.memory().pool(Pool::Checkpoint).used();
        let mut init =
            OwnedEpochProjection::prepare(ctx, 300, Budget::new(Capacity::new(0, 300)), 0).unwrap();
        assert!(!init.step(usize::MAX).unwrap());
        assert_eq!(
            init.projection
                .as_ref()
                .unwrap()
                .backing
                .as_ref()
                .unwrap()
                .slots
                .len(),
            128
        );
        drop(init);
        assert!(ctx.memory().pool(Pool::Checkpoint).used().bytes > before.bytes);
        let p = projection(ctx, 300, Budget::new(Capacity::new(0, 300)));
        drop(p);
        // owner() performs actual joins and asserts every memory/count pool reaches zero.
    });
}
#[test]
fn dropped_effect_and_interrupted_changes_fence_but_retire() {
    owner(|ctx| {
        let local = Budget::new(Capacity::new(0, 2));
        let mut p = projection(ctx, 2, local.clone());
        let effect = p.prepare_epoch(7, 0, 7, 0, 1).unwrap();
        assert_eq!(local.used().items, 1);
        drop(effect);
        assert!(p.is_offline());
        assert_eq!(local.used().items, 0);
        assert!(matches!(
            p.prepare_epoch(8, 0, 8, 0, 1),
            Err(ReducerError::Offline)
        ));
        drop(p);
        let mut p = projection(ctx, 2, local.clone());
        commit(&mut p, 7, 0);
        let mut effect = p.prepare_epoch(8, 0, 8, 0, 1).unwrap();
        effect.mark_io_started();
        let mut change = p
            .commit_epoch(effect)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert!(!change.step(1).unwrap());
        drop(change);
        assert!(p.is_offline());
        drop(p);
    });
}
#[test]
fn complete_plan_pressure_preserves_projection_and_counts() {
    owner(|ctx| {
        let local = Budget::new(Capacity::new(0, 1));
        let mut p = projection(ctx, 1, local.clone());
        commit(&mut p, 7, 0);
        let used = ctx.memory().pool(Pool::Checkpoint).used();
        assert!(matches!(
            p.prepare_epoch(8, 1, 8, 1, 1),
            Err(ReducerError::Pressure)
        ));
        assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), used);
        assert_eq!(local.used().items, 1);
        assert_eq!(p.current_epoch(), Some(7));
        assert!(!p.is_offline());
        assert!(matches!(
            p.prepare_epoch(6, 0, 6, 0, 1),
            Err(ReducerError::Epoch)
        ));
    });
}

#[test]
fn new_epoch_commits_during_closing_with_all_later_admission_saturated() {
    let config = BrokerConfig::default().validate().unwrap();
    let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        _ => panic!("bad driver"),
    };
    let options = WorkerOptions {
        driver,
        cpu_policy: CpuPolicy::AllowSharing,
        ..Default::default()
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let (ready, receiver) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(options, move |ctx| {
        let ready = ready.clone();
        async move {
            let local = Budget::new(Capacity::new(0, 2));
            let mut p = projection(&ctx, 2, local.clone());
            commit(&mut p, 7, 0);
            let mut effect = p.prepare_epoch(8, 3, 8, 3, 1).unwrap();
            assert_eq!(local.used().items, 2);
            effect.mark_io_started();
            let epochs = ctx.counts().budget(Count::Epochs);
            let held_epochs = epochs
                .try_reserve(Capacity::new(0, epochs.limit().items - epochs.used().items))
                .unwrap();
            let pool = ctx.memory().pool(Pool::Checkpoint);
            let used = pool.used();
            let limit = pool.limit();
            let held_memory = pool
                .try_reserve(Capacity::new(
                    limit.bytes - used.bytes,
                    limit.items - used.items,
                ))
                .unwrap();
            ready.try_send(()).unwrap();
            ctx.stop()?.await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            let mut change = p
                .commit_epoch(effect)
                .unwrap_or_else(|(_, e)| panic!("{e:?}"));
            assert!(change.step(128).unwrap());
            drop(change);
            assert_eq!(p.point(1), Some(EpochPoint { epoch: 8, start: 3 }));
            assert_eq!(p.current_epoch(), Some(8));
            assert_eq!(local.used().items, 2);
            drop(p);
            drop(held_memory);
            drop(held_epochs);
            Ok(())
        }
    })
    .unwrap();
    receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    foundation.close();
    let report = foundation.drain(Duration::from_secs(5)).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    for pool in Pool::ALL {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
    for count in Count::ALL {
        assert_eq!(foundation.counts().budget(count).used().items, 0);
    }
}

#[test]
fn retirement_lane_and_effect_admission_failure_refund_complete_plans() {
    owner(|ctx| {
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let before = pool.used();
        let operations = ctx.counts().budget(Count::Operations);
        let held_operations = operations
            .try_reserve(Capacity::new(
                0,
                operations.limit().items - operations.used().items,
            ))
            .unwrap();
        assert!(matches!(
            OwnedEpochProjection::prepare(ctx, 2, Budget::new(Capacity::new(0, 2)), 0),
            Err(ReducerError::Pressure)
        ));
        assert_eq!(pool.used(), before);
        drop(held_operations);
        let local = Budget::new(Capacity::new(0, 2));
        let mut p = projection(ctx, 2, local.clone());
        let used = pool.used();
        let limit = pool.limit();
        let held_memory = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .unwrap();
        let epochs_before = ctx.counts().budget(Count::Epochs).used();
        assert!(matches!(
            p.prepare_epoch(7, 0, 7, 0, 1),
            Err(ReducerError::Pressure)
        ));
        assert_eq!(local.used(), Capacity::ZERO);
        assert_eq!(ctx.counts().budget(Count::Epochs).used(), epochs_before);
        assert!(!p.is_offline());
        assert!(p.is_empty());
        drop(held_memory);
        commit(&mut p, 7, 0);
    });
}

#[test]
fn committed_capture_freezes_points_and_returns_pending_epoch_unchanged() {
    owner(|ctx| {
        let mut p = projection(ctx, 4, Budget::new(Capacity::new(0, 4)));
        let permit = p.preclaim_committed_capture().unwrap();
        commit(&mut p, 7, 0);
        commit(&mut p, 8, 3);
        commit(&mut p, 9, 3);
        let mut pending = p.prepare_epoch(10, 4, 10, 4, 1).unwrap();
        pending.mark_io_started();
        let mut cursor = p
            .begin_committed_capture(permit)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        let (pending, error) = p.commit_epoch(pending).err().unwrap();
        assert_eq!(error, ReducerError::Busy);
        let mut rows = Vec::with_capacity(4);
        assert!(!cursor.step(&p, &mut rows, 2).unwrap());
        assert!(cursor.step(&p, &mut rows, 2).unwrap());
        let summary = cursor.finish().unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(summary.rows, 2);
        assert_eq!(summary.current_epoch, Some(9));
        assert_eq!(
            rows,
            [
                crate::codec::state::EpochEntry { epoch: 7, start: 0 },
                crate::codec::state::EpochEntry { epoch: 9, start: 3 }
            ]
        );
        let mut change = p
            .commit_epoch(pending)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        while !change.step(128).unwrap() {}
    });
}
