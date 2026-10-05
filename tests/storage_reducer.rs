//! Reducer/state primitives with explicit seeded authority; no producer allocator
//! or Kafka idempotence/writer claim. Literal state is authored independently.
use kascada::{
    codec::{
        envelope::PartitionCommand,
        state::{ArrayItem, Limits, RecordKind, RecordRef, ValueRef},
    },
    config::BrokerConfig,
    resources::{Budget, Capacity, Count, Pool},
    runtime::{Foundation, ShardContext},
    storage::reducer::*,
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, WorkerOptions},
};
use std::{
    sync::{Arc, mpsc},
    time::Duration,
};
#[path = "support/storage_fixtures.rs"]
mod storage_fixtures;
fn seeded() -> ProducerState {
    let bytes = storage_fixtures::literal("populated-checkpoint-payload");
    let ValueRef::Array(a) = RecordRef::payload(RecordKind::Checkpoint, &bytes)
        .field(5, Limits::default())
        .unwrap()
    else {
        panic!()
    };
    let ArrayItem::Producer(p) = a.iter().next().unwrap().unwrap() else {
        panic!()
    };
    ProducerState::from_checkpoint(p).unwrap()
}
fn batch(seq: i32, base: i64) -> BatchTransition {
    BatchTransition {
        epoch: 2,
        first_sequence: seq,
        records: 1,
        base,
        max_timestamp: 42,
        broker_time: 1001,
    }
}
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
fn effect(result: AdmissionResult) -> PreparedEffect {
    match result {
        AdmissionResult::New(e) => e,
        _ => panic!("expected new"),
    }
}
#[test]
fn golden_five_ranges_modular_sequence_and_exact_companion_replay() {
    let state = seeded();
    assert_eq!(state.ranges().count(), 5);
    assert_eq!(state.next_sequence, 5);
    assert_eq!(state.ranges().next().unwrap().last_sequence, 0);
    let BatchReduction::New {
        state: next,
        activity,
    } = reduce_batch(11, Some(state), batch(5, 7)).unwrap()
    else {
        panic!()
    };
    assert_eq!(
        activity,
        PartitionCommand::ProducerActivity {
            producer_id: 11,
            epoch: 2,
            batch_base_offset: 7,
            batch_last_offset: 7,
            activity_revision: 6,
            assigned_broker_time_ms: 1001
        }
    );
    assert_eq!(next.activity_revision, 6);
    assert_eq!(next.next_sequence, 6);
    assert_eq!(next.ranges().count(), 5);
    assert_eq!(
        replay_batch(11, Some(state), batch(5, 7), activity).unwrap(),
        next
    );
    let PartitionCommand::ProducerActivity {
        producer_id,
        epoch,
        batch_base_offset,
        batch_last_offset,
        activity_revision,
        assigned_broker_time_ms,
    } = activity
    else {
        panic!()
    };
    assert_eq!(
        replay_batch(
            11,
            Some(state),
            batch(5, 7),
            PartitionCommand::ProducerActivity {
                producer_id,
                epoch,
                batch_base_offset,
                batch_last_offset,
                activity_revision: activity_revision + 1,
                assigned_broker_time_ms
            }
        ),
        Err(ReducerError::Invalid)
    );
    let mut wrap = batch(i32::MAX - 1, 0);
    wrap.records = 3;
    let BatchReduction::New { state, .. } = reduce_batch(11, None, wrap).unwrap() else {
        panic!()
    };
    assert_eq!(state.next_sequence, 1);
    assert_eq!(state.ranges().next().unwrap().last_sequence, 0);
}
#[test]
fn errors_higher_epoch_and_expiry_versions_leave_input_unchanged() {
    let state = seeded();
    assert_eq!(
        reduce_batch(11, Some(state), batch(6, 7)),
        Err(ReducerError::Sequence)
    );
    let mut b = batch(5, 7);
    b.epoch = 1;
    assert_eq!(reduce_batch(11, Some(state), b), Err(ReducerError::Epoch));
    b.epoch = 3;
    assert_eq!(
        reduce_batch(11, Some(state), b),
        Err(ReducerError::Sequence)
    );
    b.first_sequence = 0;
    let BatchReduction::New { state: next, .. } = reduce_batch(11, Some(state), b).unwrap() else {
        panic!()
    };
    assert_eq!(next.ranges().count(), 1);
    assert_eq!(next.activity_revision, 6);
    b.base = i64::MAX;
    assert_eq!(reduce_batch(11, None, b), Err(ReducerError::Overflow));
    let mut exhausted = state;
    exhausted.activity_revision = u64::MAX;
    assert_eq!(
        reduce_batch(11, Some(exhausted), batch(5, 7)),
        Err(ReducerError::Overflow)
    );
    let command = PartitionCommand::ProducerExpire {
        producer_id: 11,
        expected_epoch: 2,
        expected_last_offset: 6,
        expected_activity_revision: 5,
        expiration_broker_time_ms: 1000,
    };
    replay_expiry(11, state, command).unwrap();
    assert_eq!(
        replay_expiry(12, state, command),
        Err(ReducerError::Invalid)
    );
    assert_eq!(state, seeded());
}
#[test]
fn charged_speculative_effects_fifo_duplicates_abort_and_final_identity_retirement() {
    owner(|ctx| {
        let producers = Budget::new(Capacity::new(0, 2));
        let operations = Budget::new(Capacity::new(0, 2));
        let mut entry =
            ProducerEntry::new(ctx, &producers, &operations, 11, Some(seeded())).unwrap();
        let first = effect(entry.admit_batch(batch(5, 7)).unwrap());
        assert_eq!(entry.committed().unwrap().next_sequence, 5);
        assert!(matches!(
            entry.admit_batch(batch(5, 99)).unwrap(),
            AdmissionResult::Duplicate(Duplicate::Pending(_))
        ));
        let mut changed = batch(5, 99);
        changed.max_timestamp = 9999;
        assert!(
            matches!(entry.admit_batch(changed).unwrap(), AdmissionResult::Duplicate(Duplicate::Pending(range)) if range.max_timestamp == 42)
        );
        let second = effect(entry.admit_batch(batch(6, 8)).unwrap());
        let (second, error) = entry.commit(second).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        assert_eq!(entry.committed().unwrap().next_sequence, 5);
        assert!(matches!(
            entry.admit_batch(batch(7, 9)),
            Err(ReducerError::Pressure)
        ));
        assert_eq!(entry.projected().unwrap().next_sequence, 7);
        entry.commit(first).unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert!(matches!(
            entry.admit_batch(batch(5, 99)).unwrap(),
            AdmissionResult::Duplicate(Duplicate::Committed(_))
        ));
        entry.abort_all().unwrap();
        let (second, error) = entry.commit(second).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        assert_eq!(entry.projected(), entry.committed());
        assert_eq!(entry.pending(), 0);
        assert!(entry.is_offline());
        assert!(matches!(
            entry.admit_batch(batch(6, 8)),
            Err(ReducerError::Offline)
        ));
        drop(entry);
        assert_eq!(producers.used().items, 1);
        assert_eq!(ctx.counts().budget(Count::Producers).used().items, 1);
        drop(second);
        assert_eq!(producers.used(), Capacity::ZERO);
        assert_eq!(operations.used(), Capacity::ZERO);
    });
}
#[test]
fn expiry_closes_mutation_admission_and_commits_only_exact_prepared_state() {
    owner(|ctx| {
        let local = Budget::new(Capacity::new(0, 1));
        let operations = Budget::new(Capacity::new(0, 1));
        let mut entry = ProducerEntry::new(ctx, &local, &operations, 11, Some(seeded())).unwrap();
        assert!(matches!(
            entry.admit_expiry(999, 0),
            Err(ReducerError::Invalid)
        ));
        assert!(matches!(
            entry.admit_expiry(1001, 2),
            Err(ReducerError::Invalid)
        ));
        let expiry = entry.admit_expiry(1002, 2).unwrap();
        assert_eq!(entry.committed(), Some(seeded()));
        assert!(matches!(
            entry.admit_batch(batch(5, 7)),
            Err(ReducerError::Busy)
        ));
        replay_expiry(11, seeded(), expiry.command()).unwrap();
        entry
            .commit(expiry)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(entry.committed(), None);
        // Genuine absence may start at a nonzero sequence, without inventing an ID.
        let next = effect(entry.admit_batch(batch(91, 7)).unwrap());
        entry.commit(next).unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(entry.committed().unwrap().activity_revision, 1);
    });
}
#[test]
fn incremental_empty_epochs_l_anchor_pruning_capacity_and_retirement() {
    owner(|ctx| {
        let bytes = EpochProjection::backing_bytes(4).unwrap();
        let mut backing = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(bytes, 1))
            .unwrap();
        let mut slots = [const { EpochSlot::empty() }; 4];
        let local = Budget::new(Capacity::new(0, 4));
        let mut init =
            EpochProjection::prepare(ctx, &mut slots, &mut backing, local.clone(), 0).unwrap();
        while !init.step(1).unwrap() {}
        let mut p = init.finish().unwrap();
        for (epoch, start) in [(7, 0), (8, 0), (9, 3), (10, 6), (11, 9)] {
            let mut change = p.begin_committed_epoch(epoch, start, epoch, start).unwrap();
            while !change.step(1).unwrap() {}
        }
        assert_eq!(p.len(), 4);
        assert_eq!(p.point(0), Some(EpochPoint { epoch: 8, start: 0 }));
        assert_eq!(local.used().items, 4);
        assert!(matches!(p.begin_prune(0, 0), Err(ReducerError::Invalid)));
        assert_eq!(p.len(), 4);
        assert_eq!(p.log_start(), 0);
        assert_eq!(local.used().items, 4);
        assert!(matches!(
            p.begin_committed_epoch(12, 10, 12, 10),
            Err(ReducerError::Pressure)
        ));
        // Repeated empty epoch may replace a point even at the exact count cap.
        let mut replacement = p.begin_committed_epoch(12, 9, 12, 9).unwrap();
        assert!(!replacement.step(1).unwrap());
        assert_eq!(local.used().items, 4);
        assert!(replacement.step(1).unwrap());
        drop(replacement);
        assert_eq!(p.current_epoch(), Some(12));
        assert_eq!(local.used().items, 4);
        let mut change = p.begin_prune(8, 9).unwrap();
        while !change.step(1).unwrap() {}
        drop(change);
        assert_eq!(p.len(), 2);
        assert_eq!(
            p.point(0),
            Some(EpochPoint {
                epoch: 10,
                start: 6
            })
        );
        assert_eq!(
            p.point(1),
            Some(EpochPoint {
                epoch: 12,
                start: 9
            })
        );
        assert_eq!(p.log_start(), 8);
        assert_eq!(local.used().items, 2);
        let mut retire = p.begin_retire().unwrap();
        while !retire.step(1).unwrap() {}
        drop(retire);
        assert_eq!(local.used(), Capacity::ZERO);
        drop(p);
        drop(slots);
        drop(backing);
    });
}
#[test]
fn abandoned_projection_changes_fence_availability_and_retire_safely() {
    owner(|ctx| {
        let mut backing = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(EpochProjection::backing_bytes(2).unwrap(), 1))
            .unwrap();
        let mut slots = [const { EpochSlot::empty() }; 2];
        let local = Budget::new(Capacity::new(0, 2));
        let mut init =
            EpochProjection::prepare(ctx, &mut slots, &mut backing, local.clone(), 0).unwrap();
        while !init.step(1).unwrap() {}
        let mut p = init.finish().unwrap();
        let change = p.begin_committed_epoch(1, 0, 1, 0).unwrap();
        drop(change);
        assert!(p.is_offline());
        assert!(matches!(
            p.begin_committed_epoch(2, 0, 2, 0),
            Err(ReducerError::Offline)
        ));
        let mut retire = p.begin_retire().unwrap();
        while !retire.step(1).unwrap() {}
        drop(retire);
        drop(p);
        drop(slots);
        drop(backing);
        assert_eq!(local.used(), Capacity::ZERO);
    });
}

#[test]
fn failed_factories_and_admission_preserve_all_prior_credits() {
    owner(|ctx| {
        let local = Budget::new(Capacity::new(0, 1));
        let operations = Budget::new(Capacity::new(0, 1));
        let empty = Budget::new(Capacity::ZERO);
        let before = ctx.memory().pool(Pool::Producer).used();
        let counts = ctx.counts().budget(Count::Producers).used();
        assert!(matches!(
            ProducerEntry::new(ctx, &empty, &operations, 11, Some(seeded())),
            Err(ReducerError::Pressure)
        ));
        assert_eq!(ctx.memory().pool(Pool::Producer).used(), before);
        assert_eq!(ctx.counts().budget(Count::Producers).used(), counts);
        let mut invalid = seeded();
        invalid.next_sequence = -1;
        assert!(matches!(
            ProducerEntry::new(ctx, &local, &operations, 11, Some(invalid)),
            Err(ReducerError::Invalid)
        ));
        assert!(matches!(
            ProducerEntry::new(ctx, &local, &operations, 12, Some(seeded())),
            Err(ReducerError::Invalid)
        ));
        assert_eq!(local.used(), Capacity::ZERO);
        let mut entry = ProducerEntry::new(ctx, &local, &operations, 11, Some(seeded())).unwrap();
        let pool = ctx.memory().pool(Pool::Producer);
        let used = pool.used();
        let limit = pool.limit();
        let pressure = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .unwrap();
        assert!(matches!(
            entry.admit_batch(batch(5, 7)),
            Err(ReducerError::Pressure)
        ));
        assert_eq!(entry.projected(), Some(seeded()));
        assert_eq!(entry.pending(), 0);
        assert_eq!(operations.used(), Capacity::ZERO);
        drop(pressure);
        drop(entry);
        assert_eq!(local.used(), Capacity::ZERO);
        let mut slots = [const { EpochSlot::empty() }; 2];
        let required = EpochProjection::backing_bytes(2).unwrap();
        let mut too_small = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(required - 1, 1))
            .unwrap();
        let epochs = Budget::new(Capacity::new(0, 2));
        assert!(matches!(
            EpochProjection::prepare(ctx, &mut slots, &mut too_small, epochs.clone(), 0),
            Err(ReducerError::Invalid)
        ));
        assert_eq!(epochs.used(), Capacity::ZERO);
        drop(slots);
        drop(too_small);
    });
}

#[test]
fn wrong_executor_refuses_mutation_and_returns_owned_effect_unchanged() {
    owner(|ctx| {
        let local = Budget::new(Capacity::new(0, 1));
        let operations = Budget::new(Capacity::new(0, 1));
        let mut entry = ProducerEntry::new(ctx, &local, &operations, 11, Some(seeded())).unwrap();
        let effect = effect(entry.admit_batch(batch(5, 7)).unwrap());
        let charged = ctx.memory().pool(Pool::Producer).used();
        let mut builder = compio::driver::ProactorBuilder::new();
        builder
            .driver_type(compio::driver::DriverType::Poll)
            .thread_pool_limit(0);
        let nested = compio::runtime::Runtime::builder()
            .with_proactor(builder)
            .build()
            .unwrap();
        let (effect, error) = nested.enter(|| {
            assert!(matches!(
                entry.admit_batch(batch(6, 8)),
                Err(ReducerError::Owner)
            ));
            entry.commit(effect).err().unwrap()
        });
        assert_eq!(error, ReducerError::Owner);
        assert_eq!(ctx.memory().pool(Pool::Producer).used(), charged);
        assert_eq!(entry.committed(), Some(seeded()));
        assert_eq!(entry.projected().unwrap().next_sequence, 6);
        entry
            .commit(effect)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        drop(nested);
    });
}
#[test]
fn historical_epoch_transition_preserves_pruned_anchor_and_empty_epoch_replacement() {
    use kascada::storage::reducer::{EpochPoint, EpochReduction, reduce_epoch_start};
    let cases = [
        (None, EpochPoint { epoch: 7, start: 0 }, 0, 0, false),
        (
            Some(EpochPoint { epoch: 7, start: 0 }),
            EpochPoint { epoch: 8, start: 0 },
            0,
            0,
            true,
        ),
        (
            Some(EpochPoint { epoch: 8, start: 0 }),
            EpochPoint { epoch: 9, start: 3 },
            0,
            3,
            false,
        ),
        // Pruning preserves an epoch anchor below L; a restart must accept it.
        (
            Some(EpochPoint { epoch: 9, start: 3 }),
            EpochPoint {
                epoch: 10,
                start: 9,
            },
            6,
            9,
            false,
        ),
        (
            Some(EpochPoint {
                epoch: 10,
                start: 9,
            }),
            EpochPoint {
                epoch: 11,
                start: 9,
            },
            9,
            9,
            true,
        ),
        // Historical transitions need no present-day authority epoch.
        (None, EpochPoint { epoch: 2, start: 6 }, 6, 6, false),
    ];
    for (previous, point, l, c, replace_last) in cases {
        assert_eq!(
            reduce_epoch_start(previous, point, l, c),
            Ok(EpochReduction {
                point,
                replace_last
            })
        );
    }
}

#[test]
fn historical_epoch_transition_rejects_invalid_frontiers_and_order() {
    use kascada::storage::reducer::{EpochPoint, ReducerError, reduce_epoch_start};
    let old = Some(EpochPoint { epoch: 7, start: 3 });
    let cases = [
        (None, EpochPoint { epoch: 7, start: 3 }, 0, 3),
        (
            None,
            EpochPoint {
                epoch: -1,
                start: 0,
            },
            0,
            0,
        ),
        (None, EpochPoint { epoch: 7, start: 0 }, -1, 0),
        (None, EpochPoint { epoch: 7, start: 0 }, 1, 0),
        (old, EpochPoint { epoch: 7, start: 3 }, 0, 3),
        (old, EpochPoint { epoch: 6, start: 3 }, 0, 3),
        (old, EpochPoint { epoch: 8, start: 2 }, 0, 2),
        (old, EpochPoint { epoch: 8, start: 4 }, 0, 3),
        (old, EpochPoint { epoch: 8, start: 3 }, 4, 3),
        (
            Some(EpochPoint {
                epoch: -1,
                start: 0,
            }),
            EpochPoint { epoch: 0, start: 0 },
            0,
            0,
        ),
        (
            Some(EpochPoint {
                epoch: 7,
                start: -1,
            }),
            EpochPoint { epoch: 8, start: 0 },
            0,
            0,
        ),
        (
            Some(EpochPoint {
                epoch: i32::MAX,
                start: 0,
            }),
            EpochPoint {
                epoch: i32::MAX,
                start: 0,
            },
            0,
            0,
        ),
    ];
    for (previous, point, l, c) in cases {
        assert_eq!(
            reduce_epoch_start(previous, point, l, c),
            Err(ReducerError::Epoch)
        );
    }
}
