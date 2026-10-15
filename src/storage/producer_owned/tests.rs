use super::*;
use crate::{
    config::BrokerConfig,
    resources::Count,
    runtime::Foundation,
    storage::reducer::{AdmissionResult, BatchTransition},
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
fn table(ctx: &ShardContext) -> OwnedProducerTable {
    let mut i = OwnedProducerTable::prepare(ctx, Budget::new(Capacity::new(0, 32))).unwrap();
    while !i.step(128).unwrap() {}
    i.finish().unwrap_or_else(|(_, e)| panic!("{e:?}"))
}
fn lookup(t: &OwnedProducerTable, pid: i64) -> LookupStep {
    let mut c = t.begin_lookup(pid).unwrap();
    loop {
        match t
            .step_lookup(c, 128)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"))
        {
            LookupStep::Pending(n) => c = n,
            s => return s,
        }
    }
}
fn vacant(t: &OwnedProducerTable, pid: i64) -> ProducerVacancy {
    match lookup(t, pid) {
        LookupStep::Vacant(v) => v,
        _ => panic!("not vacant"),
    }
}
fn effect(e: &mut ProducerEntry, epoch: i16, seq: i32, base: i64) -> PreparedEffect {
    match e
        .admit_batch(BatchTransition {
            epoch,
            first_sequence: seq,
            records: 1,
            base,
            max_timestamp: 42,
            broker_time: 1000,
        })
        .unwrap()
    {
        AdmissionResult::New(e) => e,
        _ => panic!("not append"),
    }
}
fn insert(t: &mut OwnedProducerTable, pid: i64) -> ProducerKey {
    let v = vacant(t, pid);
    let mut p = t.reserve_absent(v).unwrap_or_else(|(_, e)| panic!("{e:?}"));
    let e = effect(p.entry_mut(), 2, 7, 0);
    let (k, e) = t.install(p, e).unwrap_or_else(|(_, _, e)| panic!("{e:?}"));
    t.get_mut(&k)
        .unwrap()
        .commit(e)
        .unwrap_or_else(|(_, e)| panic!("{e:?}"));
    k
}
fn expire(t: &mut OwnedProducerTable, k: &ProducerKey) {
    let e = t.get_mut(k).unwrap().admit_expiry(1002, 1).unwrap();
    t.get_mut(k)
        .unwrap()
        .commit(e)
        .unwrap_or_else(|(_, e)| panic!("{e:?}"));
    t.remove_expired(k).unwrap();
}
#[test]
fn bounded_collision_lookup_and_fifo_modular_higher_epoch_effects() {
    owner(|ctx| {
        let mut t = table(ctx);
        assert_eq!(t.backing.as_ref().unwrap().slots.len(), 8192);
        assert_eq!(t.producers.limit().items, 4096);
        for i in 0..129 {
            drop(insert(&mut t, 1 + (i as i64) * 8192));
        }
        let c = t.begin_lookup(1 + 128 * 8192).unwrap();
        let c = match t
            .step_lookup(c, usize::MAX)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"))
        {
            LookupStep::Pending(c) => c,
            _ => panic!("exceeded 128 cells"),
        };
        assert_eq!(c.visited, 128);
        let k = match t
            .step_lookup(c, 128)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"))
        {
            LookupStep::Found(k) => k,
            _ => panic!(),
        };
        let e1 = effect(t.get_mut(&k).unwrap(), 2, 8, 1);
        let e2 = effect(t.get_mut(&k).unwrap(), 3, 0, 2);
        let (e2, error) = t.get_mut(&k).unwrap().commit(e2).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        t.get_mut(&k)
            .unwrap()
            .commit(e1)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        t.get_mut(&k)
            .unwrap()
            .commit(e2)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(t.get_mut(&k).unwrap().committed().unwrap().next_sequence, 1);
        let v = vacant(&t, i64::MAX);
        let mut p = t.reserve_absent(v).unwrap_or_else(|(_, e)| panic!("{e:?}"));
        let first = effect(p.entry_mut(), 2, i32::MAX, 0);
        let (modular, first) = t
            .install(p, first)
            .unwrap_or_else(|(_, _, e)| panic!("{e:?}"));
        let second = effect(t.get_mut(&modular).unwrap(), 2, 0, 1);
        t.get_mut(&modular)
            .unwrap()
            .commit(first)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        t.get_mut(&modular)
            .unwrap()
            .commit(second)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(
            t.get_mut(&modular)
                .unwrap()
                .committed()
                .unwrap()
                .next_sequence,
            1
        );
        assert!(matches!(t.remove_expired(&k), Err(ReducerError::Busy)));
        expire(&mut t, &k);
        assert!(matches!(t.get_mut(&k), Err(ReducerError::Stale)));
    });
}
#[test]
fn detached_refusal_discarded_effect_and_exact_install_binding() {
    owner(|ctx| {
        let mut a = table(ctx);
        let mut b = table(ctx);
        let v = vacant(&a, i64::MAX);
        let mut p = a.reserve_absent(v).unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(a.len(), 0);
        let e = effect(p.entry_mut(), 2, 7, 0);
        let (p, e, error) = b.install(p, e).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        assert_eq!(a.len(), 0);
        assert_eq!(b.len(), 0);
        let (k, e) = a.install(p, e).unwrap_or_else(|(_, _, e)| panic!("{e:?}"));
        a.get_mut(&k)
            .unwrap()
            .commit(e)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        let v = vacant(&a, 42);
        let mut p = a.reserve_absent(v).unwrap_or_else(|(_, e)| panic!("{e:?}"));
        drop(effect(p.entry_mut(), 2, 7, 0));
        let e = effect(p.entry_mut(), 2, 8, 1);
        let (p, e, error) = a.install(p, e).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        drop(e);
        drop(p);
        assert_eq!(a.len(), 1);
        let kclone = k.try_clone(ctx).unwrap();
        drop(a);
        assert!(kclone.pin.control.get().closed.get());
        assert!(matches!(b.get_mut(&kclone), Err(ReducerError::Stale)));
        drop(kclone);
        drop(k);
    });
}
#[test]
fn producer_and_backing_pressure_refund_absent_reservations() {
    owner(|ctx| {
        let mut t = table(ctx);
        let v = vacant(&t, 42);
        let count = ctx.counts().budget(Count::Producers);
        let held = count
            .try_reserve(Capacity::new(0, count.limit().items - count.used().items))
            .unwrap();
        let (v, e) = t.reserve_absent(v).err().unwrap();
        assert_eq!(e, ReducerError::Pressure);
        assert!(t.is_empty());
        assert_eq!(t.producers.used(), Capacity::ZERO);
        drop(held);
        let pool = ctx.memory().pool(Pool::Producer);
        let used = pool.used();
        let lim = pool.limit();
        let held = pool
            .try_reserve(Capacity::new(
                lim.bytes - used.bytes,
                lim.items - used.items,
            ))
            .unwrap();
        let (v, e) = t.reserve_absent(v).err().unwrap();
        assert_eq!(e, ReducerError::Pressure);
        assert!(t.is_empty());
        assert_eq!(t.producers.used(), Capacity::ZERO);
        drop(held);
        let p = t.reserve_absent(v).unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(t.producers.used().items, 1);
        drop(p);
        assert_eq!(t.producers.used(), Capacity::ZERO);
        assert!(t.is_empty());
    });
}
#[test]
fn configured_full_capacity_refuses_without_inventing_row() {
    owner(|ctx| {
        let mut t = table(ctx);
        for pid in 0..4096 {
            drop(insert(&mut t, pid));
        }
        assert_eq!(t.len(), 4096);
        assert_eq!(t.producers.used().items, 4096);
        let v = vacant(&t, 4096);
        let (v, e) = t.reserve_absent(v).err().unwrap();
        assert_eq!(e, ReducerError::Pressure);
        drop(v);
        assert_eq!(t.len(), 4096);
    });
}
#[test]
fn full_tombstone_probe_and_reuse_remain_bounded() {
    owner(|ctx| {
        let mut t = table(ctx);
        for pid in 0..8192 {
            let k = insert(&mut t, pid);
            expire(&mut t, &k);
        }
        assert!(t.is_empty());
        let mut c = t.begin_lookup(8192).unwrap();
        let mut turns = 0;
        loop {
            turns += 1;
            match t
                .step_lookup(c, usize::MAX)
                .unwrap_or_else(|(_, e)| panic!("{e:?}"))
            {
                LookupStep::Pending(n) => c = n,
                LookupStep::Vacant(v) => {
                    assert_eq!(turns, 64);
                    let mut p = t.reserve_absent(v).unwrap_or_else(|(_, e)| panic!("{e:?}"));
                    let e = effect(p.entry_mut(), 2, 7, 0);
                    let (k, e) = t.install(p, e).unwrap_or_else(|(_, _, e)| panic!("{e:?}"));
                    t.get_mut(&k)
                        .unwrap()
                        .commit(e)
                        .unwrap_or_else(|(_, e)| panic!("{e:?}"));
                    break;
                }
                _ => panic!(),
            }
        }
    });
}
#[test]
fn partial_initializer_and_populated_table_drop_retire_after_actual_joins() {
    owner(|ctx| {
        let mut i = OwnedProducerTable::prepare(ctx, Budget::new(Capacity::new(0, 32))).unwrap();
        assert!(!i.step(usize::MAX).unwrap());
        assert_eq!(
            i.table
                .as_ref()
                .unwrap()
                .backing
                .as_ref()
                .unwrap()
                .slots
                .len(),
            128
        );
        drop(i);
        let mut t = table(ctx);
        for pid in 0..129 {
            drop(insert(&mut t, pid));
        }
        drop(t);
    });
}

#[test]
fn replaced_entry_pid_cannot_rebind_vacancy_or_stable_key() {
    owner(|ctx| {
        let mut t = table(ctx);
        let vacancy = vacant(&t, 42);
        let mut prepared = t
            .reserve_absent(vacancy)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        let replacement = ProducerEntry::new(ctx, &t.producers, &t.operations, 43, None).unwrap();
        let original = std::mem::replace(prepared.entry_mut(), replacement);
        let e = effect(prepared.entry_mut(), 2, 7, 0);
        let (mut prepared, e, error) = t.install(prepared, e).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        assert!(t.is_empty());
        assert_eq!(prepared.entry_mut().producer_id(), 43);
        assert_eq!(e.ordinal(), 1);
        drop(e);
        drop(prepared);
        drop(original);
        assert_eq!(t.producers.used(), Capacity::ZERO);
        let mut donor = table(ctx);
        let donor_key = insert(&mut donor, 42);
        let seed = donor.get_mut(&donor_key).unwrap().committed().unwrap();
        let vacancy = vacant(&t, 42);
        let mut prepared = t
            .reserve_absent(vacancy)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        let seeded = ProducerEntry::new(ctx, &t.producers, &t.operations, 42, Some(seed)).unwrap();
        let original = std::mem::replace(prepared.entry_mut(), seeded);
        let e = effect(prepared.entry_mut(), 2, 8, 1);
        let (mut prepared, e, error) = t.install(prepared, e).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        assert!(t.is_empty());
        assert_eq!(prepared.entry_mut().committed(), Some(seed));
        assert_eq!(e.ordinal(), 1);
        drop(e);
        drop(prepared);
        drop(original);
        assert_eq!(t.producers.used(), Capacity::ZERO);
        drop(donor_key);
        drop(donor);
        let key = insert(&mut t, 42);
        let replacement = ProducerEntry::new(ctx, &t.producers, &t.operations, 43, None).unwrap();
        let original = std::mem::replace(t.get_mut(&key).unwrap(), replacement);
        assert!(matches!(t.get_mut(&key), Err(ReducerError::Stale)));
        assert_eq!(t.len(), 1);
        assert!(matches!(t.remove_expired(&key), Err(ReducerError::Stale)));
        drop(original);
    });
}

#[test]
fn committed_capture_scans_real_slots_and_blocks_mutations_only_after_activation() {
    owner(|ctx| {
        let mut t = table(ctx);
        let permit = t.preclaim_committed_capture().unwrap();
        let key = insert(&mut t, 42);
        let projected = effect(t.get_mut(&key).unwrap(), 2, 8, 1);
        let before = t.get_mut(&key).unwrap().committed().unwrap();
        let mut rows = Vec::with_capacity(t.capture_row_capacity());
        let address = rows.as_ptr();
        let mut cursor = t
            .begin_committed_capture(permit)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert!(matches!(t.get_mut(&key), Err(ReducerError::Busy)));
        let mut previous = 0;
        loop {
            let done = cursor.step(&t, &mut rows, usize::MAX).unwrap();
            let now = cursor.summary().slots_visited;
            assert!((now - previous) * 16 <= 128);
            previous = now;
            if done {
                break;
            }
        }
        let summary = cursor.finish().unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(summary.slots_visited, 8192);
        assert_eq!(summary.rows, 1);
        assert_eq!(summary.retries, 1);
        assert_eq!(rows.as_ptr(), address);
        assert_eq!(rows, [before]);
        t.get_mut(&key)
            .unwrap()
            .commit(projected)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        assert_eq!(
            t.get_mut(&key).unwrap().committed().unwrap().next_sequence,
            9
        );
    });
}

#[test]
fn committed_capture_refuses_foreign_and_undersized_inputs_and_abort_releases_guard() {
    owner(|ctx| {
        let mut t = table(ctx);
        let other = table(ctx);
        let key = insert(&mut t, 42);
        let permit = t.preclaim_committed_capture().unwrap();
        let (permit, error) = other.begin_committed_capture(permit).err().unwrap();
        assert_eq!(error, ReducerError::Stale);
        let mut cursor = t
            .begin_committed_capture(permit)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        let mut rows = Vec::new();
        assert_eq!(cursor.step(&t, &mut rows, 128), Err(ReducerError::Invalid));
        assert_eq!(cursor.summary().slots_visited, 0);
        rows.reserve(1);
        assert_eq!(
            cursor.step(&other, &mut rows, 128),
            Err(ReducerError::Stale)
        );
        assert!(rows.is_empty());
        drop(cursor);
        assert!(t.get_mut(&key).is_ok());
    });
}

#[test]
fn expiry_scan_is_bounded_rollback_safe_and_excludes_pending_mutations() {
    owner(|ctx| {
        let mut t = table(ctx);
        let key = insert(&mut t, 25);
        let mut next = 0;
        assert!(t.scan_expiry(&mut next, 1002, 1).unwrap().is_none());
        assert_eq!(next, 8, "empty cells still consume the scan budget");
        next = 24;
        assert!(t.scan_expiry(&mut next, 999, 1).unwrap().is_none());
        assert_eq!(next, 32, "rollback cannot accelerate eligibility");
        next = 24;
        assert!(t.scan_expiry(&mut next, 1000, 1).unwrap().is_none());
        next = 24;
        let (candidate, state) = t.scan_expiry(&mut next, 1001, 1).unwrap().unwrap();
        assert_eq!(candidate.producer_id(), 25);
        assert_eq!(
            (state.epoch, state.last_broker_time, state.activity_revision),
            (2, 1000, 1)
        );
        assert_eq!(next, 26);
        let pending = effect(t.get_mut(&key).unwrap(), 2, 8, 1);
        next = 24;
        assert!(t.scan_expiry(&mut next, 1002, 1).unwrap().is_none());
        assert!(matches!(
            t.get_mut(&key).unwrap().admit_expiry(1002, 1),
            Err(ReducerError::Busy)
        ));
        t.get_mut(&key)
            .unwrap()
            .commit(pending)
            .unwrap_or_else(|(_, e)| panic!("{e:?}"));
        let expire = t.get_mut(&key).unwrap().admit_expiry(1002, 1).unwrap();
        assert!(matches!(
            t.get_mut(&key).unwrap().admit_batch(BatchTransition {
                epoch: 2,
                first_sequence: 9,
                records: 1,
                base: 2,
                max_timestamp: 42,
                broker_time: 1002,
            }),
            Err(ReducerError::Busy)
        ));
        assert!(matches!(t.remove_expired(&key), Err(ReducerError::Busy)));
        // Dropping an accepted effect cannot erase qualified committed state.
        drop(expire);
        assert_eq!(
            t.get_mut(&key)
                .unwrap()
                .committed()
                .unwrap()
                .activity_revision,
            2
        );
        assert!(matches!(t.remove_expired(&key), Err(ReducerError::Busy)));
        t.get_mut(&key).unwrap().abort_all().unwrap();
        next = 24;
        assert!(matches!(
            t.scan_expiry(&mut next, 1003, 1),
            Err(ReducerError::Offline)
        ));
    });
}
