//! Independent public-API resource contract checks, not filesystem/broker evidence.
use kascada::buffer::{BufferError, OwnedBuffer};
use kascada::disk::{DiskAdmission, DiskBudgets, DiskClass};
use kascada::resources::{Admission, Budget, Capacity, Reservation, ReserveError};
use std::sync::{Arc, Barrier, Mutex};

fn capacity(bytes: u64, items: u64) -> Capacity {
    Capacity::new(bytes, items)
}
fn zero(budget: &Budget) {
    assert_eq!(budget.used(), Capacity::ZERO);
}

#[test]
fn count_and_bytes_each_enforce_exact_limits_and_failed_axes_refund() {
    let budget = Budget::new(capacity(12, 3));
    let first = budget.try_reserve(capacity(10, 1)).unwrap();
    assert_eq!(
        budget.try_reserve(capacity(3, 1)).err(),
        Some(ReserveError::Exhausted)
    );
    assert_eq!(budget.used(), capacity(10, 1));
    let second = budget.try_reserve(capacity(2, 2)).unwrap();
    assert_eq!(budget.used(), capacity(12, 3));
    assert_eq!(
        budget.try_reserve(capacity(0, 1)).err(),
        Some(ReserveError::Exhausted)
    );
    assert_eq!(
        budget.try_reserve(capacity(1, 0)).err(),
        Some(ReserveError::Exhausted)
    );
    drop(first);
    assert_eq!(budget.used(), capacity(2, 2));
    drop(second);
    zero(&budget);
}

#[test]
fn zero_and_maximal_charges_have_no_overflow_or_wraparound() {
    let disabled = Budget::new(Capacity::ZERO);
    let empty = disabled.try_reserve(Capacity::ZERO).unwrap();
    assert_eq!(
        disabled.try_reserve(capacity(1, 0)).err(),
        Some(ReserveError::Impossible)
    );
    drop(empty);
    zero(&disabled);
    let maximum = Budget::new(capacity(u64::MAX, u64::MAX));
    let full = maximum.try_reserve(capacity(u64::MAX, u64::MAX)).unwrap();
    assert_eq!(maximum.used(), capacity(u64::MAX, u64::MAX));
    assert_eq!(
        maximum.try_reserve(capacity(1, 0)).err(),
        Some(ReserveError::Exhausted)
    );
    assert_eq!(
        maximum.try_reserve(capacity(0, 1)).err(),
        Some(ReserveError::Exhausted)
    );
    assert_eq!(maximum.used(), capacity(u64::MAX, u64::MAX));
    drop(full);
    zero(&maximum);
}

#[test]
fn transaction_rolls_back_at_every_acquisition_index() {
    for failing in 0..4 {
        let budgets = std::array::from_fn::<_, 4, _>(|_| Budget::new(capacity(20, 4)));
        let obstruction = budgets[failing].try_reserve(capacity(20, 4)).unwrap();
        let before = budgets.each_ref().map(Budget::used);
        let plan = budgets.each_ref().map(|budget| (budget, capacity(7, 1)));
        assert_eq!(
            Reservation::try_acquire(plan).err(),
            Some(ReserveError::Exhausted)
        );
        assert_eq!(budgets.each_ref().map(Budget::used), before);
        drop(obstruction);
        for budget in &budgets {
            zero(budget);
        }
    }
}

#[test]
fn plan_preflight_rejects_impossible_and_aliased_quotas() {
    let a = Budget::new(capacity(100, 10));
    let b = Budget::new(capacity(1, 1));
    assert_eq!(
        Reservation::try_acquire([(&a, capacity(10, 1)), (&b, capacity(2, 1))]).err(),
        Some(ReserveError::Impossible)
    );
    let alias = a.clone();
    assert!(a.same_budget(&alias));
    assert!(!a.same_budget(&b));
    assert_eq!(
        Reservation::try_acquire([(&a, capacity(10, 1)), (&alias, capacity(10, 1))]).err(),
        Some(ReserveError::DuplicateBudget)
    );
    assert_eq!(
        Reservation::try_acquire([(&a, capacity(10, 0)), (&alias, capacity(10, 0))]).err(),
        Some(ReserveError::DuplicateBudget)
    );
    zero(&a);
    zero(&b);
    let empty = Reservation::<0>::try_acquire([]).unwrap();
    assert_eq!(empty.charges(), []);
}

#[test]
fn admission_failure_never_leaves_partial_partition_or_completion_credit() {
    let partition = Budget::new(capacity(10, 2));
    let global = Budget::new(capacity(40, 4));
    let reply = Budget::new(capacity(20, 2));
    let disk_plan = Budget::new(capacity(30, 3));
    let full_partition = partition.try_reserve(capacity(10, 2)).unwrap();
    assert_eq!(
        Admission::try_acquire(
            &partition,
            capacity(1, 1),
            [
                (&global, capacity(5, 1)),
                (&reply, capacity(4, 1)),
                (&disk_plan, capacity(3, 1))
            ]
        )
        .err(),
        Some(ReserveError::Exhausted)
    );
    zero(&global);
    zero(&reply);
    zero(&disk_plan);
    drop(full_partition);
    for failing in [&global, &reply, &disk_plan] {
        let obstruction = failing.try_reserve(failing.limit()).unwrap();
        let before = [global.used(), reply.used(), disk_plan.used()];
        assert_eq!(
            Admission::try_acquire(
                &partition,
                capacity(2, 1),
                [
                    (&global, capacity(5, 1)),
                    (&reply, capacity(4, 1)),
                    (&disk_plan, capacity(3, 1))
                ]
            )
            .err(),
            Some(ReserveError::Exhausted)
        );
        zero(&partition);
        assert_eq!([global.used(), reply.used(), disk_plan.used()], before);
        drop(obstruction);
    }
    assert_eq!(
        Admission::try_acquire(&partition, capacity(1, 1), [(&partition, capacity(1, 1))]).err(),
        Some(ReserveError::DuplicateBudget)
    );
    let admission = Admission::try_acquire(
        &partition,
        capacity(2, 1),
        [
            (&global, capacity(5, 1)),
            (&reply, capacity(4, 1)),
            (&disk_plan, capacity(3, 1)),
        ],
    )
    .unwrap();
    assert_eq!(partition.used(), capacity(2, 1));
    assert_eq!(reply.used(), capacity(4, 1));
    drop(admission);
    for budget in [&partition, &global, &reply, &disk_plan] {
        zero(budget);
    }
}

#[test]
fn concurrent_live_leases_equal_independently_summed_holders_at_barriers() {
    // Quiescent phases give exact observations without asserting atomic snapshots
    // during acquisition across independently updated counters.
    for limit in [capacity(99, 5), capacity(15, 99)] {
        let budget = Budget::new(limit);
        let ready = Arc::new(Barrier::new(13));
        let release = Arc::new(Barrier::new(13));
        let holders = Arc::new(Mutex::new(Vec::new()));
        std::thread::scope(|scope| {
            for _ in 0..12 {
                let (budget, ready, release, holders) = (
                    budget.clone(),
                    ready.clone(),
                    release.clone(),
                    holders.clone(),
                );
                scope.spawn(move || {
                    let lease = budget.try_reserve(capacity(3, 1)).ok();
                    if let Some(ref held) = lease {
                        holders.lock().unwrap().push(held.charge());
                    }
                    ready.wait();
                    release.wait();
                    drop(lease);
                });
            }
            ready.wait();
            let held = holders.lock().unwrap();
            let total = held.iter().fold(Capacity::ZERO, |a, b| {
                capacity(a.bytes + b.bytes, a.items + b.items)
            });
            let holder_count = held.len();
            let observed = budget.used();
            drop(held);
            // Release workers before assertions so a failed oracle cannot strand
            // scoped threads forever at the barrier.
            release.wait();
            assert_eq!(holder_count, 5);
            assert_eq!(total, capacity(15, 5));
            assert_eq!(observed, total);
            assert!(total.bytes <= limit.bytes && total.items <= limit.items);
        });
        zero(&budget);
    }
}

#[test]
fn zero_buffer_is_initialized_charged_and_invalid_layout_allocates_nothing() {
    let budget = Budget::new(capacity(4096, 8));
    let buffer = OwnedBuffer::try_zeroed(&budget, 0).unwrap();
    assert!(buffer.as_slice().is_empty());
    assert_eq!(budget.used(), OwnedBuffer::charge(0).unwrap());
    assert!(budget.used().bytes > 0);
    assert_eq!(budget.used().items, 1);
    drop(buffer);
    zero(&budget);
    assert!(matches!(
        OwnedBuffer::charge(usize::MAX),
        Err(BufferError::InvalidLayout)
    ));
    assert!(matches!(
        OwnedBuffer::try_zeroed(&budget, usize::MAX),
        Err(BufferError::InvalidLayout)
    ));
    zero(&budget);
}

#[test]
fn copy_growth_preserves_source_and_charges_both_full_live_allocations() {
    let old_charge = OwnedBuffer::charge(4).unwrap();
    let new_charge = OwnedBuffer::charge(9).unwrap();
    let budget = Budget::new(capacity(old_charge.bytes + new_charge.bytes, 2));
    let mut source = OwnedBuffer::try_zeroed(&budget, 4).unwrap();
    source.as_mut_slice().copy_from_slice(&[1, 0, 3, 4]);
    let copy = source.try_copy_with_capacity(&budget, 9).unwrap();
    assert_eq!(source.as_slice(), &[1, 0, 3, 4]);
    assert_eq!(copy.as_slice(), &[1, 0, 3, 4, 0, 0, 0, 0, 0]);
    assert_eq!(
        budget.used(),
        capacity(old_charge.bytes + new_charge.bytes, 2)
    );
    assert!(matches!(
        source.try_copy_with_capacity(&budget, 9),
        Err(BufferError::Reservation(ReserveError::Exhausted))
    ));
    assert_eq!(source.as_slice(), &[1, 0, 3, 4]);
    drop(copy);
    assert_eq!(budget.used(), old_charge);
    drop(source);
    zero(&budget);
}

#[test]
fn shared_worker_holder_retains_backing_after_original_interest_disappears() {
    let memory = Budget::new(capacity(4096, 8));
    let references = Budget::new(capacity(8192, 16));
    let mut owned = OwnedBuffer::try_zeroed(&memory, 8).unwrap();
    owned.as_mut_slice().copy_from_slice(b"retained");
    let backing_charge = memory.used();
    let original = owned.try_share(&references).unwrap();
    let refs_one = references.used();
    let worker = original.try_clone().unwrap();
    assert_eq!(refs_one.items, 1);
    assert_eq!(
        references.used(),
        capacity(refs_one.bytes + std::mem::size_of_val(&worker) as u64, 1)
    );
    drop(original);
    assert_eq!(memory.used(), backing_charge);
    assert_eq!(references.used(), refs_one);
    let ready = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    std::thread::scope(|scope| {
        let (ready_worker, release_worker) = (ready.clone(), release.clone());
        scope.spawn(move || {
            let contents_match = worker.as_slice() == b"retained";
            ready_worker.wait();
            release_worker.wait();
            drop(worker);
            assert!(contents_match);
        });
        ready.wait();
        let observed = memory.used();
        release.wait();
        assert_eq!(observed, backing_charge);
    });
    zero(&memory);
    zero(&references);
}

#[test]
fn failed_shared_reference_clone_cannot_damage_backing_or_existing_handle() {
    let memory = Budget::new(capacity(4096, 8));
    let probe = Budget::new(capacity(8192, 1));
    let shared = OwnedBuffer::try_zeroed(&memory, 8)
        .unwrap()
        .try_share(&probe)
        .unwrap();
    let first_handle_bytes = probe.used().bytes;
    drop(shared);
    let references = Budget::new(capacity(first_handle_bytes, 1)); // byte ceiling permits exactly one handle
    let original = OwnedBuffer::try_zeroed(&memory, 8)
        .unwrap()
        .try_share(&references)
        .unwrap();
    let before = references.used();
    assert!(matches!(
        original.try_clone(),
        Err(BufferError::Reservation(ReserveError::Exhausted))
    ));
    assert_eq!(references.used(), before);
    assert_eq!(original.as_slice(), &[0; 8]);
    drop(original);
    zero(&references);
    zero(&memory);
}

#[test]
fn disk_pending_refunds_but_physical_credit_requires_explicit_cleanup() {
    let disk = DiskBudgets::new(100, 40, 4);
    let pending = disk.try_reserve(30).unwrap();
    assert_eq!(pending.charge(), capacity(30, 1));
    drop(pending);
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    let retained = disk.try_reserve(100).unwrap().retain();
    assert_eq!(retained.charge(), capacity(100, 1));
    assert_eq!(disk.try_reserve(1).err(), Some(ReserveError::Exhausted));
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
    retained.confirm_removed();
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    let abandoned = disk.try_reserve(60).unwrap().retain();
    drop(abandoned);
    assert_eq!(disk.ordinary_used(), capacity(60, 1));
    assert_eq!(disk.try_reserve(41).err(), Some(ReserveError::Exhausted));
    let emergency = disk.try_reserve_emergency(40).unwrap().retain();
    assert_eq!(disk.emergency_used(), capacity(40, 0));
    assert_eq!(disk.ordinary_used(), capacity(60, 2));
    emergency.confirm_removed();
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
}

#[test]
fn disk_failure_rolls_back_completion_plan_and_split_retains_physical_bytes() {
    let disk = DiskBudgets::new(10, 4, 4);
    let memory = Budget::new(capacity(100, 4));
    let occupied = disk.try_reserve(10).unwrap().retain();
    assert_eq!(
        DiskAdmission::try_acquire(&disk, 1, [(&memory, capacity(30, 1))]).err(),
        Some(ReserveError::Exhausted)
    );
    zero(&memory);
    occupied.confirm_removed();
    let admission = DiskAdmission::try_acquire(&disk, 8, [(&memory, capacity(30, 1))]).unwrap();
    let (completion, physical) = admission.into_parts();
    assert_eq!(memory.used(), capacity(30, 1));
    assert_eq!(disk.ordinary_used(), capacity(8, 1));
    drop(completion);
    zero(&memory);
    assert_eq!(disk.ordinary_used(), capacity(8, 1));
    physical.confirm_removed();
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
}

#[test]
fn failed_share_conversion_returns_payload_and_refunds_partial_control_reservation() {
    let probe_memory = Budget::new(capacity(4096, 1));
    let probe = Budget::new(capacity(8192, 1));
    let shared = OwnedBuffer::try_zeroed(&probe_memory, 4)
        .unwrap()
        .try_share(&probe)
        .unwrap();
    let required = probe.used().bytes;
    drop(shared);
    // No backing item, then enough bytes for control but not the first alias.
    for (bytes, items) in [(8192, 0), (required - 1, 1)] {
        let memory = Budget::new(capacity(4096, 8));
        let references = Budget::new(capacity(bytes, items));
        let mut source = OwnedBuffer::try_zeroed(&memory, 4).unwrap();
        source.as_mut_slice().copy_from_slice(b"keep");
        let charge = memory.used();
        let (source, error) = match source.try_share(&references) {
            Err(recovered) => recovered,
            Ok(_) => panic!("share conversion unexpectedly succeeded"),
        };
        let expected = if items == 0 {
            ReserveError::Impossible
        } else {
            ReserveError::Exhausted
        };
        assert!(matches!(error, BufferError::Reservation(actual) if actual == expected));
        assert_eq!(source.as_slice(), b"keep");
        assert_eq!(memory.used(), charge);
        zero(&references);
        drop(source);
        zero(&memory);
    }
}

#[test]
fn physical_object_cap_is_shared_and_failed_object_acquisition_refunds_bytes() {
    let disk = DiskBudgets::new(100, 40, 1);
    let ordinary = disk.try_reserve(20).unwrap();
    assert_eq!(disk.category_used(DiskClass::Log), 20);
    assert_eq!(
        disk.try_reserve_emergency(10).err(),
        Some(ReserveError::Exhausted)
    );
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
    assert_eq!(disk.ordinary_used(), capacity(20, 1));
    drop(ordinary);
    let emergency = disk.try_reserve_emergency(10).unwrap();
    assert_eq!(disk.ordinary_used(), capacity(0, 1));
    assert_eq!(disk.emergency_used(), capacity(10, 0));
    assert_eq!(disk.try_reserve(20).err(), Some(ReserveError::Exhausted));
    assert_eq!(disk.category_used(DiskClass::Log), 0);
    assert_eq!(disk.ordinary_used(), capacity(0, 1));
    drop(emergency);
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
}

#[test]
fn impossible_disk_class_is_rejected_without_memory_or_object_side_effects() {
    let disk = DiskBudgets::new(100, 40, 4);
    let memory = Budget::new(capacity(100, 4));
    assert_eq!(
        DiskAdmission::try_acquire_class(
            &disk,
            DiskClass::Catalog,
            1,
            [(&memory, capacity(20, 1))]
        )
        .err(),
        Some(ReserveError::Impossible)
    );
    zero(&memory);
    assert_eq!(disk.category_used(DiskClass::Catalog), 0);
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
}

#[test]
fn validated_disk_categories_enforce_individual_and_aggregate_byte_bounds() {
    let config = kascada::config::BrokerConfig::default().validate().unwrap();
    let limits = config.disk_limits();
    let disk = DiskBudgets::from_config(&config);
    let cases = [
        (DiskClass::Log, limits.log_bytes),
        (DiskClass::Catalog, limits.catalog_journal_bytes),
        (DiskClass::Checkpoint, limits.checkpoint_bytes),
        (DiskClass::Index, limits.index_bytes),
        (DiskClass::Temporary, limits.temporary_bytes),
    ];
    let mut pending = Vec::new();
    let mut total = 0;
    for (class, bytes) in cases {
        assert_eq!(
            disk.try_reserve_class(class, bytes + 1).err(),
            Some(ReserveError::Impossible)
        );
        pending.push(disk.try_reserve_class(class, bytes).unwrap());
        total += bytes;
        assert_eq!(disk.category_used(class), bytes);
        let before = disk.ordinary_used();
        assert_eq!(
            disk.try_reserve_class(class, 1).err(),
            Some(ReserveError::Exhausted)
        );
        assert_eq!(disk.ordinary_used(), before);
    }
    assert_eq!(total, limits.ordinary_bytes().unwrap());
    assert_eq!(disk.ordinary_used(), capacity(total, 5));
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
    let emergency = disk.try_reserve_emergency(limits.emergency_bytes).unwrap();
    assert_eq!(disk.emergency_used().bytes, limits.emergency_bytes);
    assert_eq!(disk.ordinary_used(), capacity(total, 6));
    drop(emergency);
    drop(pending);
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    for (class, _) in cases {
        assert_eq!(disk.category_used(class), 0);
    }
}

#[test]
fn production_ordinary_object_saturation_preserves_emergency_publication_progress() {
    let config = kascada::config::BrokerConfig::default().validate().unwrap();
    let limits = config.disk_limits();
    let disk = DiskBudgets::from_config(&config);
    let ordinary_limit = limits.physical_objects - limits.emergency_objects;
    let mut ordinary = Vec::new();
    for _ in 0..ordinary_limit {
        ordinary.push(disk.try_reserve(0).unwrap());
    }
    assert_eq!(disk.ordinary_used(), capacity(0, ordinary_limit));
    assert_eq!(disk.try_reserve(0).err(), Some(ReserveError::Exhausted));
    let mut emergency = Vec::new();
    for _ in 0..limits.emergency_objects {
        emergency.push(disk.try_reserve_emergency(0).unwrap());
    }
    assert_eq!(disk.ordinary_used(), capacity(0, limits.physical_objects));
    assert_eq!(
        disk.try_reserve_emergency(0).err(),
        Some(ReserveError::Exhausted)
    );
    assert_eq!(disk.try_reserve(0).err(), Some(ReserveError::Exhausted));
    drop(ordinary);
    assert_eq!(disk.ordinary_used(), capacity(0, limits.emergency_objects));
    // Ordinary files cannot steal the emergency slice even after a cleanup.
    let ordinary_again = disk.try_reserve(0).unwrap();
    drop(ordinary_again);
    drop(emergency);
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
}

#[test]
fn simultaneous_last_shared_drops_retire_allocation_credit_exactly_once() {
    let memory = Budget::new(capacity(4096, 8));
    let references = Budget::new(capacity(16384, 64));
    let original = OwnedBuffer::try_zeroed(&memory, 16)
        .unwrap()
        .try_share(&references)
        .unwrap();
    let backing_charge = memory.used();
    let handles: Vec<_> = (0..12).map(|_| original.try_clone().unwrap()).collect();
    drop(original);
    let ready = Arc::new(Barrier::new(13));
    let release = Arc::new(Barrier::new(13));
    std::thread::scope(|scope| {
        for handle in handles {
            let (ready, release) = (ready.clone(), release.clone());
            scope.spawn(move || {
                let valid = handle.as_slice() == [0; 16];
                ready.wait();
                release.wait();
                drop(handle);
                assert!(valid);
            });
        }
        ready.wait();
        let observed_backing = memory.used();
        let observed_refs = references.used().items;
        release.wait();
        assert_eq!(observed_backing, backing_charge);
        assert_eq!(observed_refs, 1); // one backing control, twelve byte-bounded aliases
    });
    zero(&memory);
    zero(&references);
}

#[test]
fn production_count_factory_has_all_twenty_two_distinct_default_quotas() {
    use kascada::resources::{Count, CountBudgets};
    let config = kascada::config::BrokerConfig::default().validate().unwrap();
    let counts = CountBudgets::new(&config);
    // Independent fixed profile oracle, keyed by enum rather than factory index.
    let expected = [
        (Count::Connections, 128),
        (Count::Requests, 256),
        (Count::Topics, 64),
        (Count::Partitions, 128),
        (Count::Operations, 256),
        (Count::ValidationJobs, 4),
        (Count::FileJobs, 16),
        (Count::SyncJobs, 2),
        (Count::CachedFiles, 256),
        (Count::FileDescriptors, 512),
        (Count::Producers, 16384),
        (Count::Groups, 64),
        (Count::Members, 1024),
        (Count::Offsets, 65536),
        (Count::FetchSessions, 128),
        (Count::FetchWaits, 256),
        (Count::TopicIdentities, 1024),
        (Count::LifecycleIntents, 128),
        (Count::Epochs, 65536),
        (Count::CatalogViews, 4),
        (Count::CatalogCommands, 8),
        (Count::SnapshotJobs, 2),
        (Count::Transactions, 64),
        (Count::TransactionMembers, 8192),
    ];
    assert_eq!(Count::ALL.len(), expected.len());
    for (i, (kind, maximum)) in expected.iter().copied().enumerate() {
        assert_eq!(Count::ALL[i], kind);
        let quota = counts.budget(kind);
        assert_eq!(quota.limit(), capacity(0, maximum));
        for other in Count::ALL.into_iter().filter(|other| *other != kind) {
            assert!(!quota.same_budget(counts.budget(other)));
        }
        let all = quota.try_reserve(capacity(0, maximum)).unwrap();
        assert_eq!(
            quota.try_reserve(capacity(0, 1)).err(),
            Some(ReserveError::Exhausted)
        );
        assert_eq!(quota.used(), capacity(0, maximum));
        for other in Count::ALL.into_iter().filter(|other| *other != kind) {
            zero(counts.budget(other));
        }
        drop(all);
        zero(quota);
    }
}

#[test]
fn sync_count_factory_scales_per_owner_and_rolls_back_failed_public_admission() {
    use kascada::resources::{Count, CountBudgets};
    for shards in [1, 2] {
        let raw = kascada::config::BrokerConfig {
            shards,
            ..Default::default()
        };
        let config = raw.validate().unwrap();
        let counts = CountBudgets::new(&config);
        assert_eq!(
            counts.budget(Count::SyncJobs).limit(),
            capacity(0, 2 * shards)
        );
        assert_eq!(counts.budget(Count::FileJobs).limit(), capacity(0, 16));
        let local = Budget::new(capacity(64, 2));
        let kinds = [Count::Requests, Count::Operations, Count::SyncJobs];
        for failing in kinds {
            let quota = counts.budget(failing);
            let obstruction = quota.try_reserve(quota.limit()).unwrap();
            let before = kinds.map(|kind| counts.budget(kind).used());
            let plan = kinds.map(|kind| (counts.budget(kind), capacity(0, 1)));
            assert_eq!(
                Admission::try_acquire(&local, capacity(8, 1), plan).err(),
                Some(ReserveError::Exhausted)
            );
            zero(&local);
            assert_eq!(kinds.map(|kind| counts.budget(kind).used()), before);
            drop(obstruction);
        }
        let admitted = Admission::try_acquire(
            &local,
            capacity(8, 1),
            kinds.map(|kind| (counts.budget(kind), capacity(0, 1))),
        )
        .unwrap();
        assert_eq!(local.used(), capacity(8, 1));
        for kind in kinds {
            assert_eq!(counts.budget(kind).used(), capacity(0, 1));
        }
        drop(admitted);
        zero(&local);
        for kind in Count::ALL {
            zero(counts.budget(kind));
        }
    }
    let unsupported = kascada::config::BrokerConfig {
        shards: 3,
        ..Default::default()
    };
    assert!(unsupported.validate().is_err());
}
