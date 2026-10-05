//! External contracts for charged dynamic quota allocation and final retirement.
use kascada::resources::{Budget, Capacity, ReserveError};

#[test]
fn dynamic_backing_survives_handles_until_last_outstanding_lease_retires() {
    let backing = Budget::new(Capacity::new(4096, 1));
    let quota = Budget::try_new(&backing, Capacity::new(100, 2)).unwrap();
    let allocation = backing.used();
    assert!(allocation.bytes > 0);
    assert_eq!(allocation.items, 1);
    let operation = quota.try_reserve(Capacity::new(100, 1)).unwrap();
    let handle = quota.clone();
    assert!(handle.same_budget(&quota));
    assert_eq!(backing.used(), allocation);
    drop(quota);
    drop(handle);
    assert_eq!(backing.used(), allocation);
    drop(operation);
    assert_eq!(backing.used(), Capacity::ZERO);
}

#[test]
fn clone_handles_share_one_ceiling_and_concurrent_final_drop_refunds_once() {
    let backing = Budget::new(Capacity::new(4096, 1));
    let quota = Budget::try_new(&backing, Capacity::new(64, 1)).unwrap();
    let other = quota.clone();
    let allocation = backing.used();
    let lease = other.try_reserve(Capacity::new(64, 1)).unwrap();
    assert_eq!(quota.used(), Capacity::new(64, 1));
    assert_eq!(
        quota.try_reserve(Capacity::new(1, 0)).unwrap_err(),
        ReserveError::Exhausted
    );
    assert_eq!(backing.used(), allocation);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
    let a = barrier.clone();
    let first = std::thread::spawn(move || {
        a.wait();
        drop(quota);
    });
    let a = barrier.clone();
    let second = std::thread::spawn(move || {
        a.wait();
        drop(other);
        drop(lease);
    });
    barrier.wait();
    first.join().unwrap();
    second.join().unwrap();
    assert_eq!(backing.used(), Capacity::ZERO);
}

#[test]
fn failed_dynamic_creation_rolls_back_both_axes() {
    let probe = Budget::new(Capacity::new(4096, 1));
    let quota = Budget::try_new(&probe, Capacity::new(0, 1)).unwrap();
    let allocation = probe.used();
    drop(quota);
    assert_eq!(probe.used(), Capacity::ZERO);
    let too_small = Budget::new(Capacity::new(allocation.bytes - 1, 1));
    assert_eq!(
        Budget::try_new(&too_small, Capacity::new(0, 1)).unwrap_err(),
        ReserveError::Impossible
    );
    assert_eq!(too_small.used(), Capacity::ZERO);
    let occupied = probe.try_reserve(Capacity::new(0, 1)).unwrap();
    let before = probe.used();
    assert_eq!(
        Budget::try_new(&probe, Capacity::new(0, 1)).unwrap_err(),
        ReserveError::Exhausted
    );
    assert_eq!(probe.used(), before);
    drop(occupied);
    assert_eq!(probe.used(), Capacity::ZERO);
}
