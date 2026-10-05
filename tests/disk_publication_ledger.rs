//! Resource transitions, not filesystem or durable-publication qualification.
use kascada::{
    config::BrokerConfig,
    disk::{DiskBudgets, DiskClass, PhysicalDisk},
    resources::{Capacity, ReserveError},
};
fn production() -> DiskBudgets {
    DiskBudgets::from_config(&BrokerConfig::default().validate().unwrap())
}
#[test]
fn destination_preclaim_does_not_duplicate_shared_total_or_object() {
    let disk = production();
    let mut file = disk
        .try_preclaim_object(DiskClass::Temporary, 4096)
        .unwrap()
        .retain();
    assert_eq!(disk.ordinary_used(), Capacity::new(4096, 1));
    {
        let permit = file
            .preclaim_destination(&disk, DiskClass::Checkpoint)
            .unwrap();
        assert_eq!(disk.category_used(DiskClass::Temporary), 4096);
        assert_eq!(disk.category_used(DiskClass::Checkpoint), 4096);
        assert_eq!(disk.ordinary_used(), Capacity::new(4096, 1));
        drop(permit); // No rename was issued, so only the pending claim refunds.
    }
    assert_eq!(disk.category_used(DiskClass::Checkpoint), 0);
    assert_eq!(file.pending_destination(), None);
    file.preclaim_destination(&disk, DiskClass::Checkpoint)
        .unwrap()
        .retain();
    assert_eq!(file.pending_destination(), Some(DiskClass::Checkpoint));
    assert!(matches!(
        file.preclaim_growth(&disk, 1),
        Err(ReserveError::Impossible)
    ));
    drop(file); // An uncertain outcome is not physical removal.
    assert_eq!(disk.ordinary_used(), Capacity::new(4096, 1));
    assert_eq!(disk.category_used(DiskClass::Temporary), 4096);
    assert_eq!(disk.category_used(DiskClass::Checkpoint), 4096);
}
#[test]
fn destination_pressure_refuses_before_mutation_and_rolls_back_partial_claims() {
    let disk = production();
    let limit = BrokerConfig::default()
        .validate()
        .unwrap()
        .disk_limits()
        .checkpoint_bytes;
    let blocker = disk
        .try_preclaim_object(DiskClass::Checkpoint, limit)
        .unwrap();
    let mut file = disk
        .try_preclaim_object(DiskClass::Temporary, 7)
        .unwrap()
        .retain();
    let before = disk.ordinary_used();
    assert!(matches!(
        file.preclaim_destination(&disk, DiskClass::Checkpoint),
        Err(ReserveError::Exhausted)
    ));
    assert_eq!(disk.ordinary_used(), before);
    assert_eq!(disk.category_used(DiskClass::Temporary), 7);
    assert_eq!(file.pending_destination(), None);
    drop(blocker); // This pending object never began creation.
    file.preclaim_destination(&disk, DiskClass::Checkpoint)
        .unwrap()
        .retain();
    assert_eq!(disk.ordinary_used(), Capacity::new(7, 1));
}
#[test]
fn growth_merges_exact_deltas_without_per_append_objects_or_chains() {
    let disk = DiskBudgets::new(2000, 40, 4);
    let mut file = disk
        .try_preclaim_object(DiskClass::Log, 1)
        .unwrap()
        .retain();
    let representation = PhysicalDisk::representation_bytes();
    eprintln!(
        "physical ledger footprints: entry={}, pending={}, bound={}, growth={}, destination={}",
        representation,
        std::mem::size_of::<kascada::disk::PendingPhysicalDisk>(),
        std::mem::size_of::<kascada::disk::BoundPendingPhysicalDisk>(),
        std::mem::size_of::<kascada::disk::GrowthPermit<'static>>(),
        std::mem::size_of::<kascada::disk::DestinationPermit<'static>>(),
    );
    for n in 1..=1000 {
        file.preclaim_growth(&disk, 1).unwrap().retain();
        assert_eq!(file.charge(), Capacity::new(n + 1, 1));
        assert_eq!(disk.ordinary_used(), Capacity::new(n + 1, 1));
        assert_eq!(PhysicalDisk::representation_bytes(), representation);
    }
    let before = disk.ordinary_used();
    let pending = file.preclaim_growth(&disk, 3).unwrap();
    assert_eq!(disk.ordinary_used(), Capacity::new(before.bytes + 3, 1));
    drop(pending); // No write was submitted.
    assert_eq!(disk.ordinary_used(), before);
    assert_eq!(file.charge(), before);
}
#[test]
fn uncertain_extent_retains_full_credit_and_ordinary_pressure_protects_emergency() {
    let disk = DiskBudgets::new(100, 40, 4);
    let mut file = disk
        .try_preclaim_object(DiskClass::Log, 60)
        .unwrap()
        .retain();
    file.preclaim_growth(&disk, 40).unwrap().retain();
    // A short write, failed sync, or unknown result cannot refund the suffix.
    assert_eq!(file.charge(), Capacity::new(100, 1));
    assert!(matches!(
        file.preclaim_growth(&disk, 1),
        Err(ReserveError::Exhausted)
    ));
    assert_eq!(disk.emergency_used(), Capacity::ZERO);
    let mut recovery = disk.try_preclaim_emergency_object(20).unwrap().retain();
    recovery.preclaim_growth(&disk, 20).unwrap().retain();
    assert_eq!(disk.emergency_used(), Capacity::new(40, 0));
    assert_eq!(disk.ordinary_used(), Capacity::new(100, 2));
    drop(file);
    drop(recovery);
    assert_eq!(disk.ordinary_used(), Capacity::new(100, 2));
    assert_eq!(disk.emergency_used(), Capacity::new(40, 0));
}
#[test]
fn reconstruction_preclaims_complete_inventory_before_enabling_admission() {
    let disk = DiskBudgets::new(100, 40, 4);
    // Recovery owns the admission gate. Files are validated separately before
    // these bounded reservations; failure leaves that gate closed.
    let existing_a = disk.try_preclaim_object(DiskClass::Log, 60).unwrap();
    assert!(matches!(
        disk.try_preclaim_object(DiskClass::Log, 50),
        Err(ReserveError::Exhausted)
    ));
    drop(existing_a); // Reconstruction aborted; no new admission is enabled.
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    let a = disk
        .try_preclaim_object(DiskClass::Log, 60)
        .unwrap()
        .retain();
    let b = disk
        .try_preclaim_object(DiskClass::Log, 40)
        .unwrap()
        .retain();
    assert_eq!(disk.ordinary_used(), Capacity::new(100, 2));
    assert!(matches!(
        disk.try_preclaim_object(DiskClass::Log, 1),
        Err(ReserveError::Exhausted)
    ));
    drop(a);
    drop(b);
    assert_eq!(disk.ordinary_used(), Capacity::new(100, 2));
}
#[test]
fn foreign_budget_cannot_change_a_physical_owner() {
    let disk = production();
    let foreign = production();
    let mut file = disk
        .try_preclaim_object(DiskClass::Temporary, 7)
        .unwrap()
        .retain();
    assert!(matches!(
        file.preclaim_destination(&foreign, DiskClass::Log),
        Err(ReserveError::Impossible)
    ));
    assert!(matches!(
        file.preclaim_growth(&foreign, 1),
        Err(ReserveError::Impossible)
    ));
    assert_eq!(foreign.ordinary_used(), Capacity::ZERO);
    assert_eq!(file.charge(), Capacity::new(7, 1));
}

#[test]
fn complete_destination_plan_rolls_back_before_first_mutation() {
    let disk = production();
    let pending = disk.try_preclaim_object(DiskClass::Temporary, 7).unwrap();
    let pending = match pending.preclaim_destination(&disk, DiskClass::Checkpoint) {
        Ok(plan) => plan,
        Err(_) => panic!("complete plan fits"),
    };
    assert_eq!(disk.ordinary_used(), Capacity::new(7, 1));
    assert_eq!(disk.category_used(DiskClass::Temporary), 7);
    assert_eq!(disk.category_used(DiskClass::Checkpoint), 7);
    drop(pending); // No physical mutation started; every claim is reversible.
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
    assert_eq!(disk.category_used(DiskClass::Temporary), 0);
    assert_eq!(disk.category_used(DiskClass::Checkpoint), 0);
}

#[test]
fn shared_object_saturation_preserves_reserved_emergency_object_slots() {
    let config = BrokerConfig::default().validate().unwrap();
    let limits = config.disk_limits();
    let disk = DiskBudgets::from_config(&config);
    let mut ordinary = Vec::new();
    for _ in 0..limits.physical_objects - limits.emergency_objects {
        ordinary.push(disk.try_preclaim_object(DiskClass::Log, 0).unwrap());
    }
    assert!(matches!(
        disk.try_preclaim_object(DiskClass::Log, 0),
        Err(ReserveError::Exhausted)
    ));
    let mut emergency = Vec::new();
    for _ in 0..limits.emergency_objects {
        emergency.push(disk.try_preclaim_emergency_object(0).unwrap());
    }
    assert_eq!(
        disk.ordinary_used(),
        Capacity::new(0, limits.physical_objects)
    );
    assert!(matches!(
        disk.try_preclaim_emergency_object(0),
        Err(ReserveError::Exhausted)
    ));
    drop(ordinary);
    drop(emergency); // No namespace creation ever began.
    assert_eq!(disk.ordinary_used(), Capacity::ZERO);
}
