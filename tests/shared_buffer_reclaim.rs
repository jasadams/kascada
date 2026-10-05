//! Actual allocation and lease checks for exclusive recovery of immutable backing.
use kascada::{
    buffer::OwnedBuffer,
    resources::{Budget, Capacity},
};

#[test]
fn retained_clone_refuses_without_changing_source_or_credits() {
    let allocation = Budget::new(Capacity::new(4096, 4));
    let references = Budget::new(Capacity::new(4096, 4));
    let mut owned = OwnedBuffer::try_zeroed(&allocation, 8).unwrap();
    owned.as_mut_slice().copy_from_slice(b"original");
    let pointer = owned.as_slice().as_ptr();
    let shared = owned.try_share(&references).unwrap();
    let retained = shared.try_clone().unwrap();
    let allocation_before = allocation.used();
    let references_before = references.used();
    assert_eq!(references_before.items, 1); // backing control; aliases carry only bytes
    let returned = match shared.try_into_owned() {
        Err(original) => original,
        Ok(_) => panic!("shared backing must remain immutable"),
    };
    assert_eq!(returned.as_slice().as_ptr(), pointer);
    assert_eq!(returned.as_slice(), b"original");
    assert_eq!(retained.as_slice().as_ptr(), pointer);
    assert_eq!(allocation.used(), allocation_before);
    assert_eq!(references.used(), references_before);
    drop(returned);
    assert_eq!(allocation.used(), allocation_before);
    drop(retained);
    assert_eq!(allocation.used(), Capacity::ZERO);
    assert_eq!(references.used(), Capacity::ZERO);
}
#[test]
fn sole_reference_returns_exact_original_allocation_and_credit() {
    let allocation = Budget::new(Capacity::new(4096, 4));
    let references = Budget::new(Capacity::new(4096, 4));
    let mut owned = OwnedBuffer::try_zeroed(&allocation, 8).unwrap();
    owned.as_mut_slice().copy_from_slice(b"original");
    let pointer = owned.as_slice().as_ptr();
    let charge = allocation.used();
    let shared = owned.try_share(&references).unwrap();
    let clone = shared.try_clone().unwrap();
    drop(clone);
    assert_eq!(references.used().items, 1);
    let mut owned = match shared.try_into_owned() {
        Ok(original) => original,
        Err(_) => panic!("sole reference must be recoverable"),
    };
    assert_eq!(owned.as_slice().as_ptr(), pointer);
    assert_eq!(owned.as_slice(), b"original");
    assert_eq!(owned.capacity(), 8);
    assert_eq!(allocation.used(), charge);
    assert_eq!(references.used(), Capacity::ZERO);
    owned.as_mut_slice()[0] = b'O';
    assert_eq!(owned.as_slice(), b"Original");
    drop(owned);
    assert_eq!(allocation.used(), Capacity::ZERO);
}
#[test]
fn zero_length_recovery_preserves_dangling_address_and_allocation_lease() {
    let allocation = Budget::new(Capacity::new(4096, 4));
    let references = Budget::new(Capacity::new(4096, 4));
    let owned = OwnedBuffer::try_zeroed(&allocation, 0).unwrap();
    let pointer = owned.as_slice().as_ptr();
    let charge = allocation.used();
    let shared = owned.try_share(&references).unwrap();
    let owned = match shared.try_into_owned() {
        Ok(original) => original,
        Err(_) => panic!("sole empty reference"),
    };
    assert_eq!(owned.as_slice().as_ptr(), pointer);
    assert_eq!(owned.capacity(), 0);
    assert_eq!(allocation.used(), charge);
    assert_eq!(references.used(), Capacity::ZERO);
    drop(owned);
    assert_eq!(allocation.used(), Capacity::ZERO);
}
#[test]
fn remote_immutable_holder_blocks_mutability_until_actual_retirement() {
    let allocation = Budget::new(Capacity::new(4096, 4));
    let references = Budget::new(Capacity::new(4096, 4));
    let shared = OwnedBuffer::try_zeroed(&allocation, 16)
        .unwrap()
        .try_share(&references)
        .unwrap();
    let pointer = shared.as_slice().as_ptr();
    let holder = shared.try_clone().unwrap();
    let (retire_tx, retire_rx) = std::sync::mpsc::sync_channel(0);
    let worker = std::thread::spawn(move || {
        retire_rx.recv().unwrap();
        assert_eq!(holder.capacity(), 16);
        drop(holder);
    });
    let returned = match shared.try_into_owned() {
        Err(original) => original,
        Ok(_) => panic!("remote holder must retain immutable backing"),
    };
    assert_eq!(returned.as_slice().as_ptr(), pointer);
    retire_tx.send(()).unwrap();
    worker.join().unwrap();
    let owned = match returned.try_into_owned() {
        Ok(original) => original,
        Err(_) => panic!("joined holder must have retired"),
    };
    assert_eq!(owned.as_slice().as_ptr(), pointer);
    assert_eq!(allocation.used(), OwnedBuffer::charge(16).unwrap());
    assert_eq!(references.used(), Capacity::ZERO);
    drop(owned);
    assert_eq!(allocation.used(), Capacity::ZERO);
}
