//! Fixed-capacity owned allocation with credit reserved before allocation.
//! Resizing allocates a separately charged replacement; no unleased buffer escape.
use crate::resources::{Budget, Capacity, Lease, ReserveError};
use compio::buf::{IoBuf, IoBufMut, SetLen};
use std::alloc::{Layout, alloc, alloc_zeroed, dealloc};
use std::fmt;
use std::mem::{MaybeUninit, size_of};
use std::ptr::NonNull;
use std::sync::Arc;

#[derive(Debug)]
pub enum BufferError {
    Reservation(ReserveError),
    InvalidLayout,
    AllocationFailed,
}
impl From<ReserveError> for BufferError {
    fn from(e: ReserveError) -> Self {
        Self::Reservation(e)
    }
}

/// Fixed typed backing for owner-local incremental initialization/retirement.
/// The caller preaccepts its retirement lane and funds the exact array plus
/// returned representation before allocation. No cells are initialized here.
/// Vec growth is forbidden: callers push only up to the returned fixed capacity.
#[allow(clippy::result_large_err)]
pub(crate) fn try_fixed_slots<T>(
    capacity: usize,
    credit: Lease,
) -> Result<(Vec<T>, Lease), (Lease, BufferError)> {
    let layout = match Layout::array::<T>(capacity) {
        Ok(layout) if layout.size() > 0 => layout,
        _ => return Err((credit, BufferError::InvalidLayout)),
    };
    let required = match layout.size().checked_add(size_of::<(Vec<T>, Lease)>()) {
        Some(n) => n,
        None => return Err((credit, BufferError::InvalidLayout)),
    };
    if credit.charge().bytes < required as u64 || credit.charge().items == 0 {
        return Err((credit, BufferError::Reservation(ReserveError::Impossible)));
    }
    // SAFETY: the complete nonzero typed layout is validated and precharged.
    // alloc uses the same global allocator as Vec. There are no initialized
    // elements until the caller's bounded initialization pushes them.
    let pointer = unsafe { alloc(layout) }.cast::<T>();
    if pointer.is_null() {
        return Err((credit, BufferError::AllocationFailed));
    }
    // SAFETY: pointer has T alignment and the exact capacity-sized array layout;
    // len=0 owns no uninitialized T values. Vec retires with the same allocator
    // and layout. Caller retains credit through bounded popping and deallocation.
    let slots = unsafe { Vec::from_raw_parts(pointer, 0, capacity) };
    Ok((slots, credit))
}

impl fmt::Display for BufferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "accounted buffer: {self:?}")
    }
}
impl std::error::Error for BufferError {}

/// Allocation layout bytes plus the resident owner representation. Allocator size
/// classes/slack and kernel/RSS overhead remain separate qualification measurements.
pub struct OwnedBuffer {
    pointer: NonNull<u8>,
    capacity: usize,
    _lease: Lease,
}
impl OwnedBuffer {
    pub fn charge(capacity: usize) -> Result<Capacity, BufferError> {
        Layout::array::<u8>(capacity).map_err(|_| BufferError::InvalidLayout)?;
        let bytes = capacity
            .checked_add(size_of::<Self>())
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(BufferError::InvalidLayout)?;
        Ok(Capacity::new(bytes, 1))
    }
    pub fn try_zeroed(budget: &Budget, capacity: usize) -> Result<Self, BufferError> {
        let charge = Self::charge(capacity)?;
        let lease = budget.try_reserve(charge)?;
        let pointer = if capacity == 0 {
            NonNull::dangling()
        } else {
            let layout = Layout::array::<u8>(capacity).map_err(|_| BufferError::InvalidLayout)?;
            // SAFETY: validated nonzero layout; a null allocation is handled without use.
            NonNull::new(unsafe { alloc_zeroed(layout) }).ok_or(BufferError::AllocationFailed)?
        };
        Ok(Self {
            pointer,
            capacity,
            _lease: lease,
        })
    }
    pub fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the allocation is initialized for capacity bytes, aligned, and
        // lives with its lease. For zero size the dangling pointer is valid.
        unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), self.capacity) }
    }
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: exclusive borrow; sharing consumes this mutable owner.
        unsafe { std::slice::from_raw_parts_mut(self.pointer.as_ptr(), self.capacity) }
    }
    /// Reserve full new allocation while old remains charged, then copy. Failure
    /// leaves the original untouched. The caller chooses when to release old bytes.
    pub fn try_copy_with_capacity(
        &self,
        budget: &Budget,
        capacity: usize,
    ) -> Result<Self, BufferError> {
        let mut copy = Self::try_zeroed(budget, capacity)?;
        let length = capacity.min(self.capacity);
        copy.as_mut_slice()[..length].copy_from_slice(&self.as_slice()[..length]);
        Ok(copy)
    }
    /// Make immutable backing shared. Every reference gets its own byte-only
    /// lease; each backing is counted once until its last reference retires.
    pub fn try_share(self, references: &Budget) -> Result<SharedBuffer, (Self, BufferError)> {
        // Reserve Arc backing/control and reference before allocating the Arc.
        // Conversion failure returns the original allocation for bounded retry.
        let reserve = || -> Result<(Lease, Lease), BufferError> {
            let control_bytes = size_of::<SharedBacking>()
                .checked_add(2 * size_of::<usize>() + std::mem::align_of::<SharedBacking>())
                .ok_or(BufferError::InvalidLayout)?;
            let control = references.try_reserve(Capacity::new(control_bytes as u64, 1))?;
            let reference = references.try_reserve(SharedBuffer::reference_charge())?;
            Ok((control, reference))
        };
        match reserve() {
            Ok((control, reference)) => Ok(SharedBuffer {
                inner: Some(Arc::new(SharedBacking {
                    buffer: self,
                    _control: control,
                })),
                reference,
            }),
            Err(error) => Err((self, error)),
        }
    }
}
/// Paid byte allocation which cannot expose a slice until every byte has been
/// initialized. Cancellation deallocates without reading uninitialized bytes.
pub(crate) struct BufferInitialization {
    pointer: NonNull<u8>,
    capacity: usize,
    initialized: usize,
    credit: Option<Lease>,
}
impl BufferInitialization {
    pub(crate) fn prepare(budget: &Budget, capacity: usize) -> Result<Self, BufferError> {
        let credit = budget.try_reserve(OwnedBuffer::charge(capacity)?)?;
        let pointer = if capacity == 0 {
            NonNull::dangling()
        } else {
            let layout = Layout::array::<u8>(capacity).map_err(|_| BufferError::InvalidLayout)?;
            // SAFETY: exact nonzero layout and credit precede allocation. No
            // reference or slice is formed until bounded initialization finishes.
            NonNull::new(unsafe { alloc(layout) }).ok_or(BufferError::AllocationFailed)?
        };
        Ok(Self {
            pointer,
            capacity,
            initialized: 0,
            credit: Some(credit),
        })
    }
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }
    #[cfg(test)]
    pub(crate) fn allocation_address(&self) -> usize {
        self.pointer.as_ptr() as usize
    }
    pub(crate) fn initialized(&self) -> usize {
        self.initialized
    }
    pub(crate) fn step(&mut self, maximum: usize) -> bool {
        let end = self.initialized.saturating_add(maximum).min(self.capacity);
        // SAFETY: this is the uniquely owned allocated range; write_bytes does
        // not read its previous contents and never exceeds the allocation.
        unsafe {
            self.pointer
                .as_ptr()
                .add(self.initialized)
                .write_bytes(0, end - self.initialized);
        }
        self.initialized = end;
        end == self.capacity
    }
    pub(crate) fn finish(mut self) -> Result<OwnedBuffer, Self> {
        if self.initialized != self.capacity {
            return Err(self);
        }
        let output = OwnedBuffer {
            pointer: self.pointer,
            capacity: self.capacity,
            _lease: self.credit.take().unwrap(),
        };
        self.capacity = 0;
        Ok(output)
    }
}
// SAFETY: exclusive ownership transfers the allocation; no uninitialized slice
// is exposed. Shared access cannot mutate or read allocation contents.
unsafe impl Send for BufferInitialization {}
unsafe impl Sync for BufferInitialization {}
impl Drop for BufferInitialization {
    fn drop(&mut self) {
        if self.capacity != 0 {
            // SAFETY: same exact nonzero layout, unique owner, no reads required.
            unsafe {
                dealloc(
                    self.pointer.as_ptr(),
                    Layout::array::<u8>(self.capacity).unwrap(),
                );
            }
        }
    }
}

impl fmt::Debug for OwnedBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedBuffer")
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}
impl Drop for OwnedBuffer {
    fn drop(&mut self) {
        if self.capacity != 0 {
            let layout = Layout::array::<u8>(self.capacity).expect("validated allocation layout");
            // SAFETY: unique allocation owner; same exact layout used to allocate.
            unsafe { dealloc(self.pointer.as_ptr(), layout) };
        }
    }
}
// SAFETY: moving the unique allocation does not change its address; mutable
// access requires &mut Self, and shared access is read-only initialized bytes.
unsafe impl Send for OwnedBuffer {}
unsafe impl Sync for OwnedBuffer {}
struct SharedBacking {
    buffer: OwnedBuffer,
    _control: Lease,
}
pub struct SharedBuffer {
    inner: Option<Arc<SharedBacking>>,
    reference: Lease,
}
impl SharedBuffer {
    pub(crate) fn reference_charge() -> Capacity {
        Capacity::new(size_of::<Self>() as u64, 0)
    }
    pub(crate) fn retained_charge(&self) -> Capacity {
        let backing = self.inner.as_ref().expect("live shared buffer");
        Capacity::new(
            backing.buffer._lease.charge().bytes
                + backing._control.charge().bytes
                + self.reference.charge().bytes,
            1,
        )
    }
    pub fn try_clone(&self) -> Result<Self, BufferError> {
        let reference = self
            .reference_budget()
            .try_reserve(Self::reference_charge())?;
        Ok(Self {
            inner: Some(Arc::clone(self.inner.as_ref().expect("live shared buffer"))),
            reference,
        })
    }
    /// Recover the original allocation only when this is the sole immutable
    /// backing reference. Accepted worker jobs and proofs retain strong references,
    /// so their physical retirement must precede success. Refusal returns this
    /// exact handle without copying, allocation, or releasing any credits.
    pub fn try_into_owned(mut self) -> Result<OwnedBuffer, Self> {
        let backing = self.inner.take().expect("live shared buffer");
        match Arc::try_unwrap(backing) {
            Ok(SharedBacking { buffer, _control }) => {
                // try_unwrap has already deallocated the Arc control allocation.
                // The original allocation and its lease move intact into buffer.
                drop(_control);
                drop(self);
                Ok(buffer)
            }
            Err(backing) => {
                self.inner = Some(backing);
                Err(self)
            }
        }
    }
    fn reference_budget(&self) -> &Budget {
        self.reference.budget()
    }
    pub fn as_slice(&self) -> &[u8] {
        self.inner
            .as_ref()
            .expect("live shared buffer")
            .buffer
            .as_slice()
    }
    pub fn capacity(&self) -> usize {
        self.inner
            .as_ref()
            .expect("live shared buffer")
            .buffer
            .capacity()
    }
}

impl Drop for SharedBuffer {
    fn drop(&mut self) {
        // Every backing Arc takes this path; no Weak/raw Arc escape exists.
        // Last Arc retirement precedes dropping its control allocation credit.
        if let Some(backing) = self.inner.take().and_then(Arc::into_inner) {
            drop(backing);
        }
    }
}

/// Stable fixed-capacity storage. All bytes were zero-initialized at allocation.
/// `initialized` is the logical I/O length, never authority to grow the allocation.
pub struct IoOwned {
    buffer: OwnedBuffer,
    initialized: usize,
}
impl IoOwned {
    pub fn new(buffer: OwnedBuffer) -> Self {
        let initialized = buffer.capacity();
        Self {
            buffer,
            initialized,
        }
    }
    pub fn into_inner(self) -> OwnedBuffer {
        self.buffer
    }
}
impl IoBuf for IoOwned {
    fn as_init(&self) -> &[u8] {
        &self.buffer.as_slice()[..self.initialized]
    }
}
impl IoBufMut for IoOwned {
    fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
        let bytes = self.buffer.as_mut_slice();
        // SAFETY: MaybeUninit<u8> has u8's size/alignment. Allocation is stable,
        // entirely initialized, exclusively borrowed, and its credit stays owned.
        unsafe { std::slice::from_raw_parts_mut(bytes.as_mut_ptr().cast(), bytes.len()) }
    }
}
impl SetLen for IoOwned {
    unsafe fn set_len(&mut self, len: usize) {
        assert!(len <= self.buffer.capacity());
        self.initialized = len;
    }
}

#[cfg(test)]
mod fixed_slot_tests {
    use super::*;
    #[repr(align(64))]
    struct Aligned([u8; 64]);
    #[test]
    fn exact_layout_alignment_and_partial_initialization_keep_backing_charged() {
        let budget = Budget::new(Capacity::new(4096, 1));
        let required = 7 * size_of::<Aligned>() + size_of::<(Vec<Aligned>, Lease)>();
        let credit = budget
            .try_reserve(Capacity::new(required as u64, 1))
            .unwrap();
        let (mut slots, credit) =
            try_fixed_slots::<Aligned>(7, credit).unwrap_or_else(|(_, e)| panic!("{e}"));
        assert_eq!(slots.capacity(), 7);
        assert_eq!(slots.len(), 0);
        let pointer = slots.as_ptr();
        assert_eq!(pointer as usize % 64, 0);
        for n in 0..7 {
            slots.push(Aligned([n; 64]));
        }
        assert_eq!(slots.as_ptr(), pointer);
        assert_eq!(slots.pop().unwrap().0, [6; 64]);
        assert_eq!(budget.used(), credit.charge());
        while slots.pop().is_some() {}
        drop(slots);
        assert_eq!(budget.used(), credit.charge());
        drop(credit);
        assert_eq!(budget.used(), Capacity::ZERO);
    }
    #[test]
    fn underfunded_and_invalid_layouts_return_exact_lease_without_allocation() {
        let budget = Budget::new(Capacity::new(4096, 1));
        let required = 7 * size_of::<Aligned>() + size_of::<(Vec<Aligned>, Lease)>();
        let credit = budget
            .try_reserve(Capacity::new(required as u64 - 1, 1))
            .unwrap();
        let used = budget.used();
        let (credit, e) = try_fixed_slots::<Aligned>(7, credit).err().unwrap();
        assert!(matches!(
            e,
            BufferError::Reservation(ReserveError::Impossible)
        ));
        assert_eq!(credit.charge(), used);
        let (credit, e) = try_fixed_slots::<Aligned>(usize::MAX, credit)
            .err()
            .unwrap();
        assert!(matches!(e, BufferError::InvalidLayout));
        assert_eq!(budget.used(), used);
        let (credit, e) = try_fixed_slots::<Aligned>(0, credit).err().unwrap();
        assert!(matches!(e, BufferError::InvalidLayout));
        drop(credit);
        assert_eq!(budget.used(), Capacity::ZERO);
    }
}

#[cfg(test)]
mod shared_tests {
    use super::*;
    #[test]
    fn aliases_charge_exact_bytes_with_one_item_per_backing() {
        let allocation = Budget::new(Capacity::new(4096, 1));
        let control_bytes = (size_of::<SharedBacking>()
            + 2 * size_of::<usize>()
            + std::mem::align_of::<SharedBacking>()) as u64;
        let reference_bytes = size_of::<SharedBuffer>() as u64;
        assert_eq!(
            SharedBuffer::reference_charge(),
            Capacity::new(reference_bytes, 0)
        );
        let references = Budget::new(Capacity::new(control_bytes + 2 * reference_bytes, 1));
        let original = OwnedBuffer::try_zeroed(&allocation, 8)
            .unwrap()
            .try_share(&references)
            .unwrap();
        let pointer = original.as_slice().as_ptr();
        assert_eq!(
            references.used(),
            Capacity::new(control_bytes + reference_bytes, 1)
        );
        let holder = original.try_clone().unwrap();
        assert_eq!(holder.as_slice().as_ptr(), pointer);
        assert_eq!(references.used(), references.limit());
        assert!(matches!(
            original.try_clone(),
            Err(BufferError::Reservation(ReserveError::Exhausted))
        ));
        assert_eq!(references.used(), references.limit());
        drop(original);
        assert_eq!(
            references.used(),
            Capacity::new(control_bytes + reference_bytes, 1)
        );
        assert_eq!(allocation.used(), OwnedBuffer::charge(8).unwrap());
        drop(holder);
        assert_eq!(references.used(), Capacity::ZERO);
        assert_eq!(allocation.used(), Capacity::ZERO);
    }
    #[test]
    fn aliases_cannot_admit_another_control_backing_at_item_ceiling() {
        let allocation = Budget::new(Capacity::new(4096, 2));
        let references = Budget::new(Capacity::new(4096, 1));
        let shared = OwnedBuffer::try_zeroed(&allocation, 8)
            .unwrap()
            .try_share(&references)
            .unwrap();
        let alias = shared.try_clone().unwrap();
        let used = references.used();
        let control_bytes = (size_of::<SharedBacking>()
            + 2 * size_of::<usize>()
            + std::mem::align_of::<SharedBacking>()) as u64;
        assert!(
            used.bytes + control_bytes + (size_of::<SharedBuffer>() as u64)
                < references.limit().bytes
        );
        let another = OwnedBuffer::try_zeroed(&allocation, 8).unwrap();
        let (another, error) = another.try_share(&references).err().unwrap();
        assert!(matches!(
            error,
            BufferError::Reservation(ReserveError::Exhausted)
        ));
        assert_eq!(references.used(), used);
        drop((another, shared, alias));
        assert_eq!(references.used(), Capacity::ZERO);
        assert_eq!(allocation.used(), Capacity::ZERO);
    }
}

#[cfg(test)]
mod initialization_tests {
    use super::*;
    #[test]
    fn partial_initialization_cannot_escape_and_cancel_refunds_exact_allocation() {
        let budget = Budget::new(Capacity::new(200_000, 1));
        let mut init = BufferInitialization::prepare(&budget, 131_073).unwrap();
        let used = budget.used();
        assert_eq!(init.initialized(), 0);
        assert!(!init.step(65_536));
        assert_eq!(init.initialized(), 65_536);
        let mut init = match init.finish() {
            Err(init) => init,
            Ok(_) => panic!("partial bytes escaped"),
        };
        assert_eq!(budget.used(), used);
        assert!(!init.step(65_536));
        assert_eq!(init.initialized(), 131_072);
        drop(init);
        assert_eq!(budget.used(), Capacity::ZERO);
        let mut init = BufferInitialization::prepare(&budget, 131_073).unwrap();
        assert!(!init.step(65_536));
        assert!(!init.step(65_536));
        assert!(init.step(65_536));
        let buffer = init
            .finish()
            .unwrap_or_else(|_| panic!("complete initialization"));
        assert_eq!(budget.used(), used);
        assert!(buffer.as_slice().iter().all(|byte| *byte == 0));
        drop(buffer);
        assert_eq!(budget.used(), Capacity::ZERO);
    }
    #[test]
    fn initialization_pressure_does_not_spend_or_allocate() {
        let budget = Budget::new(Capacity::new(100, 1));
        assert!(matches!(
            BufferInitialization::prepare(&budget, 131_073),
            Err(BufferError::Reservation(_))
        ));
        assert_eq!(budget.used(), Capacity::ZERO);
    }
}
