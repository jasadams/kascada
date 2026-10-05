//! Owner-local sole segment custody. No rolling or recovery is activated here.
#![allow(dead_code)] // Integration prerequisite; canonical Core handoff follows review.
use super::{PartitionOwner, PreparedPartition, PreparedStorage};
use crate::{
    buffer::try_fixed_slots,
    codec::state::InventoryEntry,
    disk::PhysicalDisk,
    io::{FileHandle, publication::DirectoryHandle},
    resources::{Capacity, Lease, Pool},
    runtime::{ShardContext, WorkerError},
    shared::LeasedArc,
};
use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    mem::size_of,
    sync::atomic::{AtomicU64, Ordering},
    task::{Poll, Waker},
};

// Volatile reservation identity only, never a persisted generation or authority.
static NEXT_INVENTORY: AtomicU64 = AtomicU64::new(1);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InventoryError {
    Owner,
    Capacity,
    Pressure,
    Exhausted,
    Binding,
}
/// FileCore and physical ledger move together; there is no ledger clone API.
pub(crate) struct StoredFile {
    file: FileHandle,
    disk: PhysicalDisk,
}
impl StoredFile {
    pub(crate) fn file(&self) -> &FileHandle {
        &self.file
    }
    pub(crate) fn disk(&self) -> &PhysicalDisk {
        &self.disk
    }
    pub(crate) fn disk_mut(&mut self) -> &mut PhysicalDisk {
        &mut self.disk
    }
    pub(crate) fn into_parts(self) -> (FileHandle, PhysicalDisk) {
        (self.file, self.disk)
    }
    pub(super) fn bound(file: FileHandle, disk: PhysicalDisk) -> Self {
        debug_assert!(
            disk.file_identity()
                .is_some_and(|id| file.matches_identity(id))
        );
        Self { file, disk }
    }
}
/// Non-recycled key. Both slot and durable generation are checked, plus exact
/// volatile inventory identity so another partition/incarnation cannot alias it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentKey {
    inventory: u64,
    index: usize,
    generation: u64,
}
impl SegmentKey {
    pub(crate) fn generation(self) -> u64 {
        self.generation
    }
}
pub(crate) struct SegmentRow {
    metadata: InventoryEntry,
    header: crate::codec::envelope::SegmentHeader,
    stored: StoredFile,
}
impl SegmentRow {
    pub(crate) fn metadata(&self) -> InventoryEntry {
        self.metadata
    }
    pub(crate) fn header(&self) -> crate::codec::envelope::SegmentHeader {
        self.header
    }
    pub(crate) fn stored(&self) -> &StoredFile {
        &self.stored
    }
    pub(crate) fn stored_mut(&mut self) -> &mut StoredFile {
        &mut self.stored
    }
}
struct Backing {
    rows: Vec<SegmentRow>,
    _credit: Lease,
}
struct Retirement {
    retired: RefCell<Option<Backing>>,
    complete: Cell<bool>,
    waiter: RefCell<Option<Waker>>,
    roll_generation: Cell<Option<u64>>,
}
impl Retirement {
    fn deliver(&self, backing: Option<Backing>) {
        assert!(!self.complete.replace(true), "one inventory retirement");
        *self.retired.borrow_mut() = backing;
        if let Some(waker) = self.waiter.borrow_mut().take() {
            waker.wake();
        }
    }
}
async fn owner_turn() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
async fn retire(control: LeasedArc<Retirement>) -> Result<(), WorkerError> {
    let backing = poll_fn(|cx| {
        if control.get().complete.get() {
            Poll::Ready(control.get().retired.borrow_mut().take())
        } else {
            *control.get().waiter.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await;
    if let Some(mut backing) = backing {
        // A row owns metadata, a FileHandle and a ledger with a fixed number of
        // leases; use 8 conservative cells/row and separate terminal turns.
        while !backing.rows.is_empty() {
            for _ in 0..16 {
                if backing.rows.pop().is_none() {
                    break;
                }
            }
            owner_turn().await;
        }
        drop(backing); // exact array deallocation precedes backing-credit refund.
    }
    Ok(())
}
pub(crate) struct SegmentInventory {
    nonce: u64,
    backing: Option<Backing>,
    retirement: LeasedArc<Retirement>,
}
impl SegmentInventory {
    fn prepare(ctx: &ShardContext, capacity: usize) -> Result<Self, InventoryError> {
        ctx.validate_assignment(&ctx.token())
            .map_err(|_| InventoryError::Owner)?;
        if capacity == 0
            || capacity > 512
            || capacity as u64 > ctx.config().raw().disk.physical_objects
        {
            return Err(InventoryError::Capacity);
        }
        let bytes = size_of::<SegmentRow>()
            .checked_mul(capacity)
            .and_then(|n| {
                n.checked_add(
                    size_of::<Self>()
                        + size_of::<InventoryPermit>()
                        + size_of::<Backing>()
                        + size_of::<InitialInventory>()
                        + size_of::<CanonicalCustody>(),
                )
            })
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(InventoryError::Capacity)?;
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(bytes, 1))
            .map_err(|_| InventoryError::Pressure)?;
        let nonce = NEXT_INVENTORY
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| InventoryError::Exhausted)?;
        let control = LeasedArc::try_new(
            ctx.memory().pool(Pool::Checkpoint),
            Retirement {
                retired: RefCell::new(None),
                complete: Cell::new(false),
                waiter: RefCell::new(None),
                roll_generation: Cell::new(None),
            },
        )
        .map_err(|_| InventoryError::Pressure)?;
        let worker = control.try_clone().map_err(|_| InventoryError::Pressure)?;
        let future = retire(worker);
        let permit = ctx
            .reserve_task(size_of_val(&future))
            .map_err(|_| InventoryError::Pressure)?;
        // Allocate before launching; failure therefore has no parked task.
        let (rows, credit) =
            try_fixed_slots(capacity, credit).map_err(|_| InventoryError::Pressure)?;
        if let Err((future, _permit, _error)) = permit.launch(future) {
            drop(future);
            return Err(InventoryError::Pressure);
        }
        Ok(Self {
            nonce,
            backing: Some(Backing {
                rows,
                _credit: credit,
            }),
            retirement: control,
        })
    }
    pub(crate) fn len(&self) -> usize {
        self.backing.as_ref().expect("live inventory").rows.len()
    }
    pub(crate) fn capacity(&self) -> usize {
        self.backing
            .as_ref()
            .expect("live inventory")
            .rows
            .capacity()
    }
    /// One metadata cell per call; caller's capture cursor bounds total visits.
    pub(crate) fn metadata_at(&self, index: usize) -> Option<InventoryEntry> {
        self.backing
            .as_ref()?
            .rows
            .get(index)
            .map(SegmentRow::metadata)
    }
    pub(crate) fn row(&self, key: SegmentKey) -> Option<&SegmentRow> {
        if key.inventory != self.nonce {
            return None;
        }
        let row = self.backing.as_ref()?.rows.get(key.index)?;
        (row.metadata.generation == key.generation).then_some(row)
    }
    pub(crate) fn row_mut(&mut self, key: SegmentKey) -> Option<&mut SegmentRow> {
        if key.inventory != self.nonce {
            return None;
        }
        let row = self.backing.as_mut()?.rows.get_mut(key.index)?;
        (row.metadata.generation == key.generation).then_some(row)
    }
    fn insert_initial(&mut self, row: SegmentRow) -> SegmentKey {
        let rows = &mut self.backing.as_mut().expect("live inventory").rows;
        assert!(rows.is_empty() && rows.capacity() >= 1);
        let key = SegmentKey {
            inventory: self.nonce,
            index: 0,
            generation: row.metadata.generation,
        };
        rows.push(row); // backing already allocated exactly; never reserve/grow.
        key
    }
    fn take_initial(&mut self, key: SegmentKey) -> StoredFile {
        assert!(self.len() == 1 && self.row(key).is_some());
        self.backing
            .as_mut()
            .expect("live inventory")
            .rows
            .pop()
            .expect("initial row")
            .stored
    }
}
/// Sole vacant fixed-array slot, accepted before intent; never a generation grant.
pub(crate) struct ReservedRollSlot {
    inventory: u64,
    index: usize,
    old: SegmentKey,
    generation: u64,
    control: LeasedArc<Retirement>,
    active: bool,
}
impl Drop for ReservedRollSlot {
    fn drop(&mut self) {
        if self.active {
            assert_eq!(
                self.control.get().roll_generation.get(),
                Some(self.generation)
            );
            self.control.get().roll_generation.set(None);
        }
    }
}
impl SegmentInventory {
    pub(crate) fn reserve_roll_slot(
        &self,
        old: SegmentKey,
        generation: u64,
    ) -> Result<ReservedRollSlot, InventoryError> {
        let count = self.len();
        if count >= 512 || count >= self.capacity() {
            return Err(InventoryError::Capacity);
        }
        if self.retirement.get().roll_generation.get().is_some() {
            return Err(InventoryError::Pressure);
        }
        if count == 0
            || old.inventory != self.nonce
            || old.index + 1 != count
            || self.row(old).is_none_or(|row| row.metadata.status != 2)
            || generation <= old.generation
        {
            return Err(InventoryError::Binding);
        }
        let control = self
            .retirement
            .try_clone()
            .map_err(|_| InventoryError::Pressure)?;
        control.get().roll_generation.set(Some(generation));
        Ok(ReservedRollSlot {
            inventory: self.nonce,
            index: count,
            old,
            generation,
            control,
            active: true,
        })
    }
    pub(crate) fn check_roll_slot(
        &self,
        slot: &ReservedRollSlot,
        old: SegmentKey,
        generation: u64,
    ) -> Result<(), InventoryError> {
        if !slot.active
            || slot.inventory != self.nonce
            || slot.old != old
            || slot.generation != generation
            || slot.index != self.len()
            || slot.index >= self.capacity()
            || slot.index >= 512
            || !std::ptr::eq(slot.control.get(), self.retirement.get())
            || slot.control.get().roll_generation.get() != Some(generation)
            || self
                .row(old)
                .is_none_or(|r| r.metadata.status != 2 || old.index + 1 != self.len())
        {
            return Err(InventoryError::Binding);
        }
        Ok(())
    }
    #[allow(clippy::result_large_err)]
    pub(crate) fn install_roll(
        &mut self,
        mut slot: ReservedRollSlot,
        sealed: InventoryEntry,
        header: crate::codec::envelope::SegmentHeader,
        stored: StoredFile,
    ) -> Result<SegmentKey, (ReservedRollSlot, StoredFile, InventoryError)> {
        let valid = self
            .check_roll_slot(&slot, slot.old, header.generation)
            .is_ok()
            && sealed.generation == slot.old.generation
            && sealed.status == 3
            && sealed.base == self.row(slot.old).expect("checked old").metadata.base
            && sealed.terminal_c >= sealed.base
            && sealed.terminal_seal_end > 160
            && sealed.terminal_group_sequence != 0
            && header.predecessor_generation == sealed.generation
            && header.predecessor_c == sealed.terminal_c
            && header.base_offset == sealed.terminal_c
            && header.validate().is_ok()
            && stored
                .disk
                .file_identity()
                .is_some_and(|id| stored.file.matches_identity(id))
            && stored.disk.charge() == Capacity::new(160, 1)
            && stored.disk.pending_destination().is_none();
        if !valid {
            return Err((slot, stored, InventoryError::Binding));
        }
        let key = SegmentKey {
            inventory: self.nonce,
            index: slot.index,
            generation: header.generation,
        };
        let rows = &mut self.backing.as_mut().expect("live inventory").rows;
        rows[slot.old.index].metadata = sealed;
        rows.push(SegmentRow {
            metadata: InventoryEntry {
                generation: header.generation,
                base: header.base_offset,
                status: 2,
                terminal_c: -1,
                terminal_seal_end: 0,
                terminal_group_sequence: 0,
            },
            header,
            stored,
        });
        slot.control.get().roll_generation.set(None);
        slot.active = false;
        Ok(key)
    }
}
impl Drop for SegmentInventory {
    fn drop(&mut self) {
        self.retirement.get().deliver(self.backing.take());
    }
}
struct PartitionCustody {
    owner: PartitionOwner,
    directory: DirectoryHandle,
    evidence: PreparedStorage,
    representation: Lease,
}
/// Reversible only while no file/ledger/owner mutation is exposed. It must remain
/// live until all canonical driver preflight is accepted. No caller boolean proof.
pub(crate) struct InitialInventory {
    custody: PartitionCustody,
    inventory: SegmentInventory,
    active: SegmentKey,
    checkpoint: StoredFile,
    state: StoredFile,
}
/// Irreversible custody handoff. No conversion back to PreparedPartition exists.
pub(crate) struct CanonicalCustody {
    custody: PartitionCustody,
    pub(crate) inventory: SegmentInventory,
    pub(crate) checkpoint: StoredFile,
    pub(crate) state: StoredFile,
    pub(crate) writer: WriterCursor,
    pub(crate) committed: CommittedAnchor,
    pub(crate) checkpoint_source: SegmentKey,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WriterCursor {
    pub(crate) source: SegmentKey,
    pub(crate) byte_position: u64,
    pub(crate) next_ordinal: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommittedAnchor {
    pub(crate) source: SegmentKey,
    pub(crate) byte_position: u64,
    pub(crate) group_sequence: u64,
}
fn validate_initial_files(prepared: &PreparedPartition) -> Result<(), InventoryError> {
    // Validate the exact three canonical descriptor-ledger pairs before any
    // ownership move; inconsistent prepared data is retained unchanged.
    if prepared
        .files
        .iter()
        .zip(&prepared.disk)
        .any(|(f, d)| !d.file_identity().is_some_and(|id| f.matches_identity(id)))
    {
        return Err(InventoryError::Binding);
    }
    // This guard restores only original fixed creation objects; a grown or
    // replaced prepared ledger is an attempted obligation, not startup input.
    let lengths = [160, 224, 340];
    if prepared
        .disk
        .iter()
        .zip(lengths)
        .any(|(d, n)| d.charge() != Capacity::new(n, 1) || d.pending_destination().is_some())
    {
        return Err(InventoryError::Binding);
    }
    Ok(())
}
/// All inventory backing/control/retirement resources preaccepted while the
/// original PreparedPartition remains available to canonical driver preflight.
pub(crate) struct InventoryPermit {
    ctx: ShardContext,
    inventory: SegmentInventory,
}
impl InventoryPermit {
    pub(crate) fn prepare(ctx: &ShardContext, capacity: usize) -> Result<Self, InventoryError> {
        let inventory = SegmentInventory::prepare(ctx, capacity)?;
        Ok(Self {
            ctx: ctx.clone(),
            inventory,
        })
    }
    #[allow(clippy::result_large_err)]
    pub(crate) fn attach(
        self,
        prepared: PreparedPartition,
    ) -> Result<InitialInventory, (Self, PreparedPartition, InventoryError)> {
        let original = prepared.owner.context().token();
        let current = self.ctx.token();
        if !original.same_runtime(&current)
            || original.shard() != current.shard()
            || self.ctx.validate_assignment(&current).is_err()
            || prepared.owner.verify_storage_accepted().is_err()
        {
            return Err((self, prepared, InventoryError::Owner));
        }
        if let Err(e) = validate_initial_files(&prepared) {
            return Err((self, prepared, e));
        }
        let mut inventory = self.inventory;
        let PreparedPartition {
            owner,
            files: [segment, checkpoint, state],
            directory,
            disk: [segment_disk, checkpoint_disk, state_disk],
            evidence,
            _representation,
        } = prepared;
        let active = inventory.insert_initial(SegmentRow {
            metadata: InventoryEntry {
                generation: evidence.segment_generation(),
                base: evidence.l(),
                status: 2,
                terminal_c: -1,
                terminal_seal_end: 0,
                terminal_group_sequence: 0,
            },
            header: evidence.segment_header(),
            stored: StoredFile::bound(segment, segment_disk),
        });
        Ok(InitialInventory {
            custody: PartitionCustody {
                owner,
                directory,
                evidence,
                representation: _representation,
            },
            inventory,
            active,
            checkpoint: StoredFile::bound(checkpoint, checkpoint_disk),
            state: StoredFile::bound(state, state_disk),
        })
    }
}
impl InitialInventory {
    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare(
        ctx: &ShardContext,
        prepared: PreparedPartition,
        capacity: usize,
    ) -> Result<Self, (PreparedPartition, InventoryError)> {
        if prepared.owner.context().validate(&ctx.token()).is_err()
            || prepared.owner.verify_storage().is_err()
        {
            return Err((prepared, InventoryError::Owner));
        }
        if let Err(e) = validate_initial_files(&prepared) {
            return Err((prepared, e));
        }
        let permit = match InventoryPermit::prepare(ctx, capacity) {
            Ok(p) => p,
            Err(e) => return Err((prepared, e)),
        };
        permit.attach(prepared).map_err(|(permit, prepared, e)| {
            drop(permit);
            (prepared, e)
        })
    }
    pub(crate) fn evidence(&self) -> &PreparedStorage {
        &self.custody.evidence
    }
    pub(crate) fn metadata(&self) -> InventoryEntry {
        self.inventory
            .row(self.active)
            .expect("initial active")
            .metadata()
    }
    pub(crate) fn restore(mut self) -> PreparedPartition {
        let (segment, segment_disk) = self.inventory.take_initial(self.active).into_parts();
        let (checkpoint, checkpoint_disk) = self.checkpoint.into_parts();
        let (state, state_disk) = self.state.into_parts();
        PreparedPartition {
            owner: self.custody.owner,
            directory: self.custody.directory,
            evidence: self.custody.evidence,
            _representation: self.custody.representation,
            files: [segment, checkpoint, state],
            disk: [segment_disk, checkpoint_disk, state_disk],
        }
    }
    pub(crate) fn activate(self) -> CanonicalCustody {
        let committed = CommittedAnchor {
            source: self.active,
            byte_position: self.custody.evidence.source_position(),
            group_sequence: self.custody.evidence.group_sequence(),
        };
        let writer = WriterCursor {
            source: self.active,
            byte_position: committed.byte_position,
            next_ordinal: 0,
        };
        CanonicalCustody {
            custody: self.custody,
            inventory: self.inventory,
            checkpoint: self.checkpoint,
            state: self.state,
            writer,
            committed,
            checkpoint_source: self.active,
        }
    }
}
impl CanonicalCustody {
    pub(crate) fn owner(&self) -> &PartitionOwner {
        &self.custody.owner
    }
    pub(crate) fn owner_mut(&mut self) -> &mut PartitionOwner {
        &mut self.custody.owner
    }
    pub(crate) fn evidence(&self) -> &PreparedStorage {
        &self.custody.evidence
    }
    pub(crate) fn directory(&self) -> &DirectoryHandle {
        &self.custody.directory
    }
}
#[cfg(test)]
mod tests;
