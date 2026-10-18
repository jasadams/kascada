//! Owner-local sole segment custody with bounded retained Sealed descriptors.
#![allow(dead_code)] // Integration prerequisite; canonical Core handoff follows review.
use super::{PartitionOwner, PreparedPartition, PreparedStorage};
use crate::{
    buffer::try_fixed_slots,
    codec::state::InventoryEntry,
    disk::PhysicalDisk,
    io::{FileHandle, FileMetadata, IoAdapter, IoError, publication::DirectoryHandle},
    resources::{Capacity, Lease, Pool},
    runtime::{ShardContext, WorkerError},
    shared::LeasedArc,
};
use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    mem::size_of,
    rc::Rc,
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
    slot: usize,
    metadata: InventoryEntry,
    header: crate::codec::envelope::SegmentHeader,
    stored: Option<StoredFile>,
    sealed: Option<SealedRow>,
    terminal: Option<[u8; 104]>,
}
impl SegmentRow {
    pub(crate) fn metadata(&self) -> InventoryEntry {
        self.metadata
    }
    pub(crate) fn header(&self) -> crate::codec::envelope::SegmentHeader {
        self.header
    }
    pub(crate) fn remember_terminal(&mut self, bytes: [u8; 104]) {
        assert_eq!(
            self.metadata.status, 2,
            "only canonical Active commits update source proof"
        );
        self.terminal = Some(bytes);
    }
    pub(super) fn exclusion_file(&self) -> Option<&StoredFile> {
        self.stored
            .as_ref()
            .or_else(|| self.sealed.as_ref()?.object.stored())
    }
    pub(crate) fn stored(&self) -> &StoredFile {
        self.stored.as_ref().expect("pinned Active row")
    }
    pub(crate) fn stored_mut(&mut self) -> &mut StoredFile {
        self.stored.as_mut().expect("pinned Active row")
    }
}
struct SealedFacts {
    qualified_key: [u64; 3],
    name: [u8; 28],
    metadata: FileMetadata,
    incarnation: crate::io::FileIdentity,
    header: [u8; 160],
    terminal: [u8; 104],
}
struct SealedRow {
    facts: SealedFacts,
    object: super::retained_object::RetainedObject,
}
/// Only canonical live roll retirement constructs this qualification.
pub(super) struct LiveSealedSource<'a> {
    owner: &'a PartitionOwner,
    io: &'a Rc<IoAdapter>,
    directory: &'a DirectoryHandle,
    facts: &'a SealedFacts,
}
impl super::retained_object::QualifiedSource for LiveSealedSource<'_> {
    fn retained_binding(
        &self,
    ) -> Result<super::retained_object::QualifiedBinding<'_>, super::retained_object::RetainedError>
    {
        use super::retained_object::{QualifiedBinding, QualifiedFacts};
        Ok(QualifiedBinding::new(
            self.owner,
            self.io,
            self.directory,
            QualifiedFacts {
                key: self.facts.qualified_key,
                name: std::str::from_utf8(&self.facts.name).expect("fixed ASCII"),
                metadata: self.facts.metadata,
                incarnation: &self.facts.incarnation,
                header: &self.facts.header,
                terminal: &self.facts.terminal,
            },
        ))
    }
}
pub(crate) enum SegmentPin {
    Active(FileHandle),
    Sealed(super::retained_object::OwnedOpenPin),
}
impl SegmentPin {
    pub(crate) fn matches_identity(&self, identity: &crate::io::FileIdentity) -> bool {
        match self {
            Self::Active(file) => file.matches_identity(identity),
            Self::Sealed(pin) => pin.matches_identity(identity),
        }
    }
    pub(crate) fn prepare_read(
        &self,
        io: &Rc<IoAdapter>,
        buffer: crate::buffer::OwnedBuffer,
        offset: u64,
    ) -> Result<crate::io::read_parts::ReadPermit, (crate::buffer::OwnedBuffer, IoError)> {
        match self {
            Self::Active(file) => io.prepare_read_at(file, buffer, offset),
            Self::Sealed(pin) => pin.prepare_read(io, buffer, offset),
        }
    }
}
impl SegmentRow {
    pub(crate) fn disk(&self) -> &PhysicalDisk {
        self.stored.as_ref().map_or_else(
            || {
                self.sealed
                    .as_ref()
                    .expect("retained Sealed row")
                    .object
                    .ledger()
            },
            StoredFile::disk,
        )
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
        // Migrated rows also own fixed qualified facts and lifecycle controls;
        // retire one bounded row per cooperative turn.
        while backing.rows.pop().is_some() {
            owner_turn().await;
        }
        drop(backing); // exact array deallocation precedes backing-credit refund.
    }
    Ok(())
}
pub(crate) struct SegmentInventory {
    nonce: u64,
    next_slot: usize,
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
            next_slot: 0,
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
    pub(super) fn key_for_generation(&self, generation: u64) -> Option<SegmentKey> {
        let index = self
            .backing
            .as_ref()?
            .rows
            .binary_search_by_key(&generation, |row| row.metadata.generation)
            .ok()?;
        Some(SegmentKey {
            inventory: self.nonce,
            index: self.backing.as_ref()?.rows[index].slot,
            generation,
        })
    }
    pub(crate) fn lower_generation_index(&self, generation: u64) -> usize {
        self.backing
            .as_ref()
            .expect("live inventory")
            .rows
            .partition_point(|row| row.metadata.generation < generation)
    }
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
        let rows = &self.backing.as_ref()?.rows;
        let index = rows
            .binary_search_by_key(&key.generation, |r| r.metadata.generation)
            .ok()?;
        let row = &rows[index];
        (row.slot == key.index).then_some(row)
    }
    pub(crate) fn row_mut(&mut self, key: SegmentKey) -> Option<&mut SegmentRow> {
        if key.inventory != self.nonce {
            return None;
        }
        let rows = &mut self.backing.as_mut()?.rows;
        let index = rows
            .binary_search_by_key(&key.generation, |r| r.metadata.generation)
            .ok()?;
        let row = &mut rows[index];
        (row.slot == key.index).then_some(row)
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
        self.next_slot = 1;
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
            .expect("pinned initial row")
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
            || self
                .metadata_at(count - 1)
                .is_none_or(|r| r.generation != old.generation)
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
            || self.row(old).is_none_or(|r| {
                r.metadata.status != 2
                    || self
                        .metadata_at(self.len() - 1)
                        .is_none_or(|r| r.generation != old.generation)
            })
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
        let Some(next_slot) = self.next_slot.checked_add(1) else {
            return Err((slot, stored, InventoryError::Exhausted));
        };
        let key = SegmentKey {
            inventory: self.nonce,
            index: self.next_slot,
            generation: header.generation,
        };
        let rows = &mut self.backing.as_mut().expect("live inventory").rows;
        let old_index = rows
            .binary_search_by_key(&slot.old.generation, |r| r.metadata.generation)
            .expect("checked old");
        rows[old_index].metadata = sealed;
        rows.push(SegmentRow {
            slot: self.next_slot,
            metadata: InventoryEntry {
                generation: header.generation,
                base: header.base_offset,
                status: 2,
                terminal_c: -1,
                terminal_seal_end: 0,
                terminal_group_sequence: 0,
            },
            header,
            stored: Some(stored),
            sealed: None,
            terminal: None,
        });
        self.next_slot = next_slot;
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
    evidence: Option<PreparedStorage>,
    representation: Lease,
    _recovered: Option<super::reconciliation_custody::ReconciliationCustody>,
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
            slot: 0,
            metadata: InventoryEntry {
                generation: evidence.segment_generation(),
                base: evidence.l(),
                status: 2,
                terminal_c: -1,
                terminal_seal_end: 0,
                terminal_group_sequence: 0,
            },
            header: evidence.segment_header(),
            stored: Some(StoredFile::bound(segment, segment_disk)),
            sealed: None,
            terminal: None,
        });
        Ok(InitialInventory {
            custody: PartitionCustody {
                owner,
                directory,
                evidence: Some(evidence),
                _recovered: None,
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
        self.custody.evidence.as_ref().expect("creation evidence")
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
            evidence: self.custody.evidence.expect("creation evidence"),
            _representation: self.custody.representation,
            files: [segment, checkpoint, state],
            disk: [segment_disk, checkpoint_disk, state_disk],
        }
    }
    pub(crate) fn activate(self) -> CanonicalCustody {
        let committed = CommittedAnchor {
            source: self.active,
            byte_position: self
                .custody
                .evidence
                .as_ref()
                .expect("creation evidence")
                .source_position(),
            group_sequence: self
                .custody
                .evidence
                .as_ref()
                .expect("creation evidence")
                .group_sequence(),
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
impl InventoryPermit {
    /// Consumes the qualified original pairs and retained proofs, never reimports.
    pub(super) async fn attach_recovered(
        mut self,
        mut custody: super::reconciliation_custody::ReconciliationCustody,
        rows: &[InventoryEntry],
        active_facts: ([u8; 160], [u8; 104], crate::codec::framing_scan::FramingEnd),
        checkpoint_generation: u64,
        credit: Lease,
    ) -> Result<CanonicalCustody, InventoryError> {
        use crate::codec::envelope::{FrameHeader, SegmentHeader};
        if rows.is_empty()
            || rows.len() > self.inventory.capacity()
            || !custody.accounted()
            || custody
                .owner()
                .context()
                .validate(&self.ctx.token())
                .is_err()
        {
            return Err(InventoryError::Binding);
        }
        let mut active = None;
        let mut checkpoint_source = None;
        for (i, row) in rows.iter().copied().enumerate() {
            let key = SegmentKey {
                inventory: self.inventory.nonce,
                index: i,
                generation: row.generation,
            };
            let imported = custody.key_at(i + 2).ok_or(InventoryError::Binding)?;
            let (header, stored, sealed, terminal) = if row.status == 3 {
                let (object, proof) = custody
                    .take_retained(imported)
                    .map_err(|_| InventoryError::Binding)?;
                let header = SegmentHeader::decode_for(&proof.header, custody.owner().identity())
                    .map_err(|_| InventoryError::Binding)?;
                let mut name = *b"segment-0000000000000000.log";
                const HEX: &[u8; 16] = b"0123456789abcdef";
                for (b, pair) in row
                    .generation
                    .to_be_bytes()
                    .iter()
                    .zip(name[8..24].as_chunks_mut::<2>().0)
                {
                    pair[0] = HEX[(b >> 4) as usize];
                    pair[1] = HEX[(b & 15) as usize];
                }
                let qualified_key = custody.qualified_key(imported, row.generation);
                let facts = SealedFacts {
                    qualified_key,
                    name,
                    metadata: proof.metadata,
                    incarnation: proof.identity,
                    header: proof.header,
                    terminal: proof.terminal_bytes,
                };
                (
                    header,
                    None,
                    Some(SealedRow { facts, object }),
                    Some(proof.terminal_bytes),
                )
            } else if row.status == 2 && i + 1 == rows.len() {
                let header = SegmentHeader::decode_for(&active_facts.0, custody.owner().identity())
                    .map_err(|_| InventoryError::Binding)?;
                if header.generation != row.generation {
                    return Err(InventoryError::Binding);
                }
                active = Some(key);
                (
                    header,
                    Some(
                        custody
                            .take_imported(imported)
                            .map_err(|_| InventoryError::Binding)?,
                    ),
                    None,
                    (active_facts.2.last_seal_end > 160).then_some(active_facts.1),
                )
            } else {
                return Err(InventoryError::Binding);
            };
            if row.generation == checkpoint_generation {
                checkpoint_source = Some(key);
            }
            self.inventory
                .backing
                .as_mut()
                .unwrap()
                .rows
                .push(SegmentRow {
                    slot: i,
                    metadata: row,
                    header,
                    stored,
                    sealed,
                    terminal,
                });
        }
        self.inventory.next_slot = rows.len();
        let active = active.ok_or(InventoryError::Binding)?;
        let next_ordinal = if active_facts.2.last_seal_end == 160 {
            0
        } else {
            FrameHeader::decode(&active_facts.1[..32], 72)
                .map_err(|_| InventoryError::Binding)?
                .ordinal
                .checked_add(1)
                .ok_or(InventoryError::Exhausted)?
        };
        let state = custody
            .take_imported(custody.key_at(0).ok_or(InventoryError::Binding)?)
            .map_err(|_| InventoryError::Binding)?;
        let checkpoint = custody
            .take_imported(custody.key_at(1).ok_or(InventoryError::Binding)?)
            .map_err(|_| InventoryError::Binding)?;
        let (owner, directory) = custody.transfer_owner();
        Ok(CanonicalCustody {
            custody: PartitionCustody {
                owner,
                directory,
                evidence: None,
                representation: credit,
                _recovered: Some(custody),
            },
            inventory: self.inventory,
            state,
            checkpoint,
            writer: WriterCursor {
                source: active,
                byte_position: active_facts.2.last_seal_end,
                next_ordinal,
            },
            committed: CommittedAnchor {
                source: active,
                byte_position: active_facts.2.last_seal_end,
                group_sequence: active_facts.2.anchor.group_sequence,
            },
            checkpoint_source: checkpoint_source.ok_or(InventoryError::Binding)?,
        })
    }
}
impl CanonicalCustody {
    pub(crate) fn owner(&self) -> &PartitionOwner {
        &self.custody.owner
    }
    pub(crate) fn owner_mut(&mut self) -> &mut PartitionOwner {
        &mut self.custody.owner
    }
    pub(crate) fn directory(&self) -> &DirectoryHandle {
        &self.custody.directory
    }
}
impl CanonicalCustody {
    pub(crate) fn pin(
        &self,
        io: &Rc<IoAdapter>,
        key: SegmentKey,
    ) -> Result<SegmentPin, super::retained_object::RetainedError> {
        use super::retained_object::RetainedError;
        self.owner()
            .verify_storage()
            .map_err(RetainedError::Owner)?;
        let row = self.inventory.row(key).ok_or(RetainedError::Invalid)?;
        if let Some(sealed) = &row.sealed {
            let source = LiveSealedSource {
                owner: self.owner(),
                io,
                directory: self.directory(),
                facts: &sealed.facts,
            };
            Ok(SegmentPin::Sealed(
                sealed.object.try_pin(&source)?.into_owned(),
            ))
        } else {
            Ok(SegmentPin::Active(
                row.stored().file().try_clone().map_err(RetainedError::Io)?,
            ))
        }
    }
    pub(crate) async fn open_source(
        &mut self,
        io: &Rc<IoAdapter>,
        key: SegmentKey,
    ) -> Result<(), super::retained_object::RetainedError> {
        use super::retained_object::RetainedError;
        self.custody
            .owner
            .verify_storage()
            .map_err(RetainedError::Owner)?;
        let row = self.inventory.row_mut(key).ok_or(RetainedError::Invalid)?;
        if let Some(sealed) = &mut row.sealed
            && !sealed.object.is_open()
        {
            let source = LiveSealedSource {
                owner: &self.custody.owner,
                io,
                directory: &self.custody.directory,
                facts: &sealed.facts,
            };
            let result =
                drive_retained(self.custody.owner.context(), sealed.object.reopen(&source)?).await;
            if result.is_err() && sealed.object.is_quarantined() {
                return Err(RetainedError::Invalid);
            }
            result?;
        }
        Ok(())
    }
    /// The driver calls only after the canonical roll publication and all source
    /// pins retire; no fresh recovery/import authority is inferred here.
    pub(crate) async fn retain_source(
        &mut self,
        io: &Rc<IoAdapter>,
        key: SegmentKey,
    ) -> Result<(), super::retained_object::RetainedError> {
        use super::retained_object::{RetainedError, RetainedObject};
        self.custody
            .owner
            .verify_storage()
            .map_err(RetainedError::Owner)?;
        let row = self.inventory.row_mut(key).ok_or(RetainedError::Invalid)?;
        if row.metadata.status != 3 {
            return Err(RetainedError::Invalid);
        }
        if row.sealed.is_none() {
            let stored = row.stored.as_ref().ok_or(RetainedError::Invalid)?;
            if !stored.file().is_exclusively_held() {
                return Err(RetainedError::Invalid);
            }
            let mut name = *b"segment-0000000000000000.log";
            const HEX: &[u8; 16] = b"0123456789abcdef";
            for (b, pair) in key
                .generation
                .to_be_bytes()
                .iter()
                .zip(name[8..24].as_chunks_mut::<2>().0)
            {
                pair[0] = HEX[(b >> 4) as usize];
                pair[1] = HEX[(b & 15) as usize];
            }
            let name_str = std::str::from_utf8(&name).expect("fixed ASCII");
            let receipt = io
                .named_file_metadata(&self.custody.directory, stored.file(), name_str)
                .map_err(RetainedError::Io)?;
            let metadata = receipt
                .wait()
                .map_err(RetainedError::Io)?
                .await
                .map_err(RetainedError::Io)?
                .map_err(RetainedError::Io)?;
            receipt
                .validate_owner(self.custody.owner.context())
                .map_err(RetainedError::Io)?;
            drop(receipt);
            if metadata.length != row.metadata.terminal_seal_end
                || metadata.links != 1
                || stored.disk().charge() != Capacity::new(metadata.length, 1)
            {
                return Err(RetainedError::Invalid);
            }
            let header =
                read_retained_bytes(io, &self.custody.owner, stored.file(), 0, 160).await?;
            let terminal = read_retained_bytes(
                io,
                &self.custody.owner,
                stored.file(),
                metadata.length - 104,
                104,
            )
            .await?;
            let mut expected_header = [0; 160];
            row.header
                .encode(&mut expected_header)
                .map_err(|_| RetainedError::Invalid)?;
            let seal = crate::codec::envelope::CommitSeal::decode(&terminal.as_slice()[32..])
                .map_err(|_| RetainedError::Invalid)?;
            let frame = crate::codec::envelope::FrameHeader::decode(&terminal.as_slice()[..32], 72)
                .map_err(|_| RetainedError::Invalid)?;
            let terminal_header: &[u8; 32] = terminal.as_slice()[..32]
                .try_into()
                .map_err(|_| RetainedError::Invalid)?;
            let mut crc = crate::codec::envelope::FrameChecksum::new(terminal_header, 72)
                .map_err(|_| RetainedError::Invalid)?;
            crc.step(&terminal.as_slice()[32..], 72)
                .map_err(|_| RetainedError::Invalid)?;
            if crc.finish().map_err(|_| RetainedError::Invalid)? != frame.checksum {
                return Err(RetainedError::Invalid);
            }
            if row
                .terminal
                .as_ref()
                .is_none_or(|bytes| terminal.as_slice() != bytes)
                || header.as_slice() != expected_header
                || frame.kind != crate::codec::envelope::FrameKind::CommitSeal
                || seal.next_c != row.metadata.terminal_c
                || seal.group_sequence != row.metadata.terminal_group_sequence
                || seal.seal_end != metadata.length
                || seal.leader_epoch != self.custody.owner.binding().epoch.get()
                || frame.ordinal != seal.first_frame_ordinal + u64::from(seal.data_frame_count)
            {
                return Err(RetainedError::Invalid);
            }
            let receipt = io
                .named_file_metadata(&self.custody.directory, stored.file(), name_str)
                .map_err(RetainedError::Io)?;
            let observed = drive_retained(self.custody.owner.context(), async {
                receipt
                    .wait()
                    .map_err(RetainedError::Io)?
                    .await
                    .map_err(RetainedError::Io)?
                    .map_err(RetainedError::Io)
            })
            .await?;
            receipt
                .validate_owner(self.custody.owner.context())
                .map_err(RetainedError::Io)?;
            drop(receipt);
            if observed != metadata {
                return Err(RetainedError::Invalid);
            }
            let facts = SealedFacts {
                qualified_key: [key.inventory, key.index as u64, key.generation],
                name,
                metadata,
                incarnation: stored.file().identity().map_err(RetainedError::Io)?,
                header: expected_header,
                terminal: terminal
                    .as_slice()
                    .try_into()
                    .map_err(|_| RetainedError::Invalid)?,
            };
            let source = LiveSealedSource {
                owner: &self.custody.owner,
                io,
                directory: &self.custody.directory,
                facts: &facts,
            };
            let object = RetainedObject::adopt(&source, &mut row.stored)?;
            row.sealed = Some(SealedRow { facts, object });
            row.terminal = None;
        }
        let sealed = row.sealed.as_mut().expect("qualified row");
        if sealed.object.is_open() && !sealed.object.has_live_aliases() {
            let source = LiveSealedSource {
                owner: &self.custody.owner,
                io,
                directory: &self.custody.directory,
                facts: &sealed.facts,
            };
            drive_retained(self.custody.owner.context(), sealed.object.close(&source)?).await?;
        }
        Ok(())
    }
}
/// Existing actor custody owns this future. Each IO wake gives the existing
/// bounded owner reaper a separate cooperative turn before lifecycle work.
/// No timer, retry admission, extra task or history-sized scan is introduced.
async fn drive_retained<
    F: std::future::Future<Output = Result<T, super::retained_object::RetainedError>>,
    T,
>(
    ctx: &ShardContext,
    future: F,
) -> Result<T, super::retained_object::RetainedError> {
    let mut future = std::pin::pin!(future);
    let mut work_turn = false;
    poll_fn(|cx| {
        if work_turn {
            work_turn = false;
            future.as_mut().poll(cx)
        } else {
            if ctx.reap_bounded().is_err() {
                return Poll::Ready(Err(super::retained_object::RetainedError::Invalid));
            }
            work_turn = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}
async fn read_retained_bytes(
    io: &Rc<IoAdapter>,
    owner: &PartitionOwner,
    file: &FileHandle,
    offset: u64,
    length: usize,
) -> Result<crate::buffer::OwnedBuffer, super::retained_object::RetainedError> {
    use super::retained_object::RetainedError;
    let buffer = crate::buffer::OwnedBuffer::try_zeroed(
        owner.context().memory().pool(Pool::Checkpoint),
        length,
    )
    .map_err(|_| RetainedError::Pressure)?;
    let receipt = io
        .prepare_read_at(file, buffer, offset)
        .map_err(|(_, e)| RetainedError::Io(e))?
        .execute();
    let completed = drive_retained(owner.context(), async {
        receipt
            .wait()
            .map_err(RetainedError::Io)?
            .await
            .map_err(RetainedError::Io)
    })
    .await?;
    receipt
        .validate_owner(owner.context())
        .map_err(RetainedError::Io)?;
    completed
        .result
        .map_err(|e| RetainedError::Io(IoError::System(e)))?;
    if completed.bytes_completed != length {
        return Err(RetainedError::Invalid);
    }
    Ok(completed.buffer)
}
#[cfg(test)]
mod tests;

/// Preaccepted internal-prefix destination. It uses the SAME funded bounded
/// inventory retirement on cancellation; no detached Vec destructor walks rows.
pub(crate) struct PrefixCut {
    nonce: u64,
    count: usize,
    excluded: Option<SegmentInventory>,
}
pub(crate) struct ExcludedSources {
    inventory: SegmentInventory,
}
impl PrefixCut {
    pub(crate) fn prepare(
        ctx: &ShardContext,
        inventory: &SegmentInventory,
    ) -> Result<Self, InventoryError> {
        Ok(Self {
            nonce: inventory.nonce,
            count: inventory.len(),
            excluded: Some(SegmentInventory::prepare(ctx, 1)?),
        })
    }
    pub(crate) fn backing_charge(&self) -> u64 {
        self.excluded
            .as_ref()
            .unwrap()
            .backing
            .as_ref()
            .unwrap()
            ._credit
            .charge()
            .bytes
            + (size_of::<Self>() + size_of::<ExcludedSources>() + size_of::<Retirement>()) as u64
    }
    pub(crate) fn validate(
        &self,
        inventory: &SegmentInventory,
        cut: usize,
        anchor: SegmentKey,
    ) -> Result<(), InventoryError> {
        if inventory.nonce != self.nonce
            || inventory.len() != self.count
            || cut >= self.count
            || cut > 1
            || inventory
                .metadata_at(cut)
                .is_none_or(|r| r.generation > anchor.generation)
            || inventory.row(anchor).is_none()
            || self.excluded.as_ref().unwrap().len() != 0
        {
            return Err(InventoryError::Binding);
        }
        Ok(())
    }
    /// The actor gates all storage admission while this logical transition runs.
    /// Every swap/move is a separate bounded turn; cancellation keeps BOTH arrays
    /// inside their preaccepted inventory retirement controls.
    pub(crate) async fn install(
        mut self,
        inventory: &mut SegmentInventory,
        cut: usize,
    ) -> ExcludedSources {
        let count = inventory.len();
        if cut == 0 {
            return ExcludedSources {
                inventory: self.excluded.take().unwrap(),
            };
        }
        // Three bounded reversals implement rotate_left without a history-sized
        // memmove and preserve every surviving row's immutable slot identity.
        for (start, end) in [(0, cut), (cut, count), (0, count)] {
            for index in 0..(end - start) / 2 {
                inventory
                    .backing
                    .as_mut()
                    .unwrap()
                    .rows
                    .swap(start + index, end - 1 - index);
                super::source_replay::turn().await;
            }
        }
        let excluded = self.excluded.as_mut().unwrap();
        for _ in 0..cut {
            let row = inventory.backing.as_mut().unwrap().rows.pop().unwrap();
            excluded.backing.as_mut().unwrap().rows.push(row);
            super::source_replay::turn().await;
        }
        for index in 0..cut / 2 {
            excluded
                .backing
                .as_mut()
                .unwrap()
                .rows
                .swap(index, cut - 1 - index);
            super::source_replay::turn().await;
        }
        ExcludedSources {
            inventory: self.excluded.take().unwrap(),
        }
    }
}
impl ExcludedSources {
    pub(crate) fn is_empty(&self) -> bool {
        self.inventory.len() == 0
    }
    pub(crate) fn next_generation(&self) -> Option<u64> {
        self.inventory
            .backing
            .as_ref()?
            .rows
            .last()
            .map(|r| r.metadata.generation)
    }
    pub(crate) fn take_next(&mut self) -> Option<StoredFile> {
        let row = self.inventory.backing.as_mut()?.rows.last_mut()?;
        let file = if row.stored.is_some() {
            row.stored.take()
        } else {
            row.sealed.as_mut()?.object.take_excluded_stored()
        };
        if file.is_some() {
            self.inventory.backing.as_mut()?.rows.pop();
        }
        file
    }
}
