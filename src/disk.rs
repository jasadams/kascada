//! Physical-lifetime disk credit, independent of memory/response lifetimes.
//! Recovery must charge validated existing files before new storage admission.
//! Each reservation covers one new physical object and its declared byte capacity.
//! PhysicalDisk is the canonical identity-bound object ledger for growth and
//! publication; reserving a new object for every append is not its accounting.
use crate::config::ValidatedConfig;
use crate::resources::{Budget, Capacity, Reservation, ReserveError};
use std::array;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum DiskClass {
    Log,
    Catalog,
    Checkpoint,
    Index,
    Temporary,
}
impl DiskClass {
    fn index(self) -> usize {
        self as usize
    }
}

pub struct DiskBudgets {
    ordinary: Budget,
    categories: [Budget; 5],
    emergency: Budget,
    objects: Budget,
    ordinary_objects: Budget,
    emergency_objects: Budget,
    empty: Budget,
    next_nonce: AtomicU64,
}
impl DiskBudgets {
    /// Generic log-only quota fixture without emergency-object headroom. Production
    /// uses from_config's validated split. The shared total is still enforced; use from_config to exercise publication/recovery reserve guarantees.
    pub fn new(ordinary_bytes: u64, emergency_bytes: u64, objects: u64) -> Self {
        let mut budgets = Self::from_limits(
            [ordinary_bytes, 0, 0, 0, 0],
            ordinary_bytes,
            emergency_bytes,
            objects,
            0,
        );
        budgets.emergency_objects = Budget::new(Capacity::new(0, objects));
        budgets
    }
    pub fn from_config(config: &ValidatedConfig) -> Self {
        let d = config.disk_limits();
        let categories = [
            d.log_bytes,
            d.catalog_journal_bytes,
            d.checkpoint_bytes,
            d.index_bytes,
            d.temporary_bytes,
        ];
        let ordinary = categories.iter().copied().sum(); // checked by validation
        Self::from_limits(
            categories,
            ordinary,
            d.emergency_bytes,
            d.physical_objects,
            d.emergency_objects,
        )
    }
    fn from_limits(
        categories: [u64; 5],
        ordinary: u64,
        emergency: u64,
        objects: u64,
        emergency_objects: u64,
    ) -> Self {
        Self {
            ordinary: Budget::new(Capacity::new(ordinary, 0)),
            categories: array::from_fn(|i| Budget::new(Capacity::new(categories[i], 0))),
            emergency: Budget::new(Capacity::new(emergency, 0)),
            objects: Budget::new(Capacity::new(0, objects)),
            ordinary_objects: Budget::new(Capacity::new(0, objects - emergency_objects)),
            emergency_objects: Budget::new(Capacity::new(0, emergency_objects)),
            empty: Budget::new(Capacity::ZERO),
            next_nonce: AtomicU64::new(1),
        }
    }
    // Volatile reservation identity only: never a durable generation/authority.
    // Exact Budget identities distinguish startup scopes even when this restarts.
    fn nonce(&self) -> Result<u64, ReserveError> {
        self.next_nonce
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| ReserveError::Impossible)
    }
    pub fn try_reserve(&self, bytes: u64) -> Result<PendingDisk, ReserveError> {
        self.try_reserve_class(DiskClass::Log, bytes)
    }
    pub fn check(&self, class: DiskClass, bytes: u64) -> Result<(), ReserveError> {
        self.categories[class.index()].check(Capacity::new(bytes, 0))?;
        self.ordinary.check(Capacity::new(bytes, 0))?;
        self.ordinary_objects.check(Capacity::new(0, 1))?;
        self.objects.check(Capacity::new(0, 1))
    }
    pub fn try_reserve_class(
        &self,
        class: DiskClass,
        bytes: u64,
    ) -> Result<PendingDisk, ReserveError> {
        self.check(class, bytes)?;
        let bytes = Reservation::try_acquire([
            (&self.categories[class.index()], Capacity::new(bytes, 0)),
            (&self.ordinary, Capacity::new(bytes, 0)),
        ])?;
        let object = Reservation::try_acquire([
            (&self.ordinary_objects, Capacity::new(0, 1)),
            (&self.objects, Capacity::new(0, 1)),
        ])?;
        Ok(PendingDisk {
            leases: DiskLeases {
                _bytes: bytes,
                _object: object,
            },
        })
    }
    /// Different token type and pool, for recovery/publication only. Ordinary
    /// DiskAdmission has no route to borrow this capacity.
    pub fn try_reserve_emergency(&self, bytes: u64) -> Result<PendingEmergency, ReserveError> {
        self.emergency.check(Capacity::new(bytes, 0))?;
        self.objects.check(Capacity::new(0, 1))?;
        self.emergency_objects.check(Capacity::new(0, 1))?;
        let bytes = Reservation::try_acquire([
            (&self.emergency, Capacity::new(bytes, 0)),
            (&self.empty, Capacity::ZERO),
        ])?;
        let object = Reservation::try_acquire([
            (&self.emergency_objects, Capacity::new(0, 1)),
            (&self.objects, Capacity::new(0, 1)),
        ])?;
        Ok(PendingEmergency(PendingDisk {
            leases: DiskLeases {
                _bytes: bytes,
                _object: object,
            },
        }))
    }
    /// Byte usage is ordinary-only; items report the shared TOTAL object usage.
    pub fn ordinary_used(&self) -> Capacity {
        Capacity::new(self.ordinary.used().bytes, self.objects.used().items)
    }
    pub fn emergency_used(&self) -> Capacity {
        self.emergency.used()
    }
    pub fn category_used(&self, class: DiskClass) -> u64 {
        self.categories[class.index()].used().bytes
    }
}
/// One inline retained bundle, taken exactly once by refund or forfeiture.
/// Option avoids accessing already-destroyed ManuallyDrop fields during Drop.
struct RetainedLeases<T>(Option<T>);
impl<T> RetainedLeases<T> {
    fn new(leases: T) -> Self {
        Self(Some(leases))
    }
    fn take(&mut self) -> Option<T> {
        self.0.take()
    }
}
impl<T> Deref for RetainedLeases<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.0.as_ref().expect("live retained disk bundle")
    }
}
impl<T> DerefMut for RetainedLeases<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.0.as_mut().expect("live retained disk bundle")
    }
}
struct DiskLeases {
    _bytes: Reservation<2>,
    _object: Reservation<2>,
}
impl DiskLeases {
    fn charge(&self) -> Capacity {
        Capacity::new(self._bytes.charges()[0].bytes, 1)
    }
}

/// Drop refunds only before storage admission. Retain BEFORE the first operation
/// that can create physical bytes, not after successful completion/acknowledgment.
pub struct PendingDisk {
    leases: DiskLeases,
}
impl PendingDisk {
    pub fn charge(&self) -> Capacity {
        self.leases.charge()
    }
    pub fn retain(self) -> RetainedDisk {
        RetainedDisk {
            leases: RetainedLeases::new(self.leases),
        }
    }
}
/// Dropping this token conservatively strands credit. The storage owner keeps it
/// until confirmed cleanup; it cannot turn timeout/logical deletion into free space.
#[must_use = "physical disk credit requires explicit confirmed cleanup"]
pub struct RetainedDisk {
    leases: RetainedLeases<DiskLeases>,
}
impl RetainedDisk {
    pub fn charge(&self) -> Capacity {
        self.leases.charge()
    }
    /// Caller has confirmed physical removal AND required namespace sync. Failed
    /// cleanup is not confirmation. Consumption prevents double refund.
    pub fn confirm_removed(mut self) {
        // Taking the bundle leaves the conservative destructor with no leases.
        drop(self.leases.take());
    }
}
impl Drop for RetainedDisk {
    fn drop(&mut self) {
        if let Some(leases) = self.leases.take() {
            leases._bytes.forfeit();
            leases._object.forfeit();
        }
    }
}

pub struct PendingEmergency(PendingDisk);
impl PendingEmergency {
    pub fn charge(&self) -> Capacity {
        self.0.charge()
    }
    pub fn retain(self) -> RetainedEmergency {
        RetainedEmergency(self.0.retain())
    }
}
#[must_use = "emergency disk credit requires explicit confirmed cleanup"]
pub struct RetainedEmergency(RetainedDisk);
impl RetainedEmergency {
    pub fn charge(&self) -> Capacity {
        self.0.charge()
    }
    pub fn confirm_removed(self) {
        self.0.confirm_removed();
    }
}

/// Complete memory and ordinary disk footprint reserved before irreversible I/O.
/// Caller first reserves partition execution via Admission, then moves BOTH
/// admissions into the job. Dropping before retain rolls back all these resources.
pub struct DiskAdmission<const N: usize> {
    memory: Reservation<N>,
    disk: PendingDisk,
}
impl<const N: usize> DiskAdmission<N> {
    pub fn try_acquire(
        disk: &DiskBudgets,
        bytes: u64,
        plan: [(&Budget, Capacity); N],
    ) -> Result<Self, ReserveError> {
        Self::try_acquire_class(disk, DiskClass::Log, bytes, plan)
    }
    pub fn try_acquire_class(
        disk: &DiskBudgets,
        class: DiskClass,
        bytes: u64,
        plan: [(&Budget, Capacity); N],
    ) -> Result<Self, ReserveError> {
        disk.check(class, bytes)?;
        let memory = Reservation::try_acquire(plan)?;
        let disk = disk.try_reserve_class(class, bytes)?;
        Ok(Self { memory, disk })
    }
    pub fn into_parts(self) -> (Reservation<N>, RetainedDisk) {
        (self.memory, self.disk.retain())
    }
}

/// One physical object's mutable accounting, owned by its storage shard.
/// Its fixed representation must be charged in the caller's native ledger array.
/// Dropping an admitted object does not establish removal and retains its credits.
/// ```compile_fail
/// fn require_send<T: Send>() {}
/// require_send::<kascada::disk::PhysicalDisk>();
/// ```
#[must_use = "keep this ledger entry until witnessed physical retirement"]
pub struct PhysicalDisk {
    leases: RetainedLeases<PhysicalLeases>,
    _owner_local: std::marker::PhantomData<std::rc::Rc<()>>,
}
struct PhysicalLeases {
    identity: Option<crate::io::FileIdentity>,
    class: Option<DiskClass>,
    category: Option<crate::resources::Lease>,
    total: crate::resources::Lease,
    _object: Reservation<2>,
    destination: Option<(DiskClass, crate::resources::Lease)>,
    ledger_id: u64,
    growth_version: u64,
    last_growth_claim: u64,
}
/// Rolls back every reservation if creation has not begun.
pub struct PendingPhysicalDisk {
    leases: PhysicalLeases,
}
impl PendingPhysicalDisk {
    /// Preclaim final category while the complete object plan is still reversible.
    /// Refusal returns the original pending plan and leaves all prior credits held.
    // Returning owned leases inline avoids an unadmitted error-box allocation.
    #[allow(clippy::result_large_err)]
    pub fn preclaim_destination(
        mut self,
        budgets: &DiskBudgets,
        destination: DiskClass,
    ) -> Result<Self, (Self, ReserveError)> {
        if self.leases.class != Some(DiskClass::Temporary)
            || destination == DiskClass::Temporary
            || self.leases.destination.is_some()
            || !self.leases.total.budget().same_budget(&budgets.ordinary)
        {
            return Err((self, ReserveError::Impossible));
        }
        match budgets.categories[destination.index()]
            .try_reserve(Capacity::new(self.charge().bytes, 0))
        {
            Ok(lease) => {
                self.leases.destination = Some((destination, lease));
                Ok(self)
            }
            Err(error) => Err((self, error)),
        }
    }
    /// Bind the exact unopened publication permit (or validated recovery handle)
    /// before any physical mutation. Its immutable reference was already charged.
    pub fn bind_file_identity(
        mut self,
        identity: crate::io::FileIdentity,
    ) -> BoundPendingPhysicalDisk {
        self.leases.identity = Some(identity);
        BoundPendingPhysicalDisk { pending: self }
    }
    /// Call before any operation that can create a namespace entry or bytes.
    pub fn retain(self) -> PhysicalDisk {
        PhysicalDisk {
            leases: RetainedLeases::new(self.leases),
            _owner_local: std::marker::PhantomData,
        }
    }
    pub fn charge(&self) -> Capacity {
        Capacity::new(self.leases.total.charge().bytes, 1)
    }
}
/// Production creation retains this identity-bound token at its first create
/// attempt. The unbound retain path exists only for accounting fixtures and
/// cannot establish an identity-based refund.
pub struct BoundPendingPhysicalDisk {
    pending: PendingPhysicalDisk,
}
impl BoundPendingPhysicalDisk {
    // Returning owned leases inline avoids an unadmitted error-box allocation.
    #[allow(clippy::result_large_err)]
    pub fn preclaim_destination(
        self,
        budgets: &DiskBudgets,
        destination: DiskClass,
    ) -> Result<Self, (Self, ReserveError)> {
        match self.pending.preclaim_destination(budgets, destination) {
            Ok(pending) => Ok(Self { pending }),
            Err((pending, error)) => Err((Self { pending }, error)),
        }
    }
    pub fn charge(&self) -> Capacity {
        self.pending.charge()
    }
    pub fn retain(self) -> PhysicalDisk {
        self.pending.retain()
    }
}
impl DiskBudgets {
    /// The same accounting is used for validated existing files during recovery.
    /// The recovery owner must finish charging the complete bounded inventory
    /// before enabling new admission; this method does not validate file identity.
    pub fn try_preclaim_object(
        &self,
        class: DiskClass,
        bytes: u64,
    ) -> Result<PendingPhysicalDisk, ReserveError> {
        self.check(class, bytes)?;
        let ledger_id = self.nonce()?;
        let category = self.categories[class.index()].try_reserve(Capacity::new(bytes, 0))?;
        let total = self.ordinary.try_reserve(Capacity::new(bytes, 0))?;
        let object = Reservation::try_acquire([
            (&self.ordinary_objects, Capacity::new(0, 1)),
            (&self.objects, Capacity::new(0, 1)),
        ])?;
        Ok(PendingPhysicalDisk {
            leases: PhysicalLeases {
                identity: None,
                class: Some(class),
                category: Some(category),
                total,
                _object: object,
                destination: None,
                ledger_id,
                growth_version: 0,
                last_growth_claim: 0,
            },
        })
    }
    /// Separate emergency authority; ordinary growth cannot borrow this quota.
    pub fn try_preclaim_emergency_object(
        &self,
        bytes: u64,
    ) -> Result<PendingPhysicalDisk, ReserveError> {
        let ledger_id = self.nonce()?;
        let total = self.emergency.try_reserve(Capacity::new(bytes, 0))?;
        let object = Reservation::try_acquire([
            (&self.emergency_objects, Capacity::new(0, 1)),
            (&self.objects, Capacity::new(0, 1)),
        ])?;
        Ok(PendingPhysicalDisk {
            leases: PhysicalLeases {
                identity: None,
                class: None,
                category: None,
                total,
                _object: object,
                destination: None,
                ledger_id,
                growth_version: 0,
                last_growth_claim: 0,
            },
        })
    }
}
impl PhysicalDisk {
    /// Release only the redundant temporary-category claim after the exact
    /// identity-bound file has a durable namespace-publication witness.
    pub fn resolve_published(
        &mut self,
        witness: crate::io::publication::NamespacePublicationWitness,
    ) -> Result<(), crate::io::publication::NamespacePublicationWitness> {
        let Some(identity) = self.leases.identity.as_ref() else {
            return Err(witness);
        };
        if self.leases.destination.is_none() || !witness.matches(identity) {
            return Err(witness);
        }
        let (class, category) = self.leases.destination.take().expect("checked destination");
        self.leases.class = Some(class);
        self.leases.category = Some(category); // Retires the old temporary claim.
        Ok(())
    }
    /// Refund a reservation for a terminal file plan which never attempted
    /// creation. This opaque linear witness forbids any later execution of that
    /// exact preaccepted plan; it is not removal evidence for a physical file.
    #[allow(clippy::result_large_err)]
    pub fn confirm_unattempted(
        mut self,
        witness: crate::io::publication::FileNeverAttemptedWitness,
    ) -> Result<(), (Self, crate::io::publication::FileNeverAttemptedWitness)> {
        let Some(identity) = self.leases.identity.as_ref() else {
            return Err((self, witness));
        };
        if !witness.matches(identity) {
            return Err((self, witness));
        }
        // The exact linear witness permits ordinary refund. Taking the bundle
        // leaves Drop empty; no unsafe teardown or forgotten Budget Arc remains.
        drop(self.leases.take());
        Ok(())
    }
    /// Both opaque witnesses must refer to this exact canonical file instance.
    /// The owner additionally excludes independently reopened handles/hard links;
    /// readers share the canonical FileCore. Refusal returns all inputs unchanged.
    // A refusal must retain the complete linear ledger and both witnesses.
    #[allow(clippy::result_large_err)]
    pub fn confirm_removed(
        mut self,
        namespace: crate::io::publication::NamespaceRetirement,
        close: crate::io::PhysicalCloseWitness,
    ) -> Result<
        (),
        (
            Self,
            crate::io::publication::NamespaceRetirement,
            crate::io::PhysicalCloseWitness,
        ),
    > {
        let Some(identity) = self.leases.identity.as_ref() else {
            return Err((self, namespace, close));
        };
        if !namespace.matches(identity) || !close.matches(identity) {
            return Err((self, namespace, close));
        }
        // Both immutable witnesses retain their controls while the original
        // identity and physical credits retire once through normal destruction.
        drop(self.leases.take());
        Ok(())
    }
    /// Replace a retired descriptor binding without touching physical admission.
    /// The private retained owner supplies the independently verified candidate.
    pub(crate) fn rebind_closed(
        &mut self,
        close: crate::io::PhysicalCloseWitness,
        identity: crate::io::FileIdentity,
    ) -> Result<(), (crate::io::PhysicalCloseWitness, crate::io::FileIdentity)> {
        let Some(old) = self.leases.identity.as_ref() else {
            return Err((close, identity));
        };
        if !close.matches(old)
            || old.matches(&identity)
            || old.root() != identity.root()
            || old.has_growth_obligations()
            || identity.has_growth_obligations()
            || !matches!(self.class(), Some(DiskClass::Log | DiskClass::Temporary))
            || self.pending_destination().is_some()
        {
            return Err((close, identity));
        }
        self.leases.identity = Some(identity);
        drop(close); // old terminal cannot authorize removal of this incarnation.
        Ok(())
    }
    pub fn file_identity(&self) -> Option<&crate::io::FileIdentity> {
        self.leases.identity.as_ref()
    }
    pub fn representation_bytes() -> usize {
        std::mem::size_of::<Self>()
    }
    pub fn charge(&self) -> Capacity {
        Capacity::new(self.leases.total.charge().bytes, 1)
    }
    pub fn class(&self) -> Option<DiskClass> {
        self.leases.class
    }
    pub fn pending_destination(&self) -> Option<DiskClass> {
        self.leases.destination.as_ref().map(|(c, _)| *c)
    }
    /// Preclaim the final category while charging shared total/object exactly once.
    /// Only temporary objects can transition; uncertainty retains both categories.
    pub fn preclaim_destination<'a>(
        &'a mut self,
        budgets: &DiskBudgets,
        destination: DiskClass,
    ) -> Result<DestinationPermit<'a>, ReserveError> {
        if self.leases.class != Some(DiskClass::Temporary)
            || destination == DiskClass::Temporary
            || self.leases.destination.is_some()
            || !self.leases.total.budget().same_budget(&budgets.ordinary)
        {
            return Err(ReserveError::Impossible);
        }
        let lease = budgets.categories[destination.index()]
            .try_reserve(Capacity::new(self.charge().bytes, 0))?;
        Ok(DestinationPermit {
            owner: self,
            destination,
            lease: Some(lease),
        })
    }
    /// Reserve exactly the byte delta, never another physical-object item.
    /// Growth is refused while a namespace/category transition is unresolved.
    pub fn preclaim_growth<'a>(
        &'a mut self,
        budgets: &DiskBudgets,
        bytes: u64,
    ) -> Result<GrowthPermit<'a>, ReserveError> {
        if self.leases.destination.is_some() {
            return Err(ReserveError::Impossible);
        }
        let total_budget = if self.leases.class.is_some() {
            &budgets.ordinary
        } else {
            &budgets.emergency
        };
        if !self.leases.total.budget().same_budget(total_budget)
            || self.charge().bytes.checked_add(bytes).is_none()
            || self.leases.growth_version.checked_add(1).is_none()
        {
            return Err(ReserveError::Impossible);
        }
        let category = match self.leases.class {
            Some(c) => Some(budgets.categories[c.index()].try_reserve(Capacity::new(bytes, 0))?),
            None => None,
        };
        let total = total_budget.try_reserve(Capacity::new(bytes, 0))?;
        Ok(GrowthPermit {
            owner: self,
            category,
            total: Some(total),
        })
    }
    /// Reserve an owned pre-I/O group extent without borrowing the ledger across
    /// CPU/IO awaits. The caller charges this actual inline representation first.
    /// Only the canonical driver can obtain/consume this pending resource plan.
    #[allow(dead_code)]
    pub(crate) fn preclaim_owned_growth(
        &self,
        budgets: &DiskBudgets,
        logical_start: u64,
        bytes: u64,
    ) -> Result<OwnedGrowthClaim, ReserveError> {
        if self.leases.destination.is_some() {
            return Err(ReserveError::Impossible);
        }
        let identity = self
            .leases
            .identity
            .as_ref()
            .ok_or(ReserveError::Impossible)?;
        let anchor = GrowthAnchor {
            ledger_id: self.leases.ledger_id,
            extent: self.charge().bytes,
            version: self.leases.growth_version,
            predecessor: self.leases.last_growth_claim,
            class: self.leases.class,
        };
        OwnedGrowthClaim::reserve(
            anchor,
            identity,
            self.leases.total.budget(),
            self.leases.category.as_ref().map(|l| l.budget()),
            budgets,
            logical_start,
            bytes,
        )
    }
}
/// Dropping before `retain` refunds the destination claim without modifying owner.
pub struct DestinationPermit<'a> {
    owner: &'a mut PhysicalDisk,
    destination: DiskClass,
    lease: Option<crate::resources::Lease>,
}
impl DestinationPermit<'_> {
    /// Call before rename. Resolving the outcome requires a filesystem witness;
    /// retaining alone deliberately does not release the temporary category.
    pub fn retain(mut self) {
        self.owner.leases.destination = Some((
            self.destination,
            self.lease.take().expect("live destination permit"),
        ));
    }
}
/// Exclusively borrows the one physical owner; no concurrent resize or transition.
pub struct GrowthPermit<'a> {
    owner: &'a mut PhysicalDisk,
    category: Option<crate::resources::Lease>,
    total: Option<crate::resources::Lease>,
}
impl GrowthPermit<'_> {
    /// Call BEFORE the first write that can grow the file. Unknown/partial writes
    /// retain the complete admitted extent; logical truncation does not refund it.
    pub fn retain(mut self) {
        if let Some(category) = self.category.take() {
            self.owner
                .leases
                .category
                .as_mut()
                .expect("ordinary category")
                .try_merge(category)
                .expect("same category and checked bounded aggregate");
        }
        self.owner
            .leases
            .total
            .try_merge(self.total.take().expect("live growth permit"))
            .expect("same total and checked bounded aggregate");
        self.owner.leases.growth_version += 1; // checked by preclaim_growth
        self.owner.leases.last_growth_claim = 0;
    }
}

/// Fixed scalar ordering witness; deliberately not persisted or externally issued.
#[derive(Clone, Copy)]
struct GrowthAnchor {
    ledger_id: u64,
    extent: u64,
    version: u64,
    predecessor: u64,
    class: Option<DiskClass>,
}
/// Linear pending growth owned by a canonical driver's pre-I/O plan. It cannot
/// clone or authorize a write. Drop refunds only because IO handoff requires
/// consuming/merging it first. After merge, uncertain writes live in PhysicalDisk.
/// The caller funds this inline value and immutable FileIdentity reference before
/// admission; no per-append object credit or linked lease chain is created.
#[must_use = "consume into the exact physical ledger before any write plan reaches IO"]
pub(crate) struct OwnedGrowthClaim {
    anchor: GrowthAnchor,
    logical_start: u64,
    claim_id: u64,
    identity: crate::io::GrowthIdentity,
    category: Option<crate::resources::Lease>,
    total: crate::resources::Lease,
    _owner_local: std::marker::PhantomData<std::rc::Rc<()>>,
}
// KAS-16 canonical driver integration is subsequent to this prerequisite.
#[allow(dead_code)]
impl OwnedGrowthClaim {
    fn reserve(
        anchor: GrowthAnchor,
        identity: &crate::io::FileIdentity,
        total_scope: &Budget,
        category_scope: Option<&Budget>,
        budgets: &DiskBudgets,
        logical_start: u64,
        bytes: u64,
    ) -> Result<Self, ReserveError> {
        if bytes == 0
            || logical_start > anchor.extent
            || logical_start.checked_add(bytes).is_none()
            || anchor.extent.checked_add(bytes).is_none()
            || anchor.version.checked_add(1).is_none()
        {
            return Err(ReserveError::Impossible);
        }
        let total_budget = if anchor.class.is_some() {
            &budgets.ordinary
        } else {
            &budgets.emergency
        };
        let category_budget = anchor.class.map(|c| &budgets.categories[c.index()]);
        if !total_scope.same_budget(total_budget)
            || match (category_scope, category_budget) {
                (Some(a), Some(b)) => !a.same_budget(b),
                (None, None) => false,
                _ => true,
            }
        {
            return Err(ReserveError::Impossible);
        }
        let identity = identity
            .claim_growth()
            .map_err(|_| ReserveError::Exhausted)?;
        let claim_id = budgets.nonce()?;
        let category = category_budget
            .map(|b| b.try_reserve(Capacity::new(bytes, 0)))
            .transpose()?;
        let total = total_budget.try_reserve(Capacity::new(bytes, 0))?;
        Ok(Self {
            anchor,
            logical_start,
            claim_id,
            identity,
            category,
            total,
            _owner_local: std::marker::PhantomData,
        })
    }
    pub(crate) fn bytes(&self) -> u64 {
        self.total.charge().bytes
    }
    pub(crate) fn start(&self) -> u64 {
        self.logical_start
    }
    pub(crate) fn end(&self) -> u64 {
        self.logical_start
            .checked_add(self.bytes())
            .expect("checked complete growth extent")
    }
    /// Reserve the next collecting slot behind this exact predecessor. Cancelling
    /// or replacing the predecessor invalidates this anchor; never silently rebind.
    pub(crate) fn preclaim_following(
        &self,
        budgets: &DiskBudgets,
        bytes: u64,
    ) -> Result<Self, ReserveError> {
        let anchor = GrowthAnchor {
            extent: self
                .anchor
                .extent
                .checked_add(self.bytes())
                .ok_or(ReserveError::Impossible)?,
            version: self
                .anchor
                .version
                .checked_add(1)
                .ok_or(ReserveError::Impossible)?,
            predecessor: self.claim_id,
            ..self.anchor
        };
        Self::reserve(
            anchor,
            &self.identity,
            self.total.budget(),
            self.category.as_ref().map(|l| l.budget()),
            budgets,
            self.end(),
            bytes,
        )
    }
    /// Extend one never-attempted group's fixed lease cells, without extra object
    /// credit or a per-batch reservation chain. A previously issued following
    /// claim becomes stale if this changes its expected predecessor extent.
    pub(crate) fn preclaim_more(
        &mut self,
        budgets: &DiskBudgets,
        bytes: u64,
    ) -> Result<(), ReserveError> {
        self.prepare_more(budgets, bytes)?.commit();
        Ok(())
    }
    /// Stage a donor beside other complete-plan claims. Refusal or Drop leaves
    /// this dirty group's exact extent unchanged; commit obtains no admission.
    pub(crate) fn prepare_more<'a>(
        &'a mut self,
        budgets: &DiskBudgets,
        bytes: u64,
    ) -> Result<OwnedGrowthAddition<'a>, ReserveError> {
        if bytes == 0
            || self.bytes().checked_add(bytes).is_none()
            || self.end().checked_add(bytes).is_none()
            || self
                .anchor
                .extent
                .checked_add(self.bytes())
                .and_then(|end| end.checked_add(bytes))
                .is_none()
        {
            return Err(ReserveError::Impossible);
        }
        let total_budget = if self.anchor.class.is_some() {
            &budgets.ordinary
        } else {
            &budgets.emergency
        };
        if !self.total.budget().same_budget(total_budget) {
            return Err(ReserveError::Impossible);
        }
        let category = match self.anchor.class {
            Some(c) => {
                let b = &budgets.categories[c.index()];
                if self
                    .category
                    .as_ref()
                    .is_none_or(|l| !l.budget().same_budget(b))
                {
                    return Err(ReserveError::Impossible);
                }
                Some(b.try_reserve(Capacity::new(bytes, 0))?)
            }
            None => None,
        };
        let total = total_budget.try_reserve(Capacity::new(bytes, 0))?;
        Ok(OwnedGrowthAddition {
            owner: self,
            category,
            total,
        })
    }
    /// Checks every binding before taking either lease. Refusal preserves the
    /// entire claim/owner; success obtains no credit and precedes first IO write.
    #[allow(clippy::result_large_err)]
    pub(crate) fn merge(self, owner: &mut PhysicalDisk) -> Result<(), (Self, ReserveError)> {
        let ledger = &owner.leases;
        let category_matches = match (&self.category, &ledger.category) {
            (Some(a), Some(b)) => a.budget().same_budget(b.budget()),
            (None, None) => true,
            _ => false,
        };
        if ledger
            .identity
            .as_ref()
            .is_none_or(|id| !id.matches(&self.identity))
            || ledger.ledger_id != self.anchor.ledger_id
            || ledger.destination.is_some()
            || ledger.class != self.anchor.class
            || !ledger.total.budget().same_budget(self.total.budget())
            || !category_matches
            || ledger.total.charge().bytes != self.anchor.extent
            || ledger.growth_version != self.anchor.version
            || ledger.last_growth_claim != self.anchor.predecessor
            || ledger.growth_version.checked_add(1).is_none()
            || ledger
                .total
                .charge()
                .bytes
                .checked_add(self.bytes())
                .is_none()
        {
            return Err((self, ReserveError::Impossible));
        }
        let Self {
            category,
            total,
            claim_id,
            identity,
            ..
        } = self;
        if let Some(category) = category {
            owner
                .leases
                .category
                .as_mut()
                .expect("checked owner category")
                .try_merge(category)
                .expect("same category and checked bounded aggregate");
        }
        owner
            .leases
            .total
            .try_merge(total)
            .expect("same total and checked bounded aggregate");
        owner.leases.growth_version += 1; // checked before either merge
        owner.leases.last_growth_claim = claim_id;
        drop(identity); // Only after the exact extent/version is installed.
        Ok(())
    }
}

/// Borrowing the unattempted claim prevents extent/lineage changes during stage.
pub(crate) struct OwnedGrowthAddition<'a> {
    owner: &'a mut OwnedGrowthClaim,
    category: Option<crate::resources::Lease>,
    total: crate::resources::Lease,
}
#[allow(dead_code)] // Complete canonical membership staging in progress.
impl OwnedGrowthAddition<'_> {
    pub(crate) fn commit(self) {
        if let Some(category) = self.category {
            self.owner
                .category
                .as_mut()
                .expect("checked category")
                .try_merge(category)
                .expect("same category and checked bounded aggregate");
        }
        self.owner
            .total
            .try_merge(self.total)
            .expect("same total and checked bounded aggregate");
    }
}

impl Drop for PhysicalDisk {
    fn drop(&mut self) {
        let Some(leases) = self.leases.take() else {
            return;
        };
        // An abandoned object remains charged while its budgets live, but its
        // volatile identity/control and Budget references must actually retire.
        drop(leases.identity);
        if let Some(category) = leases.category {
            category.forfeit();
        }
        leases.total.forfeit();
        leases._object.forfeit();
        if let Some((_, destination)) = leases.destination {
            destination.forfeit();
        }
    }
}

#[cfg(test)]
mod retirement_tests {
    use super::*;
    use crate::config::BrokerConfig;
    pub(super) fn dynamic_disk(native: &Budget) -> DiskBudgets {
        let template = DiskBudgets::from_config(&BrokerConfig::default().validate().unwrap());
        let funded = |b: &Budget| Budget::try_new(native, b.limit()).unwrap();
        DiskBudgets {
            ordinary: funded(&template.ordinary),
            categories: std::array::from_fn(|i| funded(&template.categories[i])),
            emergency: funded(&template.emergency),
            objects: funded(&template.objects),
            ordinary_objects: funded(&template.ordinary_objects),
            emergency_objects: funded(&template.emergency_objects),
            empty: funded(&template.empty),
            next_nonce: AtomicU64::new(1),
        }
    }
    #[test]
    fn abandoned_physical_objects_strand_counters_without_leaking_volatile_backings() {
        let native = Budget::new(Capacity::new(16384, 128));
        for _ in 0..32 {
            let disk = dynamic_disk(&native);
            let mut ordinary = disk
                .try_preclaim_object(DiskClass::Log, 10)
                .unwrap()
                .retain();
            ordinary.preclaim_growth(&disk, 7).unwrap().retain();
            let temporary = disk
                .try_preclaim_object(DiskClass::Temporary, 13)
                .unwrap()
                .preclaim_destination(&disk, DiskClass::Checkpoint)
                .ok()
                .unwrap()
                .retain();
            let mut emergency = disk.try_preclaim_emergency_object(19).unwrap().retain();
            emergency.preclaim_growth(&disk, 3).unwrap().retain();
            drop((ordinary, temporary, emergency));
            assert_eq!(disk.ordinary_used(), Capacity::new(30, 3));
            assert_eq!(disk.category_used(DiskClass::Log), 17);
            assert_eq!(disk.category_used(DiskClass::Temporary), 13);
            assert_eq!(disk.category_used(DiskClass::Checkpoint), 13);
            assert_eq!(disk.emergency_used(), Capacity::new(22, 0));
            assert_eq!(disk.emergency_objects.used(), Capacity::new(0, 1));
            assert!(native.used().bytes > 0);
            drop(disk);
            assert_eq!(native.used(), Capacity::ZERO);
        }
    }
    #[test]
    fn budgets_can_retire_before_last_physical_token_without_hidden_strong_refs() {
        let native = Budget::new(Capacity::new(16384, 128));
        let disk = dynamic_disk(&native);
        let physical = disk
            .try_preclaim_object(DiskClass::Temporary, 7)
            .unwrap()
            .preclaim_destination(&disk, DiskClass::Log)
            .ok()
            .unwrap()
            .retain();
        drop(disk);
        assert!(native.used().bytes > 0); // actual token still owns budget references
        drop(physical);
        assert_eq!(native.used(), Capacity::ZERO);
    }
    #[test]
    fn legacy_confirmed_refund_and_conservative_drop_each_retire_once() {
        let native = Budget::new(Capacity::new(16384, 128));
        let disk = dynamic_disk(&native);
        let retained = disk.try_reserve_class(DiskClass::Log, 11).unwrap().retain();
        retained.confirm_removed();
        assert_eq!(disk.ordinary_used(), Capacity::ZERO);
        let retained = disk.try_reserve_class(DiskClass::Log, 17).unwrap().retain();
        let emergency = disk.try_reserve_emergency(23).unwrap().retain();
        emergency.confirm_removed();
        assert_eq!(disk.emergency_used(), Capacity::ZERO);
        drop(retained);
        assert_eq!(disk.ordinary_used(), Capacity::new(17, 1));
        drop(disk);
        assert_eq!(native.used(), Capacity::ZERO);
    }
}

#[cfg(test)]
mod owned_growth_tests {
    use super::*;
    use crate::{
        buffer::OwnedBuffer,
        io::{
            FileHandle, IoAdapter,
            publication::{DirectoryHandle, PublicationPolicy},
        },
        resources::Pool,
        runtime::{ShardContext, WorkerError},
        storage::{
            creation::tests::{Fixture, check},
            root::RootLease,
        },
    };
    use std::{mem::size_of, rc::Rc};
    fn error(e: impl ToString) -> WorkerError {
        WorkerError(e.to_string())
    }
    async fn object(
        ctx: &ShardContext,
        io: &Rc<IoAdapter>,
        root: &RootLease,
        budgets: &DiskBudgets,
        name: &str,
        temporary: &str,
    ) -> Result<(FileHandle, DirectoryHandle, PhysicalDisk), WorkerError> {
        object_as(ctx, io, root, budgets, name, temporary, DiskClass::Log).await
    }
    async fn object_as(
        ctx: &ShardContext,
        io: &Rc<IoAdapter>,
        root: &RootLease,
        budgets: &DiskBudgets,
        name: &str,
        temporary: &str,
        class: DiskClass,
    ) -> Result<(FileHandle, DirectoryHandle, PhysicalDisk), WorkerError> {
        let receipt = io.root_directory(root).map_err(error)?;
        let directory = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(receipt);
        let buffer =
            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), 10).map_err(error)?;
        let permit = io
            .prepare_publication(
                &directory,
                &[],
                temporary,
                name,
                PublicationPolicy::NewGeneration,
                buffer,
            )
            .map_err(|(_, e)| error(e))?;
        let pending = budgets
            .try_preclaim_object(DiskClass::Temporary, 10)
            .map_err(error)?;
        let pending = if class == DiskClass::Temporary {
            pending
        } else {
            pending
                .preclaim_destination(budgets, class)
                .map_err(|(_, e)| error(e))?
        };
        let mut ledger = pending
            .bind_file_identity(permit.file_identity().map_err(error)?)
            .retain();
        let receipt = permit.execute();
        let published = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .result
            .map_err(|_| error("fixture publication"))?;
        drop(receipt);
        let (file, directory, witness) = published.into_parts();
        if class != DiskClass::Temporary {
            ledger
                .resolve_published(witness)
                .map_err(|_| error("fixture identity"))?;
        }
        Ok((file, directory, ledger))
    }
    fn fixture_disk(bytes: u64) -> DiskBudgets {
        DiskBudgets::from_limits([bytes, 0, bytes, 0, bytes], bytes, 20, 4, 0)
    }
    fn funded_slots(ctx: &ShardContext) -> crate::resources::Lease {
        ctx.memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (4 * size_of::<OwnedGrowthClaim>() + 3 * size_of::<PhysicalDisk>()) as u64,
                7,
            ))
            .unwrap()
    }
    #[test]
    fn temporary_closed_rebind_preserves_exact_credit_and_rejects_unqualified_incarnations() {
        let fixture = Fixture::new();
        let raw = fixture.0.join("unbound");
        std::fs::write(&raw, []).unwrap();
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, _, _| {
            let raw = raw.clone();
            async move {
                let _slots = funded_slots(&ctx);
                let disk = DiskBudgets::from_limits([100, 100, 100, 100, 100], 100, 20, 4, 0);
                let (file, directory, mut ledger) = object_as(
                    &ctx,
                    &io,
                    &root,
                    &disk,
                    "temporary-rebind",
                    "temporary-rebind.tmp",
                    DiskClass::Temporary,
                )
                .await?;
                let old = file.identity().map_err(error)?;
                let observer = file.observe_close().map_err(error)?;
                drop(file);
                let closed = observer.wait().await.map_err(error)?;
                let receipt = io
                    .open_directory_file_read_only(&directory, "temporary-rebind")
                    .map_err(error)?;
                let candidate = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                let identity = candidate.identity().map_err(error)?;
                let before = disk.ordinary_used();
                let category = disk.category_used(DiskClass::Temporary);
                let (closed, _) = ledger
                    .rebind_closed(closed, old.try_clone().map_err(error)?)
                    .expect_err("same incarnation must refuse");
                let receipt = io.open(&raw, false).map_err(error)?;
                let foreign = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                let (closed, _) = ledger
                    .rebind_closed(closed, foreign.identity().map_err(error)?)
                    .expect_err("different root binding must refuse");
                let observer = foreign.observe_close().map_err(error)?;
                drop(foreign);
                let foreign_close = observer.wait().await.map_err(error)?;
                let (foreign_close, _) = ledger
                    .rebind_closed(foreign_close, identity.try_clone().map_err(error)?)
                    .expect_err("wrong actual-close witness must refuse");
                assert!(!foreign_close.matches(&old));
                drop(foreign_close);
                let growth = old.claim_growth().map_err(error)?;
                let (closed, _) = ledger
                    .rebind_closed(closed, identity.try_clone().map_err(error)?)
                    .expect_err("old growth remains obligated");
                drop(growth);
                let growth = identity.claim_growth().map_err(error)?;
                let (closed, _) = ledger
                    .rebind_closed(closed, identity.try_clone().map_err(error)?)
                    .expect_err("candidate growth remains obligated");
                drop(growth);
                ledger
                    .preclaim_destination(&disk, DiskClass::Log)
                    .map_err(error)?
                    .retain();
                let (closed, _) = ledger
                    .rebind_closed(closed, identity.try_clone().map_err(error)?)
                    .expect_err("pending class transition must refuse");
                drop(ledger.leases.destination.take()); // reversible admission only
                assert_eq!(disk.ordinary_used(), before);
                assert_eq!(disk.category_used(DiskClass::Temporary), category);
                ledger
                    .rebind_closed(closed, identity)
                    .map_err(|_| error("qualified temporary binding refused"))?;
                assert_eq!(ledger.class(), Some(DiskClass::Temporary));
                assert_eq!(disk.ordinary_used(), before);
                assert_eq!(disk.category_used(DiskClass::Temporary), category);
                let observer = candidate.observe_close().map_err(error)?;
                let receipt = io
                    .prepare_orphan_unlink(&directory, "temporary-rebind", &candidate)
                    .map_err(error)?
                    .execute();
                let namespace = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(|e| error(e.error))?;
                drop(receipt);
                assert_eq!(
                    disk.ordinary_used(),
                    before,
                    "namespace witness alone cannot refund"
                );
                let alias = candidate.try_clone().map_err(error)?;
                drop(candidate);
                let mut close = Box::pin(observer.wait());
                std::future::poll_fn(|cx| {
                    assert!(close.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                assert_eq!(
                    disk.ordinary_used(),
                    before,
                    "held alias retains exact charge"
                );
                drop(alias);
                let closed = close.await.map_err(error)?;
                ledger
                    .confirm_removed(namespace, closed)
                    .map_err(|_| error("matching new-incarnation witnesses refused"))?;
                assert_eq!(disk.ordinary_used(), Capacity::ZERO);
                assert_eq!(disk.category_used(DiskClass::Temporary), 0);
                // Catalog is deliberately outside this descriptor-rebind contract.
                let (file, directory, mut ledger) = object_as(
                    &ctx,
                    &io,
                    &root,
                    &disk,
                    "catalog-rebind",
                    "catalog-rebind.tmp",
                    DiskClass::Catalog,
                )
                .await?;
                let observer = file.observe_close().map_err(error)?;
                drop(file);
                let closed = observer.wait().await.map_err(error)?;
                let receipt = io
                    .open_directory_file_read_only(&directory, "catalog-rebind")
                    .map_err(error)?;
                let file = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                assert!(
                    ledger
                        .rebind_closed(closed, file.identity().map_err(error)?)
                        .is_err()
                );
                assert_eq!(ledger.class(), Some(DiskClass::Catalog));
                assert_eq!(disk.ordinary_used(), Capacity::new(10, 1));
                assert_eq!(disk.category_used(DiskClass::Catalog), 10);
                Ok(())
            }
        });
    }
    #[test]
    fn recovered_logical_extent_preserves_conservative_charge_and_claim_lineage() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(100);
            let (_, _, mut ledger) = object(
                &ctx,
                &io,
                &root,
                &disk,
                "recovered-extent",
                "recovered-extent.tmp",
            )
            .await?;
            // A witnessed truncation may leave two conservatively charged bytes.
            assert!(ledger.preclaim_owned_growth(&disk, 11, 1).is_err());
            assert!(ledger.preclaim_owned_growth(&disk, 8, 100).is_err());
            assert_eq!(disk.ordinary_used(), Capacity::new(10, 1));
            let cancelled = ledger.preclaim_owned_growth(&disk, 8, 7).map_err(error)?;
            assert_eq!((cancelled.start(), cancelled.end()), (8, 15));
            drop(cancelled);
            assert_eq!(disk.ordinary_used(), Capacity::new(10, 1));
            let first = ledger.preclaim_owned_growth(&disk, 8, 7).map_err(error)?;
            let following = first.preclaim_following(&disk, 11).map_err(error)?;
            assert_eq!((following.start(), following.end()), (15, 26));
            first.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            following.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            assert_eq!(ledger.charge(), Capacity::new(28, 1));
            assert_eq!(disk.ordinary_used(), Capacity::new(28, 1));
            // Drop/unknown custody cannot refund either the original excess or growth.
            drop(ledger);
            assert_eq!(disk.ordinary_used(), Capacity::new(28, 1));
            Ok(())
        });
    }
    #[test]
    fn charged_end_overflow_is_rejected_after_logical_extent_diverges() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(100);
            let (_, _, ledger) = object(
                &ctx,
                &io,
                &root,
                &disk,
                "charged-overflow",
                "charged-overflow.tmp",
            )
            .await?;
            let mut claim = ledger.preclaim_owned_growth(&disk, 0, 7).map_err(error)?;
            // Isolate arithmetic from enormous resource limits: logical end is 7.
            claim.anchor.extent = u64::MAX - 7;
            assert!(claim.prepare_more(&disk, 1).is_err());
            assert!(claim.preclaim_following(&disk, 1).is_err());
            drop(claim);
            assert_eq!(disk.ordinary_used(), Capacity::new(10, 1));
            Ok(())
        });
    }
    #[test]
    fn growth_observation_follows_reserve_failure_refusal_merge_and_drop() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(100);
            let (_, _, mut ledger) = object(
                &ctx,
                &io,
                &root,
                &disk,
                "growth-observation",
                "growth-observation.tmp",
            )
            .await?;
            let (_, _, mut foreign) = object(
                &ctx,
                &io,
                &root,
                &disk,
                "growth-foreign",
                "growth-foreign.tmp",
            )
            .await?;
            assert!(!ledger.file_identity().unwrap().has_growth_obligations());
            assert!(
                ledger
                    .preclaim_owned_growth(&disk, ledger.charge().bytes, 1000)
                    .is_err()
            );
            assert!(
                !ledger.file_identity().unwrap().has_growth_obligations(),
                "reservation rollback retires guard"
            );
            let first = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            let following = first.preclaim_following(&disk, 11).map_err(error)?;
            assert!(ledger.file_identity().unwrap().has_growth_obligations());
            let (first, _) = first.merge(&mut foreign).expect_err("foreign merge");
            assert!(ledger.file_identity().unwrap().has_growth_obligations());
            first.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            assert!(
                ledger.file_identity().unwrap().has_growth_obligations(),
                "following remains live"
            );
            following.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            assert!(!ledger.file_identity().unwrap().has_growth_obligations());
            let claim = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 5)
                .map_err(error)?;
            drop(claim);
            assert!(!ledger.file_identity().unwrap().has_growth_obligations());
            assert_eq!(ledger.charge(), Capacity::new(28, 1));
            Ok(())
        });
    }
    #[test]
    fn owned_following_claim_merges_without_new_admission_and_uncertainty_retains_capacity() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            eprintln!(
                "owned growth footprints: claim={}, physical={}, pending={}, bound={}",
                size_of::<OwnedGrowthClaim>(),
                size_of::<PhysicalDisk>(),
                size_of::<PendingPhysicalDisk>(),
                size_of::<BoundPendingPhysicalDisk>()
            );
            let disk = fixture_disk(40);
            let (_file, _directory, mut ledger) =
                object(&ctx, &io, &root, &disk, "owned-a", "owned-a.tmp").await?;
            let first = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            let next = first.preclaim_following(&disk, 9).map_err(error)?;
            assert_eq!(
                (first.start(), first.end(), next.start(), next.end()),
                (10, 17, 17, 26)
            );
            assert_eq!(disk.ordinary_used(), Capacity::new(26, 1));
            let held = disk.ordinary.try_reserve(Capacity::new(14, 0)).unwrap();
            assert!(matches!(
                disk.try_preclaim_object(DiskClass::Log, 1),
                Err(ReserveError::Exhausted)
            ));
            let native = ctx.memory().pool(Pool::Native);
            let native_pressure = native
                .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                .unwrap();
            first.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            next.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            drop(native_pressure);
            assert_eq!(ledger.charge(), Capacity::new(26, 1));
            assert_eq!(ledger.leases.growth_version, 2);
            drop(held);
            drop(ledger); // hypothetical short/unknown attempted write is not a refund
            assert_eq!(disk.ordinary_used(), Capacity::new(26, 1));
            assert_eq!(disk.category_used(DiskClass::Log), 26);
            Ok(())
        });
    }
    #[test]
    fn foreign_file_and_distinct_ledger_same_file_refuse_unchanged_owned_claim() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(100);
            let (file, _a, mut one) =
                object(&ctx, &io, &root, &disk, "owned-a", "owned-a.tmp").await?;
            let (_file, _b, mut two) =
                object(&ctx, &io, &root, &disk, "owned-b", "owned-b.tmp").await?;
            let claim = one
                .preclaim_owned_growth(&disk, one.charge().bytes, 7)
                .map_err(error)?;
            let before = disk.ordinary_used();
            let (claim, _) = claim.merge(&mut two).expect_err("foreign file");
            assert_eq!((claim.bytes(), claim.start()), (7, 10));
            assert_eq!(two.charge(), Capacity::new(10, 1));
            assert_eq!(disk.ordinary_used(), before);
            // Deliberately duplicate ledger fixture: exact FileIdentity alone is insufficient.
            let mut duplicate = disk
                .try_preclaim_object(DiskClass::Log, 10)
                .unwrap()
                .bind_file_identity(file.identity().map_err(error)?)
                .retain();
            let before = disk.ordinary_used();
            let (claim, _) = claim
                .merge(&mut duplicate)
                .expect_err("distinct ledger same file");
            assert_eq!(disk.ordinary_used(), before);
            assert_eq!(duplicate.charge(), Capacity::new(10, 1));
            claim.merge(&mut one).map_err(|(_, e)| error(e))?;
            assert_eq!(one.charge(), Capacity::new(17, 1));
            Ok(())
        });
    }
    #[test]
    fn cancelled_predecessor_cannot_be_substituted_by_same_size_same_version_growth() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(100);
            let (_file, _directory, mut ledger) =
                object(&ctx, &io, &root, &disk, "owned-a", "owned-a.tmp").await?;
            let cancelled = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            let next = cancelled.preclaim_following(&disk, 9).map_err(error)?;
            drop(cancelled); // crate-private never-attempted plan; refund only its7bytes
            assert_eq!(disk.ordinary_used(), Capacity::new(19, 1));
            let replacement = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            replacement.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            assert_eq!(ledger.charge(), Capacity::new(17, 1));
            assert_eq!(ledger.leases.growth_version, 1);
            let before = disk.ordinary_used();
            let (next, _) = next
                .merge(&mut ledger)
                .expect_err("exact cancelled predecessor nonce");
            assert_eq!(disk.ordinary_used(), before);
            assert_eq!((next.start(), next.bytes()), (17, 9));
            drop(next);
            assert_eq!(disk.ordinary_used(), Capacity::new(17, 1));
            Ok(())
        });
    }
    #[test]
    fn owned_extensions_are_fixed_cells_pressure_rollback_and_following_staleness() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(40);
            let (_file, _directory, mut ledger) =
                object(&ctx, &io, &root, &disk, "owned-a", "owned-a.tmp").await?;
            let mut first = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            let following = first.preclaim_following(&disk, 9).map_err(error)?;
            let before = disk.ordinary_used();
            assert!(matches!(
                first.preclaim_more(&disk, 15),
                Err(ReserveError::Exhausted)
            ));
            assert_eq!((first.bytes(), first.end()), (7, 17));
            assert_eq!(disk.ordinary_used(), before);
            assert_eq!(disk.category_used(DiskClass::Log), before.bytes);
            // Category acquisition succeeds, then full shared-total pressure
            // rejects; the intermediate category delta must roll back exactly.
            let total_pressure = disk.ordinary.try_reserve(Capacity::new(13, 0)).unwrap();
            let full = disk.ordinary_used();
            assert!(matches!(
                first.preclaim_more(&disk, 2),
                Err(ReserveError::Exhausted)
            ));
            assert_eq!(disk.ordinary_used(), full);
            assert_eq!(disk.category_used(DiskClass::Log), before.bytes);
            assert_eq!(first.bytes(), 7);
            drop(total_pressure);
            let foreign = fixture_disk(100);
            assert!(matches!(
                first.preclaim_more(&foreign, 1),
                Err(ReserveError::Impossible)
            ));
            assert!(matches!(
                first.preclaim_following(&foreign, 1),
                Err(ReserveError::Impossible)
            ));
            first.preclaim_more(&disk, 1).map_err(error)?;
            assert_eq!((first.bytes(), first.end()), (8, 18));
            first.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            let (following, _) = following
                .merge(&mut ledger)
                .expect_err("changed predecessor extent");
            assert_eq!((following.start(), following.bytes()), (17, 9));
            drop(following);
            assert_eq!(disk.ordinary_used(), Capacity::new(18, 1));
            Ok(())
        });
    }
    #[test]
    fn staged_growth_refunds_on_abort_and_commits_under_full_pressure() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(40);
            let (_file, _directory, mut ledger) =
                object(&ctx, &io, &root, &disk, "owned-stage", "owned-stage.tmp").await?;
            let mut claim = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            let before = disk.ordinary_used();
            let staged = claim.prepare_more(&disk, 9).map_err(error)?;
            assert_eq!(
                disk.ordinary_used(),
                Capacity::new(before.bytes + 9, before.items)
            );
            drop(staged); // another member plan refused, no accepted extent change
            assert_eq!((claim.bytes(), claim.start(), claim.end()), (7, 10, 17));
            assert_eq!(disk.ordinary_used(), before);
            assert_eq!(disk.category_used(DiskClass::Log), before.bytes);
            let staged = claim.prepare_more(&disk, 9).map_err(error)?;
            let held = disk.ordinary.try_reserve(Capacity::new(14, 0)).unwrap();
            let native = ctx.memory().pool(Pool::Native);
            let native_pressure = native
                .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                .unwrap();
            staged.commit();
            assert_eq!((claim.bytes(), claim.end()), (16, 26));
            claim.merge(&mut ledger).map_err(|(_, e)| error(e))?;
            assert_eq!(ledger.charge(), Capacity::new(26, 1));
            drop(native_pressure);
            drop(held);
            Ok(())
        });
    }
    #[test]
    fn owned_claims_retire_backings_even_when_budget_and_ledger_retire_first() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let backing = Budget::new(Capacity::new(16384, 128));
            let disk = super::retirement_tests::dynamic_disk(&backing);
            let (_file, _directory, ledger) =
                object(&ctx, &io, &root, &disk, "owned-a", "owned-a.tmp").await?;
            let claim = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            drop(ledger); // base10bytes are stranded while budgets live
            assert_eq!(disk.ordinary_used(), Capacity::new(17, 1));
            drop(disk);
            assert!(backing.used().bytes > 0); // pending claim still owns real references
            drop(claim); // unused7bytes refund, original counter dies with its stranded10
            assert_eq!(backing.used(), Capacity::ZERO);
            Ok(())
        });
    }
    #[test]
    fn borrowed_growth_invalidates_owned_anchor_and_identity_pressure_refunds_complete_plan() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, io, root, _, _| async move {
            let _slots = funded_slots(&ctx);
            let disk = fixture_disk(100);
            let (_file, _directory, mut ledger) =
                object(&ctx, &io, &root, &disk, "owned-a", "owned-a.tmp").await?;
            let claim = ledger
                .preclaim_owned_growth(&disk, ledger.charge().bytes, 7)
                .map_err(error)?;
            ledger.preclaim_growth(&disk, 1).unwrap().retain();
            let before = disk.ordinary_used();
            let (claim, _) = claim
                .merge(&mut ledger)
                .expect_err("borrowed growth changes extent/version");
            assert_eq!(disk.ordinary_used(), before);
            assert_eq!(ledger.charge(), Capacity::new(11, 1));
            assert_eq!(claim.bytes(), 7);
            drop(claim);
            let before = disk.ordinary_used();
            let native = ctx.memory().pool(Pool::Native);
            let pressure = native
                .try_reserve(Capacity::new(native.limit().bytes - native.used().bytes, 0))
                .unwrap();
            assert!(matches!(
                ledger.preclaim_owned_growth(&disk, ledger.charge().bytes, 7),
                Err(ReserveError::Exhausted)
            ));
            assert_eq!(disk.ordinary_used(), before);
            assert_eq!(disk.category_used(DiskClass::Log), 11);
            assert_eq!(ledger.leases.growth_version, 1);
            drop(pressure);
            let mut unresolved = disk
                .try_preclaim_object(DiskClass::Temporary, 10)
                .unwrap()
                .bind_file_identity(ledger.file_identity().unwrap().try_clone().map_err(error)?)
                .retain();
            let pending = unresolved
                .preclaim_owned_growth(&disk, unresolved.charge().bytes, 3)
                .map_err(error)?;
            unresolved
                .preclaim_destination(&disk, DiskClass::Log)
                .unwrap()
                .retain();
            let before = disk.ordinary_used();
            let (pending, _) = pending
                .merge(&mut unresolved)
                .expect_err("unresolved category transition");
            assert_eq!(disk.ordinary_used(), before);
            assert_eq!(pending.bytes(), 3);
            drop(pending);
            assert!(matches!(
                unresolved.preclaim_owned_growth(&disk, unresolved.charge().bytes, 3),
                Err(ReserveError::Impossible)
            ));
            Ok(())
        });
    }
    #[test]
    fn unbound_owner_and_nonce_or_version_exhaustion_refuse_without_side_effects() {
        let disk = fixture_disk(100);
        let mut ledger = disk
            .try_preclaim_object(DiskClass::Log, 10)
            .unwrap()
            .retain();
        assert!(matches!(
            ledger.preclaim_owned_growth(&disk, ledger.charge().bytes, 7),
            Err(ReserveError::Impossible)
        ));
        ledger.leases.growth_version = u64::MAX;
        assert!(matches!(
            ledger.preclaim_growth(&disk, 7),
            Err(ReserveError::Impossible)
        ));
        assert_eq!(disk.ordinary_used(), Capacity::new(10, 1));
        disk.next_nonce.store(u64::MAX, Ordering::Relaxed);
        assert!(matches!(
            disk.try_preclaim_object(DiskClass::Log, 7),
            Err(ReserveError::Impossible)
        ));
        assert_eq!(disk.ordinary_used(), Capacity::new(10, 1));
    }
}
