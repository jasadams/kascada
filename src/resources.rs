//! Bounded, nonblocking reservation primitives (KAS-7).
//!
//! Counters are shared resource accounting, never mutable partition state. Each
//! axis is bounded independently; transactions may transiently reserve capacity
//! and conservatively reject contention. Snapshots are not multi-axis atomic.
use std::array;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacity {
    pub bytes: u64,
    pub items: u64,
}
impl Capacity {
    pub const ZERO: Self = Self { bytes: 0, items: 0 };
    pub const fn new(bytes: u64, items: u64) -> Self {
        Self { bytes, items }
    }
    fn fits(self, limit: Self) -> bool {
        self.bytes <= limit.bytes && self.items <= limit.items
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Pool {
    Ingress,
    Native,
    Validation,
    Response,
    Producer,
    Coordinator,
    Catalog,
    Checkpoint,
}
impl Pool {
    pub const ALL: [Self; 8] = [
        Self::Ingress,
        Self::Native,
        Self::Validation,
        Self::Response,
        Self::Producer,
        Self::Coordinator,
        Self::Catalog,
        Self::Checkpoint,
    ];
    pub const fn index(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReserveError {
    Impossible,
    Exhausted,
    DuplicateBudget,
}
impl fmt::Display for ReserveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "resource reservation: {self:?}")
    }
}
impl std::error::Error for ReserveError {}

/// Cumulative refusal counters saturate rather than wrap. Refusals are recorded
/// at reservation/preflight boundaries, not by the pure `Budget::check` query.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RefusalSnapshot {
    pub impossible: u64,
    pub exhausted: u64,
    pub duplicate: u64,
}
/// Fixed-size independent-axis observation; neither current nor high-water is a
/// transactional multi-axis snapshot. High-water includes transient reservations
/// rolled back by a failed multi-budget plan, not only accepted operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetSnapshot {
    pub limit: Capacity,
    pub current: Capacity,
    pub high_water: Capacity,
    pub refusals: RefusalSnapshot,
}
pub(crate) fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        Some(n.saturating_add(1))
    });
}
#[derive(Debug)]
struct Counter {
    limit: Capacity,
    bytes: AtomicU64,
    items: AtomicU64,
    high_bytes: AtomicU64,
    high_items: AtomicU64,
    impossible: AtomicU64,
    exhausted: AtomicU64,
    duplicate: AtomicU64,
    _allocation: Option<Lease>,
}
/// A clonable handle to one quota; cloning does not multiply its capacity.
#[derive(Clone, Debug)]
pub struct Budget(Option<Arc<Counter>>);
impl Budget {
    pub fn new(limit: Capacity) -> Self {
        Self(Some(Arc::new(Counter {
            limit,
            bytes: AtomicU64::new(0),
            items: AtomicU64::new(0),
            high_bytes: AtomicU64::new(0),
            high_items: AtomicU64::new(0),
            impossible: AtomicU64::new(0),
            exhausted: AtomicU64::new(0),
            duplicate: AtomicU64::new(0),
            _allocation: None,
        })))
    }
    /// Dynamic quota backing remains charged until every lease/handle retires.
    pub fn try_new(backing: &Budget, limit: Capacity) -> Result<Self, ReserveError> {
        let bytes = std::mem::size_of::<Counter>()
            + 2 * std::mem::size_of::<usize>()
            + std::mem::align_of::<Counter>();
        let allocation = backing.try_reserve(Capacity::new(bytes as u64, 1))?;
        Ok(Self(Some(Arc::new(Counter {
            limit,
            bytes: AtomicU64::new(0),
            items: AtomicU64::new(0),
            high_bytes: AtomicU64::new(0),
            high_items: AtomicU64::new(0),
            impossible: AtomicU64::new(0),
            exhausted: AtomicU64::new(0),
            duplicate: AtomicU64::new(0),
            _allocation: Some(allocation),
        }))))
    }
    fn counter(&self) -> &Arc<Counter> {
        self.0.as_ref().expect("live quota handle")
    }
    pub fn limit(&self) -> Capacity {
        self.counter().limit
    }
    pub fn used(&self) -> Capacity {
        Capacity::new(
            self.counter().bytes.load(Ordering::Relaxed),
            self.counter().items.load(Ordering::Relaxed),
        )
    }
    pub fn snapshot(&self) -> BudgetSnapshot {
        let c = self.counter();
        BudgetSnapshot {
            limit: c.limit,
            current: self.used(),
            high_water: Capacity::new(
                c.high_bytes.load(Ordering::Relaxed),
                c.high_items.load(Ordering::Relaxed),
            ),
            refusals: RefusalSnapshot {
                impossible: c.impossible.load(Ordering::Relaxed),
                exhausted: c.exhausted.load(Ordering::Relaxed),
                duplicate: c.duplicate.load(Ordering::Relaxed),
            },
        }
    }
    fn refused(&self, error: ReserveError) -> ReserveError {
        let c = self.counter();
        increment(match error {
            ReserveError::Impossible => &c.impossible,
            ReserveError::Exhausted => &c.exhausted,
            ReserveError::DuplicateBudget => &c.duplicate,
        });
        error
    }
    pub fn same_budget(&self, other: &Self) -> bool {
        Arc::ptr_eq(self.counter(), other.counter())
    }
    pub fn check(&self, charge: Capacity) -> Result<(), ReserveError> {
        if charge.fits(self.limit()) {
            Ok(())
        } else {
            Err(ReserveError::Impossible)
        }
    }
    pub fn try_reserve(&self, charge: Capacity) -> Result<Lease, ReserveError> {
        self.check(charge).map_err(|e| self.refused(e))?;
        // Subtraction before addition avoids overflow even at u64::MAX limits.
        take(
            &self.counter().items,
            charge.items,
            self.counter().limit.items,
            &self.counter().high_items,
        )
        .map_err(|e| self.refused(e))?;
        if let Err(e) = take(
            &self.counter().bytes,
            charge.bytes,
            self.counter().limit.bytes,
            &self.counter().high_bytes,
        ) {
            self.counter()
                .items
                .fetch_sub(charge.items, Ordering::Relaxed);
            return Err(self.refused(e));
        }
        Ok(Lease {
            budget: self.clone(),
            charge,
        })
    }
}
impl Drop for Budget {
    fn drop(&mut self) {
        // Retire the Arc allocation before refunding its retained backing lease.
        if let Some(counter) = self.0.take().and_then(Arc::into_inner) {
            drop(counter);
        }
    }
}
fn take(
    counter: &AtomicU64,
    amount: u64,
    limit: u64,
    high: &AtomicU64,
) -> Result<(), ReserveError> {
    counter
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            if used <= limit - amount {
                Some(used + amount)
            } else {
                None
            }
        })
        .map(|previous| {
            high.fetch_max(previous + amount, Ordering::Relaxed);
        })
        .map_err(|_| ReserveError::Exhausted)
}

/// Linear reservation: move it with the operation; drop only at its real terminal boundary.
/// ```compile_fail
/// use kascada::resources::{Budget, Capacity};
/// let lease = Budget::new(Capacity::new(4, 1)).try_reserve(Capacity::new(4, 1)).unwrap();
/// let another = lease.clone();
/// ```
#[derive(Debug)]
pub struct Lease {
    budget: Budget,
    charge: Capacity,
}
impl Lease {
    pub fn charge(&self) -> Capacity {
        self.charge
    }
    pub(crate) fn budget(&self) -> &Budget {
        &self.budget
    }
    /// Abandon a physical accounting obligation without refunding its counter.
    /// Only the local charge is cleared; normal destruction releases the Budget
    /// reference so its volatile backing can retire when no real handles remain.
    pub(crate) fn forfeit(mut self) {
        self.charge = Capacity::ZERO;
    }
    /// Consolidate already-held credit without reserving or refunding either
    /// quota. Failure returns the unchanged donor and leaves both charges intact.
    pub(crate) fn try_merge(&mut self, mut donor: Lease) -> Result<(), Lease> {
        if !self.budget.same_budget(&donor.budget) {
            return Err(donor);
        }
        let Some(bytes) = self.charge.bytes.checked_add(donor.charge.bytes) else {
            return Err(donor);
        };
        let Some(items) = self.charge.items.checked_add(donor.charge.items) else {
            return Err(donor);
        };
        self.charge = Capacity::new(bytes, items);
        donor.charge = Capacity::ZERO;
        Ok(())
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.budget
            .counter()
            .bytes
            .fetch_sub(self.charge.bytes, Ordering::Relaxed);
        self.budget
            .counter()
            .items
            .fetch_sub(self.charge.items, Ordering::Relaxed);
    }
}

/// Fixed-size, bounded transaction; complete preflight, ordered acquisition and rollback.
/// Aliased quotas are rejected (rather than silently double-counting a plan).
pub struct Reservation<const N: usize> {
    leases: [Lease; N],
}
impl<const N: usize> Reservation<N> {
    fn check_plan(plan: &[(&Budget, Capacity); N]) -> Result<(), ReserveError> {
        for (i, (budget, charge)) in plan.iter().enumerate() {
            budget.check(*charge).map_err(|e| budget.refused(e))?;
            if plan[..i]
                .iter()
                .any(|(previous, _)| budget.same_budget(previous))
            {
                return Err(budget.refused(ReserveError::DuplicateBudget));
            }
        }
        Ok(())
    }
    pub fn try_acquire(plan: [(&Budget, Capacity); N]) -> Result<Self, ReserveError> {
        Self::check_plan(&plan)?;
        let mut acquired: [Option<Lease>; N] = array::from_fn(|_| None);
        for (i, (budget, charge)) in plan.into_iter().enumerate() {
            acquired[i] = Some(budget.try_reserve(charge)?);
        }
        Ok(Self {
            leases: acquired.map(|lease| lease.expect("complete reservation")),
        })
    }
    /// Consume a fixed physical reservation without refunding any counter.
    pub(crate) fn forfeit(self) {
        for lease in self.leases {
            lease.forfeit();
        }
    }
    pub fn charges(&self) -> [Capacity; N] {
        array::from_fn(|i| self.leases[i].charge())
    }
}

/// Partition quota first, then the complete broker-wide execution/completion plan.
/// Nothing irreversible may start before this returns successfully. This contains
/// no waiting tasks; callers retry only under their separately bounded lifecycle.
pub struct Admission<const N: usize> {
    _local: Lease,
    _terminal: Reservation<N>,
}
impl<const N: usize> Admission<N> {
    pub fn try_acquire(
        partition: &Budget,
        local: Capacity,
        plan: [(&Budget, Capacity); N],
    ) -> Result<Self, ReserveError> {
        partition.check(local).map_err(|e| partition.refused(e))?;
        Reservation::check_plan(&plan)?;
        for (budget, charge) in &plan {
            budget.check(*charge)?;
            if partition.same_budget(budget) {
                return Err(ReserveError::DuplicateBudget);
            }
        }
        let local = partition.try_reserve(local)?;
        let terminal = Reservation::try_acquire(plan)?;
        Ok(Self {
            _local: local,
            _terminal: terminal,
        })
    }
}

/// The eight broker-wide memory/state quotas, constructed only from validated config.
pub struct MemoryBudgets {
    pools: [Budget; 8],
}
impl MemoryBudgets {
    pub fn new(config: &crate::config::ValidatedConfig) -> Self {
        Self {
            pools: array::from_fn(|i| Budget::new(config.pool_capacity(Pool::ALL[i]))),
        }
    }
    pub fn pool(&self, pool: Pool) -> &Budget {
        &self.pools[pool.index()]
    }
}

/// Independent global object/task dimensions, in addition to memory-pool credit.
/// A caller acquires the relevant counts in its fixed completion plan; holding a
/// byte lease alone is not permission to create unbounded tasks or references.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Count {
    Connections,
    Requests,
    Topics,
    Partitions,
    Operations,
    ValidationJobs,
    FileJobs,
    SyncJobs,
    CachedFiles,
    FileDescriptors,
    Producers,
    Groups,
    Members,
    Offsets,
    FetchSessions,
    FetchWaits,
    TopicIdentities,
    LifecycleIntents,
    Epochs,
    CatalogViews,
    CatalogCommands,
    SnapshotJobs,
    Transactions,
    TransactionMembers,
}
impl Count {
    pub const ALL: [Self; 24] = [
        Self::Connections,
        Self::Requests,
        Self::Topics,
        Self::Partitions,
        Self::Operations,
        Self::ValidationJobs,
        Self::FileJobs,
        Self::SyncJobs,
        Self::CachedFiles,
        Self::FileDescriptors,
        Self::Producers,
        Self::Groups,
        Self::Members,
        Self::Offsets,
        Self::FetchSessions,
        Self::FetchWaits,
        Self::TopicIdentities,
        Self::LifecycleIntents,
        Self::Epochs,
        Self::CatalogViews,
        Self::CatalogCommands,
        Self::SnapshotJobs,
        Self::Transactions,
        Self::TransactionMembers,
    ];
    pub const fn index(self) -> usize {
        self as usize
    }
}
pub struct CountBudgets {
    budgets: [Budget; 24],
}
impl CountBudgets {
    pub fn new(config: &crate::config::ValidatedConfig) -> Self {
        let l = &config.raw().limits;
        let maxima = [
            l.connections,
            l.requests,
            l.topics,
            l.partitions,
            l.operations,
            l.validation_jobs,
            l.file_jobs,
            config.raw().shards * l.sync_jobs_per_shard,
            l.cached_file_handles,
            l.file_descriptors,
            l.producers,
            l.groups,
            l.members,
            l.offsets,
            l.fetch_sessions,
            l.fetch_waits,
            l.retained_topic_identities,
            l.lifecycle_intents,
            l.epochs,
            l.catalog_views,
            l.catalog_commands,
            l.snapshot_jobs,
            l.transactions,
            l.transaction_members,
        ];
        Self {
            budgets: array::from_fn(|i| Budget::new(Capacity::new(0, maxima[i]))),
        }
    }
    pub fn budget(&self, count: Count) -> &Budget {
        &self.budgets[count.index()]
    }
}

#[cfg(test)]
mod observation_tests {
    use super::*;
    #[test]
    fn merging_linear_leases_preserves_accounting_and_returns_foreign_donor() {
        let budget = Budget::new(Capacity::new(100, 10));
        let foreign = Budget::new(Capacity::new(100, 10));
        let mut owner = budget.try_reserve(Capacity::new(20, 2)).unwrap();
        let donor = foreign.try_reserve(Capacity::new(30, 3)).unwrap();
        let returned = owner.try_merge(donor).unwrap_err();
        assert_eq!(owner.charge(), Capacity::new(20, 2));
        assert_eq!(returned.charge(), Capacity::new(30, 3));
        assert_eq!(budget.used(), Capacity::new(20, 2));
        assert_eq!(foreign.used(), Capacity::new(30, 3));
        drop(returned);
        assert_eq!(foreign.used(), Capacity::ZERO);
        let donor = budget.try_reserve(Capacity::new(30, 3)).unwrap();
        let before = budget.used();
        owner.try_merge(donor).unwrap();
        assert_eq!(owner.charge(), before);
        assert_eq!(budget.used(), before);
        drop(owner);
        assert_eq!(budget.used(), Capacity::ZERO);
    }
    #[test]
    fn forfeiture_strands_live_capacity_but_releases_dynamic_budget_backing() {
        let native = Budget::new(Capacity::new(4096, 8));
        let disk = Budget::try_new(&native, Capacity::new(100, 10)).unwrap();
        let weak = Arc::downgrade(disk.0.as_ref().unwrap());
        let layout = native.used();
        assert!(layout.bytes > 0);
        let stranded = disk.try_reserve(Capacity::new(7, 1)).unwrap();
        let ordinary = disk.try_reserve(Capacity::new(11, 2)).unwrap();
        stranded.forfeit();
        assert_eq!(disk.used(), Capacity::new(18, 3));
        assert_eq!(weak.strong_count(), 2); // real budget plus ordinary lease
        drop(ordinary);
        assert_eq!(disk.used(), Capacity::new(7, 1));
        assert_eq!(weak.strong_count(), 1);
        assert_eq!(native.used(), layout);
        drop(disk);
        assert!(weak.upgrade().is_none());
        drop(weak); // test-only observer retires the actual Arc control block
        assert_eq!(native.used(), Capacity::ZERO);
    }
    #[test]
    fn fixed_reservation_forfeiture_preserves_all_counters_and_retires_backings() {
        let native = Budget::new(Capacity::new(4096, 8));
        let bytes = Budget::try_new(&native, Capacity::new(100, 0)).unwrap();
        let items = Budget::try_new(&native, Capacity::new(0, 10)).unwrap();
        let weak_bytes = Arc::downgrade(bytes.0.as_ref().unwrap());
        let weak_items = Arc::downgrade(items.0.as_ref().unwrap());
        let reservation = Reservation::try_acquire([
            (&bytes, Capacity::new(23, 0)),
            (&items, Capacity::new(0, 3)),
        ])
        .unwrap();
        reservation.forfeit();
        assert_eq!(bytes.used(), Capacity::new(23, 0));
        assert_eq!(items.used(), Capacity::new(0, 3));
        assert_eq!(
            (weak_bytes.strong_count(), weak_items.strong_count()),
            (1, 1)
        );
        drop(bytes);
        drop(items);
        assert!(weak_bytes.upgrade().is_none() && weak_items.upgrade().is_none());
        drop((weak_bytes, weak_items));
        assert_eq!(native.used(), Capacity::ZERO);
    }
    #[test]
    fn cumulative_observation_counter_saturates_without_wrapping() {
        let counter = AtomicU64::new(u64::MAX - 1);
        increment(&counter);
        increment(&counter);
        assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
    }
}
