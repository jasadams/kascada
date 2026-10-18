//! Identity-bound owner and speculative header planning. No append/commit exists
//! here: durable preparation and the ordered engine activate in subsequent slices.
use super::root::{RootInode, RootLease};
use crate::{
    buffer::SharedBuffer,
    codec::{envelope::StorageIdentity, native::NativeMode},
    cpu::{CpuFailure, CpuReceipt, CpuWork, ValidatedNative},
    identity::{AssignmentGeneration, ConfigVersion, LeaderEpoch},
    resources::{Admission, Capacity, Count, Lease, Pool, ReserveError},
    routing::{Binding, StorageClaim},
    runtime::ShardContext,
    shared::LeasedArc,
};
use std::{
    fmt,
    mem::size_of,
    ops::Range,
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TopicLimits {
    pub native_bytes: usize,
    pub expanded_bytes: usize,
    pub records: u32,
}
/// Supplied authority view, not an allocator or evidence of a catalog commit.
/// L3 constructs this only after validating durable catalog/root identities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthorityLifecycle {
    Preparing,
    Active,
}
#[derive(Clone, Copy, Debug)]
pub struct AuthorityInput {
    expected_root: RootInode,
    identity: StorageIdentity,
    assignment: AssignmentGeneration,
    config: ConfigVersion,
    epoch: LeaderEpoch,
    revision: u64,
    broker_incarnation: u64,
    operation: [u8; 16],
    lifecycle: AuthorityLifecycle,
}
impl AuthorityInput {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        expected_root: RootInode,
        identity: StorageIdentity,
        assignment: AssignmentGeneration,
        config: ConfigVersion,
        epoch: LeaderEpoch,
        revision: u64,
        broker_incarnation: u64,
        operation: [u8; 16],
        lifecycle: AuthorityLifecycle,
    ) -> Result<Self, StorageError> {
        if revision == 0 || broker_incarnation == 0 || operation == [0; 16] {
            return Err(StorageError::Identity);
        }
        Ok(Self {
            expected_root,
            identity,
            assignment,
            config,
            epoch,
            revision,
            broker_incarnation,
            operation,
            lifecycle,
        })
    }
    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }
    pub fn broker_incarnation(&self) -> u64 {
        self.broker_incarnation
    }
    pub fn operation(&self) -> [u8; 16] {
        self.operation
    }
    pub fn lifecycle(&self) -> AuthorityLifecycle {
        self.lifecycle
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Nonserving,
    Offline,
    Closing,
}
#[derive(Debug)]
pub enum StorageError {
    Identity,
    Owner,
    Config,
    Closed,
    UnknownProducer,
    Scope,
    Cpu(CpuFailure),
    Pressure(ReserveError),
}
impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "partition ownership: {self:?}")
    }
}
impl std::error::Error for StorageError {}
struct ScopeBacking {
    root: RootLease,
    route: StorageClaim,
    authority: AuthorityInput,
    limits: TopicLimits,
    closed: AtomicBool,
    role: OnceLock<crate::catalog::PartitionRole>,
}
/// Opaque immutable source scope. It pins the unique routing claim and storage
/// root through CPU execution, abandoned interest and retained proof retirement.
pub struct AdmissionScope {
    backing: LeasedArc<ScopeBacking>,
    operation: Option<AcceptedOperation>,
}
enum AcceptedOperation {
    Unique(Admission<2>),
    Replay {
        state: Box<ReplayAdmission>,
        _credit: Lease,
    },
}
struct ReplayAdmission {
    root: LeasedArc<Admission<2>>,
    _bytes: Option<Admission<1>>,
}
impl ReplayAdmission {
    fn layout_charge() -> Capacity {
        Capacity::new(
            (size_of::<Self>() + size_of::<Box<Self>>() + size_of::<Lease>()) as u64,
            1,
        )
    }
    fn prepare(
        ctx: &ShardContext,
        root: LeasedArc<Admission<2>>,
        bytes: Option<Admission<1>>,
    ) -> Result<AcceptedOperation, ReserveError> {
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Self::layout_charge())?;
        let layout = std::alloc::Layout::new::<Self>();
        // SAFETY: the exact nonzero backing and its external owner are precharged.
        let pointer = unsafe { std::alloc::alloc(layout) }.cast::<Self>();
        if pointer.is_null() {
            return Err(ReserveError::Exhausted);
        }
        // SAFETY: uniquely owned aligned backing is initialized exactly once;
        // the box drops/deallocates before the following external layout credit.
        let state = unsafe {
            pointer.write(Self {
                root,
                _bytes: bytes,
            });
            Box::from_raw(pointer)
        };
        Ok(AcceptedOperation::Replay {
            state,
            _credit: credit,
        })
    }
}
impl AdmissionScope {
    fn work_bytes(ctx: &ShardContext, length: usize) -> Result<u64, ReserveError> {
        (length as u64)
            .checked_add(size_of::<crate::cpu::AssignedNative>() as u64)
            .and_then(|n| n.checked_add(size_of::<AdmissionScope>() as u64))
            .and_then(|n| n.checked_add(ctx.config().raw().limits.terminal_reserve_bytes))
            .ok_or(ReserveError::Impossible)
    }
    pub(crate) fn is_replay(&self) -> bool {
        matches!(self.operation, Some(AcceptedOperation::Replay { .. }))
    }
    fn into_replay(mut self, ctx: &ShardContext) -> Result<Self, ReserveError> {
        let Some(AcceptedOperation::Unique(admission)) = self.operation.take() else {
            return Err(ReserveError::Impossible);
        };
        let root = LeasedArc::try_new(ctx.memory().pool(Pool::Checkpoint), admission)
            .map_err(|(_, error)| error)?;
        self.operation = Some(ReplayAdmission::prepare(ctx, root, None)?);
        Ok(self)
    }
    /// Read-only subwork shares one accepted recovery operation, while every
    /// retained proof still carries its complete partition-first byte admission.
    pub(crate) fn for_replay_work(
        &self,
        ctx: &ShardContext,
        length: usize,
    ) -> Result<Self, ReserveError> {
        let Some(AcceptedOperation::Replay { state, .. }) = self.operation.as_ref() else {
            return Err(ReserveError::Impossible);
        };
        let bytes = Self::work_bytes(ctx, length)?
            .checked_add(ReplayAdmission::layout_charge().bytes)
            .ok_or(ReserveError::Impossible)?;
        let credit = Admission::try_acquire(
            self.backing.get().route.budget(),
            Capacity::new(bytes, 0),
            [(ctx.memory().pool(Pool::Native), Capacity::new(bytes, 1))],
        )?;
        Ok(Self {
            backing: self.backing.try_clone()?,
            operation: Some(ReplayAdmission::prepare(
                ctx,
                state.root.try_clone()?,
                Some(credit),
            )?),
        })
    }
    pub(crate) fn for_work(&self, ctx: &ShardContext, length: usize) -> Result<Self, ReserveError> {
        if self.is_replay() {
            return Err(ReserveError::Impossible);
        }
        let bytes = Self::work_bytes(ctx, length)?;
        let operation = Admission::try_acquire(
            self.backing.get().route.budget(),
            Capacity::new(bytes, 1),
            [
                (ctx.memory().pool(Pool::Native), Capacity::new(bytes, 1)),
                (ctx.counts().budget(Count::Operations), Capacity::new(0, 1)),
            ],
        )?;
        Ok(Self {
            backing: self.backing.try_clone()?,
            operation: Some(AcceptedOperation::Unique(operation)),
        })
    }
    fn verify(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        ctx.validate(&self.backing.get().route.binding().owner)
            .map_err(|_| CpuFailure::StaleOwner)?;
        self.verify_accepted(ctx)
    }
    fn verify_accepted(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        let scope = self.backing.get();
        ctx.validate_assignment(&scope.route.binding().owner)
            .map_err(|_| CpuFailure::StaleOwner)?;
        scope
            .root
            .validate(ctx)
            .map_err(|_| CpuFailure::StaleOwner)?;
        if scope.closed.load(Ordering::Acquire) || !scope.route.is_active() {
            return Err(CpuFailure::Closed);
        }
        Ok(())
    }
    pub(crate) fn validate(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        if self.operation.is_none() {
            return Err(CpuFailure::InvalidInput);
        }
        self.verify(ctx)
    }
    /// Only for an already accepted, fully funded operation. Closing may drain;
    /// fencing or retiring the exact route/root still invalidates publication.
    pub(crate) fn validate_accepted(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        if self.operation.is_none() {
            return Err(CpuFailure::InvalidInput);
        }
        self.verify_accepted(ctx)
    }
    pub(crate) fn identity(&self) -> StorageIdentity {
        self.backing.get().authority.identity
    }
    pub(crate) fn epoch(&self) -> i32 {
        self.backing.get().route.binding().epoch.get()
    }
    pub(crate) fn authority(&self) -> AuthorityInput {
        self.backing.get().authority
    }
    pub(crate) fn config(&self) -> u64 {
        self.backing.get().route.binding().config.get()
    }
    #[cfg(test)]
    pub(crate) fn diagnostic_binding(&self) -> &Binding {
        self.backing.get().route.binding()
    }
    pub(crate) fn root_inode(&self) -> RootInode {
        self.backing.get().root.identity()
    }
    pub(crate) fn same(&self, other: &Self) -> bool {
        std::ptr::eq(self.backing.get(), other.backing.get())
    }
    pub(crate) fn fence_handle(&self, ctx: &ShardContext) -> Result<(), StorageError> {
        let scope = self.backing.get();
        ctx.validate_assignment(&scope.route.binding().owner)
            .map_err(|_| StorageError::Owner)?;
        scope.closed.store(true, Ordering::Release);
        Ok(())
    }
    pub(crate) fn verify_handle(&self, ctx: &ShardContext) -> Result<(), StorageError> {
        self.verify(ctx).map_err(StorageError::Cpu)
    }
    pub(crate) fn role(&self) -> Result<Option<(u32, u32)>, StorageError> {
        let role = self.backing.get().role.get().ok_or(StorageError::Scope)?;
        role.check(self.identity(), self.authority().broker_incarnation())
            .map_err(|_| StorageError::Scope)
    }
    fn install_role(&self, role: crate::catalog::PartitionRole) -> Result<(), StorageError> {
        role.check(self.identity(), self.authority().broker_incarnation())
            .map_err(|_| StorageError::Scope)?;
        match self.backing.get().role.set(role) {
            Ok(()) => Ok(()),
            Err(role)
                if self
                    .backing
                    .get()
                    .role
                    .get()
                    .is_some_and(|old| old.same(&role)) =>
            {
                Ok(())
            }
            Err(_) => Err(StorageError::Scope),
        }
    }
    pub(crate) fn check_native_qualification(
        &self,
        ctx: &ShardContext,
        proof: &ValidatedNative,
    ) -> Result<(), StorageError> {
        self.verify_handle(ctx)?;
        proof.check(ctx).map_err(StorageError::Cpu)?;
        if self.role()?.is_none() || !proof.scope().is_some_and(|s| self.same(s)) {
            return Err(StorageError::Scope);
        }
        Ok(())
    }
    pub(crate) fn check_native(
        &self,
        ctx: &ShardContext,
        proof: &ValidatedNative,
        request: &Binding,
    ) -> Result<(), StorageError> {
        self.verify_handle(ctx)?;
        if self.role()?.is_some() != proof.coordinator().is_some() {
            return Err(StorageError::Scope);
        }
        proof.check(ctx).map_err(StorageError::Cpu)?;
        let binding = self.backing.get().route.binding();
        if ctx.validate(&request.owner).is_err()
            || request.partition != binding.partition
            || request.assignment != binding.assignment
            || request.config != binding.config
            || request.epoch != binding.epoch
            || !proof.scope().is_some_and(|scope| self.same(scope))
        {
            return Err(StorageError::Scope);
        }
        Ok(())
    }
    pub(crate) fn handle_clone(&self) -> Result<Self, ReserveError> {
        Ok(Self {
            backing: self.backing.try_clone()?,
            operation: None,
        })
    }
    #[allow(clippy::result_large_err)]
    pub(crate) fn validate_native(
        &self,
        ctx: &ShardContext,
        input: SharedBuffer,
        range: Range<usize>,
    ) -> Result<CpuReceipt, (SharedBuffer, Range<usize>, StorageError)> {
        if let Err(error) = self.verify(ctx) {
            return Err((input, range, StorageError::Cpu(error)));
        }
        if range.start > range.end
            || range.end > input.capacity()
            || range.end - range.start > self.backing.get().limits.native_bytes
        {
            return Err((input, range, StorageError::Config));
        }
        let scope = match self.for_work(ctx, range.end - range.start) {
            Ok(scope) => scope,
            Err(error) => return Err((input, range, StorageError::Pressure(error))),
        };
        match ctx.cpu().submit(
            ctx,
            CpuWork::ValidateNative {
                input,
                range,
                mode: NativeMode::Producer,
                scope: Some(scope),
            },
        ) {
            Ok(receipt) => Ok(receipt),
            Err((CpuWork::ValidateNative { input, range, .. }, error)) => {
                Err((input, range, StorageError::Cpu(error)))
            }
            Err(_) => unreachable!("original validation work returned"),
        }
    }
    pub(crate) fn limits(&self) -> crate::codec::native::NativeLimits {
        let l = self.backing.get().limits;
        crate::codec::native::NativeLimits {
            native_bytes: l.native_bytes,
            expanded_bytes: l.expanded_bytes,
            records: l.records,
        }
    }
}
/// One non-migrating mutable owner per existing routing claim. Authority inputs
/// are supplied, never allocated here, and convey no catalog durability or Serving.
pub struct PartitionOwner {
    ctx: ShardContext,
    scope: AdmissionScope,
    phase: Phase,
    _representation: Lease,
}
impl PartitionOwner {
    /// Borrowed identity matcher only. No new operation or lifetime reservation;
    /// callers independently validate owner and their accepted funded work.
    pub(crate) fn validation_scope(&self) -> &AdmissionScope {
        &self.scope
    }
    pub(crate) fn handle_scope(&self) -> Result<AdmissionScope, StorageError> {
        self.verify_storage()?;
        self.scope.handle_clone().map_err(StorageError::Pressure)
    }
    pub(crate) fn operations_budget(&self) -> &crate::resources::Budget {
        self.scope.backing.get().route.budget()
    }
    pub(crate) fn check_native(
        &self,
        proof: &ValidatedNative,
        request: &Binding,
    ) -> Result<(), StorageError> {
        self.verify_storage()?;
        self.scope.check_native(&self.ctx, proof, request)
    }
    pub(crate) fn context(&self) -> &ShardContext {
        &self.ctx
    }
    pub(crate) fn root(&self) -> &RootLease {
        &self.scope.backing.get().root
    }
    pub(crate) fn admit_storage(&self, bytes: usize) -> Result<AdmissionScope, StorageError> {
        if self.phase != Phase::Nonserving {
            return Err(StorageError::Closed);
        }
        self.scope.verify(&self.ctx).map_err(StorageError::Cpu)?;
        self.scope
            .for_work(&self.ctx, bytes)
            .map_err(StorageError::Pressure)
    }
    pub(crate) fn admit_replay(&self) -> Result<AdmissionScope, StorageError> {
        self.admit_storage(0)?
            .into_replay(&self.ctx)
            .map_err(StorageError::Pressure)
    }
    pub(crate) fn verify_storage(&self) -> Result<(), StorageError> {
        if self.phase != Phase::Nonserving {
            return Err(StorageError::Closed);
        }
        self.scope.verify(&self.ctx).map_err(StorageError::Cpu)
    }
    pub(crate) fn verify_storage_accepted(&self) -> Result<(), StorageError> {
        if self.phase != Phase::Nonserving {
            return Err(StorageError::Closed);
        }
        self.scope
            .verify_accepted(&self.ctx)
            .map_err(StorageError::Cpu)
    }
    pub fn bind(
        ctx: &ShardContext,
        root: RootLease,
        route: StorageClaim,
        authority: AuthorityInput,
        limits: TopicLimits,
    ) -> Result<Self, StorageError> {
        ctx.validate(&route.binding().owner)
            .map_err(|_| StorageError::Owner)?;
        root.validate(ctx).map_err(|_| StorageError::Owner)?;
        if authority.expected_root != root.identity()
            || authority.identity.partition != route.binding().partition
            || authority.assignment != route.binding().assignment
            || authority.config != route.binding().config
            || authority.epoch != route.binding().epoch
        {
            return Err(StorageError::Identity);
        }
        let profile = &ctx.config().raw().limits;
        if limits.native_bytes == 0
            || limits.expanded_bytes == 0
            || limits.records == 0
            || limits.native_bytes > profile.native_batch_bytes as usize
            || limits.expanded_bytes > profile.expanded_batch_bytes as usize
            || limits.records > profile.records_per_batch as u32
        {
            return Err(StorageError::Config);
        }
        let representation = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Self::representation_charge())
            .map_err(StorageError::Pressure)?;
        let backing = LeasedArc::try_new(
            ctx.memory().pool(Pool::Native),
            ScopeBacking {
                root,
                route,
                authority,
                limits,
                closed: AtomicBool::new(false),
                role: OnceLock::new(),
            },
        )
        .map_err(|(_, e)| StorageError::Pressure(e))?;
        Ok(Self {
            ctx: ctx.clone(),
            scope: AdmissionScope {
                backing,
                operation: None,
            },
            phase: Phase::Nonserving,
            _representation: representation,
        })
    }
    pub(crate) fn coordinator_role(&self) -> Result<Option<(u32, u32)>, StorageError> {
        self.scope.role()
    }
    pub(crate) fn install_catalog_role(
        &self,
        receipt: &crate::catalog::CommittedCreation,
    ) -> Result<(), StorageError> {
        let role =
            crate::catalog::PartitionRole::from_creation(receipt, &self.ctx).map_err(|error| {
                match error {
                    crate::catalog::CatalogError::Pressure(error) => StorageError::Pressure(error),
                    _ => StorageError::Scope,
                }
            })?;
        self.scope.install_role(role)
    }
    #[cfg(test)]
    pub(crate) fn install_fixture_role(
        &self,
        internal: bool,
        buckets: u32,
    ) -> Result<(), StorageError> {
        self.scope.install_role(
            crate::catalog::PartitionRole::fixture(self, internal, buckets).map_err(|error| {
                match error {
                    crate::catalog::CatalogError::Pressure(error) => StorageError::Pressure(error),
                    _ => StorageError::Scope,
                }
            })?,
        )
    }
    #[cfg(test)]
    pub(crate) fn ensure_fixture_role(&self) -> Result<(), StorageError> {
        if self.scope.backing.get().role.get().is_none() {
            self.install_fixture_role(false, 1)?;
        }
        Ok(())
    }
    pub fn identity(&self) -> StorageIdentity {
        self.scope.backing.get().authority.identity
    }
    pub fn binding(&self) -> &Binding {
        self.scope.backing.get().route.binding()
    }
    pub fn authority_revision(&self) -> u64 {
        self.scope.backing.get().authority.revision
    }
    pub fn authority(&self) -> AuthorityInput {
        self.scope.backing.get().authority
    }
    pub fn phase(&self) -> Phase {
        self.phase
    }
    pub fn fence(&mut self) {
        self.phase = Phase::Offline;
        self.scope
            .backing
            .get()
            .closed
            .store(true, Ordering::Release);
    }
    #[allow(clippy::result_large_err)]
    pub fn validate_native(
        &self,
        input: SharedBuffer,
        range: Range<usize>,
    ) -> Result<CpuReceipt, (SharedBuffer, Range<usize>, StorageError)> {
        self.scope.validate_native(&self.ctx, input, range)
    }

    /// Pure speculative assignment, not write admission. The full disk/group plan
    /// and prepared-root gate belong to the next engine slices. Unknown producer
    /// IDs are rejected; seeded producer reducers are separately qualified here.
    #[allow(clippy::result_large_err)]
    pub fn plan_assignment(
        &self,
        proof: ValidatedNative,
        request: &Binding,
        base_offset: i64,
    ) -> Result<CpuReceipt, (ValidatedNative, StorageError)> {
        if let Err(error) = self.scope.verify(&self.ctx) {
            return Err((proof, StorageError::Cpu(error)));
        }
        let binding = self.binding();
        if self.ctx.validate(&request.owner).is_err()
            || request.partition != binding.partition
            || request.assignment != binding.assignment
            || request.config != binding.config
            || request.epoch != binding.epoch
        {
            return Err((proof, StorageError::Scope));
        }
        if !proof.scope().is_some_and(|scope| self.scope.same(scope)) {
            return Err((proof, StorageError::Scope));
        }
        let limits = self.scope.backing.get().limits;
        let summary = proof.summary();
        if summary.native_bytes() > limits.native_bytes
            || summary.expanded_bytes() > limits.expanded_bytes
            || summary.records() > limits.records
        {
            return Err((proof, StorageError::Config));
        }
        if summary.producer_id() >= 0 {
            return Err((proof, StorageError::UnknownProducer));
        }
        match self.ctx.cpu().submit(
            &self.ctx,
            CpuWork::AssignNative {
                validated: proof,
                base_offset,
                leader_epoch: binding.epoch.get(),
            },
        ) {
            Ok(receipt) => Ok(receipt),
            Err((CpuWork::AssignNative { validated, .. }, error)) => {
                Err((validated, StorageError::Cpu(error)))
            }
            Err(_) => unreachable!("original typed work returned"),
        }
    }
    pub fn check_assigned(&self, batch: &crate::cpu::AssignedNative) -> Result<(), StorageError> {
        batch.check(&self.ctx).map_err(StorageError::Cpu)?;
        if i32::from_be_bytes(batch.header()[12..16].try_into().unwrap())
            != self.binding().epoch.get()
        {
            return Err(StorageError::Scope);
        }
        if batch.summary().producer_id() >= 0 {
            return Err(StorageError::UnknownProducer);
        }
        if !batch.scope().is_some_and(|scope| self.scope.same(scope)) {
            return Err(StorageError::Scope);
        }
        Ok(())
    }
    /// Representation bytes used by complete later operation plans.
    pub fn representation_charge() -> Capacity {
        Capacity::new(size_of::<Self>() as u64, 1)
    }
}
impl Drop for PartitionOwner {
    fn drop(&mut self) {
        self.phase = Phase::Closing;
        self.scope
            .backing
            .get()
            .closed
            .store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod replay_tests;
