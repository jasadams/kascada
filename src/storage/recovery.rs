//! Owned Stable replay and optional resynchronization. No Serving/write rights.
use super::{
    PartitionOwner,
    reconciliation_custody::{ImportSelection, ReconciliationCustody, named_metadata},
    reconciliation_state::StateProjection,
    replay_workspace::ReplayWorkspace,
    snapshot_inspection::{QualifiedSnapshot, SnapshotInspection},
    source_replay::{SourceReplay, turn},
};
use crate::{
    codec::{
        envelope::SnapshotKind,
        state::{ArrayItem, InventoryEntry, Limits},
    },
    disk::DiskClass,
    io::{IoAdapter, publication::DirectoryHandle},
    resources::{Capacity, Lease, Pool},
};
use std::{
    future::Future,
    mem::{size_of, size_of_val},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};
#[derive(Debug)]
pub(crate) enum RecoveryError {
    Refused,
    Io(crate::io::IoError),
    Cpu(crate::cpu::CpuFailure),
    Import(super::reconciliation_custody::ImportError),
    Snapshot(super::snapshot_inspection::InspectionError),
    State(super::reconciliation_state::ProjectionError),
    Source(super::source_replay::ReplayError),
    Reducer(super::reducer::ReducerError),
    Codec(crate::codec::CodecError),
    Pressure(crate::resources::ReserveError),
}
impl From<crate::io::IoError> for RecoveryError {
    fn from(e: crate::io::IoError) -> Self {
        Self::Io(e)
    }
}
impl From<crate::cpu::CpuFailure> for RecoveryError {
    fn from(e: crate::cpu::CpuFailure) -> Self {
        Self::Cpu(e)
    }
}
impl From<super::reconciliation_custody::ImportError> for RecoveryError {
    fn from(e: super::reconciliation_custody::ImportError) -> Self {
        Self::Import(e)
    }
}
impl From<super::snapshot_inspection::InspectionError> for RecoveryError {
    fn from(e: super::snapshot_inspection::InspectionError) -> Self {
        Self::Snapshot(e)
    }
}
impl From<super::reconciliation_state::ProjectionError> for RecoveryError {
    fn from(e: super::reconciliation_state::ProjectionError) -> Self {
        Self::State(e)
    }
}
impl From<super::source_replay::ReplayError> for RecoveryError {
    fn from(e: super::source_replay::ReplayError) -> Self {
        Self::Source(e)
    }
}
impl From<super::reducer::ReducerError> for RecoveryError {
    fn from(e: super::reducer::ReducerError) -> Self {
        Self::Reducer(e)
    }
}
impl From<crate::codec::CodecError> for RecoveryError {
    fn from(e: crate::codec::CodecError) -> Self {
        Self::Codec(e)
    }
}
impl From<crate::resources::ReserveError> for RecoveryError {
    fn from(e: crate::resources::ReserveError) -> Self {
        Self::Pressure(e)
    }
}
impl From<std::num::TryFromIntError> for RecoveryError {
    fn from(_: std::num::TryFromIntError) -> Self {
        Self::Refused
    }
}
impl From<super::replay_workspace::Initializer> for RecoveryError {
    fn from(_: super::replay_workspace::Initializer) -> Self {
        Self::Refused
    }
}
/// Origin scalars must come from independent durable creation authority, never CP.
pub struct Origin {
    pub epoch: i32,
    pub broker_time: i64,
}
/// Minted ONLY after complete canonical source/anchor qualification and Stable
/// synchronization. Snapshot bytes or a read-only diagnostic cannot mint it.
pub(super) struct InternalCleanupAuthority {
    identity: crate::codec::envelope::StorageIdentity,
    root: super::root::RootInode,
    state: [u8; 32],
    checkpoint: [u8; 32],
    state_identity: crate::io::FileIdentity,
    checkpoint_identity: crate::io::FileIdentity,
}
impl InternalCleanupAuthority {
    pub(super) fn validate(
        &self,
        owner: &super::PartitionOwner,
        state: &QualifiedSnapshot,
        checkpoint: &QualifiedSnapshot,
    ) -> bool {
        owner.verify_storage_accepted().is_ok()
            && owner.identity() == self.identity
            && owner.root().identity() == self.root
            && state.matches_identity(&self.state_identity)
            && checkpoint.matches_identity(&self.checkpoint_identity)
            && state.sha256() == self.state
            && checkpoint.sha256() == self.checkpoint
            && state.validate(owner).is_ok()
            && checkpoint.validate(owner).is_ok()
    }
}

pub(crate) struct NonservingReplay {
    pub(super) custody: ReconciliationCustody,
    pub(super) state: QualifiedSnapshot,
    pub(super) checkpoint: QualifiedSnapshot,
    pub(super) workspace: ReplayWorkspace,
    pub(super) history: Option<Box<super::append::RecoveredHistory>>,
    pub(super) coordinator: Option<crate::coordinator::owner::Owner>,
    resume: Option<roll_resume::ResumeFacts>,
    pub(super) active_facts: Option<([u8; 160], [u8; 104], crate::codec::framing_scan::FramingEnd)>,
    pub(super) _credit: Lease,
}
/// A recovered prefix qualified by all required local stable-storage barriers.
/// This owns replay custody, but grants neither actor handoff nor Serving rights.
pub(crate) struct StableRecovery {
    pub(super) replay: NonservingReplay,
    durable: i64,
}
impl StableRecovery {
    pub(crate) fn owner(&self) -> &PartitionOwner {
        self.replay.custody.owner()
    }
    pub(crate) fn replay(&self) -> &NonservingReplay {
        &self.replay
    }
    pub(crate) fn durable(&self) -> i64 {
        self.durable
    }
}
#[derive(Clone, Copy)]
struct SyncPath<'a> {
    root: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
}
impl NonservingReplay {
    /// Bounded readback through canonical source custody; returns only owned bytes.
    pub(crate) fn read_source(
        &mut self,
        index: usize,
        offset: u64,
        length: usize,
    ) -> Result<impl Future<Output = Result<crate::buffer::OwnedBuffer>> + '_> {
        let key = self
            .custody
            .key_at(index.checked_add(2).ok_or(RecoveryError::Refused)?)
            .ok_or(RecoveryError::Refused)?;
        let pool = self
            .custody
            .owner()
            .context()
            .memory()
            .pool(Pool::Checkpoint)
            .clone();
        let work = async move {
            self.custody
                .read_source(key, offset, length)
                .await
                .map_err(refused)
        };
        let credit = pool
            .try_reserve(Capacity::new(
                (size_of_val(&work) + size_of::<Lease>()) as u64,
                1,
            ))
            .map_err(refused)?;
        Ok(PaidRun {
            work,
            _credit: credit,
        })
    }
    pub(crate) fn accounted(&self) -> bool {
        self.custody.accounted()
    }
    pub(crate) fn imported(&self) -> usize {
        self.custody.imported()
    }
    pub(crate) fn artifact_count(&self) -> usize {
        self.custody.artifact_count()
    }
    pub(crate) fn workspace(&self) -> &ReplayWorkspace {
        &self.workspace
    }
    pub(crate) fn state(&self) -> &QualifiedSnapshot {
        &self.state
    }
    pub(crate) fn checkpoint(&self) -> &QualifiedSnapshot {
        &self.checkpoint
    }
}
type Result<T> = std::result::Result<T, RecoveryError>;
#[track_caller]
fn refused<T: Into<RecoveryError>>(error: T) -> RecoveryError {
    let error = error.into();
    #[cfg(test)]
    eprintln!(
        "recovery qualification at {}: {error:?}",
        std::panic::Location::caller()
    );
    error
}
/// Canonical single-component names have fixed Copy-only backing, so failed
/// preparation never hides a variable per-string destructor loop on the shard.
#[derive(Clone, Copy)]
struct Name {
    bytes: [u8; 32],
    len: usize,
}
impl Name {
    fn new(generation: u64, checkpoint: bool) -> Self {
        let prefix = if checkpoint {
            b"checkpoint-".as_slice()
        } else {
            b"segment-".as_slice()
        };
        let mut name = Self {
            bytes: [0; 32],
            len: prefix.len() + 16,
        };
        name.bytes[..prefix.len()].copy_from_slice(prefix);
        for digit in 0..16 {
            let nibble = ((generation >> (4 * (15 - digit))) & 15) as usize;
            name.bytes[prefix.len() + digit] = b"0123456789abcdef"[nibble];
        }
        if !checkpoint {
            name.bytes[name.len..name.len + 4].copy_from_slice(b".log");
            name.len += 4;
        }
        name
    }
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("encoded canonical ASCII")
    }
}
struct PaidRun<F> {
    work: F,
    _credit: Lease,
}
impl<F: Future> Future for PaidRun<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: work is structurally pinned and is disposed before its credit.
        unsafe { self.map_unchecked_mut(|s| &mut s.work) }.poll(cx)
    }
}
pub(crate) fn replay_stable<'a>(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    directory: &'a DirectoryHandle,
    origin: Origin,
) -> Result<impl Future<Output = Result<NonservingReplay>> + use<'a>> {
    let pool = owner.context().memory().pool(Pool::Checkpoint).clone();
    let work = run(owner, io, directory, origin, None, ReplayMode::Ordinary);
    let credit = pool
        .try_reserve(Capacity::new(
            (size_of_val(&work) + size_of::<Pin<Box<()>>>() + size_of::<Lease>()) as u64,
            1,
        ))
        .map_err(refused)?;
    // Match synchronized recovery: the paid session frame stays outside caller
    // futures, preventing its layout from multiplying through generic roots.
    Ok(PaidRun {
        work: Box::pin(work),
        _credit: credit,
    })
}
/// Strict replay plus funded fixed helper barriers before recovered D=C.
/// The caller supplies fresh-process root exclusion and current authority.
pub(crate) fn replay_and_resynchronize_stable<'a>(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    root: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
    directory: &'a DirectoryHandle,
    origin: Origin,
) -> Result<impl Future<Output = Result<StableRecovery>> + use<'a>> {
    resynchronize(
        owner,
        io,
        root,
        ancestors,
        directory,
        origin,
        ReplayMode::Ordinary,
    )
}
/// Ordinary broker recovery selects only a fully qualified pending-roll intent.
/// Generic damage/refusal never selects a second repair/replay attempt.
pub(crate) fn recover_and_resynchronize_stable<'a>(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    root: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
    directory: &'a DirectoryHandle,
    origin: Origin,
) -> Result<impl Future<Output = Result<StableRecovery>> + use<'a>> {
    resynchronize(
        owner,
        io,
        root,
        ancestors,
        directory,
        origin,
        ReplayMode::Broker,
    )
}
#[derive(Clone, Copy)]
enum ReplayMode {
    Ordinary,
    Pending { existing: bool },
    Broker,
}
fn resynchronize<'a>(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    root: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
    directory: &'a DirectoryHandle,
    origin: Origin,
    mode: ReplayMode,
) -> Result<impl Future<Output = Result<StableRecovery>> + use<'a>> {
    let pool = owner.context().memory().pool(Pool::Checkpoint).clone();
    let work = async move {
        let replay = run(
            owner,
            io.clone(),
            directory,
            origin,
            Some(SyncPath { root, ancestors }),
            mode,
        )
        .await?;
        if let Some(facts) = replay.resume.as_ref() {
            let existing = facts.existing;
            // Acquired before publication; cancellation/failure through custody
            // promotion never leaves this incarnation with mutation authority.
            let ctx = replay.custody.owner().context().clone();
            let scope = replay.custody.owner().admit_storage(0).map_err(|e| {
                RecoveryError::Import(super::reconciliation_custody::ImportError::Owner(e))
            })?;
            let mut guard = roll_resume::MutationGuard {
                ctx,
                scope,
                armed: true,
            };
            let resumed = roll_resume::complete_replayed(
                replay,
                io.clone(),
                root,
                ancestors,
                directory,
                existing,
            )
            .await?;
            let stable = resumed.into_stable(io, root, ancestors).await?;
            guard.armed = false;
            Ok(stable)
        } else {
            let durable = replay.workspace.anchor()?.c;
            Ok(StableRecovery { replay, durable })
        }
    };
    let credit = pool.try_reserve(Capacity::new(
        (size_of_val(&work) + size_of::<Pin<Box<()>>>() + size_of::<Lease>()) as u64,
        1,
    ))?;
    Ok(PaidRun {
        work: Box::pin(work),
        _credit: credit,
    })
}
/// Caller supplies fresh-process root exclusion and current authority-bound owner.
/// Optional local barriers do not replace KAS-50 handoff or Serving prerequisites.
async fn run(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    directory: &DirectoryHandle,
    origin: Origin,
    sync: Option<SyncPath<'_>>,
    mode: ReplayMode,
) -> Result<NonservingReplay> {
    // Isolated supplied-authority fixtures must opt into their explicit test role.
    #[cfg(test)]
    owner
        .ensure_fixture_role()
        .map_err(|_| RecoveryError::Refused)?;
    let ctx = owner.context().clone();
    let mut custody = ReconciliationCustody::prepare(owner, io.clone(), directory, 645)
        .map_err(|r| refused(r.error))?;
    let state_key = custody
        .import_next()
        .map_err(refused)?
        .await
        .map_err(refused)?;
    let state = SnapshotInspection::prepare(
        custody.owner(),
        io.clone(),
        custody
            .file(state_key)
            .ok_or(RecoveryError::Refused)?
            .file(),
        SnapshotKind::State,
    )
    .map_err(refused)?
    .inspect()
    .await
    .map_err(refused)?;
    let mut projection = StateProjection::prepare(&state, custody.owner()).map_err(refused)?;
    while !projection.step(128).map_err(refused)? {
        turn().await;
    }
    let view = projection.finish().map_err(refused)?;
    let fields = view.fields().map_err(refused)?;
    let resume_absent = match mode {
        ReplayMode::Ordinary => false,
        ReplayMode::Pending { .. } => true,
        ReplayMode::Broker => fields.pending.is_some(),
    };
    let mut existing_successor = matches!(mode, ReplayMode::Pending { existing: true });
    if (fields.pending.is_some() != resume_absent)
        || (fields.active_generation == 0) != resume_absent
        || fields.format_revision != 1
        || fields.lifecycle_operation != custody.owner().authority().operation()
    {
        return Err(RecoveryError::Refused);
    }
    let pending = fields.pending;
    let high_water = fields.high_water;
    let lifecycle = fields.lifecycle_operation;
    let format_revision = fields.format_revision;
    let count = fields.inventory.count as usize;
    if count == 0 || count > 512 {
        return Err(RecoveryError::Refused);
    }
    // Fixed maximum name length and Vec backing, all funded before allocation.
    let credit = ctx
        .memory()
        .pool(Pool::Checkpoint)
        .try_reserve(Capacity::new(
            ((if resume_absent {
                size_of::<roll_resume::ResumedRoll>()
            } else if sync.is_some() {
                size_of::<StableRecovery>()
            } else {
                size_of::<NonservingReplay>()
            }) + (count + 1)
                * (size_of::<Name>()
                    + size_of::<ImportSelection<'_>>()
                    + size_of::<InventoryEntry>()
                    + size_of::<super::reconciliation_custody::ImportedKey>())) as u64,
            1,
        ))
        .map_err(refused)?;
    let mut names = allocate_slots(count + 1)?;
    let mut rows = allocate_slots(count)?;
    names.push(Name::new(fields.checkpoint.generation, true));
    for item in fields.inventory.iter() {
        let ArrayItem::Inventory(row) = item.map_err(refused)? else {
            return Err(RecoveryError::Refused);
        };
        if row.status == 1 {
            if !resume_absent || rows.len() + 1 != count {
                return Err(RecoveryError::Refused);
            }
            if existing_successor {
                names.push(Name::new(row.generation, false));
            }
        } else {
            if resume_absent && row.status != 3 {
                return Err(RecoveryError::Refused);
            }
            names.push(Name::new(row.generation, false));
        }
        rows.push(row);
        turn().await;
    }
    if resume_absent {
        let pending = pending.ok_or(RecoveryError::Refused)?;
        roll_resume::validate_intent(pending, high_water, &rows)?;
        if matches!(mode, ReplayMode::Broker) {
            // Presence selects a remaining plan, never intent/generation authority.
            let name = Name::new(pending.new_generation, false);
            let probe = io.open_directory_file(directory, name.as_str())?;
            let result = probe.wait()?.await?;
            probe.validate_owner(&ctx)?;
            drop(probe);
            existing_successor = match result {
                Ok(file) => {
                    let close = file.observe_close()?;
                    drop(file);
                    close.wait().await?;
                    true
                }
                Err(crate::io::IoError::System(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                    false
                }
                Err(e) => return Err(RecoveryError::Io(e)),
            };
            if existing_successor {
                names.push(name);
            }
        }
    }
    let reference = fields.checkpoint;
    let l = fields.l;
    drop(view);
    let mut selections = allocate_slots(names.len())?;
    for (i, name) in names.iter().enumerate() {
        selections.push(ImportSelection {
            name: name.as_str(),
            class: if i == 0 {
                DiskClass::Checkpoint
            } else {
                DiskClass::Log
            },
        });
        turn().await;
    }
    custody
        .set_remaining_selection(&state, &selections)
        .map_err(refused)?
        .await
        .map_err(refused)?;
    drop(selections);
    let checkpoint_key = custody
        .import_next()
        .map_err(refused)?
        .await
        .map_err(refused)?;
    let mut keys = allocate_slots(count)?;
    let checkpoint = SnapshotInspection::prepare(
        custody.owner(),
        io.clone(),
        custody
            .file(checkpoint_key)
            .ok_or(RecoveryError::Refused)?
            .file(),
        SnapshotKind::Checkpoint,
    )
    .map_err(refused)?
    .inspect()
    .await
    .map_err(refused)?;
    if checkpoint.sha256() != reference.sha256 {
        return Err(RecoveryError::Refused);
    }
    let profile = &ctx.config().raw().limits;
    let mut init = ReplayWorkspace::prepare(
        &ctx,
        Limits {
            producers: profile
                .producers_per_partition
                .try_into()
                .map_err(refused)?,
            epochs: profile.epochs_per_partition.try_into().map_err(refused)?,
            ..Limits::default()
        },
        origin.epoch,
        origin.broker_time,
    )
    .map_err(refused)?;
    while !init.step(128).map_err(refused)? {
        turn().await;
    }
    let mut workspace = init.finish().map_err(refused)?;
    let source = workspace
        .load_checkpoint(custody.owner(), &checkpoint)
        .await
        .map_err(refused)?;
    let anchor = workspace.anchor().map_err(refused)?;
    if anchor.l != l
        || anchor.c != reference.c
        || source.group_sequence != reference.group_sequence
        || source.byte_position != reference.byte_position
    {
        return Err(RecoveryError::Refused);
    }
    let coordinator = custody
        .owner()
        .coordinator_role()
        .map_err(|_| RecoveryError::Refused)?
        .is_some();
    // State, inventory and exact CP have qualified. Reconcile opaque extents
    // before opening a source, preserving the five-slot descriptor bound. Full
    // source-chain replay below still gates every usable result.
    custody.reconcile_artifacts().await?;
    let mut replay = SourceReplay::prepare_checkpoint(
        custody.owner(),
        io.clone(),
        &mut workspace,
        source,
        origin.epoch,
        origin.broker_time,
    )
    .map_err(refused)?;
    if coordinator {
        replay
            .enable_coordinator(custody.owner(), &checkpoint)
            .await
            .map_err(refused)?;
    }
    // Only Stable synchronization opts into the declared append-crash model.
    if sync.is_some() {
        if !resume_absent {
            replay.allow_crash_tail();
        }
        replay.capture_writer_history().map_err(refused)?;
    }
    for row in rows.iter().filter(|r| r.status != 1) {
        ctx.reap_bounded().map_err(|_| RecoveryError::Refused)?;
        let key = custody
            .import_next()
            .map_err(refused)?
            .await
            .map_err(refused)?;
        keys.push(key);
        replay
            .begin_source(custody.file(key).ok_or(RecoveryError::Refused)?, *row)
            .map_err(refused)?;
        while replay
            .next_boundary()
            .map_err(refused)?
            .await
            .map_err(refused)?
            .is_some()
        {
            ctx.reap_bounded().map_err(|_| RecoveryError::Refused)?;
        }
        if let Some(tail) = replay.take_tail() {
            let path = sync.ok_or(RecoveryError::Refused)?;
            custody
                .truncate_active_tail(key, tail, path.root, path.ancestors)
                .await?;
        }
        if Some(named_metadata(&custody, key).await.map_err(refused)?) != custody.metadata(key) {
            return Err(RecoveryError::Refused);
        }
        // Every complete group, including a persisted-but-unobserved Active
        // group, is covered before its source descriptor can be retired.
        if let Some(path) = sync {
            custody
                .resynchronize_open(key, path.root, path.ancestors)
                .await?;
        }
        if row.status == 3 {
            let proof = replay.take_sealed().ok_or(RecoveryError::Refused)?;
            custody.retain_replayed(key, proof).await.map_err(refused)?;
        }
    }
    replay.workspace().map_err(refused)?;
    let active_facts = replay.take_active_facts();
    let history = replay.take_writer_history();
    let coordinator = replay.take_coordinator().map_err(refused)?;
    drop(replay);
    if existing_successor {
        keys.push(custody.import_next()?.await?);
    }
    for key in std::iter::once(state_key)
        .chain(std::iter::once(checkpoint_key))
        .chain(keys.into_iter().filter(|key| custody.file(*key).is_some()))
    {
        ctx.reap_bounded().map_err(|_| RecoveryError::Refused)?;
        if Some(named_metadata(&custody, key).await.map_err(refused)?) != custody.metadata(key) {
            return Err(RecoveryError::Refused);
        }
    }
    if let Some(path) = sync {
        for key in [state_key, checkpoint_key] {
            custody
                .resynchronize_open(key, path.root, path.ancestors)
                .await?;
        }
    }
    if coordinator.is_some() && sync.is_some() {
        let authority = InternalCleanupAuthority {
            identity: custody.owner().identity(),
            root: custody.owner().root().identity(),
            state: state.sha256(),
            checkpoint: checkpoint.sha256(),
            state_identity: state.identity_pin().map_err(RecoveryError::Snapshot)?,
            checkpoint_identity: checkpoint.identity_pin().map_err(RecoveryError::Snapshot)?,
        };
        custody
            .reclaim_internal_artifacts(&authority, &state, &checkpoint)
            .await
            .map_err(refused)?;
    }
    custody
        .owner()
        .verify_storage()
        .map_err(|e| RecoveryError::Import(super::reconciliation_custody::ImportError::Owner(e)))?;
    Ok(NonservingReplay {
        custody,
        state,
        checkpoint,
        workspace,
        active_facts,
        history,
        coordinator,
        resume: pending.map(|pending| roll_resume::ResumeFacts {
            pending,
            existing: existing_successor,
            rows,
            high_water,
            l,
            reference,
            lifecycle,
            format_revision,
            checkpoint_source: source,
        }),
        _credit: credit,
    })
}

#[cfg(test)]
mod tests;

fn allocate_slots<T>(count: usize) -> Result<Vec<T>> {
    #[cfg(test)]
    ALLOCATION_FAILURE.with(|remaining| {
        if let Some(n) = remaining.get() {
            if n == 0 {
                return Err(RecoveryError::Refused);
            }
            remaining.set(Some(n - 1));
        }
        Ok(())
    })?;
    let mut slots = Vec::new();
    slots
        .try_reserve_exact(count)
        .map_err(|_| RecoveryError::Refused)?;
    Ok(slots)
}
#[cfg(test)]
thread_local! { static ALLOCATION_FAILURE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) }; }

pub(crate) mod roll_resume;
