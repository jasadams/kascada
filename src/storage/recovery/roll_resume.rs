//! Exact pending-intent completion through the canonical remaining session.
use super::*;
use crate::{
    codec::{
        envelope::SegmentHeader,
        state::{CheckpointReference, PendingRoll, SourcePosition},
    },
    cpu::{CpuValue, CpuWork, InventoryCaptureSummary, RollMetadata, RollStaging, StateMetadata},
    disk::BoundPendingPhysicalDisk,
    io::publication::{PublicationPolicy, RemainingSession, SessionFile, StatePredecessor},
    storage::segment_inventory::StoredFile,
};

pub(super) struct ResumeFacts {
    pub(super) pending: PendingRoll,
    pub(super) existing: bool,
    pub(super) rows: Vec<InventoryEntry>,
    pub(super) high_water: u64,
    pub(super) l: i64,
    pub(super) reference: CheckpointReference,
    pub(super) lifecycle: [u8; 16],
    pub(super) format_revision: u64,
    pub(super) checkpoint_source: SourcePosition,
}
/// Owns the qualified intent replay and both newly published physical objects.
/// This is a reconciliation result, never an actor or Serving capability.
pub(crate) struct ResumedRoll {
    pub(crate) successor: StoredFile,
    pub(crate) active_state: StoredFile,
    pub(crate) generation: u64,
    pub(crate) state_revision: u64,
    pub(crate) operation: [u8; 16],
    // Last: its result-layout credit must outlive both returned file/ledger pairs.
    pub(crate) intent_replay: NonservingReplay,
    #[cfg(test)]
    before_promotion: Option<crate::io::publication::FixturePublicationGate>,
    #[cfg(test)]
    install_pause: Option<crate::io::publication::FixturePublicationGate>,
}
impl ResumedRoll {
    /// Qualify already-published owned pairs in the original replay custody. No
    /// fabricated active facts, second physical import or actor/Serving authority.
    pub(super) async fn into_stable(
        self,
        io: Rc<IoAdapter>,
        root: &DirectoryHandle,
        ancestors: &[&str],
    ) -> Result<StableRecovery> {
        let Self {
            successor,
            active_state,
            generation,
            state_revision,
            operation,
            mut intent_replay,
            #[cfg(test)]
            before_promotion,
            #[cfg(test)]
            install_pause,
        } = self;
        #[cfg(test)]
        if let Some(gate) = before_promotion {
            gate.owner_wait()
                .await
                .map_err(|e| RecoveryError::Io(crate::io::IoError::System(e)))?;
        }
        let facts = intent_replay.resume.take().ok_or(RecoveryError::Refused)?;
        if facts.pending.new_generation != generation || facts.pending.operation != operation {
            return Err(RecoveryError::Refused);
        }
        let state = SnapshotInspection::prepare(
            intent_replay.custody.owner(),
            io.clone(),
            active_state.file(),
            SnapshotKind::State,
        )?
        .inspect()
        .await?;
        let mut projection = StateProjection::prepare(&state, intent_replay.custody.owner())?;
        while !projection.step(128)? {
            turn().await;
        }
        let view = projection.finish()?;
        let fields = view.fields()?;
        if state.header().revision != state_revision
            || fields.pending.is_some()
            || fields.active_generation != generation
            || fields.high_water != facts.high_water
            || fields.l != facts.l
            || fields.checkpoint != facts.reference
            || fields.lifecycle_operation != facts.lifecycle
            || fields.format_revision != facts.format_revision
            || fields.inventory.count as usize != facts.rows.len()
        {
            return Err(RecoveryError::Refused);
        }
        for (index, item) in fields.inventory.iter().enumerate() {
            let ArrayItem::Inventory(row) = item? else {
                return Err(RecoveryError::Refused);
            };
            let mut expected = facts.rows[index];
            if index + 1 == facts.rows.len() {
                expected.status = 2;
            }
            if row != expected {
                return Err(RecoveryError::Refused);
            }
            turn().await;
        }
        drop(view);
        let predecessor_key = intent_replay
            .custody
            .key_at(facts.rows.len())
            .ok_or(RecoveryError::Refused)?;
        let successor_name = Name::new(generation, false);
        let key = intent_replay
            .custody
            .install_resumed(
                &state,
                active_state,
                successor_name.as_str(),
                successor,
                facts.existing,
                #[cfg(test)]
                install_pause,
            )
            .await?;
        intent_replay.state = state;
        let proof = intent_replay
            .custody
            .sealed_proof(predecessor_key)
            .ok_or(RecoveryError::Refused)?;
        let mut reader = SourceReplay::after_sealed(
            intent_replay.custody.owner(),
            io,
            &mut intent_replay.workspace,
            proof,
            intent_replay.history.take(),
        )?;
        let mut active = *facts.rows.last().ok_or(RecoveryError::Refused)?;
        active.status = 2;
        reader.begin_source(
            intent_replay
                .custody
                .file(key)
                .ok_or(RecoveryError::Refused)?,
            active,
        )?;
        let header_boundary = SourcePosition {
            generation,
            group_sequence: proof.terminal.anchor.group_sequence,
            byte_position: 160,
        };
        if reader.next_boundary()?.await? != Some(header_boundary)
            || reader.next_boundary()?.await?.is_some()
        {
            return Err(RecoveryError::Refused);
        }
        reader.workspace()?;
        let active_facts = reader.take_active_facts().ok_or(RecoveryError::Refused)?;
        let history = reader.take_writer_history().ok_or(RecoveryError::Refused)?;
        drop(reader);
        intent_replay
            .custody
            .resynchronize_open(key, root, ancestors)
            .await?;
        let state_key = intent_replay
            .custody
            .state_key()
            .ok_or(RecoveryError::Refused)?;
        intent_replay
            .custody
            .resynchronize_open(state_key, root, ancestors)
            .await?;
        intent_replay
            .custody
            .owner()
            .verify_storage()
            .map_err(|e| {
                RecoveryError::Import(super::super::reconciliation_custody::ImportError::Owner(e))
            })?;
        let durable = intent_replay.workspace.anchor()?.c;
        if durable != facts.pending.predecessor_c || active_facts.2.anchor.c != durable {
            return Err(RecoveryError::Refused);
        }
        intent_replay.active_facts = Some(active_facts);
        intent_replay.history = Some(history);
        Ok(StableRecovery {
            replay: intent_replay,
            durable,
        })
    }
}
pub(super) fn validate_intent(p: PendingRoll, high: u64, rows: &[InventoryEntry]) -> Result<()> {
    let [.., old, new] = rows else {
        return Err(RecoveryError::Refused);
    };
    if high != p.new_generation
        || p.old_generation != old.generation
        || p.new_generation != new.generation
        || new.status != 1
        || old.status != 3
        || new.base != p.successor_base
        || old.terminal_c != p.predecessor_c
        || p.successor_base != p.predecessor_c
        || old.base >= old.terminal_c
    {
        return Err(RecoveryError::Refused);
    }
    Ok(())
}

pub(crate) fn resume_absent_successor<'a>(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    root: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
    directory: &'a DirectoryHandle,
    origin: Origin,
) -> Result<impl Future<Output = Result<ResumedRoll>> + use<'a>> {
    resume_pending(owner, io, root, ancestors, directory, origin, false)
}

pub(crate) fn resume_existing_successor<'a>(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    root: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
    directory: &'a DirectoryHandle,
    origin: Origin,
) -> Result<impl Future<Output = Result<ResumedRoll>> + use<'a>> {
    resume_pending(owner, io, root, ancestors, directory, origin, true)
}

fn resume_pending<'a>(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    root: &'a DirectoryHandle,
    ancestors: &'a [&'a str],
    directory: &'a DirectoryHandle,
    origin: Origin,
    existing: bool,
) -> Result<impl Future<Output = Result<ResumedRoll>> + use<'a>> {
    let pool = owner.context().memory().pool(Pool::Checkpoint).clone();
    let work = resume(owner, io, root, ancestors, directory, origin, existing);
    let credit = pool.try_reserve(Capacity::new(
        (size_of_val(&work) + size_of::<Pin<Box<()>>>() + size_of::<Lease>()) as u64,
        1,
    ))?;
    // Do not propagate the resident session/replay frame through every caller
    // and executor insertion move. Its exact heap layout is paid before boxing;
    // the returned future carries only one bounded pointer plus its layout lease.
    Ok(PaidRun {
        work: Box::pin(work),
        _credit: credit,
    })
}
async fn resume(
    owner: PartitionOwner,
    io: Rc<IoAdapter>,
    root: &DirectoryHandle,
    ancestors: &[&str],
    directory: &DirectoryHandle,
    origin: Origin,
    existing: bool,
) -> Result<ResumedRoll> {
    #[cfg(test)]
    let fixture = FIXTURE.with(|f| f.borrow_mut().take());
    let replay = run(
        owner,
        io.clone(),
        directory,
        origin,
        Some(SyncPath { root, ancestors }),
        ReplayMode::Pending { existing },
    )
    .await?;
    complete(
        replay,
        io,
        root,
        ancestors,
        directory,
        existing,
        #[cfg(test)]
        fixture,
    )
    .await
}
pub(super) async fn complete_replayed(
    replay: NonservingReplay,
    io: Rc<IoAdapter>,
    root: &DirectoryHandle,
    ancestors: &[&str],
    directory: &DirectoryHandle,
    existing: bool,
) -> Result<ResumedRoll> {
    #[cfg(test)]
    let fixture = FIXTURE.with(|f| f.borrow_mut().take());
    complete(
        replay,
        io,
        root,
        ancestors,
        directory,
        existing,
        #[cfg(test)]
        fixture,
    )
    .await
}
async fn complete(
    mut replay: NonservingReplay,
    io: Rc<IoAdapter>,
    root: &DirectoryHandle,
    ancestors: &[&str],
    directory: &DirectoryHandle,
    existing: bool,
    #[cfg(test)] fixture: Option<Fixture>,
) -> Result<ResumedRoll> {
    #[cfg(test)]
    if let Some(gate) = fixture.as_ref().and_then(|f| f.after_replay.as_ref()) {
        gate.owner_wait()
            .await
            .map_err(|e| RecoveryError::Io(crate::io::IoError::System(e)))?;
    }
    let facts = replay.resume.as_ref().ok_or(RecoveryError::Refused)?;
    let ctx = replay.custody.owner().context().clone();
    let pending = facts.pending;
    let generation = pending.new_generation;
    let name = Name::new(generation, false);
    // Absence is a refusal boundary, not permission to recreate an Active file.
    if !existing {
        let probe = io.open_directory_file(directory, name.as_str())?;
        let absent = probe.wait()?.await?;
        probe.validate_owner(&ctx)?;
        match absent {
            Err(crate::io::IoError::System(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(RecoveryError::Refused),
        }
        drop(probe);
    }
    let old_index = facts
        .rows
        .len()
        .checked_sub(2)
        .ok_or(RecoveryError::Refused)?;
    let old = facts.rows[old_index];
    let key = replay
        .custody
        .key_at(old_index + 2)
        .ok_or(RecoveryError::Refused)?;
    let header = replay.custody.read_source(key, 0, 160).await?;
    let old_header =
        SegmentHeader::decode_for(header.as_slice(), replay.custody.owner().identity())?;
    let anchor = replay.workspace.anchor()?;
    if anchor.c != pending.predecessor_c {
        return Err(RecoveryError::Refused);
    }
    let revision = replay.state.header().revision;
    let state_revision = revision.checked_add(1).ok_or(RecoveryError::Refused)?;
    let metadata = RollMetadata {
        state: StateMetadata {
            generation_high_water: facts
                .high_water
                .checked_sub(1)
                .ok_or(RecoveryError::Refused)?,
            state_revision: revision.checked_sub(1).ok_or(RecoveryError::Refused)?,
            l: facts.l,
            active_generation: pending.old_generation,
            inventory: InventoryCaptureSummary {
                structural_version: 0,
                count: (facts.rows.len() - 1).try_into()?,
                // No pre-intent digest is available on disk. Resume is
                // qualified by exact regenerated intent equality instead.
                expected_encoded_sha256: [0; 32],
            },
            previous_checkpoint: facts.reference,
            lifecycle_operation: facts.lifecycle,
            format_config_revision: facts.format_revision,
        },
        previous_state_sha256: [0; 32],
        old_header,
        terminal: SourcePosition {
            generation: old.generation,
            group_sequence: old.terminal_group_sequence,
            byte_position: old.terminal_seal_end,
        },
        terminal_c: old.terminal_c,
        terminal_epoch: anchor.leader_epoch,
        checkpoint_source: facts.checkpoint_source,
        pending,
    };
    let mut staging = RollStaging::prepare(&ctx, facts.rows.len() - 1)?;
    for (index, row) in facts.rows[..facts.rows.len() - 1].iter().enumerate() {
        let mut row = *row;
        if index == old_index {
            row.status = 2;
            row.terminal_c = -1;
            row.terminal_group_sequence = 0;
            row.terminal_seal_end = 0;
        }
        staging.inventory_mut().push(row)?;
        turn().await;
    }
    let scope = replay
        .custody
        .owner()
        .admit_storage(size_of::<ResumedRoll>())
        .map_err(|e| {
            RecoveryError::Import(super::super::reconciliation_custody::ImportError::Owner(e))
        })?;
    let input = staging
        .into_resume_input(
            &ctx,
            metadata,
            replay
                .custody
                .owner()
                .admit_storage(0)
                .map_err(|_| RecoveryError::Refused)?,
            replay.state.sha256(),
        )
        .map_err(|(_, _, e)| RecoveryError::Cpu(e))?;
    let cpu = ctx
        .cpu()
        .submit(&ctx, CpuWork::Roll { input })
        .map_err(|(_, e)| RecoveryError::Cpu(e))?;
    let done = cpu.await;
    let CpuValue::Roll(encoded) = done.into_value(&ctx)? else {
        return Err(RecoveryError::Refused);
    };
    let encoded = encoded?;
    if encoded.hashes()[0] != replay.state.sha256() {
        return Err(RecoveryError::Refused);
    }
    let ([intent, header, active], _, _, _) = encoded.into_parts();
    drop(intent);
    let existing_key = if existing {
        let key = replay
            .custody
            .key_at(facts.rows.len() + 1)
            .ok_or(RecoveryError::Refused)?;
        if replay
            .custody
            .metadata(key)
            .ok_or(RecoveryError::Refused)?
            .length
            != 160
        {
            return Err(RecoveryError::Refused);
        }
        let bytes = replay.custody.read_source(key, 0, 160).await?;
        if bytes.as_slice() != header.as_slice() {
            return Err(RecoveryError::Refused);
        }
        Some(key)
    } else {
        None
    };
    let lengths = if existing {
        [active.as_slice().len(), 0]
    } else {
        [header.as_slice().len(), active.as_slice().len()]
    };
    let stages = if existing { 1 } else { 2 };
    let state_key = replay.custody.state_key().ok_or(RecoveryError::Refused)?;
    let old_state = replay
        .custody
        .file(state_key)
        .ok_or(RecoveryError::Refused)?
        .file();
    let close = old_state.observe_close()?;
    let predecessor = StatePredecessor::capture(directory, old_state)?;
    let names = TemporaryNames::new(pending.operation, revision);
    let tmp0 = names.name(0);
    let tmp1 = names.name(1);
    #[allow(unused_mut)]
    let mut permit = io
        .prepare_remaining_publication_session(
            directory,
            if existing {
                RemainingSession::ExistingHeader(SessionFile {
                    temporary: tmp1,
                    final_name: "partition.state",
                    policy: PublicationPolicy::ReplacePartitionState,
                    buffer: active,
                })
            } else {
                RemainingSession::MissingHeader([
                    SessionFile {
                        temporary: tmp0,
                        final_name: name.as_str(),
                        policy: PublicationPolicy::NewGeneration,
                        buffer: header,
                    },
                    SessionFile {
                        temporary: tmp1,
                        final_name: "partition.state",
                        policy: PublicationPolicy::ReplacePartitionState,
                        buffer: active,
                    },
                ])
            },
            predecessor,
        )
        .map_err(|(_, _, e)| RecoveryError::Io(e))?;
    #[cfg(test)]
    if let Some(fixture) = fixture.as_ref() {
        if let Some((index, boundary, gate)) = fixture.pause.as_ref() {
            permit.fixture_pause_after(*index, *boundary, gate.clone())?;
        }
        if let Some((index, fault)) = fixture.fault {
            permit = permit.fixture_fail(index, fault)?;
        }
    }
    let mut disk: [Option<BoundPendingPhysicalDisk>; 2] = [None, None];
    for index in 0..stages {
        disk[index] = Some(
            ctx.disk()
                .try_preclaim_object(DiskClass::Temporary, lengths[index] as u64)
                .map_err(|_| RecoveryError::Refused)?
                .preclaim_destination(
                    ctx.disk(),
                    if !existing && index == 0 {
                        DiskClass::Log
                    } else {
                        DiskClass::Checkpoint
                    },
                )
                .map_err(|(_, _)| RecoveryError::Refused)?
                .bind_file_identity(permit.file_identity(index)?),
        );
    }
    if let Some(key) = existing_key {
        replay
            .custody
            .resynchronize_open(key, root, ancestors)
            .await?;
    }
    scope
        .validate_accepted(&ctx)
        .map_err(|_| RecoveryError::Refused)?;
    let mut guard = MutationGuard {
        ctx: ctx.clone(),
        scope,
        armed: true,
    };
    let mut session = permit.start();
    let mut files: [Option<StoredFile>; 2] = [None, None];
    let mut displacement = None;
    for index in 0..stages {
        guard
            .scope
            .validate_accepted(&ctx)
            .map_err(|_| RecoveryError::Refused)?;
        let mut physical = disk[index].take().ok_or(RecoveryError::Refused)?.retain();
        session.request_next(index)?;
        let completed = std::future::poll_fn(|cx| session.poll_stage(index, cx)).await?;
        let mut published = completed
            .result
            .map_err(|e| RecoveryError::Io(crate::io::IoError::System(e.error)))?;
        if completed.bytes_completed != lengths[index] {
            return Err(RecoveryError::Refused);
        }
        if index + 1 == stages {
            displacement = published.take_displaced();
        }
        let (file, dir, witness) = published.into_parts();
        if !file.matches_identity(physical.file_identity().ok_or(RecoveryError::Refused)?) {
            return Err(RecoveryError::Refused);
        }
        physical
            .resolve_published(witness)
            .map_err(|_| RecoveryError::Refused)?;
        files[index] = Some(StoredFile::bound(file, physical));
        drop(dir);
        #[cfg(test)]
        if !existing
            && index == 0
            && let Some(gate) = fixture.as_ref().and_then(|f| f.after_header.as_ref())
        {
            gate.owner_wait()
                .await
                .map_err(|e| RecoveryError::Io(crate::io::IoError::System(e)))?;
        }
    }
    drop(session);
    let (old_file, old_disk) = replay.custody.take_state_for_retirement()?.into_parts();
    drop(old_file);
    let closed = close.wait().await?;
    old_disk
        .confirm_removed(displacement.ok_or(RecoveryError::Refused)?, closed)
        .map_err(|_| RecoveryError::Refused)?;
    replay
        .custody
        .owner()
        .verify_storage()
        .map_err(|_| RecoveryError::Refused)?;
    if let Some(key) = existing_key {
        files[1] = files[0].take();
        files[0] = Some(replay.custody.take_imported(key)?);
    }
    guard.armed = false;
    Ok(ResumedRoll {
        intent_replay: replay,
        successor: files[0].take().ok_or(RecoveryError::Refused)?,
        active_state: files[1].take().ok_or(RecoveryError::Refused)?,
        generation,
        state_revision,
        operation: pending.operation,
        #[cfg(test)]
        before_promotion: fixture.as_ref().and_then(|f| f.before_promotion.clone()),
        #[cfg(test)]
        install_pause: fixture.as_ref().and_then(|f| f.install_pause.clone()),
    })
}

pub(super) struct MutationGuard {
    pub(super) ctx: crate::runtime::ShardContext,
    pub(super) scope: crate::storage::AdmissionScope,
    pub(super) armed: bool,
}
impl Drop for MutationGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.scope.fence_handle(&self.ctx);
        }
    }
}
struct TemporaryNames {
    bytes: [[u8; 55]; 2],
}
impl TemporaryNames {
    fn new(operation: [u8; 16], revision: u64) -> Self {
        let mut bytes = [[b'0'; 55]; 2];
        for (stage, out) in bytes.iter_mut().enumerate() {
            out[..5].copy_from_slice(b".kas-");
            for (i, b) in operation
                .iter()
                .chain(revision.to_be_bytes().iter())
                .enumerate()
            {
                let at = if i < 16 { 5 + i * 2 } else { 38 + (i - 16) * 2 };
                out[at] = b"0123456789abcdef"[(b >> 4) as usize];
                out[at + 1] = b"0123456789abcdef"[(b & 15) as usize];
            }
            out[37] = b'-';
            out[54] = b'1' + stage as u8;
        }
        Self { bytes }
    }
    fn name(&self, index: usize) -> &str {
        std::str::from_utf8(&self.bytes[index]).expect("fixed ASCII")
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[derive(Default)]
struct Fixture {
    before_promotion: Option<crate::io::publication::FixturePublicationGate>,
    #[cfg(test)]
    install_pause: Option<crate::io::publication::FixturePublicationGate>,
    after_replay: Option<crate::io::publication::FixturePublicationGate>,
    after_header: Option<crate::io::publication::FixturePublicationGate>,
    pause: Option<(
        usize,
        crate::io::publication::FixturePublicationBoundary,
        crate::io::publication::FixturePublicationGate,
    )>,
    fault: Option<(usize, crate::io::publication::FixturePublicationFault)>,
}
#[cfg(test)]
thread_local! { static FIXTURE: std::cell::RefCell<Option<Fixture>> = const { std::cell::RefCell::new(None) }; }
