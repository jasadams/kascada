//! One owner-local canonical writer. The shared object is a bounded handoff
//! mailbox; partition state lives exclusively in the tracked actor.
use super::*;
use crate::{
    buffer::SharedBuffer,
    cpu::{CpuCompletion, CpuReceipt, CpuValue},
    io::Receipt,
    runtime::{CollectionTimer, ShardContext, Stop, WorkerError},
    shared::LeasedArc,
    storage::AdmissionScope,
};
use std::{
    future::Future,
    mem::size_of_val,
    ops::Range,
    pin::Pin,
    sync::Mutex,
    task::{Context, Waker},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Gate {
    Starting,
    Running,
    Closing,
    Offline,
    Retired,
}
#[allow(clippy::large_enum_variant)] // Fixed mailbox cells precharge the full original source.
enum Request {
    Native {
        proof: ValidatedNative,
        binding: Binding,
        deadline: Instant,
        intent: Option<CoordinatorIntentSeal>,
    },
    Flush,
    CoordinatorPrepare,
    CoordinatorQuery,
    CoordinatorState,
    Readback(i64),
    Position(readback::PositionQuery),
    Checkpoint([u8; 16]),
    Roll([u8; 16]),
}
#[allow(clippy::large_enum_variant)] // Returning original ownership needs no new heap admission.
enum Reply {
    Native(Result<CommittedAppend, AppendRejection>),
    Flush(Result<AppendFrontiers, AppendError>),
    CoordinatorState(Result<crate::coordinator::CommittedState, AppendError>),
    CoordinatorPrepared(Result<CoordinatorIntent, AppendError>),
    CoordinatorQuery(Result<CoordinatorQuery, AppendError>),
    Readback(Result<CommittedReadback, AppendError>),
    Checkpoint(Result<checkpoint::CommittedCheckpoint, AppendError>),
    Roll(Result<roll::CommittedRoll, AppendError>),
}
#[allow(clippy::large_enum_variant)] // The fixed mailbox precharges every full reply/cursor cell.
enum SlotState {
    Empty,
    Queued(Request),
    Processing,
    ReadFlight,
    Pending {
        group: u64,
        range: Option<NativeRange>,
    },
    Done(Reply),
}
#[derive(Clone, Copy)]
enum ReplyKind {
    CoordinatorPrepared,
    CoordinatorQuery,
    CoordinatorState,
    Native,
    Flush,
    Readback,
    Checkpoint,
    Roll,
}
struct Slot {
    kind: ReplyKind,
    generation: u64,
    order: u64,
    interested: bool,
    state: SlotState,
    waiter: Option<Waker>,
}
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SourceBoundary {
    Retiring,
    AutomaticOpen,
    AutomaticCapacityPark,
    CheckpointCapture,
    CheckpointPrepublication,
}
struct MailboxState {
    gate: Gate,
    next_order: u64,
    slots: [Slot; MEMBERS],
    actor: Option<Waker>,
    ready_waiter: Option<Waker>,
    ready_waiting: bool,
    frontiers: AppendFrontiers,
    #[cfg(test)]
    panic_requested: bool,
    #[cfg(test)]
    stop_requested: bool,
    #[cfg(test)]
    position_busy: Option<(bool, bool, bool)>,
    #[cfg(test)]
    committed_roll: Option<roll::CommittedRoll>,
    #[cfg(test)]
    retired_roll_generation: u64,
    #[cfg(test)]
    capacity_refusals: u64,
    #[cfg(test)]
    source_pause: Option<(
        SourceBoundary,
        crate::io::publication::FixturePublicationGate,
    )>,
}
struct Mailbox(Mutex<MailboxState>);

impl Mailbox {
    fn complete(&self, index: usize, reply: Reply) {
        let wake = {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let slot = &mut state.slots[index];
            if slot.interested {
                slot.state = SlotState::Done(reply);
                slot.waiter.take()
            } else {
                slot.state = SlotState::Empty;
                None
            }
        };
        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

/// A rejected, unaccepted source is returned intact. Once membership was
/// accepted, an error cannot authorize replay of speculative producer state.
pub struct AppendRejection {
    pub error: AppendError,
    pub native: Option<ValidatedNative>,
}
/// Immutable validation authority plus a bounded handoff, never shared Core.
pub struct AppendHandle {
    ctx: ShardContext,
    scope: AdmissionScope,
    mailbox: LeasedArc<Mailbox>,
}
/// Opaque evidence minted only after the canonical actor's startup sync barrier.
#[derive(Debug)]
pub struct StartupStorage {
    pub(crate) shard: usize,
    pub(crate) identity: crate::codec::envelope::StorageIdentity,
    pub(crate) root: crate::storage::root::RootInode,
    pub(crate) boot: u64,
    pub(crate) operation: [u8; 16],
    pub(crate) creation_revision: u64,
    pub(crate) config: u64,
    pub(crate) epoch: i32,
    pub(crate) frontiers: AppendFrontiers,
}
struct Ticket {
    mailbox: LeasedArc<Mailbox>,
    slot: usize,
    generation: u64,
    finished: bool,
}
pub struct AppendTicket(Ticket);
pub struct FlushTicket(Ticket);
pub struct CoordinatorStateTicket(Ticket);
pub(crate) struct CoordinatorIntentTicket(Ticket);
pub(crate) struct CoordinatorQueryTicket(Ticket);
pub(crate) struct CoordinatorQuery {
    pub committed: crate::coordinator::CommittedState,
    pub pending: crate::coordinator::CommittedState,
}

/// A paid projection and an opaque one-use seal minted by the canonical actor.
pub(crate) struct CoordinatorIntent {
    pub state: crate::coordinator::CommittedState,
    pub operation: [u8; 16],
    pub broker_time: i64,
    seal: CoordinatorIntentSeal,
}
struct CoordinatorIntentSeal {
    transaction: Option<crate::coordinator::owner::TransactionGrant>,
    identity: crate::codec::envelope::StorageIdentity,
    root: crate::storage::root::RootInode,
    assignment: crate::identity::AssignmentGeneration,
    config: crate::identity::ConfigVersion,
    epoch: crate::identity::LeaderEpoch,
    boot: u64,
    revision: u64,
    version: u64,
    operation: [u8; 16],
    broker_time: i64,
}
#[cfg(test)]
impl CoordinatorIntent {
    pub(crate) fn authorize_transaction_fixture(
        &mut self,
        proof: &crate::cpu::ValidatedCoordinator,
    ) -> Result<(), AppendError> {
        self.seal.transaction = Some(
            self.state
                .transaction_fixture_grant(&proof.native)
                .map_err(|_| AppendError::Invalid)?,
        );
        Ok(())
    }
}

pub struct ReadbackTicket(Ticket);
pub struct CheckpointTicket(Ticket);
pub struct RollTicket(Ticket);

type ActorResources = (
    AdmissionScope,
    Stop,
    CollectionTimer,
    LeasedArc<Mailbox>,
    LeasedArc<Mailbox>,
    AdmissionScope,
    crate::runtime::TaskPermit,
);
fn actor_resources(
    owner: &PartitionOwner,
    frontiers: AppendFrontiers,
    gate: Gate,
) -> Result<ActorResources, AppendError> {
    let ctx = owner.context();

    let scope = owner.handle_scope()?;
    let stop = ctx.stop().map_err(|_| AppendError::Pressure)?;
    let timer = CollectionTimer::prepare(ctx).map_err(|_| AppendError::Pressure)?;
    let mailbox = LeasedArc::try_new(
        ctx.memory().pool(Pool::Native),
        Mailbox(Mutex::new(MailboxState {
            gate,
            next_order: 0,
            slots: std::array::from_fn(|_| Slot {
                kind: ReplyKind::Flush,
                generation: 0,
                order: 0,
                interested: false,
                state: SlotState::Empty,
                waiter: None,
            }),
            actor: None,
            ready_waiter: None,
            ready_waiting: false,
            frontiers,
            #[cfg(test)]
            panic_requested: false,
            #[cfg(test)]
            stop_requested: false,
            #[cfg(test)]
            position_busy: None,
            #[cfg(test)]
            source_pause: None,
            #[cfg(test)]
            committed_roll: None,
            #[cfg(test)]
            retired_roll_generation: 0,
            #[cfg(test)]
            capacity_refusals: 0,
        })),
    )
    .map_err(|(_, _)| AppendError::Pressure)?;
    let actor_mailbox = mailbox.try_clone().map_err(|_| AppendError::Pressure)?;
    let guard_scope = scope.handle_clone().map_err(|_| AppendError::Pressure)?;
    // Outer task storage and the bounded inner async frame are both
    // funded. Boxing at first poll is backed by this accepted credit.
    let task = ctx
        .reserve_partition_task(
            owner.operations_budget(),
            actor_frame_size() as u64,
            size_of::<ActorTask>(),
        )
        .map_err(|_| AppendError::Pressure)?;
    Ok::<_, AppendError>((
        scope,
        stop,
        timer,
        mailbox,
        actor_mailbox,
        guard_scope,
        task,
    ))
}
fn recovery_failure(error: super::super::recovery::RecoveryError) -> AppendError {
    #[cfg(test)]
    eprintln!("canonical recovery refusal: {error:?}");
    use super::super::recovery::RecoveryError;
    match error {
        RecoveryError::Cpu(CpuFailure::Pressure)
        | RecoveryError::Source(super::super::source_replay::ReplayError::Cpu(
            CpuFailure::Pressure,
        ))
        | RecoveryError::Snapshot(super::super::snapshot_inspection::InspectionError::Cpu(
            CpuFailure::Pressure,
        ))
        | RecoveryError::Io(IoError::Admission(_))
        | RecoveryError::Import(super::super::reconciliation_custody::ImportError::Io(
            IoError::Admission(_),
        ))
        | RecoveryError::Import(super::super::reconciliation_custody::ImportError::Owner(
            StorageError::Pressure(_),
        ))
        | RecoveryError::Snapshot(super::super::snapshot_inspection::InspectionError::Io(
            IoError::Admission(_),
        ))
        | RecoveryError::Snapshot(super::super::snapshot_inspection::InspectionError::Ownership(
            StorageError::Pressure(_),
        ))
        | RecoveryError::Snapshot(super::super::snapshot_inspection::InspectionError::Buffer(
            crate::buffer::BufferError::Reservation(_)
            | crate::buffer::BufferError::AllocationFailed,
        ))
        | RecoveryError::Source(super::super::source_replay::ReplayError::Io(
            IoError::Admission(_),
        ))
        | RecoveryError::Source(super::super::source_replay::ReplayError::Ownership(
            StorageError::Pressure(_),
        ))
        | RecoveryError::Source(super::super::source_replay::ReplayError::Buffer(
            crate::buffer::BufferError::Reservation(_)
            | crate::buffer::BufferError::AllocationFailed,
        )) => AppendError::Pressure,
        RecoveryError::Io(e) => AppendError::Io(e),
        RecoveryError::Cpu(e) => AppendError::Cpu(e),
        RecoveryError::Pressure(_)
        | RecoveryError::Source(super::super::source_replay::ReplayError::Pressure(_))
        | RecoveryError::Source(super::super::source_replay::ReplayError::Reducer(
            ReducerError::Pressure,
        ))
        | RecoveryError::State(super::super::reconciliation_state::ProjectionError::Pressure)
        | RecoveryError::Import(super::super::reconciliation_custody::ImportError::Pressure)
        | RecoveryError::Snapshot(super::super::snapshot_inspection::InspectionError::Pressure(
            _,
        ))
        | RecoveryError::Reducer(ReducerError::Pressure) => AppendError::Pressure,
        _ => AppendError::Damage,
    }
}
impl AppendHandle {
    /// Charged immutable admission/mailbox alias; partition Core remains owner-local.
    pub(crate) fn try_clone(&self) -> Result<Self, AppendError> {
        Ok(Self {
            ctx: self.ctx.clone(),
            scope: self
                .scope
                .handle_clone()
                .map_err(|_| AppendError::Pressure)?,
            mailbox: self
                .mailbox
                .try_clone()
                .map_err(|_| AppendError::Pressure)?,
        })
    }

    /// Strictly replay and resynchronize an existing partition under the supplied
    /// owner and independent durable authority, then consume it into this writer.
    /// This remains below catalog/bootstrap Serving barriers.
    pub async fn recover(
        owner: PartitionOwner,
        io: Rc<IoAdapter>,
        root: &crate::io::publication::DirectoryHandle,
        ancestors: &[&str],
        directory: &crate::io::publication::DirectoryHandle,
        origin: RecoveryOrigin,
        authority: (EpochGrant, KnownProducerAuthority),
    ) -> Result<Self, AppendError> {
        use super::super::recovery;
        authority.0.validate(&owner)?;
        authority.1.validate(&owner)?;
        let recovered = recovery::recover_and_resynchronize_stable(
            owner,
            io.clone(),
            root,
            ancestors,
            directory,
            origin,
        )
        .map_err(recovery_failure)?
        .await
        .map_err(recovery_failure)?;
        Self::start_recovered(recovered, io, authority.0, authority.1).await
    }
    /// Consumes one qualified recovered owner below Serving. Authority is supplied
    /// separately and checked before launching the same canonical actor.
    pub(crate) async fn start_recovered(
        recovered: super::super::recovery::StableRecovery,
        io: Rc<IoAdapter>,
        epoch: EpochGrant,
        known: KnownProducerAuthority,
    ) -> Result<Self, AppendError> {
        Self::start_recovered_inner(
            recovered,
            io,
            epoch,
            known,
            #[cfg(test)]
            None,
        )
        .await
    }
    async fn start_recovered_inner(
        recovered: super::super::recovery::StableRecovery,
        io: Rc<IoAdapter>,
        epoch: EpochGrant,
        known: KnownProducerAuthority,
        #[cfg(test)] fixture: Option<DriverFixture>,
    ) -> Result<Self, AppendError> {
        #[cfg(test)]
        let (panic_point, sync_gate, checkpoint_fixture, checkpoint_task_panic, roll_fixture) =
            fixture.map_or((None, None, None, false, None), |f| {
                (
                    f.panic,
                    f.sync_gate,
                    f.checkpoint,
                    f.checkpoint_task_panic,
                    f.roll,
                )
            });
        let mut core = Core::recover(recovered, io, epoch, known).await?;
        let startup =
            if core.epochs.current_epoch() != Some(core.partition.owner().binding().epoch.get()) {
                Some(core.initial_epoch()?)
            } else {
                None
            };
        let gate = if startup.is_some() {
            Gate::Starting
        } else {
            Gate::Running
        };
        let ctx = core.partition.owner().context().clone();
        let (scope, stop, timer, mailbox, actor_mailbox, guard_scope, task) =
            actor_resources(core.partition.owner(), core.frontiers, gate)?;
        let actor = InitialDriver {
            core,
            retirement: MailboxRetirement {
                mailbox: actor_mailbox,
                scope: guard_scope,
                ctx: ctx.clone(),
                active: true,
            },
            stop,
            timer,
            startup,
            #[cfg(test)]
            checkpoint_fixture,
            #[cfg(test)]
            roll_fixture,
            #[cfg(test)]
            checkpoint_task_panic,
            #[cfg(test)]
            panic_point,
            #[cfg(test)]
            sync_gate,
        };
        let future = ActorTask {
            driver: Some(ActorStart::Recovered(actor)),
            running: None,
        };
        task.launch(future).map_err(|_| AppendError::Pressure)?;
        Ok(Self {
            ctx,
            scope,
            mailbox,
        })
    }
    #[cfg(test)]
    pub(super) async fn start_recovered_sync_fixture(
        recovered: super::super::recovery::StableRecovery,
        io: Rc<IoAdapter>,
        epoch: EpochGrant,
        known: KnownProducerAuthority,
        sequence: u64,
        gate: crate::io::append_parts::qualification::SyncGate,
    ) -> Result<Self, AppendError> {
        Self::start_recovered_inner(
            recovered,
            io,
            epoch,
            known,
            Some(DriverFixture {
                sync_gate: Some((sequence, gate)),
                checkpoint: None,
                roll: None,
                panic: None,
                checkpoint_task_panic: false,
            }),
        )
        .await
    }
    #[cfg(test)]
    pub(super) async fn start_recovered_checkpoint_fixture(
        recovered: super::super::recovery::StableRecovery,
        io: Rc<IoAdapter>,
        epoch: EpochGrant,
        known: KnownProducerAuthority,
        checkpoint: checkpoint::PublicationFixture,
    ) -> Result<Self, AppendError> {
        Self::start_recovered_inner(
            recovered,
            io,
            epoch,
            known,
            Some(DriverFixture {
                sync_gate: None,
                checkpoint: Some(checkpoint),
                roll: None,
                panic: None,
                checkpoint_task_panic: false,
            }),
        )
        .await
    }
    /// Starts the actual tracked writer. Native admission remains gated until
    /// the standalone initial epoch group passes its physical sync barrier.
    #[allow(clippy::result_large_err)] // Exact prepared owner and ledgers on refusal.
    pub async fn start(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
    ) -> Result<Self, AppendStartFailure> {
        Self::start_inner(
            partition,
            io,
            None,
            #[cfg(test)]
            None,
        )
        .await
    }
    #[allow(clippy::result_large_err)]
    pub(crate) async fn start_known(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: KnownProducerAuthority,
    ) -> Result<Self, AppendStartFailure> {
        Self::start_inner(
            partition,
            io,
            Some(known),
            #[cfg(test)]
            None,
        )
        .await
    }
    #[allow(clippy::result_large_err)]
    async fn start_inner(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: Option<KnownProducerAuthority>,
        #[cfg(test)] fixture: Option<DriverFixture>,
    ) -> Result<Self, AppendStartFailure> {
        #[cfg(test)]
        let (panic_point, sync_gate, checkpoint_fixture, checkpoint_task_panic, roll_fixture) =
            fixture.map_or((None, None, None, false, None), |f| {
                (
                    f.panic,
                    f.sync_gate,
                    f.checkpoint,
                    f.checkpoint_task_panic,
                    f.roll,
                )
            });
        let (mut core, inventory_permit) =
            Core::<PreparedPartition>::prepare(partition, io, known).await?;
        let ctx = core.partition.owner().context().clone();
        // All fallible representation acquisition precedes the first initial
        // physical write, as well as every native projection change.
        let resources = actor_resources(core.partition.owner(), core.frontiers, Gate::Starting);
        let (scope, stop, timer, mailbox, actor_mailbox, guard_scope, task) = match resources {
            Ok(r) => r,
            Err(error) => return Err(start_failure(core, None, error)),
        };
        let initial = match core.initial_epoch() {
            Ok(g) => g,
            Err(error) => return Err(start_failure(core, None, error)),
        };
        let core = match core.into_initial(inventory_permit) {
            Ok(core) => core,
            Err((core, _permit, error)) => return Err(start_failure(core, Some(initial), error)),
        };
        let actor = InitialDriver {
            core,
            retirement: MailboxRetirement {
                mailbox: actor_mailbox,
                scope: guard_scope,
                ctx: ctx.clone(),
                active: true,
            },
            stop,
            timer,
            startup: Some(initial),
            #[cfg(test)]
            checkpoint_fixture,
            #[cfg(test)]
            roll_fixture,
            #[cfg(test)]
            checkpoint_task_panic,
            #[cfg(test)]
            panic_point,
            #[cfg(test)]
            sync_gate,
        };
        let task_future = ActorTask {
            driver: Some(ActorStart::Initial(actor)),
            running: None,
        };
        if let Err((_permit, mut task_future, _)) = task.launch(task_future) {
            let Some(ActorStart::Initial(mut actor)) = task_future.driver.take() else {
                unreachable!("unpolled initial actor")
            };
            actor.retirement.active = false;
            let initial = actor.startup.take();
            return Err(start_failure(
                actor.core.restore(),
                initial,
                AppendError::Pressure,
            ));
        }
        Ok(Self {
            ctx,
            scope,
            mailbox,
        })
    }
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(crate) async fn start_fixture(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: Option<KnownProducerAuthority>,
        point: ActorPanicPoint,
    ) -> Result<Self, AppendStartFailure> {
        Self::start_inner(
            partition,
            io,
            known,
            Some(DriverFixture {
                panic: Some(point),
                sync_gate: None,
                checkpoint: None,
                checkpoint_task_panic: false,
                roll: None,
            }),
        )
        .await
    }
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(crate) async fn start_sync_fixture(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: Option<KnownProducerAuthority>,
        sequence: u64,
        gate: crate::io::append_parts::qualification::SyncGate,
        panic: Option<ActorPanicPoint>,
    ) -> Result<Self, AppendStartFailure> {
        Self::start_inner(
            partition,
            io,
            known,
            Some(DriverFixture {
                panic,
                sync_gate: Some((sequence, gate)),
                checkpoint: None,
                checkpoint_task_panic: false,
                roll: None,
            }),
        )
        .await
    }
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(crate) async fn start_checkpoint_fixture(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: Option<KnownProducerAuthority>,
        checkpoint: checkpoint::PublicationFixture,
    ) -> Result<Self, AppendStartFailure> {
        Self::start_inner(
            partition,
            io,
            known,
            Some(DriverFixture {
                panic: None,
                sync_gate: None,
                checkpoint: Some(checkpoint),
                checkpoint_task_panic: false,
                roll: None,
            }),
        )
        .await
    }
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(crate) async fn start_checkpoint_panic_fixture(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: Option<KnownProducerAuthority>,
        checkpoint: checkpoint::PublicationFixture,
        panic_task: bool,
    ) -> Result<Self, AppendStartFailure> {
        Self::start_inner(
            partition,
            io,
            known,
            Some(DriverFixture {
                panic: if panic_task {
                    None
                } else {
                    Some(ActorPanicPoint::DuringCheckpoint)
                },
                sync_gate: None,
                checkpoint: Some(checkpoint),
                checkpoint_task_panic: panic_task,
                roll: None,
            }),
        )
        .await
    }
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(crate) async fn start_roll_fixture(
        partition: PreparedPartition,
        io: Rc<IoAdapter>,
        known: Option<KnownProducerAuthority>,
        fixture: roll::PublicationFixture,
    ) -> Result<Self, AppendStartFailure> {
        Self::start_inner(
            partition,
            io,
            known,
            Some(DriverFixture {
                checkpoint_task_panic: false,
                checkpoint: None,
                panic: None,
                sync_gate: None,
                roll: Some(fixture),
            }),
        )
        .await
    }
    #[cfg(test)]
    pub(crate) fn fixture_committed_roll(&self) -> Option<roll::CommittedRoll> {
        self.mailbox.get().0.lock().unwrap().committed_roll
    }
    #[cfg(test)]
    pub(crate) fn fixture_retired_roll_generation(&self) -> u64 {
        self.mailbox.get().0.lock().unwrap().retired_roll_generation
    }
    #[cfg(test)]
    pub(crate) fn fixture_capacity_refusals(&self) -> u64 {
        self.mailbox.get().0.lock().unwrap().capacity_refusals
    }
    #[cfg(test)]
    pub(crate) fn fixture_retired(&self) -> bool {
        self.mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .gate
            == Gate::Retired
    }
    #[cfg(test)]
    pub(crate) fn fixture_stop(&self) {
        let wake = {
            let mut state = self
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.stop_requested = true;
            state.actor.take()
        };
        wake_terminal(wake);
    }
    #[cfg(test)]
    pub(crate) fn fixture_panic(&self) {
        let wake = {
            let mut state = self
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.panic_requested = true;
            state.actor.take()
        };
        wake_terminal(wake);
    }
    #[cfg(test)]
    pub(super) fn pause_source(
        &self,
        boundary: SourceBoundary,
        gate: crate::io::publication::FixturePublicationGate,
    ) {
        self.mailbox.get().0.lock().unwrap().source_pause = Some((boundary, gate));
    }
    /// Validation reserves its own source-scoped CPU work; this handle's scope
    /// has no operation credit and cannot be used to forge an admitted append.
    #[allow(clippy::result_large_err)]
    pub fn validate_native(
        &self,
        input: SharedBuffer,
        range: Range<usize>,
    ) -> Result<CpuReceipt, (SharedBuffer, Range<usize>, StorageError)> {
        self.scope.validate_native(&self.ctx, input, range)
    }
    pub async fn ready(&self) -> Result<(), AppendError> {
        let guard = {
            let mut s = self
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if s.gate != Gate::Starting {
                return gate_result(s.gate);
            }
            if s.ready_waiting {
                return Err(AppendError::Pressure);
            }
            s.ready_waiting = true;
            ReadyWait {
                mailbox: &self.mailbox,
            }
        };
        let result = poll_fn(|cx| {
            let mut s = self
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if s.gate == Gate::Starting {
                s.ready_waiter = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(gate_result(s.gate))
            }
        })
        .await;
        drop(guard);
        result
    }
    pub(crate) fn startup_evidence(&self) -> Result<StartupStorage, AppendError> {
        self.scope.verify_handle(&self.ctx)?;
        let state = self
            .mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        gate_result(state.gate)?;
        let a = self.scope.authority();
        Ok(StartupStorage {
            shard: self.ctx.shard(),
            identity: self.scope.identity(),
            root: self.scope.root_inode(),
            boot: a.broker_incarnation(),
            operation: a.operation(),
            creation_revision: a.revision(),
            config: self.scope.config(),
            epoch: self.scope.epoch(),
            frontiers: state.frontiers,
        })
    }
    #[cfg(test)]
    pub(crate) fn witness_failure(&self, phase: &'static str, error: &dyn std::fmt::Debug) {
        let frontiers = {
            let Ok(state) = self.mailbox.get().0.try_lock() else {
                return;
            };
            state.frontiers
        };
        crate::bootstrap::produce_failure_fixture(
            &self.ctx,
            &self.scope,
            frontiers,
            false,
            phase,
            error,
            None,
            None,
            None,
        );
    }
    #[cfg(test)]
    pub(crate) fn witness_append_failure(&self, phase: &'static str, error: &AppendError) {
        let frontiers = {
            let Ok(state) = self.mailbox.get().0.try_lock() else {
                return;
            };
            state.frontiers
        };
        crate::bootstrap::produce_failure_fixture(
            &self.ctx,
            &self.scope,
            frontiers,
            false,
            phase,
            error,
            witness_errno(error),
            None,
            None,
        );
    }
    pub fn frontiers(&self) -> AppendFrontiers {
        self.mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .frontiers
    }
    #[allow(clippy::result_large_err)]
    pub fn submit(
        &self,
        proof: ValidatedNative,
        binding: Binding,
        deadline: Instant,
    ) -> Result<AppendTicket, (ValidatedNative, AppendError)> {
        let error = if proof.coordinator().is_some() {
            Some(AppendError::Invalid)
        } else if let Err(e) = self.admission_gate() {
            Some(e)
        } else if deadline <= Instant::now() {
            Some(AppendError::Expired)
        } else if let Err(e) = self.scope.check_native(&self.ctx, &proof, &binding) {
            Some(e.into())
        } else {
            None
        };
        if let Some(error) = error {
            return Err((proof, error));
        }
        let request = Request::Native {
            proof,
            binding,
            deadline,
            intent: None,
        };
        match self.enqueue(request) {
            Ok(ticket) => Ok(AppendTicket(ticket)),
            Err((Request::Native { proof, .. }, e)) => Err((proof, e)),
            Err(_) => unreachable!(),
        }
    }
    #[allow(clippy::result_large_err)]
    pub fn qualify_coordinator(
        &self,
        native: ValidatedNative,
    ) -> Result<CpuReceipt, (ValidatedNative, AppendError)> {
        if let Err(error) = self.scope.check_native_qualification(&self.ctx, &native) {
            return Err((native, error.into()));
        }
        match self.ctx.cpu().submit(
            &self.ctx,
            crate::cpu::CpuWork::QualifyCoordinator { native },
        ) {
            Ok(receipt) => Ok(receipt),
            Err((crate::cpu::CpuWork::QualifyCoordinator { native }, error)) => {
                Err((native, error.into()))
            }
            Err(_) => unreachable!(),
        }
    }
    #[allow(clippy::result_large_err)]
    pub fn submit_coordinator(
        &self,
        qualified: crate::cpu::ValidatedCoordinator,
        binding: Binding,
        deadline: Instant,
    ) -> Result<AppendTicket, (ValidatedNative, AppendError)> {
        let proof = qualified.native;
        if let Err(error) = self.admission_gate().and_then(|()| {
            self.scope
                .check_native(&self.ctx, &proof, &binding)
                .map_err(AppendError::from)
        }) {
            return Err((proof, error));
        }
        if deadline <= Instant::now() {
            return Err((proof, AppendError::Expired));
        }
        match self.enqueue(Request::Native {
            proof,
            binding,
            deadline,
            intent: None,
        }) {
            Ok(ticket) => Ok(AppendTicket(ticket)),
            Err((Request::Native { proof, .. }, error)) => Err((proof, error)),
            Err(_) => unreachable!(),
        }
    }
    pub(crate) fn coordinator_query(&self) -> Result<CoordinatorQueryTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        self.enqueue(Request::CoordinatorQuery)
            .map(CoordinatorQueryTicket)
            .map_err(|(_, e)| e)
    }
    pub(crate) fn coordinator_intent(&self) -> Result<CoordinatorIntentTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        self.enqueue(Request::CoordinatorPrepare)
            .map(CoordinatorIntentTicket)
            .map_err(|(_, e)| e)
    }
    pub(crate) fn submit_coordinator_intent(
        &self,
        qualified: crate::cpu::ValidatedCoordinator,
        intent: CoordinatorIntent,
        binding: Binding,
        deadline: Instant,
    ) -> Result<AppendTicket, AppendError> {
        let proof = qualified.native;
        self.admission_gate().and_then(|()| {
            self.scope
                .check_native(&self.ctx, &proof, &binding)
                .map_err(AppendError::from)
        })?;
        self.enqueue(Request::Native {
            proof,
            binding,
            deadline,
            intent: Some(intent.seal),
        })
        .map(AppendTicket)
        .map_err(|(_request, e)| e)
    }
    pub fn coordinator_state(&self) -> Result<CoordinatorStateTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        self.enqueue(Request::CoordinatorState)
            .map(CoordinatorStateTicket)
            .map_err(|(_, error)| error)
    }
    pub fn flush(&self) -> Result<FlushTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        self.enqueue(Request::Flush)
            .map(FlushTicket)
            .map_err(|(_, e)| e)
    }
    /// Reads one whole containing native batch from a captured L/C view.
    /// Requests at C return an empty response; speculative A is never exposed.
    pub fn readback(&self, offset: i64) -> Result<ReadbackTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        self.enqueue(Request::Readback(offset))
            .map(ReadbackTicket)
            .map_err(|(_, e)| e)
    }
    #[cfg(test)]
    pub(crate) fn position_busy(&self) -> Option<(bool, bool, bool)> {
        self.mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .position_busy
    }
    pub fn position(&self, query: readback::PositionQuery) -> Result<ReadbackTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        self.enqueue(Request::Position(query))
            .map(ReadbackTicket)
            .map_err(|(_, e)| e)
    }
    /// Publishes an exact committed checkpoint below Serving. The operation UUID
    /// identifies this request; the engine alone reserves generations/revisions.
    pub fn checkpoint(&self, operation: [u8; 16]) -> Result<CheckpointTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        if operation == [0; 16] {
            return Err(AppendError::Invalid);
        }
        self.enqueue(Request::Checkpoint(operation))
            .map(CheckpointTicket)
            .map_err(|(_, e)| e)
    }
    /// Roll the active content segment through the same durable maintenance slot.
    pub fn roll(&self, operation: [u8; 16]) -> Result<RollTicket, AppendError> {
        self.admission_gate()?;
        self.scope.verify_handle(&self.ctx)?;
        if operation == [0; 16] {
            return Err(AppendError::Invalid);
        }
        self.enqueue(Request::Roll(operation))
            .map(RollTicket)
            .map_err(|(_, e)| e)
    }
    fn admission_gate(&self) -> Result<(), AppendError> {
        if self.ctx.is_closing() {
            return Err(AppendError::Closed);
        }
        let gate = self
            .mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .gate;
        gate_result(gate)
    }
    #[allow(clippy::result_large_err)]
    fn enqueue(&self, request: Request) -> Result<Ticket, (Request, AppendError)> {
        // This is before membership: refusal returns the exact native source.
        // No reference control is acquired by the actor after acceptance.
        let reference = match self.mailbox.try_clone() {
            Ok(r) => r,
            Err(_) => return Err((request, AppendError::Pressure)),
        };
        if self.ctx.is_closing() {
            return Err((request, AppendError::Closed));
        }
        let (slot, generation, wake) = {
            let mut s = self
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let error = match s.gate {
                Gate::Starting => Some(AppendError::NotReady),
                Gate::Running => None,
                Gate::Offline => Some(AppendError::Offline),
                Gate::Closing | Gate::Retired => Some(AppendError::Closed),
            };
            if let Some(e) = error {
                return Err((request, e));
            }
            let Some(index) = s
                .slots
                .iter()
                .position(|s| matches!(s.state, SlotState::Empty))
            else {
                return Err((request, AppendError::Pressure));
            };
            let Some(order) = s.next_order.checked_add(1) else {
                return Err((request, AppendError::Closed));
            };
            let Some(generation) = s.slots[index].generation.checked_add(1) else {
                return Err((request, AppendError::Closed));
            };
            s.next_order = order;
            s.slots[index] = Slot {
                kind: match &request {
                    Request::CoordinatorPrepare => ReplyKind::CoordinatorPrepared,
                    Request::CoordinatorQuery => ReplyKind::CoordinatorQuery,
                    Request::Native { .. } => ReplyKind::Native,
                    Request::Flush => ReplyKind::Flush,
                    Request::CoordinatorState => ReplyKind::CoordinatorState,
                    Request::Readback(_) | Request::Position(_) => ReplyKind::Readback,
                    Request::Checkpoint(_) => ReplyKind::Checkpoint,
                    Request::Roll(_) => ReplyKind::Roll,
                },
                generation,
                order,
                interested: true,
                state: SlotState::Queued(request),
                waiter: None,
            };
            (index, generation, s.actor.take())
        };
        if let Some(w) = wake {
            w.wake();
        }
        Ok(Ticket {
            mailbox: reference,
            slot,
            generation,
            finished: false,
        })
    }
}
fn gate_result(gate: Gate) -> Result<(), AppendError> {
    match gate {
        Gate::Running => Ok(()),
        Gate::Starting => Err(AppendError::NotReady),
        Gate::Offline => Err(AppendError::Offline),
        Gate::Closing | Gate::Retired => Err(AppendError::Closed),
    }
}
struct ReadyWait<'a> {
    mailbox: &'a LeasedArc<Mailbox>,
}
impl Drop for ReadyWait<'_> {
    fn drop(&mut self) {
        let mut state = self
            .mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.ready_waiting = false;
        state.ready_waiter = None;
    }
}
impl Ticket {
    fn poll_reply(&mut self, cx: &mut Context<'_>) -> Poll<Reply> {
        assert!(!self.finished, "completed append ticket");
        let mut s = self
            .mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let slot = &mut s.slots[self.slot];
        assert_eq!(slot.generation, self.generation, "append ticket generation");
        if matches!(slot.state, SlotState::Done(_)) {
            let SlotState::Done(reply) = std::mem::replace(&mut slot.state, SlotState::Empty)
            else {
                unreachable!()
            };
            slot.interested = false;
            slot.waiter = None;
            self.finished = true;
            Poll::Ready(reply)
        } else {
            slot.waiter = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let wake = {
            let mut s = self
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let slot = &mut s.slots[self.slot];
            if slot.generation != self.generation {
                return;
            }
            slot.interested = false;
            slot.waiter = None;
            if matches!(slot.state, SlotState::Done(_)) {
                slot.state = SlotState::Empty;
            }
            s.actor.take()
        };
        if let Some(w) = wake {
            w.wake();
        }
    }
}
impl Future for AppendTicket {
    type Output = Result<CommittedAppend, AppendRejection>;
    #[allow(clippy::result_large_err)] // Returns precharged original ownership.
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|r| match r {
            Reply::Native(r) => r,
            _ => unreachable!(),
        })
    }
}
impl Future for CoordinatorQueryTicket {
    type Output = Result<CoordinatorQuery, AppendError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|r| match r {
            Reply::CoordinatorQuery(r) => r,
            _ => unreachable!(),
        })
    }
}
impl Future for CoordinatorIntentTicket {
    type Output = Result<CoordinatorIntent, AppendError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|r| match r {
            Reply::CoordinatorPrepared(r) => r,
            _ => unreachable!(),
        })
    }
}
impl Future for CoordinatorStateTicket {
    type Output = Result<crate::coordinator::CommittedState, AppendError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|reply| match reply {
            Reply::CoordinatorState(result) => result,
            _ => unreachable!(),
        })
    }
}
impl Future for FlushTicket {
    type Output = Result<AppendFrontiers, AppendError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|r| match r {
            Reply::Flush(r) => r,
            _ => unreachable!(),
        })
    }
}

impl Future for CheckpointTicket {
    type Output = Result<checkpoint::CommittedCheckpoint, AppendError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|reply| match reply {
            Reply::Checkpoint(result) => result,
            _ => unreachable!(),
        })
    }
}
impl Future for RollTicket {
    type Output = Result<roll::CommittedRoll, AppendError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|reply| match reply {
            Reply::Roll(result) => result,
            _ => unreachable!(),
        })
    }
}
impl Future for ReadbackTicket {
    type Output = Result<CommittedReadback, AppendError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_reply(cx).map(|r| match r {
            Reply::Readback(r) => r,
            _ => unreachable!(),
        })
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ActorPanicPoint {
    BeforeInitialDispatch,
    AfterMembership,
    BeforeIo(u64),
    DuringIo(u64),
    DuringCheckpoint,
}
#[cfg(test)]
struct DriverFixture {
    roll: Option<roll::PublicationFixture>,
    checkpoint_task_panic: bool,
    checkpoint: Option<checkpoint::PublicationFixture>,
    panic: Option<ActorPanicPoint>,
    sync_gate: Option<(u64, crate::io::append_parts::qualification::SyncGate)>,
}
fn actor_frame_size() -> usize {
    fn frame_size<F: Future>(_: impl FnOnce(Driver) -> F) -> usize {
        size_of::<F>()
    }
    frame_size(Driver::run)
}
type RunningActor = Pin<Box<dyn Future<Output = Result<(), WorkerError>>>>;
#[allow(clippy::large_enum_variant)] // One union of precharged startup representations.
enum ActorStart {
    Initial(InitialDriver),
    Recovered(InitialDriver<CanonicalCustody>),
}
struct ActorTask {
    driver: Option<ActorStart>,
    running: Option<RunningActor>,
}
// Keep the funded startup union and Driver::run construction frame off every
// running poll. In particular, nested framing preflight must not share this
// sizeable stack frame with the physical writer's running future.
#[inline(never)]
fn start_actor(task: &mut ActorTask) -> RunningActor {
    let driver = match task.driver.take().expect("single actor start") {
        ActorStart::Initial(driver) => driver.activate(),
        ActorStart::Recovered(driver) => driver.into_running(|core| core),
    };
    let future = driver.run();
    assert_eq!(
        size_of_val(&future),
        actor_frame_size(),
        "bounded funded actor frame"
    );
    Box::pin(future)
}
impl Future for ActorTask {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.running.is_none() {
            self.running = Some(start_actor(&mut self));
            // Start polling only after the startup helper's stack has unwound.
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.running.as_mut().unwrap().as_mut().poll(cx)
    }
}

pub(super) fn start_failure(
    mut core: Core<PreparedPartition>,
    initial: Option<Group>,
    error: AppendError,
) -> AppendStartFailure {
    if let Some(mut initial) = initial {
        if let Some(epoch) = initial.epoch.take() {
            assert!(
                core.epochs.cancel_unattempted(epoch).is_ok(),
                "startup epoch never dispatched"
            );
        }
        drop(initial);
    }
    match core.into_start_failure(error) {
        Ok(f) => f,
        Err(_) => unreachable!("startup failure before any physical write or native acceptance"),
    }
}
#[allow(clippy::large_enum_variant)] // Both alternatives are charged in the fixed actor frame.
enum Flight {
    Cpu {
        receipt: CpuReceipt,
        io: AppendPartsBuilder,
        growth: OwnedGrowthClaim,
        publish: PublishedGroup,
    },
    Io {
        receipt: Receipt<AppendPartsCompletion>,
        publish: PublishedGroup,
    },
}
impl Flight {
    fn begin(group: Group, ctx: &ShardContext) -> Self {
        let publish = PublishedGroup {
            source_generation: group.source_generation,
            committed_broker_time: group.committed_broker_time,
            context: group.cpu.context(),
            frame_count: group.cpu.frame_count(),
            effects: group.effects,
            effect_count: group.effect_count,
            epoch: group.epoch,
            batches: group.batches,
            _credit: group._credit,
        };
        Self::Cpu {
            receipt: group.cpu.freeze_and_dispatch(ctx),
            io: group.io,
            growth: group.growth,
            publish,
        }
    }
    fn sequence(&self) -> u64 {
        match self {
            Self::Cpu { publish, .. } | Self::Io { publish, .. } => publish.context.group_sequence,
        }
    }
}
#[allow(clippy::large_enum_variant)] // One charged actor event operand, no per-event allocation.
enum Event {
    Cpu(CpuCompletion),
    Io(Result<AppendPartsCompletion, IoError>),
    Request(usize, Request),
    Timer,
    ExpiryStep,
    Stop,
    Admission,
    ReadDone(Result<Result<CommittedReadback, AppendError>, IoError>),
    CheckpointStep,
    CheckpointCpu(CpuCompletion),
    CheckpointIo(Result<checkpoint::PublicationOutcome, IoError>),
    CheckpointRetired(Result<(), AppendError>),
    InternalCheckpointPrepare,
    RollDue,
    RollStep,
    RollCpu(CpuCompletion),
    RollIo(Result<roll::RollPublicationOutcome, IoError>),
    RollRetired(Result<(), AppendError>),
}
#[allow(clippy::large_enum_variant)] // Fixed actor cursor retains original pre-admission authority.
enum AdmissionWork {
    Readback(usize, readback::ReadbackCursor),
    ReadReady(usize, readback::ReadbackSelection),
    Lookup(usize, AdmissionCursor),
    Ready(usize, AdmissionReady),
    History {
        index: usize,
        pid: i64,
        epoch: i16,
        retry: crate::codec::state::RetryRange,
        sequence: u64,
        batch: usize,
    },
}
struct MailboxRetirement {
    mailbox: LeasedArc<Mailbox>,
    scope: AdmissionScope,
    ctx: ShardContext,
    active: bool,
}
impl Drop for MailboxRetirement {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let _ = self.scope.fence_handle(&self.ctx);
        let ready = {
            let mut state = self
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.gate = Gate::Offline;
            state.ready_waiter.take()
        };
        wake_terminal(ready);
        for index in 0..MEMBERS {
            let wake = {
                let mut state = self
                    .mailbox
                    .get()
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let slot = &mut state.slots[index];
                if matches!(slot.state, SlotState::Empty | SlotState::Done(_)) {
                    continue;
                }
                let previous = std::mem::replace(&mut slot.state, SlotState::Processing);
                let reply = match previous {
                    SlotState::Queued(Request::Native { proof, .. }) => {
                        Reply::Native(Err(AppendRejection {
                            error: AppendError::Offline,
                            native: Some(proof),
                        }))
                    }
                    _ => match slot.kind {
                        ReplyKind::Native => Reply::Native(Err(AppendRejection {
                            error: AppendError::Offline,
                            native: None,
                        })),
                        ReplyKind::Flush => Reply::Flush(Err(AppendError::Offline)),
                        ReplyKind::CoordinatorQuery => {
                            Reply::CoordinatorQuery(Err(AppendError::Offline))
                        }
                        ReplyKind::CoordinatorPrepared => {
                            Reply::CoordinatorPrepared(Err(AppendError::Offline))
                        }
                        ReplyKind::CoordinatorState => {
                            Reply::CoordinatorState(Err(AppendError::Offline))
                        }
                        ReplyKind::Readback => Reply::Readback(Err(AppendError::Offline)),
                        ReplyKind::Checkpoint => Reply::Checkpoint(Err(AppendError::Offline)),
                        ReplyKind::Roll => Reply::Roll(Err(AppendError::Offline)),
                    },
                };
                if slot.interested {
                    slot.state = SlotState::Done(reply);
                    slot.waiter.take()
                } else {
                    slot.state = SlotState::Empty;
                    None
                }
            };
            wake_terminal(wake);
        }
    }
}
fn wake_terminal(wake: Option<Waker>) {
    if let Some(wake) = wake {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake.wake()));
    }
}
// The actor precharges this complete inline state before acceptance. Boxing
// retirement would introduce an allocation after the durable publication.
#[allow(clippy::large_enum_variant)]
enum MaintenanceWork {
    CheckpointDraining {
        index: Option<usize>,
        preparation: checkpoint::CapturePreparation,
    },
    CheckpointCapturing {
        index: Option<usize>,
        capture: checkpoint::ActiveCapture,
    },
    CheckpointCpu {
        index: Option<usize>,
        receipt: CpuReceipt,
        context: checkpoint::CaptureContext,
    },
    CheckpointRebasing {
        index: Option<usize>,
        encoded: crate::cpu::EncodedCheckpoint,
        context: checkpoint::CaptureContext,
        restore: crate::coordinator::owner::SnapshotRestore,
    },
    CheckpointIo {
        index: Option<usize>,
        receipt: Receipt<checkpoint::PublicationOutcome>,
    },
    CheckpointRetiring {
        retirement: checkpoint::Retirement,
    },
    RollDraining {
        index: Option<usize>,
        preparation: roll::RollCapturePreparation,
    },
    RollCapturing {
        index: Option<usize>,
        capture: roll::ActiveRollCapture,
    },
    RollCpu {
        index: Option<usize>,
        receipt: CpuReceipt,
        context: roll::RollCaptureContext,
    },
    RollIo {
        index: Option<usize>,
        receipt: Receipt<roll::RollPublicationOutcome>,
    },
    RollRetiring {
        retirement: roll::Retirement,
    },
}
impl MaintenanceWork {
    fn blocks_native(&self, coordinator: bool) -> bool {
        (coordinator
            && matches!(
                self,
                Self::CheckpointCpu { .. }
                    | Self::CheckpointRebasing { .. }
                    | Self::CheckpointIo { .. }
                    | Self::CheckpointRetiring { .. }
            ))
            || matches!(
                self,
                Self::CheckpointDraining { .. }
                    | Self::CheckpointCapturing { .. }
                    | Self::RollDraining { .. }
                    | Self::RollCapturing { .. }
                    | Self::RollCpu { .. }
                    | Self::RollIo { .. }
                    | Self::RollRetiring { .. }
            )
    }
}
// An Offline actor retains the one attempted maintenance domain, never two
// independent copies of the large physical outcome union.
#[allow(clippy::large_enum_variant, dead_code)] // Fixed payloads remain owned until actor teardown.
enum FailedMaintenance {
    Checkpoint(checkpoint::PublicationOutcome),
    Roll(roll::RollPublicationOutcome),
}
type ReadFlight = (usize, bool, Receipt<Result<CommittedReadback, AppendError>>);
struct Driver {
    core: Core,
    retirement: MailboxRetirement,
    stop: Stop,
    timer: CollectionTimer,
    collecting: Option<Group>,
    flight: Option<Flight>,
    startup: Option<Group>,
    retired: Option<(PublishedGroup, Option<AppendPartsCompletion>)>,
    following_context: Option<FrameGroupContext>,
    admission: Option<AdmissionWork>,
    read_flight: Option<ReadFlight>,
    scan_hint: Option<segment_scan::Hint>,
    read_source: Option<SegmentKey>,
    rolled_source: Option<SegmentKey>,
    maintenance_source: Option<SegmentKey>,
    source_retirement_wait: bool,
    maintenance: Option<MaintenanceWork>,
    failed_maintenance: Option<FailedMaintenance>,
    #[cfg(test)]
    checkpoint_fixture: Option<checkpoint::PublicationFixture>,
    #[cfg(test)]
    roll_fixture: Option<roll::PublicationFixture>,
    #[cfg(test)]
    checkpoint_task_panic: bool,
    #[cfg(test)]
    panic_point: Option<ActorPanicPoint>,
    #[cfg(test)]
    sync_gate: Option<(u64, crate::io::append_parts::qualification::SyncGate)>,
    force_flush: bool,
    timer_ready: bool,
    collection_deadline: Option<Instant>,
    roll_deadline: Option<Instant>,
    expiry_deadline: Option<Instant>,
    expiry_cursor: Option<usize>,
    expiry_yield_native: bool,
    timer_armed: Option<Instant>,
    roll_due: bool,
    roll_admission_wait: bool,
    initial: bool,
    closing: bool,
    coordinator_sequence: u32,
}
// Startup retains only actually preclaimed fields. In particular, it does not
// materialize the running actor's large empty flight/checkpoint unions on the
// preflight stack. This type has no IO-driving methods.
struct InitialDriver<P = InitialInventory> {
    core: Core<P>,
    retirement: MailboxRetirement,
    stop: Stop,
    timer: CollectionTimer,
    startup: Option<Group>,
    #[cfg(test)]
    checkpoint_fixture: Option<checkpoint::PublicationFixture>,
    #[cfg(test)]
    roll_fixture: Option<roll::PublicationFixture>,
    #[cfg(test)]
    checkpoint_task_panic: bool,
    #[cfg(test)]
    panic_point: Option<ActorPanicPoint>,
    #[cfg(test)]
    sync_gate: Option<(u64, crate::io::append_parts::qualification::SyncGate)>,
}
impl InitialDriver {
    fn activate(self) -> Driver {
        self.into_running(Core::activate)
    }
}
impl<P> InitialDriver<P> {
    fn into_running(self, activate: impl FnOnce(Core<P>) -> Core) -> Driver {
        let initial = self.startup.is_some();
        Driver {
            core: activate(self.core),
            retirement: self.retirement,
            stop: self.stop,
            timer: self.timer,
            startup: self.startup,
            collecting: None,
            flight: None,
            retired: None,
            following_context: None,
            admission: None,
            read_flight: None,
            scan_hint: None,
            read_source: None,
            rolled_source: None,
            maintenance_source: None,
            source_retirement_wait: false,
            maintenance: None,
            failed_maintenance: None,
            #[cfg(test)]
            checkpoint_fixture: self.checkpoint_fixture,
            #[cfg(test)]
            roll_fixture: self.roll_fixture,
            #[cfg(test)]
            checkpoint_task_panic: self.checkpoint_task_panic,
            #[cfg(test)]
            panic_point: self.panic_point,
            #[cfg(test)]
            sync_gate: self.sync_gate,
            force_flush: false,
            timer_ready: false,
            collection_deadline: None,
            roll_deadline: None,
            expiry_deadline: None,
            expiry_cursor: None,
            expiry_yield_native: false,
            timer_armed: None,
            roll_due: false,
            roll_admission_wait: false,
            initial,
            closing: false,
            coordinator_sequence: 0,
        }
    }
}
fn checkpoint_preflight_refusal(error: &AppendError) -> bool {
    matches!(
        error,
        AppendError::Pressure
            | AppendError::Closed
            | AppendError::Cpu(CpuFailure::Pressure | CpuFailure::Closed)
            | AppendError::Io(IoError::Admission(_) | IoError::Closed)
            | AppendError::Ownership(StorageError::Pressure(_) | StorageError::Closed)
    )
}
const ROLL_CAPACITY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);
fn roll_capacity_refusal(error: &AppendError) -> bool {
    matches!(
        error,
        AppendError::Pressure
            | AppendError::Cpu(CpuFailure::Pressure)
            | AppendError::Io(IoError::Admission(
                crate::resources::ReserveError::Exhausted
            ))
            | AppendError::Ownership(StorageError::Pressure(
                crate::resources::ReserveError::Exhausted
            ))
    )
}
#[cfg(test)]
fn witness_errno(error: &AppendError) -> Option<i32> {
    match error {
        AppendError::Io(
            IoError::System(error) | IoError::ExistingSynchronization { error, .. },
        ) => error.raw_os_error(),
        _ => None,
    }
}
impl Driver {
    #[cfg(test)]
    fn witness_failure(
        &self,
        phase: &'static str,
        error: &dyn std::fmt::Debug,
        errno: Option<i32>,
        order: Option<u64>,
    ) {
        crate::bootstrap::produce_failure_fixture(
            &self.retirement.ctx,
            &self.retirement.scope,
            self.core.frontiers,
            true,
            phase,
            error,
            errno,
            self.flight.as_ref().map(Flight::sequence),
            order,
        );
    }
    fn refresh_timer(&mut self) {
        let deadline = [
            self.collection_deadline,
            self.roll_deadline,
            self.expiry_deadline,
        ]
        .into_iter()
        .flatten()
        .min();
        if deadline != self.timer_armed {
            self.timer.disarm();
            self.timer_armed = deadline;
            if let Some(deadline) = deadline {
                self.timer.arm(deadline);
            }
        }
    }
    fn park_automatic_roll(&mut self, error: Option<&AppendError>) {
        self.roll_admission_wait = true;
        let inventory = &self.core.partition.inventory;
        let structural_limit = self.core.coordinator.is_none()
            && (inventory.len() >= 512 || inventory.len() >= inventory.capacity());
        let retry = self.roll_due
            && !self.closing
            && !structural_limit
            && error.is_some_and(roll_capacity_refusal);
        self.roll_deadline = if retry {
            Instant::now().checked_add(ROLL_CAPACITY_RETRY)
        } else {
            None
        };
        #[cfg(test)]
        if retry {
            let mut state = self.retirement.mailbox.get().0.lock().unwrap();
            state.capacity_refusals = state.capacity_refusals.saturating_add(1);
        }
        self.refresh_timer();
    }
    fn reply_checkpoint_preflight(&mut self, index: Option<usize>, error: AppendError) {
        if index.is_none() {
            self.park_automatic_roll(Some(&error));
        }
        self.reply_checkpoint(index, Err(error));
    }
    fn reply_roll_preflight(&mut self, index: Option<usize>, error: AppendError) {
        if index.is_none() {
            self.park_automatic_roll(Some(&error));
        }
        self.reply_roll(index, Err(error));
    }
    fn schedule_expiry(&mut self) -> Result<(), AppendError> {
        let idle = self
            .core
            .partition
            .owner()
            .context()
            .config()
            .raw()
            .topic
            .producer_expiration_ms;
        self.expiry_deadline = Some(
            Instant::now()
                .checked_add(std::time::Duration::from_millis(idle.clamp(1, 1000)))
                .ok_or(AppendError::Invalid)?,
        );
        self.refresh_timer();
        Ok(())
    }
    fn can_scan_expiry(&self) -> bool {
        self.expiry_cursor.is_some()
            && self.expiry_deadline.is_none()
            && !self.expiry_yield_native
            && !self.initial
            && !self.closing
            && self.flight.is_none()
            && self.collecting.is_none()
            && self.admission.is_none()
            && self.maintenance.is_none()
    }
    fn step_expiry(&mut self) -> Result<(), AppendError> {
        if !self.can_scan_expiry() {
            return Ok(());
        }
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(self.core.broker_time)
            .max(self.core.broker_time);
        let idle = self
            .core
            .partition
            .owner()
            .context()
            .config()
            .raw()
            .topic
            .producer_expiration_ms;
        let candidate = self.core.producers.scan_expiry(
            self.expiry_cursor.as_mut().expect("active sweep"),
            time,
            idle,
        );
        self.expiry_yield_native = true;
        match candidate {
            Ok(Some((key, state))) => match self.core.expiry_group(key, state, time) {
                Ok(group) => {
                    self.collecting = Some(group);
                    self.freeze()?;
                }
                Err(error)
                    if checkpoint_preflight_refusal(&error)
                        || matches!(
                            error,
                            AppendError::Reducer(ReducerError::Pressure | ReducerError::Busy)
                        ) =>
                {
                    self.schedule_expiry()?
                }
                Err(error) => return Err(error),
            },
            Ok(None) => (),
            Err(ReducerError::Pressure | ReducerError::Busy) => self.schedule_expiry()?,
            Err(error) => return Err(error.into()),
        }
        if self
            .expiry_cursor
            .is_some_and(|n| n >= self.core.producers.capture_slot_capacity())
        {
            self.expiry_cursor = None;
            self.schedule_expiry()?;
        }
        Ok(())
    }
    fn observe_roll_trigger(&mut self) -> Result<(), AppendError> {
        let row = self
            .core
            .partition
            .inventory
            .row(self.core.partition.writer.source)
            .ok_or(AppendError::Invalid)?;
        // EpochStart/control-only groups do not start the content age clock.
        if self.core.frontiers.c <= row.header().base_offset {
            return Ok(());
        }
        let topic = &self.core.partition.owner().context().config().raw().topic;
        if self.core.partition.writer.byte_position >= topic.segment_bytes {
            self.roll_due = true;
            self.roll_deadline = None;
            self.roll_admission_wait = false;
        } else if self.roll_deadline.is_none() && !self.roll_due {
            self.roll_deadline = Some(
                Instant::now()
                    .checked_add(std::time::Duration::from_millis(topic.segment_ms))
                    .ok_or(AppendError::Invalid)?,
            );
        }
        self.refresh_timer();
        Ok(())
    }
    fn start_automatic_roll(&mut self) -> Result<(), AppendError> {
        if self.core.coordinator.is_some() && self.core.partition.inventory.len() >= 2 {
            // A checkpoint can reclaim exactly one oldest source only once a
            // committed command anchor survives it. Control-only successors
            // cannot make progress and must never schedule a checkpoint loop.
            let anchor = self.core.partition.committed.source;
            if self
                .core
                .partition
                .inventory
                .lower_generation_index(anchor.generation())
                == 0
            {
                self.park_automatic_roll(None);
                return Ok(());
            }
            let mut operation = self.core.automatic_roll_operation()?;
            operation[0] ^= 0x43;
            match self.core.prepare_checkpoint_capture(operation) {
                Ok(preparation) => {
                    if self
                        .collecting
                        .as_ref()
                        .is_some_and(|group| group.cpu.frame_count() != 0)
                    {
                        self.force_flush = true;
                    }
                    self.maintenance = Some(MaintenanceWork::CheckpointDraining {
                        index: None,
                        preparation,
                    });
                }
                Err(error)
                    if checkpoint_preflight_refusal(&error)
                        || matches!(error, AppendError::Invalid | AppendError::NotReady) =>
                {
                    self.park_automatic_roll(Some(&error));
                }
                Err(_error) => {
                    #[cfg(test)]
                    self.witness_failure(
                        "automatic-checkpoint-capture",
                        &_error,
                        witness_errno(&_error),
                        None,
                    );
                    return Err(AppendError::Offline);
                }
            }
            return Ok(());
        }

        let operation = match self.core.automatic_roll_operation() {
            Ok(operation) => operation,
            Err(AppendError::Invalid) => {
                self.park_automatic_roll(None);
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        match self.core.prepare_roll_capture(operation) {
            Ok(preparation) => {
                if self
                    .collecting
                    .as_ref()
                    .is_some_and(|group| group.cpu.frame_count() != 0)
                {
                    self.force_flush = true;
                }
                self.maintenance = Some(MaintenanceWork::RollDraining {
                    index: None,
                    preparation,
                });
            }
            Err(error)
                if checkpoint_preflight_refusal(&error)
                    || matches!(error, AppendError::Invalid | AppendError::NotReady) =>
            {
                self.park_automatic_roll(Some(&error));
            }
            Err(_error) => {
                #[cfg(test)]
                self.witness_failure(
                    "automatic-roll-capture",
                    &_error,
                    witness_errno(&_error),
                    None,
                );
                return Err(AppendError::Offline);
            }
        }
        Ok(())
    }
    async fn step_checkpoint(&mut self) -> Result<(), AppendError> {
        let work = self.maintenance.take().ok_or(AppendError::Invalid)?;
        match work {
            MaintenanceWork::CheckpointDraining { index, preparation } => {
                if self.closing {
                    self.reply_checkpoint(index, Err(AppendError::Closed));
                    return Ok(());
                }
                match preparation.begin(&mut self.core).await {
                    Ok(capture) => {
                        self.maintenance =
                            Some(MaintenanceWork::CheckpointCapturing { index, capture })
                    }
                    Err(error) => {
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply_checkpoint_preflight(index, error);
                        if fatal {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            MaintenanceWork::CheckpointCapturing { index, mut capture } => {
                #[cfg(test)]
                self.pause_source(SourceBoundary::CheckpointCapture).await?;
                if self.closing {
                    self.reply_checkpoint(index, Err(AppendError::Closed));
                    return Ok(());
                }
                match capture.step(&self.core) {
                    Ok(false) => {
                        self.maintenance =
                            Some(MaintenanceWork::CheckpointCapturing { index, capture })
                    }
                    Ok(true) => match capture.dispatch(&self.core) {
                        Ok((receipt, context)) => {
                            self.maintenance = Some(MaintenanceWork::CheckpointCpu {
                                index,
                                receipt,
                                context,
                            })
                        }
                        Err(error) => {
                            let fatal = !checkpoint_preflight_refusal(&error);
                            self.reply_checkpoint_preflight(index, error);
                            if fatal {
                                return Err(AppendError::Offline);
                            }
                        }
                    },
                    Err(error) => {
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply_checkpoint_preflight(index, error);
                        if fatal {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            MaintenanceWork::CheckpointRebasing {
                index,
                encoded,
                mut context,
                mut restore,
            } => {
                if self.closing {
                    self.reply_checkpoint(index, Err(AppendError::Closed));
                    return Ok(());
                }
                let ctx = self.core.partition.owner().context();
                let result = restore.step(ctx).map_err(checkpoint::coordinator_error);
                match result {
                    Ok(false) => {
                        self.maintenance = Some(MaintenanceWork::CheckpointRebasing {
                            index,
                            encoded,
                            context,
                            restore,
                        })
                    }
                    Ok(true) => match restore
                        .finish_rebase(ctx)
                        .map_err(checkpoint::coordinator_error)
                    {
                        Ok(root) => {
                            if let Err(error) = context.complete_rebase(root, &encoded, ctx) {
                                self.reply_checkpoint_preflight(index, error);
                            } else {
                                #[cfg(test)]
                                self.pause_source(SourceBoundary::CheckpointPrepublication)
                                    .await?;
                                #[cfg(test)]
                                if self.closing
                                    || self
                                        .retirement
                                        .mailbox
                                        .get()
                                        .0
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .stop_requested
                                {
                                    self.reply_checkpoint(index, Err(AppendError::Closed));
                                    return Ok(());
                                }
                                self.checkpoint_encoded_ready(index, context, encoded)?;
                            }
                        }
                        Err(error) => {
                            let fatal = !checkpoint_preflight_refusal(&error);
                            self.reply_checkpoint_preflight(index, error);
                            if fatal {
                                return Err(AppendError::Offline);
                            }
                        }
                    },
                    Err(error) => {
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply_checkpoint_preflight(index, error);
                        if fatal {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            _ => return Err(AppendError::Invalid),
        }
        Ok(())
    }
    fn checkpoint_cpu_done(&mut self, completed: CpuCompletion) -> Result<(), AppendError> {
        let Some(MaintenanceWork::CheckpointCpu { index, context, .. }) = self.maintenance.take()
        else {
            return Err(AppendError::Invalid);
        };
        let encoded = match completed.into_value(self.core.partition.owner().context()) {
            Ok(CpuValue::Checkpoint(Ok(encoded))) => encoded,
            Ok(CpuValue::Checkpoint(Err(error)) | CpuValue::Failed(error)) | Err(error) => {
                let fatal = !matches!(error, CpuFailure::Pressure | CpuFailure::Closed);
                self.reply_checkpoint_preflight(index, error.into());
                return if fatal {
                    Err(AppendError::Offline)
                } else {
                    Ok(())
                };
            }
            _ => return Err(AppendError::Invalid),
        };
        let mut context = context;
        match context.begin_rebase(&self.core, &encoded) {
            Ok(Some(restore)) => {
                self.maintenance = Some(MaintenanceWork::CheckpointRebasing {
                    index,
                    encoded,
                    context,
                    restore,
                });
                Ok(())
            }
            Ok(None) => self.checkpoint_encoded_ready(index, context, encoded),
            Err(error) => {
                let fatal = !checkpoint_preflight_refusal(&error);
                self.reply_checkpoint_preflight(index, error);
                if fatal {
                    Err(AppendError::Offline)
                } else {
                    Ok(())
                }
            }
        }
    }
    fn checkpoint_encoded_ready(
        &mut self,
        index: Option<usize>,
        context: checkpoint::CaptureContext,
        encoded: crate::cpu::EncodedCheckpoint,
    ) -> Result<(), AppendError> {
        match self.core.plan_checkpoint_publication(
            context,
            encoded,
            #[cfg(test)]
            self.checkpoint_fixture.take(),
            #[cfg(test)]
            self.checkpoint_task_panic,
        ) {
            Ok(plan) => {
                self.maintenance = Some(MaintenanceWork::CheckpointIo {
                    index,
                    receipt: plan.execute(),
                })
            }
            Err(error) => {
                let fatal = !checkpoint_preflight_refusal(&error);
                self.reply_checkpoint_preflight(index, error);
                if fatal {
                    return Err(AppendError::Offline);
                }
            }
        }
        Ok(())
    }
    async fn checkpoint_io_done(
        &mut self,
        completed: Result<checkpoint::PublicationOutcome, IoError>,
    ) -> Result<(), AppendError> {
        let Some(MaintenanceWork::CheckpointIo { index, .. }) = self.maintenance.take() else {
            return Err(AppendError::Invalid);
        };
        let outcome = match completed {
            Ok(outcome) => outcome,
            Err(_error) => {
                // An accepted metadata task lost its terminal outcome. Its
                // durable prefix is unknown; this is an Offline operation,
                // never a reversible preflight refusal.
                self.reply_checkpoint(index, Err(AppendError::Offline));
                return Err(AppendError::Offline);
            }
        };
        match self.core.install_checkpoint(outcome).await {
            Ok((committed, retirement)) => {
                // Atomic install transferred only these exact excluded source
                // responsibilities to the accepted removal lane. Read-flight
                // aliases remain live and delay its actual-close witness.
                for source in [
                    &mut self.read_source,
                    &mut self.maintenance_source,
                    &mut self.rolled_source,
                ] {
                    if source.is_some_and(|key| retirement.excludes(key)) {
                        *source = None;
                    }
                }
                self.reply_checkpoint(index, Ok(committed));
                self.maintenance = Some(MaintenanceWork::CheckpointRetiring { retirement });
            }
            Err((outcome, error)) => {
                self.failed_maintenance = Some(FailedMaintenance::Checkpoint(outcome));
                self.reply_checkpoint(index, Err(error));
                return Err(AppendError::Offline);
            }
        }
        Ok(())
    }
    fn step_roll(&mut self) -> Result<(), AppendError> {
        let work = self.maintenance.take().ok_or(AppendError::Invalid)?;
        match work {
            MaintenanceWork::RollDraining { index, preparation } => {
                if self.closing {
                    self.reply_roll(index, Err(AppendError::Closed));
                    return Ok(());
                }
                match preparation.begin(&self.core) {
                    Ok(capture) => {
                        self.maintenance = Some(MaintenanceWork::RollCapturing { index, capture })
                    }
                    Err(error) => {
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply_roll_preflight(index, error);
                        if fatal {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            MaintenanceWork::RollCapturing { index, mut capture } => {
                if self.closing {
                    self.reply_roll(index, Err(AppendError::Closed));
                    return Ok(());
                }
                match capture.step(&self.core) {
                    Ok(false) => {
                        self.maintenance = Some(MaintenanceWork::RollCapturing { index, capture })
                    }
                    Ok(true) => match capture.dispatch(&self.core) {
                        Ok((receipt, context)) => {
                            self.maintenance = Some(MaintenanceWork::RollCpu {
                                index,
                                receipt,
                                context,
                            })
                        }
                        Err(error) => {
                            let fatal = !checkpoint_preflight_refusal(&error);
                            self.reply_roll_preflight(index, error);
                            if fatal {
                                return Err(AppendError::Offline);
                            }
                        }
                    },
                    Err(error) => {
                        self.reply_roll(index, Err(error));
                        return Err(AppendError::Offline);
                    }
                }
            }
            _ => return Err(AppendError::Invalid),
        }
        Ok(())
    }
    fn roll_cpu_done(&mut self, completed: CpuCompletion) -> Result<(), AppendError> {
        let Some(MaintenanceWork::RollCpu { index, context, .. }) = self.maintenance.take() else {
            return Err(AppendError::Invalid);
        };
        let encoded = match completed.into_value(self.core.partition.owner().context()) {
            Ok(CpuValue::Roll(Ok(encoded))) => encoded,
            Ok(CpuValue::Roll(Err(error)) | CpuValue::Failed(error)) | Err(error) => {
                let fatal = !matches!(error, CpuFailure::Pressure | CpuFailure::Closed);
                self.reply_roll_preflight(index, error.into());
                return if fatal {
                    Err(AppendError::Offline)
                } else {
                    Ok(())
                };
            }
            _ => return Err(AppendError::Invalid),
        };
        match self.core.plan_roll_publication(
            context,
            encoded,
            #[cfg(test)]
            self.roll_fixture.take(),
        ) {
            Ok(plan) => {
                self.maintenance = Some(MaintenanceWork::RollIo {
                    index,
                    receipt: plan.execute(),
                })
            }
            Err(error) => {
                let fatal = !checkpoint_preflight_refusal(&error);
                self.reply_roll_preflight(index, error);
                if fatal {
                    return Err(AppendError::Offline);
                }
            }
        }
        Ok(())
    }
    fn roll_io_done(
        &mut self,
        completed: Result<roll::RollPublicationOutcome, IoError>,
    ) -> Result<(), AppendError> {
        let Some(MaintenanceWork::RollIo { index, .. }) = self.maintenance.take() else {
            return Err(AppendError::Invalid);
        };
        let outcome = match completed {
            Ok(outcome) => outcome,
            Err(_error) => {
                // A missing accepted metadata outcome leaves its attempted
                // durable prefix unknown, just as for checkpoint publication.
                self.reply_roll(index, Err(AppendError::Offline));
                return Err(AppendError::Offline);
            }
        };
        match self.core.apply_roll_publication(outcome) {
            Ok((committed, retirement)) => {
                self.following_context = None;
                self.roll_deadline = None;
                self.roll_due = false;
                self.roll_admission_wait = false;
                self.refresh_timer();
                self.rolled_source = Some(self.core.partition.committed.source);
                #[cfg(test)]
                {
                    self.retirement
                        .mailbox
                        .get()
                        .0
                        .lock()
                        .unwrap()
                        .committed_roll = Some(committed);
                }
                self.reply_roll(index, Ok(committed));
                self.maintenance = Some(MaintenanceWork::RollRetiring { retirement });
            }
            Err((outcome, error)) => {
                self.failed_maintenance = Some(FailedMaintenance::Roll(outcome));
                self.reply_roll(index, Err(error));
                return Err(AppendError::Offline);
            }
        }
        Ok(())
    }
    fn reply_checkpoint(
        &mut self,
        index: Option<usize>,
        result: Result<checkpoint::CommittedCheckpoint, AppendError>,
    ) {
        if index.is_none() && result.is_err() {
            self.roll_admission_wait = true;
        }
        if let Some(index) = index {
            self.reply(index, Reply::Checkpoint(result));
        }
    }
    fn reply_roll(
        &mut self,
        index: Option<usize>,
        result: Result<roll::CommittedRoll, AppendError>,
    ) {
        if index.is_none() && result.is_err() {
            self.roll_admission_wait = true;
        }
        if let Some(index) = index {
            self.reply(index, Reply::Roll(result));
        }
    }
    fn set_gate(&self, gate: Gate) {
        let wake = {
            let mut s = self
                .retirement
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            s.gate = gate;
            s.frontiers = self.core.frontiers;
            s.ready_waiter.take()
        };
        if let Some(w) = wake {
            w.wake();
        }
    }
    fn reply(&self, index: usize, reply: Reply) {
        #[cfg(test)]
        if let Reply::Native(Err(rejection)) = &reply {
            let order = self
                .retirement
                .mailbox
                .get()
                .0
                .try_lock()
                .ok()
                .and_then(|state| state.slots.get(index).map(|slot| slot.order));
            crate::bootstrap::produce_failure_fixture(
                &self.retirement.ctx,
                &self.retirement.scope,
                self.core.frontiers,
                false,
                "native-ticket-terminal",
                &rejection.error,
                witness_errno(&rejection.error),
                self.flight.as_ref().map(Flight::sequence),
                order,
            );
        }
        self.retirement.mailbox.get().complete(index, reply);
    }
    fn pending(&self, index: usize, group: u64, range: Option<NativeRange>) {
        let mut state = self
            .retirement
            .mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.frontiers = self.core.frontiers;
        state.slots[index].state = SlotState::Pending { group, range };
    }
    fn commit_replies(&self, committed: &CommittedGroup) {
        for index in 0..MEMBERS {
            let pending = {
                let s = self
                    .retirement
                    .mailbox
                    .get()
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match s.slots[index].state {
                    SlotState::Pending { group, range }
                        if group == committed.context.group_sequence =>
                    {
                        Some(range)
                    }
                    _ => None,
                }
            };
            if let Some(range) = pending {
                let reply = match range {
                    Some(range) => Reply::Native(Ok(descriptor(committed, range))),
                    None => Reply::Flush(Ok(self.core.frontiers)),
                };
                self.reply(index, reply);
            }
        }
    }
    fn fail_replies(&self) {
        for index in 0..MEMBERS {
            let state = {
                let mut s = self
                    .retirement
                    .mailbox
                    .get()
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if matches!(s.slots[index].state, SlotState::Done(_) | SlotState::Empty) {
                    continue;
                }
                std::mem::replace(&mut s.slots[index].state, SlotState::Processing)
            };
            let reply = match state {
                SlotState::Queued(Request::Native { proof, .. }) => {
                    Reply::Native(Err(AppendRejection {
                        error: AppendError::Offline,
                        native: Some(proof),
                    }))
                }
                _ => {
                    let kind = self
                        .retirement
                        .mailbox
                        .get()
                        .0
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .slots[index]
                        .kind;
                    match kind {
                        ReplyKind::Native => Reply::Native(Err(AppendRejection {
                            error: AppendError::Offline,
                            native: None,
                        })),
                        ReplyKind::Flush => Reply::Flush(Err(AppendError::Offline)),
                        ReplyKind::CoordinatorQuery => {
                            Reply::CoordinatorQuery(Err(AppendError::Offline))
                        }
                        ReplyKind::CoordinatorPrepared => {
                            Reply::CoordinatorPrepared(Err(AppendError::Offline))
                        }
                        ReplyKind::CoordinatorState => {
                            Reply::CoordinatorState(Err(AppendError::Offline))
                        }
                        ReplyKind::Readback => Reply::Readback(Err(AppendError::Offline)),
                        ReplyKind::Checkpoint => Reply::Checkpoint(Err(AppendError::Offline)),
                        ReplyKind::Roll => Reply::Roll(Err(AppendError::Offline)),
                    }
                }
            };
            self.reply(index, reply);
        }
    }
    fn next_event(&mut self, cx: &mut Context<'_>) -> Poll<Event> {
        #[cfg(test)]
        if self.panic_point == Some(ActorPanicPoint::DuringCheckpoint)
            && matches!(self.maintenance, Some(MaintenanceWork::CheckpointIo { .. }))
            && self
                .retirement
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .panic_requested
        {
            panic!("actor fixture during checkpoint IO");
        }
        #[cfg(test)]
        if let Some(ActorPanicPoint::DuringIo(sequence)) = self.panic_point
            && matches!(self.flight, Some(Flight::Io { .. }))
            && self
                .flight
                .as_ref()
                .is_some_and(|f| f.sequence() == sequence)
            && self
                .retirement
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .panic_requested
        {
            panic!("actor fixture during IO");
        }
        #[cfg(test)]
        if !self.closing
            && self
                .retirement
                .mailbox
                .get()
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .stop_requested
        {
            return Poll::Ready(Event::Stop);
        }
        if !self.closing && Pin::new(&mut self.stop).poll(cx).is_ready() {
            return Poll::Ready(Event::Stop);
        }
        if let Some(flight) = self.flight.as_mut() {
            match flight {
                Flight::Cpu { receipt, .. } => {
                    if let Poll::Ready(c) = Pin::new(receipt).poll(cx) {
                        return Poll::Ready(Event::Cpu(c));
                    }
                }
                Flight::Io { receipt, .. } => {
                    if let Poll::Ready(c) = receipt.poll_owned(cx) {
                        return Poll::Ready(Event::Io(c));
                    }
                }
            }
        }
        if let Some((_, _, receipt)) = self.read_flight.as_mut()
            && let Poll::Ready(completed) = receipt.poll_owned(cx)
        {
            return Poll::Ready(Event::ReadDone(completed));
        }
        if let Some(work) = self.maintenance.as_mut() {
            match work {
                MaintenanceWork::CheckpointDraining { .. }
                    if self.flight.is_none()
                        && self.collecting.is_none()
                        && self.admission.is_none() =>
                {
                    return Poll::Ready(Event::CheckpointStep);
                }
                MaintenanceWork::CheckpointCapturing { .. }
                | MaintenanceWork::CheckpointRebasing { .. } => {
                    return Poll::Ready(Event::CheckpointStep);
                }
                MaintenanceWork::CheckpointCpu { receipt, .. } => {
                    if let Poll::Ready(done) = Pin::new(receipt).poll(cx) {
                        return Poll::Ready(Event::CheckpointCpu(done));
                    }
                }
                MaintenanceWork::CheckpointIo { receipt, .. } => {
                    if let Poll::Ready(done) = receipt.poll_owned(cx) {
                        return Poll::Ready(Event::CheckpointIo(done));
                    }
                }
                MaintenanceWork::CheckpointRetiring { retirement } => {
                    if retirement.needs_prepare() {
                        return Poll::Ready(Event::InternalCheckpointPrepare);
                    }
                    if let Poll::Ready(done) =
                        retirement.poll(self.core.partition.owner().context(), cx)
                    {
                        return Poll::Ready(Event::CheckpointRetired(done));
                    }
                }
                MaintenanceWork::RollDraining { .. }
                    if self.flight.is_none()
                        && self.collecting.is_none()
                        && self.admission.is_none() =>
                {
                    return Poll::Ready(Event::RollStep);
                }
                MaintenanceWork::RollCapturing { .. } => return Poll::Ready(Event::RollStep),
                MaintenanceWork::RollCpu { receipt, .. } => {
                    if let Poll::Ready(done) = Pin::new(receipt).poll(cx) {
                        return Poll::Ready(Event::RollCpu(done));
                    }
                }
                MaintenanceWork::RollIo { receipt, .. } => {
                    if let Poll::Ready(done) = receipt.poll_owned(cx) {
                        return Poll::Ready(Event::RollIo(done));
                    }
                }
                MaintenanceWork::RollRetiring { retirement } => {
                    if let Poll::Ready(done) = retirement.poll(cx) {
                        return Poll::Ready(Event::RollRetired(done));
                    }
                }
                _ => (),
            }
        }
        if self.roll_due
            && !self.roll_admission_wait
            && !self.has_pending_sources()
            && self.maintenance.is_none()
            && self.admission.is_none()
            && self.read_flight.is_none()
            && !self.closing
            && !self.initial
        {
            return Poll::Ready(Event::RollDue);
        }
        if self.timer_armed.is_some() && self.timer.poll_elapsed(cx).is_ready() {
            return Poll::Ready(Event::Timer);
        }
        if self.admission.is_some() {
            return Poll::Ready(Event::Admission);
        }
        let mut state = self
            .retirement
            .mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.actor = Some(cx.waker().clone());
        if !self.initial {
            // Each expiry quantum owes queued native work one admission turn.
            // With no such demand, continue the sweep cooperatively.
            if !state
                .slots
                .iter()
                .any(|slot| matches!(slot.state, SlotState::Queued(Request::Native { .. })))
            {
                self.expiry_yield_native = false;
            }
            let next = state
                .slots
                .iter()
                .enumerate()
                .filter(|(_, s)| {
                    matches!(s.state, SlotState::Queued(_))
                        && !(self.expiry_cursor.is_some()
                            && self.expiry_deadline.is_none()
                            && !self.expiry_yield_native
                            && matches!(s.state, SlotState::Queued(Request::Native { .. })))
                        && !(self.maintenance.as_ref().is_some_and(|work| {
                            matches!(
                                work,
                                MaintenanceWork::RollDraining { .. }
                                    | MaintenanceWork::RollCapturing { .. }
                                    | MaintenanceWork::RollCpu { .. }
                                    | MaintenanceWork::RollIo { .. }
                                    | MaintenanceWork::RollRetiring { .. }
                            )
                        }) && matches!(
                            s.state,
                            SlotState::Queued(Request::Readback(_) | Request::Position(_))
                        ))
                        && !(self.maintenance.as_ref().is_some_and(|work| {
                            work.blocks_native(self.core.coordinator.is_some())
                        }) && matches!(s.state, SlotState::Queued(Request::Native { .. })))
                })
                .min_by_key(|(_, s)| s.order)
                .map(|(i, _)| i);
            if let Some(index) = next {
                let SlotState::Queued(request) =
                    std::mem::replace(&mut state.slots[index].state, SlotState::Processing)
                else {
                    unreachable!()
                };
                if matches!(request, Request::Native { .. }) {
                    self.expiry_yield_native = false;
                }
                return Poll::Ready(Event::Request(index, request));
            }
        }
        drop(state);
        if self.can_scan_expiry() {
            return Poll::Ready(Event::ExpiryStep);
        }
        Poll::Pending
    }
    async fn request(&mut self, index: usize, request: Request) -> Result<(), AppendError> {
        // External work may retry parked source retirement. An already-due
        // automatic roll also has its bounded capacity retry deadline.
        self.source_retirement_wait = false;
        if self.roll_due {
            self.roll_deadline = None;
            self.refresh_timer();
        }
        self.roll_admission_wait = false;
        self.retire_sources().await?;
        match request {
            Request::Checkpoint(operation) => {
                if self.closing
                    || self.maintenance.is_some()
                    || self.read_flight.is_some()
                    || self.admission.is_some()
                    || self.source_retirement_wait
                {
                    self.reply(
                        index,
                        Reply::Checkpoint(Err(if self.closing {
                            AppendError::Closed
                        } else {
                            AppendError::Pressure
                        })),
                    );
                } else {
                    if let Err(error) = self
                        .core
                        .partition
                        .open_source(&self.core.io, self.core.partition.committed.source)
                        .await
                    {
                        let error = AppendError::from(error);
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply(index, Reply::Checkpoint(Err(error)));
                        return if fatal {
                            Err(AppendError::Offline)
                        } else {
                            Ok(())
                        };
                    }
                    self.maintenance_source = Some(self.core.partition.committed.source);
                    match self.core.prepare_checkpoint_capture(operation) {
                        Ok(preparation) => {
                            if self
                                .collecting
                                .as_ref()
                                .is_some_and(|group| group.cpu.frame_count() != 0)
                            {
                                self.force_flush = true;
                            }
                            self.maintenance = Some(MaintenanceWork::CheckpointDraining {
                                index: Some(index),
                                preparation,
                            });
                        }
                        Err(error) => {
                            // Invalid operation/counter exhaustion is a checked
                            // refusal before capture; invariant damage is fatal.
                            let fatal = !checkpoint_preflight_refusal(&error)
                                && !matches!(error, AppendError::Invalid);
                            self.reply(index, Reply::Checkpoint(Err(error)));
                            if fatal {
                                return Err(AppendError::Offline);
                            }
                        }
                    }
                }
            }
            Request::Roll(operation) => {
                self.roll_admission_wait = false;
                if self.closing
                    || self.maintenance.is_some()
                    || self.read_flight.is_some()
                    || self.admission.is_some()
                    || self.source_retirement_wait
                {
                    self.reply(
                        index,
                        Reply::Roll(Err(if self.closing {
                            AppendError::Closed
                        } else {
                            AppendError::Pressure
                        })),
                    );
                } else {
                    if let Err(error) = self
                        .core
                        .partition
                        .open_source(&self.core.io, self.core.partition.checkpoint_source)
                        .await
                    {
                        let error = AppendError::from(error);
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply(index, Reply::Roll(Err(error)));
                        return if fatal {
                            Err(AppendError::Offline)
                        } else {
                            Ok(())
                        };
                    }
                    self.maintenance_source = Some(self.core.partition.checkpoint_source);
                    match self.core.prepare_roll_capture(operation) {
                        Ok(preparation) => {
                            if self
                                .collecting
                                .as_ref()
                                .is_some_and(|g| g.cpu.frame_count() != 0)
                            {
                                self.force_flush = true;
                            }
                            self.maintenance = Some(MaintenanceWork::RollDraining {
                                index: Some(index),
                                preparation,
                            });
                        }
                        Err(error) => {
                            let fatal = !checkpoint_preflight_refusal(&error)
                                && !matches!(error, AppendError::Invalid | AppendError::NotReady);
                            self.reply(index, Reply::Roll(Err(error)));
                            if fatal {
                                return Err(AppendError::Offline);
                            }
                        }
                    }
                }
            }
            Request::CoordinatorQuery => {
                let result = (|| {
                    if self.closing {
                        return Err(AppendError::Closed);
                    }
                    let owner = self.core.coordinator.as_ref().ok_or(AppendError::Invalid)?;
                    Ok(CoordinatorQuery {
                        committed: owner.committed().map_err(|_| AppendError::Pressure)?,
                        pending: owner.pending().map_err(|_| AppendError::Pressure)?,
                    })
                })();
                self.reply(index, Reply::CoordinatorQuery(result));
            }
            Request::CoordinatorPrepare => {
                let result = (|| {
                    if self.closing {
                        return Err(AppendError::Closed);
                    }
                    let state = self
                        .core
                        .coordinator
                        .as_ref()
                        .ok_or(AppendError::Invalid)?
                        .pending()
                        .map_err(|_| AppendError::Pressure)?;
                    self.coordinator_sequence = self
                        .coordinator_sequence
                        .checked_add(1)
                        .ok_or(AppendError::Invalid)?;
                    let authority = self.core.partition.owner().authority();
                    let mut operation = [0u8; 16];
                    operation[..8].copy_from_slice(&authority.broker_incarnation().to_be_bytes());
                    operation[8..12].copy_from_slice(
                        &self
                            .core
                            .partition
                            .owner()
                            .identity()
                            .partition
                            .index()
                            .to_be_bytes(),
                    );
                    operation[12..].copy_from_slice(&self.coordinator_sequence.to_be_bytes());
                    let broker_time = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()
                        .and_then(|d| i64::try_from(d.as_millis()).ok())
                        .ok_or(AppendError::Invalid)?
                        .max(self.core.broker_time);
                    let seal = CoordinatorIntentSeal {
                        transaction: None,
                        root: self.core.partition.owner().root().identity(),
                        assignment: self.core.partition.owner().binding().assignment,
                        config: self.core.partition.owner().binding().config,
                        epoch: self.core.partition.owner().binding().epoch,
                        identity: self.core.partition.owner().identity(),
                        boot: authority.broker_incarnation(),
                        revision: self.core.partition.owner().authority_revision(),
                        version: state.version(),
                        operation,
                        broker_time,
                    };
                    Ok(CoordinatorIntent {
                        state,
                        operation,
                        broker_time,
                        seal,
                    })
                })();
                self.reply(index, Reply::CoordinatorPrepared(result));
            }
            Request::CoordinatorState => {
                let result = if self.closing {
                    Err(AppendError::Closed)
                } else {
                    self.core
                        .coordinator
                        .as_ref()
                        .ok_or(AppendError::Invalid)
                        .and_then(|owner| owner.committed().map_err(|_| AppendError::Pressure))
                };
                self.reply(index, Reply::CoordinatorState(result));
            }
            Request::Native {
                proof,
                binding,
                deadline,
                intent,
            } => {
                let mut transaction = None;
                if let Some(mut seal) = intent {
                    let valid = seal.identity == self.core.partition.owner().identity()
                        && seal.root == self.core.partition.owner().root().identity()
                        && seal.assignment == binding.assignment
                        && seal.config == binding.config
                        && seal.epoch == binding.epoch
                        && seal.boot
                            == self.core.partition.owner().authority().broker_incarnation()
                        && seal.revision == self.core.partition.owner().authority_revision()
                        && self
                            .core
                            .coordinator
                            .as_ref()
                            .is_some_and(|owner| owner.pending_version() == seal.version)
                        && crate::codec::coordinator::NativeCommandRef::parse(proof.source())
                            .ok()
                            .and_then(|native| {
                                crate::codec::coordinator::CommandRef::new(
                                    native.value,
                                    crate::codec::state::Limits::default().bytes,
                                )
                                .ok()
                            })
                            .is_some_and(|command| {
                                command.operation == seal.operation
                                    && command.broker_time == seal.broker_time
                            });
                    if !valid {
                        self.reply(
                            index,
                            Reply::Native(Err(AppendRejection {
                                error: AppendError::Invalid,
                                native: Some(proof),
                            })),
                        );
                        return Ok(());
                    }
                    transaction = seal.transaction.take();
                }
                if self.closing || deadline <= Instant::now() {
                    self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error: if self.closing {
                                AppendError::Closed
                            } else {
                                AppendError::Expired
                            },
                            native: Some(proof),
                        })),
                    );
                    return Ok(());
                }
                let interested = self
                    .retirement
                    .mailbox
                    .get()
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .slots[index]
                    .interested;
                if !interested {
                    self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error: AppendError::Closed,
                            native: Some(proof),
                        })),
                    );
                    return Ok(());
                }
                if self.roll_due && self.maintenance.is_none() {
                    self.roll_admission_wait = false;
                    self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error: AppendError::Pressure,
                            native: Some(proof),
                        })),
                    );
                    return Ok(());
                }
                let time = match std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .ok()
                    .and_then(|d| i64::try_from(d.as_millis()).ok())
                {
                    Some(time) => time,
                    None => {
                        self.reply(
                            index,
                            Reply::Native(Err(AppendRejection {
                                error: AppendError::Invalid,
                                native: Some(proof),
                            })),
                        );
                        return Ok(());
                    }
                };
                match self
                    .core
                    .begin_admission(proof, binding, time, deadline, transaction)
                {
                    Ok(cursor) => self.admission = Some(AdmissionWork::Lookup(index, cursor)),
                    Err((proof, error)) => self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error,
                            native: Some(proof),
                        })),
                    ),
                }
            }
            query @ (Request::Readback(_) | Request::Position(_)) => {
                #[cfg(test)]
                if matches!(query, Request::Position(_)) {
                    self.retirement
                        .mailbox
                        .get()
                        .0
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .position_busy = None;
                }
                if self.closing {
                    self.reply(index, Reply::Readback(Err(AppendError::Closed)));
                } else if self.read_flight.is_some()
                    || self.read_source.is_some()
                    || self.source_retirement_wait
                {
                    #[cfg(test)]
                    if matches!(query, Request::Position(_)) {
                        self.retirement
                            .mailbox
                            .get()
                            .0
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .position_busy = Some((
                            self.read_flight.is_some(),
                            self.read_source.is_some(),
                            self.source_retirement_wait,
                        ));
                    }
                    self.reply(index, Reply::Readback(Err(AppendError::Pressure)));
                } else {
                    match match query {
                        Request::Readback(offset) => self.core.begin_readback(offset),
                        Request::Position(query) => self.core.begin_position(query),
                        _ => unreachable!(),
                    } {
                        Ok(cursor) => self.admission = Some(AdmissionWork::Readback(index, cursor)),
                        Err(e) => self.reply(index, Reply::Readback(Err(e))),
                    }
                }
            }
            Request::Flush => {
                let sequence = self
                    .collecting
                    .as_ref()
                    .filter(|g| g.cpu.frame_count() != 0)
                    .map(|g| g.cpu.context().group_sequence)
                    .or_else(|| self.flight.as_ref().map(Flight::sequence));
                if let Some(sequence) = sequence {
                    self.pending(index, sequence, None);
                    if self
                        .collecting
                        .as_ref()
                        .is_some_and(|g| g.cpu.frame_count() != 0)
                    {
                        self.force_flush = true;
                    }
                } else {
                    self.reply(index, Reply::Flush(Ok(self.core.frontiers)));
                }
            }
        }
        Ok(())
    }
    fn interested(&self, index: usize) -> bool {
        self.retirement
            .mailbox
            .get()
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots[index]
            .interested
    }
    async fn step_member(&mut self) -> Result<(), AppendError> {
        match self
            .admission
            .take()
            .expect("single active admission cursor")
        {
            AdmissionWork::Readback(index, cursor) => {
                let retry = cursor.is_retry();
                if !self.interested(index) {
                    self.reply_read(index, retry, Err(AppendError::Closed));
                    return Ok(());
                }
                match self.core.step_readback(cursor, 64) {
                    Ok(readback::ReadbackStep::Pending(c)) => {
                        self.admission = Some(AdmissionWork::Readback(index, c))
                    }
                    Ok(readback::ReadbackStep::Ready(r)) => {
                        self.admission = Some(AdmissionWork::ReadReady(index, r))
                    }
                    Err(e) => {
                        let damage = matches!(e, AppendError::Damage);
                        self.reply_read(index, retry, Err(e));
                        if damage {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            AdmissionWork::ReadReady(index, selected) => {
                let retry = selected.is_retry();
                if !self.interested(index) {
                    self.reply_read(index, retry, Err(AppendError::Closed));
                    return Ok(());
                }
                if let Some(source) = selected.source() {
                    if let Err(error) = self.core.partition.open_source(&self.core.io, source).await
                    {
                        let error = AppendError::from(error);
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply_read(index, retry, Err(error));
                        return if fatal {
                            Err(AppendError::Offline)
                        } else {
                            Ok(())
                        };
                    }
                    self.read_source = Some(source);
                }
                match self
                    .core
                    .plan_readback_with_hint(selected, self.scan_hint.take())
                {
                    Ok(plan) => {
                        self.retirement
                            .mailbox
                            .get()
                            .0
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .slots[index]
                            .state = SlotState::ReadFlight;
                        self.read_flight = Some((index, retry, plan.execute()));
                    }
                    Err(e) => {
                        let damage = matches!(e, AppendError::Damage);
                        self.reply_read(index, retry, Err(e));
                        if damage {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            AdmissionWork::Lookup(index, cursor) => {
                if !self.interested(index) {
                    self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error: AppendError::Closed,
                            native: Some(cursor.proof),
                        })),
                    );
                    return Ok(());
                }
                match self.core.step_admission(cursor, 64) {
                    Ok(AdmissionStep::Pending(cursor)) => {
                        self.admission = Some(AdmissionWork::Lookup(index, cursor))
                    }
                    Ok(AdmissionStep::Ready(ready)) => {
                        self.admission = Some(AdmissionWork::Ready(index, ready))
                    }
                    Err((proof, error)) => self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error,
                            native: Some(proof),
                        })),
                    ),
                }
            }
            AdmissionWork::Ready(index, ready) => {
                if !self.interested(index) {
                    self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error: AppendError::Closed,
                            native: Some(ready.proof),
                        })),
                    );
                    return Ok(());
                }
                let admission = match self.core.classify_admission(ready) {
                    Ok(ClassifiedAdmission::Duplicate {
                        pid,
                        epoch,
                        duplicate,
                    }) => Ok(Admission::Duplicate {
                        pid,
                        epoch,
                        duplicate,
                    }),
                    Ok(ClassifiedAdmission::New(new)) => {
                        if let Err(error) = self.ensure_collecting() {
                            Err((new.ready.proof, error))
                        } else {
                            self.core.commit_new_admission(
                                self.collecting.as_mut().expect("funded group before A"),
                                new,
                            )
                        }
                    }
                    Err(rejection) => Err(rejection),
                };
                match admission {
                    Ok(Admission::New(range)) => {
                        let group = self.collecting.as_ref().expect("new admitted member");
                        let sequence = group.cpu.context().group_sequence;
                        let oldest = group.oldest.expect("accepted member timestamp");
                        if group.batch_count == 1 {
                            self.collection_deadline = Some(oldest + COLLECTION_DELAY);
                            self.refresh_timer();
                        }
                        self.pending(index, sequence, Some(range));
                        #[cfg(test)]
                        if self.panic_point == Some(ActorPanicPoint::AfterMembership) {
                            panic!("actor fixture after membership");
                        }
                    }
                    Ok(Admission::Duplicate {
                        pid,
                        epoch,
                        duplicate,
                    }) => {
                        let retry = match duplicate {
                            Duplicate::Committed(r) | Duplicate::Pending(r) => r,
                        };
                        let matches = |r: &NativeRange| retry_matches(r, pid, epoch, retry);
                        let pending =
                            self.collecting
                                .as_ref()
                                .and_then(|group| {
                                    group
                                        .batches
                                        .iter()
                                        .flatten()
                                        .find(|r| matches(r))
                                        .map(|r| (group.cpu.context().group_sequence, *r))
                                })
                                .or_else(|| {
                                    self.flight.as_ref().and_then(|f| match f {
                                        Flight::Cpu { publish, .. }
                                        | Flight::Io { publish, .. } => publish
                                            .batches
                                            .iter()
                                            .flatten()
                                            .find(|r| matches(r))
                                            .map(|r| (publish.context.group_sequence, *r)),
                                    })
                                });
                        if let Some((sequence, range)) = pending {
                            self.pending(index, sequence, Some(range));
                        } else {
                            self.admission = Some(AdmissionWork::History {
                                index,
                                pid,
                                epoch,
                                retry,
                                sequence: self.core.history[0].context.group_sequence,
                                batch: 0,
                            });
                        }
                    }
                    Ok(Admission::Failed) => return Err(AppendError::Offline),
                    Err((proof, error)) => self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error,
                            native: Some(proof),
                        })),
                    ),
                }
                if self
                    .collecting
                    .as_ref()
                    .is_some_and(|g| g.cpu.frame_count() == 0)
                {
                    drop(self.collecting.take());
                }
            }
            AdmissionWork::History {
                index,
                pid,
                epoch,
                retry,
                mut sequence,
                mut batch,
            } => {
                if !self.interested(index) {
                    self.reply(
                        index,
                        Reply::Native(Err(AppendRejection {
                            error: AppendError::Closed,
                            native: None,
                        })),
                    );
                    return Ok(());
                }
                let first = self.core.history[0].context.group_sequence;
                let last = self
                    .core
                    .history
                    .last()
                    .ok_or(AppendError::Damage)?
                    .context
                    .group_sequence;
                for _ in 0..64 {
                    if sequence < first || sequence > last {
                        if self.read_flight.is_some()
                            || self.maintenance.is_some()
                            || self.source_retirement_wait
                        {
                            self.reply_read(index, true, Err(AppendError::Pressure));
                        } else {
                            let cursor = self.core.begin_retry(pid, epoch, retry)?;
                            self.admission = Some(AdmissionWork::Readback(index, cursor));
                        }
                        return Ok(());
                    }
                    let position =
                        usize::try_from(sequence - first).map_err(|_| AppendError::Damage)?;
                    let group = &self.core.history[position];
                    if group.context.group_sequence != sequence {
                        return Err(AppendError::Damage);
                    }
                    if let Some(range) = group.batches[batch]
                        && retry_matches(&range, pid, epoch, retry)
                    {
                        self.reply(index, Reply::Native(Ok(descriptor(group, range))));
                        return Ok(());
                    }
                    batch += 1;
                    if batch == MEMBERS {
                        batch = 0;
                        sequence = sequence.checked_add(1).ok_or(AppendError::Damage)?;
                    }
                }
                self.admission = Some(AdmissionWork::History {
                    index,
                    pid,
                    epoch,
                    retry,
                    sequence,
                    batch,
                });
            }
        }
        Ok(())
    }
    fn reject_unaccepted_cursor(&mut self) {
        let (index, proof) = match self.admission.take() {
            Some(AdmissionWork::Readback(index, cursor)) => {
                self.reply_read(index, cursor.is_retry(), Err(AppendError::Closed));
                return;
            }
            Some(AdmissionWork::ReadReady(index, selection)) => {
                self.reply_read(index, selection.is_retry(), Err(AppendError::Closed));
                return;
            }
            Some(AdmissionWork::Lookup(index, cursor)) => (index, cursor.proof),
            Some(AdmissionWork::Ready(index, ready)) => (index, ready.proof),
            history @ Some(AdmissionWork::History { .. }) => {
                self.admission = history;
                return;
            }
            None => return,
        };
        self.reply(
            index,
            Reply::Native(Err(AppendRejection {
                error: AppendError::Closed,
                native: Some(proof),
            })),
        );
    }
    fn ensure_collecting(&mut self) -> Result<(), AppendError> {
        if self.collecting.is_some() {
            return Ok(());
        }
        let group = match self.flight.as_ref() {
            Some(Flight::Cpu { growth, .. }) => self.core.group_at(
                self.following_context.ok_or(AppendError::Invalid)?,
                Some(growth),
            )?,
            Some(Flight::Io { .. }) => self
                .core
                .group_at(self.following_context.ok_or(AppendError::Invalid)?, None)?,
            None => self.core.group(None)?,
        };
        self.collecting = Some(group);
        Ok(())
    }
    fn freeze(&mut self) -> Result<(), AppendError> {
        let Some(group) = self.collecting.take() else {
            return Ok(());
        };
        let next = group.next_context()?;
        self.following_context = Some(next);
        // An idle partition owns no CPU/file execution slot. The next group
        // is fully planned only when a request needs it, before membership/A.
        // Its context and growth lineage refer to this immutable predecessor.
        self.collecting = None;
        let ctx = self.core.partition.owner().context();
        self.flight = Some(Flight::begin(group, ctx));
        self.force_flush = false;
        self.timer_ready = false;
        self.collection_deadline = None;
        self.refresh_timer();
        Ok(())
    }
    #[cfg(test)]
    async fn pause_source(&self, boundary: SourceBoundary) -> Result<(), AppendError> {
        let gate = {
            let mut state = self.retirement.mailbox.get().0.lock().unwrap();
            if state
                .source_pause
                .as_ref()
                .is_some_and(|(at, _)| *at == boundary)
            {
                state.source_pause.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.owner_wait().await.map_err(|_| AppendError::Invalid)?;
        }
        Ok(())
    }
    fn has_pending_sources(&self) -> bool {
        self.read_source.is_some()
            || self.maintenance_source.is_some()
            || self.rolled_source.is_some()
    }
    async fn retire_sources(&mut self) -> Result<(), AppendError> {
        if self.source_retirement_wait || self.read_flight.is_some() || self.maintenance.is_some() {
            return Ok(());
        }
        // Three scalar responsibilities, never a historical collection. Neither
        // a reversible refusal nor a later selection can overwrite an idle key.
        for slot in 0..3 {
            let source = match slot {
                0 => self.read_source,
                1 => self.maintenance_source,
                _ => self.rolled_source,
            };
            if let Some(source) = source {
                #[cfg(test)]
                self.pause_source(SourceBoundary::Retiring).await?;
                match self.close_source(source).await {
                    Ok(()) => match slot {
                        0 => self.read_source = None,
                        1 => self.maintenance_source = None,
                        _ => self.rolled_source = None,
                    },
                    Err(error) if checkpoint_preflight_refusal(&error) => {
                        self.source_retirement_wait = true;
                        if self.roll_due
                            && (!self.roll_admission_wait || self.roll_deadline.is_some())
                        {
                            // Do not turn an established permanent/no-anchor park
                            // back into a capacity retry during source cleanup.
                            self.park_automatic_roll(Some(&error));
                        }
                        return Ok(());
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }
    async fn close_source(&mut self, source: SegmentKey) -> Result<(), AppendError> {
        if self
            .core
            .partition
            .inventory
            .row(source)
            .ok_or(AppendError::Invalid)?
            .metadata()
            .status
            != 3
        {
            return Ok(());
        }
        // An actual outstanding read owns its alias until read_done consumes the
        // terminal. Maintenance final retirement retries its two source keys.
        self.core
            .partition
            .retain_source(&self.core.io, source)
            .await
            .map_err(AppendError::from)
    }
    async fn run(mut self) -> Result<(), WorkerError> {
        #[cfg(test)]
        if self.panic_point == Some(ActorPanicPoint::BeforeInitialDispatch) {
            panic!("actor fixture before initial dispatch");
        }
        if let Some(initial) = self.startup.take() {
            self.flight = Some(Flight::begin(
                initial,
                self.core.partition.owner().context(),
            ));
        } else {
            self.observe_roll_trigger().map_err(|error| {
                #[cfg(test)]
                self.witness_failure("actor-initial-roll", &error, witness_errno(&error), None);
                WorkerError(error.to_string())
            })?;
        }
        self.schedule_expiry().map_err(|error| {
            #[cfg(test)]
            self.witness_failure("actor-initial-expiry", &error, witness_errno(&error), None);
            WorkerError(error.to_string())
        })?;
        loop {
            // Maintenance gets its own cooperative turn; its eight tracked
            // entries never compose with a Core lookup/history work quantum.
            yield_turn().await;
            if let Err(_error) = self.core.partition.owner().context().reap_bounded() {
                #[cfg(test)]
                self.witness_failure("actor-reap", &_error, None, None);
                break;
            }
            yield_turn().await;
            if let Err(_error) = self.retire_sources().await {
                #[cfg(test)]
                self.witness_failure(
                    "actor-retire-sources",
                    &_error,
                    witness_errno(&_error),
                    None,
                );
                break;
            }
            // One bounded sweep quantum also runs under request pressure;
            // normal events retain their turn between quanta.
            if let Err(_error) = self.step_expiry() {
                #[cfg(test)]
                self.witness_failure("actor-step-expiry", &_error, witness_errno(&_error), None);
                break;
            }
            if self.flight.is_none() {
                let ready = self.collecting.as_ref().is_some_and(|g| {
                    g.cpu.frame_count() != 0
                        && (self.closing
                            || self.force_flush
                            || self.timer_ready
                            || g.ready(Instant::now()))
                });
                if ready && let Err(_error) = self.freeze() {
                    #[cfg(test)]
                    self.witness_failure("actor-freeze", &_error, witness_errno(&_error), None);
                    break;
                }
                if self.closing
                    && self.flight.is_none()
                    && self.admission.is_none()
                    && self.read_flight.is_none()
                    && self.maintenance.is_none()
                {
                    self.reject_queued_closed();
                    self.set_gate(Gate::Retired);
                    self.retirement.active = false;
                    return Ok(());
                }
            }
            let event = poll_fn(|cx| self.next_event(cx)).await;
            #[cfg(test)]
            let failure_phase = match &event {
                Event::Cpu(_) => "actor-Cpu",
                Event::Io(_) => "actor-Io",
                Event::Request(_, _) => "actor-Request",
                Event::Timer => "actor-Timer",
                Event::ExpiryStep => "actor-ExpiryStep",
                Event::Stop => "actor-Stop",
                Event::Admission => "actor-Admission",
                Event::ReadDone(_) => "actor-ReadDone",
                Event::CheckpointStep => "actor-CheckpointStep",
                Event::CheckpointCpu(_) => "actor-CheckpointCpu",
                Event::CheckpointIo(_) => "actor-CheckpointIo",
                Event::CheckpointRetired(_) => "actor-CheckpointRetired",
                Event::InternalCheckpointPrepare => "actor-InternalCheckpointPrepare",
                Event::RollDue => "actor-RollDue",
                Event::RollStep => "actor-RollStep",
                Event::RollCpu(_) => "actor-RollCpu",
                Event::RollIo(_) => "actor-RollIo",
                Event::RollRetired(_) => "actor-RollRetired",
            };
            #[cfg(test)]
            if let Event::Io(Ok(completed)) = &event
                && let Err(error) = &completed.result
            {
                self.witness_failure(
                    "actor-append-completion",
                    &(error, completed.failed_stage, completed.bytes_completed),
                    error.raw_os_error(),
                    None,
                );
            }
            let result = match event {
                Event::Stop => {
                    self.closing = true;
                    self.roll_deadline = None;
                    self.roll_due = false;
                    self.expiry_deadline = None;
                    self.expiry_cursor = None;
                    self.refresh_timer();
                    self.reject_unaccepted_cursor();
                    self.reject_queued_closed();
                    self.set_gate(Gate::Closing);
                    Ok(())
                }
                Event::Timer => {
                    self.timer.disarm();
                    self.timer_armed = None;
                    let now = Instant::now();
                    if self
                        .collection_deadline
                        .is_some_and(|deadline| deadline <= now)
                    {
                        self.collection_deadline = None;
                        self.timer_ready = true;
                    }
                    if self.roll_deadline.is_some_and(|deadline| deadline <= now) {
                        if self.roll_due && self.roll_admission_wait {
                            self.source_retirement_wait = false;
                        }
                        self.roll_deadline = None;
                        self.roll_due = true;
                        self.roll_admission_wait = false;
                    }
                    if self.expiry_deadline.is_some_and(|deadline| deadline <= now) {
                        self.expiry_deadline = None;
                        self.expiry_cursor.get_or_insert(0);
                    }
                    self.refresh_timer();
                    Ok(())
                }
                Event::ExpiryStep => Ok(()),
                Event::Request(index, request) => self.request(index, request).await,
                Event::Admission => self.step_member().await,
                Event::ReadDone(completed) => self.read_done(completed),
                Event::Cpu(completed) => self.cpu_done(completed),
                Event::Io(completed) => self.io_done(completed),
                Event::CheckpointStep => self.step_checkpoint().await,
                Event::CheckpointCpu(completed) => self.checkpoint_cpu_done(completed),
                Event::CheckpointIo(completed) => self.checkpoint_io_done(completed).await,
                Event::InternalCheckpointPrepare => {
                    let Some(MaintenanceWork::CheckpointRetiring { retirement }) =
                        self.maintenance.as_mut()
                    else {
                        unreachable!("matching maintenance event")
                    };
                    retirement.prepare_next(&self.core)
                }
                Event::RollDue => {
                    #[cfg(test)]
                    if self
                        .pause_source(SourceBoundary::AutomaticOpen)
                        .await
                        .is_err()
                    {
                        break;
                    }
                    let source = if self.core.coordinator.is_some()
                        && self.core.partition.inventory.len() >= 2
                    {
                        self.core.partition.committed.source
                    } else {
                        self.core.partition.checkpoint_source
                    };
                    match self.core.partition.open_source(&self.core.io, source).await {
                        Ok(()) => {
                            self.maintenance_source = Some(source);
                            self.start_automatic_roll()
                        }
                        Err(error) => {
                            let error = AppendError::from(error);
                            if checkpoint_preflight_refusal(&error) {
                                self.park_automatic_roll(Some(&error));
                                #[cfg(test)]
                                if matches!(error, AppendError::Pressure)
                                    && self
                                        .pause_source(SourceBoundary::AutomaticCapacityPark)
                                        .await
                                        .is_err()
                                {
                                    break;
                                }
                                Ok(())
                            } else {
                                Err(error)
                            }
                        }
                    }
                }
                Event::RollStep => self.step_roll(),
                Event::RollCpu(completed) => self.roll_cpu_done(completed),
                Event::RollIo(completed) => self.roll_io_done(completed),
                Event::RollRetired(result) => {
                    if result.is_ok() {
                        #[cfg(test)]
                        {
                            self.retirement
                                .mailbox
                                .get()
                                .0
                                .lock()
                                .unwrap()
                                .retired_roll_generation =
                                self.core.partition.writer.source.generation();
                        }
                        self.maintenance = None;
                        Ok(())
                    } else {
                        result
                    }
                }
                Event::CheckpointRetired(result) => {
                    if result.is_ok() {
                        self.maintenance = None;
                        Ok(())
                    } else {
                        result
                    }
                }
            };
            if let Err(_error) = result {
                #[cfg(test)]
                self.witness_failure(failure_phase, &_error, witness_errno(&_error), None);
                break;
            }
        }
        self.roll_deadline = None;
        self.refresh_timer();
        // Every IO terminal event is consumed before entering Offline; no
        // succeeding group is dispatched and no projected state is replayed.
        if let Some(owner) = self.core.coordinator.as_mut() {
            owner.fence();
        }
        self.core.partition.owner_mut().fence();
        self.set_gate(Gate::Offline);
        self.fail_replies();
        if let Some(Flight::Io {
            mut receipt,
            publish,
        }) = self.flight.take()
        {
            let completed = poll_fn(|cx| receipt.poll_owned(cx)).await;
            drop((publish, completed));
        }
        match self.maintenance.take() {
            Some(MaintenanceWork::CheckpointIo { mut receipt, .. }) => {
                if let Ok(outcome) = poll_fn(|cx| receipt.poll_owned(cx)).await {
                    self.failed_maintenance = Some(FailedMaintenance::Checkpoint(outcome));
                }
            }
            Some(MaintenanceWork::RollIo { mut receipt, .. }) => {
                if let Ok(outcome) = poll_fn(|cx| receipt.poll_owned(cx)).await {
                    self.failed_maintenance = Some(FailedMaintenance::Roll(outcome));
                }
            }
            _ => (),
        }
        if let Some((_, _, mut receipt)) = self.read_flight.take() {
            drop(poll_fn(|cx| receipt.poll_owned(cx)).await);
        }
        Ok(())
    }
    fn reply_read(
        &self,
        index: usize,
        retry: bool,
        result: Result<CommittedReadback, AppendError>,
    ) {
        if retry {
            let result = result
                .and_then(|read| read.receipt.ok_or(AppendError::Damage))
                .map_err(|error| AppendRejection {
                    error,
                    native: None,
                });
            self.reply(index, Reply::Native(result));
        } else {
            self.reply(index, Reply::Readback(result));
        }
    }
    fn read_done(
        &mut self,
        completed: Result<Result<CommittedReadback, AppendError>, IoError>,
    ) -> Result<(), AppendError> {
        let (index, retry, _) = self
            .read_flight
            .take()
            .expect("single accepted read flight");
        let result = match completed {
            Ok(result) => result,
            Err(e) => Err(e.into()),
        };
        let result = match result {
            Ok(mut read) => {
                if let Some(hint) = read.scan_hint.take() {
                    self.scan_hint = Some(hint);
                }
                if let Some(cursor) = read.continuation.take() {
                    self.admission = Some(AdmissionWork::Readback(index, cursor));
                    return Ok(());
                }
                Ok(read)
            }
            Err(error) => Err(error),
        };
        let fatal = result
            .as_ref()
            .err()
            .is_some_and(|e| !checkpoint_preflight_refusal(e));
        self.reply_read(index, retry, result);
        if fatal {
            Err(AppendError::Offline)
        } else {
            Ok(())
        }
    }
    fn cpu_done(&mut self, completed: CpuCompletion) -> Result<(), AppendError> {
        let Some(Flight::Cpu {
            io,
            growth,
            mut publish,
            ..
        }) = self.flight.take()
        else {
            return Err(AppendError::Offline);
        };
        let ctx = self.core.partition.owner().context();
        let framed = match completed.into_value(ctx)? {
            CpuValue::FramedGroup(Ok(g)) => g,
            CpuValue::FramedGroup(Err(e)) | CpuValue::Failed(e) => return Err(e.into()),
            _ => return Err(AppendError::Invalid),
        };
        #[cfg(test)]
        if self.panic_point == Some(ActorPanicPoint::BeforeIo(publish.context.group_sequence)) {
            panic!("actor fixture before IO");
        }
        let permit = io.bind(framed).map_err(|(_, _, e)| AppendError::Io(e))?;
        growth
            .merge(
                self.core
                    .partition
                    .inventory
                    .row_mut(self.core.partition.writer.source)
                    .ok_or(AppendError::Invalid)?
                    .stored_mut()
                    .disk_mut(),
            )
            .map_err(|(_, _)| AppendError::Offline)?;
        if let Some(e) = publish.epoch.as_mut() {
            e.mark_io_started();
        }
        #[cfg(test)]
        let receipt = match self.sync_gate.take() {
            Some((sequence, gate)) if sequence == publish.context.group_sequence => {
                permit.execute_with_sync_gate(gate)
            }
            pending => {
                self.sync_gate = pending;
                permit.execute()
            }
        };
        #[cfg(not(test))]
        let receipt = permit.execute();
        self.flight = Some(Flight::Io { receipt, publish });
        Ok(())
    }
    fn io_done(
        &mut self,
        completed: Result<AppendPartsCompletion, IoError>,
    ) -> Result<(), AppendError> {
        let Some(Flight::Io { mut publish, .. }) = self.flight.take() else {
            return Err(AppendError::Offline);
        };
        let completed = match completed {
            Ok(c) => c,
            Err(e) => {
                self.retired = Some((publish, None));
                return Err(e.into());
            }
        };
        let committed = match self.core.publish(&mut publish, &completed) {
            Ok(c) => c,
            Err(e) => {
                self.retired = Some((publish, Some(completed)));
                return Err(e);
            }
        };
        self.core.history.push(committed);
        self.observe_roll_trigger()?;
        self.commit_replies(self.core.history.last().expect("just committed"));
        self.initial = false;
        self.set_gate(if self.closing {
            Gate::Closing
        } else {
            Gate::Running
        });
        Ok(())
    }
    fn reject_queued_closed(&self) {
        for index in 0..MEMBERS {
            let request = {
                let mut s = self
                    .retirement
                    .mailbox
                    .get()
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !matches!(s.slots[index].state, SlotState::Queued(_)) {
                    continue;
                }
                let SlotState::Queued(r) =
                    std::mem::replace(&mut s.slots[index].state, SlotState::Processing)
                else {
                    unreachable!()
                };
                r
            };
            let reply = match request {
                Request::Native { proof, .. } => Reply::Native(Err(AppendRejection {
                    error: AppendError::Closed,
                    native: Some(proof),
                })),
                Request::Flush => Reply::Flush(Err(AppendError::Closed)),
                Request::CoordinatorPrepare => Reply::CoordinatorPrepared(Err(AppendError::Closed)),
                Request::CoordinatorQuery => Reply::CoordinatorQuery(Err(AppendError::Closed)),
                Request::CoordinatorState => Reply::CoordinatorState(Err(AppendError::Closed)),
                Request::Readback(_) | Request::Position(_) => {
                    Reply::Readback(Err(AppendError::Closed))
                }
                Request::Checkpoint(_) => Reply::Checkpoint(Err(AppendError::Closed)),
                Request::Roll(_) => Reply::Roll(Err(AppendError::Closed)),
            };
            self.reply(index, reply);
        }
    }
}
pub(super) fn retry_matches(
    range: &NativeRange,
    pid: i64,
    epoch: i16,
    retry: crate::codec::state::RetryRange,
) -> bool {
    range.pid == pid
        && range.producer_epoch == epoch
        && range.first_sequence == retry.first_sequence
        && range.last_sequence == retry.last_sequence
        && range.base == retry.base
        && range.last == retry.last
        && range.max_timestamp == retry.max_timestamp
}

fn descriptor(group: &CommittedGroup, range: NativeRange) -> CommittedAppend {
    CommittedAppend {
        base_offset: range.base,
        last_offset: range.last,
        max_timestamp: range.max_timestamp,
        leader_epoch: group.context.leader_epoch,
        group_sequence: group.context.group_sequence,
        seal_end: group.seal_end,
        image_sha256: group.sha256,
    }
}

#[cfg(test)]
mod tests;
