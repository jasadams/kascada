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
    },
    Flush,
    Readback(i64),
    Checkpoint([u8; 16]),
}
#[allow(clippy::large_enum_variant)] // Returning original ownership needs no new heap admission.
enum Reply {
    Native(Result<CommittedAppend, AppendRejection>),
    Flush(Result<AppendFrontiers, AppendError>),
    Readback(Result<CommittedReadback, AppendError>),
    Checkpoint(Result<checkpoint::CommittedCheckpoint, AppendError>),
}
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
    Native,
    Flush,
    Readback,
    Checkpoint,
}
struct Slot {
    kind: ReplyKind,
    generation: u64,
    order: u64,
    interested: bool,
    state: SlotState,
    waiter: Option<Waker>,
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
struct Ticket {
    mailbox: LeasedArc<Mailbox>,
    slot: usize,
    generation: u64,
    finished: bool,
}
pub struct AppendTicket(Ticket);
pub struct FlushTicket(Ticket);
pub struct ReadbackTicket(Ticket);
pub struct CheckpointTicket(Ticket);

impl AppendHandle {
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
    #[cfg(test)]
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
        let (panic_point, sync_gate, checkpoint_fixture, checkpoint_task_panic) = fixture
            .map_or((None, None, None, false), |f| {
                (f.panic, f.sync_gate, f.checkpoint, f.checkpoint_task_panic)
            });
        let mut core = Core::prepare(partition, io, known).await?;
        let ctx = core.partition.owner().context().clone();
        // All fallible representation acquisition precedes the first initial
        // physical write, as well as every native projection change.
        let resources = (|| {
            let scope = core.partition.owner().handle_scope()?;
            let stop = ctx.stop().map_err(|_| AppendError::Pressure)?;
            let timer = CollectionTimer::prepare(&ctx).map_err(|_| AppendError::Pressure)?;
            let mailbox = LeasedArc::try_new(
                ctx.memory().pool(Pool::Native),
                Mailbox(Mutex::new(MailboxState {
                    gate: Gate::Starting,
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
                    frontiers: core.frontiers,
                    #[cfg(test)]
                    panic_requested: false,
                })),
            )
            .map_err(|(_, _)| AppendError::Pressure)?;
            let actor_mailbox = mailbox.try_clone().map_err(|_| AppendError::Pressure)?;
            let guard_scope = scope.handle_clone().map_err(|_| AppendError::Pressure)?;
            // Outer task storage and the bounded inner async frame are both
            // funded. Boxing at first poll is backed by this accepted credit.
            let task = ctx
                .reserve_partition_task(
                    core.partition.owner().operations_budget(),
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
        })();
        let (scope, stop, timer, mailbox, actor_mailbox, guard_scope, task) = match resources {
            Ok(r) => r,
            Err(error) => return Err(start_failure(core, None, error)),
        };
        let initial = match core.initial_epoch() {
            Ok(g) => g,
            Err(error) => return Err(start_failure(core, None, error)),
        };
        let actor = Driver {
            core,
            retirement: MailboxRetirement {
                mailbox: actor_mailbox,
                scope: guard_scope,
                ctx: ctx.clone(),
                active: true,
            },
            stop,
            timer,
            collecting: None,
            flight: None,
            startup: Some(initial),
            retired: None,
            following_context: None,
            admission: None,
            read_flight: None,
            checkpoint: None,
            failed_checkpoint: None,
            #[cfg(test)]
            checkpoint_fixture,
            #[cfg(test)]
            checkpoint_task_panic,
            #[cfg(test)]
            panic_point,
            #[cfg(test)]
            sync_gate,
            force_flush: false,
            timer_ready: false,
            initial: true,
            closing: false,
        };
        let task_future = ActorTask {
            driver: Some(actor),
            running: None,
        };
        if let Err((_permit, mut task_future, _)) = task.launch(task_future) {
            let mut actor = task_future.driver.take().expect("unpolled refused actor");
            actor.retirement.active = false;
            let initial = actor.startup.take();
            drop(actor.collecting.take());
            return Err(start_failure(actor.core, initial, AppendError::Pressure));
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
            }),
        )
        .await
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
        let error = if let Err(e) = self.admission_gate() {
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
        };
        match self.enqueue(request) {
            Ok(ticket) => Ok(AppendTicket(ticket)),
            Err((Request::Native { proof, .. }, e)) => Err((proof, e)),
            Err(_) => unreachable!(),
        }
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
                    Request::Native { .. } => ReplyKind::Native,
                    Request::Flush => ReplyKind::Flush,
                    Request::Readback(_) => ReplyKind::Readback,
                    Request::Checkpoint(_) => ReplyKind::Checkpoint,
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
struct ActorTask {
    driver: Option<Driver>,
    running: Option<RunningActor>,
}
impl Future for ActorTask {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.running.is_none() {
            let driver = self.driver.take().expect("single actor start");
            let future = driver.run();
            assert!(
                size_of_val(&future) == actor_frame_size(),
                "bounded funded actor frame"
            );
            self.running = Some(Box::pin(future));
        }
        self.running.as_mut().unwrap().as_mut().poll(cx)
    }
}
fn start_failure(mut core: Core, initial: Option<Group>, error: AppendError) -> AppendStartFailure {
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
    Stop,
    Admission,
    ReadDone(Result<Result<CommittedReadback, AppendError>, IoError>),
    CheckpointStep,
    CheckpointCpu(CpuCompletion),
    CheckpointIo(Result<checkpoint::PublicationOutcome, IoError>),
    CheckpointRetired(Result<(), AppendError>),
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
        position: usize,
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
                        ReplyKind::Readback => Reply::Readback(Err(AppendError::Offline)),
                        ReplyKind::Checkpoint => Reply::Checkpoint(Err(AppendError::Offline)),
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
enum CheckpointWork {
    Draining {
        index: usize,
        preparation: checkpoint::CapturePreparation,
    },
    Capturing {
        index: usize,
        capture: checkpoint::ActiveCapture,
    },
    Cpu {
        index: usize,
        receipt: CpuReceipt,
        context: checkpoint::CaptureContext,
    },
    Io {
        index: usize,
        receipt: Receipt<checkpoint::PublicationOutcome>,
    },
    Retiring {
        retirement: checkpoint::Retirement,
    },
}
impl CheckpointWork {
    fn blocks_native(&self) -> bool {
        matches!(self, Self::Draining { .. } | Self::Capturing { .. })
    }
}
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
    read_flight: Option<(usize, Receipt<Result<CommittedReadback, AppendError>>)>,
    checkpoint: Option<CheckpointWork>,
    failed_checkpoint: Option<checkpoint::PublicationOutcome>,
    #[cfg(test)]
    checkpoint_fixture: Option<checkpoint::PublicationFixture>,
    #[cfg(test)]
    checkpoint_task_panic: bool,
    #[cfg(test)]
    panic_point: Option<ActorPanicPoint>,
    #[cfg(test)]
    sync_gate: Option<(u64, crate::io::append_parts::qualification::SyncGate)>,
    force_flush: bool,
    timer_ready: bool,
    initial: bool,
    closing: bool,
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
impl Driver {
    fn step_checkpoint(&mut self) -> Result<(), AppendError> {
        let work = self.checkpoint.take().ok_or(AppendError::Invalid)?;
        match work {
            CheckpointWork::Draining { index, preparation } => {
                if self.closing {
                    self.reply(index, Reply::Checkpoint(Err(AppendError::Closed)));
                    return Ok(());
                }
                match preparation.begin(&self.core) {
                    Ok(capture) => {
                        self.checkpoint = Some(CheckpointWork::Capturing { index, capture })
                    }
                    Err(error) => {
                        let fatal = !checkpoint_preflight_refusal(&error);
                        self.reply(index, Reply::Checkpoint(Err(error)));
                        if fatal {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            CheckpointWork::Capturing { index, mut capture } => {
                if self.closing {
                    self.reply(index, Reply::Checkpoint(Err(AppendError::Closed)));
                    return Ok(());
                }
                match capture.step(&self.core) {
                    Ok(false) => {
                        self.checkpoint = Some(CheckpointWork::Capturing { index, capture })
                    }
                    Ok(true) => match capture.dispatch(&self.core) {
                        Ok((receipt, context)) => {
                            self.checkpoint = Some(CheckpointWork::Cpu {
                                index,
                                receipt,
                                context,
                            })
                        }
                        Err(error) => {
                            let fatal = !checkpoint_preflight_refusal(&error);
                            self.reply(index, Reply::Checkpoint(Err(error)));
                            if fatal {
                                return Err(AppendError::Offline);
                            }
                        }
                    },
                    Err(error) => {
                        self.reply(index, Reply::Checkpoint(Err(error)));
                        return Err(AppendError::Offline);
                    }
                }
            }
            _ => return Err(AppendError::Invalid),
        }
        Ok(())
    }
    fn checkpoint_cpu_done(&mut self, completed: CpuCompletion) -> Result<(), AppendError> {
        let Some(CheckpointWork::Cpu { index, context, .. }) = self.checkpoint.take() else {
            return Err(AppendError::Invalid);
        };
        let encoded = match completed.into_value(self.core.partition.owner().context()) {
            Ok(CpuValue::Checkpoint(Ok(encoded))) => encoded,
            Ok(CpuValue::Checkpoint(Err(error)) | CpuValue::Failed(error)) | Err(error) => {
                let fatal = !matches!(error, CpuFailure::Pressure | CpuFailure::Closed);
                self.reply(index, Reply::Checkpoint(Err(error.into())));
                return if fatal {
                    Err(AppendError::Offline)
                } else {
                    Ok(())
                };
            }
            _ => return Err(AppendError::Invalid),
        };
        match self.core.plan_checkpoint_publication(
            context,
            encoded,
            #[cfg(test)]
            self.checkpoint_fixture.take(),
            #[cfg(test)]
            self.checkpoint_task_panic,
        ) {
            Ok(plan) => {
                self.checkpoint = Some(CheckpointWork::Io {
                    index,
                    receipt: plan.execute(),
                })
            }
            Err(error) => {
                let fatal = !checkpoint_preflight_refusal(&error);
                self.reply(index, Reply::Checkpoint(Err(error)));
                if fatal {
                    return Err(AppendError::Offline);
                }
            }
        }
        Ok(())
    }
    fn checkpoint_io_done(
        &mut self,
        completed: Result<checkpoint::PublicationOutcome, IoError>,
    ) -> Result<(), AppendError> {
        let Some(CheckpointWork::Io { index, .. }) = self.checkpoint.take() else {
            return Err(AppendError::Invalid);
        };
        let outcome = match completed {
            Ok(outcome) => outcome,
            Err(error) => {
                self.reply(index, Reply::Checkpoint(Err(error.into())));
                return Err(AppendError::Offline);
            }
        };
        match self.core.install_checkpoint(outcome) {
            Ok((committed, retirement)) => {
                self.reply(index, Reply::Checkpoint(Ok(committed)));
                self.checkpoint = Some(CheckpointWork::Retiring { retirement });
            }
            Err((outcome, error)) => {
                self.failed_checkpoint = Some(outcome);
                self.reply(index, Reply::Checkpoint(Err(error)));
                return Err(AppendError::Offline);
            }
        }
        Ok(())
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
                        ReplyKind::Readback => Reply::Readback(Err(AppendError::Offline)),
                        ReplyKind::Checkpoint => Reply::Checkpoint(Err(AppendError::Offline)),
                    }
                }
            };
            self.reply(index, reply);
        }
    }
    fn next_event(&mut self, cx: &mut Context<'_>) -> Poll<Event> {
        #[cfg(test)]
        if self.panic_point == Some(ActorPanicPoint::DuringCheckpoint)
            && matches!(self.checkpoint, Some(CheckpointWork::Io { .. }))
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
        if let Some((_, receipt)) = self.read_flight.as_mut()
            && let Poll::Ready(completed) = receipt.poll_owned(cx)
        {
            return Poll::Ready(Event::ReadDone(completed));
        }
        if let Some(work) = self.checkpoint.as_mut() {
            match work {
                CheckpointWork::Draining { .. }
                    if self.flight.is_none()
                        && self.collecting.is_none()
                        && self.admission.is_none() =>
                {
                    return Poll::Ready(Event::CheckpointStep);
                }
                CheckpointWork::Capturing { .. } => return Poll::Ready(Event::CheckpointStep),
                CheckpointWork::Cpu { receipt, .. } => {
                    if let Poll::Ready(done) = Pin::new(receipt).poll(cx) {
                        return Poll::Ready(Event::CheckpointCpu(done));
                    }
                }
                CheckpointWork::Io { receipt, .. } => {
                    if let Poll::Ready(done) = receipt.poll_owned(cx) {
                        return Poll::Ready(Event::CheckpointIo(done));
                    }
                }
                CheckpointWork::Retiring { retirement } => {
                    if let Poll::Ready(done) = retirement.poll(cx) {
                        return Poll::Ready(Event::CheckpointRetired(done));
                    }
                }
                _ => (),
            }
        }
        if !self.timer_ready && self.timer.poll_elapsed(cx).is_ready() {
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
            let next = state
                .slots
                .iter()
                .enumerate()
                .filter(|(_, s)| {
                    matches!(s.state, SlotState::Queued(_))
                        && !(self
                            .checkpoint
                            .as_ref()
                            .is_some_and(CheckpointWork::blocks_native)
                            && matches!(s.state, SlotState::Queued(Request::Native { .. })))
                })
                .min_by_key(|(_, s)| s.order)
                .map(|(i, _)| i);
            if let Some(index) = next {
                let SlotState::Queued(request) =
                    std::mem::replace(&mut state.slots[index].state, SlotState::Processing)
                else {
                    unreachable!()
                };
                return Poll::Ready(Event::Request(index, request));
            }
        }
        drop(state);
        Poll::Pending
    }
    fn request(&mut self, index: usize, request: Request) -> Result<(), AppendError> {
        match request {
            Request::Checkpoint(operation) => {
                if self.closing || self.checkpoint.is_some() {
                    self.reply(
                        index,
                        Reply::Checkpoint(Err(if self.closing {
                            AppendError::Closed
                        } else {
                            AppendError::Pressure
                        })),
                    );
                } else {
                    match self.core.prepare_checkpoint_capture(operation) {
                        Ok(preparation) => {
                            if self
                                .collecting
                                .as_ref()
                                .is_some_and(|group| group.cpu.frame_count() != 0)
                            {
                                self.force_flush = true;
                            }
                            self.checkpoint = Some(CheckpointWork::Draining { index, preparation });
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
            Request::Native {
                proof,
                binding,
                deadline,
            } => {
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
                match self.core.begin_admission(proof, binding, time, deadline) {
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
            Request::Readback(offset) => {
                if self.closing {
                    self.reply(index, Reply::Readback(Err(AppendError::Closed)));
                } else if self.read_flight.is_some() {
                    self.reply(index, Reply::Readback(Err(AppendError::Pressure)));
                } else {
                    match self.core.begin_readback(offset) {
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
    fn step_member(&mut self) -> Result<(), AppendError> {
        match self
            .admission
            .take()
            .expect("single active admission cursor")
        {
            AdmissionWork::Readback(index, cursor) => {
                if !self.interested(index) {
                    self.reply(index, Reply::Readback(Err(AppendError::Closed)));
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
                        self.reply(index, Reply::Readback(Err(e)));
                        if damage {
                            return Err(AppendError::Offline);
                        }
                    }
                }
            }
            AdmissionWork::ReadReady(index, selected) => {
                if !self.interested(index) {
                    self.reply(index, Reply::Readback(Err(AppendError::Closed)));
                    return Ok(());
                }
                match self.core.plan_readback(selected) {
                    Ok(plan) => {
                        self.retirement
                            .mailbox
                            .get()
                            .0
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .slots[index]
                            .state = SlotState::ReadFlight;
                        self.read_flight = Some((index, plan.execute()));
                    }
                    Err(e) => {
                        let damage = matches!(e, AppendError::Damage);
                        self.reply(index, Reply::Readback(Err(e)));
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
                            self.timer.arm(oldest + COLLECTION_DELAY);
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
                                position: 0,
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
                mut position,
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
                let end = self.core.history.len() * MEMBERS;
                for _ in 0..64 {
                    if position == end {
                        return Err(AppendError::Offline);
                    }
                    let group = &self.core.history[position / MEMBERS];
                    if let Some(range) = group.batches[position % MEMBERS]
                        && retry_matches(&range, pid, epoch, retry)
                    {
                        self.reply(index, Reply::Native(Ok(descriptor(group, range))));
                        return Ok(());
                    }
                    position += 1;
                }
                self.admission = Some(AdmissionWork::History {
                    index,
                    pid,
                    epoch,
                    retry,
                    position,
                });
            }
        }
        Ok(())
    }
    fn reject_unaccepted_cursor(&mut self) {
        let (index, proof) = match self.admission.take() {
            Some(AdmissionWork::Readback(index, _)) | Some(AdmissionWork::ReadReady(index, _)) => {
                self.reply(index, Reply::Readback(Err(AppendError::Closed)));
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
        self.timer.disarm();
        Ok(())
    }
    async fn run(mut self) -> Result<(), WorkerError> {
        #[cfg(test)]
        if self.panic_point == Some(ActorPanicPoint::BeforeInitialDispatch) {
            panic!("actor fixture before initial dispatch");
        }
        let initial = self.startup.take().expect("preaccepted initial epoch");
        self.flight = Some(Flight::begin(
            initial,
            self.core.partition.owner().context(),
        ));
        loop {
            // Maintenance gets its own cooperative turn; its eight tracked
            // entries never compose with a Core lookup/history work quantum.
            yield_turn().await;
            if self
                .core
                .partition
                .owner()
                .context()
                .reap_bounded()
                .is_err()
            {
                break;
            }
            yield_turn().await;
            if self.flight.is_none() {
                let ready = self.collecting.as_ref().is_some_and(|g| {
                    g.cpu.frame_count() != 0
                        && (self.closing
                            || self.force_flush
                            || self.timer_ready
                            || g.ready(Instant::now()))
                });
                if ready && self.freeze().is_err() {
                    break;
                }
                if self.closing
                    && self.flight.is_none()
                    && self.admission.is_none()
                    && self.read_flight.is_none()
                    && self.checkpoint.is_none()
                {
                    self.reject_queued_closed();
                    self.set_gate(Gate::Retired);
                    self.retirement.active = false;
                    return Ok(());
                }
            }
            let event = poll_fn(|cx| self.next_event(cx)).await;
            let result = match event {
                Event::Stop => {
                    self.closing = true;
                    self.reject_unaccepted_cursor();
                    self.reject_queued_closed();
                    self.set_gate(Gate::Closing);
                    Ok(())
                }
                Event::Timer => {
                    self.timer_ready = true;
                    self.timer.disarm();
                    Ok(())
                }
                Event::Request(index, request) => self.request(index, request),
                Event::Admission => self.step_member(),
                Event::ReadDone(completed) => self.read_done(completed),
                Event::Cpu(completed) => self.cpu_done(completed),
                Event::Io(completed) => self.io_done(completed),
                Event::CheckpointStep => self.step_checkpoint(),
                Event::CheckpointCpu(completed) => self.checkpoint_cpu_done(completed),
                Event::CheckpointIo(completed) => self.checkpoint_io_done(completed),
                Event::CheckpointRetired(result) => {
                    if result.is_ok() {
                        self.checkpoint = None;
                    }
                    result
                }
            };
            if result.is_err() {
                break;
            }
        }
        // Every IO terminal event is consumed before entering Offline; no
        // succeeding group is dispatched and no projected state is replayed.
        self.core.partition.owner.fence();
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
        if let Some(CheckpointWork::Io { mut receipt, .. }) = self.checkpoint.take()
            && let Ok(outcome) = poll_fn(|cx| receipt.poll_owned(cx)).await
        {
            self.failed_checkpoint = Some(outcome);
        }
        if let Some((_, mut receipt)) = self.read_flight.take() {
            drop(poll_fn(|cx| receipt.poll_owned(cx)).await);
        }
        Ok(())
    }
    fn read_done(
        &mut self,
        completed: Result<Result<CommittedReadback, AppendError>, IoError>,
    ) -> Result<(), AppendError> {
        let (index, _) = self
            .read_flight
            .take()
            .expect("single accepted read flight");
        let result = match completed {
            Ok(result) => result,
            Err(e) => Err(e.into()),
        };
        let failed = result.is_err();
        self.reply(index, Reply::Readback(result));
        if failed {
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
            .merge(&mut self.core.partition.disk[0])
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
        self.commit_replies(&committed);
        self.core.history.push(committed);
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
                Request::Readback(_) => Reply::Readback(Err(AppendError::Closed)),
                Request::Checkpoint(_) => Reply::Checkpoint(Err(AppendError::Closed)),
            };
            self.reply(index, reply);
        }
    }
}
fn retry_matches(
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
