//! Bounded local routing. No protocol handler, storage engine or durable success.
use crate::{
    buffer::SharedBuffer,
    identity::{AssignmentGeneration, ConfigVersion, LeaderEpoch, PartitionId},
    replies::{DispatchGuard, LedgerError, RequestTicket},
    resources::{Budget, Capacity, Count, Lease, Pool, ReserveError},
    runtime::{OwnerToken, ShardContext, WorkerError},
    shared::LeasedArc,
};
use std::{
    future::{Future, poll_fn},
    marker::PhantomData,
    mem::size_of,
    ops::Range,
    pin::Pin,
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Instant,
};

#[derive(Clone, Debug)]
pub struct Binding {
    pub partition: PartitionId,
    pub owner: OwnerToken,
    pub assignment: AssignmentGeneration,
    pub config: ConfigVersion,
    pub epoch: LeaderEpoch,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoAdmission {
    Busy,
    Closed,
    Cancelled,
    Expired,
    StaleBinding,
    Pressure,
}
impl std::fmt::Display for NoAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "proven no admission: {self:?}")
    }
}
impl std::error::Error for NoAdmission {}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Rejected(NoAdmission),
    Completed(u64),
    OperationFailed(i32),
    Unknown,
}
pub struct Destination {
    pub binding: Binding,
    pub range: Range<usize>,
    pub operation_bytes: u64,
}
struct ResultState<const N: usize> {
    outcomes: [Option<Outcome>; N],
    waker: Option<Waker>,
    waiting: bool,
}
struct Results<const N: usize> {
    interest: AtomicBool,
    state: Mutex<ResultState<N>>,
    ticket: Mutex<Option<RequestTicket>>,
    _retention: RequestTicket,
    frame: SharedBuffer,
    acceptance: [std::sync::atomic::AtomicU8; N],
}
pub struct Receipt<const N: usize> {
    results: LeasedArc<Results<N>>,
}
impl<const N: usize> Receipt<N> {
    pub fn cancel(&self) {
        self.results.get().interest.store(false, Ordering::Release);
        for state in &self.results.get().acceptance {
            let _ = state.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire);
        }
        if let Some(ticket) = self
            .results
            .get()
            .ticket
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            ticket.close();
        }
    }
    pub fn take_ticket(&self) -> Option<RequestTicket> {
        if self.is_complete() {
            self.results
                .get()
                .ticket
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
        } else {
            None
        }
    }
    pub(crate) fn timeout_ticket(&self) -> Option<RequestTicket> {
        self.results.get().interest.store(false, Ordering::Release);
        for state in &self.results.get().acceptance {
            let _ = state.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire);
        }
        self.results
            .get()
            .ticket
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
    pub fn outcomes(&self) -> [Option<Outcome>; N] {
        self.results
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .outcomes
    }
    pub fn wait(&self) -> Result<ReceiptWait<'_, N>, ReserveError> {
        let mut state = self
            .results
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.waiting {
            return Err(ReserveError::Exhausted);
        }
        state.waiting = true;
        Ok(ReceiptWait { receipt: self })
    }
    pub fn is_complete(&self) -> bool {
        self.outcomes().iter().all(Option::is_some)
    }
}
impl<const N: usize> Drop for Receipt<N> {
    fn drop(&mut self) {
        self.cancel();
    }
}
/// Exactly one aggregation waiter; registering, checking and completing share a lock.
pub struct ReceiptWait<'a, const N: usize> {
    receipt: &'a Receipt<N>,
}
impl<const N: usize> Future for ReceiptWait<'_, N> {
    type Output = [Option<Outcome>; N];
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self
            .receipt
            .results
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.outcomes.iter().all(Option::is_some) {
            Poll::Ready(state.outcomes)
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
impl<const N: usize> Drop for ReceiptWait<'_, N> {
    fn drop(&mut self) {
        let mut state = self
            .receipt
            .results
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.waiting = false;
        state.waker = None;
    }
}
struct Completion<const N: usize> {
    results: LeasedArc<Results<N>>,
    index: usize,
    accepted: bool,
    finished: bool,
}
impl<const N: usize> Completion<N> {
    fn finish(&mut self, outcome: Outcome) {
        if !self.finished {
            let wake = {
                let mut state = self
                    .results
                    .get()
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                state.outcomes[self.index] = Some(outcome);
                state.waker.take()
            };
            if let Some(waker) = wake {
                waker.wake();
            }
            self.finished = true;
        }
    }
    fn interested(&self) -> bool {
        self.results.get().interest.load(Ordering::Acquire)
            && self
                .results
                .get()
                .ticket
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_some_and(|ticket| !ticket.is_closed())
    }
}
impl<const N: usize> Drop for Completion<N> {
    fn drop(&mut self) {
        self.finish(if self.accepted {
            Outcome::Unknown
        } else {
            Outcome::Rejected(NoAdmission::Cancelled)
        });
    }
}
pub(crate) struct Envelope<const N: usize> {
    pub(crate) destination: Destination,
    deadline: Instant,
    completion: Completion<N>,
}

impl<const N: usize> Envelope<N> {
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(crate) fn reject(mut self, reason: NoAdmission) {
        self.completion.finish(Outcome::Rejected(reason));
    }
}

/// Global per-connection routing barrier: all targets settle before the next frame.
/// Execution and terminal completion on different owners remain independent.
/// Caller misuse is distinct from a refusal proving the envelope was not queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    InvalidDestination,
    AlreadySettled,
    NoAdmission(NoAdmission),
}
impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "dispatch send: {self:?}")
    }
}
impl std::error::Error for SendError {}
pub struct Dispatch<const N: usize> {
    guard: Option<DispatchGuard>,
    envelopes: [Option<Envelope<N>>; N],
    _storage: Lease,
}
impl<const N: usize> Dispatch<N> {
    /// All result/reference representation is charged before the first handoff.
    pub fn new(
        ticket: RequestTicket,
        ctx: &ShardContext,
        frame: SharedBuffer,
        destinations: [Destination; N],
        deadline: Instant,
    ) -> Result<(Self, Receipt<N>), LedgerError> {
        Self::sparse(ticket, ctx, frame, destinations.map(Some), deadline)
    }
    /// Inline bounded slots; absent destinations are terminal and never dispatched.
    pub(crate) fn sparse(
        ticket: RequestTicket,
        ctx: &ShardContext,
        frame: SharedBuffer,
        destinations: [Option<Destination>; N],
        deadline: Instant,
    ) -> Result<(Self, Receipt<N>), LedgerError> {
        if N == 0
            || destinations.iter().flatten().count() as u64 > ctx.config().raw().limits.partitions
            || destinations
                .iter()
                .flatten()
                .any(|d| d.range.start > d.range.end || d.range.end > frame.capacity())
        {
            return Err(ReserveError::Impossible.into());
        }
        let budget = ctx.memory().pool(Pool::Ingress);
        // Fixed scratch is reserved before construction; sorting does not allocate.
        let _identity_scratch =
            budget.try_reserve(Capacity::new(size_of::<[PartitionId; N]>() as u64, 1))?;
        for (i, destination) in destinations.iter().enumerate() {
            if let Some(d) = destination
                && destinations[..i]
                    .iter()
                    .flatten()
                    .any(|other| other.binding.partition == d.binding.partition)
            {
                return Err(ReserveError::Impossible.into());
            }
        }

        let guard = ticket.begin_dispatch()?;
        let results = LeasedArc::try_new(
            budget,
            Results {
                interest: AtomicBool::new(true),
                state: Mutex::new(ResultState {
                    outcomes: std::array::from_fn(|i| {
                        if destinations[i].is_some() {
                            None
                        } else {
                            Some(Outcome::Completed(0))
                        }
                    }),
                    waker: None,
                    waiting: false,
                }),
                _retention: ticket.retain()?,
                ticket: Mutex::new(Some(ticket)),
                frame,
                acceptance: std::array::from_fn(|_| std::sync::atomic::AtomicU8::new(0)),
            },
        )
        .map_err(|(_, e)| e)?;
        // Fixed inline dispatch/envelope storage also lives on the caller's stack.
        // Its retained representation has a separate lease until routing settles.
        let storage = budget.try_reserve(Capacity::new(size_of::<Dispatch<N>>() as u64, 1))?;
        let mut envelopes: [Option<Envelope<N>>; N] = std::array::from_fn(|_| None);
        for (index, destination) in destinations.into_iter().enumerate() {
            let Some(destination) = destination else {
                continue;
            };
            envelopes[index] = Some(Envelope {
                destination,
                deadline,
                completion: Completion {
                    results: results.try_clone()?,
                    index,
                    accepted: false,
                    finished: false,
                },
            });
        }
        // Keep dispatch storage with the guard, through all target handoffs.
        Ok((
            Self {
                guard: Some(guard),
                envelopes,
                _storage: storage,
            },
            Receipt { results },
        ))
    }
    pub fn send<const Q: usize>(
        &mut self,
        index: usize,
        sender: &Sender<N, Q>,
    ) -> Result<(), SendError> {
        self.send_context(
            index,
            sender,
            #[cfg(test)]
            None,
        )
    }
    #[cfg(test)]
    pub(crate) fn send_witness_context<const Q: usize>(
        &mut self,
        index: usize,
        sender: &Sender<N, Q>,
        ctx: &ShardContext,
    ) -> Result<(), SendError> {
        self.send_context(index, sender, Some(ctx))
    }
    fn send_context<const Q: usize>(
        &mut self,
        index: usize,
        sender: &Sender<N, Q>,
        #[cfg(test)] ctx: Option<&ShardContext>,
    ) -> Result<(), SendError> {
        let Some(slot) = self.envelopes.get_mut(index) else {
            return Err(SendError::InvalidDestination);
        };
        let Some(envelope) = slot.take() else {
            return Err(SendError::AlreadySettled);
        };
        match sender.send(
            envelope,
            #[cfg(test)]
            ctx,
        ) {
            Ok(()) => Ok(()),
            Err((envelope, error)) => {
                *slot = Some(envelope);
                Err(SendError::NoAdmission(error))
            }
        }
    }
    pub fn reject(&mut self, index: usize, reason: NoAdmission) -> bool {
        if let Some(Some(mut envelope)) = self.envelopes.get_mut(index).map(Option::take) {
            envelope.completion.finish(Outcome::Rejected(reason));
            true
        } else {
            false
        }
    }
    pub fn finish(mut self) -> Result<(), LedgerError> {
        if self.envelopes.iter().any(Option::is_some) {
            return Err(LedgerError::NotDispatched);
        }
        self.guard.take().expect("live dispatch guard").finish()
    }
}

struct Queue<const N: usize, const Q: usize> {
    slots: [Option<Envelope<N>>; Q],
    head: usize,
    len: usize,
    high_water: usize,
    closed: bool,
    waker: Option<Waker>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MailboxSnapshot {
    pub queued: usize,
    pub high_water: usize,
    pub capacity: usize,
    pub refusals: u64,
    pub closed: bool,
}
struct Mailbox<const N: usize, const Q: usize> {
    state: Mutex<Queue<N, Q>>,
    refusals: AtomicU64,
}
impl<const N: usize, const Q: usize> Mailbox<N, Q> {
    fn snapshot(&self) -> MailboxSnapshot {
        let q = self.state.lock().unwrap_or_else(|e| e.into_inner());
        MailboxSnapshot {
            queued: q.len,
            high_water: q.high_water,
            capacity: Q,
            refusals: self.refusals.load(Ordering::Relaxed),
            closed: q.closed,
        }
    }
}
pub struct Sender<const N: usize, const Q: usize> {
    queue: LeasedArc<Mailbox<N, Q>>,
}
pub struct Receiver<const N: usize, const Q: usize> {
    queue: LeasedArc<Mailbox<N, Q>>,
}
/// Queue state has a single receiver; its mutex protects transfer, never partition state.
/// Critical sections have fixed finite work and contain no I/O, await, allocation
/// or handler callback. A descheduled lock holder can delay receiver scheduling;
/// no wait-free or hard latency guarantee is claimed. Sender admission never waits.
pub fn mailbox<const N: usize, const Q: usize>(
    ctx: &ShardContext,
) -> Result<(Sender<N, Q>, Receiver<N, Q>), ReserveError> {
    if N as u64 > ctx.config().raw().limits.partitions {
        return Err(ReserveError::Impossible);
    }
    sparse_mailbox(ctx)
}
/// Inline sparse capacity may exceed the number of real destinations. Every
/// submitted aggregate still enforces the configured real-partition bound.
pub(crate) fn sparse_mailbox<const N: usize, const Q: usize>(
    ctx: &ShardContext,
) -> Result<(Sender<N, Q>, Receiver<N, Q>), ReserveError> {
    if N == 0 || Q == 0 || Q as u64 > ctx.config().raw().limits.operations {
        return Err(ReserveError::Impossible);
    }
    let budget = ctx.memory().pool(Pool::Ingress);
    let queue = LeasedArc::try_new(
        budget,
        Mailbox {
            state: Mutex::new(Queue {
                slots: std::array::from_fn(|_| None),
                head: 0,
                len: 0,
                high_water: 0,
                closed: false,
                waker: None,
            }),
            refusals: AtomicU64::new(0),
        },
    )
    .map_err(|(_, e)| e)?;
    Ok((
        Sender {
            queue: queue.try_clone()?,
        },
        Receiver { queue },
    ))
}
impl<const N: usize, const Q: usize> Sender<N, Q> {
    pub fn snapshot(&self) -> MailboxSnapshot {
        self.queue.get().snapshot()
    }
    pub fn try_clone(&self) -> Result<Self, ReserveError> {
        Ok(Self {
            queue: self.queue.try_clone()?,
        })
    }
    // Returning the inline envelope preserves rollback without a new allocation.
    #[allow(clippy::result_large_err)]
    fn send(
        &self,
        envelope: Envelope<N>,
        #[cfg(test)] ctx: Option<&ShardContext>,
    ) -> Result<(), (Envelope<N>, NoAdmission)> {
        let wake = {
            let mut queue = match self.queue.get().state.try_lock() {
                Ok(q) => q,
                Err(_) => {
                    crate::resources::increment(&self.queue.get().refusals);
                    #[cfg(test)]
                    if let Some(ctx) = ctx {
                        crate::bootstrap::produce_routing_failure_fixture(
                            ctx,
                            &envelope.destination.binding,
                            "sender-lock-busy",
                            &NoAdmission::Busy,
                            Some(crate::bootstrap::ProduceQueueWitness {
                                lock_busy: true,
                                queued: None,
                                high_water: None,
                                capacity: Q,
                                refusals: self.queue.get().refusals.load(Ordering::Relaxed),
                                closed: None,
                                acceptance: envelope.completion.results.get().acceptance
                                    [envelope.completion.index]
                                    .load(Ordering::Acquire),
                            }),
                            None,
                        );
                    }
                    return Err((envelope, NoAdmission::Busy));
                }
            };
            if queue.closed {
                crate::resources::increment(&self.queue.get().refusals);
                return Err((envelope, NoAdmission::Closed));
            }
            if queue.len == Q {
                crate::resources::increment(&self.queue.get().refusals);
                #[cfg(test)]
                let observation = crate::bootstrap::ProduceQueueWitness {
                    lock_busy: false,
                    queued: Some(queue.len),
                    high_water: Some(queue.high_water),
                    capacity: Q,
                    refusals: self.queue.get().refusals.load(Ordering::Relaxed),
                    closed: Some(queue.closed),
                    acceptance: envelope.completion.results.get().acceptance
                        [envelope.completion.index]
                        .load(Ordering::Acquire),
                };
                drop(queue);
                #[cfg(test)]
                if let Some(ctx) = ctx {
                    crate::bootstrap::produce_routing_failure_fixture(
                        ctx,
                        &envelope.destination.binding,
                        "sender-full",
                        &NoAdmission::Busy,
                        Some(observation),
                        None,
                    );
                }
                return Err((envelope, NoAdmission::Busy));
            }
            let index = (queue.head + queue.len) % Q;
            queue.slots[index] = Some(envelope);
            queue.len += 1;
            queue.high_water = queue.high_water.max(queue.len);
            queue.waker.take()
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        Ok(())
    }
}
impl<const N: usize, const Q: usize> Receiver<N, Q> {
    pub fn snapshot(&self) -> MailboxSnapshot {
        self.queue.get().snapshot()
    }
    pub fn close(&mut self) {
        let mut queue = self
            .queue
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        queue.closed = true;
        for slot in &mut queue.slots {
            if let Some(mut envelope) = slot.take() {
                envelope
                    .completion
                    .finish(Outcome::Rejected(NoAdmission::Closed));
            }
        }
        queue.len = 0;
        if let Some(waker) = queue.waker.take() {
            drop(queue);
            waker.wake();
        }
    }
    pub(crate) async fn receive(&mut self) -> Option<Envelope<N>> {
        poll_fn(|cx| {
            let mut queue = self
                .queue
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if queue.len != 0 {
                let head = queue.head;
                let value = queue.slots[head].take();
                queue.head = (head + 1) % Q;
                queue.len -= 1;
                Poll::Ready(value)
            } else if queue.closed {
                Poll::Ready(None)
            } else {
                queue.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}
impl<const N: usize, const Q: usize> Drop for Receiver<N, Q> {
    fn drop(&mut self) {
        self.close();
    }
}

struct PartitionQuota {
    budget: Budget,
    _count: Lease,
    storage_claimed: AtomicBool,
    storage_active: AtomicBool,
}
/// Linear claim on the existing routing identity/quota. It does not allocate a
/// second partition count or expose shared mutable partition state.
pub struct StorageClaim {
    quota: LeasedArc<PartitionQuota>,
    binding: Binding,
    _metadata: Lease,
}
impl StorageClaim {
    pub fn binding(&self) -> &Binding {
        &self.binding
    }
    pub fn budget(&self) -> &Budget {
        &self.quota.get().budget
    }
    pub fn is_active(&self) -> bool {
        self.quota.get().storage_active.load(Ordering::Acquire)
    }
}
impl Drop for StorageClaim {
    fn drop(&mut self) {
        self.quota
            .get()
            .storage_claimed
            .store(false, Ordering::Release);
    }
}
struct Partition {
    binding: Binding,
    quota: LeasedArc<PartitionQuota>,
    active: bool,
}
/// Fixed owner-local inventory, no shared mutable partition authority.
pub(crate) struct PreparedOperation<F>(pub(crate) F);
pub struct Partitions<const P: usize> {
    slots: [Option<Partition>; P],
    _storage: Lease,
    _local: PhantomData<Rc<()>>,
}
impl<const P: usize> Partitions<P> {
    pub fn new(ctx: &ShardContext) -> Result<Self, ReserveError> {
        if P == 0 || P as u64 > ctx.config().raw().limits.partitions {
            return Err(ReserveError::Impossible);
        }
        let storage = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<Self>() as u64, 1))?;
        Ok(Self {
            slots: std::array::from_fn(|_| None),
            _storage: storage,
            _local: PhantomData,
        })
    }
    /// Activation/recovery is a later partition-engine responsibility. This
    /// inventory constructs one authoritative local quota per registered identity.
    pub fn insert(&mut self, ctx: &ShardContext, binding: Binding) -> Result<(), ReserveError> {
        if ctx.validate(&binding.owner).is_err()
            || self
                .slots
                .iter()
                .flatten()
                .any(|p| p.binding.partition == binding.partition)
        {
            return Err(ReserveError::Impossible);
        }
        let slot = self
            .slots
            .iter_mut()
            .find(|p| p.is_none())
            .ok_or(ReserveError::Exhausted)?;
        let count = ctx
            .counts()
            .budget(Count::Partitions)
            .try_reserve(Capacity::new(0, 1))?;
        let budget = Budget::try_new(
            ctx.memory().pool(Pool::Native),
            Capacity::new(
                ctx.config().raw().limits.partition_bytes,
                ctx.config().raw().limits.partition_operations,
            ),
        )?;
        let quota = LeasedArc::try_new(
            ctx.memory().pool(Pool::Native),
            PartitionQuota {
                budget,
                _count: count,
                storage_claimed: AtomicBool::new(false),
                storage_active: AtomicBool::new(true),
            },
        )
        .map_err(|(_, e)| e)?;
        *slot = Some(Partition {
            binding,
            quota,
            active: true,
        });
        Ok(())
    }
    /// Close local admission. Accepted tasks retain their own terminal plans.
    pub fn fence(&mut self, id: PartitionId) -> bool {
        if let Some(p) = self
            .slots
            .iter_mut()
            .flatten()
            .find(|p| p.binding.partition == id)
        {
            p.active = false;
            p.quota.get().storage_active.store(false, Ordering::Release);
            true
        } else {
            false
        }
    }
    /// Owner-local storage consumes a unique claim; immutable accepted job scope
    /// may retain it until actual retirement before another engine can bind.
    pub fn claim_storage(
        &mut self,
        ctx: &ShardContext,
        id: PartitionId,
    ) -> Result<StorageClaim, ReserveError> {
        let p = self
            .slots
            .iter()
            .flatten()
            .find(|p| p.active && p.binding.partition == id)
            .ok_or(ReserveError::Impossible)?;
        if ctx.validate(&p.binding.owner).is_err() {
            return Err(ReserveError::Impossible);
        }
        let metadata = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<StorageClaim>() as u64, 1))?;
        let quota = p.quota.try_clone()?;
        if quota
            .get()
            .storage_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(ReserveError::Exhausted);
        }
        Ok(StorageClaim {
            quota,
            binding: p.binding.clone(),
            _metadata: metadata,
        })
    }
    /// Sequential preparation preserves owner-side ordering decisions; the returned
    /// futures may finish independently. Preparation runs only after full admission.
    /// The handler's heap/state and storage completion boundary remain its contract.
    pub async fn process_one<const N: usize, const Q: usize, F, Fut>(
        &mut self,
        ctx: &ShardContext,
        receiver: &mut Receiver<N, Q>,
        prepare: F,
    ) -> Result<bool, WorkerError>
    where
        F: FnOnce(PartitionId, &[u8]) -> Fut,
        Fut: Future<Output = Result<u64, i32>> + 'static,
    {
        let Some(envelope) = receiver.receive().await else {
            return Ok(false);
        };
        self.process_owned(ctx, envelope, move |binding, frame, range| {
            prepare(binding.partition, &frame.as_slice()[range])
        })
        .await?;
        Ok(true)
    }
    pub(crate) async fn process_owned<const N: usize, F, Fut>(
        &mut self,
        ctx: &ShardContext,
        envelope: Envelope<N>,
        prepare: F,
    ) -> Result<(), WorkerError>
    where
        F: FnOnce(Binding, SharedBuffer, Range<usize>) -> Fut,
        Fut: Future<Output = Result<u64, i32>> + 'static,
    {
        self.process_prepared(ctx, envelope, move |binding, frame, range| {
            std::future::ready(PreparedOperation(prepare(binding, frame, range)))
        })
        .await
    }
    /// Sequential bounded preparation reaches canonical append submission before
    /// the next envelope; only terminal waits run independently.
    pub(crate) async fn process_prepared<const N: usize, F, Prep, Fut>(
        &mut self,
        ctx: &ShardContext,
        mut envelope: Envelope<N>,
        prepare: F,
    ) -> Result<(), WorkerError>
    where
        F: FnOnce(Binding, SharedBuffer, Range<usize>) -> Prep,
        Prep: Future<Output = PreparedOperation<Fut>>,
        Fut: Future<Output = Result<u64, i32>> + 'static,
    {
        let reject = if !envelope.completion.interested() {
            Some(NoAdmission::Cancelled)
        } else if Instant::now() >= envelope.deadline {
            Some(NoAdmission::Expired)
        } else if ctx.validate(&envelope.destination.binding.owner).is_err() {
            Some(NoAdmission::StaleBinding)
        } else {
            None
        };
        if let Some(reason) = reject {
            envelope.completion.finish(Outcome::Rejected(reason));
            return Ok(());
        }
        let binding = &envelope.destination.binding;
        let Some(partition) = self.slots.iter().flatten().find(|p| {
            p.active
                && p.binding.partition == binding.partition
                && p.binding.assignment == binding.assignment
                && p.binding.config == binding.config
                && p.binding.epoch == binding.epoch
        }) else {
            envelope
                .completion
                .finish(Outcome::Rejected(NoAdmission::StaleBinding));
            return Ok(());
        };
        // Retired inventory cannot refund identity/backing while accepted work lives.
        // Reference metadata is reserved before partition/global execution credits.
        let authority = match partition.quota.try_clone() {
            Ok(quota) => quota,
            Err(_error) => {
                #[cfg(test)]
                crate::bootstrap::produce_routing_failure_fixture(
                    ctx,
                    &envelope.destination.binding,
                    "routing-control",
                    &_error,
                    None,
                    Some(&partition.quota.get().budget),
                );
                envelope
                    .completion
                    .finish(Outcome::Rejected(NoAdmission::Pressure));
                return Ok(());
            }
        };
        let max = size_of::<Accepted<Fut, N>>()
            .checked_add(size_of::<Fut>())
            .and_then(|n| n.checked_add(size_of::<Prep>()))
            .ok_or_else(|| WorkerError("routing future size overflow".into()))?;
        let permit = match ctx.reserve_partition_task(
            &authority.get().budget,
            envelope.destination.operation_bytes,
            max,
        ) {
            Ok(p) => p,
            Err(error) => {
                #[cfg(test)]
                crate::bootstrap::produce_routing_failure_fixture(
                    ctx,
                    &envelope.destination.binding,
                    "routing-task",
                    &error,
                    None,
                    Some(&authority.get().budget),
                );
                #[cfg(test)]
                eprintln!(
                    "Produce source=routing-task error={error:?} partition={:?} native={:?}",
                    authority.get().budget.used(),
                    ctx.memory().pool(Pool::Native).used()
                );
                #[cfg(not(test))]
                let _ = error;
                envelope
                    .completion
                    .finish(Outcome::Rejected(NoAdmission::Pressure));
                return Ok(());
            }
        };
        if Instant::now() >= envelope.deadline {
            envelope
                .completion
                .finish(Outcome::Rejected(NoAdmission::Expired));
            drop(permit);
            return Ok(());
        }
        let frame = match envelope.completion.results.get().frame.try_clone() {
            Ok(frame) => frame,
            Err(_error) => {
                #[cfg(test)]
                crate::bootstrap::produce_routing_failure_fixture(
                    ctx,
                    &envelope.destination.binding,
                    "routing-frame",
                    &_error,
                    None,
                    Some(&partition.quota.get().budget),
                );
                envelope
                    .completion
                    .finish(Outcome::Rejected(NoAdmission::Pressure));
                return Ok(());
            }
        };
        // The complete quota plan's final runtime gate is the acceptance boundary.
        // Interest cancellation afterward cannot retract this accepted operation.
        if !envelope.completion.interested()
            || envelope.completion.results.get().acceptance[envelope.completion.index]
                .compare_exchange(0, 2, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            envelope
                .completion
                .finish(Outcome::Rejected(NoAdmission::Cancelled));
            drop(permit);
            return Ok(());
        }
        envelope.completion.accepted = true;
        let future = prepare(binding.clone(), frame, envelope.destination.range.clone())
            .await
            .0;
        let work = Accepted {
            future: Box::pin(future),
            completion: envelope.completion,
            _authority: authority,
        };
        if let Err((permit, work, _)) = permit.launch(work) {
            // Preserve accepted work even on an internal launch/representation error.
            // Inline completion is still this owner's same operation, never a retry.
            let result = work.await;
            drop(permit);
            result?;
        }
        Ok(())
    }
}
struct Accepted<Fut, const N: usize> {
    future: Pin<Box<Fut>>,
    completion: Completion<N>,
    _authority: LeasedArc<PartitionQuota>,
}
impl<Fut: Future<Output = Result<u64, i32>>, const N: usize> Future for Accepted<Fut, N> {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.future.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.completion.finish(match result {
                    Ok(value) => Outcome::Completed(value),
                    Err(error) => Outcome::OperationFailed(error),
                });
                Poll::Ready(Ok(()))
            }
        }
    }
}
