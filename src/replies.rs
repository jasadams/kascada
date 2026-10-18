//! Per-connection bounded framing, dispatch and ordered reply lifecycle.
//! Payload encoding/header validation belongs to transport and future codecs.
use crate::{
    buffer::{BufferError, OwnedBuffer},
    config::ValidatedConfig,
    resources::{Budget, Capacity, Count, CountBudgets, Lease, MemoryBudgets, Pool, ReserveError},
    shared::LeasedArc,
};
use std::{
    error::Error,
    fmt,
    marker::PhantomData,
    mem::size_of,
    rc::Rc,
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, ThreadId},
};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyMode {
    Response { capacity: usize },
    NoResponse,
}
#[derive(Debug)]
pub enum LedgerError {
    Reservation(ReserveError),
    Buffer(BufferError),
    Closed,
    WrongThread,
    OrdinalExhausted,
    DispatchOutOfOrder,
    AlreadyDispatched,
    AlreadyCompleted,
    NotDispatched,
    WrongMode,
    InvalidReplyLength,
    NoResponseFailure,
}
impl From<ReserveError> for LedgerError {
    fn from(e: ReserveError) -> Self {
        Self::Reservation(e)
    }
}
impl From<BufferError> for LedgerError {
    fn from(e: BufferError) -> Self {
        Self::Buffer(e)
    }
}
impl fmt::Display for LedgerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "connection ledger: {self:?}")
    }
}
impl Error for LedgerError {}
struct Lifetime {
    closed: AtomicBool,
    writing: AtomicBool,
    _connection: Lease,
}
struct Credits {
    _local: Lease,
    _global: Lease,
    _ingress: Lease,
    _terminal: Option<Lease>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Pending,
    Prepared,
    Dispatched,
    Complete,
}
struct Slot {
    ordinal: u64,
    correlation: i32,
    mode: Option<ReplyMode>,
    stage: Stage,
    buffer: Option<OwnedBuffer>,
    written: Option<usize>,
    len: usize,
    credits: LeasedArc<Mutex<Credits>>,
    lifetime: LeasedArc<Lifetime>,
}
struct State {
    owner: ThreadId,
    closed: bool,
    next_ordinal: u64,
    next_dispatch: u64,
    next_response: u64,
    dispatching: Option<u64>,
    slots: Vec<Option<Slot>>,
    local: Budget,
    global: Budget,
    ingress: Budget,
    response: Budget,
    max_response: u64,
    lifetime: LeasedArc<Lifetime>,
    _slots_storage: Lease,
}
impl State {
    fn close(&mut self) {
        self.closed = true;
        self.lifetime.get().closed.store(true, Ordering::Release);
        self.dispatching = None;
        for slot in &mut self.slots {
            slot.take();
        }
    }
    fn slot(&mut self, ordinal: u64) -> Result<&mut Slot, LedgerError> {
        if self.closed {
            return Err(LedgerError::Closed);
        }
        let index = ordinal as usize % self.slots.len();
        self.slots[index]
            .as_mut()
            .filter(|slot| slot.ordinal == ordinal)
            .ok_or(LedgerError::AlreadyCompleted)
    }
}
fn lock(shared: &LeasedArc<Mutex<State>>) -> MutexGuard<'_, State> {
    match shared.get().lock() {
        Ok(mut state) => {
            if state.lifetime.get().closed.load(Ordering::Acquire) && !state.closed {
                state.close();
            }
            state
        }
        Err(poison) => {
            let mut state = poison.into_inner();
            state.close();
            state
        }
    }
}
fn close(shared: &LeasedArc<Mutex<State>>) {
    lock(shared).close();
}
/// Local connection owner; completion tickets may cross threads, this cannot.
pub struct ConnectionLedger {
    state: LeasedArc<Mutex<State>>,
    _local: PhantomData<Rc<()>>,
}
impl ConnectionLedger {
    pub fn new(
        memory: &MemoryBudgets,
        counts: &CountBudgets,
        config: &ValidatedConfig,
    ) -> Result<Self, LedgerError> {
        let count = usize::try_from(config.raw().limits.requests_per_connection)
            .map_err(|_| ReserveError::Impossible)?;
        let bytes = count
            .checked_mul(size_of::<Option<Slot>>())
            .ok_or(ReserveError::Impossible)?;
        let ingress = memory.pool(Pool::Ingress);
        let connection = counts
            .budget(Count::Connections)
            .try_reserve(Capacity::new(0, 1))?;
        let slots_storage = ingress.try_reserve(Capacity::new(bytes as u64, 1))?;
        let lifetime = LeasedArc::try_new(
            ingress,
            Lifetime {
                closed: AtomicBool::new(false),
                writing: AtomicBool::new(false),
                _connection: connection,
            },
        )
        .map_err(|(_, e)| e)?;
        let state = State {
            owner: thread::current().id(),
            closed: false,
            next_ordinal: 0,
            next_dispatch: 0,
            next_response: 0,
            dispatching: None,
            slots: (0..count).map(|_| None).collect(),
            local: Budget::try_new(ingress, Capacity::new(0, count as u64))?,
            global: counts.budget(Count::Requests).clone(),
            ingress: ingress.clone(),
            response: memory.pool(Pool::Response).clone(),
            max_response: config.raw().limits.response_bytes,
            lifetime,
            _slots_storage: slots_storage,
        };
        let state = LeasedArc::try_new(ingress, Mutex::new(state)).map_err(|(_, e)| e)?;
        Ok(Self {
            state,
            _local: PhantomData,
        })
    }
    /// Charge unresolved request/ordinal before reading even its length prefix.
    pub fn reserve_pending(&self) -> Result<PendingRequest, LedgerError> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(LedgerError::Closed);
        }
        if state.owner != thread::current().id() {
            return Err(LedgerError::WrongThread);
        }
        let Some(next) = state.next_ordinal.checked_add(1) else {
            state.close();
            return Err(LedgerError::OrdinalExhausted);
        };
        let ordinal = state.next_ordinal;
        let index = ordinal as usize % state.slots.len();
        if state.slots[index].is_some() {
            return Err(ReserveError::Exhausted.into());
        }
        let local = state.local.try_reserve(Capacity::new(0, 1))?;
        let global = state.global.try_reserve(Capacity::new(0, 1))?;
        // Reserve bounded external ticket/guard bookkeeping in addition to the
        // already charged fixed slot array. No fanout is allocated here.
        let metadata = size_of::<PendingRequest>()
            .checked_add(size_of::<RequestTicket>())
            .and_then(|n| n.checked_add(size_of::<DispatchGuard>()))
            .ok_or(ReserveError::Impossible)?;
        let ingress = state
            .ingress
            .try_reserve(Capacity::new(metadata as u64, 1))?;
        let reference = self.state.try_clone()?;
        // Leaf lifetime has no back-reference: pre-reserve egress ownership
        // without a strong cycle or a fallible allocation at take_ready.
        let lifetime = state.lifetime.try_clone()?;
        state.slots[index] = Some(Slot {
            ordinal,
            correlation: 0,
            mode: None,
            stage: Stage::Pending,
            buffer: None,
            written: None,
            len: 0,
            credits: LeasedArc::try_new(
                &state.ingress,
                Mutex::new(Credits {
                    _local: local,
                    _global: global,
                    _ingress: ingress,
                    _terminal: None,
                }),
            )
            .map_err(|(_, e)| e)?,
            lifetime,
        });
        state.next_ordinal = next;
        Ok(PendingRequest {
            state: Some(reference),
            ordinal,
        })
    }
    pub fn reserve(&self, mode: ReplyMode, correlation: i32) -> Result<RequestTicket, LedgerError> {
        self.reserve_pending()?.prepare_reply(mode, correlation)
    }
    /// Only the wire head can retire; successful no-response slots advance it.
    pub fn take_ready(&self) -> Result<Option<ReadyReply>, LedgerError> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(LedgerError::Closed);
        }
        if state.owner != thread::current().id() {
            return Err(LedgerError::WrongThread);
        }
        if state.lifetime.get().writing.load(Ordering::Acquire) {
            return Ok(None);
        }
        loop {
            if state.next_response == state.next_ordinal {
                return Ok(None);
            }
            let index = state.next_response as usize % state.slots.len();
            let Some(slot) = state.slots[index].as_ref() else {
                return Ok(None);
            };
            if slot.ordinal != state.next_response || slot.stage != Stage::Complete {
                return Ok(None);
            }
            let slot = state.slots[index].take().expect("checked head");
            state.next_response = state
                .next_response
                .checked_add(1)
                .ok_or(LedgerError::OrdinalExhausted)?;
            if slot.mode == Some(ReplyMode::NoResponse) {
                drop(slot);
                continue;
            }
            slot.lifetime.get().writing.store(true, Ordering::Release);
            return Ok(Some(ReadyReply {
                ordinal: slot.ordinal,
                correlation: slot.correlation,
                len: slot.len,
                buffer: slot.buffer.expect("prepared response"),
                _credits: slot.credits,
                lifetime: slot.lifetime,
                written: false,
            }));
        }
    }
    pub fn close(&self) {
        close(&self.state);
    }
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }
    /// Includes extracted ReadyReply while its actual write/drop remains pending.
    pub fn inflight(&self) -> u64 {
        lock(&self.state).local.used().items
    }
}
impl Drop for ConnectionLedger {
    fn drop(&mut self) {
        self.close();
    }
}
pub struct PendingRequest {
    state: Option<LeasedArc<Mutex<State>>>,
    ordinal: u64,
}
impl PendingRequest {
    pub fn ordinal(&self) -> u64 {
        self.ordinal
    }
    /// Coordinator response preparation: every fallible reference/terminal/byte
    /// reservation precedes cooperative initialization. No mutex crosses a yield.
    pub(crate) async fn prepare_reply_cooperative(
        mut self,
        capacity: usize,
        correlation: i32,
    ) -> Result<RequestTicket, LedgerError> {
        let reference = self.state.as_ref().expect("live pending request");
        let (mut initialization, terminal, retained) = {
            let mut state = lock(reference);
            if state.closed {
                return Err(LedgerError::Closed);
            }
            if state.owner != thread::current().id() {
                return Err(LedgerError::WrongThread);
            }
            if capacity < 8 || capacity as u64 > state.max_response {
                return Err(ReserveError::Impossible.into());
            }
            let terminal = state
                .response
                .try_reserve(Capacity::new(size_of::<ReadyReply>() as u64, 1))?;
            let initialization =
                crate::buffer::BufferInitialization::prepare(&state.response, capacity)?;
            let slot = state.slot(self.ordinal)?;
            if slot.stage != Stage::Pending {
                return Err(LedgerError::AlreadyCompleted);
            }
            let retained = slot.credits.try_clone()?;
            (initialization, terminal, retained)
        };
        while !initialization.step(65536) {
            let mut yielded = false;
            std::future::poll_fn(|cx| {
                if yielded {
                    std::task::Poll::Ready(())
                } else {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        let buffer = initialization
            .finish()
            .map_err(|_| LedgerError::InvalidReplyLength)?;
        {
            let mut state = lock(reference);
            if state.closed {
                return Err(LedgerError::Closed);
            }
            if state.owner != thread::current().id() {
                return Err(LedgerError::WrongThread);
            }
            let slot = state.slot(self.ordinal)?;
            if slot.stage != Stage::Pending {
                return Err(LedgerError::AlreadyCompleted);
            }
            slot.mode = Some(ReplyMode::Response { capacity });
            slot.correlation = correlation;
            slot.buffer = Some(buffer);
            slot.credits
                .get()
                .lock()
                .expect("credit mutex unexposed")
                ._terminal = Some(terminal);
            slot.stage = Stage::Prepared;
        }
        Ok(RequestTicket {
            state: self.state.take().expect("live pending request"),
            ordinal: self.ordinal,
            correlation,
            _credits: retained,
        })
    }
    pub fn prepare_reply(
        mut self,
        mode: ReplyMode,
        correlation: i32,
    ) -> Result<RequestTicket, LedgerError> {
        let reference = self.state.as_ref().expect("live pending request");
        let retained;
        {
            let mut state = lock(reference);
            if state.closed {
                return Err(LedgerError::Closed);
            }
            if state.owner != thread::current().id() {
                return Err(LedgerError::WrongThread);
            }
            if let ReplyMode::Response { capacity } = mode
                && (capacity < 8 || capacity as u64 > state.max_response)
            {
                return Err(ReserveError::Impossible.into());
            }
            let terminal = state
                .response
                .try_reserve(Capacity::new(size_of::<ReadyReply>() as u64, 1))?;
            let buffer = match mode {
                ReplyMode::Response { capacity } => {
                    Some(OwnedBuffer::try_zeroed(&state.response, capacity)?)
                }
                ReplyMode::NoResponse => None,
            };
            let slot = state.slot(self.ordinal)?;
            if slot.stage != Stage::Pending {
                return Err(LedgerError::AlreadyCompleted);
            }
            slot.mode = Some(mode);
            slot.correlation = correlation;
            slot.buffer = buffer;
            retained = slot.credits.try_clone()?;
            slot.credits
                .get()
                .lock()
                .expect("credit mutex unexposed")
                ._terminal = Some(terminal);
            slot.stage = Stage::Prepared;
        }
        Ok(RequestTicket {
            state: self.state.take().expect("live pending request"),
            ordinal: self.ordinal,
            correlation,
            _credits: retained,
        })
    }
}
impl Drop for PendingRequest {
    fn drop(&mut self) {
        if let Some(state) = &self.state {
            close(state);
        }
    }
}
pub struct RequestTicket {
    state: LeasedArc<Mutex<State>>,
    _credits: LeasedArc<Mutex<Credits>>,
    ordinal: u64,
    correlation: i32,
}
impl RequestTicket {
    /// Retained credit witness only; routing owns completion of the original ticket.
    pub(crate) fn retain(&self) -> Result<Self, ReserveError> {
        Ok(Self {
            state: self.state.try_clone()?,
            _credits: self._credits.try_clone()?,
            ordinal: self.ordinal,
            correlation: self.correlation,
        })
    }

    pub fn ordinal(&self) -> u64 {
        self.ordinal
    }
    pub fn correlation(&self) -> i32 {
        self.correlation
    }
    /// Invalidate connection interest; accepted routing work retains this ticket's
    /// credit leaf until its real terminal completion, independently of slots.
    pub fn close(&self) {
        close(&self.state);
    }
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }
    pub fn begin_dispatch(&self) -> Result<DispatchGuard, LedgerError> {
        let mut state = lock(&self.state);
        if state.owner != thread::current().id() {
            return Err(LedgerError::WrongThread);
        }
        if state.closed {
            return Err(LedgerError::Closed);
        }
        if state.next_dispatch != self.ordinal {
            return Err(LedgerError::DispatchOutOfOrder);
        }
        if state.dispatching.is_some() {
            return Err(LedgerError::AlreadyDispatched);
        }
        if state.slot(self.ordinal)?.stage != Stage::Prepared {
            return Err(LedgerError::AlreadyDispatched);
        }
        let reference = self.state.try_clone()?;
        state.dispatching = Some(self.ordinal);
        Ok(DispatchGuard {
            state: reference,
            ordinal: self.ordinal,
            finished: false,
        })
    }
    /// Encoding only on the connection owner. This does not publish completion.
    pub fn with_response<F>(&self, write: F) -> Result<usize, LedgerError>
    where
        F: FnOnce(&mut [u8]) -> Result<usize, LedgerError>,
    {
        let mut state = lock(&self.state);
        if state.owner != thread::current().id() {
            return Err(LedgerError::WrongThread);
        }
        let slot = state.slot(self.ordinal)?;
        if slot.stage == Stage::Complete {
            return Err(LedgerError::AlreadyCompleted);
        }
        let buffer = slot.buffer.as_mut().ok_or(LedgerError::WrongMode)?;
        slot.written = None;
        let len = write(buffer.as_mut_slice())?;
        if len < 8 || len > buffer.capacity() {
            return Err(LedgerError::InvalidReplyLength);
        }
        slot.written = Some(len);
        Ok(len)
    }
    pub fn finish(&self, success: bool, reply_len: usize) -> Result<(), LedgerError> {
        let mut state = lock(&self.state);
        let slot = state.slot(self.ordinal)?;
        if slot.stage == Stage::Complete {
            return Err(LedgerError::AlreadyCompleted);
        }
        if slot.stage != Stage::Dispatched {
            return Err(LedgerError::NotDispatched);
        }
        if slot.mode == Some(ReplyMode::NoResponse) {
            if !success {
                state.close();
                return Err(LedgerError::NoResponseFailure);
            }
            if reply_len != 0 {
                return Err(LedgerError::InvalidReplyLength);
            }
        } else if slot.written != Some(reply_len) {
            return Err(LedgerError::InvalidReplyLength);
        }
        slot.len = reply_len;
        slot.stage = Stage::Complete;
        Ok(())
    }
}
impl Drop for RequestTicket {
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        if !state.closed {
            let index = self.ordinal as usize % state.slots.len();
            if state.slots[index]
                .as_ref()
                .is_some_and(|slot| slot.ordinal == self.ordinal && slot.stage != Stage::Complete)
            {
                state.close();
            }
        }
    }
}
pub struct DispatchGuard {
    state: LeasedArc<Mutex<State>>,
    ordinal: u64,
    finished: bool,
}
impl DispatchGuard {
    /// Caller proves every decoded destination was queued or explicitly rejected.
    pub fn finish(mut self) -> Result<(), LedgerError> {
        {
            let mut state = lock(&self.state);
            if state.closed {
                return Err(LedgerError::Closed);
            }
            if state.owner != thread::current().id() {
                return Err(LedgerError::WrongThread);
            }
            if state.dispatching != Some(self.ordinal) || state.next_dispatch != self.ordinal {
                return Err(LedgerError::DispatchOutOfOrder);
            }
            if state.slot(self.ordinal)?.stage != Stage::Prepared {
                return Err(LedgerError::AlreadyDispatched);
            }
            let next = state
                .next_dispatch
                .checked_add(1)
                .ok_or(LedgerError::OrdinalExhausted)?;
            state.slot(self.ordinal)?.stage = Stage::Dispatched;
            state.next_dispatch = next;
            state.dispatching = None;
        }
        self.finished = true;
        Ok(())
    }
}
impl Drop for DispatchGuard {
    fn drop(&mut self) {
        if !self.finished {
            close(&self.state);
        }
    }
}
pub struct ReadyReply {
    ordinal: u64,
    correlation: i32,
    len: usize,
    buffer: OwnedBuffer,
    _credits: LeasedArc<Mutex<Credits>>,
    lifetime: LeasedArc<Lifetime>,
    written: bool,
}
impl ReadyReply {
    pub fn mark_written(&mut self) -> Result<(), LedgerError> {
        if self.is_closed() {
            return Err(LedgerError::Closed);
        }
        self.written = true;
        Ok(())
    }
    pub fn ordinal(&self) -> u64 {
        self.ordinal
    }
    pub fn correlation(&self) -> i32 {
        self.correlation
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn buffer(&self) -> &OwnedBuffer {
        &self.buffer
    }
    pub fn as_slice(&self) -> &[u8] {
        &self.buffer.as_slice()[..self.len]
    }
    pub fn is_closed(&self) -> bool {
        self.lifetime.get().closed.load(Ordering::Acquire)
    }
}

impl Drop for ReadyReply {
    fn drop(&mut self) {
        if !self.written {
            self.lifetime.get().closed.store(true, Ordering::Release);
        }
        self.lifetime.get().writing.store(false, Ordering::Release);
    }
}

#[cfg(test)]
#[path = "replies/coordinator_tests.rs"]
mod coordinator_tests;
