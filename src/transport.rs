//! Owned, bounded TCP framing only. This module implements no Kafka API handler.
use crate::runtime::{ShardContext, TaskPermit, WorkerError};
use crate::{
    buffer::{BufferError, OwnedBuffer},
    config::ValidatedConfig,
    replies::{PendingRequest, ReadyReply},
    resources::{Budget, Capacity, Count, CountBudgets, Lease, Pool, ReserveError},
};
use compio::{
    BufResult,
    buf::{IntoInner, IoBuf},
    driver::{ToSharedFd, op::ShutdownSocket},
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use std::{
    fmt,
    future::{Future, poll_fn},
    mem::size_of,
    pin::Pin,
    task::Poll,
    time::Instant,
};

#[derive(Debug)]
pub enum TransportError {
    Io(std::io::Error),
    Admission(ReserveError),
    Buffer(BufferError),
    CleanEof,
    TruncatedHeader,
    TruncatedBody,
    InvalidLength,
    InvalidReply,
    Deadline,
    Busy,
    Closed,
    BlockingLinger,
    WrongRuntime,
}
impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TCP framing: {self:?}")
    }
}
impl std::error::Error for TransportError {}
impl From<std::io::Error> for TransportError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<BufferError> for TransportError {
    fn from(e: BufferError) -> Self {
        Self::Buffer(e)
    }
}
impl From<ReserveError> for TransportError {
    fn from(e: ReserveError) -> Self {
        Self::Admission(e)
    }
}

/// Acquired before accepting a socket; connection/request limits are separate.
pub struct SocketPermit {
    _fd: Lease,
}
impl SocketPermit {
    pub fn try_reserve(counts: &CountBudgets) -> Result<Self, ReserveError> {
        Ok(Self {
            _fd: counts
                .budget(Count::FileDescriptors)
                .try_reserve(Capacity::new(0, 1))?,
        })
    }
}

pub use crate::buffer::IoOwned;
struct ReplyIo(ReadyReply);
impl IoBuf for ReplyIo {
    fn as_init(&self) -> &[u8] {
        self.0.as_slice()
    }
}

async fn shutdown(stream: &TcpStream) -> Result<(), TransportError> {
    let result = compio::runtime::submit(ShutdownSocket::new(
        stream.to_shared_fd(),
        std::net::Shutdown::Both,
    ))
    .await
    .0;
    match result {
        Err(e) if e.kind() == std::io::ErrorKind::NotConnected => Ok(()),
        other => other.map(|_| ()).map_err(Into::into),
    }
}
/// Never drop a submitted future on timeout. Shutdown wakes socket I/O, then
/// observe its terminal result before its buffer and attached credits can retire.
async fn timed_io<B, F>(
    future: F,
    stream: &TcpStream,
    deadline: Instant,
) -> Result<BufResult<usize, B>, TransportError>
where
    F: Future<Output = BufResult<usize, B>>,
{
    if Instant::now() >= deadline {
        return Err(TransportError::Deadline);
    }
    let mut io = std::pin::pin!(future);
    let mut timer = std::pin::pin!(compio::time::sleep(
        deadline.saturating_duration_since(Instant::now())
    ));
    let expired = poll_fn(|cx| {
        if let Poll::Ready(result) = io.as_mut().poll(cx) {
            return Poll::Ready(Ok(result));
        }
        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(()));
        }
        Poll::Pending
    })
    .await;
    match expired {
        Ok(result) => Ok(result),
        Err(()) => {
            let stopped = shutdown(stream).await;
            let terminal = io.await;
            drop(terminal);
            stopped?;
            Err(TransportError::Deadline)
        }
    }
}

type ReadResult = Result<(OwnedBuffer, PendingRequest), TransportError>;
type ReadOperation = Pin<Box<dyn Future<Output = ReadResult>>>;
type WriteOperation = Pin<Box<dyn Future<Output = Result<(), TransportError>>>>;
type CloseOperation = Pin<Box<dyn Future<Output = Result<(), WorkerError>>>>;
struct Held<F> {
    future: F,
    _credit: Lease,
}
impl<F: Future> Future for Held<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        // SAFETY: future remains at a stable address for the whole Held lifetime;
        // credit is never moved independently of the pinned future.
        unsafe { self.map_unchecked_mut(|this| &mut this.future) }.poll(cx)
    }
}
fn charged<F: Future + 'static>(
    future: F,
    budget: &Budget,
) -> Result<Pin<Box<dyn Future<Output = F::Output>>>, TransportError> {
    let charge = size_of::<Held<F>>()
        .checked_add(size_of::<usize>() * 2)
        .ok_or(TransportError::InvalidLength)?;
    let credit = budget.try_reserve(Capacity::new(charge as u64, 1))?;
    Ok(Box::pin(Held {
        future,
        _credit: credit,
    }))
}

pub struct Session {
    stream: Option<TcpStream>,
    socket: Option<SocketPermit>,
    session_credit: Option<Lease>,
    cleanup: Option<TaskPermit>,
    ingress: Budget,
    responses: Budget,
    maximum: usize,
    runtime_waker: std::task::Waker,
    reading: Option<ReadOperation>,
    writing: Option<WriteOperation>,
    closing: Option<CloseOperation>,
}
/// Linear pre-accept custody; attaching uses accepted credits during Closing.
/// The wrapper and attached Session share the same funded representation.
pub struct PreparedSession(Session);
/// Unaccepted socket and original cleanup custody; the caller must observe
/// physical close before returning its descriptor credit, or retry attachment
/// on the original owner. No error path discards an accepted descriptor.
pub struct SessionStartFailure {
    stream: TcpStream,
    socket: SocketPermit,
    prepared: Option<PreparedSession>,
    pub error: TransportError,
}
impl fmt::Debug for SessionStartFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}
impl fmt::Display for SessionStartFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}
impl SessionStartFailure {
    pub fn into_parts(
        self,
    ) -> (
        TcpStream,
        SocketPermit,
        Option<PreparedSession>,
        TransportError,
    ) {
        (self.stream, self.socket, self.prepared, self.error)
    }
}
impl PreparedSession {
    /// Consume precharged custody for a fresh, exclusively owned socket.
    /// No external clone/raw-FD owner may change SO_LINGER. Positive linger is
    /// refused with the original socket, descriptor credit and preparation intact.
    #[allow(clippy::result_large_err)] // Return original custody without new allocation.
    pub fn attach(
        mut self,
        stream: TcpStream,
        socket: SocketPermit,
    ) -> Result<Session, SessionStartFailure> {
        let checked = self.0.check_runtime().and_then(|_| {
            if stream.linger()?.is_some_and(|duration| !duration.is_zero()) {
                Err(TransportError::BlockingLinger)
            } else {
                Ok(())
            }
        });
        if let Err(error) = checked {
            return Err(SessionStartFailure {
                stream,
                socket,
                prepared: Some(self),
                error,
            });
        }
        self.0.stream = Some(stream);
        self.0.socket = Some(socket);
        Ok(self.0)
    }
}
impl Session {
    /// Takes exclusive ownership of a fresh accepted socket. The caller must
    /// retain no external clone/raw-FD owner that can mutate SO_LINGER. Positive
    /// linger is rejected because close would depend on the bounded file helper.
    /// `frame_bytes` bounds the body; the four-byte prefix is separate framing.
    #[allow(clippy::result_large_err)] // Unaccepted source custody remains with caller.
    pub fn new(
        stream: TcpStream,
        socket: SocketPermit,
        ctx: &ShardContext,
        config: &ValidatedConfig,
    ) -> Result<Self, SessionStartFailure> {
        match Self::prepare(ctx, config) {
            Ok(prepared) => prepared.attach(stream, socket),
            Err(error) => Err(SessionStartFailure {
                stream,
                socket,
                prepared: None,
                error,
            }),
        }
    }
    /// Fund session representation and actual cleanup before starting accept.
    /// An unused preparation owns no socket and refunds without launching work.
    pub fn prepare(
        ctx: &ShardContext,
        config: &ValidatedConfig,
    ) -> Result<PreparedSession, TransportError> {
        let runtime_waker = compio::runtime::Runtime::try_current()
            .ok_or(TransportError::WrongRuntime)?
            .waker();
        let memory = ctx.memory();
        let cleanup = ctx.reserve_task(64 * 1024)?;
        let empty = cleanup_session(None, None, None, None, None);
        assert!(std::mem::size_of_val(&empty) + 2 * size_of::<usize>() <= 64 * 1024);
        drop(empty);
        let session = memory
            .pool(Pool::Ingress)
            .try_reserve(Capacity::new(size_of::<Self>() as u64, 1))?;
        let maximum = usize::try_from(config.raw().limits.frame_bytes)
            .map_err(|_| TransportError::InvalidLength)?;
        Ok(PreparedSession(Self {
            stream: None,
            socket: None,
            session_credit: Some(session),
            cleanup: Some(cleanup),
            ingress: memory.pool(Pool::Ingress).clone(),
            responses: memory.pool(Pool::Response).clone(),
            maximum,
            runtime_waker,
            reading: None,
            writing: None,
            closing: None,
        }))
    }
    /// A canceled caller leaves the owned operation in this session. Call abort
    /// to shut down the socket and drain before destroying the session.
    fn check_runtime(&self) -> Result<(), TransportError> {
        if compio::runtime::Runtime::try_current()
            .is_some_and(|runtime| runtime.waker().will_wake(&self.runtime_waker))
        {
            Ok(())
        } else {
            Err(TransportError::WrongRuntime)
        }
    }
    pub async fn read_frame(&mut self, pending: PendingRequest, deadline: Instant) -> ReadResult {
        self.check_runtime()?;
        if self.reading.is_some() {
            return Err(TransportError::Busy);
        }
        let stream = self.stream.as_ref().ok_or(TransportError::Closed)?.clone();
        let budget = self.ingress.clone();
        let maximum = self.maximum;
        self.reading = Some(charged(
            async move {
                let mut prefix = [0u8; 4];
                let mut used = 0;
                while used < 4 {
                    let mut reader = &stream;
                    let BufResult(result, part) =
                        timed_io(reader.read(prefix.slice(used..)), &stream, deadline).await?;
                    prefix = part.into_inner();
                    let n = result?;
                    if n == 0 {
                        return Err(if used == 0 {
                            TransportError::CleanEof
                        } else {
                            TransportError::TruncatedHeader
                        });
                    }
                    used += n;
                }
                let signed = i32::from_be_bytes(prefix);
                let length = usize::try_from(signed).map_err(|_| TransportError::InvalidLength)?;
                if length < 8 || length > maximum || length.checked_add(4).is_none() {
                    return Err(TransportError::InvalidLength);
                }
                let mut body = IoOwned::new(OwnedBuffer::try_zeroed(&budget, length)?);
                let mut used = 0;
                while used < length {
                    let mut reader = &stream;
                    let BufResult(result, part) =
                        timed_io(reader.read(body.slice(used..)), &stream, deadline).await?;
                    body = part.into_inner();
                    let n = result?;
                    if n == 0 {
                        return Err(TransportError::TruncatedBody);
                    }
                    used += n;
                }
                Ok((body.into_inner(), pending))
            },
            &self.ingress,
        )?);
        let result =
            poll_fn(|cx| self.reading.as_mut().expect("held read").as_mut().poll(cx)).await;
        self.reading.take();
        result
    }
    pub async fn write_reply(
        &mut self,
        reply: ReadyReply,
        deadline: Instant,
    ) -> Result<(), TransportError> {
        self.check_runtime()?;
        if self.writing.is_some() {
            return Err(TransportError::Busy);
        }
        if reply.is_closed() {
            return Err(TransportError::Closed);
        }
        let wire = reply.as_slice();
        if wire.len() < 8
            || i32::from_be_bytes(wire[..4].try_into().unwrap()) < 0
            || usize::try_from(i32::from_be_bytes(wire[..4].try_into().unwrap())).ok()
                != Some(wire.len() - 4)
            || i32::from_be_bytes(wire[4..8].try_into().unwrap()) != reply.correlation()
        {
            return Err(TransportError::InvalidReply);
        }
        let stream = self.stream.as_ref().ok_or(TransportError::Closed)?.clone();
        self.writing = Some(charged(
            async move {
                let mut body = ReplyIo(reply);
                let length = body.as_init().len();
                let mut used = 0;
                while used < length {
                    if body.0.is_closed() {
                        return Err(TransportError::Closed);
                    }
                    let mut writer = &stream;
                    let BufResult(result, part) =
                        timed_io(writer.write(body.slice(used..)), &stream, deadline).await?;
                    body = part.into_inner();
                    let n = result?;
                    if n == 0 {
                        return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into());
                    }
                    used += n;
                }
                body.0
                    .mark_written()
                    .map_err(|e| TransportError::Io(std::io::Error::other(e.to_string())))?;
                Ok(())
            },
            &self.responses,
        )?);
        let result =
            poll_fn(|cx| self.writing.as_mut().expect("held write").as_mut().poll(cx)).await;
        self.writing.take();
        result
    }
    /// Explicit shutdown precedes awaiting retained operations. Socket close
    /// follows actual completion and retirement of every operation's clone.
    pub async fn abort(&mut self) -> Result<(), TransportError> {
        self.check_runtime()?;
        if self.closing.is_none() {
            if self.stream.is_none() {
                return Ok(());
            }
            self.closing = Some(Box::pin(cleanup_session(
                self.stream.take(),
                self.reading.take(),
                self.writing.take(),
                self.socket.take(),
                self.session_credit.take(),
            )));
        }
        // The precharged cleanup permit covers this fixed-layout future and its
        // box. A canceled abort caller leaves it owned in Session for Drop/drain.
        let result = poll_fn(|cx| {
            self.closing
                .as_mut()
                .expect("retained close")
                .as_mut()
                .poll(cx)
        })
        .await;
        self.closing.take();
        result.map_err(|e| TransportError::Io(std::io::Error::other(e.to_string())))
    }
}

async fn cleanup_session(
    stream: Option<TcpStream>,
    reading: Option<ReadOperation>,
    writing: Option<WriteOperation>,
    socket: Option<SocketPermit>,
    session: Option<Lease>,
) -> Result<(), WorkerError> {
    let stopped = if let Some(stream) = stream.as_ref() {
        shutdown(stream).await
    } else {
        Ok(())
    };
    if let Some(read) = reading {
        drop(read.await);
    }
    if let Some(write) = writing {
        drop(write.await);
    }
    let closed = if let Some(stream) = stream {
        stream.close().await.map_err(TransportError::from)
    } else {
        Ok(())
    };
    drop(socket);
    drop(session);
    stopped
        .and(closed)
        .map_err(|e| WorkerError(format!("retained TCP cleanup: {e}")))
}
impl Drop for Session {
    fn drop(&mut self) {
        // Cleanup admission was reserved before any session I/O. Never detach or
        // allocate a new task credit while dropping an admitted connection.
        let cleanup = if let Some(closing) = self.closing.take() {
            closing
        } else {
            let Some(stream) = self.stream.take() else {
                return;
            };
            Box::pin(cleanup_session(
                Some(stream),
                self.reading.take(),
                self.writing.take(),
                self.socket.take(),
                self.session_credit.take(),
            ))
        };
        let permit = self.cleanup.take().expect("precharged TCP cleanup task");
        if let Err(_retained) = permit.launch(cleanup) {
            // A violated owner/runtime/layout invariant cannot safely detach
            // submitted I/O. Supported construction and tests prevent this path.
            std::process::abort();
        }
    }
}
