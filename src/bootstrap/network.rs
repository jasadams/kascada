//! Listener and connection tasks run in the canonical Foundation, after FinishBoot.
use super::*;
use crate::{
    protocol::{Discovery, Metadata, codec},
    replies::{ConnectionLedger, LedgerError, ReplyMode},
    transport::{Session, SocketPermit},
};
use std::{future::Future, pin::Pin, time::Instant};
const IO_DEADLINE: Duration = Duration::from_secs(10);

async fn until_stop<F: Future>(
    ctx: &ShardContext,
    future: F,
) -> Result<Option<F::Output>, WorkerError> {
    let mut stop = ctx.stop()?;
    let mut future = std::pin::pin!(future);
    poll_fn(|cx| {
        if Pin::new(&mut stop).poll(cx).is_ready() {
            return Poll::Ready(Ok(None));
        }
        future.as_mut().poll(cx).map(|output| Ok(Some(output)))
    })
    .await
}
pub(super) async fn start(
    ctx: &ShardContext,
    listeners: &[Listener],
    discovery: Discovery,
    slots: [Option<LeasedArc<Slot>>; 2],
) -> Result<(), WorkerError> {
    let discovery = LeasedArc::try_new(ctx.memory().pool(Pool::Catalog), discovery)
        .map_err(|(_, e)| error(e))?;
    // Fixed startup custody is part of the already funded startup frame. No
    // listener task can accept/read until every configured bind has succeeded.
    struct Bound {
        socket: compio::net::TcpListener,
        fd: SocketPermit,
        permit: crate::runtime::TaskPermit,
        endpoint: Listener,
        credit: Lease,
    }
    let mut bound: [Option<Bound>; 8] = std::array::from_fn(|_| None);
    for (index, listener) in listeners.iter().enumerate() {
        let fd = SocketPermit::try_reserve(ctx.counts()).map_err(error)?;
        let permit = ctx.reserve_task(128 * 1024).map_err(error)?;
        let credit = ctx
            .memory()
            .pool(Pool::Ingress)
            .try_reserve(Capacity::new(
                (size_of::<Listener>() + listener.name.len() + listener.advertised_host.len())
                    as u64,
                1,
            ))
            .map_err(error)?;
        let endpoint = listener.clone();
        let socket = compio::net::TcpListener::bind(listener.bind)
            .await
            .map_err(error)?;
        bound[index] = Some(Bound {
            socket,
            fd,
            permit,
            endpoint,
            credit,
        });
    }
    // This phase has no await: all local tracked tasks are launched before the
    // startup future yields and any handler can poll.
    for bound in bound.into_iter().flatten() {
        let Bound {
            socket,
            fd,
            permit,
            endpoint,
            credit,
        } = bound;
        let snapshot = discovery.try_clone().map_err(error)?;
        let control = [
            slots[0]
                .as_ref()
                .map(|s| s.try_clone())
                .transpose()
                .map_err(error)?,
            slots[1]
                .as_ref()
                .map(|s| s.try_clone())
                .transpose()
                .map_err(error)?,
        ];
        let ctx = ctx.clone();
        permit
            .launch(async move {
                let result = listen(&ctx, &socket, endpoint, snapshot, control).await;
                socket.close().await.map_err(error)?;
                drop(fd);
                drop(credit);
                result
            })
            .map_err(|(_, _, e)| error(e))?;
    }
    Ok(())
}
async fn listen(
    ctx: &ShardContext,
    socket: &compio::net::TcpListener,
    endpoint: Listener,
    discovery: LeasedArc<Discovery>,
    slots: [Option<LeasedArc<Slot>>; 2],
) -> Result<(), WorkerError> {
    loop {
        ctx.reap_bounded()?;
        // Finite backoff applies only before accepting a socket; no request has
        // been admitted and no work is retried. A full connection quota stops accept.
        let admission = (|| {
            let socket = SocketPermit::try_reserve(ctx.counts())?;
            let task = ctx.reserve_task(128 * 1024)?;
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config())
                .map_err(|_| crate::resources::ReserveError::Exhausted)?;
            Ok::<_, crate::resources::ReserveError>((socket, task, ledger))
        })();
        let (fd, task, ledger) = match admission {
            Ok(a) => a,
            Err(_) => {
                if until_stop(ctx, compio::time::sleep(Duration::from_millis(10)))
                    .await?
                    .is_none()
                {
                    break;
                }
                continue;
            }
        };
        let Some(accepted) = until_stop(ctx, socket.accept()).await? else {
            break;
        };
        let (stream, _) = accepted.map_err(error)?;
        let session = match Session::new(stream, fd, ctx, ctx.config()) {
            Ok(s) => s,
            Err(e) => return Err(error(e)),
        };
        let snapshot = discovery.try_clone().map_err(error)?;
        let control = [
            slots[0]
                .as_ref()
                .map(|s| s.try_clone())
                .transpose()
                .map_err(error)?,
            slots[1]
                .as_ref()
                .map(|s| s.try_clone())
                .transpose()
                .map_err(error)?,
        ];
        let credit = ctx
            .memory()
            .pool(Pool::Ingress)
            .try_reserve(Capacity::new(
                (size_of::<Listener>() + endpoint.name.len() + endpoint.advertised_host.len())
                    as u64,
                1,
            ))
            .map_err(error)?;
        let endpoint = endpoint.clone();
        let ctx = ctx.clone();
        task.launch(async move {
            connection(&ctx, session, ledger, &endpoint, snapshot.get(), &control).await;
            drop(credit);
            Ok(())
        })
        .map_err(|(_, _, e)| error(e))?;
    }
    Ok(())
}
async fn connection(
    ctx: &ShardContext,
    mut session: Session,
    ledger: ConnectionLedger,
    endpoint: &Listener,
    discovery: &Discovery,
    slots: &[Option<LeasedArc<Slot>>; 2],
) {
    let result: Result<(), WorkerError> = async {
        loop {
            let pending = ledger.reserve_pending().map_err(error)?;
            let frame = until_stop(
                ctx,
                session.read_frame(pending, Instant::now() + IO_DEADLINE),
            )
            .await?
            .ok_or_else(|| error("connection stopped"))?
            .map_err(error)?;
            let (body, pending) = frame;
            let request = codec::decode(body.as_slice(), ctx.config().raw().limits.topics as usize)
                .map_err(|e| error(format!("Kafka request: {e:?}")))?;
            let mut metadata = Metadata {
                discovery,
                listener: endpoint,
                availability: None,
            };
            let capacity = codec::encode(request, Some(&metadata), None)
                .map_err(|e| error(format!("Kafka response size: {e:?}")))?;
            let ticket = pending
                .prepare_reply(ReplyMode::Response { capacity }, request.correlation)
                .map_err(error)?;
            let dispatch = ticket.begin_dispatch().map_err(error)?;
            let mut availability = None;
            let mut result_credit = None;
            if request.key == 3 {
                let count = discovery
                    .topics
                    .iter()
                    .map(|t| t.routes.len())
                    .sum::<usize>();
                result_credit = Some(
                    ctx.memory()
                        .pool(Pool::Response)
                        .try_reserve(Capacity::new((size_of::<Vec<bool>>() + count) as u64, 1))
                        .map_err(error)?,
                );
                let mut results = Vec::new();
                results.try_reserve_exact(count).map_err(error)?;
                results.resize(count, true);
                for topic in &discovery.topics {
                    if !request.all_topics() && !request.names().any(|name| name == topic.name) {
                        continue;
                    }
                    for (index, binding) in topic.routes.iter().enumerate() {
                        if binding.partition.topic() != topic.id {
                            return Err(error("inconsistent discovery identity"));
                        }
                        let slot = slots
                            .get(binding.owner.shard())
                            .and_then(Option::as_ref)
                            .ok_or_else(|| error("missing discovery owner"))?;
                        match slot
                            .get()
                            .call(Request::Discover {
                                binding: binding.clone(),
                            })
                            .await
                        {
                            Ok(Response::Discovered) => {}
                            _ => results[topic.route_start + index] = false,
                        }
                    }
                }
                availability = Some(results);
            }
            metadata.availability = availability.as_deref();
            dispatch.finish().map_err(error)?;
            let len = ticket
                .with_response(|output| {
                    codec::encode(request, Some(&metadata), Some(output))
                        .map_err(|_| LedgerError::InvalidReplyLength)
                })
                .map_err(error)?;
            ticket.finish(true, len).map_err(error)?;
            drop(ticket);
            drop(body);
            drop(availability);
            drop(result_credit);
            let reply = ledger
                .take_ready()
                .map_err(error)?
                .ok_or_else(|| error("missing ordered reply"))?;
            until_stop(
                ctx,
                session.write_reply(reply, Instant::now() + IO_DEADLINE),
            )
            .await?
            .ok_or_else(|| error("connection stopped"))?
            .map_err(error)?;
        }
    }
    .await;
    let _ = result;
    ledger.close();
    let _ = session.abort().await;
}
