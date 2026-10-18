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
            let fd = SocketPermit::try_reserve(ctx.counts())?;
            let task = ctx.reserve_task(128 * 1024)?;
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(
                |e| match e {
                    LedgerError::Reservation(e) => crate::transport::TransportError::Admission(e),
                    other => crate::transport::TransportError::Io(std::io::Error::other(
                        other.to_string(),
                    )),
                },
            )?;
            let session = Session::prepare(ctx, ctx.config())?;
            let snapshot = discovery.try_clone()?;
            let control = [
                slots[0].as_ref().map(|s| s.try_clone()).transpose()?,
                slots[1].as_ref().map(|s| s.try_clone()).transpose()?,
            ];
            let credit = ctx.memory().pool(Pool::Ingress).try_reserve(Capacity::new(
                (size_of::<Listener>() + endpoint.name.len() + endpoint.advertised_host.len())
                    as u64,
                1,
            ))?;
            let endpoint = endpoint.clone();
            Ok::<_, crate::transport::TransportError>((
                fd, task, ledger, session, snapshot, control, credit, endpoint,
            ))
        })();
        let (fd, task, ledger, session, snapshot, control, credit, endpoint) = match admission {
            Ok(a) => a,
            Err(crate::transport::TransportError::Admission(
                crate::resources::ReserveError::Exhausted,
            )) => {
                if until_stop(ctx, compio::time::sleep(Duration::from_millis(10)))
                    .await?
                    .is_none()
                {
                    break;
                }
                continue;
            }
            Err(e) => return Err(error(e)),
        };
        let Some(accepted) = until_stop(ctx, socket.accept()).await? else {
            break;
        };
        let (stream, _) = accepted.map_err(error)?;
        let session = match session.attach(stream, fd) {
            Ok(session) => session,
            Err(failure) => {
                let (stream, fd, prepared, cause) = failure.into_parts();
                let closed = stream.close().await;
                drop((fd, prepared));
                closed.map_err(error)?;
                return Err(error(cause));
            }
        };
        let ctx = ctx.clone();
        task.launch(async move {
            connection(&ctx, session, ledger, &endpoint, &snapshot, &control).await;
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
    snapshot: &LeasedArc<Discovery>,
    slots: &[Option<LeasedArc<Slot>>; 2],
) {
    let discovery = snapshot.get();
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
            if matches!(
                body.as_slice().get(..4),
                Some([0, 10, 0, 2 | 3] | [0, 8, 0, 8] | [0, 9, 0, 7])
            ) {
                super::coordinator::network(ctx, body, pending, endpoint, snapshot, slots).await?;
                let reply = ledger
                    .take_ready()
                    .map_err(error)?
                    .ok_or_else(|| error("missing coordinator reply"))?;
                until_stop(
                    ctx,
                    session.write_reply(reply, Instant::now() + IO_DEADLINE),
                )
                .await?
                .ok_or_else(|| error("connection stopped"))?
                .map_err(error)?;
                continue;
            }
            if body.as_slice().get(..4) == Some(&[0, 1, 0, 11]) {
                until_stop(
                    ctx,
                    super::fetch::fetch(ctx, &body, pending, discovery, slots),
                )
                .await?
                .ok_or_else(|| error("connection stopped"))??;
                let reply = ledger
                    .take_ready()
                    .map_err(error)?
                    .ok_or_else(|| error("missing Fetch reply"))?;
                until_stop(
                    ctx,
                    session.write_reply(reply, Instant::now() + IO_DEADLINE),
                )
                .await?
                .ok_or_else(|| error("connection stopped"))?
                .map_err(error)?;
                continue;
            }
            if matches!(body.as_slice().get(..4), Some([0, 2, 0, 4] | [0, 23, 0, 3])) {
                positions(ctx, &body, pending, discovery, slots).await?;
                let reply = ledger
                    .take_ready()
                    .map_err(error)?
                    .ok_or_else(|| error("missing position reply"))?;
                until_stop(
                    ctx,
                    session.write_reply(reply, Instant::now() + IO_DEADLINE),
                )
                .await?
                .ok_or_else(|| error("connection stopped"))?
                .map_err(error)?;
                continue;
            }
            if body.as_slice().get(..4) == Some(&[0, 22, 0, 3]) {
                let request = crate::protocol::producer_id::InitProducerId::decode(body.as_slice())
                    .map_err(|e| error(format!("InitProducerId3: {e:?}")))?;
                let ticket = pending
                    .prepare_reply(ReplyMode::Response { capacity: 26 }, request.correlation)
                    .map_err(error)?;
                let dispatch = ticket.begin_dispatch().map_err(error)?;
                let allocated = if request.error != 0 {
                    Err(request.error)
                } else {
                    match slots[0]
                        .as_ref()
                        .ok_or_else(|| error("missing catalog owner"))?
                        .get()
                        .call(Request::AllocateProducer)
                        .await
                    {
                        Ok(Response::ProducerId(result)) => result,
                        _ => Err(56),
                    }
                };
                dispatch.finish().map_err(error)?;
                let len = ticket
                    .with_response(|output| {
                        request
                            .encode(allocated, Some(output))
                            .map_err(|_| LedgerError::InvalidReplyLength)
                    })
                    .map_err(error)?;
                ticket.finish(true, len).map_err(error)?;
                drop(ticket);
                let reply = ledger
                    .take_ready()
                    .map_err(error)?
                    .ok_or_else(|| error("missing allocation reply"))?;
                until_stop(
                    ctx,
                    session.write_reply(reply, Instant::now() + IO_DEADLINE),
                )
                .await?
                .ok_or_else(|| error("connection stopped"))?
                .map_err(error)?;
                continue;
            }
            if body.as_slice().get(..4) == Some(&[0, 0, 0, 7]) {
                produce(ctx, body, pending, discovery, slots, &ledger).await?;
                if let Some(reply) = ledger.take_ready().map_err(error)? {
                    until_stop(
                        ctx,
                        session.write_reply(reply, Instant::now() + IO_DEADLINE),
                    )
                    .await?
                    .ok_or_else(|| error("connection stopped"))?
                    .map_err(error)?;
                }
                continue;
            }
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

async fn produce(
    ctx: &ShardContext,
    body: crate::buffer::OwnedBuffer,
    pending: crate::replies::PendingRequest,
    discovery: &Discovery,
    slots: &[Option<LeasedArc<Slot>>; 2],
    _ledger: &ConnectionLedger,
) -> Result<(), WorkerError> {
    use crate::protocol::produce::{PARTITIONS, Produce};
    use crate::routing::{Destination, Dispatch, NoAdmission, Outcome};
    // Fixed parser, destination, result and binding scratch are charged before construction.
    let _scratch = ctx
        .memory()
        .pool(Pool::Ingress)
        .try_reserve(Capacity::new(
            (size_of::<Produce<'_>>()
                + size_of::<[Option<Destination>; PARTITIONS]>()
                + size_of::<[(i16, i64); PARTITIONS]>()) as u64,
            1,
        ))
        .map_err(error)?;
    let body = body
        .try_share(ctx.memory().pool(Pool::Ingress))
        .map_err(|(_, e)| error(e))?;
    let request = Produce::decode(body.as_slice(), ctx.config().raw().limits.topics as usize)
        .map_err(|e| error(format!("Kafka Produce7: {e:?}")))?;
    let mut results = [(0i16, -1i64); PARTITIONS];
    let capacity = request
        .encode(&results, None)
        .map_err(|e| error(format!("Produce size: {e:?}")))?;
    let ticket = pending
        .prepare_reply(
            if request.acks == 0 {
                ReplyMode::NoResponse
            } else {
                ReplyMode::Response { capacity }
            },
            request.correlation,
        )
        .map_err(error)?;
    // required_acks is a decoded semantic value, not framing. Refuse every
    // partition before creating routing custody or contacting an append owner.
    if ![-1, 0, 1].contains(&request.acks) {
        results[..request.count].fill((21, -1));
        // Complete the connection's ordered dispatch bookkeeping: every
        // decoded destination was explicitly refused, with none routed.
        ticket
            .begin_dispatch()
            .map_err(error)?
            .finish()
            .map_err(error)?;
        let len = ticket
            .with_response(|output| {
                request
                    .encode(&results, Some(output))
                    .map_err(|_| LedgerError::InvalidReplyLength)
            })
            .map_err(error)?;
        ticket.finish(false, len).map_err(error)?;
        return Ok(());
    }
    let mut destinations: [Option<Destination>; PARTITIONS] = std::array::from_fn(|_| None);
    for (i, partition) in request.partitions.iter().flatten().enumerate() {
        if request.transactional {
            results[i].0 = 43;
            continue;
        }
        let Some(topic) = discovery
            .topics
            .iter()
            .find(|t| t.name == partition.topic && !t.internal)
        else {
            results[i].0 = 3;
            continue;
        };
        let Some(binding) = topic
            .routes
            .iter()
            .find(|b| b.partition.index() == partition.index)
        else {
            results[i].0 = 3;
            continue;
        };
        destinations[i] = Some(Destination {
            binding: binding.clone(),
            range: partition.start..partition.end,
            operation_bytes: 0,
        });
    }
    let deadline = Instant::now() + Duration::from_millis(u64::from(request.timeout));
    let frame = body.try_clone().map_err(error)?;
    let (mut dispatch, receipt) =
        Dispatch::sparse(ticket, ctx, frame, destinations, deadline).map_err(error)?;
    for (i, partition) in request.partitions.iter().flatten().enumerate() {
        if results[i].0 != 0 {
            continue;
        }
        let binding = discovery
            .topics
            .iter()
            .find(|t| t.name == partition.topic)
            .unwrap()
            .routes
            .iter()
            .find(|b| b.partition.index() == partition.index)
            .unwrap();
        let Some(slot) = slots.get(binding.owner.shard()).and_then(Option::as_ref) else {
            dispatch.reject(i, NoAdmission::StaleBinding);
            continue;
        };
        #[cfg(test)]
        let sent = dispatch.send_witness_context(i, &slot.get().data, ctx);
        #[cfg(not(test))]
        let sent = dispatch.send(i, &slot.get().data);
        if let Err(e) = sent {
            let reason = match e {
                crate::routing::SendError::NoAdmission(reason) => reason,
                _ => NoAdmission::StaleBinding,
            };
            dispatch.reject(i, reason);
        }
    }
    dispatch.finish().map_err(error)?;
    // A deadline is a wire observation boundary. Dropping the receipt detaches
    // interest; the routing/append actors keep every already accepted obligation.
    let outcomes = if request.acks == 0 {
        Ok(receipt.wait().map_err(error)?.await)
    } else {
        compio::time::timeout_at(deadline, receipt.wait().map_err(error)?).await
    };
    let timed_out = outcomes.is_err();
    let outcomes = match outcomes {
        Ok(results) => results,
        Err(_) => receipt.outcomes(),
    };
    for (i, outcome) in outcomes.iter().enumerate().take(request.count) {
        if results[i].0 != 0 {
            continue;
        }
        #[cfg(test)]
        if matches!(
            outcome,
            Some(Outcome::Rejected(NoAdmission::Busy | NoAdmission::Pressure))
                | Some(Outcome::OperationFailed(89))
        ) && let Some(partition) = request.partitions.iter().flatten().nth(i)
            && let Some(binding) = discovery
                .topics
                .iter()
                .find(|t| t.name == partition.topic)
                .and_then(|t| {
                    t.routes
                        .iter()
                        .find(|b| b.partition.index() == partition.index)
                })
        {
            crate::bootstrap::produce_routing_failure_fixture(
                ctx,
                binding,
                "network-outcome89",
                outcome,
                None,
                None,
            );
        }
        results[i] = match outcome {
            Some(Outcome::Completed(offset)) => (0, i64::try_from(*offset).map_err(error)?),
            Some(Outcome::OperationFailed(code)) => (i16::try_from(*code).map_err(error)?, -1),
            Some(Outcome::Rejected(reason)) => (
                match reason {
                    NoAdmission::Expired | NoAdmission::Cancelled => 7,
                    NoAdmission::StaleBinding | NoAdmission::Closed => 5,
                    NoAdmission::Busy | NoAdmission::Pressure => 89,
                },
                -1,
            ),
            _ => (7, -1),
        };
    }
    let ticket = if timed_out {
        receipt.timeout_ticket()
    } else {
        receipt.take_ticket()
    }
    .ok_or_else(|| error("missing Produce terminal ticket"))?;
    let success = results[..request.count].iter().all(|r| r.0 == 0);
    let len = if request.acks == 0 {
        0
    } else {
        ticket
            .with_response(|output| {
                request
                    .encode(&results, Some(output))
                    .map_err(|_| LedgerError::InvalidReplyLength)
            })
            .map_err(error)?
    };
    ticket.finish(success, len).map_err(error)?;
    Ok(())
}

async fn positions(
    ctx: &ShardContext,
    body: &crate::buffer::OwnedBuffer,
    pending: crate::replies::PendingRequest,
    discovery: &Discovery,
    slots: &[Option<LeasedArc<Slot>>; 2],
) -> Result<(), WorkerError> {
    use crate::protocol::positions::{PARTITIONS, Positions, ResultPosition};
    let _scratch = ctx
        .memory()
        .pool(Pool::Ingress)
        .try_reserve(Capacity::new(
            (size_of::<Positions<'_>>() + size_of::<[ResultPosition; PARTITIONS]>()) as u64,
            1,
        ))
        .map_err(error)?;
    let request = Positions::decode(body.as_slice(), ctx.config().raw().limits.topics as usize)
        .map_err(|e| error(format!("position request: {e:?}")))?;
    #[cfg(test)]
    if request.key == 23
        && request
            .client
            .is_some_and(|c| c.starts_with("kas57-consumer"))
    {
        super::tests::produce_tests::position_tests::JAVA_EPOCH_REQUESTS
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    let mut results = [ResultPosition::refusal(3); PARTITIONS];
    let capacity = request
        .encode(&results, None)
        .map_err(|e| error(format!("position size: {e:?}")))?;
    let ticket = pending
        .prepare_reply(ReplyMode::Response { capacity }, request.correlation)
        .map_err(error)?;
    let dispatch = ticket.begin_dispatch().map_err(error)?;
    for (i, p) in request.partitions.iter().flatten().enumerate() {
        if request.invalid || p.invalid {
            results[i] = ResultPosition::refusal(42);
            continue;
        }
        let Some(topic) = discovery
            .topics
            .iter()
            .find(|t| t.name == p.topic && !t.internal)
        else {
            continue;
        };
        let Some(binding) = topic.routes.iter().find(|b| b.partition.index() == p.index) else {
            continue;
        };
        if binding.partition.topic() != topic.id {
            return Err(error("inconsistent position topic identity"));
        }
        let Some(slot) = slots.get(binding.owner.shard()).and_then(Option::as_ref) else {
            results[i] = ResultPosition::refusal(5);
            continue;
        };
        results[i] = match slot
            .get()
            .call(Request::Position {
                binding: binding.clone(),
                current_epoch: p.current_epoch,
                query: p.query,
            })
            .await
        {
            Ok(Response::Position(result)) => result,
            _ => ResultPosition::refusal(5),
        };
    }
    dispatch.finish().map_err(error)?;
    let len = ticket
        .with_response(|out| {
            request
                .encode(&results, Some(out))
                .map_err(|_| LedgerError::InvalidReplyLength)
        })
        .map_err(error)?;
    ticket.finish(true, len).map_err(error)?;
    Ok(())
}
