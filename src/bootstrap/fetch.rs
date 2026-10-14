//! Listener assembly over immutable owner replies and committed readback.
use super::*;
use crate::replies::ReplyMode;
use crate::{
    buffer::OwnedBuffer,
    protocol::fetch::{Fetch, Metadata, PARTITIONS, ResultPartition, encode},
    resources::Count,
};
use std::time::{Duration, Instant};
pub(super) async fn fetch(
    ctx: &ShardContext,
    body: &OwnedBuffer,
    pending: crate::replies::PendingRequest,
    discovery: &crate::protocol::Discovery,
    slots: &[Option<LeasedArc<Slot>>; 2],
) -> Result<(), WorkerError> {
    let _scratch = ctx
        .memory()
        .pool(Pool::Ingress)
        .try_reserve(Capacity::new(
            (size_of::<Fetch<'_>>()
                + size_of::<[ResultPartition<'_>; PARTITIONS]>()
                + size_of::<[(Metadata, usize, usize); PARTITIONS]>()) as u64,
            1,
        ))
        .map_err(error)?;
    let request = Fetch::decode(body.as_slice(), ctx.config().raw().limits.topics as usize)
        .map_err(|e| error(format!("Fetch11: {e:?}")))?;
    let mut plan = match discovery.fetch.begin(ctx, &request) {
        Ok(plan) => plan,
        Err(code) => {
            let capacity = encode(request.correlation, code, 0, &[], None).map_err(error_codec)?;
            let ticket = pending
                .prepare_reply(ReplyMode::Response { capacity }, request.correlation)
                .map_err(error)?;
            ticket
                .begin_dispatch()
                .map_err(error)?
                .finish()
                .map_err(error)?;
            let len = ticket
                .with_response(|out| {
                    encode(request.correlation, code, 0, &[], Some(out))
                        .map_err(|_| crate::replies::LedgerError::InvalidReplyLength)
                })
                .map_err(error)?;
            ticket.finish(false, len).map_err(error)?;
            return Ok(());
        }
    };
    let l = &ctx.config().raw().limits;
    // Worst-case topic overhead is bounded independently of data bytes.
    let overhead = 22
        + plan
            .parts
            .iter()
            .map(|p| 48 + p.topic().len())
            .sum::<usize>();
    let max_data = (l.response_bytes as usize)
        .checked_sub(overhead)
        .ok_or_else(|| error("Fetch response envelope"))?;
    let data_capacity =
        max_data.min((request.max_bytes as usize).max(l.native_batch_bytes as usize));
    let mut data =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Response), data_capacity).map_err(error)?;
    let deadline =
        Instant::now() + Duration::from_millis((request.wait_ms as u64).min(l.fetch_idle_ms));
    let _wait = if request.wait_ms > 0 && request.min_bytes > 0 {
        Some(
            ctx.counts()
                .budget(Count::FetchWaits)
                .try_reserve(Capacity::new(0, 1))
                .map_err(error)?,
        )
    } else {
        None
    };
    let mut results = [(Metadata::refusal(3), 0usize, 0usize); PARTITIONS];
    let mut used;
    loop {
        used = 0;
        results.fill((Metadata::refusal(3), 0, 0));
        for (i, p) in plan.parts.iter().enumerate() {
            let start = used;
            results[i].1 = start;
            let Some(topic) = discovery
                .topics
                .iter()
                .find(|t| t.name == p.topic() && !t.internal)
            else {
                continue;
            };
            let Some(binding) = topic.routes.iter().find(|b| b.partition.index() == p.index) else {
                continue;
            };
            let Some(slot) = slots.get(binding.owner.shard()).and_then(Option::as_ref) else {
                results[i].0 = Metadata::refusal(5);
                continue;
            };
            let mut offset = p.offset;
            let mut snapshot = None;
            loop {
                #[cfg(test)]
                let injected = if p.index == 0 && offset == 3 {
                    match request.correlation {
                        19059 => Some(Ok(Response::Fetch(Err(56)))),
                        19060 => Some(Err(error("bootstrap owner unavailable"))),
                        _ => None,
                    }
                } else {
                    None
                };
                #[cfg(not(test))]
                let injected = None;
                let response = if let Some(response) = injected {
                    response
                } else {
                    slot.get()
                        .call(Request::Fetch {
                            binding: binding.clone(),
                            epoch: p.epoch,
                            offset,
                        })
                        .await
                };
                let read = match response {
                    Ok(Response::Fetch(Ok(read))) => read,
                    Ok(Response::Fetch(Err(code))) => {
                        results[i].0 = Metadata::refusal(code);
                        break;
                    }
                    Err(e) if e.0 == "bootstrap owner unavailable" => {
                        results[i].0 = Metadata::refusal(89);
                        break;
                    }
                    _ => {
                        results[i].0 = Metadata::refusal(5);
                        break;
                    }
                };
                let hw = *snapshot.get_or_insert(read.c);
                results[i].0 = Metadata {
                    error: 0,
                    hw,
                    l: read.l,
                };
                let Some(bytes) = read.native() else {
                    break;
                };
                if read.last_offset.is_none_or(|last| last >= hw) {
                    break;
                }
                let length = bytes.len();
                let fits = length <= data_capacity - used
                    && length <= (request.max_bytes as usize).saturating_sub(used)
                    && length <= (p.max_bytes as usize).saturating_sub(used - start);
                if !fits && !(used == 0 && length <= data_capacity) {
                    break;
                }
                for (at, chunk) in bytes.chunks(l.cooperative_bytes as usize).enumerate() {
                    let begin = used + at * l.cooperative_bytes as usize;
                    data.as_mut_slice()[begin..begin + chunk.len()].copy_from_slice(chunk);
                    if begin + chunk.len() < used + length {
                        yield_turn().await;
                    }
                }
                used += length;
                results[i].2 = used - start;
                offset = read
                    .last_offset
                    .unwrap()
                    .checked_add(1)
                    .ok_or_else(|| error("Fetch offset overflow"))?;
                #[cfg(test)]
                if request.correlation == 19058 && i == 0 && offset == 3 {
                    super::tests::produce_tests::fetch_tests::between_read_pause().await;
                }
                if offset >= hw
                    || used >= request.max_bytes as usize
                    || used - start >= p.max_bytes as usize
                    || used == data_capacity
                {
                    break;
                }
                // Every batch is bounded/cooperative and terminal resources drop before the next read.
            }
            if results[i].0.error != 0 {
                // A terminal partition refusal invalidates all of its assembled
                // records. Reclaim its contiguous range before visiting siblings.
                results[i].2 = 0;
                used = start;
            }
        }
        let has_error = results[..plan.parts.len()].iter().any(|r| r.0.error != 0);
        let bounded_target = request.min_bytes as usize;
        if has_error
            || used >= bounded_target
            || Instant::now() >= deadline
            || plan.parts.is_empty()
        {
            break;
        }
        // Each pass replaces its response ranges; no stale bytes or leases accumulate.
        let remaining = deadline.saturating_duration_since(Instant::now());
        compio::time::sleep(remaining.min(Duration::from_millis(10))).await;
    }
    let mut wire: [ResultPartition<'_>; PARTITIONS] = std::array::from_fn(|_| ResultPartition {
        topic: "",
        index: 0,
        metadata: Metadata::refusal(3),
        records: &[],
        include: false,
    });
    let full = plan.full;
    let count = plan.parts.len();
    for (i, p) in plan.parts.iter().enumerate() {
        let (metadata, start, len) = results[i];
        let include = full || len > 0 || metadata.error != 0 || p.previous != Some(metadata);
        wire[i] = ResultPartition {
            topic: p.topic(),
            index: p.index,
            metadata,
            records: &data.as_slice()[start..start + len],
            include,
        };
    }
    let capacity =
        encode(request.correlation, 0, plan.id, &wire[..count], None).map_err(error_codec)?;
    let ticket = pending
        .prepare_reply(ReplyMode::Response { capacity }, request.correlation)
        .map_err(error)?;
    ticket
        .begin_dispatch()
        .map_err(error)?
        .finish()
        .map_err(error)?;
    let mut locations = [0usize; PARTITIONS];
    let len = ticket
        .with_response(|out| {
            crate::protocol::fetch::encode_headers(
                request.correlation,
                0,
                plan.id,
                &wire[..count],
                out,
                &mut locations,
            )
            .map_err(|_| crate::replies::LedgerError::InvalidReplyLength)
        })
        .map_err(error)?;
    for (i, p) in wire[..count].iter().enumerate().filter(|(_, p)| p.include) {
        for (at, chunk) in p.records.chunks(l.cooperative_bytes as usize).enumerate() {
            let begin = locations[i] + at * l.cooperative_bytes as usize;
            ticket
                .with_response(|out| {
                    out[begin..begin + chunk.len()].copy_from_slice(chunk);
                    Ok(len)
                })
                .map_err(error)?;
            if begin + chunk.len() < locations[i] + p.records.len() {
                yield_turn().await;
            }
        }
    }
    if !plan.current() {
        let length = ticket
            .with_response(|out| {
                encode(request.correlation, 71, plan.id, &[], Some(out))
                    .map_err(|_| crate::replies::LedgerError::InvalidReplyLength)
            })
            .map_err(error)?;
        ticket.finish(false, length).map_err(error)?;
        return Ok(());
    }
    ticket.finish(true, len).map_err(error)?;
    for (i, p) in plan.parts.iter_mut().enumerate() {
        p.previous = Some(if results[i].0.error == 0 {
            results[i].0
        } else {
            Metadata::refusal(results[i].0.error)
        });
    }
    // Move data-bearing partitions to the tail, retaining fairness between incremental requests.
    let mut at = 0;
    let count = plan.parts.len();
    for _ in 0..count {
        if results[at].2 > 0 {
            let p = plan.parts.remove(at);
            plan.parts.push(p);
            results[at..count].rotate_left(1);
        } else {
            at += 1;
        }
    }
    plan.finish();
    Ok(())
}
fn error_codec(e: crate::protocol::codec::Error) -> WorkerError {
    error(format!("Fetch response: {e:?}"))
}

async fn yield_turn() {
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
    .await
}
