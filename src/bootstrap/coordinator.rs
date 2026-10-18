//! Paid local coordinator adapter; only canonical append roots confer authority.
use super::*;
use crate::{
    buffer::{BufferInitialization, OwnedBuffer, SharedBuffer},
    codec::state::{Limits, RecordRef, ValueRef},
    protocol::coordinator as wire,
    storage::append::{AppendError, AppendHandle, CoordinatorIntent},
};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Instant,
};
fn error_codec(e: crate::protocol::codec::Error) -> WorkerError {
    error(format!("coordinator schema: {e:?}"))
}

pub(super) fn bucket(group: &str, count: u32) -> Option<u32> {
    if count == 0 {
        return None;
    }
    let hash = Sha256::digest(group.as_bytes());
    Some((u64::from_be_bytes(hash[..8].try_into().ok()?) % u64::from(count)) as u32)
}
struct ResultState {
    result: Option<Result<OwnedBuffer, i16>>,
    waiter: Option<Waker>,
}
pub(super) struct Completion {
    cell: LeasedArc<Mutex<ResultState>>,
}
struct Complete {
    cell: LeasedArc<Mutex<ResultState>>,
    finished: bool,
}
impl Complete {
    fn finish(&mut self, result: Result<OwnedBuffer, i16>) {
        let wake = {
            let mut s = self.cell.get().lock().unwrap_or_else(|e| e.into_inner());
            s.result = Some(result);
            s.waiter.take()
        };
        self.finished = true;
        if let Some(w) = wake {
            w.wake();
        }
    }
}
impl Drop for Complete {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(Err(15));
        }
    }
}
impl Future for Completion {
    type Output = Result<OwnedBuffer, i16>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut s = self.cell.get().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(result) = s.result.take() {
            Poll::Ready(result)
        } else {
            s.waiter = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
pub(super) type Job = Pin<Box<dyn Future<Output = ()>>>;
pub(super) fn prepare(
    ctx: &ShardContext,
    handle: AppendHandle,
    binding: crate::routing::Binding,
    input: SharedBuffer,
    discovery: LeasedArc<crate::protocol::Discovery>,
) -> Result<(Job, Completion), WorkerError> {
    let cell = LeasedArc::try_new(
        ctx.memory().pool(Pool::Coordinator),
        Mutex::new(ResultState {
            result: None,
            waiter: None,
        }),
    )
    .map_err(|(_, e)| error(e))?;
    let complete = Complete {
        cell: cell.try_clone().map_err(error)?,
        finished: false,
    };
    let local = ctx.clone();
    let future = async move {
        let mut complete = complete;

        let result = operation(&local, handle, binding, input, discovery).await;

        complete.finish(result);
    };
    let job = super::owner::paid_pin(future, ctx.memory().pool(Pool::Coordinator))?;
    Ok((job, Completion { cell }))
}
fn append_error(e: AppendError) -> i16 {
    match e {
        AppendError::Pressure
        | AppendError::NotReady
        | AppendError::Cpu(crate::cpu::CpuFailure::Pressure) => 14,
        AppendError::Invalid => 42,
        AppendError::Ownership(_) => 16,
        _ => 15,
    }
}
async fn buffer(ctx: &ShardContext, bytes: usize) -> Result<OwnedBuffer, i16> {
    let mut init = BufferInitialization::prepare(ctx.memory().pool(Pool::Coordinator), bytes)
        .map_err(|_| 14i16)?;
    while !init.step(65536) {
        crate::protocol::coordinator::turn().await;
    }
    init.finish().map_err(|_| 14i16)
}
fn field_u64(record: RecordRef<'_>, field: u16) -> Result<u64, i16> {
    match record.field(field, Limits::default()).map_err(|_| 15i16)? {
        ValueRef::U64(v) => Ok(v),
        _ => Err(15),
    }
}
async fn group_slot(state: &crate::coordinator::CommittedState, group: &[u8]) -> Option<u8> {
    for slot in 0..64 {
        let (id, _) = state.group(slot)?;
        if id == group {
            return Some(slot);
        }
        crate::protocol::coordinator::turn().await;
    }
    None
}
struct Entry {
    topic: [u8; 16],
    index: i32,
    ordinal: usize,
    offset: i64,
    epoch: i32,
    topic_key: usize,
    metadata: Option<std::ops::Range<usize>>,
    error: i16,
    expected: u64,
}
struct Plan {
    rows: Vec<Entry>,
    order: Vec<usize>,
    _credit: Lease,
}
impl Plan {
    fn new(ctx: &ShardContext, count: usize) -> Result<Self, i16> {
        let bytes = count
            .checked_mul(size_of::<Entry>() + size_of::<usize>())
            .and_then(|n| n.checked_add(size_of::<Self>()))
            .ok_or(14i16)?;
        let credit = ctx
            .memory()
            .pool(Pool::Coordinator)
            .try_reserve(Capacity::new(bytes as u64, 1))
            .map_err(|_| 14i16)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(count).map_err(|_| 14i16)?;
        let mut order = Vec::new();
        order.try_reserve_exact(count).map_err(|_| 14i16)?;
        Ok(Self {
            rows,
            order,
            _credit: credit,
        })
    }
}
async fn operation(
    ctx: &ShardContext,
    handle: AppendHandle,
    binding: crate::routing::Binding,
    input: SharedBuffer,
    discovery: LeasedArc<crate::protocol::Discovery>,
) -> Result<OwnedBuffer, i16> {
    let request = wire::Request::decode(
        input.as_slice(),
        ctx.config().raw().limits.topics as usize,
        ctx.config().raw().limits.offsets as usize,
    )
    .await
    .map_err(|_| 42i16)?;
    if request.key == 8 {
        commit(ctx, &handle, binding, &input, request, discovery.get()).await
    } else {
        fetch(ctx, &handle, request, discovery.get()).await
    }
}
struct TopicRecord {
    name: std::ops::Range<usize>,
    key: usize,
    resolved: Option<([u8; 16], usize)>,
}
struct Topics {
    records: Vec<TopicRecord>,
    _order: Vec<usize>,
    _credit: Lease,
}
impl Topics {
    async fn prepare(
        ctx: &ShardContext,
        input: &SharedBuffer,
        request: wire::Request<'_>,
        discovery: &crate::protocol::Discovery,
    ) -> Result<Self, i16> {
        let count = request.topics;
        let bytes = count
            .checked_mul(size_of::<TopicRecord>() + size_of::<usize>())
            .and_then(|n| n.checked_add(size_of::<Self>()))
            .ok_or(14i16)?;
        let credit = ctx
            .memory()
            .pool(Pool::Coordinator)
            .try_reserve(Capacity::new(bytes as u64, 1))
            .map_err(|_| 14i16)?;
        let mut records = Vec::new();
        records.try_reserve_exact(count).map_err(|_| 14i16)?;
        let mut order = Vec::new();
        order.try_reserve_exact(count).map_err(|_| 14i16)?;
        let mut cursor = request.topic_names();
        while let Some(name) = cursor.next().await {
            let start = name.as_ptr() as usize - input.as_slice().as_ptr() as usize;
            order.push(records.len());
            records.push(TopicRecord {
                name: start..start + name.len(),
                key: 0,
                resolved: None,
            });
            crate::protocol::coordinator::turn().await;
        }
        sort(&mut order, |a, b| {
            input.as_slice()[records[a].name.clone()]
                .cmp(&input.as_slice()[records[b].name.clone()])
        })
        .await;
        let mut previous = None;
        for index in &order {
            let same = previous.is_some_and(|old: usize| {
                input.as_slice()[records[old].name.clone()]
                    == input.as_slice()[records[*index].name.clone()]
            });
            if same {
                let old = previous.unwrap();
                records[*index].key = records[old].key;
                records[*index].resolved = records[old].resolved;
            } else {
                let name = &input.as_slice()[records[*index].name.clone()];
                records[*index].key = *index;
                // Catalog topics have at most249 UTF8 bytes. Resolve this exact
                // unique name once, never once per requested partition.
                if name.len() <= 249 {
                    for topic in &discovery.topics {
                        if !topic.internal && topic.name.as_bytes() == name {
                            records[*index].resolved =
                                Some((*topic.id.as_bytes(), topic.routes.len()));
                            break;
                        }
                        crate::protocol::coordinator::turn().await;
                    }
                }
                previous = Some(*index);
            }
            crate::protocol::coordinator::turn().await;
        }
        Ok(Self {
            records,
            _order: order,
            _credit: credit,
        })
    }
}
async fn commit(
    ctx: &ShardContext,
    handle: &AppendHandle,
    binding: crate::routing::Binding,
    input: &SharedBuffer,
    request: wire::Request<'_>,
    discovery: &crate::protocol::Discovery,
) -> Result<OwnedBuffer, i16> {
    let intent = handle
        .coordinator_intent()
        .map_err(append_error)?
        .await
        .map_err(append_error)?;

    let slot = group_slot(&intent.state, request.group.as_bytes()).await;
    let group = slot.and_then(|s| intent.state.group(s).map(|(_, g)| g));
    let group_error = eligibility(request, group).await?;
    let topics = Topics::prepare(ctx, input, request, discovery).await?;

    let mut plan = Plan::new(ctx, request.entries)?;
    let mut cursor = request.partitions();
    let mut ordinal = 0;
    while let Some(part) = cursor.next().await {
        let topic = &topics.records[part.topic_ordinal];
        let mut error = if topic
            .resolved
            .is_some_and(|(_, count)| part.index >= 0 && (part.index as usize) < count)
        {
            0
        } else {
            3
        };
        if error == 0 && group_error != 0 {
            error = group_error;
        }
        if error == 0
            && part.metadata.is_some_and(|m| {
                m.len()
                    > (ctx.config().raw().limits.offset_metadata_bytes as usize)
                        .min(Limits::default().metadata_bytes)
                    || std::str::from_utf8(m).is_ok_and(|s| s.encode_utf16().count() > 4096)
            })
        {
            error = 12;
        }
        if error == 0 && part.epoch < -1 {
            error = 42;
        }
        let topic_key = topic.key;
        let topic = topic.resolved.map(|(id, _)| id).unwrap_or([0; 16]);
        let metadata = part.metadata.map(|m| {
            let start = m.as_ptr() as usize - input.as_slice().as_ptr() as usize;
            start..start + m.len()
        });
        let expected = slot
            .and_then(|s| intent.state.offset(s, topic, part.index))
            .map(|r| field_u64(r, 5))
            .transpose()?
            .unwrap_or(0);
        plan.rows.push(Entry {
            topic,
            index: part.index,
            ordinal,
            offset: part.offset,
            epoch: part.epoch,
            topic_key,
            metadata,
            error,
            expected,
        });
        plan.order.push(ordinal);
        ordinal += 1;
        crate::protocol::coordinator::turn().await;
    }

    // Incremental heapsort: each comparison/swap is bounded independently of n.
    sort(&mut plan.order, |a, b| {
        (plan.rows[a].topic_key, plan.rows[a].index)
            .cmp(&(plan.rows[b].topic_key, plan.rows[b].index))
    })
    .await;

    let mut at = 0;
    while at < plan.order.len() {
        let mut end = at + 1;
        let first = &plan.rows[plan.order[at]];
        let key = (first.topic_key, first.index);
        while end < plan.order.len()
            && (
                plan.rows[plan.order[end]].topic_key,
                plan.rows[plan.order[end]].index,
            ) == key
        {
            end += 1;
            crate::protocol::coordinator::turn().await;
        }
        if end - at > 1 {
            for index in &plan.order[at..end] {
                plan.rows[*index].error = 42;
                crate::protocol::coordinator::turn().await;
            }
        }
        at = end;
        crate::protocol::coordinator::turn().await;
    }

    sort(&mut plan.order, |a, b| {
        canonical_order(&plan.rows[a], &plan.rows[b])
    })
    .await;

    let mut parts = results(ctx, request.entries)?;
    let mut cursor = request.partitions();
    for row in &plan.rows {
        let part = cursor.next().await.ok_or(42i16)?;
        parts.rows.push(wire::ResultPartition {
            topic: part.topic,
            index: part.index,
            error: row.error,
            offset: -1,
            epoch: -1,
            metadata: Some(b""),
        });
        crate::protocol::coordinator::turn().await;
    }
    let length = request
        .offset_response(&parts.rows, 0, None)
        .await
        .map_err(|_| 42i16)?;
    if length as u64 > ctx.config().raw().limits.response_bytes {
        return Err(14);
    }
    let mut response = buffer(ctx, length).await?;
    let mut eligible = 0;
    for row in &plan.rows {
        eligible += usize::from(row.error == 0);
        crate::protocol::coordinator::turn().await;
    }

    if eligible != 0 {
        match command(ctx, request.group.as_bytes(), &plan, input, &intent, group).await {
            Ok(native) => {
                let length = native.capacity();
                let shared = native
                    .try_share(ctx.memory().pool(Pool::Coordinator))
                    .map_err(|_| 14i16)?;
                let receipt = handle
                    .validate_native(shared, 0..length)
                    .map_err(|(_, _, e)| append_error(e.into()))?;
                let proof = match receipt.await.into_value(ctx).map_err(|_| 15i16)? {
                    crate::cpu::CpuValue::Native(Ok(p)) => p,
                    _ => return Err(15),
                };

                let receipt = handle
                    .qualify_coordinator(proof)
                    .map_err(|(_, e)| append_error(e))?;
                let proof = match receipt.await.into_value(ctx).map_err(|_| 15i16)? {
                    crate::cpu::CpuValue::CoordinatorNative(Ok(p)) => p,
                    _ => return Err(15),
                };

                let result = handle
                    .submit_coordinator_intent(
                        proof,
                        intent,
                        binding,
                        Instant::now() + Duration::from_secs(30),
                    )
                    .map_err(append_error);
                let error = match result {
                    Ok(ticket) => ticket
                        .await
                        .err()
                        .map(|e| append_error(e.error))
                        .unwrap_or(0),
                    Err(error) => error,
                };

                for (part, row) in parts.rows.iter_mut().zip(&plan.rows) {
                    if row.error == 0 {
                        part.error = error;
                    }
                    crate::protocol::coordinator::turn().await;
                }
            }
            Err(28) => {
                for (part, row) in parts.rows.iter_mut().zip(&plan.rows) {
                    if row.error == 0 {
                        part.error = 28;
                    }
                    crate::protocol::coordinator::turn().await;
                }
            }
            Err(e) => return Err(e),
        }
    }
    request
        .offset_response(&parts.rows, 0, Some(response.as_mut_slice()))
        .await
        .map_err(|_| 15i16)?;
    Ok(response)
}
async fn eligibility(
    request: wire::Request<'_>,
    group: Option<crate::coordinator::reducer::Group<'_>>,
) -> Result<i16, i16> {
    if request.instance.is_some() {
        return Ok(35);
    }
    let Some(group) = group else {
        return Ok(if request.generation < 0 { 0 } else { 22 });
    };
    if group.generation.status == 3 {
        return Ok(15);
    }
    if request.generation < 0
        && group.generation.status == 1
        && group.generation.issued == group.generation.completed
    {
        return Ok(0);
    }
    let mut known = false;
    if let crate::coordinator::reducer::GroupState::Record(r) = group.state
        && let ValueRef::Array(members) = r.field(7, Limits::default()).map_err(|_| 15i16)?
    {
        for member in members.iter() {
            let crate::codec::state::ArrayItem::Record(member) = member.map_err(|_| 15i16)? else {
                return Err(15);
            };
            if matches!(member.field(1, Limits::default()).map_err(|_| 15i16)?, ValueRef::String(id) if id == request.member.as_bytes())
            {
                known = true;
            }
            crate::protocol::coordinator::turn().await;
        }
    }
    if !known {
        return Ok(25);
    }
    if request.generation != group.generation.issued {
        return Ok(22);
    }
    if group.generation.issued != group.generation.completed {
        return Ok(27);
    }
    Ok(0)
}
async fn sort(order: &mut [usize], compare: impl Fn(usize, usize) -> std::cmp::Ordering) {
    let n = order.len();
    for start in (0..n / 2).rev() {
        sift(order, start, n, &compare).await;
    }
    for end in (1..n).rev() {
        order.swap(0, end);
        sift(order, 0, end, &compare).await;
    }
}
async fn sift(
    order: &mut [usize],
    mut root: usize,
    end: usize,
    compare: &impl Fn(usize, usize) -> std::cmp::Ordering,
) {
    while root * 2 + 1 < end {
        crate::protocol::coordinator::turn().await;
        let mut child = root * 2 + 1;
        if child + 1 < end && compare(order[child], order[child + 1]).is_lt() {
            child += 1;
        }
        if !compare(order[root], order[child]).is_lt() {
            break;
        }
        order.swap(root, child);
        root = child;
        crate::protocol::coordinator::turn().await;
    }
}
struct Results<'a> {
    rows: Vec<wire::ResultPartition<'a>>,
    _credit: Lease,
}
fn results<'a>(ctx: &ShardContext, count: usize) -> Result<Results<'a>, i16> {
    let bytes = count
        .checked_mul(size_of::<wire::ResultPartition<'_>>())
        .and_then(|n| n.checked_add(size_of::<Results<'_>>()))
        .ok_or(14i16)?;
    let credit = ctx
        .memory()
        .pool(Pool::Coordinator)
        .try_reserve(Capacity::new(bytes as u64, 1))
        .map_err(|_| 14i16)?;
    let mut rows = Vec::new();
    rows.try_reserve_exact(count).map_err(|_| 14i16)?;
    Ok(Results {
        rows,
        _credit: credit,
    })
}
fn value_size(metadata: Option<&[u8]>) -> usize {
    4 + 8 * 8 + 1 + 9 + 5 + metadata.map_or(1, |m| 5 + m.len()) + 8 + 9 + 16 + 1
}
fn entry_size(group: &[u8], metadata: Option<&[u8]>, protocol: Option<&[u8]>) -> usize {
    4 + 8 * 8
        + 4
        + group.len()
        + 16
        + 4
        + 8
        + value_size(metadata)
        + 8
        + 1
        + protocol.map_or(1, |p| 5 + p.len())
}
fn header(w: &mut crate::codec::Writer<'_>, id: u16, length: usize) -> crate::codec::Result<()> {
    w.u16(id)?;
    w.u16(1)?;
    w.u32(u32::try_from(length).map_err(|_| crate::codec::CodecError::Length)?)
}
fn nullable(w: &mut crate::codec::Writer<'_>, bytes: Option<&[u8]>) -> crate::codec::Result<()> {
    w.u8(u8::from(bytes.is_some()))?;
    if let Some(bytes) = bytes {
        w.u32(bytes.len() as u32)?;
        w.put(bytes)?;
    }
    Ok(())
}
fn encode_entry(
    output: &mut [u8],
    group: &[u8],
    metadata: Option<&[u8]>,
    row: &Entry,
    intent: &CoordinatorIntent,
    state: Option<crate::coordinator::reducer::Group<'_>>,
) -> crate::codec::Result<()> {
    let limits = Limits::default();
    let protocol = state
        .map(|g| g.state.protocol(limits))
        .transpose()?
        .flatten();
    let mut w = crate::codec::Writer::new(output);
    w.u16(1)?;
    w.u16(0)?;
    header(&mut w, 1, 4 + group.len())?;
    w.u32(group.len() as u32)?;
    w.put(group)?;
    header(&mut w, 2, 16)?;
    w.put(&row.topic)?;
    header(&mut w, 3, 4)?;
    w.i32(row.index)?;
    header(&mut w, 4, 8)?;
    w.u64(row.expected)?;
    header(&mut w, 5, value_size(metadata))?;
    w.u16(1)?;
    w.u16(0)?;
    header(&mut w, 1, 1)?;
    w.u8(1)?;
    header(&mut w, 2, 9)?;
    w.u8(1)?;
    w.i64(row.offset)?;
    header(&mut w, 3, 5)?;
    w.u8(1)?;
    w.i32(row.epoch)?;
    header(&mut w, 4, metadata.map_or(1, |m| 5 + m.len()))?;
    nullable(&mut w, metadata)?;
    header(&mut w, 5, 8)?;
    w.u64(
        row.expected
            .checked_add(1)
            .ok_or(crate::codec::CodecError::Overflow)?,
    )?;
    header(&mut w, 6, 9)?;
    w.u8(1)?;
    w.i64(intent.broker_time)?;
    header(&mut w, 7, 16)?;
    w.put(&intent.operation)?;
    header(&mut w, 8, 1)?;
    w.u8(0)?;
    header(&mut w, 6, 8)?;
    w.u64(
        state
            .map(|g| g.state.revision(limits))
            .transpose()?
            .unwrap_or(0),
    )?;
    header(&mut w, 7, 1)?;
    w.u8(u8::from(
        state
            .map(|g| g.state.managed(limits))
            .transpose()?
            .unwrap_or(false),
    ))?;
    header(&mut w, 8, protocol.map_or(1, |p| 5 + p.len()))?;
    nullable(&mut w, protocol)?;
    if w.finish()? != output.len() {
        return Err(crate::codec::CodecError::Length);
    }
    Ok(())
}
async fn command(
    ctx: &ShardContext,
    group: &[u8],
    plan: &Plan,
    input: &SharedBuffer,
    intent: &CoordinatorIntent,
    state: Option<crate::coordinator::reducer::Group<'_>>,
) -> Result<OwnedBuffer, i16> {
    let protocol = state
        .map(|g| g.state.protocol(Limits::default()))
        .transpose()
        .map_err(|_| 15i16)?
        .flatten();
    let mut value_length = 32usize;
    let mut count = 0;
    for index in &plan.order {
        let row = &plan.rows[*index];
        crate::protocol::coordinator::turn().await;
        if row.error != 0 {
            continue;
        }
        count += 1;
        let metadata = row.metadata.as_ref().map(|r| &input.as_slice()[r.clone()]);
        value_length = value_length
            .checked_add(4 + entry_size(group, metadata, protocol))
            .ok_or(28i16)?;
        if value_length as u64 > ctx.config().raw().limits.internal_command_bytes {
            return Err(28);
        }
        crate::protocol::coordinator::turn().await;
    }
    let key_length = 8 + group.len();
    let native_plan = crate::codec::coordinator::NativeCommandPlan::new(
        key_length,
        value_length,
        intent.broker_time,
        ctx.config().raw().limits.internal_command_bytes as usize,
    )
    .map_err(|_| 28i16)?;
    let mut key = buffer(ctx, key_length).await?;
    key.as_mut_slice()[..4].copy_from_slice(&[1, 0, 2, 0]);
    key.as_mut_slice()[4..8].copy_from_slice(&(group.len() as u32).to_le_bytes());
    key.as_mut_slice()[8..].copy_from_slice(group);
    let mut value = buffer(ctx, value_length).await?;
    value.as_mut_slice()[..4].copy_from_slice(&[1, 0, 4, 0]);
    value.as_mut_slice()[4..20].copy_from_slice(&intent.operation);
    value.as_mut_slice()[20..28].copy_from_slice(&intent.broker_time.to_le_bytes());
    value.as_mut_slice()[28..32].copy_from_slice(&(count as u32).to_le_bytes());
    let mut at = 32;
    for index in &plan.order {
        let row = &plan.rows[*index];
        crate::protocol::coordinator::turn().await;
        if row.error != 0 {
            continue;
        }
        let metadata = row.metadata.as_ref().map(|r| &input.as_slice()[r.clone()]);
        let length = entry_size(group, metadata, protocol);
        value.as_mut_slice()[at..at + 4].copy_from_slice(&(length as u32).to_le_bytes());
        at += 4;
        encode_entry(
            &mut value.as_mut_slice()[at..at + length],
            group,
            metadata,
            row,
            intent,
            state,
        )
        .map_err(|_| 15i16)?;
        at += length;
        crate::protocol::coordinator::turn().await;
    }
    let mut native = buffer(ctx, native_plan.encoded_len()).await?;
    let mut cursor = 0;
    while !native_plan
        .copy_step(
            key.as_slice(),
            value.as_slice(),
            native.as_mut_slice(),
            &mut cursor,
        )
        .map_err(|_| 15i16)?
    {
        crate::protocol::coordinator::turn().await;
    }
    let mut crc = 0;
    for chunk in native.as_slice()[21..].chunks(65536) {
        crc = crc32c::crc32c_append(crc, chunk);
        crate::protocol::coordinator::turn().await;
    }
    native.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
    Ok(native)
}
fn offset_values<'a>(record: Option<RecordRef<'a>>) -> Result<(i64, i32, Option<&'a [u8]>), i16> {
    let Some(record) = record else {
        return Ok((-1, -1, Some(b"")));
    };
    let l = Limits::default();
    if !matches!(record.field(1, l).map_err(|_| 15i16)?, ValueRef::U8(1)) {
        return Ok((-1, -1, Some(b"")));
    }
    match (
        record.field(2, l).map_err(|_| 15i16)?,
        record.field(3, l).map_err(|_| 15i16)?,
        record.field(4, l).map_err(|_| 15i16)?,
    ) {
        (
            ValueRef::NullableI64(Some(offset)),
            ValueRef::NullableI32(Some(epoch)),
            ValueRef::NullableBytes(metadata),
        ) => Ok((offset, epoch, metadata)),
        _ => Err(15),
    }
}
fn unstable(committed: Option<RecordRef<'_>>, pending: Option<RecordRef<'_>>) -> Result<bool, i16> {
    Ok(committed.map(|r| field_u64(r, 5)).transpose()?
        != pending.map(|r| field_u64(r, 5)).transpose()?)
}
async fn fetch(
    ctx: &ShardContext,
    handle: &AppendHandle,
    request: wire::Request<'_>,
    discovery: &crate::protocol::Discovery,
) -> Result<OwnedBuffer, i16> {
    let query = handle
        .coordinator_query()
        .map_err(append_error)?
        .await
        .map_err(append_error)?;
    let committed_slot = group_slot(&query.committed, request.group.as_bytes()).await;
    let pending_slot = group_slot(&query.pending, request.group.as_bytes()).await;
    let capacity = if request.all {
        ctx.config().raw().limits.offsets as usize
    } else {
        request.entries
    };
    let mut parts = results(ctx, capacity)?;
    if request.all {
        let mut row = 0;
        while let Some((group, topic, index, record)) = query.committed.offset_row(row) {
            row += 1;
            if Some(group) == committed_slot
                && let Some(t) = discovery
                    .topics
                    .iter()
                    .find(|t| *t.id.as_bytes() == topic && !t.internal)
            {
                let visible = query.committed.offset(group, topic, index);
                if matches!(
                    record.field(1, Limits::default()).map_err(|_| 15i16)?,
                    ValueRef::U8(1)
                ) && visible.is_some()
                {
                    let pending = pending_slot.and_then(|s| query.pending.offset(s, topic, index));
                    let error = if request.stable && unstable(visible, pending)? {
                        88
                    } else {
                        0
                    };
                    let (offset, epoch, metadata) = if error == 0 {
                        offset_values(visible)?
                    } else {
                        (-1, -1, Some(&b""[..]))
                    };
                    parts.rows.push(wire::ResultPartition {
                        topic: &t.name,
                        index,
                        error,
                        offset,
                        epoch,
                        metadata,
                    });
                }
            }
            crate::protocol::coordinator::turn().await;
        }
        // Pending newly admitted keys absent from committed must also appear as
        // UNSTABLE, but never expose speculative values.
        if request.stable {
            let mut row = 0;
            while let Some((group, topic, index, _)) = query.pending.offset_row(row) {
                row += 1;
                if Some(group) == pending_slot
                    && committed_slot
                        .and_then(|s| query.committed.offset(s, topic, index))
                        .is_none()
                    && let Some(t) = discovery
                        .topics
                        .iter()
                        .find(|t| *t.id.as_bytes() == topic && !t.internal)
                {
                    if parts.rows.len() == capacity {
                        return Err(14);
                    }
                    parts.rows.push(wire::ResultPartition {
                        topic: &t.name,
                        index,
                        error: 88,
                        offset: -1,
                        epoch: -1,
                        metadata: Some(b""),
                    });
                }
                crate::protocol::coordinator::turn().await;
            }
        }
    } else {
        let mut cursor = request.partitions();
        while let Some(part) = cursor.next().await {
            let topic = discovery
                .topics
                .iter()
                .find(|t| t.name == part.topic && !t.internal);
            let valid =
                topic.is_some_and(|t| t.routes.iter().any(|r| r.partition.index() == part.index));
            let committed = topic.and_then(|t| {
                committed_slot.and_then(|s| query.committed.offset(s, *t.id.as_bytes(), part.index))
            });
            let pending = topic.and_then(|t| {
                pending_slot.and_then(|s| query.pending.offset(s, *t.id.as_bytes(), part.index))
            });
            let error = if !valid {
                3
            } else if request.stable && unstable(committed, pending)? {
                88
            } else {
                0
            };
            let (offset, epoch, metadata) = if error == 0 {
                offset_values(committed)?
            } else {
                (-1, -1, Some(&b""[..]))
            };
            parts.rows.push(wire::ResultPartition {
                topic: part.topic,
                index: part.index,
                error,
                offset,
                epoch,
                metadata,
            });
            crate::protocol::coordinator::turn().await;
        }
    }
    let length = request
        .offset_response(&parts.rows, 0, None)
        .await
        .map_err(|_| 15i16)?;
    if length as u64 > ctx.config().raw().limits.response_bytes {
        return Err(14);
    }
    let mut response = buffer(ctx, length).await?;
    request
        .offset_response(&parts.rows, 0, Some(response.as_mut_slice()))
        .await
        .map_err(|_| 15i16)?;
    Ok(response)
}

pub(super) async fn network(
    ctx: &ShardContext,
    body: OwnedBuffer,
    pending: crate::replies::PendingRequest,
    listener: &Listener,
    snapshot: &LeasedArc<crate::protocol::Discovery>,
    slots: &[Option<LeasedArc<Slot>>; 2],
) -> Result<(), WorkerError> {
    use crate::replies::LedgerError;
    let discovery = snapshot.get();
    let input = body
        .try_share(ctx.memory().pool(Pool::Ingress))
        .map_err(|(_, e)| error(e))?;

    let request = wire::Request::decode(
        input.as_slice(),
        ctx.config().raw().limits.topics as usize,
        ctx.config().raw().limits.offsets as usize,
    )
    .await
    .map_err(error_codec)?;

    let mut pending = Some(pending);
    let mut prepared = None;
    if request.key == 8 {
        let mut placeholders = results(ctx, request.entries).map_err(error)?;
        let mut cursor = request.partitions();
        while let Some(part) = cursor.next().await {
            placeholders.rows.push(wire::ResultPartition {
                topic: part.topic,
                index: part.index,
                error: 0,
                offset: -1,
                epoch: -1,
                metadata: Some(b""),
            });
            crate::protocol::coordinator::turn().await;
        }

        let capacity = request
            .offset_response(&placeholders.rows, 0, None)
            .await
            .map_err(error_codec)?;

        let ticket = pending
            .take()
            .unwrap()
            .prepare_reply_cooperative(capacity, request.correlation)
            .await
            .map_err(error)?;
        let dispatch = ticket.begin_dispatch().map_err(error)?;
        prepared = Some((ticket, dispatch));
    }

    let bucket = bucket(request.group, discovery.coordinator_buckets);
    let binding = discovery.topics.iter().find(|t| t.internal).and_then(|t| {
        bucket.and_then(|b| t.routes.iter().find(|r| r.partition.index() as u32 == b))
    });
    let mut refusal = if discovery.coordinator_mapping_version != 1 {
        15
    } else {
        0
    };
    if request.key == 10 && request.key_type != 0 {
        refusal = if request.key_type == 1 { 35 } else { 42 };
    }

    let result = if refusal != 0 {
        Err(refusal)
    } else if let Some(binding) = binding {
        if let Some(slot) = slots.get(binding.owner.shard()).and_then(Option::as_ref) {
            if request.key == 10 {
                match slot
                    .get()
                    .call(Request::Discover {
                        binding: binding.clone(),
                    })
                    .await
                {
                    Ok(Response::Discovered) => Ok(None),
                    _ => Err(15),
                }
            } else {
                match slot
                    .get()
                    .call(Request::Coordinator {
                        binding: binding.clone(),
                        input: input.try_clone().map_err(error)?,
                        discovery: snapshot.try_clone().map_err(error)?,
                        commit: request.key == 8,
                    })
                    .await
                {
                    Ok(Response::Coordinator(Ok(completion))) => completion.await.map(Some),
                    Ok(Response::Coordinator(Err(code))) => Err(code),
                    _ => Err(15),
                }
            }
        } else {
            Err(15)
        }
    } else {
        Err(15)
    };

    let mut fallback;
    let response = match result {
        Ok(Some(response)) => response,
        outcome => {
            let code = outcome.err().unwrap_or(0);
            if request.key == 10 {
                let length = request
                    .find_response(
                        discovery.broker,
                        &listener.advertised_host,
                        listener.advertised_port,
                        code,
                        None,
                    )
                    .map_err(error_codec)?;
                fallback = buffer(ctx, length).await.map_err(error)?;
                request
                    .find_response(
                        discovery.broker,
                        &listener.advertised_host,
                        listener.advertised_port,
                        code,
                        Some(fallback.as_mut_slice()),
                    )
                    .map_err(error_codec)?;
            } else {
                let mut parts = results(ctx, request.entries).map_err(error)?;
                let mut cursor = request.partitions();
                while let Some(part) = cursor.next().await {
                    parts.rows.push(wire::ResultPartition {
                        topic: part.topic,
                        index: part.index,
                        error: code,
                        offset: -1,
                        epoch: -1,
                        metadata: Some(b""),
                    });
                    crate::protocol::coordinator::turn().await;
                }
                let length = request
                    .offset_response(&parts.rows, code, None)
                    .await
                    .map_err(error_codec)?;
                fallback = buffer(ctx, length).await.map_err(error)?;
                request
                    .offset_response(&parts.rows, code, Some(fallback.as_mut_slice()))
                    .await
                    .map_err(error_codec)?;
            }
            fallback
        }
    };

    let length = response.capacity();
    let (ticket, dispatch) = if let Some(prepared) = prepared {
        prepared
    } else {
        let ticket = pending
            .take()
            .unwrap()
            .prepare_reply_cooperative(length, request.correlation)
            .await
            .map_err(error)?;
        let dispatch = ticket.begin_dispatch().map_err(error)?;
        (ticket, dispatch)
    };
    dispatch.finish().map_err(error)?;
    for (at, chunk) in response.as_slice().chunks(65536).enumerate() {
        ticket
            .with_response(|output| {
                output
                    .get_mut(at * 65536..at * 65536 + chunk.len())
                    .ok_or(LedgerError::InvalidReplyLength)?
                    .copy_from_slice(chunk);
                Ok(at * 65536 + chunk.len())
            })
            .map_err(error)?;
        crate::protocol::coordinator::turn().await;
    }

    ticket.finish(true, length).map_err(error)?;
    Ok(())
}

fn canonical_order(a: &Entry, b: &Entry) -> std::cmp::Ordering {
    (a.topic, a.index.to_le_bytes(), a.ordinal).cmp(&(b.topic, b.index.to_le_bytes(), b.ordinal))
}

#[cfg(test)]
mod ordering_tests {
    use super::*;
    #[test]
    fn canonical_plan_order_matches_independent_encoded_partition_one_and_256_keys() {
        use std::future::Future;
        let rows = [1, 256, 0].map(|index| Entry {
            topic: [6; 16],
            index,
            ordinal: index as usize,
            offset: 0,
            epoch: -1,
            topic_key: 0,
            metadata: None,
            error: 0,
            expected: 0,
        });
        let mut order = [0, 1, 2];
        let mut task = Box::pin(sort(&mut order, |a, b| canonical_order(&rows[a], &rows[b])));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut turns = 0;
        loop {
            turns += 1;
            assert!(turns <= 32);
            if task.as_mut().poll(&mut cx).is_ready() {
                break;
            }
        }
        drop(task);
        let keys = rows.map(|row| {
            let mut key = vec![1,0,3,0,0,0,0,0]; key.extend_from_slice(&row.topic); key.extend_from_slice(&row.index.to_le_bytes());
            assert!(matches!(crate::codec::coordinator::KeyRef::decode(&key,Limits::default()).unwrap(), crate::codec::coordinator::KeyRef::Offset { partition,.. } if partition==row.index)); key
        });
        assert!(
            keys[1] < keys[0],
            "encoded256 precedes1, opposite numeric order"
        );
        assert_eq!(order, [2, 1, 0]);
        assert!(keys[order[0]] < keys[order[1]] && keys[order[1]] < keys[order[2]]);
        assert!(turns > 1, "sort cooperatively yields");
    }
}
