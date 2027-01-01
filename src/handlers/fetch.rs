use super::topic_name;
use crate::broker::Connection;
use crate::log::ReadError;
use crate::topics::Partition;
use anyhow::Result;
use futures_util::future::select_all;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::fetch_response::{AbortedTransaction, FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use kafka_protocol::messages::{
    BrokerId, FetchRequest, FetchResponse, ListOffsetsRequest, ListOffsetsResponse, ProducerId,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

const EARLIEST: i64 = -2;
const LATEST: i64 = -1;
/// The isolation level of a reader that wants only committed data.
const READ_COMMITTED: i8 = 1;

struct Wanted {
    topic: usize,
    slot: usize,
    partition: Option<Arc<Partition>>,
    offset: i64,
    max_bytes: usize,
}

pub async fn fetch(conn: &Connection, req: FetchRequest, version: i16) -> Result<FetchResponse> {
    let mut response = FetchResponse::default();
    if version >= 7 && req.session_id != 0 {
        // Fetch sessions are not kept; clients fall back to full fetch requests.
        response.error_code = ResponseError::FetchSessionIdNotFound.code();
        return Ok(response);
    }
    let committed = req.isolation_level == READ_COMMITTED;
    let mut wanted = Vec::new();
    for (ti, topic) in req.topics.iter().enumerate() {
        let name = topic.topic.0.to_string();
        let mut out = FetchableTopicResponse::default();
        out.topic = topic_name(name.clone());
        for (pi, p) in topic.partitions.iter().enumerate() {
            let mut data = PartitionData::default();
            data.partition_index = p.partition;
            data.high_watermark = -1;
            data.last_stable_offset = -1;
            data.log_start_offset = -1;
            data.preferred_read_replica = BrokerId(-1);
            data.aborted_transactions = Some(Vec::new());
            let partition = conn.broker.topics.partition(&name, p.partition);
            if partition.is_none() {
                data.error_code = ResponseError::UnknownTopicOrPartition.code();
            } else if p.current_leader_epoch > 0 {
                data.error_code = ResponseError::UnknownLeaderEpoch.code();
            }
            let ok = data.error_code == 0;
            out.partitions.push(data);
            if ok {
                wanted.push(Wanted {
                    topic: ti,
                    slot: pi,
                    partition,
                    offset: p.fetch_offset,
                    max_bytes: p.partition_max_bytes.max(0) as usize,
                });
            }
        }
        response.responses.push(out);
    }

    let deadline = Instant::now() + Duration::from_millis(req.max_wait_ms.max(0) as u64);
    let min_bytes = req.min_bytes.max(0) as usize;
    let max_bytes = if req.max_bytes > 0 {
        req.max_bytes as usize
    } else {
        usize::MAX
    };
    loop {
        // Subscribe before reading so an append between the read and the wait is not missed.
        let mut watchers: Vec<watch::Receiver<i64>> = wanted
            .iter()
            .map(|w| {
                let mut rx = w.partition.as_ref().unwrap().high_watermark.subscribe();
                rx.mark_unchanged();
                rx
            })
            .collect();
        let mut total = 0usize;
        let mut errored = false;
        for w in &wanted {
            let partition = w.partition.clone().unwrap();
            // Only the first batch of the whole response may exceed the byte limits.
            let first = total == 0;
            let limit = if first {
                w.max_bytes.min(max_bytes)
            } else {
                w.max_bytes.min(max_bytes.saturating_sub(total))
            };
            let offset = w.offset;
            // Partition locks can be held across an fsync, so take them off the async threads.
            let result = tokio::task::spawn_blocking(move || {
                let (high_watermark, last_stable, log_start, plan) = {
                    let log = partition.log.lock().unwrap();
                    let plan = (limit > 0 || first).then(|| log.read_plan(offset, limit, first, committed));
                    (
                        log.log_end_offset(),
                        log.last_stable_offset(),
                        log.log_start_offset(),
                        plan,
                    )
                };
                let mut aborted = Vec::new();
                let read = match plan {
                    None => Ok(None),
                    Some(Err(e)) => Err(e),
                    Some(Ok(p)) => {
                        let read = p.execute()?;
                        if read.may_hold_aborted {
                            let log = partition.log.lock().unwrap();
                            log.aborted_transactions(offset, read.end_offset).map(|found| {
                                aborted = found;
                                Some(read)
                            })
                        } else {
                            Ok(Some(read))
                        }
                    }
                };
                anyhow::Ok((high_watermark, last_stable, log_start, aborted, read))
            })
            .await?;
            let topic = response.responses[w.topic].topic.0.to_string();
            let data = &mut response.responses[w.topic].partitions[w.slot];
            // A failed read affects only this partition; keep the connection.
            let (high_watermark, last_stable, log_start, aborted, read) = match result {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!(topic = %topic, partition = data.partition_index, "read failed: {e:#}");
                    // Clear anything an earlier pass of the long-poll loop left here.
                    data.error_code = ResponseError::KafkaStorageError.code();
                    data.records = None;
                    data.high_watermark = -1;
                    data.last_stable_offset = -1;
                    data.log_start_offset = -1;
                    data.aborted_transactions = Some(Vec::new());
                    errored = true;
                    continue;
                }
            };
            data.high_watermark = high_watermark;
            data.last_stable_offset = last_stable;
            data.log_start_offset = log_start;
            data.records = None;
            data.aborted_transactions = Some(
                aborted
                    .iter()
                    .map(|a| {
                        let mut t = AbortedTransaction::default();
                        t.producer_id = ProducerId(a.producer_id);
                        t.first_offset = a.first_offset;
                        t
                    })
                    .collect(),
            );
            match read {
                Err(ReadError::OffsetOutOfRange) => {
                    data.error_code = ResponseError::OffsetOutOfRange.code();
                    errored = true;
                }
                Ok(None) => {}
                Ok(Some(read)) => {
                    total += read.records.len();
                    data.records = Some(read.records);
                }
            }
        }
        if total >= min_bytes || errored || wanted.is_empty() || Instant::now() >= deadline {
            return Ok(response);
        }
        let changed = select_all(watchers.iter_mut().map(|rx| Box::pin(rx.changed())));
        tokio::select! {
            _ = changed => {}
            _ = tokio::time::sleep_until(deadline) => {}
        }
    }
}

pub async fn list_offsets(conn: &Connection, req: ListOffsetsRequest, version: i16) -> Result<ListOffsetsResponse> {
    let mut response = ListOffsetsResponse::default();
    let committed = req.isolation_level == READ_COMMITTED;
    for topic in req.topics {
        let name = topic.name.0.to_string();
        let mut out = ListOffsetsTopicResponse::default();
        out.name = topic_name(name.clone());
        for p in topic.partitions {
            let mut r = ListOffsetsPartitionResponse::default();
            r.partition_index = p.partition_index;
            r.timestamp = -1;
            r.offset = -1;
            r.leader_epoch = -1;
            match conn.broker.topics.partition(&name, p.partition_index) {
                None => r.error_code = ResponseError::UnknownTopicOrPartition.code(),
                Some(_) if p.current_leader_epoch > 0 => r.error_code = ResponseError::UnknownLeaderEpoch.code(),
                Some(partition) => {
                    // The leader epoch field exists from ListOffsets v4.
                    if version >= 4 {
                        r.leader_epoch = 0;
                    }
                    let ts = p.timestamp;
                    let found = tokio::task::spawn_blocking(move || -> Result<Option<Option<(i64, i64)>>> {
                        let log = partition.log.lock().unwrap();
                        // A committed reader's log ends at the last stable offset.
                        let end = if committed {
                            log.last_stable_offset()
                        } else {
                            log.log_end_offset()
                        };
                        Ok(match ts {
                            EARLIEST => Some(Some((log.log_start_offset(), -1))),
                            LATEST => Some(Some((end, -1))),
                            ts if ts >= 0 => {
                                let plan = log.timestamp_plan();
                                drop(log);
                                Some(plan.find(ts)?.filter(|(offset, _)| *offset < end))
                            }
                            _ => None,
                        })
                    })
                    .await?;
                    match found {
                        Err(e) => {
                            tracing::error!(topic = %name, partition = p.partition_index, "offset lookup failed: {e:#}");
                            r.error_code = ResponseError::KafkaStorageError.code();
                        }
                        Ok(None) => r.error_code = ResponseError::InvalidRequest.code(),
                        Ok(Some(None)) => {}
                        Ok(Some(Some((offset, timestamp)))) => {
                            r.offset = offset;
                            r.timestamp = timestamp;
                        }
                    }
                }
            }
            out.partitions.push(r);
        }
        response.topics.push(out);
    }
    Ok(response)
}
