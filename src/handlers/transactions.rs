//! The requests of a transactional producer, and InitProducerId for every producer.

use super::topic_name;
use crate::broker::Connection;
use crate::log::now_ms;
use crate::offsets::{Commit, CommittedOffset};
use crate::transactions::{Producer, TopicPartition, TransactionError};
use anyhow::Result;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};
use kafka_protocol::messages::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, EndTxnRequest, EndTxnResponse, InitProducerIdRequest,
    InitProducerIdResponse, ProducerId,
};

/// Kafka's error for a refused request. `old` is a request version from before
/// `PRODUCER_FENCED`, which is told `INVALID_PRODUCER_EPOCH` instead.
pub(super) fn kafka_error(e: TransactionError, old: bool) -> ResponseError {
    match e {
        TransactionError::ProducerFenced if old => ResponseError::InvalidProducerEpoch,
        TransactionError::ProducerFenced => ResponseError::ProducerFenced,
        TransactionError::ConcurrentTransactions => ResponseError::ConcurrentTransactions,
        TransactionError::CoordinatorNotAvailable => ResponseError::CoordinatorNotAvailable,
        TransactionError::InvalidProducerIdMapping => ResponseError::InvalidProducerIdMapping,
        TransactionError::InvalidTxnState => ResponseError::InvalidTxnState,
        TransactionError::InvalidTransactionTimeout => ResponseError::InvalidTransactionTimeout,
    }
}

pub async fn init_producer_id(
    conn: &Connection,
    req: InitProducerIdRequest,
    version: i16,
) -> Result<InitProducerIdResponse> {
    let mut response = InitProducerIdResponse::default();
    response.producer_id = ProducerId(-1);
    response.producer_epoch = -1;
    let b = conn.broker.clone();
    let Some(id) = req.transactional_id else {
        let id = tokio::task::spawn_blocking(move || b.producer_ids.allocate())
            .await?
            .inspect_err(|e| tracing::error!("producer ID allocation failed: {e:#}"))?;
        response.producer_id = ProducerId(id);
        response.producer_epoch = 0;
        return Ok(response);
    };
    if id.is_empty() {
        response.error_code = ResponseError::InvalidRequest.code();
        return Ok(response);
    }
    // A producer that had no ID yet, and versions before 3, send -1.
    let named = (req.producer_id.0 != -1).then_some(Producer {
        id: req.producer_id.0,
        epoch: req.producer_epoch,
    });
    let timeout_ms = req.transaction_timeout_ms;
    let result = tokio::task::spawn_blocking(move || {
        b.transactions
            .init_producer_id(&id, timeout_ms, named, &b.producer_ids, &b.topics, &b.offsets, now_ms())
    })
    .await?;
    match result {
        Ok(producer) => {
            response.producer_id = ProducerId(producer.id);
            response.producer_epoch = producer.epoch;
        }
        Err(e) => response.error_code = kafka_error(e, version <= 3).code(),
    }
    Ok(response)
}

pub async fn add_partitions(
    conn: &Connection,
    req: AddPartitionsToTxnRequest,
    version: i16,
) -> Result<AddPartitionsToTxnResponse> {
    // Topic names become topic IDs here, once.
    let mut found: Vec<TopicPartition> = Vec::new();
    let mut missing = false;
    let mut results = Vec::new();
    for topic in &req.v3_and_below_topics {
        let known = conn.broker.topics.get(topic.name.0.as_str());
        let mut out = AddPartitionsToTxnTopicResult::default();
        out.name = topic_name(topic.name.0.to_string());
        for &index in &topic.partitions {
            let mut r = AddPartitionsToTxnPartitionResult::default();
            r.partition_index = index;
            match &known {
                Some(t) if usize::try_from(index).is_ok_and(|i| i < t.partitions.len()) => found.push((t.id, index)),
                _ => {
                    missing = true;
                    r.partition_error_code = ResponseError::UnknownTopicOrPartition.code();
                }
            }
            out.results_by_partition.push(r);
        }
        results.push(out);
    }
    // One partition that does not exist and none is added.
    let error = if missing {
        Some(ResponseError::OperationNotAttempted)
    } else if req.v3_and_below_transactional_id.0.is_empty() {
        Some(ResponseError::InvalidRequest)
    } else {
        let b = conn.broker.clone();
        let id = req.v3_and_below_transactional_id.0.to_string();
        let producer = Producer {
            id: req.v3_and_below_producer_id.0,
            epoch: req.v3_and_below_producer_epoch,
        };
        tokio::task::spawn_blocking(move || {
            b.transactions
                .add_partitions(&id, producer, &found, &b.topics, now_ms())
        })
        .await?
        .err()
        .map(|e| kafka_error(e, version <= 1))
    };
    for r in results.iter_mut().flat_map(|t| &mut t.results_by_partition) {
        if r.partition_error_code == 0 {
            r.partition_error_code = super::code(error);
        }
    }
    let mut response = AddPartitionsToTxnResponse::default();
    response.results_by_topic_v3_and_below = results;
    Ok(response)
}

pub async fn end_txn(conn: &Connection, req: EndTxnRequest, version: i16) -> Result<EndTxnResponse> {
    let mut response = EndTxnResponse::default();
    if req.transactional_id.0.is_empty() {
        response.error_code = ResponseError::InvalidRequest.code();
        return Ok(response);
    }
    let b = conn.broker.clone();
    let id = req.transactional_id.0.to_string();
    let producer = Producer {
        id: req.producer_id.0,
        epoch: req.producer_epoch,
    };
    let commit = req.committed;
    // The answer comes after every marker is written.
    let result = tokio::task::spawn_blocking(move || {
        b.transactions
            .end_transaction(&id, producer, commit, &b.topics, &b.offsets, now_ms())
    })
    .await?;
    response.error_code = super::code(result.err().map(|e| kafka_error(e, version <= 1)));
    Ok(response)
}

pub async fn add_offsets(
    conn: &Connection,
    req: AddOffsetsToTxnRequest,
    version: i16,
) -> Result<AddOffsetsToTxnResponse> {
    let mut response = AddOffsetsToTxnResponse::default();
    if req.transactional_id.0.is_empty() {
        response.error_code = ResponseError::InvalidRequest.code();
        return Ok(response);
    }
    let b = conn.broker.clone();
    let id = req.transactional_id.0.to_string();
    let group = req.group_id.0.to_string();
    let producer = Producer {
        id: req.producer_id.0,
        epoch: req.producer_epoch,
    };
    let result = tokio::task::spawn_blocking(move || b.transactions.add_group(&id, producer, &group, now_ms())).await?;
    response.error_code = super::code(result.err().map(|e| kafka_error(e, version <= 1)));
    Ok(response)
}

pub async fn txn_offset_commit(conn: &Connection, req: TxnOffsetCommitRequest) -> Result<TxnOffsetCommitResponse> {
    // A partition that does not exist is refused by itself. The rest share one answer.
    let mut commits = Vec::new();
    let mut topics = Vec::new();
    for t in req.topics {
        let name = t.name.0.to_string();
        let found = conn.broker.topics.get(&name);
        let mut topic = TxnOffsetCommitResponseTopic::default();
        topic.name = t.name;
        for p in t.partitions {
            let mut r = TxnOffsetCommitResponsePartition::default();
            r.partition_index = p.partition_index;
            match &found {
                Some(f) if usize::try_from(p.partition_index).is_ok_and(|i| i < f.partitions.len()) => {
                    commits.push(Commit {
                        topic: name.clone(),
                        topic_id: f.id,
                        partition: p.partition_index,
                        value: CommittedOffset {
                            offset: p.committed_offset,
                            leader_epoch: p.committed_leader_epoch,
                            metadata: p.committed_metadata.map(|m| m.to_string()),
                            // The transaction stamps it.
                            commit_timestamp: 0,
                        },
                    });
                }
                _ => r.error_code = ResponseError::UnknownTopicOrPartition.code(),
            }
            topic.partitions.push(r);
        }
        topics.push(topic);
    }
    let error = if req.transactional_id.0.is_empty() {
        Some(ResponseError::InvalidRequest)
    } else if req.group_id.0.is_empty() {
        Some(ResponseError::InvalidGroupId)
    } else {
        let b = conn.broker.clone();
        let id = req.transactional_id.0.to_string();
        let group = req.group_id.0.to_string();
        let producer = Producer {
            id: req.producer_id.0,
            epoch: req.producer_epoch,
        };
        let (member, generation) = (req.member_id.to_string(), req.generation_id);
        tokio::task::spawn_blocking(move || {
            b.transactions
                .commit_offsets(&id, producer, &group, commits, &b.offsets, || {
                    b.groups
                        .validate_txn_commit(&group, &member, generation)
                        .map_or(Ok(()), Err)
                })
        })
        .await?
        // This request's versions all predate PRODUCER_FENCED.
        .map_or_else(|e| Some(kafka_error(e, true)), Result::err)
    };
    for p in topics.iter_mut().flat_map(|t| &mut t.partitions) {
        if p.error_code == 0 {
            p.error_code = super::code(error);
        }
    }
    let mut response = TxnOffsetCommitResponse::default();
    response.topics = topics;
    Ok(response)
}
