//! The requests that look inside transactions: ListTransactions, DescribeTransactions and
//! DescribeProducers. They only read.

use super::{code, sb, topic_name};
use crate::broker::Connection;
use crate::id_pattern;
use crate::log::now_ms;
use crate::topics::validate_name;
use crate::transactions::Filters;
use anyhow::Result;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::describe_producers_response::{PartitionResponse, ProducerState, TopicResponse};
use kafka_protocol::messages::describe_transactions_response::{TopicData, TransactionState as Described};
use kafka_protocol::messages::list_transactions_response::TransactionState as Listed;
use kafka_protocol::messages::{
    DescribeProducersRequest, DescribeProducersResponse, DescribeTransactionsRequest, DescribeTransactionsResponse,
    ListTransactionsRequest, ListTransactionsResponse, ProducerId, TransactionalId,
};
use std::collections::BTreeMap;

pub async fn list_transactions(conn: &Connection, req: ListTransactionsRequest) -> Result<ListTransactionsResponse> {
    let mut response = ListTransactionsResponse::default();
    // An empty pattern is no filter.
    let pattern = req.transactional_id_pattern.filter(|p| !p.is_empty());
    let b = conn.broker.clone();
    let mut filters = Filters {
        states: req.state_filters.iter().map(|s| s.to_string()).collect(),
        producer_ids: req.producer_id_filters.iter().map(|id| id.0).collect(),
        running_ms: req.duration_filter,
        pattern: None,
    };
    let result = tokio::task::spawn_blocking(move || {
        if let Some(pattern) = pattern {
            let compiled = id_pattern::compile(&pattern).ok_or(ResponseError::InvalidRegularExpression)?;
            filters.pattern = Some(compiled);
        }
        b.transactions
            .list(&filters, now_ms())
            .map_err(|e| super::transactions::kafka_error(e, false))
    })
    .await?;
    match result {
        Ok(listing) => {
            response.unknown_state_filters = listing.unknown_states.into_iter().map(sb).collect();
            response.transaction_states = listing
                .transactions
                .into_iter()
                .map(|(id, producer_id, state)| {
                    let mut t = Listed::default();
                    t.transactional_id = TransactionalId(sb(id));
                    t.producer_id = ProducerId(producer_id);
                    t.transaction_state = sb(state.name());
                    t
                })
                .collect();
        }
        Err(e) => response.error_code = e.code(),
    }
    Ok(response)
}

pub async fn describe_transactions(
    conn: &Connection,
    req: DescribeTransactionsRequest,
) -> Result<DescribeTransactionsResponse> {
    let b = conn.broker.clone();
    let transaction_states = tokio::task::spawn_blocking(move || {
        req.transactional_ids
            .into_iter()
            .map(|id| {
                let mut out = Described::default();
                out.producer_id = ProducerId(0);
                out.transactional_id = id;
                let id = &out.transactional_id.0;
                if id.is_empty() {
                    out.error_code = ResponseError::InvalidRequest.code();
                    return out;
                }
                match b.transactions.describe(id) {
                    Err(e) => out.error_code = super::transactions::kafka_error(e, false).code(),
                    Ok(None) => out.error_code = ResponseError::TransactionalIdNotFound.code(),
                    Ok(Some(d)) => {
                        out.transaction_state = sb(d.state.name());
                        out.transaction_timeout_ms = d.timeout_ms;
                        out.transaction_start_time_ms = d.started_ms;
                        out.producer_id = ProducerId(d.producer.id);
                        out.producer_epoch = d.producer.epoch;
                        // A deleted topic has no name to report.
                        let mut topics: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                        for (topic, partition) in d.partitions {
                            if let Some(topic) = b.topics.get_by_id(topic) {
                                topics.entry(topic.name.clone()).or_default().push(partition);
                            }
                        }
                        out.topics = topics
                            .into_iter()
                            .map(|(name, partitions)| {
                                let mut t = TopicData::default();
                                t.topic = topic_name(name);
                                t.partitions = partitions;
                                t
                            })
                            .collect();
                    }
                }
                out
            })
            .collect()
    })
    .await?;
    let mut response = DescribeTransactionsResponse::default();
    response.transaction_states = transaction_states;
    Ok(response)
}

pub async fn describe_producers(conn: &Connection, req: DescribeProducersRequest) -> Result<DescribeProducersResponse> {
    let b = conn.broker.clone();
    // Blocking: a partition's lock is held while its log is written.
    let topics = tokio::task::spawn_blocking(move || {
        req.topics
            .into_iter()
            .map(|topic| {
                let name = topic.name.0.to_string();
                let known = b.topics.get(&name);
                let mut out = TopicResponse::default();
                out.name = topic.name;
                out.partitions = topic
                    .partition_indexes
                    .into_iter()
                    .map(|index| {
                        let mut p = PartitionResponse::default();
                        p.partition_index = index;
                        let partition = known
                            .as_ref()
                            .and_then(|t| t.partitions.get(usize::try_from(index).ok()?));
                        match (partition, &known, validate_name(&name)) {
                            (Some(partition), ..) => {
                                let active = partition.log.lock().unwrap().active_producers();
                                p.active_producers = active
                                    .into_iter()
                                    .map(|a| {
                                        let mut s = ProducerState::default();
                                        s.producer_id = ProducerId(a.producer_id);
                                        s.producer_epoch = a.epoch.into();
                                        s.last_sequence = a.last_sequence;
                                        s.last_timestamp = a.last_timestamp;
                                        s.coordinator_epoch = a.coordinator_epoch;
                                        s.current_txn_start_offset = a.transaction_start_offset;
                                        s
                                    })
                                    .collect();
                            }
                            (None, _, Err(invalid)) => {
                                p.error_code = code(Some(ResponseError::InvalidTopicException));
                                p.error_message = Some(sb(invalid));
                            }
                            (None, known, Ok(())) => {
                                p.error_code = code(Some(ResponseError::UnknownTopicOrPartition));
                                // As Kafka, which has a message only for a topic it does not know.
                                if known.is_none() {
                                    p.error_message = Some(sb("This server does not host this topic-partition."));
                                }
                            }
                        }
                        p
                    })
                    .collect();
                out
            })
            .collect()
    })
    .await?;
    let mut response = DescribeProducersResponse::default();
    response.topics = topics;
    Ok(response)
}
