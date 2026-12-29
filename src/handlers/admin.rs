//! Metadata, topic administration, coordinator lookup and producer IDs.

use super::{code, sb, topic_name};
use crate::broker::Connection;
use crate::topics::{CreateError, Topic};
use anyhow::Result;
use bytes::Bytes;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{
    BrokerId, CreateTopicsRequest, CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    DescribeLogDirsRequest, DescribeLogDirsResponse, FindCoordinatorRequest, FindCoordinatorResponse,
    InitProducerIdRequest, InitProducerIdResponse, MetadataRequest, MetadataResponse, ProducerId,
};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Kafka's value for "authorized operations were not requested".
const AUTHORIZED_OPERATIONS_OMITTED: i32 = i32::MIN;

pub async fn metadata(conn: &Connection, req: MetadataRequest, version: i16) -> Result<MetadataResponse> {
    let broker = &conn.broker;
    let node = BrokerId(broker.config.node_id);
    let mut response = MetadataResponse::default();
    let mut b = MetadataResponseBroker::default();
    b.node_id = node;
    b.host = sb(conn.listener.advertised_host.clone());
    b.port = conn.listener.advertised_port as i32;
    response.brokers.push(b);
    response.cluster_id = Some(sb(broker.cluster_id.clone()));
    response.controller_id = node;
    response.cluster_authorized_operations = AUTHORIZED_OPERATIONS_OMITTED;

    // v0 uses an empty list for "all topics"; later versions use null.
    let requested = match req.topics {
        None => None,
        Some(t) if version == 0 && t.is_empty() => None,
        Some(t) => Some(t),
    };
    let Some(requested) = requested else {
        for t in broker.topics.all() {
            response.topics.push(describe_topic(&t, node));
        }
        return Ok(response);
    };
    let may_create = broker.config.auto_create_topics && (version < 4 || req.allow_auto_topic_creation);
    for t in requested {
        let found = match &t.name {
            Some(name) => broker.topics.get(name.0.as_str()),
            None => broker.topics.get_by_id(t.topic_id),
        };
        let topic = match (found, &t.name) {
            (Some(topic), _) => Ok(topic),
            (None, Some(name)) if may_create => {
                let name = name.0.to_string();
                let b = broker.clone();
                let partitions = broker.config.default_partitions;
                let n = name.clone();
                match tokio::task::spawn_blocking(move || b.topics.create(&n, partitions, BTreeMap::new())).await?? {
                    Ok(topic) => Ok(topic),
                    // Another connection created it first.
                    Err(CreateError::AlreadyExists) => {
                        broker.topics.get(&name).ok_or(ResponseError::UnknownTopicOrPartition)
                    }
                    Err(CreateError::InvalidName(_)) => Err(ResponseError::InvalidTopicException),
                    Err(_) => Err(ResponseError::UnknownTopicOrPartition),
                }
            }
            _ => Err(ResponseError::UnknownTopicOrPartition),
        };
        match topic {
            Ok(topic) => response.topics.push(describe_topic(&topic, node)),
            Err(e) => {
                let mut out = MetadataResponseTopic::default();
                out.error_code = e.code();
                out.name = t.name.clone();
                out.topic_id = t.topic_id;
                out.topic_authorized_operations = AUTHORIZED_OPERATIONS_OMITTED;
                response.topics.push(out);
            }
        }
    }
    Ok(response)
}

fn describe_topic(topic: &Arc<Topic>, node: BrokerId) -> MetadataResponseTopic {
    let mut out = MetadataResponseTopic::default();
    out.name = Some(topic_name(topic.name.clone()));
    out.topic_id = topic.id;
    out.topic_authorized_operations = AUTHORIZED_OPERATIONS_OMITTED;
    for i in 0..topic.partitions.len() {
        let mut p = MetadataResponsePartition::default();
        p.partition_index = i as i32;
        p.leader_id = node;
        p.leader_epoch = 0;
        p.replica_nodes = vec![node];
        p.isr_nodes = vec![node];
        out.partitions.push(p);
    }
    out
}

pub async fn create_topics(conn: &Connection, req: CreateTopicsRequest) -> Result<CreateTopicsResponse> {
    let broker = &conn.broker;
    let mut response = CreateTopicsResponse::default();
    for t in req.topics {
        let name = t.name.0.to_string();
        let mut r = CreatableTopicResult::default();
        r.name = topic_name(name.clone());
        r.num_partitions = -1;
        r.replication_factor = -1;
        let partitions = if t.num_partitions == -1 {
            broker.config.default_partitions
        } else {
            t.num_partitions
        };
        let configs: BTreeMap<String, String> = t
            .configs
            .iter()
            .filter_map(|c| Some((c.name.to_string(), c.value.as_ref()?.to_string())))
            .collect();
        let result: Result<Option<Arc<Topic>>, (ResponseError, String)> = if !matches!(t.replication_factor, -1 | 1) {
            Err((
                ResponseError::InvalidReplicationFactor,
                "this is a single-node broker; replication factor must be 1".into(),
            ))
        } else if !t.assignments.is_empty() {
            Err((
                ResponseError::InvalidRequest,
                "manual replica assignment is not supported".into(),
            ))
        } else if req.validate_only {
            broker
                .topics
                .validate(&name, partitions, &configs)
                .map(|_| None)
                .map_err(create_error)
        } else {
            let b = broker.clone();
            let n = name.clone();
            tokio::task::spawn_blocking(move || b.topics.create(&n, partitions, configs))
                .await??
                .map(Some)
                .map_err(create_error)
        };
        match result {
            Ok(topic) => {
                r.num_partitions = partitions;
                r.replication_factor = 1;
                r.configs = Some(Vec::new());
                if let Some(topic) = topic {
                    r.topic_id = topic.id;
                }
            }
            Err((e, message)) => {
                r.error_code = e.code();
                r.error_message = Some(sb(message));
            }
        }
        response.topics.push(r);
    }
    Ok(response)
}

fn create_error(e: CreateError) -> (ResponseError, String) {
    match e {
        CreateError::AlreadyExists => (ResponseError::TopicAlreadyExists, "topic already exists".into()),
        CreateError::InvalidName(m) => (ResponseError::InvalidTopicException, m),
        CreateError::InvalidPartitions => (
            ResponseError::InvalidPartitions,
            "partition count must be at least 1".into(),
        ),
        CreateError::InvalidConfig(m) => (ResponseError::InvalidConfig, m),
    }
}

pub async fn delete_topics(conn: &Connection, req: DeleteTopicsRequest) -> Result<DeleteTopicsResponse> {
    let broker = &conn.broker;
    let mut response = DeleteTopicsResponse::default();
    for name in req.topic_names {
        let name = name.0.to_string();
        let mut r = DeletableTopicResult::default();
        r.name = Some(topic_name(name.clone()));
        let b = broker.clone();
        let n = name.clone();
        let error = tokio::task::spawn_blocking(move || match b.topics.delete(&n) {
            Ok(Some(topic)) => {
                // The leftovers cannot be used by a later topic of this name, and
                // the health check reports a journal that has failed.
                if let Err(e) = b.offsets.delete_topic(topic.id) {
                    tracing::error!(topic = %n, "removing committed offsets failed: {e:#}");
                }
                None
            }
            Ok(None) => Some(ResponseError::UnknownTopicOrPartition),
            Err(e) => {
                tracing::error!(topic = %n, "topic deletion failed: {e:#}");
                Some(ResponseError::KafkaStorageError)
            }
        })
        .await?;
        r.error_code = code(error);
        response.responses.push(r);
    }
    Ok(response)
}

/// The tagged field of a DescribeLogDirs result that says what cannot be written and why,
/// for `kascada probe`. Kafka's response has no field for a message, and its clients skip
/// tags they do not know. Tagged fields exist from v2.
pub const WRITE_ERRORS_TAG: i32 = 10_000;

/// Partition sizes, and whether everything in the data directory can still be written.
pub async fn describe_log_dirs(conn: &Connection, req: DescribeLogDirsRequest) -> Result<DescribeLogDirsResponse> {
    let b = conn.broker.clone();
    let result = tokio::task::spawn_blocking(move || {
        let mut result = DescribeLogDirsResult::default();
        result.log_dir = sb(b.config.data_dir.to_string_lossy());
        for topic in b.topics.all() {
            // No topic list means every topic.
            let wanted = |partition: i32| match &req.topics {
                None => true,
                Some(topics) => topics
                    .iter()
                    .any(|t| t.topic.0.as_str() == topic.name && t.partitions.contains(&partition)),
            };
            let mut out = DescribeLogDirsTopic::default();
            out.name = topic_name(topic.name.clone());
            for (i, partition) in topic.partitions.iter().enumerate() {
                if wanted(i as i32) {
                    let mut p = DescribeLogDirsPartition::default();
                    p.partition_index = i as i32;
                    p.partition_size = partition.log.lock().unwrap().size() as i64;
                    out.partitions.push(p);
                }
            }
            if !out.partitions.is_empty() {
                result.topics.push(out);
            }
        }
        let errors = b.write_errors();
        if !errors.is_empty() {
            result.error_code = ResponseError::KafkaStorageError.code();
            result
                .unknown_tagged_fields
                .insert(WRITE_ERRORS_TAG, Bytes::from(errors.join("\n")));
        }
        result
    })
    .await?;
    let mut response = DescribeLogDirsResponse::default();
    response.results.push(result);
    Ok(response)
}

const GROUP_KEY: i8 = 0;

pub fn find_coordinator(conn: &Connection, req: FindCoordinatorRequest, version: i16) -> FindCoordinatorResponse {
    let node = BrokerId(conn.broker.config.node_id);
    let host = sb(conn.listener.advertised_host.clone());
    let port = conn.listener.advertised_port as i32;
    let unsupported = req.key_type != GROUP_KEY;
    let message = unsupported.then(|| sb("transactions are not supported"));
    let mut response = FindCoordinatorResponse::default();
    if version >= 4 {
        for key in req.coordinator_keys {
            let mut c = Coordinator::default();
            c.key = key;
            if unsupported {
                c.error_code = ResponseError::InvalidRequest.code();
                c.error_message = message.clone();
                c.node_id = BrokerId(-1);
                c.port = -1;
            } else {
                c.node_id = node;
                c.host = host.clone();
                c.port = port;
            }
            response.coordinators.push(c);
        }
    } else if unsupported {
        response.error_code = ResponseError::InvalidRequest.code();
        response.error_message = message;
        response.node_id = BrokerId(-1);
        response.port = -1;
    } else {
        response.node_id = node;
        response.host = host;
        response.port = port;
    }
    response
}

pub async fn init_producer_id(conn: &Connection, req: InitProducerIdRequest) -> Result<InitProducerIdResponse> {
    let mut response = InitProducerIdResponse::default();
    response.producer_id = ProducerId(-1);
    response.producer_epoch = -1;
    if req.transactional_id.is_some() {
        // Transactional producers cannot be served; fail them instead of pretending.
        response.error_code = ResponseError::TransactionalIdAuthorizationFailed.code();
        return Ok(response);
    }
    let b = conn.broker.clone();
    let id = tokio::task::spawn_blocking(move || b.producer_ids.allocate())
        .await?
        .inspect_err(|e| tracing::error!("producer ID allocation failed: {e:#}"))?;
    response.producer_id = ProducerId(id);
    response.producer_epoch = 0;
    Ok(response)
}
