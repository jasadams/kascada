//! What was asked and answered, for the debug log: enough to follow a group, its offsets
//! and a transaction after a failure. IDs, members, generations, epochs, partitions,
//! offsets and error codes. Never a record's key or value, nor a client's metadata.

use kafka_protocol::messages::{RequestKind, ResponseKind};

/// The target of these events, and of the ones for what is written.
pub const TARGET: &str = "kascada::requests";

/// The parts of a request worth logging, or `None` for a request that is not logged.
pub fn asked(request: &RequestKind) -> Option<String> {
    Some(match request {
        // From version 4 the keys, and their answers, are lists.
        RequestKind::FindCoordinator(r) => format!(
            "FindCoordinator key={:?} keys={:?} type={}",
            r.key, r.coordinator_keys, r.key_type
        ),
        RequestKind::JoinGroup(r) => format!("JoinGroup group={} member={:?}", r.group_id.0, r.member_id),
        RequestKind::SyncGroup(r) => format!(
            "SyncGroup group={} member={:?} generation={}",
            r.group_id.0, r.member_id, r.generation_id
        ),
        RequestKind::Heartbeat(r) => format!(
            "Heartbeat group={} member={:?} generation={}",
            r.group_id.0, r.member_id, r.generation_id
        ),
        RequestKind::LeaveGroup(r) => format!("LeaveGroup group={} member={:?}", r.group_id.0, r.member_id),
        RequestKind::OffsetFetch(r) => format!(
            "OffsetFetch group={} require_stable={} partitions={:?}",
            r.group_id.0,
            r.require_stable,
            r.topics.as_ref().map(|topics| topics
                .iter()
                .map(|t| (t.name.0.as_str(), &t.partition_indexes))
                .collect::<Vec<_>>())
        ),
        RequestKind::OffsetCommit(r) => format!(
            "OffsetCommit group={} member={:?} generation={} (partition, offset)={:?}",
            r.group_id.0,
            r.member_id,
            r.generation_id_or_member_epoch,
            r.topics
                .iter()
                .flat_map(|t| t
                    .partitions
                    .iter()
                    .map(|p| (t.name.0.as_str(), p.partition_index, p.committed_offset)))
                .collect::<Vec<_>>()
        ),
        RequestKind::ListOffsets(r) => format!(
            "ListOffsets (partition, timestamp)={:?}",
            r.topics
                .iter()
                .flat_map(|t| t
                    .partitions
                    .iter()
                    .map(|p| (t.name.0.as_str(), p.partition_index, p.timestamp)))
                .collect::<Vec<_>>()
        ),
        RequestKind::Fetch(r) => format!(
            "Fetch isolation={} (partition, offset)={:?}",
            r.isolation_level,
            r.topics
                .iter()
                .flat_map(|t| t
                    .partitions
                    .iter()
                    .map(|p| (t.topic.0.as_str(), p.partition, p.fetch_offset)))
                .collect::<Vec<_>>()
        ),
        RequestKind::Produce(r) => format!(
            "Produce id={:?} partitions={:?}",
            r.transactional_id.as_ref().map(|id| id.0.as_str()),
            r.topic_data
                .iter()
                .flat_map(|t| t.partition_data.iter().map(|p| (t.name.0.as_str(), p.index)))
                .collect::<Vec<_>>()
        ),
        RequestKind::InitProducerId(r) => format!(
            "InitProducerId id={:?} producer={} epoch={}",
            r.transactional_id.as_ref().map(|id| id.0.as_str()),
            r.producer_id.0,
            r.producer_epoch
        ),
        RequestKind::AddPartitionsToTxn(r) => format!(
            "AddPartitionsToTxn id={} producer={} epoch={} partitions={:?}",
            r.v3_and_below_transactional_id.0,
            r.v3_and_below_producer_id.0,
            r.v3_and_below_producer_epoch,
            r.v3_and_below_topics
                .iter()
                .map(|t| (t.name.0.as_str(), &t.partitions))
                .collect::<Vec<_>>()
        ),
        RequestKind::AddOffsetsToTxn(r) => format!(
            "AddOffsetsToTxn id={} producer={} epoch={} group={}",
            r.transactional_id.0, r.producer_id.0, r.producer_epoch, r.group_id.0
        ),
        RequestKind::TxnOffsetCommit(r) => format!(
            "TxnOffsetCommit id={} producer={} epoch={} group={} member={:?} generation={} (partition, offset)={:?}",
            r.transactional_id.0,
            r.producer_id.0,
            r.producer_epoch,
            r.group_id.0,
            r.member_id,
            r.generation_id,
            r.topics
                .iter()
                .flat_map(|t| t
                    .partitions
                    .iter()
                    .map(|p| (t.name.0.as_str(), p.partition_index, p.committed_offset)))
                .collect::<Vec<_>>()
        ),
        RequestKind::EndTxn(r) => format!(
            "EndTxn id={} producer={} epoch={} commit={}",
            r.transactional_id.0, r.producer_id.0, r.producer_epoch, r.committed
        ),
        _ => return None,
    })
}

/// What was answered, or `None` for an answer that says nothing: a heartbeat that is fine.
pub fn answered(response: &ResponseKind) -> Option<String> {
    Some(match response {
        ResponseKind::FindCoordinator(r) if r.coordinators.is_empty() => {
            format!("error={} node={}", r.error_code, r.node_id.0)
        }
        ResponseKind::FindCoordinator(r) => format!(
            "(key, error, node)={:?}",
            r.coordinators
                .iter()
                .map(|c| (c.key.as_str(), c.error_code, c.node_id.0))
                .collect::<Vec<_>>()
        ),
        ResponseKind::JoinGroup(r) => format!(
            "error={} generation={} member={:?} leader={:?}",
            r.error_code, r.generation_id, r.member_id, r.leader
        ),
        ResponseKind::SyncGroup(r) => format!("error={}", r.error_code),
        ResponseKind::Heartbeat(r) if r.error_code == 0 => return None,
        ResponseKind::Heartbeat(r) => format!("error={}", r.error_code),
        ResponseKind::LeaveGroup(r) => format!("error={}", r.error_code),
        ResponseKind::OffsetFetch(r) => format!(
            "error={} (partition, offset, error)={:?}",
            r.error_code,
            r.topics
                .iter()
                .flat_map(|t| t.partitions.iter().map(|p| (
                    t.name.0.as_str(),
                    p.partition_index,
                    p.committed_offset,
                    p.error_code
                )))
                .collect::<Vec<_>>()
        ),
        ResponseKind::OffsetCommit(r) => format!(
            "(partition, error)={:?}",
            r.topics
                .iter()
                .flat_map(|t| t
                    .partitions
                    .iter()
                    .map(|p| (t.name.0.as_str(), p.partition_index, p.error_code)))
                .collect::<Vec<_>>()
        ),
        ResponseKind::ListOffsets(r) => format!(
            "(partition, offset, error)={:?}",
            r.topics
                .iter()
                .flat_map(|t| t.partitions.iter().map(|p| (
                    t.name.0.as_str(),
                    p.partition_index,
                    p.offset,
                    p.error_code
                )))
                .collect::<Vec<_>>()
        ),
        ResponseKind::Fetch(r) => format!(
            "error={} (partition, bytes, high watermark, last stable, error)={:?}",
            r.error_code,
            r.responses
                .iter()
                .flat_map(|t| t.partitions.iter().map(|p| (
                    t.topic.0.as_str(),
                    p.partition_index,
                    p.records.as_ref().map_or(0, |r| r.len()),
                    p.high_watermark,
                    p.last_stable_offset,
                    p.error_code
                )))
                .collect::<Vec<_>>()
        ),
        ResponseKind::Produce(r) => format!(
            "(partition, base offset, error)={:?}",
            r.responses
                .iter()
                .flat_map(|t| t.partition_responses.iter().map(|p| (
                    t.name.0.as_str(),
                    p.index,
                    p.base_offset,
                    p.error_code
                )))
                .collect::<Vec<_>>()
        ),
        ResponseKind::InitProducerId(r) => format!(
            "error={} producer={} epoch={}",
            r.error_code, r.producer_id.0, r.producer_epoch
        ),
        ResponseKind::AddPartitionsToTxn(r) => format!(
            "(partition, error)={:?}",
            r.results_by_topic_v3_and_below
                .iter()
                .flat_map(|t| t.results_by_partition.iter().map(|p| (
                    t.name.0.as_str(),
                    p.partition_index,
                    p.partition_error_code
                )))
                .collect::<Vec<_>>()
        ),
        ResponseKind::AddOffsetsToTxn(r) => format!("error={}", r.error_code),
        ResponseKind::TxnOffsetCommit(r) => format!(
            "(partition, error)={:?}",
            r.topics
                .iter()
                .flat_map(|t| t
                    .partitions
                    .iter()
                    .map(|p| (t.name.0.as_str(), p.partition_index, p.error_code)))
                .collect::<Vec<_>>()
        ),
        ResponseKind::EndTxn(r) => format!("error={}", r.error_code),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::sb;
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
    use kafka_protocol::messages::find_coordinator_response::Coordinator;
    use kafka_protocol::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use kafka_protocol::messages::{
        BrokerId, FetchResponse, FindCoordinatorRequest, FindCoordinatorResponse, OffsetCommitRequest, ProduceRequest,
    };

    #[test]
    fn a_coordinator_lookup_of_several_keys_shows_each_key_and_answer() {
        let mut request = FindCoordinatorRequest::default();
        request.coordinator_keys.push(sb("my-group"));
        let mut coordinator = Coordinator::default();
        coordinator.key = sb("my-group");
        coordinator.error_code = 42;
        coordinator.node_id = BrokerId(-1);
        let mut response = FindCoordinatorResponse::default();
        response.coordinators.push(coordinator);

        let asked = asked(&RequestKind::FindCoordinator(request)).unwrap();
        assert!(asked.contains("my-group"), "{asked}");
        let answered = answered(&ResponseKind::FindCoordinator(response)).unwrap();
        assert!(answered.contains(r#""my-group", 42, -1"#), "{answered}");
    }

    #[test]
    fn no_record_or_metadata_is_ever_logged() {
        let secret = bytes::Bytes::from_static(b"secret");
        let mut partition = PartitionProduceData::default();
        partition.records = Some(secret.clone());
        let mut topic = TopicProduceData::default();
        topic.partition_data.push(partition);
        let mut produce = ProduceRequest::default();
        produce.topic_data.push(topic);

        let mut partition = OffsetCommitRequestPartition::default();
        partition.committed_metadata = Some(sb("secret"));
        let mut topic = OffsetCommitRequestTopic::default();
        topic.partitions.push(partition);
        let mut commit = OffsetCommitRequest::default();
        commit.topics.push(topic);

        let mut partition = PartitionData::default();
        partition.records = Some(secret);
        let mut topic = FetchableTopicResponse::default();
        topic.partitions.push(partition);
        let mut fetch = FetchResponse::default();
        fetch.responses.push(topic);

        for line in [
            asked(&RequestKind::Produce(produce)),
            asked(&RequestKind::OffsetCommit(commit)),
            answered(&ResponseKind::Fetch(fetch)),
        ] {
            let line = line.unwrap();
            // Bytes print as text, or as numbers.
            assert!(!line.contains("secret") && !line.contains("115, 101"), "{line}");
        }
    }
}
