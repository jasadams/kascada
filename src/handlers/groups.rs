//! Consumer group membership and committed offsets.

use super::{code, sb, topic_name};
use crate::broker::Connection;
use crate::groups::{Join, JoinResult, State, SyncResult};
use crate::offsets::{Commit, CommittedOffset};
use anyhow::Result;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic};
use kafka_protocol::messages::offset_fetch_response::{OffsetFetchResponsePartition, OffsetFetchResponseTopic};
use kafka_protocol::messages::{
    DescribeGroupsRequest, DescribeGroupsResponse, GroupId, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest,
    JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse,
    OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse, SyncGroupRequest,
    SyncGroupResponse,
};
use kafka_protocol::protocol::StrBytes;
use std::time::Duration;

pub async fn join(conn: &Connection, req: JoinGroupRequest, version: i16, client_id: String) -> JoinGroupResponse {
    // JoinGroup v0 has no rebalance timeout; Kafka uses the session timeout.
    let rebalance_ms = if version == 0 {
        req.session_timeout_ms
    } else {
        req.rebalance_timeout_ms
    };
    let member_id = req.member_id.to_string();
    let pending = conn.broker.groups.join(Join {
        group_id: req.group_id.0.to_string(),
        member_id: member_id.clone(),
        client_id,
        client_host: format!("/{}", conn.peer.ip()),
        session_timeout: Duration::from_millis(req.session_timeout_ms.max(0) as u64),
        rebalance_timeout: Duration::from_millis(rebalance_ms.max(0) as u64),
        protocol_type: req.protocol_type.to_string(),
        protocols: req
            .protocols
            .iter()
            .map(|p| (p.name.to_string(), p.metadata.clone()))
            .collect(),
        require_known_member_id: version >= 4,
    });
    let dropped = JoinResult {
        error: Some(ResponseError::RebalanceInProgress),
        generation_id: -1,
        protocol_type: None,
        protocol_name: None,
        leader: String::new(),
        member_id,
        members: Vec::new(),
    };
    let r = pending.wait(dropped).await;
    let mut out = JoinGroupResponse::default();
    out.error_code = code(r.error);
    out.generation_id = r.generation_id;
    out.protocol_type = r.protocol_type.map(sb);
    out.protocol_name = Some(sb(r.protocol_name.unwrap_or_default()));
    out.leader = sb(r.leader);
    out.member_id = sb(r.member_id);
    out.members = r
        .members
        .into_iter()
        .map(|(id, metadata)| {
            let mut m = JoinGroupResponseMember::default();
            m.member_id = sb(id);
            m.metadata = metadata;
            m
        })
        .collect();
    out
}

pub async fn sync(conn: &Connection, req: SyncGroupRequest) -> SyncGroupResponse {
    let assignments = req
        .assignments
        .into_iter()
        .map(|a| (a.member_id.to_string(), a.assignment))
        .collect();
    let pending = conn.broker.groups.sync(
        req.group_id.0.as_str(),
        req.generation_id,
        req.member_id.as_str(),
        assignments,
    );
    let dropped = SyncResult {
        error: Some(ResponseError::RebalanceInProgress),
        protocol_type: None,
        protocol_name: None,
        assignment: Default::default(),
    };
    let r = pending.wait(dropped).await;
    let mut out = SyncGroupResponse::default();
    out.error_code = code(r.error);
    out.protocol_type = r.protocol_type.map(sb);
    out.protocol_name = r.protocol_name.map(sb);
    out.assignment = r.assignment;
    out
}

pub fn heartbeat(conn: &Connection, req: HeartbeatRequest) -> HeartbeatResponse {
    let mut out = HeartbeatResponse::default();
    out.error_code = code(conn.broker.groups.heartbeat(
        req.group_id.0.as_str(),
        req.generation_id,
        req.member_id.as_str(),
    ));
    out
}

pub fn leave(conn: &Connection, req: LeaveGroupRequest, version: i16) -> LeaveGroupResponse {
    let ids: Vec<String> = if version >= 3 {
        req.members.iter().map(|m| m.member_id.to_string()).collect()
    } else {
        vec![req.member_id.to_string()]
    };
    let errors = conn.broker.groups.leave(req.group_id.0.as_str(), &ids);
    let mut out = LeaveGroupResponse::default();
    if version >= 3 {
        out.members = ids
            .into_iter()
            .zip(&errors)
            .map(|(id, e)| {
                let mut m = MemberResponse::default();
                m.member_id = sb(id);
                m.error_code = code(*e);
                m
            })
            .collect();
    } else {
        out.error_code = code(errors[0]);
    }
    out
}

pub fn describe(conn: &Connection, req: DescribeGroupsRequest) -> DescribeGroupsResponse {
    let mut out = DescribeGroupsResponse::default();
    for group_id in req.groups {
        let mut g = DescribedGroup::default();
        g.group_id = group_id.clone();
        g.authorized_operations = i32::MIN;
        match conn.broker.groups.describe(group_id.0.as_str()) {
            Some(d) => {
                g.group_state = sb(d.state.name());
                g.protocol_type = sb(d.protocol_type);
                g.protocol_data = sb(d.protocol);
                g.members = d
                    .members
                    .into_iter()
                    .map(|m| {
                        let mut out = DescribedGroupMember::default();
                        out.member_id = sb(m.member_id);
                        out.client_id = sb(m.client_id);
                        out.client_host = sb(m.client_host);
                        out.member_metadata = m.metadata;
                        out.member_assignment = m.assignment;
                        out
                    })
                    .collect();
            }
            None => {
                let topics = &conn.broker.topics;
                let committed = conn
                    .broker
                    .offsets
                    .has_group(group_id.0.as_str(), |name| topics.id(name));
                g.group_state = sb(if committed { "Empty" } else { "Dead" })
            }
        }
        out.groups.push(g);
    }
    out
}

pub fn list(conn: &Connection, req: ListGroupsRequest) -> ListGroupsResponse {
    let topics = &conn.broker.topics;
    let mut groups = conn.broker.groups.list();
    // A group that only commits offsets has no members to be known by. As in Kafka,
    // it is listed as empty, with no protocol type.
    let mut offsets_only = conn.broker.offsets.groups(|name| topics.id(name));
    for (id, _, _) in &groups {
        offsets_only.remove(id);
    }
    groups.extend(offsets_only.into_iter().map(|id| (id, String::new(), State::Empty)));
    let mut out = ListGroupsResponse::default();
    for (id, protocol_type, state) in groups {
        // Kafka ignores the case of state names.
        let wanted = |s: &StrBytes| s.eq_ignore_ascii_case(state.name());
        if !req.states_filter.is_empty() && !req.states_filter.iter().any(wanted) {
            continue;
        }
        let mut g = ListedGroup::default();
        g.group_id = GroupId(sb(id));
        g.protocol_type = sb(protocol_type);
        g.group_state = sb(state.name());
        out.groups.push(g);
    }
    out
}

pub async fn offset_commit(conn: &Connection, req: OffsetCommitRequest) -> Result<OffsetCommitResponse> {
    let broker = &conn.broker;
    let group = req.group_id.0.to_string();
    let group_error = broker
        .groups
        .validate_commit(&group, req.member_id.as_str(), req.generation_id_or_member_epoch);
    let mut commits = Vec::new();
    let mut out = OffsetCommitResponse::default();
    for t in req.topics {
        let name = t.name.0.to_string();
        let found = broker.topics.get(&name);
        let mut topic = OffsetCommitResponseTopic::default();
        topic.name = topic_name(name.clone());
        for p in t.partitions {
            let target = found
                .as_ref()
                .filter(|f| usize::try_from(p.partition_index).is_ok_and(|i| i < f.partitions.len()));
            let error = group_error.or(match target {
                Some(_) => None,
                None => Some(ResponseError::UnknownTopicOrPartition),
            });
            if let (None, Some(target)) = (error, target) {
                commits.push(Commit {
                    topic: name.clone(),
                    topic_id: target.id,
                    partition: p.partition_index,
                    value: CommittedOffset {
                        offset: p.committed_offset,
                        leader_epoch: p.committed_leader_epoch,
                        metadata: p.committed_metadata.map(|m| m.to_string()),
                        // The store stamps it.
                        commit_timestamp: 0,
                    },
                });
            }
            let mut r = OffsetCommitResponsePartition::default();
            r.partition_index = p.partition_index;
            r.error_code = code(error);
            topic.partitions.push(r);
        }
        out.topics.push(topic);
    }
    let b = broker.clone();
    let g = group.clone();
    if let Err(e) = tokio::task::spawn_blocking(move || b.offsets.commit(&g, commits, |name| b.topics.id(name))).await?
    {
        // Kafka reports a failed offsets write as a retriable coordinator error.
        tracing::error!(group = %group, "offset commit failed: {e:#}");
        for topic in &mut out.topics {
            for p in &mut topic.partitions {
                if p.error_code == 0 {
                    p.error_code = ResponseError::CoordinatorNotAvailable.code();
                }
            }
        }
    }
    Ok(out)
}

pub async fn offset_fetch(conn: &Connection, req: OffsetFetchRequest, version: i16) -> Result<OffsetFetchResponse> {
    let offsets = &conn.broker.offsets;
    let topics = &conn.broker.topics;
    let group = req.group_id.0.to_string();
    let mut out = OffsetFetchResponse::default();
    // What waits for a transaction to commit. Read before the offsets: once a partition
    // is not in it, its offset has been written.
    let waiting = if req.require_stable {
        let (b, g) = (conn.broker.clone(), group.clone());
        // The journal's lock is held across its syncs.
        tokio::task::spawn_blocking(move || b.transactions.waiting_offsets(&g)).await?
    } else {
        Default::default()
    };
    let partition = |topic: &str, index: i32| {
        let mut r = OffsetFetchResponsePartition::default();
        r.partition_index = index;
        let id = topics.id(topic);
        let waits = id.is_some_and(|id| waiting.contains(&(id, index)));
        if waits {
            r.error_code = ResponseError::UnstableOffsetCommit.code();
        }
        match id
            .filter(|_| !waits)
            .and_then(|id| offsets.get(&group, topic, id, index))
        {
            Some(c) => {
                r.committed_offset = c.offset;
                r.committed_leader_epoch = c.leader_epoch;
                r.metadata = Some(sb(c.metadata.unwrap_or_default()));
            }
            None => {
                r.committed_offset = -1;
                r.committed_leader_epoch = -1;
                r.metadata = Some(sb(""));
            }
        }
        r
    };
    match req.topics {
        // v2 and later: null topics means every committed offset for the group.
        None if version >= 2 => {
            let mut by_topic: Vec<OffsetFetchResponseTopic> = Vec::new();
            for (topic, index, _) in offsets.group_offsets(&group, |name| topics.id(name)) {
                if by_topic.last().is_none_or(|t| t.name.0.as_str() != topic) {
                    let mut t = OffsetFetchResponseTopic::default();
                    t.name = topic_name(topic.clone());
                    by_topic.push(t);
                }
                by_topic.last_mut().unwrap().partitions.push(partition(&topic, index));
            }
            out.topics = by_topic;
        }
        None => {}
        Some(topics) => {
            for t in topics {
                let name = t.name.0.to_string();
                let mut topic = OffsetFetchResponseTopic::default();
                topic.name = t.name.clone();
                topic.partitions = t.partition_indexes.iter().map(|i| partition(&name, *i)).collect();
                out.topics.push(topic);
            }
        }
    }
    Ok(out)
}
