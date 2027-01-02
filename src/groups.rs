//! The classic consumer group coordinator (JoinGroup / SyncGroup / Heartbeat /
//! LeaveGroup), following Kafka's group state machine.
//!
//! Group membership lives in memory. After a broker restart members get
//! `UNKNOWN_MEMBER_ID` and rejoin, which Kafka clients handle. Committed offsets
//! are durable and live in [`crate::offsets`].

use bytes::Bytes;
use kafka_protocol::ResponseError;
use kafka_protocol::indexmap::IndexMap;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

#[derive(Debug, Clone)]
pub struct GroupConfig {
    /// How long the first rebalance of an empty group waits for more members.
    pub initial_rebalance_delay: Duration,
    pub min_session_timeout: Duration,
    pub max_session_timeout: Duration,
}

impl Default for GroupConfig {
    fn default() -> Self {
        GroupConfig {
            initial_rebalance_delay: Duration::from_millis(3000),
            min_session_timeout: Duration::from_millis(6000),
            max_session_timeout: Duration::from_millis(1_800_000),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Empty,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
}

impl State {
    pub fn name(&self) -> &'static str {
        match self {
            State::Empty => "Empty",
            State::PreparingRebalance => "PreparingRebalance",
            State::CompletingRebalance => "CompletingRebalance",
            State::Stable => "Stable",
        }
    }
}

/// A JoinGroup request, in plain types.
pub struct Join {
    pub group_id: String,
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout: Duration,
    pub rebalance_timeout: Duration,
    pub protocol_type: String,
    pub protocols: Vec<(String, Bytes)>,
    /// JoinGroup v4 and later require a broker-assigned member ID first.
    pub require_known_member_id: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JoinResult {
    pub error: Option<ResponseError>,
    pub generation_id: i32,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub leader: String,
    pub member_id: String,
    /// Filled in for the leader only: every member's ID and metadata.
    pub members: Vec<(String, Bytes)>,
}

impl JoinResult {
    fn error(error: ResponseError, member_id: &str) -> Self {
        JoinResult {
            error: Some(error),
            generation_id: -1,
            protocol_type: None,
            protocol_name: None,
            leader: String::new(),
            member_id: member_id.to_string(),
            members: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SyncResult {
    pub error: Option<ResponseError>,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub assignment: Bytes,
}

impl SyncResult {
    fn error(error: ResponseError) -> Self {
        SyncResult {
            error: Some(error),
            protocol_type: None,
            protocol_name: None,
            assignment: Bytes::new(),
        }
    }
}

/// A response that is either ready now or arrives when the rebalance completes.
pub enum Pending<T> {
    Ready(T),
    Wait(oneshot::Receiver<T>),
}

impl<T> Pending<T> {
    pub async fn wait(self, if_dropped: T) -> T {
        match self {
            Pending::Ready(v) => v,
            Pending::Wait(rx) => rx.await.unwrap_or(if_dropped),
        }
    }
}

struct Member {
    client_id: String,
    client_host: String,
    protocols: Vec<(String, Bytes)>,
    session_timeout: Duration,
    rebalance_timeout: Duration,
    last_heartbeat: Instant,
    join_waiter: Option<oneshot::Sender<JoinResult>>,
    sync_waiter: Option<oneshot::Sender<SyncResult>>,
    assignment: Bytes,
}

impl Member {
    fn metadata_for(&self, protocol: &str) -> Bytes {
        self.protocols
            .iter()
            .find(|(name, _)| name == protocol)
            .map(|(_, m)| m.clone())
            .unwrap_or_default()
    }
}

struct Group {
    state: State,
    generation: i32,
    protocol_type: Option<String>,
    protocol: Option<String>,
    leader: Option<String>,
    members: IndexMap<String, Member>,
    /// Member IDs handed out with MEMBER_ID_REQUIRED, and when they expire.
    pending: HashMap<String, Instant>,
    rebalance_deadline: Instant,
    /// The first rebalance of an empty group does not finish before this.
    initial_delay_until: Option<Instant>,
}

impl Group {
    fn new(now: Instant) -> Self {
        Group {
            state: State::Empty,
            generation: 0,
            protocol_type: None,
            protocol: None,
            leader: None,
            members: IndexMap::new(),
            pending: HashMap::new(),
            rebalance_deadline: now,
            initial_delay_until: None,
        }
    }

    /// Protocols every member supports.
    fn common_protocols(&self) -> HashSet<String> {
        let mut iter = self.members.values();
        let Some(first) = iter.next() else {
            return HashSet::new();
        };
        let mut common: HashSet<String> = first.protocols.iter().map(|(n, _)| n.clone()).collect();
        for m in iter {
            let names: HashSet<String> = m.protocols.iter().map(|(n, _)| n.clone()).collect();
            common.retain(|n| names.contains(n));
        }
        common
    }

    /// Choose the protocol that most members prefer among those all support.
    fn select_protocol(&self) -> Option<String> {
        let common = self.common_protocols();
        let mut votes: IndexMap<String, usize> = IndexMap::new();
        for m in self.members.values() {
            if let Some((name, _)) = m.protocols.iter().find(|(n, _)| common.contains(n)) {
                *votes.entry(name.clone()).or_default() += 1;
            }
        }
        votes.into_iter().max_by_key(|(_, v)| *v).map(|(n, _)| n)
    }

    fn supports(&self, protocol_type: &str, protocols: &[(String, Bytes)]) -> bool {
        if self.members.is_empty() {
            return !protocol_type.is_empty() && !protocols.is_empty();
        }
        if self.protocol_type.as_deref() != Some(protocol_type) {
            return false;
        }
        let common = self.common_protocols();
        protocols.iter().any(|(n, _)| common.contains(n))
    }

    fn prepare_rebalance(&mut self, now: Instant, initial_delay: Duration) {
        if self.state == State::CompletingRebalance {
            for m in self.members.values_mut() {
                if let Some(tx) = m.sync_waiter.take() {
                    let _ = tx.send(SyncResult::error(ResponseError::RebalanceInProgress));
                }
            }
        }
        let timeout = self
            .members
            .values()
            .map(|m| m.rebalance_timeout)
            .max()
            .unwrap_or_default();
        self.initial_delay_until =
            (self.state == State::Empty && !initial_delay.is_zero()).then(|| now + initial_delay.min(timeout));
        self.rebalance_deadline = now + timeout;
        self.state = State::PreparingRebalance;
    }

    /// Finish the join phase if every member has rejoined, or the deadline passed.
    fn try_complete_join(&mut self, now: Instant) {
        if self.state != State::PreparingRebalance {
            return;
        }
        let all_joined = self.pending.is_empty() && self.members.values().all(|m| m.join_waiter.is_some());
        let delayed = self.initial_delay_until.is_some_and(|t| now < t);
        let timed_out = now >= self.rebalance_deadline;
        if !(timed_out || (all_joined && !delayed)) {
            return;
        }
        // Members that did not rejoin in time are removed.
        self.members.retain(|_, m| m.join_waiter.is_some());
        self.pending.clear();
        self.initial_delay_until = None;
        self.generation += 1;
        if self.members.is_empty() {
            self.state = State::Empty;
            self.protocol = None;
            self.leader = None;
            return;
        }
        self.protocol = self.select_protocol();
        if !self.leader.as_ref().is_some_and(|l| self.members.contains_key(l)) {
            self.leader = self.members.keys().next().cloned();
        }
        self.state = State::CompletingRebalance;
        let protocol = self.protocol.clone().unwrap_or_default();
        let leader = self.leader.clone().unwrap_or_default();
        let all: Vec<(String, Bytes)> = self
            .members
            .iter()
            .map(|(id, m)| (id.clone(), m.metadata_for(&protocol)))
            .collect();
        for (id, m) in self.members.iter_mut() {
            m.last_heartbeat = now;
            m.assignment = Bytes::new();
            if let Some(tx) = m.join_waiter.take() {
                let _ = tx.send(JoinResult {
                    error: None,
                    generation_id: self.generation,
                    protocol_type: self.protocol_type.clone(),
                    protocol_name: Some(protocol.clone()),
                    leader: leader.clone(),
                    member_id: id.clone(),
                    members: if *id == leader { all.clone() } else { Vec::new() },
                });
            }
        }
    }

    fn remove_member(&mut self, id: &str, now: Instant, initial_delay: Duration) {
        if let Some(m) = self.members.shift_remove(id) {
            if let Some(tx) = m.join_waiter {
                let _ = tx.send(JoinResult::error(ResponseError::UnknownMemberId, id));
            }
            if let Some(tx) = m.sync_waiter {
                let _ = tx.send(SyncResult::error(ResponseError::UnknownMemberId));
            }
        }
        match self.state {
            State::Stable | State::CompletingRebalance => self.prepare_rebalance(now, initial_delay),
            _ => {}
        }
        self.try_complete_join(now);
    }
}

pub struct GroupCoordinator {
    config: GroupConfig,
    groups: Mutex<HashMap<String, Group>>,
    /// Groups dropped from `groups` because their last member went.
    emptied: Mutex<HashSet<String>>,
}

impl GroupCoordinator {
    pub fn new(config: GroupConfig) -> Self {
        GroupCoordinator {
            config,
            groups: Mutex::new(HashMap::new()),
            emptied: Mutex::new(HashSet::new()),
        }
    }

    pub fn join(&self, req: Join) -> Pending<JoinResult> {
        self.join_at(req, Instant::now())
    }

    fn join_at(&self, req: Join, now: Instant) -> Pending<JoinResult> {
        let fail = |e| Pending::Ready(JoinResult::error(e, &req.member_id));
        if req.group_id.is_empty() {
            return fail(ResponseError::InvalidGroupId);
        }
        if req.session_timeout < self.config.min_session_timeout
            || req.session_timeout > self.config.max_session_timeout
        {
            return fail(ResponseError::InvalidSessionTimeout);
        }
        let mut groups = self.groups.lock().unwrap();
        let group = groups.entry(req.group_id.clone()).or_insert_with(|| Group::new(now));
        if !group.supports(&req.protocol_type, &req.protocols) {
            return fail(ResponseError::InconsistentGroupProtocol);
        }
        let mut member_id = req.member_id.clone();
        if member_id.is_empty() {
            member_id = format!("{}-{}", req.client_id, uuid::Uuid::new_v4());
            if req.require_known_member_id {
                group.pending.insert(member_id.clone(), now + req.session_timeout);
                return Pending::Ready(JoinResult::error(ResponseError::MemberIdRequired, &member_id));
            }
        } else if !group.members.contains_key(&member_id) && !group.pending.contains_key(&member_id) {
            return fail(ResponseError::UnknownMemberId);
        }
        group.pending.remove(&member_id);

        let (tx, rx) = oneshot::channel();
        let existing = group.members.get(&member_id).map(|m| m.protocols == req.protocols);
        // A follower rejoining with unchanged metadata after the rebalance gets the current generation.
        if existing == Some(true)
            && matches!(group.state, State::Stable | State::CompletingRebalance)
            && group.leader.as_deref() != Some(member_id.as_str())
        {
            let m = group.members.get_mut(&member_id).unwrap();
            m.last_heartbeat = now;
            return Pending::Ready(JoinResult {
                error: None,
                generation_id: group.generation,
                protocol_type: group.protocol_type.clone(),
                protocol_name: group.protocol.clone(),
                leader: group.leader.clone().unwrap_or_default(),
                member_id,
                members: Vec::new(),
            });
        }
        let member = group.members.entry(member_id.clone()).or_insert_with(|| Member {
            client_id: req.client_id.clone(),
            client_host: req.client_host.clone(),
            protocols: Vec::new(),
            session_timeout: req.session_timeout,
            rebalance_timeout: req.rebalance_timeout,
            last_heartbeat: now,
            join_waiter: None,
            sync_waiter: None,
            assignment: Bytes::new(),
        });
        member.protocols = req.protocols;
        member.session_timeout = req.session_timeout;
        member.rebalance_timeout = req.rebalance_timeout;
        member.last_heartbeat = now;
        if let Some(old) = member.join_waiter.replace(tx) {
            let _ = old.send(JoinResult::error(ResponseError::RebalanceInProgress, &member_id));
        }
        if group.members.len() == 1 {
            group.protocol_type = Some(req.protocol_type);
        }
        if group.state != State::PreparingRebalance {
            group.prepare_rebalance(now, self.config.initial_rebalance_delay);
        }
        group.try_complete_join(now);
        Pending::Wait(rx)
    }

    pub fn sync(
        &self,
        group_id: &str,
        generation: i32,
        member_id: &str,
        assignments: Vec<(String, Bytes)>,
    ) -> Pending<SyncResult> {
        let mut groups = self.groups.lock().unwrap();
        let Some(group) = groups.get_mut(group_id) else {
            return Pending::Ready(SyncResult::error(ResponseError::UnknownMemberId));
        };
        if !group.members.contains_key(member_id) {
            return Pending::Ready(SyncResult::error(ResponseError::UnknownMemberId));
        }
        if generation != group.generation {
            return Pending::Ready(SyncResult::error(ResponseError::IllegalGeneration));
        }
        let done = |g: &Group, assignment: Bytes| SyncResult {
            error: None,
            protocol_type: g.protocol_type.clone(),
            protocol_name: g.protocol.clone(),
            assignment,
        };
        match group.state {
            State::Empty => Pending::Ready(SyncResult::error(ResponseError::UnknownMemberId)),
            State::PreparingRebalance => Pending::Ready(SyncResult::error(ResponseError::RebalanceInProgress)),
            State::Stable => Pending::Ready(done(group, group.members[member_id].assignment.clone())),
            State::CompletingRebalance => {
                let (tx, rx) = oneshot::channel();
                group.members.get_mut(member_id).unwrap().sync_waiter = Some(tx);
                if group.leader.as_deref() == Some(member_id) {
                    let mut given: HashMap<String, Bytes> = assignments.into_iter().collect();
                    let results: Vec<_> = group
                        .members
                        .keys()
                        .map(|id| (id.clone(), given.remove(id).unwrap_or_default()))
                        .collect();
                    group.state = State::Stable;
                    for (id, assignment) in results {
                        let result = done(group, assignment.clone());
                        let m = group.members.get_mut(&id).unwrap();
                        m.assignment = assignment;
                        if let Some(tx) = m.sync_waiter.take() {
                            let _ = tx.send(result);
                        }
                    }
                }
                Pending::Wait(rx)
            }
        }
    }

    pub fn heartbeat(&self, group_id: &str, generation: i32, member_id: &str) -> Option<ResponseError> {
        let mut groups = self.groups.lock().unwrap();
        let Some(group) = groups.get_mut(group_id) else {
            return Some(ResponseError::UnknownMemberId);
        };
        let state = group.state;
        let current = group.generation;
        let Some(member) = group.members.get_mut(member_id) else {
            return Some(ResponseError::UnknownMemberId);
        };
        if state == State::Empty {
            return Some(ResponseError::UnknownMemberId);
        }
        if generation != current {
            return Some(ResponseError::IllegalGeneration);
        }
        member.last_heartbeat = Instant::now();
        match state {
            State::PreparingRebalance => Some(ResponseError::RebalanceInProgress),
            _ => None,
        }
    }

    /// Remove members that are leaving. Returns an error per member.
    pub fn leave(&self, group_id: &str, member_ids: &[String]) -> Vec<Option<ResponseError>> {
        let now = Instant::now();
        let mut groups = self.groups.lock().unwrap();
        let Some(group) = groups.get_mut(group_id) else {
            return member_ids
                .iter()
                .map(|_| Some(ResponseError::UnknownMemberId))
                .collect();
        };
        member_ids
            .iter()
            .map(|id| {
                if group.pending.remove(id).is_some() {
                    group.try_complete_join(now);
                    return None;
                }
                if !group.members.contains_key(id) {
                    return Some(ResponseError::UnknownMemberId);
                }
                group.remove_member(id, now, self.config.initial_rebalance_delay);
                None
            })
            .collect()
    }

    /// Check that a member may commit offsets for a group, following Kafka's rules.
    pub fn validate_commit(&self, group_id: &str, member_id: &str, generation: i32) -> Option<ResponseError> {
        let groups = self.groups.lock().unwrap();
        let Some(group) = groups.get(group_id) else {
            // Commits from consumers that assign partitions themselves.
            return if generation < 0 {
                None
            } else {
                Some(ResponseError::IllegalGeneration)
            };
        };
        if generation < 0 && group.state == State::Empty {
            return None;
        }
        if group.state == State::CompletingRebalance {
            return Some(ResponseError::RebalanceInProgress);
        }
        if !group.members.contains_key(member_id) {
            return Some(ResponseError::UnknownMemberId);
        }
        if generation != group.generation {
            return Some(ResponseError::IllegalGeneration);
        }
        None
    }

    /// Check who may commit a group's offsets inside a transaction. Unlike
    /// `validate_commit`, a request that names no member is accepted whatever the
    /// group is doing, and a rebalance is never a reason to refuse: clients would
    /// treat that as fatal.
    pub fn validate_txn_commit(&self, group_id: &str, member_id: &str, generation: i32) -> Option<ResponseError> {
        if member_id.is_empty() && generation < 0 {
            return None;
        }
        let groups = self.groups.lock().unwrap();
        let Some(group) = groups.get(group_id) else {
            return if self.emptied.lock().unwrap().contains(group_id) {
                Some(ResponseError::UnknownMemberId)
            } else if generation < 0 {
                None
            } else {
                Some(ResponseError::IllegalGeneration)
            };
        };
        if !group.members.contains_key(member_id) {
            Some(ResponseError::UnknownMemberId)
        } else if generation != group.generation {
            Some(ResponseError::IllegalGeneration)
        } else {
            None
        }
    }

    /// Expire members whose sessions lapsed and finish rebalances that timed out.
    pub fn tick(&self) {
        self.tick_at(Instant::now())
    }

    fn tick_at(&self, now: Instant) {
        let delay = self.config.initial_rebalance_delay;
        let mut groups = self.groups.lock().unwrap();
        for (name, group) in groups.iter_mut() {
            group.pending.retain(|_, expires| now < *expires);
            let expired: Vec<String> = group
                .members
                .iter()
                .filter(|(_, m)| {
                    m.join_waiter.is_none() && m.sync_waiter.is_none() && now - m.last_heartbeat > m.session_timeout
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in expired {
                tracing::info!(group = %name, member = %id, "member session expired");
                group.remove_member(&id, now, delay);
            }
            group.try_complete_join(now);
        }
        groups.retain(|name, g| {
            let keep = g.state != State::Empty || !g.pending.is_empty();
            // A generation means it once had members.
            if !keep && g.generation > 0 {
                self.emptied.lock().unwrap().insert(name.clone());
            }
            keep
        });
    }

    /// A description of a group for DescribeGroups.
    pub fn describe(&self, group_id: &str) -> Option<GroupDescription> {
        let groups = self.groups.lock().unwrap();
        let g = groups.get(group_id)?;
        let protocol = g.protocol.clone().unwrap_or_default();
        Some(GroupDescription {
            state: g.state,
            protocol_type: g.protocol_type.clone().unwrap_or_default(),
            protocol: protocol.clone(),
            members: g
                .members
                .iter()
                .map(|(id, m)| MemberDescription {
                    member_id: id.clone(),
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    metadata: m.metadata_for(&protocol),
                    assignment: m.assignment.clone(),
                })
                .collect(),
        })
    }

    pub fn list(&self) -> Vec<(String, String, State)> {
        let groups = self.groups.lock().unwrap();
        groups
            .iter()
            .map(|(id, g)| (id.clone(), g.protocol_type.clone().unwrap_or_default(), g.state))
            .collect()
    }
}

pub struct GroupDescription {
    pub state: State,
    pub protocol_type: String,
    pub protocol: String,
    pub members: Vec<MemberDescription>,
}

pub struct MemberDescription {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub metadata: Bytes,
    pub assignment: Bytes,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coordinator() -> GroupCoordinator {
        GroupCoordinator::new(GroupConfig {
            initial_rebalance_delay: Duration::ZERO,
            ..GroupConfig::default()
        })
    }

    fn join(member_id: &str) -> Join {
        Join {
            group_id: "g".into(),
            member_id: member_id.into(),
            client_id: "c".into(),
            client_host: "/127.0.0.1".into(),
            session_timeout: Duration::from_secs(10),
            rebalance_timeout: Duration::from_secs(30),
            protocol_type: "consumer".into(),
            protocols: vec![("range".into(), Bytes::from_static(b"m"))],
            require_known_member_id: true,
        }
    }

    fn ready<T>(p: Pending<T>) -> T {
        match p {
            Pending::Ready(v) => v,
            Pending::Wait(mut rx) => rx.try_recv().expect("response should be ready"),
        }
    }

    fn known_member(c: &GroupCoordinator) -> String {
        let r = ready(c.join(join("")));
        assert_eq!(r.error, Some(ResponseError::MemberIdRequired));
        r.member_id
    }

    #[test]
    fn single_member_joins_syncs_and_heartbeats() {
        let c = coordinator();
        let id = known_member(&c);
        let joined = ready(c.join(join(&id)));
        assert_eq!(joined.error, None);
        assert_eq!(joined.generation_id, 1);
        assert_eq!(joined.leader, id);
        assert_eq!(joined.members.len(), 1);
        let synced = ready(c.sync("g", 1, &id, vec![(id.clone(), Bytes::from_static(b"a"))]));
        assert_eq!(synced.assignment, Bytes::from_static(b"a"));
        assert_eq!(c.heartbeat("g", 1, &id), None);
        assert_eq!(c.heartbeat("g", 0, &id), Some(ResponseError::IllegalGeneration));
        assert_eq!(c.validate_commit("g", &id, 1), None);
        assert_eq!(c.validate_commit("g", "other", 1), Some(ResponseError::UnknownMemberId));
    }

    #[test]
    fn second_member_triggers_rebalance_for_the_first() {
        let c = coordinator();
        let a = known_member(&c);
        ready(c.join(join(&a)));
        ready(c.sync("g", 1, &a, vec![]));
        let b = known_member(&c);
        let Pending::Wait(mut b_join) = c.join(join(&b)) else {
            panic!("b should wait")
        };
        assert_eq!(c.heartbeat("g", 1, &a), Some(ResponseError::RebalanceInProgress));
        assert!(b_join.try_recv().is_err());
        // a rejoins; the rebalance completes for both.
        let a_join = ready(c.join(join(&a)));
        let b_join = b_join.try_recv().unwrap();
        assert_eq!(a_join.generation_id, 2);
        assert_eq!(b_join.generation_id, 2);
        assert_eq!(a_join.leader, a);
        assert_eq!(a_join.members.len(), 2);
        assert!(b_join.members.is_empty());
        // The follower syncs first and waits for the leader's assignment.
        let Pending::Wait(mut b_sync) = c.sync("g", 2, &b, vec![]) else {
            panic!("follower should wait")
        };
        ready(c.sync("g", 2, &a, vec![(b.clone(), Bytes::from_static(b"p1"))]));
        assert_eq!(b_sync.try_recv().unwrap().assignment, Bytes::from_static(b"p1"));
    }

    #[test]
    fn expired_member_is_removed_and_group_rebalances() {
        let c = coordinator();
        let a = known_member(&c);
        ready(c.join(join(&a)));
        ready(c.sync("g", 1, &a, vec![]));
        c.tick_at(Instant::now() + Duration::from_secs(11));
        assert_eq!(c.heartbeat("g", 1, &a), Some(ResponseError::UnknownMemberId));
        // A group with no members accepts commits from consumers that assign partitions themselves.
        assert_eq!(c.validate_commit("g", "", -1), None);
    }

    #[test]
    fn leaving_member_triggers_rebalance() {
        let c = coordinator();
        let a = known_member(&c);
        ready(c.join(join(&a)));
        let b = known_member(&c);
        let Pending::Wait(_b_join) = c.join(join(&b)) else {
            panic!()
        };
        ready(c.join(join(&a)));
        assert_eq!(c.leave("g", std::slice::from_ref(&b)), vec![None]);
        assert_eq!(c.heartbeat("g", 2, &a), Some(ResponseError::RebalanceInProgress));
        let rejoined = ready(c.join(join(&a)));
        assert_eq!(rejoined.generation_id, 3);
        assert_eq!(rejoined.members.len(), 1);
    }

    #[test]
    fn a_member_that_was_removed_may_not_commit_offsets_in_a_transaction() {
        let c = coordinator();
        let a = known_member(&c);
        ready(c.join(join(&a)));
        assert_eq!(c.validate_txn_commit("g", &a, 1), None);
        assert_eq!(
            c.validate_txn_commit("g", &a, 0),
            Some(ResponseError::IllegalGeneration)
        );
        // Its session expires, and the group with no members is dropped.
        c.tick_at(Instant::now() + Duration::from_secs(11));
        assert!(c.list().is_empty());
        assert_eq!(c.validate_txn_commit("g", &a, 1), Some(ResponseError::UnknownMemberId));
        assert_eq!(c.validate_txn_commit("g", "", -1), None);
    }

    #[test]
    fn rejects_bad_requests() {
        let c = coordinator();
        assert_eq!(ready(c.join(join("ghost"))).error, Some(ResponseError::UnknownMemberId));
        let mut short = join("");
        short.session_timeout = Duration::from_millis(10);
        assert_eq!(ready(c.join(short)).error, Some(ResponseError::InvalidSessionTimeout));
        let a = known_member(&c);
        ready(c.join(join(&a)));
        let b = known_member(&c);
        let mut other = join(&b);
        other.protocols = vec![("roundrobin".into(), Bytes::new())];
        assert_eq!(
            ready(c.join(other)).error,
            Some(ResponseError::InconsistentGroupProtocol)
        );
    }
}
