//! The transaction coordinator: who may use each transactional ID, which partitions
//! are in its transaction, and whether the decision is commit or abort. Each change
//! is a line in `transactions.journal`, synced before it counts.
//!
//! Each ID has its own lock, held for a whole request. Order: the ID's lock, then the
//! journal or a partition log. The map of locks is never held while waiting for one.

use crate::journal::MapJournal;
use crate::log::AppendError;
use crate::offsets::{Commit, OffsetStore};
use crate::producer::ProducerIdAllocator;
use crate::topics::{Partition, TopicRegistry};
use anyhow::{Result, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// The highest epoch a client is given. The one above it is kept for locking a
/// producer out.
const MAX_CLIENT_EPOCH: i16 = i16::MAX - 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Producer {
    pub id: i64,
    pub epoch: i16,
}

/// A partition, by the ID of its topic: a topic created again under the same name is
/// a different one.
pub type TopicPartition = (Uuid, i32);

/// Why a request is refused. Each is one of Kafka's errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionError {
    ConcurrentTransactions,
    CoordinatorNotAvailable,
    ProducerFenced,
    InvalidProducerIdMapping,
    InvalidTxnState,
    InvalidTransactionTimeout,
}

use TransactionError::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum State {
    Empty,
    Ongoing,
    PrepareCommit,
    PrepareAbort,
    CompleteCommit,
    CompleteAbort,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    producer: Producer,
    /// What the last InitProducerId named, until something else happens. A request
    /// that names it again lost the answer.
    named: Option<Producer>,
    timeout_ms: i32,
    state: State,
    /// When the transaction started.
    started_ms: i64,
    changed_ms: i64,
    partitions: BTreeSet<TopicPartition>,
    /// The consumer groups the transaction may commit offsets for. This and `offsets`
    /// are missing from records written before transactions had them, which had none.
    #[serde(default)]
    groups: BTreeSet<String>,
    /// Offsets that wait for the decision to commit.
    #[serde(default)]
    offsets: Vec<WaitingOffset>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct WaitingOffset {
    group: String,
    commit: Commit,
}

/// Kafka's state names. Transactions here are never in the last two.
const STATE_NAMES: [&str; 8] = [
    "Empty",
    "Ongoing",
    "PrepareCommit",
    "PrepareAbort",
    "CompleteCommit",
    "CompleteAbort",
    "PrepareEpochFence",
    "Dead",
];

impl State {
    pub fn name(self) -> &'static str {
        STATE_NAMES[self as usize]
    }
}

impl Record {
    /// When the transaction started, as it is reported: one that has not is -1.
    fn reported_start(&self) -> i64 {
        if self.state == State::Empty {
            -1
        } else {
            self.started_ms
        }
    }
}

/// What ListTransactions filters on. An empty list, a negative duration and no pattern
/// each filter nothing.
#[derive(Debug, Default)]
pub struct Filters {
    pub states: Vec<String>,
    pub producer_ids: Vec<i64>,
    pub running_ms: i64,
    pub pattern: Option<Regex>,
}

#[derive(Debug)]
pub struct Listing {
    /// The states asked for that are none, each once.
    pub unknown_states: Vec<String>,
    pub transactions: Vec<(String, i64, State)>,
}

#[derive(Debug)]
pub struct Description {
    pub producer: Producer,
    pub state: State,
    pub timeout_ms: i32,
    pub started_ms: i64,
    pub partitions: BTreeSet<TopicPartition>,
}

/// The places between two writes where a crash leaves something different on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Initialised,
    Added,
    /// A commit or abort has arrived and nothing is stored yet.
    Ending,
    Decided,
    MarkerWritten,
    Marked,
    /// The markers are written, and there are offsets to write.
    WritingOffsets,
    OffsetsWritten,
    Completed,
}

/// Does nothing. Tests stop the broker here, as a crash would.
#[cfg(not(test))]
fn crash_point(_: Step) {}
#[cfg(test)]
use tests::crash_point;

pub struct Transactions {
    ids: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    journal: Mutex<MapJournal<Record>>,
    /// Offsets whose sender is being checked, by transactional ID: a group and its
    /// partitions. They wait like the ones in a record, but are not stored yet.
    checking: Mutex<HashMap<String, (String, Vec<TopicPartition>)>>,
    max_timeout_ms: i32,
    expiration_ms: i64,
}

impl Transactions {
    /// Replay the journal, register the open transactions with their partitions and
    /// finish the decided ones. Fails if a partition holds an open transaction that
    /// the journal does not know.
    pub fn open(
        data_dir: &Path,
        topics: &TopicRegistry,
        offsets: &OffsetStore,
        max_timeout_ms: i32,
        expiration_ms: i64,
        now: i64,
    ) -> Result<Self> {
        let journal = MapJournal::<Record>::open(data_dir.join("transactions.journal"), "transactions journal")?;
        let ids = journal.live().keys().map(|id| (id.clone(), Arc::default())).collect();
        let this = Transactions {
            ids: Mutex::new(ids),
            journal: Mutex::new(journal),
            checking: Mutex::default(),
            max_timeout_ms,
            expiration_ms,
        };
        this.recover(topics, offsets, now)?;
        Ok(this)
    }

    fn recover(&self, topics: &TopicRegistry, offsets: &OffsetStore, now: i64) -> Result<()> {
        let records = self.journal.lock().unwrap().live().clone();
        for waiting in records.values().flat_map(|r| &r.offsets) {
            offsets.seen_stamp(waiting.commit.value.commit_timestamp);
        }
        let open: HashMap<i64, &BTreeSet<TopicPartition>> = records
            .values()
            .filter(|r| matches!(r.state, State::Ongoing | State::PrepareCommit | State::PrepareAbort))
            .map(|r| (r.producer.id, &r.partitions))
            .collect();
        for topic in topics.all() {
            for (n, partition) in topic.partitions.iter().enumerate() {
                for producer in partition.log.lock().unwrap().open_transactions() {
                    if !open.get(&producer).is_some_and(|p| p.contains(&(topic.id, n as i32))) {
                        bail!(
                            "partition {}-{n} holds an open transaction of producer {producer} that \
                             transactions.journal does not know: the journal was removed or damaged",
                            topic.name
                        );
                    }
                }
            }
        }
        for (id, record) in records {
            match record.state {
                State::Ongoing => register(topics, record.producer, &record.partitions),
                State::PrepareCommit | State::PrepareAbort => {
                    // A failure is logged and reported by the probe; the next start tries again.
                    let _ = self.finish(&id, record, topics, offsets, now);
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Give the producer that now owns `id` its producer ID and epoch, which locks
    /// out the one before. `named` is what the request says it had.
    #[allow(clippy::too_many_arguments)]
    pub fn init_producer_id(
        &self,
        id: &str,
        timeout_ms: i32,
        named: Option<Producer>,
        producer_ids: &ProducerIdAllocator,
        topics: &TopicRegistry,
        offsets: &OffsetStore,
        now: i64,
    ) -> Result<Producer, TransactionError> {
        self.locked(id, || {
            self.check_available()?;
            if timeout_ms <= 0 || timeout_ms > self.max_timeout_ms {
                return Err(InvalidTransactionTimeout);
            }
            let allocate = || {
                let id = producer_ids.allocate().map_err(|e| {
                    tracing::error!("producer ID allocation failed: {e:#}");
                    CoordinatorNotAvailable
                })?;
                Ok(Producer { id, epoch: 0 })
            };
            let Some(mut record) = self.record(id) else {
                let record = Record {
                    producer: allocate()?,
                    named,
                    timeout_ms,
                    state: State::Empty,
                    started_ms: now,
                    changed_ms: now,
                    partitions: BTreeSet::new(),
                    groups: BTreeSet::new(),
                    offsets: Vec::new(),
                };
                let producer = record.producer;
                self.save(id, record)?;
                crash_point(Step::Initialised);
                return Ok(producer);
            };
            let mut answer_lost = false;
            if named.is_some_and(|n| n != record.producer) {
                if named != record.named {
                    return Err(ProducerFenced);
                }
                answer_lost = true;
            }
            if matches!(record.state, State::PrepareCommit | State::PrepareAbort) {
                return Err(ConcurrentTransactions);
            }
            // A repeat of a request that is already stored.
            if answer_lost && record.state == State::Empty {
                return Ok(record.producer);
            }
            // A request whose answer was lost was raised the first time.
            let mut raise = !answer_lost;
            if record.state == State::Ongoing {
                // One line raises the epoch and decides to abort.
                record.producer.epoch += 1;
                record.named = named;
                record.timeout_ms = timeout_ms;
                record = self.decide(id, record, false, now)?;
                record = self.finish(id, record, topics, offsets, now)?;
                raise = false;
            }
            if record.producer.epoch > MAX_CLIENT_EPOCH || (raise && record.producer.epoch == MAX_CLIENT_EPOCH) {
                record.producer = allocate()?;
            } else if raise {
                record.producer.epoch += 1;
            }
            record.named = named;
            record.timeout_ms = timeout_ms;
            record.state = State::Empty;
            record.changed_ms = now;
            let producer = record.producer;
            self.save(id, record)?;
            crash_point(Step::Initialised);
            Ok(producer)
        })
    }

    /// Add partitions to the transaction, which starts it if none is open.
    pub fn add_partitions(
        &self,
        id: &str,
        producer: Producer,
        partitions: &[TopicPartition],
        topics: &TopicRegistry,
        now: i64,
    ) -> Result<(), TransactionError> {
        self.locked(id, || {
            self.check_available()?;
            let mut record = self.owned(id, producer)?;
            if matches!(record.state, State::PrepareCommit | State::PrepareAbort) {
                return Err(ConcurrentTransactions);
            }
            let added: BTreeSet<TopicPartition> = partitions
                .iter()
                .filter(|p| !record.partitions.contains(p))
                .copied()
                .collect();
            if added.is_empty() {
                return Ok(());
            }
            if record.state != State::Ongoing {
                record.state = State::Ongoing;
                record.started_ms = now;
            }
            record.partitions.extend(&added);
            record.named = None;
            record.changed_ms = now;
            self.save(id, record)?;
            crash_point(Step::Added);
            register(topics, producer, &added);
            Ok(())
        })
    }

    /// Let the transaction commit offsets for a consumer group, which starts it if
    /// none is open.
    pub fn add_group(&self, id: &str, producer: Producer, group: &str, now: i64) -> Result<(), TransactionError> {
        self.locked(id, || {
            self.check_available()?;
            let mut record = self.owned(id, producer)?;
            if matches!(record.state, State::PrepareCommit | State::PrepareAbort) {
                return Err(ConcurrentTransactions);
            }
            if !record.groups.insert(group.to_string()) {
                return Ok(());
            }
            if record.state != State::Ongoing {
                record.state = State::Ongoing;
                record.started_ms = now;
            }
            record.named = None;
            record.changed_ms = now;
            self.save(id, record)?;
            crash_point(Step::Added);
            Ok(())
        })
    }

    /// Keep a group's offsets with the transaction until it commits. `allowed` says
    /// whether the sender may commit for the group.
    pub fn commit_offsets<E>(
        &self,
        id: &str,
        producer: Producer,
        group: &str,
        commits: Vec<Commit>,
        offsets: &OffsetStore,
        allowed: impl FnOnce() -> Result<(), E>,
    ) -> Result<Result<(), E>, TransactionError> {
        self.locked(id, || {
            self.check_available()?;
            let before = self.owned(id, producer)?;
            // A group is kept only while the transaction is open.
            if before.state != State::Ongoing || !before.groups.contains(group) {
                return Err(InvalidTxnState);
            }
            let mut record = before;
            let stamp = offsets.stamp();
            let partitions: Vec<TopicPartition> = commits.iter().map(|c| (c.topic_id, c.partition)).collect();
            for mut commit in commits {
                commit.value.commit_timestamp = stamp;
                record.offsets.retain(|w| {
                    (w.group.as_str(), w.commit.topic_id, w.commit.partition)
                        != (group, commit.topic_id, commit.partition)
                });
                record.offsets.push(WaitingOffset {
                    group: group.to_string(),
                    commit,
                });
            }
            // Asked while OffsetFetch already sees the offsets waiting: a member that takes
            // over the partitions either sees them, or took over before this and the sender
            // is refused. Nothing of a refused request is ever stored.
            self.checking
                .lock()
                .unwrap()
                .insert(id.to_string(), (group.to_string(), partitions));
            let allowed = allowed();
            let stored = match allowed {
                Ok(()) => self.save(id, record),
                Err(_) => Ok(()),
            };
            self.checking.lock().unwrap().remove(id);
            stored?;
            Ok(allowed)
        })
    }

    /// The partitions of a group that have an offset waiting for a commit.
    pub fn waiting_offsets(&self, group: &str) -> HashSet<TopicPartition> {
        // Before the journal: an offset leaves `checking` only once the journal has it.
        let mut waiting: HashSet<TopicPartition> = self
            .checking
            .lock()
            .unwrap()
            .values()
            .filter(|(g, _)| g == group)
            .flat_map(|(_, partitions)| partitions.iter().copied())
            .collect();
        let journal = self.journal.lock().unwrap();
        waiting.extend(
            journal
                .live()
                .values()
                .flat_map(|r| &r.offsets)
                .filter(|w| w.group == group)
                .map(|w| (w.commit.topic_id, w.commit.partition)),
        );
        waiting
    }

    /// Commit or abort. When this returns `Ok`, every partition has its marker.
    pub fn end_transaction(
        &self,
        id: &str,
        producer: Producer,
        commit: bool,
        topics: &TopicRegistry,
        offsets: &OffsetStore,
        now: i64,
    ) -> Result<(), TransactionError> {
        self.locked(id, || self.end(id, producer, commit, topics, offsets, now))
    }

    /// The caller holds the lock of `id`.
    fn end(
        &self,
        id: &str,
        producer: Producer,
        commit: bool,
        topics: &TopicRegistry,
        offsets: &OffsetStore,
        now: i64,
    ) -> Result<(), TransactionError> {
        self.check_available()?;
        let record = self.owned(id, producer)?;
        crash_point(Step::Ending);
        match (record.state, commit) {
            (State::Ongoing, _) => {
                let record = self.decide(id, record, commit, now)?;
                self.finish(id, record, topics, offsets, now)?;
                Ok(())
            }
            (State::PrepareCommit, true) | (State::PrepareAbort, false) => Err(ConcurrentTransactions),
            (State::CompleteCommit, true) | (State::CompleteAbort, false) => Ok(()),
            _ => Err(InvalidTxnState),
        }
    }

    // Looking inside. Neither takes an ID's lock, which a slow or failing request holds:
    // the journal's records are the transactions as they are.

    /// The transactional IDs that pass every filter.
    pub fn list(&self, filters: &Filters, now: i64) -> Result<Listing, TransactionError> {
        self.check_available()?;
        let mut unknown_states: Vec<String> = Vec::new();
        for state in &filters.states {
            if !STATE_NAMES.contains(&state.as_str()) && !unknown_states.contains(state) {
                unknown_states.push(state.clone());
            }
        }
        let mut transactions: Vec<(String, i64, State)> = self
            .journal
            .lock()
            .unwrap()
            .live()
            .iter()
            .filter(|(_, r)| {
                (filters.states.is_empty() || filters.states.iter().any(|s| s == r.state.name()))
                    && (filters.producer_ids.is_empty() || filters.producer_ids.contains(&r.producer.id))
                    && (filters.running_ms < 0 || now.saturating_sub(r.reported_start()) > filters.running_ms)
            })
            .map(|(id, r)| (id.clone(), r.producer.id, r.state))
            .collect();
        // Matched with the journal free for the requests that change it.
        if let Some(pattern) = &filters.pattern {
            transactions.retain(|(id, ..)| pattern.is_match(id));
        }
        Ok(Listing {
            unknown_states,
            transactions,
        })
    }

    /// What is known of `id`, or `None` if there is no such ID.
    pub fn describe(&self, id: &str) -> Result<Option<Description>, TransactionError> {
        self.check_available()?;
        Ok(self.record(id).map(|r| Description {
            producer: r.producer,
            state: r.state,
            timeout_ms: r.timeout_ms,
            started_ms: r.reported_start(),
            partitions: r.partitions,
        }))
    }

    /// Abort transactions past their timeout and forget IDs unused for too long.
    pub fn check(&self, topics: &TopicRegistry, offsets: &OffsetStore, now: i64) {
        let ids: Vec<String> = self.journal.lock().unwrap().live().keys().cloned().collect();
        for id in ids {
            self.locked(&id, || self.check_id(&id, topics, offsets, now));
        }
    }

    /// The caller holds the lock of `id`.
    fn check_id(&self, id: &str, topics: &TopicRegistry, offsets: &OffsetStore, now: i64) {
        if self.check_available().is_err() {
            return;
        }
        let Some(mut record) = self.record(id) else {
            return;
        };
        match record.state {
            State::Ongoing if now - record.started_ms > i64::from(record.timeout_ms) => {
                tracing::info!(transactional_id = id, "aborting a transaction past its timeout");
                // The higher epoch locks the late producer out.
                record.producer.epoch += 1;
                // Failures are logged where they happen.
                let _ = self
                    .decide(id, record, false, now)
                    .and_then(|record| self.finish(id, record, topics, offsets, now));
            }
            State::Empty | State::CompleteCommit | State::CompleteAbort
                if now - record.changed_ms > self.expiration_ms =>
            {
                // `locked` then takes the ID out of the map. A failure is logged.
                let _ = self.write(id, None);
            }
            _ => {}
        }
    }

    /// Run `request` with the lock of `id` held.
    fn locked<T>(&self, id: &str, request: impl FnOnce() -> T) -> T {
        loop {
            let lock = self.ids.lock().unwrap().entry(id.to_string()).or_default().clone();
            let _guard = lock.lock().unwrap();
            // The ID may have been forgotten while this request waited.
            if self
                .ids
                .lock()
                .unwrap()
                .get(id)
                .is_some_and(|now| Arc::ptr_eq(now, &lock))
            {
                let answer = request();
                if self.record(id).is_none() {
                    self.ids.lock().unwrap().remove(id);
                }
                return answer;
            }
        }
    }

    /// After a failed write the journal on disk is unknown, so nothing is answered
    /// until a restart has read it.
    fn check_available(&self) -> Result<(), TransactionError> {
        match self.write_error() {
            Some(_) => Err(CoordinatorNotAvailable),
            None => Ok(()),
        }
    }

    fn record(&self, id: &str) -> Option<Record> {
        self.journal.lock().unwrap().live().get(id).cloned()
    }

    /// The record of `id`, if `producer` is the one that may use it.
    fn owned(&self, id: &str, producer: Producer) -> Result<Record, TransactionError> {
        let record = self.record(id).ok_or(InvalidProducerIdMapping)?;
        if record.producer.id != producer.id {
            Err(InvalidProducerIdMapping)
        } else if record.producer.epoch != producer.epoch || producer.epoch > MAX_CLIENT_EPOCH {
            Err(ProducerFenced)
        } else {
            Ok(record)
        }
    }

    fn save(&self, id: &str, record: Record) -> Result<(), TransactionError> {
        self.write(id, Some(record))
    }

    fn write(&self, id: &str, record: Option<Record>) -> Result<(), TransactionError> {
        self.journal.lock().unwrap().put(id, record).map_err(|e| {
            tracing::error!(transactional_id = id, "transaction not stored: {e:#}");
            CoordinatorNotAvailable
        })
    }

    /// Store the decision. From here it cannot change.
    fn decide(&self, id: &str, mut record: Record, commit: bool, now: i64) -> Result<Record, TransactionError> {
        record.state = if commit {
            State::PrepareCommit
        } else {
            record.offsets.clear();
            State::PrepareAbort
        };
        record.changed_ms = now;
        self.save(id, record.clone())?;
        crash_point(Step::Decided);
        Ok(record)
    }

    /// Write the markers of a decided transaction, then the offsets it committed, then
    /// store that it is complete.
    fn finish(
        &self,
        id: &str,
        mut record: Record,
        topics: &TopicRegistry,
        offsets: &OffsetStore,
        now: i64,
    ) -> Result<Record, TransactionError> {
        let commit = record.state == State::PrepareCommit;
        let mut failed = false;
        for &partition in &record.partitions {
            let Some(log) = find(topics, partition) else {
                continue;
            };
            match log.write_marker(record.producer.id, record.producer.epoch, commit) {
                // A closed log belongs to a topic that is being deleted.
                Ok(_) | Err(AppendError::Closed) => {}
                Err(e) => {
                    tracing::error!(transactional_id = id, "marker not written: {e:?}");
                    failed = true;
                }
            }
            crash_point(Step::MarkerWritten);
        }
        if failed {
            return Err(ConcurrentTransactions);
        }
        crash_point(Step::Marked);
        if !record.offsets.is_empty() {
            crash_point(Step::WritingOffsets);
            let waiting = record.offsets.iter().map(|w| (w.group.clone(), w.commit.clone()));
            if let Err(e) = offsets.commit_accepted(waiting, |name| topics.id(name)) {
                // As for a marker: the decision stands, and a restart finishes it.
                tracing::error!(transactional_id = id, "offsets not written: {e:#}");
                return Err(ConcurrentTransactions);
            }
            crash_point(Step::OffsetsWritten);
        }
        record.state = if commit {
            State::CompleteCommit
        } else {
            State::CompleteAbort
        };
        record.partitions.clear();
        record.groups.clear();
        record.offsets.clear();
        record.changed_ms = now;
        self.save(id, record.clone())?;
        crash_point(Step::Completed);
        Ok(record)
    }

    /// The I/O error that stopped the journal from accepting changes, if there was one.
    pub fn write_error(&self) -> Option<String> {
        self.journal.lock().unwrap().journal.write_error()
    }
}

/// The partition, unless its topic was deleted.
fn find(topics: &TopicRegistry, (topic, partition): TopicPartition) -> Option<Arc<Partition>> {
    let topic = topics.get_by_id(topic)?;
    topic.partitions.get(usize::try_from(partition).ok()?).cloned()
}

/// Let the producer write transactionally to these partitions.
fn register(topics: &TopicRegistry, producer: Producer, partitions: &BTreeSet<TopicPartition>) {
    for &partition in partitions {
        if let Some(partition) = find(topics, partition) {
            partition
                .log
                .lock()
                .unwrap()
                .register_producer(producer.id, producer.epoch);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{self, test_support::batch, test_support::transactional};
    use crate::log::{Appended, now_ms};
    use crate::offsets::CommittedOffset;
    use crate::wire::{Client, Filters, NO_PID, Pid, error_name, record_batch};
    use crate::{Broker, BrokerConfig};
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::fs::File;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::mpsc;
    use std::time::Duration;

    thread_local!(static CRASH_AT: Cell<Option<Step>> = const { Cell::new(None) });

    pub(super) fn crash_point(at: Step) {
        crate::kill_test::reached(&format!("{at:?}"));
        if CRASH_AT.get() == Some(at) {
            CRASH_AT.set(None);
            panic!("stopped at {at:?}");
        }
    }

    const MINUTE: i32 = 60_000;

    fn config(dir: &Path) -> BrokerConfig {
        BrokerConfig::new(dir.to_path_buf(), vec!["127.0.0.1:0".parse().unwrap()])
    }

    /// A broker on a data directory that tests can stop and open again.
    struct Fixture {
        broker: Option<Broker>,
        dir: tempfile::TempDir,
    }

    impl std::ops::Deref for Fixture {
        type Target = Broker;
        fn deref(&self) -> &Broker {
            self.broker.as_ref().unwrap()
        }
    }

    /// A broker with a topic `t` of two partitions.
    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let broker = Broker::open(config(dir.path())).unwrap();
        broker.topics.create("t", 2, BTreeMap::new()).unwrap().unwrap();
        Fixture {
            broker: Some(broker),
            dir,
        }
    }

    impl Fixture {
        fn reopen(&mut self) {
            self.broker = None;
            self.broker = Some(Broker::open(config(self.dir.path())).unwrap());
        }

        /// Run `request` until it reaches `at`, stop there as a crash would, and restart.
        fn crash<T>(&mut self, at: Step, request: impl FnOnce(&Fixture) -> T) {
            CRASH_AT.set(Some(at));
            let stopped = catch_unwind(AssertUnwindSafe(|| {
                request(self);
            }));
            assert!(stopped.is_err(), "the request never reached {at:?}");
            self.reopen();
        }

        fn partition(&self, n: i32) -> Arc<Partition> {
            self.topics.partition("t", n).unwrap()
        }

        /// Partition `n` of topic `t` as it is now.
        fn tp(&self, n: i32) -> TopicPartition {
            (self.topics.id("t").unwrap(), n)
        }

        fn init(&self, id: &str, named: Option<Producer>) -> Result<Producer, TransactionError> {
            self.transactions.init_producer_id(
                id,
                MINUTE,
                named,
                &self.producer_ids,
                &self.topics,
                &self.offsets,
                now_ms(),
            )
        }

        fn add(&self, id: &str, producer: Producer, partitions: &[i32]) -> Result<(), TransactionError> {
            let partitions: Vec<_> = partitions.iter().map(|n| self.tp(*n)).collect();
            self.transactions
                .add_partitions(id, producer, &partitions, &self.topics, now_ms())
        }

        fn end(&self, id: &str, producer: Producer, commit: bool) -> Result<(), TransactionError> {
            self.transactions
                .end_transaction(id, producer, commit, &self.topics, &self.offsets, now_ms())
        }

        fn check_later(&self, ms: i64) {
            self.transactions.check(&self.topics, &self.offsets, now_ms() + ms);
        }

        /// Write one transactional record to partition `n`.
        fn write(&self, n: i32, producer: Producer, sequence: i32) -> Result<Appended, AppendError> {
            let records = transactional(batch(1, 1_000, producer.id, producer.epoch, sequence));
            let batches = batch::split_and_validate(&records).unwrap();
            self.partition(n).log.lock().unwrap().append(&records, &batches)
        }

        /// A new producer with a transaction open that holds one record in each partition.
        fn open_transaction(&self, id: &str) -> Producer {
            let producer = self.init(id, None).unwrap();
            self.add(id, producer, &[0, 1]).unwrap();
            self.write(0, producer, 0).unwrap();
            self.write(1, producer, 0).unwrap();
            producer
        }

        fn record(&self, id: &str) -> Option<Record> {
            self.transactions.journal.lock().unwrap().live().get(id).cloned()
        }

        fn state(&self, id: &str) -> State {
            self.record(id).unwrap().state
        }

        /// The log end, the last stable offset and how many transactions were aborted.
        fn log(&self, n: i32) -> (i64, i64, usize) {
            let partition = self.partition(n);
            let log = partition.log.lock().unwrap();
            let end = log.log_end_offset();
            let read = log.read_plan(0, usize::MAX, true, true).unwrap().execute().unwrap();
            let aborted = read.aborted.len();
            (end, log.last_stable_offset(), aborted)
        }

        /// Move an ID to a higher epoch than a test can reach one request at a time.
        fn set_epoch(&self, id: &str, epoch: i16) -> Producer {
            let mut record = self.record(id).unwrap();
            record.producer.epoch = epoch;
            let producer = record.producer;
            self.transactions.save(id, record).unwrap();
            producer
        }

        /// Make the journal's next write fail, with nothing reaching the disk.
        fn break_journal(&self) {
            let path = self.dir.path().join("transactions.journal");
            self.transactions.journal.lock().unwrap().journal.file = File::open(path).unwrap();
        }
    }

    // Requests and their answers.

    #[test]
    fn a_commit_and_an_abort_end_in_every_partition() {
        let f = fixture();
        let producer = f.init("a", None).unwrap();
        assert_eq!(producer.epoch, 0);
        assert_eq!(f.state("a"), State::Empty);
        f.add("a", producer, &[0]).unwrap();
        f.add("a", producer, &[0, 1]).unwrap();
        f.write(0, producer, 0).unwrap();
        f.write(1, producer, 0).unwrap();
        assert_eq!(f.log(0), (1, 0, 0));
        f.end("a", producer, true).unwrap();
        assert_eq!(f.state("a"), State::CompleteCommit);
        for n in [0, 1] {
            assert_eq!(f.log(n), (2, 2, 0));
            assert_eq!(*f.partition(n).high_watermark.borrow(), 2);
        }
        // The next transaction of the same producer is aborted.
        f.add("a", producer, &[1]).unwrap();
        f.write(1, producer, 1).unwrap();
        f.end("a", producer, false).unwrap();
        assert_eq!(f.state("a"), State::CompleteAbort);
        assert_eq!(f.log(0), (2, 2, 0));
        assert_eq!(f.log(1), (4, 4, 1));
    }

    #[test]
    fn requests_that_do_not_fit_are_refused_as_kafka_does() {
        let f = fixture();
        let producer = f.init("a", None).unwrap();
        let other_id = Producer {
            id: producer.id + 1,
            ..producer
        };
        let other_epoch = Producer { epoch: 1, ..producer };
        assert_eq!(f.end("nobody", producer, true), Err(InvalidProducerIdMapping));
        assert_eq!(f.add("nobody", producer, &[0]), Err(InvalidProducerIdMapping));
        assert_eq!(f.record("nobody"), None);
        assert_eq!(f.end("a", other_id, true), Err(InvalidProducerIdMapping));
        assert_eq!(f.add("a", other_id, &[0]), Err(InvalidProducerIdMapping));
        assert_eq!(f.end("a", other_epoch, true), Err(ProducerFenced));
        assert_eq!(f.add("a", other_epoch, &[0]), Err(ProducerFenced));
        // Nothing is open.
        assert_eq!(f.end("a", producer, true), Err(InvalidTxnState));
        assert_eq!(f.end("a", producer, false), Err(InvalidTxnState));
        f.add("a", producer, &[0]).unwrap();
        f.end("a", producer, true).unwrap();
        // The same again is OK, the opposite is not.
        f.end("a", producer, true).unwrap();
        assert_eq!(f.end("a", producer, false), Err(InvalidTxnState));
        f.add("a", producer, &[0]).unwrap();
        f.end("a", producer, false).unwrap();
        f.end("a", producer, false).unwrap();
        assert_eq!(f.end("a", producer, true), Err(InvalidTxnState));
        // The repeats wrote no markers.
        assert_eq!(f.log(0).0, 2);
        // The longest timeout allowed is 15 minutes by default.
        let too_long = f.transactions.init_producer_id(
            "b",
            15 * MINUTE + 1,
            None,
            &f.producer_ids,
            &f.topics,
            &f.offsets,
            now_ms(),
        );
        assert_eq!(too_long, Err(InvalidTransactionTimeout));
        assert_eq!(f.record("b"), None);
        for timeout in [0, -1] {
            let refused =
                f.transactions
                    .init_producer_id("b", timeout, None, &f.producer_ids, &f.topics, &f.offsets, now_ms());
            assert_eq!(refused, Err(InvalidTransactionTimeout));
        }
        f.transactions
            .init_producer_id("b", 15 * MINUTE, None, &f.producer_ids, &f.topics, &f.offsets, now_ms())
            .unwrap();
    }

    // Epochs, fencing and lost answers.

    #[test]
    fn a_new_producer_aborts_the_open_transaction_and_fences_the_old_one() {
        let f = fixture();
        let old = f.open_transaction("a");
        let new = f.init("a", None).unwrap();
        assert_eq!(new, Producer { epoch: 1, ..old });
        // As after any InitProducerId: nothing is open and there is nothing to repeat.
        assert_eq!(f.state("a"), State::Empty);
        assert_eq!(f.end("a", new, false), Err(InvalidTxnState));
        assert_eq!(f.end("a", new, true), Err(InvalidTxnState));
        for n in [0, 1] {
            assert_eq!(f.log(n), (2, 2, 1));
            assert!(matches!(f.write(n, old, 1), Err(AppendError::InvalidProducerEpoch)));
        }
        assert_eq!(f.end("a", old, true), Err(ProducerFenced));
        assert_eq!(f.add("a", old, &[0]), Err(ProducerFenced));
        assert_eq!(f.init("a", Some(Producer { epoch: 5, ..old })), Err(ProducerFenced));
    }

    #[test]
    fn a_request_whose_answer_was_lost_gets_the_same_answer() {
        let f = fixture();
        let first = f.init("a", None).unwrap();
        // With nothing open, and with a transaction to abort.
        let second = f.init("a", Some(first)).unwrap();
        assert_eq!(second.epoch, 1);
        assert_eq!(f.init("a", Some(first)), Ok(second));
        f.add("a", second, &[0]).unwrap();
        let third = f.init("a", Some(second)).unwrap();
        assert_eq!(third.epoch, 2);
        assert_eq!(f.init("a", Some(second)), Ok(third));
        assert_eq!(f.log(0).0, 1, "a repeat wrote another marker");
        assert_eq!(f.state("a"), State::Empty);
        // Once something else has happened the old name is only an old producer.
        f.add("a", third, &[0]).unwrap();
        assert_eq!(f.init("a", Some(second)), Err(ProducerFenced));
        f.end("a", third, true).unwrap();
        assert_eq!(f.init("a", Some(second)), Err(ProducerFenced));
    }

    #[test]
    fn a_raise_that_named_nothing_forgets_what_was_named() {
        let f = fixture();
        let first = f.init("a", None).unwrap();
        f.init("a", Some(first)).unwrap();
        // A replacement starts. The one it replaces must not get its epoch.
        f.init("a", None).unwrap();
        assert_eq!(f.init("a", Some(first)), Err(ProducerFenced));
    }

    #[test]
    fn a_timeout_aborts_and_fences() {
        let f = fixture();
        let producer = f.init("a", None).unwrap();
        // The epoch was named, so that the timeout has something to forget.
        let producer_1 = f.init("a", Some(producer)).unwrap();
        f.add("a", producer_1, &[0, 1]).unwrap();
        f.write(0, producer_1, 0).unwrap();
        f.check_later(i64::from(MINUTE) - 1_000);
        assert_eq!(f.state("a"), State::Ongoing);
        f.check_later(i64::from(MINUTE) + 1_000);
        assert_eq!(f.state("a"), State::CompleteAbort);
        assert_eq!(f.record("a").unwrap().producer.epoch, 2);
        assert_eq!(f.log(0), (2, 2, 1));
        assert_eq!(f.log(1), (1, 1, 0));
        assert_eq!(f.end("a", producer_1, true), Err(ProducerFenced));
        assert!(matches!(
            f.write(0, producer_1, 1),
            Err(AppendError::InvalidProducerEpoch)
        ));
        assert_eq!(f.init("a", Some(producer)), Err(ProducerFenced));
        assert_eq!(f.init("a", Some(producer_1)), Err(ProducerFenced));
        // It is not aborted twice.
        f.check_later(i64::from(MINUTE) * 10);
        assert_eq!(f.record("a").unwrap().producer.epoch, 2);
    }

    #[test]
    fn each_transaction_is_timed_from_its_own_start() {
        let f = fixture();
        let producer = f.init("a", None).unwrap();
        let first = now_ms();
        let later = first + i64::from(MINUTE) * 10;
        let add = |now| {
            f.transactions
                .add_partitions("a", producer, &[f.tp(0)], &f.topics, now)
                .unwrap();
        };
        add(first);
        f.end("a", producer, true).unwrap();
        add(later);
        // Past the first one's timeout, within its own.
        f.transactions
            .check(&f.topics, &f.offsets, later + i64::from(MINUTE) / 2);
        assert_eq!(f.state("a"), State::Ongoing);
        f.transactions
            .check(&f.topics, &f.offsets, later + i64::from(MINUTE) + 1_000);
        assert_eq!(f.state("a"), State::CompleteAbort);
    }

    #[test]
    fn an_id_out_of_epochs_gets_a_new_producer_id() {
        let f = fixture();
        // 32,766 is given to a client.
        f.init("a", None).unwrap();
        let at = f.set_epoch("a", 32_765);
        let last = f.init("a", None).unwrap();
        assert_eq!(
            last,
            Producer {
                id: at.id,
                epoch: 32_766
            }
        );
        // 32,767 never is.
        let next = f.init("a", Some(last)).unwrap();
        assert_ne!(next.id, last.id);
        assert_eq!(next.epoch, 0);
        assert_eq!(f.init("a", Some(last)), Ok(next), "the answer was lost");
        assert_eq!(f.end("a", last, true), Err(InvalidProducerIdMapping));
    }

    #[test]
    fn an_open_transaction_at_the_last_epoch_is_aborted_under_the_old_producer_id() {
        let f = fixture();
        f.init("a", None).unwrap();
        let old = f.set_epoch("a", MAX_CLIENT_EPOCH);
        f.add("a", old, &[0]).unwrap();
        f.write(0, old, 0).unwrap();
        let new = f.init("a", None).unwrap();
        assert_ne!(new.id, old.id);
        assert_eq!(new.epoch, 0);
        assert_eq!(f.state("a"), State::Empty);
        assert_eq!(f.log(0), (2, 2, 1));
        assert!(matches!(f.write(0, old, 1), Err(AppendError::InvalidProducerEpoch)));
    }

    #[test]
    fn a_timeout_at_the_last_epoch_locks_the_producer_out() {
        let f = fixture();
        f.init("a", None).unwrap();
        let old = f.set_epoch("a", MAX_CLIENT_EPOCH);
        f.add("a", old, &[0]).unwrap();
        f.write(0, old, 0).unwrap();
        f.check_later(i64::from(MINUTE) * 2);
        assert_eq!(f.record("a").unwrap().producer.epoch, 32_767);
        // No client is given 32,767, so none may use it.
        let reserved = Producer { epoch: 32_767, ..old };
        assert_eq!(f.add("a", reserved, &[0]), Err(ProducerFenced));
        assert_eq!(f.end("a", reserved, false), Err(ProducerFenced));
        assert_eq!(f.end("a", old, true), Err(ProducerFenced));
        assert!(matches!(f.write(0, old, 1), Err(AppendError::InvalidProducerEpoch)));
        assert_eq!(f.init("a", Some(old)), Err(ProducerFenced));
        let new = f.init("a", None).unwrap();
        assert_ne!(new.id, old.id);
        assert_eq!(new.epoch, 0);
    }

    // Forgetting IDs.

    #[test]
    fn an_unused_id_is_forgotten_unless_a_transaction_is_open() {
        let mut f = fixture();
        f.init("idle", None).unwrap();
        let done = f.init("done", None).unwrap();
        f.add("done", done, &[0]).unwrap();
        f.end("done", done, true).unwrap();
        let open = f.init("open", None).unwrap();
        f.add("open", open, &[0]).unwrap();
        // The open one has the longest timeout and a week has not passed for any.
        let week: i64 = 7 * 24 * 3600 * 1000;
        let mut record = f.record("open").unwrap();
        record.timeout_ms = i32::MAX;
        f.transactions.save("open", record).unwrap();
        f.check_later(week - 1_000);
        assert!(f.record("idle").is_some() && f.record("done").is_some());
        f.check_later(week + 1_000);
        assert_eq!(f.record("idle"), None);
        assert_eq!(f.record("done"), None);
        assert_eq!(f.state("open"), State::Ongoing);
        f.reopen();
        assert_eq!(f.record("idle"), None);
        assert_eq!(f.end("done", done, true), Err(InvalidProducerIdMapping));
        assert_eq!(f.state("open"), State::Ongoing);
    }

    #[test]
    fn an_id_without_a_record_keeps_no_lock() {
        let f = fixture();
        let producer = f.init("a", None).unwrap();
        assert!(f.end("nobody", producer, true).is_err());
        assert!(f.add("nobody", producer, &[0]).is_err());
        f.check_later(8 * 24 * 3600 * 1000);
        assert!(f.end("a", producer, true).is_err());
        assert!(f.transactions.ids.lock().unwrap().is_empty());
    }

    /// Whether the request for `a` that calls this holds the lock that is in the map.
    fn holds_the_current_lock(f: &Fixture) -> bool {
        f.transactions.locked("a", || {
            let current = f.transactions.ids.lock().unwrap().get("a").cloned();
            current.is_some_and(|lock| lock.try_lock().is_err())
        })
    }

    /// Forget `a`, as the running check does, while `request` waits for its turn.
    fn forget_while_waiting<T: Send>(f: &Fixture, request: impl FnOnce() -> T + Send) -> T {
        let lock = f.transactions.ids.lock().unwrap().get("a").unwrap().clone();
        // Outside the scope: its threads may send after the closure has returned.
        let (done, result) = mpsc::channel();
        let (came, newcomer) = mpsc::channel();
        std::thread::scope(|scope| {
            f.transactions.locked("a", || {
                scope.spawn(move || done.send(request()).unwrap());
                // The map, this test, `locked` and the waiting request hold the lock's Arc.
                while Arc::strong_count(&lock) < 4 {
                    std::thread::yield_now();
                }
                let later = now_ms() + 8 * 24 * 3600 * 1000;
                f.transactions.check_id("a", &f.topics, &f.offsets, later);
                assert_eq!(f.record("a"), None);
                // A request that arrives now still has to wait its turn.
                scope.spawn(move || f.transactions.locked("a", || came.send(()).unwrap()));
                assert!(
                    newcomer.recv_timeout(Duration::from_millis(200)).is_err(),
                    "two requests held the ID at once"
                );
            });
            result.recv_timeout(Duration::from_secs(30)).unwrap()
        })
    }

    #[test]
    fn a_request_that_waited_for_a_forgotten_id_looks_it_up_again() {
        let f = fixture();
        f.init("a", None).unwrap();
        assert!(forget_while_waiting(&f, || holds_the_current_lock(&f)));

        let producer = f.init("a", None).unwrap();
        let ended = forget_while_waiting(&f, || f.end("a", producer, true));
        assert_eq!(ended, Err(InvalidProducerIdMapping));

        let producer = f.init("a", None).unwrap();
        let new = forget_while_waiting(&f, || f.init("a", Some(producer))).unwrap();
        assert_ne!(new.id, producer.id);
        assert_eq!(new.epoch, 0);
        assert_eq!(f.record("a").unwrap().producer, new);
    }

    #[test]
    fn a_request_whose_lock_was_replaced_takes_the_new_one() {
        let f = fixture();
        f.init("a", None).unwrap();
        let lock = f.transactions.ids.lock().unwrap().get("a").unwrap().clone();
        std::thread::scope(|scope| {
            let waiting = f.transactions.locked("a", || {
                let waiting = scope.spawn(|| holds_the_current_lock(&f));
                while Arc::strong_count(&lock) < 4 {
                    std::thread::yield_now();
                }
                // As after the ID was forgotten and another request came for it.
                f.transactions.ids.lock().unwrap().insert("a".into(), Arc::default());
                waiting
            });
            assert!(waiting.join().unwrap());
        });
    }

    // Deleted topics.

    fn recreate(f: &Fixture) {
        f.topics.delete("t").unwrap().unwrap();
        f.topics.create("t", 2, BTreeMap::new()).unwrap().unwrap();
    }

    #[test]
    fn a_topic_created_again_is_left_out_of_the_transaction() {
        for commit in [true, false] {
            let mut f = fixture();
            let producer = f.open_transaction("a");
            recreate(&f);
            f.end("a", producer, commit).unwrap();
            assert_eq!(f.log(0).0, 0, "a marker reached the new topic");
            f.reopen();
            assert_eq!(f.log(0).0, 0);
        }
        // A timeout.
        let f = fixture();
        f.open_transaction("a");
        recreate(&f);
        f.check_later(i64::from(MINUTE) * 2);
        assert_eq!(f.state("a"), State::CompleteAbort);
        assert_eq!(f.log(0).0, 0);
    }

    #[test]
    fn a_restart_leaves_a_recreated_topic_out() {
        // While the transaction is open, and once it is decided.
        let mut f = fixture();
        let producer = f.open_transaction("a");
        recreate(&f);
        f.reopen();
        assert!(matches!(f.write(0, producer, 0), Err(AppendError::InvalidTxnState)));
        f.end("a", producer, true).unwrap();
        assert_eq!(f.log(0).0, 0);

        let mut f = fixture();
        let producer = f.open_transaction("a");
        // A marker that cannot be written leaves it decided until the next start.
        f.partition(1).log.lock().unwrap().break_writes();
        assert_eq!(f.end("a", producer, true), Err(ConcurrentTransactions));
        recreate(&f);
        f.reopen();
        assert_eq!(f.state("a"), State::CompleteCommit);
        assert_eq!(f.log(0).0, 0, "a marker reached the new topic");
        assert_eq!(f.log(1).0, 0);
    }

    #[test]
    fn a_log_closed_by_a_delete_is_not_a_disk_failure() {
        let f = fixture();
        let producer = f.open_transaction("a");
        // A delete that has closed the log but not yet finished.
        f.partition(0).log.lock().unwrap().close();
        f.end("a", producer, true).unwrap();
        assert_eq!(f.state("a"), State::CompleteCommit);
        assert_eq!(f.log(1), (2, 2, 0));
    }

    #[test]
    fn a_topic_deleted_before_its_partitions_are_added_is_skipped() {
        let f = fixture();
        let producer = f.init("a", None).unwrap();
        let partitions = [f.tp(0)];
        recreate(&f);
        f.transactions
            .add_partitions("a", producer, &partitions, &f.topics, now_ms())
            .unwrap();
        assert!(matches!(f.write(0, producer, 0), Err(AppendError::InvalidTxnState)));
        f.end("a", producer, true).unwrap();
        assert_eq!(f.log(0).0, 0);
    }

    // The crash table of the design. Rows about consumer offsets belong to step 6.

    #[test]
    fn crash_after_init_producer_id_is_stored() {
        // A client that named its old epoch gets the same one again; one that did not,
        // the next.
        let mut f = fixture();
        let old = f.init("a", None).unwrap();
        f.crash(Step::Initialised, |f| f.init("a", Some(old)));
        assert_eq!(f.init("a", Some(old)), Ok(Producer { epoch: 1, ..old }));
        f.crash(Step::Initialised, |f| f.init("a", None));
        assert_eq!(f.init("a", None), Ok(Producer { epoch: 3, ..old }));
        // With an open transaction the line that raises the epoch also decides to abort.
        for named in [true, false] {
            let mut f = fixture();
            let old = f.open_transaction("a");
            let name = named.then_some(old);
            f.crash(Step::Decided, |f| f.init("a", name));
            assert_eq!(f.state("a"), State::CompleteAbort);
            assert_eq!(f.log(0), (2, 2, 1));
            let epoch = if named { 1 } else { 2 };
            assert_eq!(f.init("a", name), Ok(Producer { epoch, ..old }));
        }
    }

    #[test]
    fn crash_between_the_abort_and_the_new_producer_s_record() {
        // The same epoch again for a request that named its old one, the next otherwise.
        for (named, epoch) in [(true, 1), (false, 2)] {
            let mut f = fixture();
            let old = f.open_transaction("a");
            let name = named.then_some(old);
            f.crash(Step::Completed, |f| f.init("a", name));
            assert_eq!(f.state("a"), State::CompleteAbort);
            let new = f.init("a", name).unwrap();
            assert_eq!(new, Producer { epoch, ..old });
            assert_eq!(f.state("a"), State::Empty);
            assert_eq!(f.end("a", new, false), Err(InvalidTxnState));
            assert_eq!(f.log(0), (2, 2, 1));
        }
    }

    #[test]
    fn crash_after_a_partition_is_added() {
        for commit in [true, false] {
            let mut f = fixture();
            let producer = f.init("a", None).unwrap();
            f.crash(Step::Added, |f| f.add("a", producer, &[0, 1]));
            assert_eq!(f.state("a"), State::Ongoing);
            f.write(0, producer, 0).unwrap();
            f.end("a", producer, commit).unwrap();
            assert_eq!(f.log(0), (2, 2, usize::from(!commit)));
        }
    }

    #[test]
    fn crash_after_data_is_written() {
        let mut f = fixture();
        let producer = f.open_transaction("a");
        f.reopen();
        assert_eq!(f.state("a"), State::Ongoing);
        assert_eq!(f.log(0), (1, 0, 0), "still hidden from committed readers");
        assert_eq!(f.write(0, producer, 0).unwrap().base_offset, 0, "a resend");
        f.write(0, producer, 1).unwrap();
        f.end("a", producer, true).unwrap();
        assert_eq!(f.log(0), (3, 3, 0));
    }

    #[test]
    fn crash_after_the_client_dies_for_good() {
        // Its timeout, which also counts the time the broker was down.
        let mut f = fixture();
        f.open_transaction("a");
        f.reopen();
        f.check_later(i64::from(MINUTE) * 2);
        assert_eq!(f.state("a"), State::CompleteAbort);
        assert_eq!(f.log(0), (2, 2, 1));
        // Or its successor.
        let mut f = fixture();
        let old = f.open_transaction("a");
        f.reopen();
        assert_eq!(f.init("a", None), Ok(Producer { epoch: 1, ..old }));
        assert_eq!(f.log(0), (2, 2, 1));
    }

    /// Stop a commit and an abort at `step`. The restart finishes the same decision,
    /// and the partitions then end at `ends`.
    fn crash_while_ending(step: Step, ends: [i64; 2]) {
        for commit in [true, false] {
            let mut f = fixture();
            let producer = f.open_transaction("a");
            f.crash(step, |f| f.end("a", producer, commit));
            let state = if commit {
                State::CompleteCommit
            } else {
                State::CompleteAbort
            };
            assert_eq!(f.state("a"), state);
            for n in [0, 1] {
                let end = ends[n as usize];
                assert_eq!(f.log(n), (end, end, usize::from(!commit)));
                assert_eq!(*f.partition(n).high_watermark.borrow(), end);
            }
            f.end("a", producer, commit).unwrap();
            assert_eq!(f.end("a", producer, !commit), Err(InvalidTxnState));
        }
    }

    #[test]
    fn crash_after_the_decision_is_stored() {
        crash_while_ending(Step::Decided, [2, 2]);
    }

    #[test]
    fn crash_after_some_markers_are_written() {
        // The partition that had its marker gets a second one, which changes nothing.
        crash_while_ending(Step::MarkerWritten, [3, 2]);
    }

    #[test]
    fn crash_after_all_markers_are_written() {
        crash_while_ending(Step::Marked, [3, 3]);
    }

    #[test]
    fn crash_after_completion_is_stored() {
        crash_while_ending(Step::Completed, [2, 2]);
    }

    #[test]
    fn crash_between_an_exhausted_id_s_completion_and_its_new_producer_id() {
        for named in [true, false] {
            let mut f = fixture();
            f.init("a", None).unwrap();
            let old = f.set_epoch("a", MAX_CLIENT_EPOCH);
            f.add("a", old, &[0]).unwrap();
            let name = named.then_some(old);
            f.crash(Step::Completed, |f| f.init("a", name));
            assert_eq!(f.state("a"), State::CompleteAbort);
            assert_eq!(f.record("a").unwrap().producer.epoch, 32_767);
            let new = f.init("a", name).unwrap();
            assert_ne!(new.id, old.id);
            assert_eq!(new.epoch, 0);
        }
    }

    // Recovery refuses to guess.

    fn refusal(f: &mut Fixture) -> String {
        f.broker = None;
        match Broker::open(config(f.dir.path())) {
            Ok(_) => panic!("the broker started"),
            Err(e) => format!("{e:#}"),
        }
    }

    #[test]
    fn an_open_transaction_the_journal_does_not_know_stops_the_start() {
        // The journal is gone.
        let mut f = fixture();
        f.open_transaction("a");
        std::fs::remove_file(f.dir.path().join("transactions.journal")).unwrap();
        let error = refusal(&mut f);
        assert!(error.contains("t-0"), "{error}");

        // It knows the producer, but not that this partition is in its transaction.
        let mut f = fixture();
        let producer = f.init("a", None).unwrap();
        f.add("a", producer, &[0]).unwrap();
        let path = f.dir.path().join("transactions.journal");
        let earlier = std::fs::read(&path).unwrap();
        f.add("a", producer, &[1]).unwrap();
        f.write(1, producer, 0).unwrap();
        std::fs::write(&path, earlier).unwrap();
        let error = refusal(&mut f);
        assert!(error.contains("t-1"), "{error}");
    }

    // Disk failures.

    fn assert_not_available(f: &Fixture, producer: Producer) {
        assert_eq!(f.init("a", None), Err(CoordinatorNotAvailable));
        assert_eq!(f.init("new", None), Err(CoordinatorNotAvailable));
        assert_eq!(f.add("a", producer, &[0]), Err(CoordinatorNotAvailable));
        assert_eq!(f.end("a", producer, true), Err(CoordinatorNotAvailable));
        assert_eq!(f.end("done", producer, true), Err(CoordinatorNotAvailable));
        assert!(
            f.write_errors().iter().any(|e| e.starts_with("transactions.journal")),
            "{:?}",
            f.write_errors()
        );
    }

    #[test]
    fn a_decision_that_did_not_reach_the_journal_changes_nothing() {
        let mut f = fixture();
        let done = f.init("done", None).unwrap();
        f.add("done", done, &[0]).unwrap();
        f.end("done", done, true).unwrap();
        let producer = f.open_transaction("a");
        let (before, log) = (f.record("a"), f.log(0));
        f.break_journal();
        assert_eq!(f.end("a", producer, true), Err(CoordinatorNotAvailable));
        assert_eq!(f.record("a"), before);
        assert_eq!(f.log(0), log, "a marker was written");
        assert_not_available(&f, producer);
        f.check_later(8 * 24 * 3600 * 1000);
        assert_eq!(f.record("a"), before);
        assert!(f.record("done").is_some());
        assert_eq!(f.log(0), log);
        // Still open, and the client can decide again.
        f.reopen();
        assert_eq!(f.state("a"), State::Ongoing);
        f.end("a", producer, false).unwrap();
        assert_eq!(f.write_errors(), Vec::<String>::new());
    }

    #[test]
    fn a_partition_that_did_not_reach_the_journal_takes_no_transactional_writes() {
        let mut f = fixture();
        let producer = f.init("a", None).unwrap();
        f.break_journal();
        assert_eq!(f.add("a", producer, &[0]), Err(CoordinatorNotAvailable));
        assert!(matches!(f.write(0, producer, 0), Err(AppendError::InvalidTxnState)));
        f.reopen();
    }

    #[test]
    fn a_failed_journal_stops_requests_that_write_nothing() {
        let f = fixture();
        let done = f.init("done", None).unwrap();
        f.add("done", done, &[0]).unwrap();
        f.end("done", done, true).unwrap();
        f.break_journal();
        assert_eq!(f.init("x", None), Err(CoordinatorNotAvailable));
        // A repeat of a commit needs no write, and still may not be answered.
        assert_eq!(f.end("done", done, true), Err(CoordinatorNotAvailable));
    }

    #[test]
    fn a_decision_that_reached_the_journal_is_finished_after_the_restart() {
        // The disk has the line, but the broker was never told it was synced.
        let mut f = fixture();
        let producer = f.open_transaction("a");
        f.crash(Step::Decided, |f| f.end("a", producer, true));
        assert_eq!(f.state("a"), State::CompleteCommit);
        f.end("a", producer, true).unwrap();
    }

    /// A commit whose marker for partition 0 cannot be written.
    fn commit_with_a_broken_partition() -> (Fixture, Producer) {
        let f = fixture();
        let producer = f.open_transaction("a");
        f.partition(0).log.lock().unwrap().break_writes();
        assert_eq!(f.end("a", producer, true), Err(ConcurrentTransactions));
        (f, producer)
    }

    #[test]
    fn a_marker_that_cannot_be_written_leaves_the_decision_standing() {
        let (mut f, producer) = commit_with_a_broken_partition();
        assert_eq!(f.state("a"), State::PrepareCommit);
        assert_eq!(f.log(1), (2, 2, 0), "the other partition got its marker");
        assert!(f.write_errors().iter().any(|e| e.starts_with("t-0")));
        assert_eq!(f.end("a", producer, true), Err(ConcurrentTransactions));
        assert_eq!(f.end("a", producer, false), Err(InvalidTxnState));
        assert_eq!(f.add("a", producer, &[1]), Err(ConcurrentTransactions));
        assert_eq!(f.init("a", None), Err(ConcurrentTransactions));
        assert_eq!(f.init("a", Some(producer)), Err(ConcurrentTransactions));
        assert_eq!(f.log(1).0, 2, "a repeat wrote more markers");
        // A timeout cannot change it either.
        f.check_later(i64::from(MINUTE) * 2);
        assert_eq!(f.state("a"), State::PrepareCommit);
        f.reopen();
        assert_eq!(f.state("a"), State::CompleteCommit);
        assert_eq!(f.log(0), (2, 2, 0));
        f.end("a", producer, true).unwrap();
    }

    #[test]
    fn a_new_producer_waits_for_markers_that_cannot_be_written() {
        let mut f = fixture();
        let old = f.open_transaction("a");
        f.partition(0).log.lock().unwrap().break_writes();
        assert_eq!(f.init("a", Some(old)), Err(ConcurrentTransactions));
        assert_eq!(f.state("a"), State::PrepareAbort);
        assert_eq!(f.end("a", old, true), Err(ProducerFenced));
        f.reopen();
        assert_eq!(f.init("a", Some(old)), Ok(Producer { epoch: 1, ..old }));
    }

    #[tokio::test]
    async fn the_probe_fails_while_the_transactions_journal_cannot_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let running = crate::start(config(dir.path())).await.unwrap();
        let address = running.local_addrs()[0].to_string();
        let mut client = Client::connect(&address).await;
        assert_eq!(client.init(4, "a", MINUTE, NO_PID).await.0, 0);
        crate::probe(&address).await.unwrap();
        let path = dir.path().join("transactions.journal");
        running.broker.transactions.journal.lock().unwrap().journal.file = File::open(path).unwrap();
        let (code, _) = client.init_once(4, "a", MINUTE, NO_PID).await;
        assert_eq!(error_name(code), "CoordinatorNotAvailable");
        let error = crate::probe(&address).await.unwrap_err().to_string();
        assert!(error.contains("transactions.journal: "), "{error}");
        running.shutdown().await;
    }

    /// A running broker with a topic `t`, and a producer with one record in a
    /// transaction on it.
    async fn full_disk_setup(dir: &Path) -> (crate::RunningBroker, String, Producer) {
        let running = crate::start(config(dir)).await.unwrap();
        let address = running.local_addrs()[0].to_string();
        let mut client = Client::connect(&address).await;
        client.create_topic("t", 1).await;
        let (code, pid) = client.init(4, "a", MINUTE, NO_PID).await;
        assert_eq!(code, 0);
        assert_eq!(client.add(3, "a", pid, "t", &[0]).await, 0);
        let records = record_batch(pid, 0, true, "x");
        assert_eq!(client.produce(9, Some("a"), "t", 0, records).await, (0, 0));
        let producer = Producer {
            id: pid.id,
            epoch: pid.epoch,
        };
        (running, address, producer)
    }

    /// Restart with space again: the decision to commit is finished.
    async fn assert_commits_after_restart(dir: &Path, producer: Producer) {
        let running = crate::start(config(dir)).await.unwrap();
        let address = running.local_addrs()[0].to_string();
        let mut client = Client::connect(&address).await;
        let pid = Pid {
            id: producer.id,
            epoch: producer.epoch,
        };
        assert_eq!(client.end(3, "a", pid, true).await, 0);
        let got = client.fetch(12, "t", 0, 0, 1).await;
        assert!(got.batches.last().unwrap().marker);
        assert_eq!(
            (got.last_stable_offset, got.aborted),
            (got.batches.len() as i64, vec![])
        );
        crate::probe(&address).await.unwrap();
        running.shutdown().await;
    }

    async fn assert_probe_reports_a_full_disk(address: &str, file: &str) {
        let error = crate::probe(address).await.unwrap_err().to_string();
        assert!(error.contains(&format!("{file}: ")), "{error}");
        assert!(error.contains("No space left on device"), "{error}");
    }

    fn fill_journal(broker: &Broker) {
        let full = std::fs::OpenOptions::new().append(true).open("/dev/full").unwrap();
        broker.transactions.journal.lock().unwrap().journal.file = full;
    }

    #[cfg_attr(not(target_os = "linux"), ignore = "needs /dev/full")]
    #[tokio::test]
    async fn a_marker_that_meets_a_full_disk_fails_the_probe_until_a_restart_writes_it() {
        let dir = tempfile::tempdir().unwrap();
        let (running, address, producer) = full_disk_setup(dir.path()).await;
        let partition = running.broker.topics.partition("t", 0).unwrap();
        partition.log.lock().unwrap().fill_disk();
        let ended = running.broker.transactions.end_transaction(
            "a",
            producer,
            true,
            &running.broker.topics,
            &running.broker.offsets,
            now_ms(),
        );
        assert_eq!(ended, Err(ConcurrentTransactions));
        assert_probe_reports_a_full_disk(&address, "t-0").await;
        running.shutdown().await;
        assert_commits_after_restart(dir.path(), producer).await;
    }

    #[cfg_attr(not(target_os = "linux"), ignore = "needs /dev/full")]
    #[tokio::test]
    async fn a_journal_line_that_meets_a_full_disk_fails_the_probe() {
        // The line with the decision: nothing is decided, and the client decides again.
        let dir = tempfile::tempdir().unwrap();
        let (running, address, producer) = full_disk_setup(dir.path()).await;
        fill_journal(&running.broker);
        let ended = running.broker.transactions.end_transaction(
            "a",
            producer,
            true,
            &running.broker.topics,
            &running.broker.offsets,
            now_ms(),
        );
        assert_eq!(ended, Err(CoordinatorNotAvailable));
        assert_probe_reports_a_full_disk(&address, "transactions.journal").await;
        running.shutdown().await;
        assert_commits_after_restart(dir.path(), producer).await;

        // The line that says the transaction is complete: the restart finishes it.
        let dir = tempfile::tempdir().unwrap();
        let (running, address, producer) = full_disk_setup(dir.path()).await;
        let transactions = &running.broker.transactions;
        let record = transactions.record("a").unwrap();
        let record = transactions.decide("a", record, true, now_ms()).unwrap();
        fill_journal(&running.broker);
        let finished = transactions.finish("a", record, &running.broker.topics, &running.broker.offsets, now_ms());
        assert_eq!(finished, Err(CoordinatorNotAvailable));
        assert_probe_reports_a_full_disk(&address, "transactions.journal").await;
        running.shutdown().await;
        assert_commits_after_restart(dir.path(), producer).await;
    }

    // Requests at the same time.

    #[test]
    fn two_producers_of_one_id_never_get_the_same_epoch() {
        let f = fixture();
        f.open_transaction("a");
        let mut epochs: Vec<i16> = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| f.init("a", None).unwrap().epoch))
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        epochs.sort_unstable();
        assert_eq!(epochs, (1..=8).collect::<Vec<i16>>());
    }

    #[test]
    fn a_timeout_that_waited_for_a_commit_leaves_it() {
        let f = fixture();
        let producer = f.open_transaction("a");
        let lock = f.transactions.ids.lock().unwrap().get("a").unwrap().clone();
        std::thread::scope(|scope| {
            f.transactions.locked("a", || {
                let check = scope.spawn(|| f.check_later(i64::from(MINUTE) * 2));
                // The map, this test, `locked` and the waiting check hold the lock's Arc.
                while Arc::strong_count(&lock) < 4 {
                    std::thread::yield_now();
                }
                f.transactions
                    .end("a", producer, true, &f.topics, &f.offsets, now_ms())
                    .unwrap();
                drop(check);
            });
        });
        assert_eq!(f.state("a"), State::CompleteCommit);
        assert_eq!(f.record("a").unwrap().producer, producer);
        assert_eq!(f.log(0), (2, 2, 0));
    }

    // The journal.

    #[test]
    fn a_rewrite_while_other_transactions_run_keeps_every_record() {
        let mut f = fixture();
        f.init("held", None).unwrap();
        let (done, finished) = mpsc::channel();
        let lines = f.dir.path().join("transactions.journal");
        std::thread::scope(|scope| {
            // A request on this ID is still running throughout.
            f.transactions.locked("held", || {
                for n in 0..4 {
                    let (f, done) = (&f, done.clone());
                    scope.spawn(move || {
                        let id = format!("worker-{n}");
                        let producer = f.init(&id, None).unwrap();
                        for _ in 0..20 {
                            f.add(&id, producer, &[n % 2]).unwrap();
                            f.end(&id, producer, true).unwrap();
                        }
                        done.send(()).unwrap();
                    });
                }
                // Grow the journal past its limit again and again meanwhile.
                for _ in 0..5 {
                    let change = serde_json::json!({"key": "gone", "value": null});
                    let many = vec![change; 10_100];
                    let mut journal = f.transactions.journal.lock().unwrap();
                    journal.journal.append(&many).unwrap();
                    drop(journal);
                    f.init("other", None).unwrap();
                    let size = std::fs::metadata(&lines).unwrap().len();
                    assert!(size < 100_000, "not rewritten: {size}");
                }
                for _ in 0..4 {
                    finished.recv_timeout(Duration::from_secs(120)).expect("deadlock");
                }
            });
        });
        let before = f.transactions.journal.lock().unwrap().live().clone();
        assert_eq!(before.len(), 6);
        f.reopen();
        assert_eq!(*f.transactions.journal.lock().unwrap().live(), before);
    }

    // The running broker.

    #[tokio::test]
    async fn a_running_broker_checks_transactions_without_being_asked() {
        let f = fixture();
        f.open_transaction("a");
        let mut record = f.record("a").unwrap();
        record.started_ms -= i64::from(MINUTE) * 2;
        f.transactions.save("a", record).unwrap();
        let Fixture { broker, dir } = f;
        drop(broker);
        let running = crate::start(config(dir.path())).await.unwrap();
        let mut state = None;
        for _ in 0..500 {
            state = Some(running.broker.transactions.journal.lock().unwrap().live()["a"].state);
            if state == Some(State::CompleteAbort) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(state, Some(State::CompleteAbort));
        running.shutdown().await;
    }

    // Looking inside.

    /// A running broker with a topic `t` of two partitions, a client, and a producer
    /// with a record in each partition of a transaction.
    async fn running() -> (crate::RunningBroker, tempfile::TempDir, Client, Pid) {
        let dir = tempfile::tempdir().unwrap();
        let broker = crate::start(config(dir.path())).await.unwrap();
        let mut client = Client::connect(broker.local_addrs()[0]).await;
        client.create_topic("t", 2).await;
        let (code, pid) = client.init(4, "a", MINUTE, NO_PID).await;
        assert_eq!(code, 0);
        assert_eq!(client.add(3, "a", pid, "t", &[0, 1]).await, 0);
        for partition in [0, 1] {
            let records = record_batch(pid, 0, true, "x");
            assert_eq!(client.produce(9, Some("a"), "t", partition, records).await, (0, 0));
        }
        (broker, dir, client, pid)
    }

    #[tokio::test]
    async fn a_transaction_that_cannot_finish_is_shown() {
        let (broker, _dir, mut client, pid) = running().await;
        let partition = broker.broker.topics.partition("t", 0).unwrap();
        partition.log.lock().unwrap().break_writes();
        let code = client.end_once(3, "a", pid, true).await;
        assert_eq!(error_name(code), "ConcurrentTransactions");

        for version in 0..=2 {
            let filters = Filters {
                states: vec!["PrepareCommit".into()],
                ..Filters::default()
            };
            let got = client.list_transactions(version, &filters).await;
            assert_eq!(
                got.transactions,
                [("a".to_string(), pid.id, "PrepareCommit".to_string())]
            );
        }
        let d = client.describe_transactions(&["a"]).await.remove(0);
        assert_eq!((error_name(d.error), d.state.as_str()), ("OK".into(), "PrepareCommit"));
        assert_eq!(d.topics, [("t".to_string(), vec![0, 1])]);
        let got = client.describe_producers(&[("t", &[0, 1])]).await;
        // The partition that cannot be written is still held, the other is not.
        let starts: Vec<i64> = got.iter().map(|p| p.producers[0].txn_start_offset).collect();
        assert_eq!(starts, [0, -1]);
        broker.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_journal_stops_the_listing_and_describing_of_transactions() {
        let (broker, dir, mut client, pid) = running().await;
        let journal = File::open(dir.path().join("transactions.journal")).unwrap();
        broker.broker.transactions.journal.lock().unwrap().journal.file = journal;
        let code = client.end_once(3, "a", pid, true).await;
        assert_eq!(error_name(code), "CoordinatorNotAvailable");

        for version in 0..=2 {
            let got = client.list_transactions(version, &Filters::default()).await;
            assert_eq!(error_name(got.error), "CoordinatorNotAvailable");
            assert!(got.transactions.is_empty());
        }
        for d in client.describe_transactions(&["a", "nobody"]).await {
            assert_eq!(error_name(d.error), "CoordinatorNotAvailable", "{}", d.id);
        }
        // The partitions are not the coordinator's.
        let got = client.describe_producers(&[("t", &[0])]).await;
        assert_eq!(error_name(got[0].error), "OK");
        assert_eq!(got[0].producers[0].txn_start_offset, 0);
        broker.shutdown().await;
    }

    #[test]
    fn the_duration_filter_keeps_what_has_run_for_longer_than_it() {
        let f = fixture();
        let producer = f.init("a", None).unwrap();
        let started = now_ms();
        f.transactions
            .add_partitions("a", producer, &[f.tp(0)], &f.topics, started)
            .unwrap();
        let listed = |ran_ms| {
            let filters = super::Filters {
                running_ms: 100,
                ..Default::default()
            };
            f.transactions
                .list(&filters, started + ran_ms)
                .unwrap()
                .transactions
                .len()
        };
        assert_eq!([listed(99), listed(100), listed(101)], [0, 0, 1]);
    }

    #[test]
    fn looking_inside_waits_for_no_id_and_creates_nothing() {
        let f = fixture();
        f.open_transaction("a");
        std::thread::scope(|scope| {
            let (done, result) = mpsc::channel();
            let f = &f;
            // As while a request for `a` is writing its markers.
            f.transactions.locked("a", || {
                scope.spawn(move || {
                    let filters = super::Filters {
                        running_ms: -1,
                        ..Default::default()
                    };
                    let listed = f.transactions.list(&filters, now_ms()).unwrap();
                    let a = f.transactions.describe("a").unwrap();
                    let nobody = f.transactions.describe("nobody").unwrap();
                    done.send((listed.transactions.len(), a.is_some(), nobody.is_some()))
                        .unwrap();
                });
                let answer = result.recv_timeout(Duration::from_secs(10));
                assert_eq!(answer, Ok((1, true, false)), "waited for the ID");
            });
        });
        assert_eq!(f.record("nobody"), None);
        assert!(!f.transactions.ids.lock().unwrap().contains_key("nobody"));
    }

    // Consumer offsets in a transaction.

    const GROUP: &str = "g";

    impl Fixture {
        fn add_group(&self, id: &str, producer: Producer) -> Result<(), TransactionError> {
            self.transactions.add_group(id, producer, GROUP, now_ms())
        }

        /// An offset for partition `n` of `t`, as a request carries it.
        fn offset(&self, n: i32, offset: i64) -> Commit {
            Commit {
                topic: "t".into(),
                topic_id: self.topics.id("t").unwrap(),
                partition: n,
                value: CommittedOffset {
                    offset,
                    leader_epoch: -1,
                    metadata: None,
                    commit_timestamp: 0,
                },
            }
        }

        /// TxnOffsetCommit by a sender that may commit for the group.
        fn send_offset(&self, id: &str, producer: Producer, n: i32, offset: i64) -> Result<(), TransactionError> {
            let commits = vec![self.offset(n, offset)];
            self.transactions
                .commit_offsets(id, producer, GROUP, commits, &self.offsets, || Ok::<_, ()>(()))
                .map(Result::unwrap)
        }

        /// A new producer with a transaction that has only this offset for partition 0.
        fn open_offsets(&self, id: &str, offset: i64) -> Producer {
            let producer = self.init(id, None).unwrap();
            self.add_group(id, producer).unwrap();
            self.send_offset(id, producer, 0, offset).unwrap();
            producer
        }

        /// An ordinary OffsetCommit for partition 0.
        fn commit_plainly(&self, offset: i64) {
            let topics = &self.topics;
            self.offsets
                .commit(GROUP, vec![self.offset(0, offset)], |name| topics.id(name))
                .unwrap();
        }

        fn stored(&self) -> Option<CommittedOffset> {
            self.offsets.get(GROUP, "t", self.topics.id("t")?, 0)
        }

        /// The committed offset of partition 0.
        fn position(&self) -> Option<i64> {
            self.stored().map(|c| c.offset)
        }

        /// Whether partition 0 has an offset waiting.
        fn waits(&self) -> bool {
            self.transactions.waiting_offsets(GROUP).contains(&self.tp(0))
        }

        /// The stamp of the offset a transaction holds.
        fn stamp_waiting(&self, id: &str) -> i64 {
            self.record(id).unwrap().offsets[0].commit.value.commit_timestamp
        }
    }

    #[test]
    fn a_transaction_with_only_offsets_commits_and_aborts() {
        let mut f = fixture();
        let producer = f.open_offsets("a", 5);
        assert_eq!(f.state("a"), State::Ongoing);
        assert!(f.waits());
        assert_eq!(f.position(), None);
        // Nothing in a partition: the refuse-to-start rule has nothing to object to.
        f.reopen();
        assert!(f.waits());
        f.end("a", producer, true).unwrap();
        assert_eq!(f.state("a"), State::CompleteCommit);
        assert_eq!(f.position(), Some(5));
        assert!(!f.waits());
        let record = f.record("a").unwrap();
        assert!(record.groups.is_empty() && record.offsets.is_empty());

        f.add_group("a", producer).unwrap();
        f.send_offset("a", producer, 0, 6).unwrap();
        f.end("a", producer, false).unwrap();
        assert_eq!(f.state("a"), State::CompleteAbort);
        assert_eq!(f.position(), Some(5));
        assert!(!f.waits());
        // The group does not carry over into the next transaction.
        f.add("a", producer, &[0]).unwrap();
        assert_eq!(f.send_offset("a", producer, 0, 7), Err(InvalidTxnState));
    }

    #[test]
    fn a_transaction_with_only_offsets_ends_at_its_timeout_or_with_a_successor() {
        let f = fixture();
        let late = f.open_offsets("late", 5);
        f.check_later(i64::from(MINUTE) + 1_000);
        assert_eq!(f.state("late"), State::CompleteAbort);
        assert_eq!(f.end("late", late, true), Err(ProducerFenced));
        assert_eq!(f.send_offset("late", late, 0, 5), Err(ProducerFenced));

        let old = f.open_offsets("replaced", 6);
        let new = f.init("replaced", None).unwrap();
        assert_eq!(f.state("replaced"), State::Empty);
        assert_eq!(f.end("replaced", new, true), Err(InvalidTxnState));
        assert_eq!(f.add_group("replaced", old), Err(ProducerFenced));
        assert_eq!(f.position(), None);
        assert!(!f.waits());
    }

    #[test]
    fn offsets_are_only_taken_into_an_open_transaction_of_their_group() {
        let (f, producer) = commit_with_a_broken_partition();
        // The decision is made and cannot be finished.
        assert_eq!(f.add_group("a", producer), Err(ConcurrentTransactions));
        assert_eq!(f.send_offset("a", producer, 0, 1), Err(InvalidTxnState));

        let f = fixture();
        let producer = f.init("a", None).unwrap();
        assert_eq!(f.send_offset("a", producer, 0, 1), Err(InvalidTxnState));
        f.add("a", producer, &[0]).unwrap();
        assert_eq!(f.send_offset("a", producer, 0, 1), Err(InvalidTxnState));
        f.add_group("a", producer).unwrap();
        f.send_offset("a", producer, 0, 1).unwrap();
    }

    #[test]
    fn a_sender_that_may_not_commit_leaves_the_transaction_as_it_was() {
        let f = fixture();
        let producer = f.open_offsets("a", 5);
        let before = f.record("a");
        let commits = vec![f.offset(0, 99), f.offset(1, 99)];
        let refused = f
            .transactions
            .commit_offsets("a", producer, GROUP, commits, &f.offsets, || {
                // Asked only once OffsetFetch can see them waiting.
                assert!(f.transactions.waiting_offsets(GROUP).contains(&f.tp(1)));
                Err("removed")
            });
        assert_eq!(refused, Ok(Err("removed")));
        assert_eq!(f.record("a"), before);
        f.end("a", producer, true).unwrap();
        assert_eq!(f.position(), Some(5));
    }

    #[test]
    fn a_crash_while_the_sender_is_checked_keeps_nothing_of_the_request() {
        let mut f = fixture();
        let producer = f.open_offsets("a", 5);
        let before = f.record("a");
        let commits = vec![f.offset(0, 99)];
        let stopped = catch_unwind(AssertUnwindSafe(|| {
            f.transactions
                .commit_offsets("a", producer, GROUP, commits, &f.offsets, || -> Result<(), ()> {
                    panic!("stopped while the sender is checked")
                })
        }));
        assert!(stopped.is_err());
        f.reopen();
        assert_eq!(f.record("a"), before);
        f.end("a", producer, true).unwrap();
        assert_eq!(f.position(), Some(5));
    }

    #[test]
    fn crash_after_a_group_is_added() {
        let mut f = fixture();
        let producer = f.init("a", None).unwrap();
        f.crash(Step::Added, |f| f.add_group("a", producer));
        assert_eq!(f.state("a"), State::Ongoing);
        f.send_offset("a", producer, 0, 5).unwrap();
        f.end("a", producer, true).unwrap();
        assert_eq!(f.position(), Some(5));
    }

    /// Stop a commit at `step`, restart, and find the offsets committed once.
    fn crash_while_committing_offsets(step: Step) {
        let mut f = fixture();
        let producer = f.open_offsets("a", 5);
        let stamp = f.stamp_waiting("a");
        f.crash(step, |f| f.end("a", producer, true));
        assert_eq!(f.state("a"), State::CompleteCommit, "{step:?}");
        let stored = f.stored().unwrap();
        assert_eq!((stored.offset, stored.commit_timestamp), (5, stamp), "{step:?}");
        assert!(!f.waits(), "{step:?}");
        f.end("a", producer, true).unwrap();
        assert_eq!(f.stored(), Some(stored), "{step:?}");
    }

    #[test]
    fn crash_before_the_offsets_are_written() {
        crash_while_committing_offsets(Step::Decided);
        crash_while_committing_offsets(Step::Marked);
        crash_while_committing_offsets(Step::WritingOffsets);
    }

    #[test]
    fn crash_after_the_offsets_are_written() {
        crash_while_committing_offsets(Step::OffsetsWritten);
        crash_while_committing_offsets(Step::Completed);
    }

    #[test]
    fn offsets_that_cannot_be_written_leave_the_decision_standing() {
        let mut f = fixture();
        f.commit_plainly(1);
        let producer = f.open_offsets("a", 5);
        f.offsets.break_journal(f.dir.path());
        assert_eq!(f.end("a", producer, true), Err(ConcurrentTransactions));
        assert_eq!(f.state("a"), State::PrepareCommit);
        assert!(f.waits());
        assert_eq!(f.position(), Some(1));
        assert!(f.write_errors()[0].starts_with("offsets.journal: "));
        assert_eq!(f.end("a", producer, true), Err(ConcurrentTransactions));
        f.reopen();
        assert_eq!(f.state("a"), State::CompleteCommit);
        assert_eq!(f.position(), Some(5));
        f.end("a", producer, true).unwrap();
    }

    #[test]
    fn a_newer_ordinary_commit_wins_and_an_older_one_does_not() {
        let mut f = fixture();
        f.commit_plainly(1);
        let producer = f.open_offsets("a", 5);
        f.end("a", producer, true).unwrap();
        assert_eq!(f.position(), Some(5));

        f.add_group("a", producer).unwrap();
        f.send_offset("a", producer, 0, 6).unwrap();
        f.commit_plainly(30);
        f.reopen();
        f.end("a", producer, true).unwrap();
        assert_eq!(f.position(), Some(30));
    }

    #[test]
    fn a_newer_commit_wins_when_a_restart_finishes_the_transaction() {
        let mut f = fixture();
        let producer = f.open_offsets("a", 5);
        f.add("a", producer, &[0]).unwrap();
        f.write(0, producer, 0).unwrap();
        f.partition(0).log.lock().unwrap().break_writes();
        assert_eq!(f.end("a", producer, true), Err(ConcurrentTransactions));
        // The offsets come after the markers.
        assert_eq!(f.position(), None);
        assert!(f.waits());
        f.commit_plainly(30);
        f.reopen();
        assert_eq!(f.state("a"), State::CompleteCommit);
        assert_eq!(f.position(), Some(30));
    }

    /// An hour ahead, as every stored stamp is to a clock that was then set back an hour.
    fn ahead() -> i64 {
        now_ms() + 3_600_000
    }

    #[test]
    fn stamps_continue_from_the_offsets_journal_after_the_clock_was_set_back() {
        let mut f = fixture();
        let line = serde_json::json!([{
            "group": GROUP, "topic": "t", "partition": 0, "topic_id": f.tp(0).0,
            "value": {"offset": 1, "leader_epoch": -1, "metadata": null, "commit_timestamp": ahead()},
        }]);
        f.broker = None;
        std::fs::write(f.dir.path().join("offsets.journal"), format!("{line}\n")).unwrap();
        f.reopen();
        assert_eq!(f.position(), Some(1));
        // Made after it, so newer than it, whatever the clock says.
        let producer = f.open_offsets("a", 5);
        f.end("a", producer, true).unwrap();
        assert_eq!(f.position(), Some(5));
    }

    #[test]
    fn stamps_continue_from_the_transactions_journal_after_the_clock_was_set_back() {
        let mut f = fixture();
        let producer = f.open_offsets("a", 5);
        let mut record = f.record("a").unwrap();
        record.offsets[0].commit.value.commit_timestamp = ahead();
        f.transactions.save("a", record).unwrap();
        f.reopen();
        f.commit_plainly(30);
        f.end("a", producer, true).unwrap();
        assert_eq!(f.position(), Some(30));
    }

    #[test]
    fn waiting_offsets_of_a_topic_created_again_do_not_reach_the_new_one() {
        for restart in [false, true] {
            let mut f = fixture();
            let producer = f.open_offsets("a", 5);
            recreate(&f);
            assert!(!f.waits());
            // The new topic has a position of its own, which must stay.
            f.commit_plainly(3);
            if restart {
                f.crash(Step::Decided, |f| f.end("a", producer, true));
            } else {
                f.end("a", producer, true).unwrap();
            }
            assert_eq!(f.state("a"), State::CompleteCommit);
            assert_eq!(f.position(), Some(3), "restart: {restart}");
        }
    }

    /// `transactions.journal` as main wrote it before transactions had offsets: one ID
    /// that committed, and one with two partitions open.
    const WRITTEN_BEFORE_OFFSETS: &str = r#"[{"key":"done","value":{"producer":{"id":0,"epoch":0},"named":null,"timeout_ms":900000,"state":"Empty","started_ms":1798862123863,"changed_ms":1798862123863,"partitions":[]}}]
[{"key":"done","value":{"producer":{"id":0,"epoch":0},"named":null,"timeout_ms":900000,"state":"Ongoing","started_ms":1798862123996,"changed_ms":1798862123996,"partitions":[["77e6325f-76c3-4c51-8759-0d80b26949b2",0],["77e6325f-76c3-4c51-8759-0d80b26949b2",1]]}}]
[{"key":"done","value":{"producer":{"id":0,"epoch":0},"named":null,"timeout_ms":900000,"state":"PrepareCommit","started_ms":1798862123996,"changed_ms":1798862124054,"partitions":[["77e6325f-76c3-4c51-8759-0d80b26949b2",0],["77e6325f-76c3-4c51-8759-0d80b26949b2",1]]}}]
[{"key":"done","value":{"producer":{"id":0,"epoch":0},"named":null,"timeout_ms":900000,"state":"CompleteCommit","started_ms":1798862123996,"changed_ms":1798862124054,"partitions":[]}}]
[{"key":"open","value":{"producer":{"id":1,"epoch":0},"named":null,"timeout_ms":900000,"state":"Empty","started_ms":1798862124129,"changed_ms":1798862124129,"partitions":[]}}]
[{"key":"open","value":{"producer":{"id":1,"epoch":0},"named":null,"timeout_ms":900000,"state":"Ongoing","started_ms":1798862124250,"changed_ms":1798862124250,"partitions":[["77e6325f-76c3-4c51-8759-0d80b26949b2",0],["77e6325f-76c3-4c51-8759-0d80b26949b2",1]]}}]
"#;

    #[test]
    fn a_journal_written_before_offsets_keeps_every_record() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("transactions.journal"), WRITTEN_BEFORE_OFFSETS).unwrap();
        let broker = Broker::open(config(dir.path())).unwrap();
        let journal = broker.transactions.journal.lock().unwrap();
        let (done, open) = (&journal.live()["done"], &journal.live()["open"]);
        assert_eq!((done.state, done.producer.id), (State::CompleteCommit, 0));
        assert_eq!((open.state, open.partitions.len()), (State::Ongoing, 2));
        for record in [done, open] {
            assert!(record.groups.is_empty() && record.offsets.is_empty());
        }
    }
}
