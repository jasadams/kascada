//! What a broker answers to transactional requests: every case under "Apache Kafka's
//! answers" in docs/transactions.md, at the lowest and highest version of each request
//! that Kascada offers.
//!
//! The expected answers are Apache Kafka's. `cargo test` asks Kascada. With
//! `KASCADA_TEST_BROKER=HOST:PORT` the same questions go to the broker there, which is
//! how CI checks the expected answers against Apache Kafka itself.

mod support;

use kafka_protocol::ResponseError;
use kafka_protocol::ResponseError::*;
use kascada::groups::GroupConfig;
use kascada::{BrokerConfig, Listener, RunningBroker};
use support::wire::{
    ActiveProducer, Client, Description, Filters, Listing, Member, NO_PID, PATIENCE, Pid, Position, error_name,
    record_batch, record_batch_at,
};

/// The request versions of one run. FindCoordinator can ask for a transactional ID
/// from version 1.
#[derive(Clone, Copy, Debug)]
struct Versions {
    find: i16,
    init: i16,
    add: i16,
    produce: i16,
    end: i16,
    list: i16,
    fetch: i16,
}

const LOWEST: Versions = Versions {
    find: 1,
    init: 0,
    add: 0,
    produce: 3,
    end: 0,
    // The first with an isolation level.
    list: 2,
    fetch: 4,
};
const HIGHEST: Versions = Versions {
    find: 4,
    init: 4,
    add: 3,
    produce: 9,
    end: 3,
    list: 6,
    fetch: 12,
};
const BOTH: [Versions; 2] = [LOWEST, HIGHEST];

const MINUTE: i32 = 60_000;

/// The broker under test.
struct Broker {
    address: String,
    /// Kascada, when the test started it.
    running: Option<(RunningBroker, tempfile::TempDir)>,
}

impl Broker {
    async fn start() -> Broker {
        if let Ok(address) = std::env::var("KASCADA_TEST_BROKER") {
            return Broker { address, running: None };
        }
        let dir = tempfile::tempdir().unwrap();
        let listener: Listener = "127.0.0.1:0=127.0.0.1:0".parse().unwrap();
        let mut config = BrokerConfig::new(dir.path().to_path_buf(), vec![listener]);
        // As ci/wire-tests-on-kafka.sh sets up Apache Kafka.
        config.groups = GroupConfig {
            initial_rebalance_delay: std::time::Duration::ZERO,
            ..GroupConfig::default()
        };
        let running = kascada::start(config).await.unwrap();
        Broker {
            address: running.local_addrs()[0].to_string(),
            running: Some((running, dir)),
        }
    }

    async fn client(&self) -> Client {
        Client::connect(&self.address).await
    }

    async fn stop(self) {
        if let Some((running, _)) = self.running {
            running.shutdown().await;
        }
    }
}

/// A name no other run on a shared broker has used.
fn unique(case: &str) -> String {
    format!("{case}-{}", uuid::Uuid::new_v4().simple())
}

/// A connection, a topic of two partitions and a new transactional producer.
struct Producer {
    client: Client,
    id: String,
    topic: String,
    pid: Pid,
    v: Versions,
}

impl Producer {
    async fn new(broker: &Broker, case: &str, v: Versions) -> Producer {
        Producer::with_timeout(broker, case, v, MINUTE).await
    }

    async fn with_timeout(broker: &Broker, case: &str, v: Versions, timeout_ms: i32) -> Producer {
        let (id, topic) = (unique(case), unique(case));
        let mut client = broker.client().await;
        client.create_topic(&topic, 2).await;
        client.await_coordinator(&id).await;
        let (code, pid) = client.init(v.init, &id, timeout_ms, NO_PID).await;
        assert_eq!(error_name(code), "OK", "{v:?}");
        Producer {
            client,
            id,
            topic,
            pid,
            v,
        }
    }

    async fn add(&mut self, partitions: &[i32]) -> i16 {
        let (id, topic) = (self.id.clone(), self.topic.clone());
        self.client.add(self.v.add, &id, self.pid, &topic, partitions).await
    }

    /// Produce one transactional record with this producer ID and epoch.
    async fn write_as(&mut self, pid: Pid, partition: i32, sequence: i32) -> (i16, i64) {
        let records = record_batch(pid, sequence, true, "x");
        let deadline = std::time::Instant::now() + PATIENCE;
        loop {
            let answer = self
                .client
                .produce(self.v.produce, Some(&self.id), &self.topic, partition, records.clone())
                .await;
            // Apache Kafka says this, for the client to try again, while it is still
            // completing the producer's last transaction.
            if answer.0 != NotEnoughReplicas.code() || std::time::Instant::now() > deadline {
                return answer;
            }
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        }
    }

    async fn write(&mut self, partition: i32, sequence: i32) -> (i16, i64) {
        self.write_as(self.pid, partition, sequence).await
    }

    /// Add partition 0 and write one record to it.
    async fn open(&mut self) {
        assert_eq!(self.add(&[0]).await, 0);
        assert_eq!(self.write(0, 0).await, (0, 0));
    }

    async fn end_as(&mut self, pid: Pid, commit: bool) -> i16 {
        self.client.end(self.v.end, &self.id, pid, commit).await
    }

    async fn end(&mut self, commit: bool) -> i16 {
        self.end_as(self.pid, commit).await
    }

    async fn init(&mut self, named: Pid) -> (i16, Pid) {
        self.client.init(self.v.init, &self.id, MINUTE, named).await
    }
}

#[track_caller]
fn assert_code(code: i16, expected: Option<ResponseError>, v: impl std::fmt::Debug) {
    let expected = expected.map_or(0, |e| e.code());
    assert_eq!(error_name(code), error_name(expected), "{v:?}");
}

/// What a request up to `last_old` is told where a newer one is told `ProducerFenced`.
fn fenced(version: i16, last_old: i16) -> Option<ResponseError> {
    Some(if version <= last_old {
        InvalidProducerEpoch
    } else {
        ProducerFenced
    })
}

#[tokio::test]
async fn the_coordinator_of_a_transactional_id_is_the_broker() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let id = unique("find");
    client.await_coordinator(&id).await;
    for v in BOTH {
        let (code, node) = client.find_coordinator(v.find, &id, 1).await;
        assert_code(code, None, v);
        assert!(node >= 0, "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn an_open_transaction_is_hidden_from_committed_readers() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "open", v).await;
        p.open().await;
        let topic = p.topic.clone();
        assert_eq!(p.client.list_offset(v.list, &topic, 0, -1, 1).await, (0, 0), "{v:?}");
        assert_eq!(p.client.list_offset(v.list, &topic, 0, -1, 0).await, (0, 1), "{v:?}");
        let committed = p.client.fetch(v.fetch, &topic, 0, 0, 1).await;
        assert_eq!((committed.batches.len(), committed.last_stable_offset), (0, 0), "{v:?}");
        let all = p.client.fetch(v.fetch, &topic, 0, 0, 0).await;
        assert_eq!((all.batches.len(), all.last_stable_offset), (1, 0), "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_commit_or_abort_from_a_new_connection_and_the_same_again() {
    let broker = Broker::start().await;
    for v in BOTH {
        for commit in [true, false] {
            let mut p = Producer::new(&broker, "end", v).await;
            p.open().await;
            // Only the transactional ID, producer ID and epoch come with it.
            let mut other = broker.client().await;
            assert_code(other.end(v.end, &p.id, p.pid, commit).await, None, v);
            assert_code(p.end(commit).await, None, v);
            let topic = p.topic.clone();
            p.client.await_stable(&topic, 0, 2).await;
            let got = p.client.fetch(v.fetch, &topic, 0, 0, 1).await;
            // The marker takes one offset and 78 bytes.
            let marker = got.batches.last().unwrap();
            assert_eq!((got.batches.len(), got.last_stable_offset), (2, 2), "{v:?}");
            assert_eq!((marker.offset, marker.bytes, marker.marker), (1, 78, true), "{v:?}");
            let aborted = if commit { vec![] } else { vec![(p.pid.id, 0)] };
            assert_eq!(got.aborted, aborted, "{v:?}");
            // The opposite decision is refused.
            assert_code(p.end(!commit).await, Some(InvalidTxnState), v);
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_commit_or_abort_with_nothing_open() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "nothing", v).await;
        assert_code(p.end(true).await, Some(InvalidTxnState), v);
        assert_code(p.end(false).await, Some(InvalidTxnState), v);
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_write_to_a_partition_outside_the_transaction() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "outside", v).await;
        assert_code(p.write(1, 0).await.0, Some(InvalidTxnState), v);
        p.open().await;
        assert_code(p.write(1, 0).await.0, Some(InvalidTxnState), v);
        // And once the transaction has ended, a stored batch sent again included.
        assert_code(p.end(true).await, None, v);
        let topic = p.topic.clone();
        p.client.await_stable(&topic, 0, 2).await;
        assert_code(p.write(0, 0).await.0, Some(InvalidTxnState), v);
        assert_code(p.write(0, 1).await.0, Some(InvalidTxnState), v);
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_stored_batch_sent_again_while_the_transaction_is_open() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "resend", v).await;
        p.open().await;
        assert_eq!(p.write(0, 1).await, (0, 1), "{v:?}");
        assert_eq!(p.write(0, 0).await, (0, 0), "{v:?}");
        assert_eq!(p.write(0, 1).await, (0, 1), "{v:?}");
        let topic = p.topic.clone();
        assert_eq!(p.client.list_offset(v.list, &topic, 0, -1, 0).await, (0, 2), "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_transactional_batch_in_a_request_without_a_transactional_id() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "no-id", v).await;
        assert_eq!(p.add(&[0]).await, 0);
        let records = record_batch(p.pid, 0, true, "x");
        let (code, _) = p.client.produce(v.produce, None, &p.topic, 0, records).await;
        assert_code(code, Some(TransactionalIdAuthorizationFailed), v);
        let topic = p.topic.clone();
        assert_eq!(p.client.list_offset(v.list, &topic, 0, -1, 0).await, (0, 0), "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn init_producer_id_while_a_transaction_is_open_aborts_it() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "replace", v).await;
        p.open().await;
        let (code, new) = p.init(NO_PID).await;
        assert_code(code, None, v);
        assert_eq!(new.id, p.pid.id, "{v:?}");
        assert!(new.epoch > p.pid.epoch, "{v:?}: {new:?} after {:?}", p.pid);
        let topic = p.topic.clone();
        p.client.await_stable(&topic, 0, 2).await;
        let got = p.client.fetch(v.fetch, &topic, 0, 0, 1).await;
        assert_eq!(got.aborted, [(p.pid.id, 0)], "{v:?}");

        // The old epoch is locked out.
        let old = p.pid;
        assert_code(p.end_as(old, true).await, fenced(v.end, 1), v);
        let id = p.id.clone();
        let added = p.client.add(v.add, &id, old, &topic, &[0]).await;
        assert_code(added, fenced(v.add, 1), v);
        assert_code(p.write(0, 1).await.0, Some(InvalidProducerEpoch), v);
    }
    broker.stop().await;
}

#[tokio::test]
async fn init_producer_id_that_names_an_old_epoch() {
    let broker = Broker::start().await;
    // Only version 3 and later can name the epoch they had.
    for v in [Versions { init: 3, ..LOWEST }, HIGHEST] {
        let mut p = Producer::new(&broker, "named", v).await;
        let first = p.pid;
        let (code, second) = p.init(first).await;
        assert_code(code, None, v);
        assert!(second.epoch > first.epoch, "{v:?}");
        // The answer was lost, so the client asks again.
        assert_eq!(p.init(first).await, (0, second), "{v:?}");
        // Another producer takes the ID over, and the first is only an old one.
        let (code, third) = p.init(NO_PID).await;
        assert_code(code, None, v);
        assert!(third.epoch > second.epoch, "{v:?}");
        for old in [first, second] {
            assert_code(p.init(old).await.0, fenced(v.init, 3), v);
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_commit_after_the_transaction_timed_out() {
    let broker = Broker::start().await;
    // Opened together, so that both versions wait out one timeout.
    let mut producers = Vec::new();
    for v in BOTH {
        let mut p = Producer::with_timeout(&broker, "timeout", v, 1_000).await;
        p.open().await;
        producers.push(p);
    }
    for mut p in producers {
        let v = p.v;
        let topic = p.topic.clone();
        p.client.await_stable(&topic, 0, 2).await;
        let got = p.client.fetch(v.fetch, &topic, 0, 0, 1).await;
        assert_eq!(got.aborted, [(p.pid.id, 0)], "{v:?}");
        assert_code(p.end(true).await, fenced(v.end, 1), v);
    }
    broker.stop().await;
}

#[tokio::test]
async fn an_unknown_transactional_id_or_the_wrong_producer_id() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "unknown", v).await;
        let (nobody, topic) = (unique("nobody"), p.topic.clone());
        p.client.await_coordinator(&nobody).await;
        let wrong = Pid {
            id: p.pid.id + 1_000_000,
            ..p.pid
        };
        for (id, pid) in [(nobody, p.pid), (p.id.clone(), wrong)] {
            let code = p.client.end(v.end, &id, pid, true).await;
            assert_code(code, Some(InvalidProducerIdMapping), v);
            let code = p.client.add(v.add, &id, pid, &topic, &[0]).await;
            assert_code(code, Some(InvalidProducerIdMapping), v);
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_timeout_above_the_maximum() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let id = unique("long");
        client.await_coordinator(&id).await;
        let (code, _) = client.init(v.init, &id, 15 * MINUTE + 1, NO_PID).await;
        assert_code(code, Some(InvalidTransactionTimeout), v);
        let (code, _) = client.init(v.init, &id, 15 * MINUTE, NO_PID).await;
        assert_code(code, None, v);
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_topic_of_the_transaction_is_deleted() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "deleted", v).await;
        let gone = unique("gone");
        p.client.create_topic(&gone, 1).await;
        p.open().await;
        let id = p.id.clone();
        assert_eq!(p.client.add(v.add, &id, p.pid, &gone, &[0]).await, 0);
        let records = record_batch(p.pid, 0, true, "x");
        let (code, _) = p.client.produce(v.produce, Some(&id), &gone, 0, records).await;
        assert_code(code, None, v);
        p.client.delete_topic(&gone).await;
        assert_code(p.end(true).await, None, v);
        let topic = p.topic.clone();
        p.client.await_stable(&topic, 0, 2).await;
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_partition_to_add_does_not_exist() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "missing", v).await;
        let (id, topic, nowhere) = (p.id.clone(), p.topic.clone(), unique("nowhere"));
        let asked: [(&str, &[i32]); 2] = [(&topic, &[0, 7]), (&nowhere, &[0])];
        let got: Vec<(String, i32, String)> = p
            .client
            .add_once(v.add, &id, p.pid, &asked)
            .await
            .into_iter()
            .map(|(t, n, code)| (t, n, error_name(code)))
            .collect();
        let row = |t: &str, n: i32, e: ResponseError| (t.to_string(), n, error_name(e.code()));
        let mut expected = vec![
            row(&topic, 0, OperationNotAttempted),
            row(&topic, 7, UnknownTopicOrPartition),
            row(&nowhere, 0, UnknownTopicOrPartition),
        ];
        let mut got = got;
        got.sort();
        expected.sort();
        assert_eq!(got, expected, "{v:?}");
        // Nothing was added, so the existing partition takes no writes and nothing is open.
        assert_code(p.write(0, 0).await.0, Some(InvalidTxnState), v);
        assert_code(p.end(true).await, Some(InvalidTxnState), v);
    }
    broker.stop().await;
}

/// A new producer aborts the open transaction and then, with nothing of its own open,
/// sends a commit or an abort.
#[tokio::test]
async fn a_commit_or_abort_by_the_producer_that_replaced_one_with_a_transaction_open() {
    let broker = Broker::start().await;
    for v in BOTH {
        for commit in [true, false] {
            let mut p = Producer::new(&broker, "successor", v).await;
            p.open().await;
            let (code, new) = p.init(NO_PID).await;
            assert_code(code, None, v);
            assert_code(p.end_as(new, commit).await, Some(InvalidTxnState), v);
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_batch_outside_a_transaction_from_a_producer_that_has_one_open() {
    let broker = Broker::start().await;
    for v in BOTH {
        let mut p = Producer::new(&broker, "plain", v).await;
        p.open().await;
        let records = record_batch(p.pid, 1, false, "x");
        let (code, _) = p.client.produce(v.produce, Some(&p.id), &p.topic, 0, records).await;
        assert_code(code, Some(InvalidTxnState), v);
        let topic = p.topic.clone();
        assert_eq!(p.client.list_offset(v.list, &topic, 0, -1, 0).await, (0, 1), "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn an_empty_transactional_id() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let topic = unique("empty");
    client.create_topic(&topic, 1).await;
    client.await_coordinator(&unique("empty")).await;
    // Nobody can have a producer ID for an empty ID, so any will do.
    let pid = Pid { id: 1, epoch: 0 };
    for v in BOTH {
        let (code, _) = client.init(v.init, "", MINUTE, NO_PID).await;
        assert_code(code, Some(InvalidRequest), v);
        let code = client.add(v.add, "", pid, &topic, &[0]).await;
        assert_code(code, Some(InvalidRequest), v);
        let code = client.end(v.end, "", pid, true).await;
        assert_code(code, Some(InvalidRequest), v);
    }
    broker.stop().await;
}

// Looking inside: ListTransactions, DescribeTransactions and DescribeProducers.

const LIST_VERSIONS: [i16; 3] = [0, 1, 2];

/// The transactional IDs in a listing that are among `ours`, with their states. Other
/// tests' transactions are on the same broker.
fn listed(listing: &Listing, ours: &[&str]) -> Vec<(String, String)> {
    assert_eq!(error_name(listing.error), "OK");
    listing
        .transactions
        .iter()
        .filter(|t| ours.contains(&t.0.as_str()))
        .map(|t| (t.0.clone(), t.2.clone()))
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut expected: Vec<_> = expected
        .iter()
        .map(|(id, state)| (id.to_string(), state.to_string()))
        .collect();
    expected.sort();
    expected
}

fn states(states: &[&str]) -> Filters {
    Filters {
        states: states.iter().map(|s| s.to_string()).collect(),
        ..Filters::default()
    }
}

/// One description, once its state is `state`: a broker may answer EndTxn before it has
/// written the markers.
async fn described(client: &mut Client, id: &str, state: &str) -> Description {
    let deadline = std::time::Instant::now() + PATIENCE;
    loop {
        let mut all = client.describe_transactions(&[id]).await;
        assert_eq!(all.len(), 1);
        let d = all.remove(0);
        assert_eq!(error_name(d.error), "OK");
        if d.state == state {
            return d;
        }
        assert!(std::time::Instant::now() < deadline, "{id} stayed {}", d.state);
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn transactions_are_listed_by_state_and_producer() {
    let broker = Broker::start().await;
    let idle = Producer::new(&broker, "list-idle", HIGHEST).await;
    let mut open = Producer::new(&broker, "list-open", HIGHEST).await;
    open.open().await;
    let mut committed = Producer::new(&broker, "list-committed", HIGHEST).await;
    committed.open().await;
    assert_eq!(committed.end(true).await, 0);
    let mut aborted = Producer::new(&broker, "list-aborted", HIGHEST).await;
    aborted.open().await;
    assert_eq!(aborted.end(false).await, 0);
    let mut client = broker.client().await;
    described(&mut client, &committed.id, "CompleteCommit").await;
    described(&mut client, &aborted.id, "CompleteAbort").await;

    let ours = [&*idle.id, &*open.id, &*committed.id, &*aborted.id];
    let all = [
        (&*idle.id, "Empty"),
        (&*open.id, "Ongoing"),
        (&*committed.id, "CompleteCommit"),
        (&*aborted.id, "CompleteAbort"),
    ];
    for v in LIST_VERSIONS {
        let got = client.list_transactions(v, &Filters::default()).await;
        assert_eq!(listed(&got, &ours), pairs(&all), "v{v}");
        assert!(got.unknown_states.is_empty(), "v{v}");
        let ids: Vec<i64> = got
            .transactions
            .iter()
            .filter(|t| t.0 == open.id)
            .map(|t| t.1)
            .collect();
        assert_eq!(ids, [open.pid.id], "v{v}");

        // Every state there is can be asked for.
        for (id, state) in all {
            let got = client.list_transactions(v, &states(&[state])).await;
            assert_eq!(listed(&got, &ours), pairs(&[(id, state)]), "v{v} {state}");
            assert!(got.transactions.iter().all(|t| t.2 == state), "v{v} {state}");
        }
        let got = client
            .list_transactions(v, &states(&["Ongoing", "CompleteAbort"]))
            .await;
        assert_eq!(listed(&got, &ours), pairs(&[all[1], all[3]]), "v{v}");
        // States a transaction of this broker is never seen in, which are still states.
        let quiet = ["PrepareCommit", "PrepareAbort", "PrepareEpochFence", "Dead"];
        let got = client.list_transactions(v, &states(&quiet)).await;
        assert!(got.unknown_states.is_empty(), "v{v}: {:?}", got.unknown_states);
        assert_eq!(listed(&got, &ours), [], "v{v}");

        // A state that is none is reported, and does not widen the answer.
        let got = client
            .list_transactions(v, &states(&["Bogus", "Ongoing", "ongoing", "", "Bogus"]))
            .await;
        let mut unknown = got.unknown_states.clone();
        unknown.sort();
        assert_eq!(unknown, ["", "Bogus", "ongoing"], "v{v}");
        assert_eq!(listed(&got, &ours), pairs(&[all[1]]), "v{v}");
        let got = client.list_transactions(v, &states(&["Bogus"])).await;
        assert_eq!(got.unknown_states, ["Bogus"], "v{v}");
        assert!(got.transactions.is_empty(), "v{v}: {:?}", got.transactions);

        let filters = Filters {
            producer_ids: vec![open.pid.id, idle.pid.id],
            ..Filters::default()
        };
        let got = client.list_transactions(v, &filters).await;
        assert_eq!(listed(&got, &ours), pairs(&[all[0], all[1]]), "v{v}");
        assert_eq!(got.transactions.len(), 2, "v{v}");
        // Both filters must hold.
        let filters = Filters {
            producer_ids: vec![open.pid.id],
            ..states(&["Empty"])
        };
        assert!(client.list_transactions(v, &filters).await.transactions.is_empty());
        let filters = Filters {
            producer_ids: vec![i64::MAX],
            ..Filters::default()
        };
        assert!(client.list_transactions(v, &filters).await.transactions.is_empty());
    }
    broker.stop().await;
}

/// The duration filter, from version 1, keeps transactions that started that long ago.
/// One that has not started anything counts as older than any real one.
#[tokio::test]
async fn transactions_are_listed_by_how_long_they_have_run() {
    let broker = Broker::start().await;
    let idle = Producer::new(&broker, "duration-idle", HIGHEST).await;
    let mut open = Producer::new(&broker, "duration-open", HIGHEST).await;
    open.open().await;
    let mut done = Producer::new(&broker, "duration-done", HIGHEST).await;
    done.open().await;
    assert_eq!(done.end(true).await, 0);
    let mut client = broker.client().await;
    described(&mut client, &done.id, "CompleteCommit").await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let ours = [&*idle.id, &*open.id, &*done.id];
    let all = pairs(&[(&idle.id, "Empty"), (&open.id, "Ongoing"), (&done.id, "CompleteCommit")]);
    for v in [1, 2] {
        for (duration_ms, expected) in [
            (i64::MIN, all.clone()),
            (-1, all.clone()),
            (0, all.clone()),
            (100, all.clone()),
            (3_600_000, pairs(&[(&idle.id, "Empty")])),
            (i64::MAX, Vec::new()),
        ] {
            let filters = Filters {
                duration_ms,
                ..Filters::default()
            };
            let got = client.list_transactions(v, &filters).await;
            assert_eq!(listed(&got, &ours), expected, "v{v} {duration_ms}");
        }
    }
    broker.stop().await;
}

/// The IDs the patterns are tried on, each behind a prefix of this run.
const NAMES: [&str; 17] = [
    "aa", "ab", "a1", "a-", "a&", "a--b", "a~~b", "a&&b", "a.b", "a b", "a\u{b}b", "a\u{e9}", "a\u{661}", "K",
    "\u{212a}", "a{", "a{,2}",
];

/// What a pattern may be answered with.
enum Pattern {
    /// These names, as Apache Kafka answers.
    Selects(&'static [&'static str]),
    /// As Apache Kafka, or refused: Kascada does not take all of Kafka's syntax, and what it
    /// takes it must apply as Kafka does.
    SelectsOrRefused(&'static [&'static str]),
    /// INVALID_REGULAR_EXPRESSION, as Apache Kafka answers.
    Refused,
}

/// Version 2's pattern. `%` stands for the prefix.
#[tokio::test]
async fn transactions_are_listed_by_a_pattern_for_their_id() {
    use Pattern::*;
    const A: &[&str] = &[
        "aa", "ab", "a1", "a-", "a&", "a--b", "a~~b", "a&&b", "a.b", "a b", "a\u{b}b", "a\u{e9}", "a\u{661}", "a{",
        "a{,2}",
    ];
    // "a" and one more character.
    const A_ONE: &[&str] = &["aa", "ab", "a1", "a-", "a&", "a\u{e9}", "a\u{661}", "a{"];
    const NOT_A_DIGIT: &[&str] = &["aa", "ab", "a-", "a&", "a\u{e9}", "a\u{661}", "a{"];
    let cases: &[(&str, Pattern)] = &[
        ("%a.*", Selects(A)),
        ("%aa", Selects(&["aa"])),
        ("%a", Selects(&[])),
        ("a.*", Selects(&[])),
        ("%aa|%ab", Selects(&["aa", "ab"])),
        ("%(aa|ab)", Selects(&["aa", "ab"])),
        ("%(?:a)(?<n>a)", Selects(&["aa"])),
        ("^%a{2}$", Selects(&["aa"])),
        ("\\A%a{1,3}?\\z", Selects(&["aa"])),
        ("%a.", Selects(A_ONE)),
        ("%a\\.b", Selects(&["a.b"])),
        ("%a[.\\-]b?", Selects(&["a-", "a.b"])),
        ("%a[^0-9]", Selects(NOT_A_DIGIT)),
        // Classes that mean the same only in ASCII.
        ("%a\\d", Selects(&["a1"])),
        ("%a\\D", Selects(NOT_A_DIGIT)),
        ("%a[^\\D]", Selects(&["a1"])),
        ("%a\\w", Selects(&["aa", "ab", "a1"])),
        ("%a\\W", Selects(&["a-", "a&", "a\u{e9}", "a\u{661}", "a{"])),
        ("%a[\\w-]", Selects(&["aa", "ab", "a1", "a-"])),
        ("%a\\sb", Selects(&["a b"])),
        ("%a[[:space:]]b", Selects(&["a b", "a\u{b}b"])),
        ("%a\\Sb", Selects(&["a.b", "a\u{b}b"])),
        ("%a[[:digit:]]", Selects(&["a1"])),
        ("(?i)%\\w", Selects(&["K", "\u{212a}"])),
        ("%(?i)k", Selects(&["K", "\u{212a}"])),
        // Ordinary text outside a class.
        ("%a--b", Selects(&["a--b"])),
        ("%a~~b", Selects(&["a~~b"])),
        ("%a&&b", Selects(&["a&&b"])),
        // Syntax the two read differently.
        ("%a[a&&b]", SelectsOrRefused(&["aa", "ab", "a&"])),
        ("%a[a-z--b]", SelectsOrRefused(&["aa", "ab", "a1", "a-"])),
        ("%a[--]", SelectsOrRefused(&["a-"])),
        ("%a[&&]", SelectsOrRefused(&["a&"])),
        // A class that starts with "--" or "]-" starts a range.
        ("%a[--z]", SelectsOrRefused(&["aa", "ab", "a1", "a-"])),
        ("%a[^--a]", SelectsOrRefused(&["ab", "a&", "a{", "a\u{e9}", "a\u{661}"])),
        ("%a[]-a]", SelectsOrRefused(&["aa"])),
        (
            "%a[^]-a]",
            SelectsOrRefused(&["ab", "a1", "a-", "a&", "a{", "a\u{e9}", "a\u{661}"]),
        ),
        ("%a[~~]", SelectsOrRefused(&[])),
        ("%a[[a]]", SelectsOrRefused(&[])),
        ("%a{", SelectsOrRefused(&["a{"])),
        ("%a{,2}", SelectsOrRefused(&["a{,2}"])),
        ("%a{ 2}", SelectsOrRefused(&[])),
        ("%a{2 }", SelectsOrRefused(&[])),
        ("%a{02}", SelectsOrRefused(&[])),
        ("%a\\b.", SelectsOrRefused(&["a-", "a&", "a\u{e9}", "a\u{661}", "a{"])),
        ("%a\\pL", SelectsOrRefused(&["aa", "ab", "a\u{e9}"])),
        ("%a\\x61", SelectsOrRefused(&["aa"])),
        // Broken, or more than Kafka takes.
        ("(", Refused),
        ("%a[", Refused),
        ("%a)", Refused),
        ("%a)(a", Refused),
        ("*a", Refused),
        ("%a**", Refused),
        ("%a*+", Refused),
        ("%a{1}{1}", Refused),
        ("%a{1001}", Refused),
        ("%a[b-a]", Refused),
        ("%(?=a)a", Refused),
        ("%(a)\\1", Refused),
        ("(?x)%a a", Refused),
        ("(?u)%aa", Refused),
        ("(?-u)%aa", Refused),
        ("(?R)%aa", Refused),
        ("%a\\p{Alpha}", Refused),
        ("%a\\p{Letter}", Refused),
        ("%a\\h", Refused),
        ("%a\\u0061", Refused),
    ];
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let prefix = format!("{}:", unique("pattern"));
    for name in NAMES {
        let id = format!("{prefix}{name}");
        client.await_coordinator(&id).await;
        assert_eq!(client.init(4, &id, MINUTE, NO_PID).await.0, 0, "{name:?}");
    }
    let matching = |pattern: &str| Filters {
        pattern: Some(pattern.replace('%', &prefix)),
        ..Filters::default()
    };
    for (pattern, answer) in cases {
        let got = client.list_transactions(2, &matching(pattern)).await;
        let mut names: Vec<&str> = got
            .transactions
            .iter()
            .filter_map(|t| t.0.strip_prefix(&prefix))
            .collect();
        names.sort();
        let invalid = got.error == InvalidRegularExpression.code();
        if invalid {
            assert!(got.transactions.is_empty(), "{pattern}");
        }
        let expected = match answer {
            Refused => None,
            SelectsOrRefused(_) if invalid => None,
            Selects(expected) | SelectsOrRefused(expected) => Some(*expected),
        };
        match expected {
            None => assert!(invalid, "{pattern} selected {names:?}"),
            Some(expected) => {
                let mut expected = expected.to_vec();
                expected.sort();
                assert_eq!(error_name(got.error), "OK", "{pattern}");
                assert_eq!(names, expected, "{pattern}");
            }
        }
    }
    // An empty pattern is no filter.
    let got = client.list_transactions(2, &matching("")).await;
    let ours = got.transactions.iter().filter(|t| t.0.starts_with(&prefix)).count();
    assert_eq!(ours, NAMES.len());
    // A pattern and another filter must both hold.
    let filters = Filters {
        states: vec!["Ongoing".into()],
        ..matching("%.*")
    };
    assert!(client.list_transactions(2, &filters).await.transactions.is_empty());
    broker.stop().await;
}

#[tokio::test]
async fn transactions_are_described() {
    let broker = Broker::start().await;
    let mut p = Producer::new(&broker, "describe", HIGHEST).await;
    let mut client = broker.client().await;
    let d = described(&mut client, &p.id, "Empty").await;
    assert_eq!((d.pid, d.timeout_ms, d.started_ms), (p.pid, MINUTE, -1));
    assert!(d.topics.is_empty());

    let before = now_ms();
    assert_eq!(p.add(&[1, 0]).await, 0);
    let d = described(&mut client, &p.id, "Ongoing").await;
    assert_eq!((d.pid, d.timeout_ms), (p.pid, MINUTE));
    assert!(d.started_ms >= before && d.started_ms <= now_ms(), "{}", d.started_ms);
    assert_eq!(d.topics, [(p.topic.clone(), vec![0, 1])]);

    let started = d.started_ms;
    assert_eq!(p.end(false).await, 0);
    let d = described(&mut client, &p.id, "CompleteAbort").await;
    assert_eq!((d.pid, d.started_ms), (p.pid, started));
    assert!(d.topics.is_empty());

    let (code, next) = p.init(NO_PID).await;
    assert_eq!(code, 0);
    let d = described(&mut client, &p.id, "Empty").await;
    assert_eq!((d.pid, d.started_ms), (next, -1));

    // An ID there is none of, an empty one and a known one, each answered for itself.
    let nobody = unique("nobody");
    client.await_coordinator(&nobody).await;
    let got = client.describe_transactions(&[&nobody, "", &p.id]).await;
    assert_eq!(got.len(), 3);
    for (d, id, error) in [
        (&got[0], &*nobody, Some(TransactionalIdNotFound)),
        (&got[1], "", Some(InvalidRequest)),
        (&got[2], &*p.id, None),
    ] {
        assert_eq!(d.id, id);
        assert_eq!(error_name(d.error), error_name(error.map_or(0, |e| e.code())), "{id:?}");
        if error.is_some() {
            assert_eq!((d.state.as_str(), d.timeout_ms, d.started_ms), ("", 0, 0), "{id:?}");
            assert_eq!(d.pid, Pid { id: 0, epoch: 0 }, "{id:?}");
            assert!(d.topics.is_empty(), "{id:?}");
        }
    }
    // Asking did not make the ID exist.
    let got = client.list_transactions(0, &Filters::default()).await;
    assert_eq!(listed(&got, &[&nobody]), []);
    assert!(client.describe_transactions(&[]).await.is_empty());
    broker.stop().await;
}

/// The producers of one partition.
async fn producers(client: &mut Client, topic: &str, partition: i32) -> Vec<ActiveProducer> {
    let mut got = client.describe_producers(&[(topic, &[partition])]).await;
    assert_eq!(got.len(), 1);
    assert_eq!(error_name(got[0].error), "OK");
    got.remove(0).producers
}

/// Epoch, last sequence, coordinator epoch and where the open transaction starts.
fn state_of(p: &ActiveProducer) -> (i32, i32, i32, i64) {
    (p.epoch, p.last_sequence, p.coordinator_epoch, p.txn_start_offset)
}

#[tokio::test]
async fn the_producers_of_a_partition_are_described() {
    let broker = Broker::start().await;
    let mut p = Producer::new(&broker, "producers", HIGHEST).await;
    let mut client = broker.client().await;
    let topic = p.topic.clone();

    // A partition nothing wrote to, and one a plain producer wrote to.
    assert!(producers(&mut client, &topic, 0).await.is_empty());
    let plain = record_batch(NO_PID, -1, false, "x");
    assert_eq!(client.produce(9, None, &topic, 0, plain).await.0, 0);
    assert!(producers(&mut client, &topic, 0).await.is_empty());

    // An idempotent producer is listed, with no transaction and no marker. Its time is
    // the record's.
    let idempotent = client.init_idempotent().await;
    let records = record_batch(idempotent, 0, false, "x");
    let sent = now_ms();
    assert_eq!(client.produce(9, None, &topic, 1, records).await.0, 0);
    let got = producers(&mut client, &topic, 1).await;
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].producer_id, state_of(&got[0])), (idempotent.id, (0, 0, -1, -1)));
    assert!((got[0].last_timestamp - sent).abs() < 5_000);

    // Added to a transaction, with nothing written yet.
    assert_eq!(p.add(&[0]).await, 0);
    assert!(producers(&mut client, &topic, 0).await.is_empty());

    let long_ago = now_ms() - 3_600_000;
    let records = record_batch_at(p.pid, 0, true, "x", long_ago);
    assert_eq!(client.produce(9, Some(&p.id), &topic, 0, records).await, (0, 1));
    assert_eq!(p.write(0, 1).await.0, 0);
    let records = record_batch_at(p.pid, 2, true, "x", long_ago);
    assert_eq!(client.produce(9, Some(&p.id), &topic, 0, records).await.0, 0);
    let got = producers(&mut client, &topic, 0).await;
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].producer_id, state_of(&got[0])), (p.pid.id, (0, 2, -1, 1)));
    assert_eq!(got[0].last_timestamp, long_ago);

    // The marker closes it.
    let ended = now_ms();
    assert_eq!(p.end(true).await, 0);
    client.await_stable(&topic, 0, 5).await;
    let got = producers(&mut client, &topic, 0).await;
    assert_eq!(state_of(&got[0]), (0, 2, 0, -1));
    assert!(got[0].last_timestamp >= ended - 5_000);

    // The next transaction of the same producer.
    assert_eq!(p.add(&[0]).await, 0);
    assert_eq!(p.write(0, 3).await.0, 0);
    let got = producers(&mut client, &topic, 0).await;
    assert_eq!(state_of(&got[0]), (0, 3, 0, 5));

    // A new producer aborts it: the marker has a higher epoch, and no record has it yet.
    let (code, _) = p.init(NO_PID).await;
    assert_eq!(code, 0);
    client.await_stable(&topic, 0, 7).await;
    let got = producers(&mut client, &topic, 0).await;
    assert!(got[0].epoch > 0);
    assert_eq!((got[0].last_sequence, got[0].txn_start_offset), (-1, -1));
    broker.stop().await;
}

#[tokio::test]
async fn producers_of_a_partition_that_does_not_exist() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let (topic, nowhere) = (unique("there"), unique("nowhere"));
    client.create_topic(&topic, 1).await;
    let got = client
        .describe_producers(&[(&topic, &[0, 7, -1]), (&nowhere, &[0]), ("not a topic", &[0])])
        .await;
    let answers: Vec<_> = got
        .iter()
        .map(|p| (p.topic.as_str(), p.partition, error_name(p.error), p.message.is_some()))
        .collect();
    let row = |t, n, e: Option<ResponseError>, message| (t, n, error_name(e.map_or(0, |e| e.code())), message);
    let unknown = Some(UnknownTopicOrPartition);
    assert_eq!(
        answers,
        [
            row(&*topic, 0, None, false),
            row(&*topic, 7, unknown, false),
            row(&*topic, -1, unknown, false),
            row(&*nowhere, 0, unknown, true),
            row("not a topic", 0, Some(InvalidTopicException), true),
        ]
    );
    // Asking did not create the topic.
    let got = client.describe_producers(&[(&nowhere, &[0])]).await;
    assert_eq!(error_name(got[0].error), error_name(UnknownTopicOrPartition.code()));
    broker.stop().await;
}

// Consumer offsets in a transaction.

/// The request versions of one run. Before version 3, TxnOffsetCommit names no member.
#[derive(Clone, Copy, Debug)]
struct OffsetVersions {
    add_offsets: i16,
    commit: i16,
    end: i16,
}

const OFFSETS: [OffsetVersions; 2] = [
    OffsetVersions {
        add_offsets: 0,
        commit: 0,
        end: 0,
    },
    OffsetVersions {
        add_offsets: 3,
        commit: 3,
        end: 3,
    },
];

/// The OffsetFetch versions: the oldest offered, and the only one that has
/// `require_stable`.
const OLD_FETCH: i16 = 1;
const STABLE_FETCH: i16 = 7;

/// A transactional producer and a consumer group it commits for.
struct Copier {
    client: Client,
    id: String,
    group: String,
    topic: String,
    pid: Pid,
    v: OffsetVersions,
}

impl Copier {
    async fn new(broker: &Broker, case: &str, v: OffsetVersions) -> Copier {
        Copier::with_timeout(broker, case, v, MINUTE).await
    }

    async fn with_timeout(broker: &Broker, case: &str, v: OffsetVersions, timeout_ms: i32) -> Copier {
        let (id, group, topic) = (unique(case), unique(case), unique(case));
        let mut client = broker.client().await;
        client.create_topic(&topic, 2).await;
        client.await_coordinator(&id).await;
        client.await_group_coordinator(&group).await;
        let (code, pid) = client.init(4, &id, timeout_ms, NO_PID).await;
        assert_eq!(error_name(code), "OK", "{v:?}");
        Copier {
            client,
            id,
            group,
            topic,
            pid,
            v,
        }
    }

    async fn add_offsets_as(&mut self, pid: Pid) -> i16 {
        self.client
            .add_offsets(self.v.add_offsets, &self.id, pid, &self.group)
            .await
    }

    async fn add_offsets(&mut self) {
        assert_code(self.add_offsets_as(self.pid).await, None, self.v);
    }

    async fn commit_as(
        &mut self,
        id: &str,
        pid: Pid,
        group: &str,
        member: &Member,
        offsets: &[(i32, i64)],
    ) -> Vec<String> {
        let topic = self.topic.clone();
        let offsets: Vec<_> = offsets.iter().map(|&(p, o)| (topic.as_str(), p, o)).collect();
        let codes = self
            .client
            .txn_commit(self.v.commit, id, pid, group, member, &offsets)
            .await;
        codes.into_iter().map(error_name).collect()
    }

    /// TxnOffsetCommit of (partition, offset) by this producer for its group.
    async fn commit(&mut self, member: &Member, offsets: &[(i32, i64)]) -> Vec<String> {
        let (id, group) = (self.id.clone(), self.group.clone());
        self.commit_as(&id, self.pid, &group, member, offsets).await
    }

    /// Commit one offset of partition 0 as a program that names no member.
    async fn offer(&mut self, offset: i64) -> Vec<String> {
        self.commit(&Member::none(), &[(0, offset)]).await
    }

    async fn end(&mut self, commit: bool) {
        let code = self.client.end(self.v.end, &self.id, self.pid, commit).await;
        assert_code(code, None, self.v);
    }

    /// The offset and error of partitions 0 and 1, asked by name.
    async fn positions(&mut self, version: i16, require_stable: bool) -> [(i64, String); 2] {
        let (group, topic) = (self.group.clone(), self.topic.clone());
        let asked = [(topic.as_str(), 0), (topic.as_str(), 1)];
        let (code, got) = self.client.offsets(version, &group, Some(&asked), require_stable).await;
        assert_eq!(error_name(code), "OK");
        [0, 1].map(|n| (got[n].offset, error_name(got[n].code)))
    }

    /// Every position the group has, as (partition, offset, error).
    async fn all(&mut self, require_stable: bool) -> Vec<(i32, i64, String)> {
        let group = self.group.clone();
        let (code, got) = self.client.offsets(STABLE_FETCH, &group, None, require_stable).await;
        assert_eq!(error_name(code), "OK");
        got.into_iter()
            .map(
                |Position {
                     partition,
                     offset,
                     code,
                     ..
                 }| (partition, offset, error_name(code)),
            )
            .collect()
    }

    /// The positions once nothing waits any more. A broker that answers a commit before
    /// its markers are written gets there a little after its answer.
    async fn settled(&mut self) -> [(i64, String); 2] {
        let deadline = std::time::Instant::now() + PATIENCE;
        loop {
            let got = self.positions(STABLE_FETCH, true).await;
            if got.iter().all(|p| p.1 == "OK") {
                return got;
            }
            assert!(std::time::Instant::now() < deadline, "{got:?}");
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        }
    }
}

fn at(offset: i64) -> (i64, String) {
    (offset, "OK".into())
}

fn waiting() -> (i64, String) {
    (-1, error_name(UnstableOffsetCommit.code()))
}

fn errors(expected: &[ResponseError]) -> Vec<String> {
    expected.iter().map(|e| error_name(e.code())).collect()
}

const OK: &str = "OK";

#[tokio::test]
async fn offsets_wait_for_the_commit_and_an_abort_drops_them() {
    let broker = Broker::start().await;
    for v in OFFSETS {
        let mut c = Copier::new(&broker, "wait", v).await;
        c.add_offsets().await;
        // Adding the group again changes nothing.
        c.add_offsets().await;
        assert_eq!(c.commit(&Member::none(), &[(0, 5), (1, 7)]).await, [OK, OK], "{v:?}");
        for version in [OLD_FETCH, STABLE_FETCH] {
            assert_eq!(c.positions(version, false).await, [at(-1), at(-1)], "{v:?}");
        }
        assert_eq!(c.positions(STABLE_FETCH, true).await, [waiting(), waiting()], "{v:?}");
        // A partition with no position yet is not listed among all the group has.
        assert_eq!(c.all(true).await, [], "{v:?}");
        c.end(true).await;
        assert_eq!(c.settled().await, [at(5), at(7)], "{v:?}");

        c.add_offsets().await;
        assert_eq!(c.offer(8).await, [OK], "{v:?}");
        assert_eq!(c.positions(STABLE_FETCH, false).await, [at(5), at(7)], "{v:?}");
        assert_eq!(c.positions(STABLE_FETCH, true).await, [waiting(), at(7)], "{v:?}");
        let waits = (0, -1, error_name(UnstableOffsetCommit.code()));
        assert_eq!(c.all(true).await, [waits, (1, 7, OK.into())], "{v:?}");
        assert_eq!(c.all(false).await, [(0, 5, OK.into()), (1, 7, OK.into())], "{v:?}");
        c.end(false).await;
        assert_eq!(c.settled().await, [at(5), at(7)], "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn an_ordinary_commit_made_while_offsets_wait_is_newer() {
    let broker = Broker::start().await;
    for v in OFFSETS {
        let mut c = Copier::new(&broker, "newer", v).await;
        c.add_offsets().await;
        assert_eq!(c.commit(&Member::none(), &[(0, 20), (1, 21)]).await, [OK, OK], "{v:?}");
        let (group, topic) = (c.group.clone(), c.topic.clone());
        let code = c.client.commit_offset(&group, &Member::none(), &topic, 0, 30).await;
        assert_code(code, None, v);
        c.end(true).await;
        assert_eq!(c.settled().await, [at(30), at(21)], "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn offsets_without_their_group_in_an_open_transaction() {
    let broker = Broker::start().await;
    for v in OFFSETS {
        let mut c = Copier::new(&broker, "not-added", v).await;
        let refused = errors(&[InvalidTxnState]);
        assert_eq!(c.offer(1).await, refused, "{v:?}: nothing open");
        // A transaction that has a partition, and not the group.
        let (id, topic) = (c.id.clone(), c.topic.clone());
        assert_eq!(c.client.add(3, &id, c.pid, &topic, &[0]).await, 0);
        assert_eq!(c.offer(1).await, refused, "{v:?}: not added");
        c.add_offsets().await;
        let (id, other) = (c.id.clone(), unique("other"));
        c.client.await_group_coordinator(&other).await;
        let wrong = c.commit_as(&id, c.pid, &other, &Member::none(), &[(0, 1)]).await;
        assert_eq!(wrong, refused, "{v:?}: another group");
        c.end(true).await;
        c.client.await_stable(&topic, 0, 1).await;
        assert_eq!(c.offer(1).await, refused, "{v:?}: after the commit");
        assert_eq!(c.settled().await, [at(-1), at(-1)], "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn offsets_from_the_wrong_producer() {
    let broker = Broker::start().await;
    for v in OFFSETS {
        let mut c = Copier::new(&broker, "wrong-producer", v).await;
        c.add_offsets().await;
        let (pid, group, nobody) = (c.pid, c.group.clone(), unique("nobody"));
        c.client.await_coordinator(&nobody).await;
        let wrong = Pid {
            id: pid.id + 1_000_000,
            ..pid
        };
        let none = Member::none();
        // Before any offsets are stored: Apache Kafka checks a producer only until it
        // has accepted something from it.
        for (id, pid, expected) in [
            (nobody.as_str(), pid, InvalidProducerIdMapping),
            (c.id.clone().as_str(), wrong, InvalidProducerIdMapping),
            ("", pid, InvalidRequest),
        ] {
            let got = c.commit_as(id, pid, &group, &none, &[(0, 1)]).await;
            assert_eq!(got, errors(&[expected]), "{v:?} {id:?} {pid:?}");
            let added = c.client.add_offsets(v.add_offsets, id, pid, &group).await;
            assert_code(added, Some(expected), v);
        }

        // A new producer takes over, which aborts the transaction.
        assert_eq!(c.offer(9).await, [OK], "{v:?}");
        let id = c.id.clone();
        let (code, new) = c.client.init(4, &id, MINUTE, NO_PID).await;
        assert_code(code, None, v);
        assert_code(c.add_offsets_as(pid).await, fenced(v.add_offsets, 1), v);
        assert_eq!(c.offer(1).await, errors(&[InvalidProducerEpoch]), "{v:?}");
        // With a transaction of the new producer open, too.
        assert_code(c.add_offsets_as(new).await, None, v);
        assert_eq!(c.offer(1).await, errors(&[InvalidProducerEpoch]), "{v:?}");
        let code = c.client.end(v.end, &id, new, false).await;
        assert_code(code, None, v);
        assert_eq!(c.settled().await, [at(-1), at(-1)], "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn offsets_for_an_empty_group_or_a_missing_topic() {
    let broker = Broker::start().await;
    for v in OFFSETS {
        let mut c = Copier::new(&broker, "odd", v).await;
        let (id, pid) = (c.id.clone(), c.pid);
        let added = c.client.add_offsets(v.add_offsets, &id, pid, "").await;
        assert_code(added, None, v);
        let got = c.commit_as(&id, pid, "", &Member::none(), &[(0, 1)]).await;
        assert_eq!(got, errors(&[InvalidGroupId]), "{v:?}");
        c.end(false).await;

        // A partition that does not exist is refused by itself, before anything else
        // is looked at. The others are taken.
        let stranger = Member {
            id: "nobody".into(),
            generation: 3,
        };
        let missing = errors(&[UnknownTopicOrPartition]);
        assert_eq!(c.commit(&stranger, &[(7, 1)]).await, missing, "{v:?}: nothing open");
        c.add_offsets().await;
        let got = c.commit(&Member::none(), &[(7, 1), (1, 3)]).await;
        assert_eq!(got, [missing[0].as_str(), OK], "{v:?}");
        let nowhere = unique("nowhere");
        let group = c.group.clone();
        let codes = c
            .client
            .txn_commit(v.commit, &id, pid, &group, &Member::none(), &[(&nowhere, 0, 1)])
            .await;
        assert_eq!(codes.into_iter().map(error_name).collect::<Vec<_>>(), missing, "{v:?}");
        c.end(true).await;
        assert_eq!(c.settled().await, [at(-1), at(3)], "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_commit_that_names_no_member_in_a_group_with_members() {
    let broker = Broker::start().await;
    for v in OFFSETS {
        let mut c = Copier::new(&broker, "unnamed", v).await;
        let group = c.group.clone();
        let mut consumer = broker.client().await;
        consumer.join(&group).await;
        c.add_offsets().await;
        assert_eq!(c.offer(4).await, [OK], "{v:?}");
        c.end(true).await;
        assert_eq!(c.settled().await, [at(4), at(-1)], "{v:?}");
    }
    broker.stop().await;
}

/// Only versions 3 and later name a member.
#[tokio::test]
async fn who_may_commit_the_offsets_of_a_group() {
    let broker = Broker::start().await;
    let v = OFFSETS[1];
    let mut c = Copier::new(&broker, "members", v).await;
    let group = c.group.clone();
    let mut consumer = broker.client().await;
    let mut member = consumer.join(&group).await;
    c.add_offsets().await;

    let named = |id: &str, generation| Member {
        id: id.into(),
        generation,
    };
    let (id, now) = (member.id.clone(), member.generation);
    for (case, who, expected) in [
        ("the member", member.clone(), None),
        ("an unknown member", named("nobody", now), Some(UnknownMemberId)),
        ("an old generation", named(&id, now - 1), Some(IllegalGeneration)),
        ("a later generation", named(&id, now + 1), Some(IllegalGeneration)),
        ("a member with no generation", named(&id, -1), Some(IllegalGeneration)),
        ("a generation with no member", named("", now), Some(UnknownMemberId)),
        (
            "an unknown member, no generation",
            named("nobody", -1),
            Some(UnknownMemberId),
        ),
    ] {
        let got = c.commit(&who, &[(0, 1)]).await;
        let expected = expected.map_or_else(|| vec![OK.to_string()], |e| errors(&[e]));
        assert_eq!(got, expected, "{case}");
    }

    // A second consumer joins: the group waits for the first to join again. Neither
    // this nor the wait for the assignments is a reason to refuse.
    let mut second = broker.client().await;
    let first = second.send(4, Client::join_request(&group, "")).await;
    let other = first.member_id.to_string();
    second.write(4, Client::join_request(&group, &other)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let heartbeat = {
        let mut req = kafka_protocol::messages::HeartbeatRequest::default();
        req.group_id = kafka_protocol::messages::GroupId(support::wire::string(&group));
        req.member_id = support::wire::string(&member.id);
        req.generation_id = member.generation;
        consumer.send(2, req).await.error_code
    };
    assert_eq!(error_name(heartbeat), error_name(RebalanceInProgress.code()));
    assert_eq!(c.commit(&member, &[(0, 2)]).await, [OK], "while members join");
    let joined = consumer.send(4, Client::join_request(&group, &member.id)).await;
    let old = member.generation;
    member.generation = joined.generation_id;
    assert_eq!(c.commit(&member, &[(0, 3)]).await, [OK], "before the assignments");
    let got = c.commit(&named(&member.id, old), &[(0, 99)]).await;
    assert_eq!(got, errors(&[IllegalGeneration]), "the generation before");

    // Both leave, and the group is empty.
    consumer.leave(&group, &member).await;
    consumer.leave(&group, &named(&other, 0)).await;
    // Long enough for Kascada to drop a group that has no members.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let got = c.commit(&member, &[(0, 99)]).await;
    assert_eq!(got, errors(&[UnknownMemberId]), "a removed member");
    assert_eq!(c.offer(4).await, [OK], "no member, no members");

    // A group that no consumer has ever joined.
    let (id, ghost) = (c.id.clone(), unique("ghost"));
    c.client.await_group_coordinator(&ghost).await;
    assert_code(c.client.add_offsets(v.add_offsets, &id, c.pid, &ghost).await, None, v);
    let got = c.commit_as(&id, c.pid, &ghost, &named("x", 1), &[(0, 1)]).await;
    assert_eq!(got, errors(&[IllegalGeneration]), "a generation of nothing");
    let got = c.commit_as(&id, c.pid, &ghost, &named("x", -1), &[(0, 1)]).await;
    assert_eq!(got, [OK], "no generation");

    c.end(true).await;
    // The refused commits stored nothing.
    assert_eq!(c.settled().await, [at(4), at(-1)]);
    broker.stop().await;
}

#[tokio::test]
async fn a_transaction_that_has_only_offsets_times_out() {
    let broker = Broker::start().await;
    // Opened together, so that both versions wait out one timeout.
    let mut copiers = Vec::new();
    for v in OFFSETS {
        let mut c = Copier::with_timeout(&broker, "offsets-timeout", v, 1_000).await;
        c.add_offsets().await;
        assert_eq!(c.offer(5).await, [OK], "{v:?}");
        copiers.push(c);
    }
    for mut c in copiers {
        let v = c.v;
        assert_eq!(c.settled().await, [at(-1), at(-1)], "{v:?}");
        let (id, pid) = (c.id.clone(), c.pid);
        assert_code(c.client.end(v.end, &id, pid, true).await, fenced(v.end, 1), v);
        assert_eq!(c.offer(5).await, errors(&[InvalidProducerEpoch]), "{v:?}");
        assert_code(c.add_offsets_as(pid).await, fenced(v.add_offsets, 1), v);
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_transaction_that_has_only_offsets_is_listed_and_described() {
    let broker = Broker::start().await;
    let mut c = Copier::new(&broker, "offsets-shown", OFFSETS[1]).await;
    let mut client = broker.client().await;
    let before = now_ms();
    c.add_offsets().await;
    assert_eq!(c.offer(5).await, [OK]);

    let d = described(&mut client, &c.id, "Ongoing").await;
    assert_eq!(d.pid, c.pid);
    assert!(d.started_ms >= before && d.started_ms <= now_ms(), "{}", d.started_ms);
    // Kafka shows the group as a partition of its offsets topic. Kascada has no such
    // topic, and neither has any other partition to show.
    assert!(d.topics.iter().all(|t| t.0 == "__consumer_offsets"), "{:?}", d.topics);
    for v in LIST_VERSIONS {
        let got = client.list_transactions(v, &states(&["Ongoing"])).await;
        assert_eq!(listed(&got, &[&c.id]), pairs(&[(&c.id, "Ongoing")]), "v{v}");
    }

    c.end(true).await;
    described(&mut client, &c.id, "CompleteCommit").await;
    let got = client.list_transactions(0, &Filters::default()).await;
    assert_eq!(listed(&got, &[&c.id]), pairs(&[(&c.id, "CompleteCommit")]));
    broker.stop().await;
}
