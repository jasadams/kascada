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
use kascada::{BrokerConfig, Listener, RunningBroker};
use support::wire::{Client, NO_PID, PATIENCE, Pid, error_name, record_batch};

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
        let running = kascada::start(BrokerConfig::new(dir.path().to_path_buf(), vec![listener]))
            .await
            .unwrap();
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
fn assert_code(code: i16, expected: Option<ResponseError>, v: Versions) {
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
