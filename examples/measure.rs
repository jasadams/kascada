//! How fast ordinary produce and fetch are on two builds of Kascada, and how long a
//! commit takes on the second.
//!
//! ```sh
//! cargo run --release --example measure -- OLD_BINARY NEW_BINARY [ROUNDS RECORDS COMMITS]
//! ```
//!
//! Each round starts each binary on an empty data directory, one after the other, and
//! swaps their order every round, so that a change in the machine's load falls on both.

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::{ClientConfig, FromClientConfig};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const PARTITIONS: i32 = 4;
const TIMEOUT: Duration = Duration::from_secs(60);

struct Broker {
    process: Child,
    address: String,
    _dir: tempfile::TempDir,
}

impl Broker {
    fn start(binary: &str) -> Broker {
        let dir = tempfile::tempdir().unwrap();
        // A port that was free a moment ago.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let address = format!("127.0.0.1:{port}");
        let process = Command::new(binary)
            .args(["serve", "--listener", &format!("{address}={address}"), "--data-dir"])
            .arg(dir.path())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let broker = Broker {
            process,
            address,
            _dir: dir,
        };
        let deadline = Instant::now() + TIMEOUT;
        while !Command::new(binary)
            .args(["probe", &broker.address])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
        {
            assert!(Instant::now() < deadline, "{binary} did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
        broker
    }

    fn client<C: FromClientConfig>(&self, extra: &[(&str, &str)]) -> C {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", &self.address);
        for (key, value) in extra {
            config.set(*key, *value);
        }
        config.create().unwrap()
    }

    async fn create_topic(&self, name: &str, partitions: i32) {
        let admin: AdminClient<DefaultClientContext> = self.client(&[]);
        let topic = NewTopic::new(name, partitions, TopicReplication::Fixed(1));
        let created = admin.create_topics([&topic], &AdminOptions::new()).await.unwrap();
        assert!(created[0].is_ok(), "{:?}", created[0]);
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Records per second, producing and then fetching `records` records of 100 bytes.
async fn ordinary(binary: &str, records: usize) -> (f64, f64) {
    let broker = Broker::start(binary);
    broker.create_topic("speed", PARTITIONS).await;
    let producer: BaseProducer = broker.client(&[("queue.buffering.max.messages", "10000000")]);
    let value = [b'x'; 100];
    let started = Instant::now();
    for n in 0..records {
        let record = BaseRecord::<(), _>::to("speed")
            .partition(n as i32 % PARTITIONS)
            .payload(&value[..]);
        producer.send(record).map_err(|(e, _)| e).unwrap();
    }
    producer.flush(TIMEOUT).unwrap();
    assert_eq!(producer.in_flight_count(), 0);
    let produce = records as f64 / started.elapsed().as_secs_f64();

    // The client pauses a partition once enough records are waiting in its queue, by default
    // for a whole second. That pause, not the broker, would set the time to read.
    let consumer: BaseConsumer = broker.client(&[
        ("group.id", "speed"),
        ("enable.auto.commit", "false"),
        ("fetch.queue.backoff.ms", "0"),
    ]);
    let mut assignment = TopicPartitionList::new();
    for partition in 0..PARTITIONS {
        assignment
            .add_partition_offset("speed", partition, Offset::Beginning)
            .unwrap();
    }
    let started = Instant::now();
    consumer.assign(&assignment).unwrap();
    let mut read = 0;
    while read < records {
        assert!(started.elapsed() < TIMEOUT, "read {read} of {records}");
        if let Some(message) = consumer.poll(Duration::from_millis(100)) {
            message.unwrap();
            read += 1;
        }
    }
    (produce, records as f64 / started.elapsed().as_secs_f64())
}

/// The median time in milliseconds to commit a transaction over `partitions` partitions,
/// once its records are stored.
async fn commit_time(binary: &str, partitions: i32, commits: usize) -> f64 {
    let broker = Broker::start(binary);
    broker.create_topic("commits", partitions).await;
    let producer: BaseProducer = broker.client(&[("transactional.id", "measure")]);
    producer.init_transactions(TIMEOUT).unwrap();
    let times = (0..commits)
        .map(|_| {
            producer.begin_transaction().unwrap();
            for partition in 0..partitions {
                let record = BaseRecord::<(), str>::to("commits").partition(partition).payload("x");
                producer.send(record).map_err(|(e, _)| e).unwrap();
            }
            producer.flush(TIMEOUT).unwrap();
            let started = Instant::now();
            producer.commit_transaction(TIMEOUT).unwrap();
            started.elapsed().as_secs_f64() * 1000.0
        })
        .collect();
    median(times)
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [old, new, rest @ ..] = &args[..] else {
        panic!("usage: measure OLD_BINARY NEW_BINARY [ROUNDS RECORDS COMMITS]");
    };
    let number = |i: usize, default: usize| rest.get(i).map_or(default, |n| n.parse().unwrap());
    let (rounds, records, commits) = (number(0, 10), number(1, 1_000_000), number(2, 200));

    let binaries = [old, new];
    // Produce and fetch rates of each round, for each binary.
    let mut produced = [Vec::new(), Vec::new()];
    let mut fetched = [Vec::new(), Vec::new()];
    for round in 0..rounds {
        for which in if round % 2 == 0 { [0, 1] } else { [1, 0] } {
            let (produce, fetch) = ordinary(binaries[which], records).await;
            produced[which].push(produce);
            fetched[which].push(fetch);
            println!(
                "round {round} {}: produce {produce:.0}/s, fetch {fetch:.0}/s",
                ["old", "new"][which]
            );
        }
    }
    for (name, values) in [("produce", produced), ("fetch", fetched)] {
        let [old, new] = values.map(median);
        println!(
            "median {name}: old {old:.0}/s, new {new:.0}/s ({:+.1}%)",
            (new / old - 1.0) * 100.0
        );
    }
    for partitions in [1, 12, 50] {
        let time = commit_time(new, partitions, commits).await;
        println!("commit over {partitions} partitions: {time:.1} ms (median of {commits})");
    }
}
