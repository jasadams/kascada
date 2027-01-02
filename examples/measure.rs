//! What ordinary produce and fetch cost on two builds of Kascada, and what transactions cost
//! on the second. Linux only.
//!
//! ```sh
//! cargo run --release --example measure -- OLD_BINARY NEW_BINARY clients RECORDS
//! cargo run --release --example measure -- OLD_BINARY NEW_BINARY run ROUNDS RECORDS CLIENTS COMMITS
//! ```
//!
//! `clients` shows the rates with 1 to 4 clients. While more clients give a higher rate, the
//! client is what is being measured. `run` is the measurement. Each case starts a broker on an
//! empty data directory, and the order is turned round every round, so that a change in the
//! machine's load falls on all cases.
//!
//! The processor time the broker uses for a million records does not depend on how fast the
//! client is.

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::{ClientConfig, FromClientConfig};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use std::process::{Child, Command, Stdio};
use std::sync::Barrier;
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

impl Broker {
    /// Processor seconds the broker has used. Linux only.
    fn cpu(&self) -> f64 {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.process.id())).unwrap();
        let fields: Vec<&str> = stat.rsplit(") ").next().unwrap().split(' ').collect();
        // User and system time, in hundredths of a second.
        (fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap()) / 100.0
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// How records are sent: on their own, or this many in each transaction.
#[derive(Clone, Copy)]
enum Mode {
    Plain,
    Transactions(usize),
}

/// A rate in records per second, and the broker's processor seconds for a million records.
#[derive(Clone, Copy)]
struct Cost {
    rate: f64,
    cpu: f64,
}

/// Run `work` in `clients` threads at once, once each has made its client with `connect`.
fn timed<T>(
    broker: &Broker,
    records: usize,
    clients: usize,
    connect: impl Fn(usize) -> T + Sync,
    work: impl Fn(T) + Sync,
) -> Cost {
    let ready = Barrier::new(clients + 1);
    let (started, cpu) = std::thread::scope(|scope| {
        for n in 0..clients {
            let (ready, connect, work) = (&ready, &connect, &work);
            scope.spawn(move || {
                let client = connect(n);
                ready.wait();
                work(client);
            });
        }
        ready.wait();
        (Instant::now(), broker.cpu())
    });
    Cost {
        rate: records as f64 / started.elapsed().as_secs_f64(),
        cpu: (broker.cpu() - cpu) * 1e6 / records as f64,
    }
}

fn send(producer: &BaseProducer, n: usize, value: &[u8]) {
    let mut record = BaseRecord::<(), _>::to("speed")
        .partition(n as i32 % PARTITIONS)
        .payload(value);
    while let Err((error, back)) = producer.send(record) {
        let full = KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull);
        assert_eq!(error, full);
        producer.poll(Duration::from_millis(1));
        record = back;
    }
}

/// Wait until every record is stored. `flush` and `commit_transaction` call the client's
/// `poll`, which always waits for its whole time, 100 ms, even when the answers arrive
/// sooner. That wait, not the broker, would set the rate of small transactions.
fn drain(producer: &BaseProducer) {
    let deadline = Instant::now() + TIMEOUT;
    while let Err(error) = producer.flush(Duration::from_millis(1)) {
        assert_eq!(error, KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut));
        assert!(Instant::now() < deadline, "records were not stored in time");
    }
}

/// Produce and then fetch `records` records of 100 bytes, split between the clients.
async fn throughput(binary: &str, mode: Mode, records: usize, clients: usize) -> (Cost, Cost) {
    let broker = Broker::start(binary);
    broker.create_topic("speed", PARTITIONS).await;
    let value = [b'x'; 100];
    let each = records / clients;
    let records = each * clients;
    let produce = timed(
        &broker,
        records,
        clients,
        |n| {
            // The same settings in both modes: a transactional client always has these.
            let mut config = vec![("enable.idempotence", "true")];
            let id = format!("measure-{n}");
            if let Mode::Transactions(_) = mode {
                config.push(("transactional.id", &id));
            }
            let producer: BaseProducer = broker.client(&config);
            producer.client().fetch_metadata(Some("speed"), TIMEOUT).unwrap();
            if let Mode::Transactions(_) = mode {
                producer.init_transactions(TIMEOUT).unwrap();
            }
            producer
        },
        |producer| {
            match mode {
                Mode::Plain => (0..each).for_each(|n| send(&producer, n, &value)),
                Mode::Transactions(size) => {
                    for first in (0..each).step_by(size) {
                        producer.begin_transaction().unwrap();
                        (first..each.min(first + size)).for_each(|n| send(&producer, n, &value));
                        drain(&producer);
                        producer.commit_transaction(TIMEOUT).unwrap();
                    }
                }
            }
            drain(&producer);
            assert_eq!(producer.in_flight_count(), 0);
        },
    );

    // Every client reads the whole topic. A client pauses a partition once enough records are
    // waiting in its queue, by default for a whole second. That pause, not the broker, would
    // set the time to read.
    let fetch = timed(
        &broker,
        records * clients,
        clients,
        |_| {
            let consumer: BaseConsumer = broker.client(&[
                ("group.id", "speed"),
                ("enable.auto.commit", "false"),
                ("isolation.level", "read_committed"),
                ("fetch.queue.backoff.ms", "0"),
            ]);
            consumer.fetch_metadata(Some("speed"), TIMEOUT).unwrap();
            consumer
        },
        |consumer| {
            let mut assignment = TopicPartitionList::new();
            for partition in 0..PARTITIONS {
                assignment
                    .add_partition_offset("speed", partition, Offset::Beginning)
                    .unwrap();
            }
            consumer.assign(&assignment).unwrap();
            let started = Instant::now();
            let mut read = 0;
            while read < records {
                assert!(started.elapsed() < TIMEOUT, "read {read} of {records}");
                if let Some(message) = consumer.poll(Duration::from_millis(100)) {
                    message.unwrap();
                    read += 1;
                }
            }
        },
    );
    (produce, fetch)
}

fn show(name: &str, (produce, fetch): (Cost, Cost)) {
    println!(
        "{name}: produce {:.0}/s, {:.2} cpu s per million; fetch {:.0}/s, {:.2} cpu s per million",
        produce.rate, produce.cpu, fetch.rate, fetch.cpu
    );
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
    let [old, new, what, numbers @ ..] = &args[..] else {
        panic!("usage: see the top of examples/measure.rs");
    };
    let numbers: Vec<usize> = numbers.iter().map(|n| n.parse().unwrap()).collect();
    match (&what[..], &numbers[..]) {
        ("clients", &[records]) => {
            for clients in 1..=4 {
                show(
                    &format!("{clients} clients, plain"),
                    throughput(new, Mode::Plain, records, clients).await,
                );
            }
        }
        ("run", &[rounds, records, clients, commits]) => {
            run(old, new, rounds, records, clients).await;
            for partitions in [1, 12, 50] {
                let time = commit_time(new, partitions, commits).await;
                println!("commit over {partitions} partitions: {time:.1} ms (median of {commits})");
            }
        }
        _ => panic!("usage: see the top of examples/measure.rs"),
    }
}

async fn run(old: &str, new: &str, rounds: usize, records: usize, clients: usize) {
    let cases = [
        ("old, plain", old, Mode::Plain),
        ("new, plain", new, Mode::Plain),
        ("new, 1000 in a transaction", new, Mode::Transactions(1_000)),
        ("new, 10000 in a transaction", new, Mode::Transactions(10_000)),
    ];
    let mut results = cases.map(|_| Vec::new());
    for round in 0..rounds {
        let mut order: Vec<usize> = (0..cases.len()).collect();
        if round % 2 == 1 {
            order.reverse();
        }
        for which in order {
            let (name, binary, mode) = cases[which];
            // Small transactions are many times slower, and need fewer records for a run as long.
            let records = match mode {
                Mode::Transactions(1_000) => records / 10,
                _ => records,
            };
            let costs = throughput(binary, mode, records, clients).await;
            show(&format!("round {round} {name}"), costs);
            results[which].push(costs);
        }
    }
    for ((name, ..), costs) in cases.iter().zip(&results) {
        let of = |value: fn(&(Cost, Cost)) -> f64| median(costs.iter().map(value).collect());
        show(
            &format!("median {name}"),
            (
                Cost {
                    rate: of(|c| c.0.rate),
                    cpu: of(|c| c.0.cpu),
                },
                Cost {
                    rate: of(|c| c.1.rate),
                    cpu: of(|c| c.1.cpu),
                },
            ),
        );
    }
}
