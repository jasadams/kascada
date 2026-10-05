//! Diagnostic surrogate: delivery timing followed by independent Kafka verification.
//! This does not replace the unchanged Arcstream producer or prove power-loss durability.
use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, ValueEnum};
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use rdkafka::client::ClientContext;
use rdkafka::producer::future_producer::Delivery;
use rdkafka::statistics::Statistics;
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode},
    producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer},
    util::get_rdkafka_version,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Serial,
    Bulk,
}
#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
enum Compression {
    None,
    Lz4,
}

#[derive(Debug, Parser, Serialize)]
#[command(about = "Bounded Kafka surrogate; verify only after production timing ends")]
struct Args {
    #[arg(long)]
    brokers: String,
    #[arg(long)]
    topic: String,
    #[arg(long)]
    run_id: String,
    #[arg(long, value_enum, default_value = "serial")]
    mode: Mode,
    #[arg(long, default_value_t = 10000)]
    records: usize,
    #[arg(long, default_value_t = 1024)]
    payload_bytes: usize,
    #[arg(long, default_value_t = 3)]
    partitions: i32,
    /// Fraction forced to partition zero; remainder is uniform (also includes zero).
    #[arg(long, default_value_t = 0.0)]
    skew: f64,
    #[arg(long, value_enum, default_value = "none")]
    compression: Compression,
    /// Defaults to 5 for serial, 100 for bulk.
    #[arg(long)]
    linger_ms: Option<u32>,
    #[arg(long, default_value_t = 1000000)]
    batch_size: usize,
    #[arg(long, default_value_t = 5000)]
    message_timeout_ms: u32,
    #[arg(long, default_value_t = 10000)]
    max_inflight: usize,
    /// Application payload+key admission budget; librdkafka overhead is additional.
    #[arg(long, default_value_t = 67108864)]
    max_queue_bytes: usize,
    #[arg(long, default_value_t = 60)]
    verify_timeout_secs: u64,
    #[arg(long)]
    verify_only: bool,
}
impl Args {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=1_000_000).contains(&self.records),
            "records must be 1..=1,000,000"
        );
        ensure!(
            (128..=16 * 1024 * 1024).contains(&self.payload_bytes),
            "payload-bytes must be 128..=16MiB"
        );
        ensure!(
            (1..=4096).contains(&self.partitions),
            "partitions must be 1..=4096"
        );
        ensure!(
            self.skew.is_finite() && (0.0..=1.0).contains(&self.skew),
            "skew must be 0..=1"
        );
        ensure!(
            !self.run_id.is_empty()
                && self.run_id.len() <= 64
                && self
                    .run_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "run-id must be 1..64 ASCII alphanumeric/-/_ characters"
        );
        ensure!(
            (1..=1_000_000).contains(&self.max_inflight),
            "invalid max-inflight"
        );
        ensure!(
            self.max_queue_bytes <= 1024 * 1024 * 1024
                && self.max_queue_bytes >= self.payload_bytes + 16,
            "queue budget must fit one record+key and be <=1GiB"
        );
        ensure!(
            self.batch_size > 0 && self.batch_size <= 100 * 1024 * 1024,
            "batch-size must be 1..=100MiB"
        );
        ensure!(
            (1..=600000).contains(&self.message_timeout_ms),
            "message-timeout-ms must be 1..=600000"
        );
        ensure!(
            (1..=3600).contains(&self.verify_timeout_secs),
            "verify-timeout-secs must be 1..=3600"
        );
        let _ = payload(self, self.records as u64 - 1)?;
        Ok(())
    }
    fn linger(&self) -> u32 {
        self.linger_ms.unwrap_or(match self.mode {
            Mode::Serial => 5,
            Mode::Bulk => 100,
        })
    }
    fn limit(&self) -> usize {
        match self.mode {
            Mode::Serial => 1,
            Mode::Bulk => self.max_inflight,
        }
    }
}

#[derive(Clone)]
struct StatsContext {
    windows: Arc<Mutex<Vec<serde_json::Value>>>,
    dropped: Arc<Mutex<usize>>,
}
impl ClientContext for StatsContext {
    fn stats(&self, statistics: Statistics) {
        for (topic, stats) in statistics.topics {
            if stats.batchcnt.cnt == 0 && stats.batchsize.cnt == 0 {
                continue;
            }
            let mut windows = self.windows.lock().expect("stats mutex poisoned");
            if windows.len() < 1024 {
                windows.push(json!({"time_unix_ns":unix_ns(),"topic":topic,
                    "batch_message_count":stats.batchcnt,"batch_bytes":stats.batchsize}));
            } else {
                *self.dropped.lock().expect("stats mutex poisoned") += 1;
            }
        }
    }
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before UNIX epoch")
        .as_nanos() as u64
}

fn mix(mut n: u64) -> u64 {
    n = n.wrapping_add(0x9e3779b97f4a7c15);
    n = (n ^ (n >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    n = (n ^ (n >> 27)).wrapping_mul(0x94d049bb133111eb);
    n ^ (n >> 31)
}
fn partition(args: &Args, seq: u64) -> i32 {
    if args.skew > 0.0 && (mix(seq) % 1_000_000) < (args.skew * 1_000_000.0) as u64 {
        0
    } else {
        (seq % args.partitions as u64) as i32
    }
}
fn key(seq: u64) -> String {
    format!("tenant-{}", seq % 5)
}
fn payload(args: &Args, seq: u64) -> Result<Vec<u8>> {
    // Fixed schema and exact byte length. Hex padding varies per sequence, avoiding
    // an unrealistically repeated filler; compression characteristics remain synthetic.
    let prefix = format!(
        "{{\"run_id\":\"{}\",\"seq\":{},\"tenant\":{},\"event_type\":\"page_view\",\"data\":\"",
        args.run_id,
        seq,
        seq % 5
    );
    ensure!(
        prefix.len() + 2 <= args.payload_bytes,
        "payload too small for schema and run-id"
    );
    let mut bytes = Vec::with_capacity(args.payload_bytes);
    bytes.extend_from_slice(prefix.as_bytes());
    let mut random = mix(seq);
    for i in 0..args.payload_bytes - prefix.len() - 2 {
        if i % 16 == 0 {
            random = mix(random);
        }
        bytes.push(b"0123456789abcdef"[((random >> ((i % 16) * 4)) & 15) as usize]);
    }
    bytes.extend_from_slice(b"\"}");
    Ok(bytes)
}
#[derive(Deserialize)]
struct Identity {
    run_id: String,
    seq: u64,
}
#[derive(Default, Serialize)]
struct CheckCounts {
    valid_unique: usize,
    duplicate: usize,
    unexpected: usize,
    corrupt: usize,
    verified_payload_bytes: u64,
    partitions: BTreeMap<i32, usize>,
}
struct Verifier<'a> {
    args: &'a Args,
    seen: Vec<bool>,
    counts: CheckCounts,
}
impl<'a> Verifier<'a> {
    fn new(args: &'a Args) -> Self {
        Self {
            args,
            seen: vec![false; args.records],
            counts: CheckCounts::default(),
        }
    }
    fn observe(&mut self, data: Option<&[u8]>, actual_key: Option<&[u8]>, actual_partition: i32) {
        let Some(data) = data else {
            self.counts.corrupt += 1;
            return;
        };
        let Ok(identity) = serde_json::from_slice::<Identity>(data) else {
            self.counts.corrupt += 1;
            return;
        };
        if identity.run_id != self.args.run_id || identity.seq >= self.args.records as u64 {
            self.counts.unexpected += 1;
            return;
        }
        let expected = payload(self.args, identity.seq).expect("validated payload size");
        let expected_key = key(identity.seq);
        if Sha256::digest(data) != Sha256::digest(&expected)
            || actual_key != Some(expected_key.as_bytes())
            || actual_partition != partition(self.args, identity.seq)
        {
            self.counts.corrupt += 1;
            return;
        }
        if self.seen[identity.seq as usize] {
            self.counts.duplicate += 1;
            return;
        }
        self.seen[identity.seq as usize] = true;
        self.counts.valid_unique += 1;
        self.counts.verified_payload_bytes += data.len() as u64;
        *self.counts.partitions.entry(actual_partition).or_default() += 1;
    }
    fn missing(&self) -> usize {
        self.args.records - self.counts.valid_unique
    }
}
fn percentiles(mut values: Vec<f64>) -> serde_json::Value {
    if values.is_empty() {
        return json!(null);
    }
    values.sort_by(f64::total_cmp);
    let at = |p: f64| {
        values[((values.len() as f64 * p).ceil() as usize)
            .saturating_sub(1)
            .min(values.len() - 1)]
    };
    json!({"samples":values.len(),"min":values[0],"p50":at(0.50),"p95":at(0.95),"p99":at(0.99),"max":values[values.len()-1]})
}
#[derive(Default, Serialize)]
struct Production {
    attempted: usize,
    accepted: usize,
    delivered: usize,
    errors: usize,
    queue_full_retries: usize,
    delivered_payload_bytes: u64,
    elapsed_seconds: f64,
    start_unix_ns: u64,
    end_unix_ns: u64,
    ack_latency_ms: serde_json::Value,
    client_batch_windows: serde_json::Value,
    error_examples: Vec<String>,
    #[serde(skip)]
    latencies: Vec<f64>,
}
async fn delivery(
    future: DeliveryFuture,
    start: Instant,
    budget: usize,
) -> (usize, f64, std::result::Result<Delivery, String>) {
    let result = match future.await {
        Ok(Ok(result)) => Ok(result),
        Ok(Err((error, _))) => Err(error.to_string()),
        Err(error) => Err(format!("delivery callback cancelled: {error}")),
    };
    (budget, start.elapsed().as_secs_f64() * 1000.0, result)
}
fn record_delivery(
    result: (usize, f64, std::result::Result<Delivery, String>),
    stats: &mut Production,
    queued_bytes: &mut usize,
    payload_size: usize,
) {
    *queued_bytes -= result.0;
    match result.2 {
        Ok(_) => {
            stats.delivered += 1;
            stats.delivered_payload_bytes += payload_size as u64;
            stats.latencies.push(result.1);
        }
        Err(error) => {
            stats.errors += 1;
            if stats.error_examples.len() < 10 {
                stats.error_examples.push(error);
            }
        }
    }
}
fn effective_message_max_bytes(args: &Args) -> usize {
    1_000_000usize
        .max(args.batch_size)
        .max(args.payload_bytes + 65_536)
}
fn producer_config(args: &Args) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &args.brokers)
        .set("client.id", "kascada-surrogate-producer")
        .set("statistics.interval.ms", "100")
        .set("acks", "all")
        .set("enable.idempotence", "false")
        .set(
            "compression.type",
            match args.compression {
                Compression::None => "none",
                Compression::Lz4 => "lz4",
            },
        )
        .set("linger.ms", args.linger().to_string())
        .set("batch.size", args.batch_size.to_string())
        .set("message.timeout.ms", args.message_timeout_ms.to_string())
        .set(
            "message.max.bytes",
            effective_message_max_bytes(args).to_string(),
        )
        .set(
            "queue.buffering.max.messages",
            args.max_inflight.to_string(),
        )
        .set(
            "queue.buffering.max.kbytes",
            args.max_queue_bytes.div_ceil(1024).to_string(),
        );
    config
}

async fn produce(args: &Args) -> Result<Production> {
    let windows = Arc::new(Mutex::new(Vec::new()));
    let dropped = Arc::new(Mutex::new(0));
    let producer: FutureProducer<StatsContext> = producer_config(args)
        .create_with_context(StatsContext {
            windows: windows.clone(),
            dropped: dropped.clone(),
        })
        .context("create producer")?;
    let metadata = producer
        .client()
        .fetch_metadata(Some(&args.topic), Duration::from_secs(10))?;
    let topic = metadata
        .topics()
        .iter()
        .find(|t| t.name() == args.topic)
        .context("topic missing")?;
    ensure!(
        topic.error().is_none() && topic.partitions().len() == args.partitions as usize,
        "provision the dedicated topic with the requested partition count"
    );
    let mut inflight = FuturesUnordered::new();
    let mut queued = 0;
    let mut stats = Production::default();
    stats.start_unix_ns = unix_ns();
    let start = Instant::now();
    for seq in 0..args.records as u64 {
        let data = payload(args, seq)?;
        let key = key(seq);
        let budget = data.len() + key.len();
        while inflight.len() >= args.limit() || queued + budget > args.max_queue_bytes {
            record_delivery(
                inflight.next().await.context("empty admission queue")?,
                &mut stats,
                &mut queued,
                args.payload_bytes,
            );
        }
        stats.attempted += 1;
        let admission_deadline =
            Instant::now() + Duration::from_millis(args.message_timeout_ms as u64);
        loop {
            let accepted_at = Instant::now();
            match producer.send_result(
                FutureRecord::to(&args.topic)
                    .key(&key)
                    .payload(&data)
                    .partition(partition(args, seq)),
            ) {
                Ok(future) => {
                    stats.accepted += 1;
                    queued += budget;
                    inflight.push(delivery(future, accepted_at, budget));
                    break;
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _))
                    if Instant::now() < admission_deadline =>
                {
                    stats.queue_full_retries += 1;
                    if let Some(result) = inflight.next().await {
                        record_delivery(result, &mut stats, &mut queued, args.payload_bytes);
                    } else {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
                Err((error, _)) => {
                    stats.errors += 1;
                    if stats.error_examples.len() < 10 {
                        stats.error_examples.push(error.to_string());
                    }
                    break;
                }
            }
        }
        // Poll ready results without waiting; avoid retaining completed futures when
        // the byte/count budget is not yet full.
        while let Some(Some(result)) = inflight.next().now_or_never() {
            record_delivery(result, &mut stats, &mut queued, args.payload_bytes);
        }
    }
    while let Some(result) = inflight.next().await {
        record_delivery(result, &mut stats, &mut queued, args.payload_bytes);
    }
    stats.elapsed_seconds = start.elapsed().as_secs_f64();
    stats.end_unix_ns = unix_ns();
    stats.ack_latency_ms = percentiles(std::mem::take(&mut stats.latencies));
    // Allow the final histogram interval to arrive outside the timed interval.
    tokio::time::sleep(Duration::from_millis(150)).await;
    stats.client_batch_windows = json!({"interval_ms":100,"window_limit":1024,
        "dropped_windows":*dropped.lock().expect("stats mutex poisoned"),
        "scope":"librdkafka per-topic rolling HDR estimates across partitions; not wire/disk batch measurements; percentile windows cannot be averaged into global percentiles",
        "windows":*windows.lock().expect("stats mutex poisoned")});
    Ok(stats)
}

#[derive(Serialize)]
struct PartitionRead {
    partition: i32,
    earliest: i64,
    snapshot_end: i64,
    next_read_offset: i64,
    current_end: i64,
    current_earliest: i64,
    live_end_sampled: bool,
    lag: i64,
}
fn verify(args: &Args) -> Result<serde_json::Value> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &args.brokers)
        .set("client.id", "kascada-surrogate-verifier")
        .set("group.id", format!("kascada-verify-{}", args.run_id))
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true")
        .set("queued.max.messages.kbytes", "65536")
        .set(
            "fetch.message.max.bytes",
            (args.payload_bytes + 65536).to_string(),
        )
        .create()
        .context("create verifier")?;
    let start = Instant::now();
    let deadline = start + Duration::from_secs(args.verify_timeout_secs);
    let metadata = consumer.fetch_metadata(Some(&args.topic), Duration::from_secs(10))?;
    let topic = metadata
        .topics()
        .iter()
        .find(|t| t.name() == args.topic)
        .context("verification topic missing")?;
    ensure!(
        topic.error().is_none() && topic.partitions().len() == args.partitions as usize,
        "verification topic must have exactly the requested partition count"
    );
    let mut assignment = TopicPartitionList::new();
    let mut reads = Vec::with_capacity(args.partitions as usize);
    for p in 0..args.partitions {
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(
            !remaining.is_zero(),
            "verification deadline exhausted obtaining offsets"
        );
        let (low, high) =
            consumer.fetch_watermarks(&args.topic, p, remaining.min(Duration::from_secs(10)))?;
        assignment.add_partition_offset(&args.topic, p, Offset::Offset(low))?;
        reads.push(PartitionRead {
            partition: p,
            earliest: low,
            snapshot_end: high,
            next_read_offset: low,
            current_end: high,
            current_earliest: low,
            live_end_sampled: false,
            lag: high - low,
        });
    }
    consumer.assign(&assignment)?;
    let mut verifier = Verifier::new(args);
    let mut errors = BTreeMap::<String, usize>::new();
    let mut sizes = Vec::new();
    let mut observed = 0usize;
    while reads.iter().any(|r| r.next_read_offset < r.snapshot_end) && Instant::now() < deadline {
        match consumer.poll(
            deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100)),
        ) {
            Some(Ok(message)) => {
                let index = message.partition() as usize;
                if index >= reads.len() {
                    bail!("consumer returned unassigned partition");
                }
                let read = &mut reads[index];
                // Bound verification to captured high watermarks, even if another
                // writer continues producing. Such writers violate clean-topic scope.
                if message.offset() >= read.snapshot_end {
                    read.next_read_offset = read.snapshot_end;
                    continue;
                }
                read.next_read_offset = message.offset() + 1;
                observed += 1;
                if sizes.len() < 1_000_000 {
                    sizes.push(message.payload().map_or(0, |p| p.len()) as f64);
                }
                verifier.observe(message.payload(), message.key(), message.partition());
            }
            Some(Err(KafkaError::PartitionEOF(p))) => {
                if let Some(read) = reads.get_mut(p as usize) {
                    read.next_read_offset = read.snapshot_end;
                }
            }
            Some(Err(error)) => {
                *errors.entry(error.to_string()).or_default() += 1;
            }
            None => {}
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    let snapshot_complete = reads.iter().all(|r| r.next_read_offset >= r.snapshot_end);
    for read in &mut reads {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            match consumer.fetch_watermarks(
                &args.topic,
                read.partition,
                remaining.min(Duration::from_secs(10)),
            ) {
                Ok((low, high)) => {
                    read.current_end = high;
                    read.current_earliest = low;
                    read.live_end_sampled = true;
                }
                Err(error) => {
                    *errors
                        .entry(format!("final watermark: {error}"))
                        .or_default() += 1;
                }
            }
        }
        read.lag = (read.current_end - read.next_read_offset).max(0);
    }
    let scope_stable = reads.iter().all(|r| {
        r.live_end_sampled && r.current_end == r.snapshot_end && r.current_earliest == r.earliest
    });
    Ok(
        json!({"scope":"dedicated nontransactional topic; captured high-watermark snapshot",
        "elapsed_seconds":elapsed,"snapshot_complete":snapshot_complete,"scope_stable":scope_stable,"observed_messages":observed,
        "counts":verifier.counts,"missing":verifier.missing(),"consumer_errors":errors,
        "observed_payload_bytes":percentiles(sizes),"payload_size_sample_limit":1000000,
        "offsets":reads,"pass":snapshot_complete && scope_stable && verifier.missing()==0 && verifier.counts.duplicate==0
            && verifier.counts.unexpected==0 && verifier.counts.corrupt==0 && errors.is_empty()}),
    )
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    args.validate()?;
    let production = if args.verify_only {
        None
    } else {
        Some(produce(&args).await?)
    };
    // Synchronous verifier deliberately runs only after every delivery result is
    // collected. It is an independent consumer, not a producer counter check.
    let verification = verify(&args)?;
    let verified_bytes = verification["counts"]["verified_payload_bytes"]
        .as_u64()
        .unwrap_or(0);
    let verified_count = verification["counts"]["valid_unique"].as_u64().unwrap_or(0);
    let rates = production.as_ref().map(|p|json!({
        "verified_records_per_second":verified_count as f64/p.elapsed_seconds,
        "verified_payload_bytes_per_second":verified_bytes as f64/p.elapsed_seconds,
        "denominator":"production interval through final delivery result; verification runs afterwards"}));
    let success = verification["pass"].as_bool().unwrap_or(false)
        && production
            .as_ref()
            .is_none_or(|p| p.errors == 0 && p.delivered == args.records);
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "tool":"kascada-kafka-probe", "tool_version":env!("CARGO_PKG_VERSION"),
            "role":"synthetic surrogate, not unchanged Arcstream producer",
            "rdkafka_crate_version":"0.39.0","librdkafka_version":get_rdkafka_version().1,
            "config":args,"effective_linger_ms":args.linger(),"effective_max_inflight":args.limit(),"effective_message_max_bytes":effective_message_max_bytes(&args),
            "acks":"all","idempotence":false,"payload_model":"exact-size deterministic JSON with variable hexadecimal padding",
            "latency_definition":"accepted by librdkafka until application observes delivery callback; successful deliveries only",
            "production":production,"verification":verification,"throughput":rates,"pass":success
        }))?
    );
    if !success {
        std::process::exit(2);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args() -> Args {
        Args::parse_from([
            "test",
            "--brokers",
            "localhost:9092",
            "--topic",
            "test",
            "--run-id",
            "check",
            "--records",
            "3",
        ])
    }
    #[test]
    fn independent_verifier_detects_missing_duplicates_and_corruption() {
        let args = args();
        let mut verifier = Verifier::new(&args);
        let first = payload(&args, 0).unwrap();
        let first_key = key(0);
        verifier.observe(Some(&first), Some(first_key.as_bytes()), 0);
        verifier.observe(Some(&first), Some(first_key.as_bytes()), 0);
        let mut corrupt = payload(&args, 1).unwrap();
        let last = corrupt.len() - 3;
        corrupt[last] = if corrupt[last] == b'a' { b'b' } else { b'a' };
        verifier.observe(Some(&corrupt), Some(key(1).as_bytes()), 1);
        verifier.observe(Some(&payload(&args, 2).unwrap()), Some(b"wrong-key"), 2);
        verifier.observe(Some(br#"{"run_id":"another","seq":0}"#), None, 0);
        assert_eq!(verifier.counts.valid_unique, 1);
        assert_eq!(verifier.counts.duplicate, 1);
        assert_eq!(verifier.counts.corrupt, 2);
        assert_eq!(verifier.counts.unexpected, 1);
        assert_eq!(verifier.missing(), 2);
    }
    #[test]
    fn exact_size_payload_and_partition_validation() {
        let mut args = args();
        args.validate().unwrap();
        for seq in 0..3 {
            let data = payload(&args, seq).unwrap();
            assert_eq!(data.len(), 1024);
            let identity: Identity = serde_json::from_slice(&data).unwrap();
            assert_eq!(identity.seq, seq);
            let mut verifier = Verifier::new(&args);
            verifier.observe(
                Some(&data),
                Some(key(seq).as_bytes()),
                (partition(&args, seq) + 1) % 3,
            );
            assert_eq!(verifier.counts.corrupt, 1);
        }
        args.records = 1_000_001;
        assert!(args.validate().is_err());
    }
    #[test]
    fn protocol_message_limit_preserves_normal_bulk_configuration() {
        let mut args = args();
        let config = producer_config(&args);
        assert_eq!(config.get("message.max.bytes"), Some("1000000"));
        assert_eq!(config.get("batch.size"), Some("1000000"));
        args.batch_size = 3_000_000;
        let config = producer_config(&args);
        assert_eq!(config.get("message.max.bytes"), Some("3000000"));
        args.payload_bytes = 4_000_000;
        let config = producer_config(&args);
        assert_eq!(config.get("message.max.bytes"), Some("4065536"));
    }
    #[test]
    fn bounded_modes_and_percentiles() {
        let mut args = args();
        assert_eq!(args.limit(), 1);
        assert_eq!(args.linger(), 5);
        args.mode = Mode::Bulk;
        assert_eq!(args.linger(), 100);
        assert_eq!(args.limit(), 10000);
        assert_eq!(percentiles(vec![1., 2., 3., 4.])["p50"], 2.);
        args.max_queue_bytes = 1;
        assert!(args.validate().is_err());
    }
}
