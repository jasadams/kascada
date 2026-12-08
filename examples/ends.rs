//! Print each partition's log end offset: `cargo run --example ends -- HOST:PORT`.
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use std::time::Duration;

fn main() {
    let addr = std::env::args().nth(1).unwrap_or_else(|| "localhost:9092".into());
    let c: BaseConsumer = ClientConfig::new().set("bootstrap.servers", &addr).create().unwrap();
    let md = c.fetch_metadata(None, Duration::from_secs(10)).unwrap();
    for t in md.topics() {
        for p in t.partitions() {
            let (low, high) = c.fetch_watermarks(t.name(), p.id(), Duration::from_secs(10)).unwrap();
            println!("{}-{} start={} end={}", t.name(), p.id(), low, high);
        }
    }
}
