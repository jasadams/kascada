//! Print the consumer groups a broker knows about: `cargo run --example groups -- HOST:PORT`.
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use std::time::Duration;

fn main() {
    let addr = std::env::args().nth(1).unwrap_or_else(|| "localhost:9092".into());
    let c: BaseConsumer = ClientConfig::new().set("bootstrap.servers", &addr).create().unwrap();
    let groups = c.fetch_group_list(None, Duration::from_secs(10)).unwrap();
    for g in groups.groups() {
        println!(
            "{} state={} protocol={} members={}",
            g.name(),
            g.state(),
            g.protocol(),
            g.members().len()
        );
        for m in g.members() {
            println!("  {} {} {}", m.id(), m.client_id(), m.client_host());
        }
    }
}
