//! Local durable provisioning. Kafka listeners are implemented separately.
use kascada::{
    bootstrap::Broker,
    config::{BrokerConfig, parse_startup},
    worker_config::{CpuEnvironment, DriverMode, WorkerOptions},
};
use std::{error::Error, fs::File, io::Read, time::Duration};
fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().take(5).collect();
    if args.len() != 4 || args[1] != "provision" {
        return Err("usage: kascada provision <definition-file> <native|polling>".into());
    }
    let driver = match args[3].as_str() {
        "native" => DriverMode::Native,
        "polling" => DriverMode::Polling,
        _ => return Err("driver must be native or polling".into()),
    };
    let file = File::open(&args[2])?;
    if file.metadata()?.len() > 65536 {
        return Err("definition exceeds 64 KiB".into());
    }
    let mut text = String::new();
    file.take(65537).read_to_string(&mut text)?;
    let config = BrokerConfig::default().validate()?;
    let mut boot = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut boot)?;
    let definition = parse_startup(&text, &config, boot)?;
    let workers = WorkerOptions {
        driver,
        ..WorkerOptions::default()
    }
    .validate(&config, CpuEnvironment::discover()?)?;
    let mut broker = Broker::start(workers, definition, Duration::from_secs(30))?;
    let ready = broker.serving();
    println!(
        "Durably provisioned {} partitions at catalog revision {}, incarnation {}",
        ready.partitions, ready.catalog.revision, ready.catalog.incarnation
    );
    let result = broker.shutdown(Duration::from_secs(30))?;
    if let Some(error) = result.failure {
        return Err(error.into());
    }
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
