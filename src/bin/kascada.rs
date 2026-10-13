//! Durable provisioning and the explicitly activated Kafka discovery listener.
use kascada::{
    bootstrap::Broker,
    config::{BrokerConfig, parse_startup},
    worker_config::{CpuEnvironment, DriverMode, WorkerOptions},
};
use std::{error::Error, fs::File, io::Read, time::Duration};
static STOP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
extern "C" fn stopped(_: libc::c_int) {
    STOP.store(true, std::sync::atomic::Ordering::Relaxed);
}
fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().take(6).collect();
    if !(4..=5).contains(&args.len()) || !matches!(args[1].as_str(), "provision" | "serve") {
        return Err(
            "usage: kascada <provision|serve> <definition-file> <native|polling> [shards]".into(),
        );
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
    let config = BrokerConfig {
        shards: if args.len() == 5 { args[4].parse()? } else { 1 },
        ..BrokerConfig::default()
    }
    .validate()?;
    let mut boot = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut boot)?;
    let definition = parse_startup(&text, &config, boot)?;
    let workers = WorkerOptions {
        driver,
        ..WorkerOptions::default()
    }
    .validate(&config, CpuEnvironment::discover()?)?;
    let network = args[1] == "serve";
    let mut broker = if network {
        Broker::serve(workers, definition, Duration::from_secs(30))?
    } else {
        Broker::start(workers, definition, Duration::from_secs(30))?
    };
    let ready = broker.serving();
    println!(
        "Durably provisioned {} partitions at catalog revision {}, incarnation {}",
        ready.partitions, ready.catalog.revision, ready.catalog.incarnation
    );
    if network {
        // Signal handler performs only a lock-free atomic store. The control
        // thread observes it; shard executors continue asynchronous serving.
        unsafe {
            libc::signal(libc::SIGINT, stopped as *const () as libc::sighandler_t);
            libc::signal(libc::SIGTERM, stopped as *const () as libc::sighandler_t);
        }
        println!("Kafka discovery ready: ApiVersions0-3, Metadata8");
        while !STOP.load(std::sync::atomic::Ordering::Relaxed) && broker.is_serving() {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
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
