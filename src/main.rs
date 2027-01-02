use anyhow::Result;
use clap::{Parser, Subcommand};
use kascada::groups::GroupConfig;
use kascada::log::LogConfig;
use kascada::{BrokerConfig, Listener};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser)]
#[command(version, about = "A single-node, Kafka-compatible message broker")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the broker.
    Serve(Serve),
    /// Check that a broker answers and that its writes are not failing. Exits 0 if so.
    Probe {
        /// Broker address, HOST:PORT.
        #[arg(default_value = "127.0.0.1:9092")]
        address: String,
    },
}

#[derive(Parser)]
struct Serve {
    /// Directory for all broker data.
    #[arg(long, env = "KASCADA_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,
    /// Listener as BIND_ADDR or BIND_ADDR=ADVERTISED_HOST:PORT. Repeat for several listeners.
    #[arg(
        long = "listener",
        env = "KASCADA_LISTENERS",
        value_delimiter = ',',
        default_value = "0.0.0.0:9092=localhost:9092"
    )]
    listeners: Vec<Listener>,
    #[arg(long, env = "KASCADA_NODE_ID", default_value_t = 0)]
    node_id: i32,
    /// Create topics automatically when clients ask for unknown ones.
    #[arg(long, env = "KASCADA_AUTO_CREATE_TOPICS", default_value_t = true, action = clap::ArgAction::Set)]
    auto_create_topics: bool,
    /// Partition count for automatically created topics.
    #[arg(long, env = "KASCADA_DEFAULT_PARTITIONS", default_value_t = 1)]
    default_partitions: i32,
    /// fsync every write before acknowledging it. Turning this off trades durability for speed.
    #[arg(long, env = "KASCADA_FSYNC", default_value_t = true, action = clap::ArgAction::Set)]
    fsync: bool,
    /// Default topic retention in milliseconds; -1 keeps data forever.
    #[arg(long, env = "KASCADA_RETENTION_MS", default_value_t = 7 * 24 * 3600 * 1000)]
    retention_ms: i64,
    /// Default maximum log size per partition in bytes; -1 is unlimited.
    #[arg(long, env = "KASCADA_RETENTION_BYTES", default_value_t = -1)]
    retention_bytes: i64,
    /// Default segment file size in bytes.
    #[arg(long, env = "KASCADA_SEGMENT_BYTES", default_value_t = 128 * 1024 * 1024)]
    segment_bytes: u64,
    /// How long a new consumer group waits for more members before its first rebalance.
    #[arg(long, env = "KASCADA_GROUP_INITIAL_REBALANCE_DELAY_MS", default_value_t = 3000)]
    group_initial_rebalance_delay_ms: u64,
    /// The longest transaction timeout a producer may ask for.
    #[arg(long, env = "KASCADA_TRANSACTION_MAX_TIMEOUT_MS", default_value_t = 15 * 60 * 1000,
          value_parser = clap::value_parser!(i32).range(1..))]
    transaction_max_timeout_ms: i32,
    /// A transactional ID unused for this long, with no transaction open, is forgotten.
    #[arg(long, env = "KASCADA_TRANSACTIONAL_ID_EXPIRATION_MS", default_value_t = 7 * 24 * 3600 * 1000,
          value_parser = clap::value_parser!(i64).range(1..))]
    transactional_id_expiration_ms: i64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    match Cli::parse().command {
        Command::Serve(args) => serve(args).await,
        Command::Probe { address } => kascada::probe(&address).await,
    }
}

async fn serve(args: Serve) -> Result<()> {
    let mut config = BrokerConfig::new(args.data_dir, args.listeners);
    config.node_id = args.node_id;
    config.auto_create_topics = args.auto_create_topics;
    config.default_partitions = args.default_partitions;
    config.log = LogConfig {
        fsync: args.fsync,
        retention_ms: args.retention_ms,
        retention_bytes: args.retention_bytes,
        segment_bytes: args.segment_bytes,
        ..LogConfig::default()
    };
    config.groups = GroupConfig {
        initial_rebalance_delay: Duration::from_millis(args.group_initial_rebalance_delay_ms),
        ..GroupConfig::default()
    };
    config.transaction_max_timeout_ms = args.transaction_max_timeout_ms;
    config.transactional_id_expiration_ms = args.transactional_id_expiration_ms;
    let running = kascada::start(config).await?;
    tracing::info!("kascada ready");
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    tracing::info!("shutting down");
    running.shutdown().await;
    Ok(())
}
