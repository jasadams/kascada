//! The broker a wire test asks: Kascada, which the test starts, or with
//! `KASCADA_TEST_BROKER=HOST:PORT` the one there, which is how CI checks the expected
//! answers against Apache Kafka itself.

#![allow(dead_code)] // Each test target uses its own part of it.

use super::wire::Client;
use kascada::groups::GroupConfig;
use kascada::{BrokerConfig, Listener, RunningBroker};
use std::time::Duration;

pub struct Broker {
    pub address: String,
    /// Kascada, when the test started it.
    running: Option<(RunningBroker, tempfile::TempDir)>,
}

impl Broker {
    pub async fn start() -> Broker {
        if let Ok(address) = std::env::var("KASCADA_TEST_BROKER") {
            return Broker { address, running: None };
        }
        let dir = tempfile::tempdir().unwrap();
        let listener: Listener = "127.0.0.1:0=127.0.0.1:0".parse().unwrap();
        let mut config = BrokerConfig::new(dir.path().to_path_buf(), vec![listener]);
        // As ci/wire-tests-on-kafka.sh sets up Apache Kafka.
        config.groups = GroupConfig {
            initial_rebalance_delay: Duration::ZERO,
            ..GroupConfig::default()
        };
        config.compaction_check_interval = Duration::from_millis(200);
        let running = kascada::start(config).await.unwrap();
        Broker {
            address: running.local_addrs()[0].to_string(),
            running: Some((running, dir)),
        }
    }

    pub async fn client(&self) -> Client {
        Client::connect(&self.address).await
    }

    pub async fn stop(self) {
        if let Some((running, _)) = self.running {
            running.shutdown().await;
        }
    }
}

/// A name no other run on a shared broker has used.
pub fn unique(case: &str) -> String {
    format!("{case}-{}", uuid::Uuid::new_v4().simple())
}
