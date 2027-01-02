//! Kascada: a single-node, Kafka-compatible message broker.

pub mod batch;
pub mod broker;
pub mod groups;
mod handlers;
mod id_pattern;
mod journal;
pub mod log;
pub mod offsets;
mod probe;
pub mod producer;
mod records;
pub mod topics;
pub mod transactions;

// The tests inside the library use the wire client of the tests outside it.
#[cfg(test)]
extern crate self as kascada;
#[cfg(test)]
mod compact_kill_test;
#[cfg(test)]
#[path = "../tests/support/compacted.rs"]
mod compacted;
#[cfg(test)]
mod crash_logs;
#[cfg(test)]
mod group_kill_test;
#[cfg(test)]
mod kill_test;
#[cfg(test)]
#[path = "../tests/support/wire.rs"]
mod wire;

pub use broker::{Broker, BrokerConfig, Listener, RunningBroker, start};
pub use handlers::SUPPORTED_APIS;
pub use probe::probe;
