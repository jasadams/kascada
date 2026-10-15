//! Kascada: foundation for a Rust-native Kafka broker.
//!
//! Validated resource budgets, supervised shard runtimes and bounded raw TCP
//! framing/routing and owner-local storage. Durable startup/provisioning uses
//! the canonical catalog and partition owners. Broker::serve activates only
//! ApiVersions0–3 and Metadata8; other Kafka APIs remain unsupported.
#![deny(unsafe_op_in_unsafe_fn)]
pub mod bootstrap;
pub mod buffer;
pub mod catalog;
pub mod codec;
pub mod config;
pub mod coordinator;
pub mod cpu;
pub mod disk;
pub mod identity;
pub mod io;
pub mod protocol;
pub mod replies;
pub mod resources;
pub mod routing;
pub mod runtime;
pub mod shared;
pub mod storage;
pub mod transport;
pub mod worker_config;
