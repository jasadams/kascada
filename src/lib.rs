//! Kascada: foundation for a Rust-native Kafka broker.
//!
//! Validated resource budgets, supervised shard runtimes and bounded raw TCP
//! framing/routing and owner-local storage below Serving. Kafka API handlers
//! remain future work. Durable local startup/provisioning uses the canonical
//! catalog and partition owners; protocol readiness is a separate boundary.
#![deny(unsafe_op_in_unsafe_fn)]
pub mod bootstrap;
pub mod buffer;
pub mod catalog;
pub mod codec;
pub mod config;
pub mod cpu;
pub mod disk;
pub mod identity;
pub mod io;
pub mod replies;
pub mod resources;
pub mod routing;
pub mod runtime;
pub mod shared;
pub mod storage;
pub mod transport;
pub mod worker_config;
