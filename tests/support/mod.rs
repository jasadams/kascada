pub mod compacted;
// The unit tests' crash tests keep their logs the same way.
#[path = "../../src/crash_logs.rs"]
#[allow(dead_code)]
pub mod crash_logs;
#[allow(dead_code)] // Only the librdkafka tests use it.
pub mod relay;
pub mod serve;
pub mod under_test;
pub mod wire;
