pub mod compacted;
// The unit tests' crash tests keep their logs the same way.
#[path = "../../src/crash_logs.rs"]
#[allow(dead_code)]
pub mod crash_logs;
pub mod serve;
pub mod wire;
