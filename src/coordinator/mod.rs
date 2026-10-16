//! Experimental pure coordinator transition foundation (KAS-77).
//!
//! This module is isolated from supported broker, append and recovery paths.
//! It consumes borrowed facts, never owns or mutates live state, and confers no
//! catalog, partition, append, publication or commitment authority. Callers must
//! finish structural/key/operation validation with `CommandValidator` before
//! reduction, supply the exact journal-position state, and stage every eligible
//! vector entry before exposing any effect. KAS-78 owns enforcing those
//! preconditions at the charged canonical owner boundary; KAS-79 owns recovery.
pub(crate) mod owner;
pub mod reducer;
pub use owner::{CommittedState, Coordinates, RetirementWork, Work};

#[cfg(test)]
mod tests;
