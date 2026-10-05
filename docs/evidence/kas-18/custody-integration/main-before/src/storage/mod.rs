//! Canonical storage ownership primitives, below the broker Serving boundary.
//! No append or durable commit path is activated before qualified preparation.
pub mod append;
pub mod authority;
pub mod creation;
pub mod epoch_owned;
mod owner;
mod preparation;
pub mod producer_owned;
pub mod reducer;
pub mod root;
pub use owner::{
    AdmissionScope, AuthorityInput, AuthorityLifecycle, PartitionOwner, Phase, StorageError,
    TopicLimits,
};
pub use preparation::{
    PreparationError, PreparationFailure, PreparationPermit, PreparedPartition, PreparedStorage,
};
