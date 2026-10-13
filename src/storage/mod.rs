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
pub mod replay_group;
pub mod root;
pub(crate) mod segment_inventory;
pub use owner::{
    AdmissionScope, AuthorityInput, AuthorityLifecycle, PartitionOwner, Phase, StorageError,
    TopicLimits,
};
pub use preparation::{
    PreparationError, PreparationFailure, PreparationPermit, PreparedPartition, PreparedStorage,
};

// Read-only KAS-18 reconciliation prerequisite; caller integration is pending.
#[allow(dead_code)]
pub(crate) mod snapshot_inspection;

// Private facts-only replay prerequisite; no source/recovery authority.
#[allow(dead_code)]
pub(crate) mod replay_workspace;

// Borrowed facts-only comparison; no checkpoint/source authority.
#[allow(dead_code)]
pub(crate) mod replay_checkpoint;

// Private source replay prerequisite; caller origin/custody binding is separate.
#[allow(dead_code)]
pub(crate) mod source_replay;

// Qualified retained descriptor lifecycle; caller integration stays private.
pub(crate) mod retained_object;

// Fresh-process accounting only; no resume/write authority.
#[allow(dead_code)]
pub(crate) mod reconciliation_custody;

// Borrowed qualified State fields only; no named-state/recovery authority.
#[allow(dead_code)]
pub(crate) mod reconciliation_state;

// Stable replay composition only; no recovered actor or Serving activation.
#[allow(dead_code)]
pub(crate) mod recovery;

pub(crate) use preparation::directory_name as preparation_directory;
