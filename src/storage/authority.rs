//! Opaque durable append authority, below Serving. Production metadata issuance
//! belongs to L3; a volatile AuthorityInput cannot construct these capabilities.
use super::{PartitionOwner, PreparedPartition, StorageError, root::RootLease};
use crate::{
    codec::envelope::{PartitionCommand, StorageIdentity},
    resources::{Capacity, Lease, Pool},
    routing::Binding,
};
use std::mem::size_of;

#[cfg(test)]
#[path = "authority_qualification.rs"]
pub(crate) mod qualification;

#[cfg(test)]
#[path = "authority_tests.rs"]
mod tests;

struct AuthorityBinding {
    root: RootLease,
    identity: StorageIdentity,
    binding: Binding,
    operation: [u8; 16],
    revision: u64,
    broker_incarnation: u64,
    _representation: Lease,
}
impl AuthorityBinding {
    fn capture(owner: &PartitionOwner, bytes: usize) -> Result<Self, StorageError> {
        owner.verify_storage()?;
        let representation = owner
            .context()
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(bytes as u64, 1))
            .map_err(StorageError::Pressure)?;
        let root = owner.root().try_clone().map_err(StorageError::Pressure)?;
        Ok(Self {
            root,
            identity: owner.identity(),
            binding: owner.binding().clone(),
            operation: owner.authority().operation(),
            revision: owner.authority_revision(),
            broker_incarnation: owner.authority().broker_incarnation(),
            _representation: representation,
        })
    }
    fn validate(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        owner.verify_storage()?;
        self.validate_binding(owner)
    }
    fn validate_binding(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        let binding = owner.binding();
        if !self.root.same_root(owner.root())
            || self.identity != owner.identity()
            || !self.binding.owner.same_runtime(&binding.owner)
            || self.binding.owner.shard() != binding.owner.shard()
            || self.binding.partition != binding.partition
            || self.binding.assignment != binding.assignment
            || self.binding.config != binding.config
            || self.binding.epoch != binding.epoch
            || self.operation != owner.authority().operation()
            || self.revision != owner.authority_revision()
            || self.broker_incarnation != owner.authority().broker_incarnation()
        {
            return Err(StorageError::Scope);
        }
        Ok(())
    }
}

/// Noncloneable permission for exactly one assigned epoch and root. Its private
/// constructor requires canonical preparation evidence or committed metadata.
///
/// ```compile_fail
/// use kascada::storage::authority::EpochGrant;
/// fn pretend() -> EpochGrant { EpochGrant::new(7, true) }
/// ```
pub struct EpochGrant {
    authority: AuthorityBinding,
    provenance_sha256: [u8; 32],
    #[cfg(test)]
    _fixture_disk: Option<crate::disk::PhysicalDisk>,
}
impl EpochGrant {
    /// Called only while consuming PreparedPartition into its canonical driver.
    /// Preparation may resume under a newer volatile assignment; that does not
    /// grant the newer epoch. The durable creation epoch must match exactly.
    pub(crate) fn initial(prepared: &PreparedPartition) -> Result<Self, StorageError> {
        let evidence = prepared.evidence();
        let owner = prepared.owner();
        if evidence.creation_epoch() != owner.binding().epoch.get()
            || evidence.current_epoch() != owner.binding().epoch.get()
            || evidence.identity() != owner.identity()
            || evidence.catalog_revision() != owner.authority_revision()
            || evidence.operation() != owner.authority().operation()
            || evidence.root() != owner.root().identity()
            || evidence.l() != 0
            || evidence.c() != 0
            || evidence.group_sequence() != 0
            || evidence.source_position() != 160
            || evidence.intent_sha256() == [0; 32]
        {
            return Err(StorageError::Scope);
        }
        Ok(Self {
            authority: AuthorityBinding::capture(owner, size_of::<Self>())?,
            provenance_sha256: evidence.intent_sha256(),
            #[cfg(test)]
            _fixture_disk: None,
        })
    }
    pub(crate) fn validate(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        if self.provenance_sha256 == [0; 32] {
            return Err(StorageError::Identity);
        }
        self.authority.validate(owner)
    }
    /// Publication gate for work accepted before Closing, never new admission.
    pub(crate) fn validate_committed(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        owner.verify_storage_accepted()?;
        if self.provenance_sha256 == [0; 32] {
            return Err(StorageError::Identity);
        }
        self.authority.validate_binding(owner)
    }
    pub(crate) fn command(
        &self,
        owner: &PartitionOwner,
        c: i64,
    ) -> Result<PartitionCommand, StorageError> {
        self.validate(owner)?;
        let command = PartitionCommand::EpochStart {
            leader_epoch: self.authority.binding.epoch.get(),
            start_offset: c,
            catalog_revision: self.authority.revision,
        };
        command.validate().map_err(|_| StorageError::Identity)?;
        Ok(command)
    }
}

/// Checked producer reservations, distinct from committed retry history. Empty
/// authority permits only non-idempotent batches; unknown IDs fail honestly.
pub struct KnownProducerAuthority {
    authority: AuthorityBinding,
    reservation: Option<(i64, i64)>,
    #[cfg(test)]
    _fixture_disk: Option<crate::disk::PhysicalDisk>,
}
impl KnownProducerAuthority {
    pub(crate) fn empty(owner: &PartitionOwner) -> Result<Self, StorageError> {
        Ok(Self {
            authority: AuthorityBinding::capture(owner, size_of::<Self>())?,
            reservation: None,
            #[cfg(test)]
            _fixture_disk: None,
        })
    }
    pub(crate) fn validate(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        self.authority.validate(owner)
    }
    pub(crate) fn validate_committed(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        owner.verify_storage_accepted()?;
        self.authority.validate_binding(owner)
    }
    pub(crate) fn check(&self, owner: &PartitionOwner, producer: i64) -> Result<(), StorageError> {
        self.validate(owner)?;
        if producer == -1
            || self
                .reservation
                .is_some_and(|(first, last)| producer >= first && producer <= last)
        {
            Ok(())
        } else {
            Err(StorageError::UnknownProducer)
        }
    }
}
