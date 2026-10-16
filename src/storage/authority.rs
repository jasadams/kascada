//! Opaque durable append authority, below Serving. Active epoch issuance consumes
//! an exact catalog receipt; volatile AuthorityInput cannot construct it.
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
    catalog_revision: u64,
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
            catalog_revision: evidence.catalog_revision(),
            #[cfg(test)]
            _fixture_disk: None,
        })
    }
    /// Assigned epoch comes from one exact Active catalog recovery receipt.
    pub(crate) fn catalog(
        owner: &PartitionOwner,
        receipt: crate::catalog::CommittedStorage,
    ) -> Result<Self, StorageError> {
        let r = &receipt.creation;
        let i = r.intent();
        if !r.current()
            || r.boot != owner.authority().broker_incarnation()
            || !r.root.same_root(owner.root())
            || i.identity != owner.identity()
            || i.catalog_revision != owner.authority_revision()
            || i.config_revision != owner.binding().config
            || receipt.epoch != owner.binding().epoch
            || i.operation != owner.authority().operation()
            || owner.authority().lifecycle() != super::AuthorityLifecycle::Active
        {
            return Err(StorageError::Scope);
        }
        owner.install_catalog_role(r)?;
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(i.operation);
        hash.update(r.observed_revision.to_le_bytes());
        hash.update(receipt.epoch.get().to_le_bytes());
        Ok(Self {
            authority: AuthorityBinding::capture(owner, size_of::<Self>())?,
            provenance_sha256: hash.finalize().into(),
            catalog_revision: r.observed_revision,
            #[cfg(test)]
            _fixture_disk: None,
        })
    }
    pub(crate) fn validate(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        if self.provenance_sha256 == [0; 32] || self.catalog_revision < self.authority.revision {
            return Err(StorageError::Identity);
        }
        self.authority.validate(owner)
    }
    /// Publication gate for work accepted before Closing, never new admission.
    pub(crate) fn validate_committed(&self, owner: &PartitionOwner) -> Result<(), StorageError> {
        owner.verify_storage_accepted()?;
        if self.provenance_sha256 == [0; 32] || self.catalog_revision < self.authority.revision {
            return Err(StorageError::Identity);
        }
        self.authority.validate_binding(owner)
    }
    pub(crate) fn catalog_revision(&self) -> u64 {
        self.catalog_revision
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
            catalog_revision: self.catalog_revision,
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
    catalog: Option<crate::catalog::ProducerAuthority>,
    #[cfg(test)]
    _fixture_disk: Option<crate::disk::PhysicalDisk>,
}
impl KnownProducerAuthority {
    pub(crate) fn empty(owner: &PartitionOwner) -> Result<Self, StorageError> {
        Ok(Self {
            authority: AuthorityBinding::capture(owner, size_of::<Self>())?,
            reservation: None,
            catalog: None,
            #[cfg(test)]
            _fixture_disk: None,
        })
    }
    pub(crate) fn catalog(
        owner: &PartitionOwner,
        catalog: crate::catalog::ProducerAuthority,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            authority: AuthorityBinding::capture(owner, size_of::<Self>())?,
            reservation: None,
            catalog: Some(catalog),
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
        if producer != -1
            && let Some(catalog) = &self.catalog
        {
            return catalog
                .check(
                    owner.identity(),
                    owner.authority().broker_incarnation(),
                    producer,
                )
                .map_err(|e| match e {
                    crate::catalog::CatalogError::Invalid => StorageError::UnknownProducer,
                    _ => StorageError::Scope,
                });
        }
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
