//! Exact durable creation capability issued by the canonical catalog.
//! Structural intent is deliberately distinct from authority to create files.
use super::{AuthorityInput, AuthorityLifecycle, root::RootLease};
use crate::{
    codec::envelope::StorageIdentity,
    identity::{ConfigVersion, LeaderEpoch},
    resources::{Lease, ReserveError},
    routing::Binding,
    runtime::ShardContext,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreationIntent {
    pub identity: StorageIdentity,
    pub operation: [u8; 16],
    pub catalog_revision: u64,
    pub config_revision: ConfigVersion,
    pub creation_epoch: LeaderEpoch,
    pub creation_broker_incarnation: u64,
    pub segment_generation: u64,
    pub checkpoint_generation: u64,
    pub generation_high_water: u64,
    pub checkpoint_revision: u64,
    pub state_revision: u64,
    pub broker_time: i64,
}
impl CreationIntent {
    pub fn validate(&self) -> Result<(), CreationError> {
        if self.broker_time < 0
            || self.operation == [0; 16]
            || self.catalog_revision == 0
            || self.creation_broker_incarnation == 0
            || self.checkpoint_revision == 0
            || self.state_revision == 0
            || self.segment_generation != 1
            || self.checkpoint_generation != 2
            || self.generation_high_water != 2
        {
            return Err(CreationError::Intent);
        }
        Ok(())
    }
}
#[derive(Debug)]
pub enum CreationError {
    Intent,
    Binding,
    Pressure(ReserveError),
    #[cfg(test)]
    Io(crate::io::IoError),
    #[cfg(test)]
    Cpu(crate::cpu::CpuFailure),
    #[cfg(test)]
    System(std::io::Error),
}
impl std::fmt::Display for CreationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "creation authority: {self:?}")
    }
}
impl std::error::Error for CreationError {}

/// Noncopyable/nonconstructible authority for this exact intent and current root.
/// L3 must supply a real committed-catalog issuer; volatile AuthorityInput cannot.
///
/// ```compile_fail
/// use kascada::storage::creation::{CreationGrant, CreationIntent};
/// fn claim_durability(intent: CreationIntent) -> CreationGrant {
///     CreationGrant::new(intent, true)
/// }
/// ```
pub struct CreationGrant {
    intent: CreationIntent,
    root: RootLease,
    binding: Binding,
    authority: AuthorityInput,
    intent_sha256: [u8; 32],
    _representation: Lease,
    catalog: Option<crate::catalog::CommittedCreation>,
    #[cfg(test)]
    _fixture_disk: Option<crate::disk::PhysicalDisk>,
}
impl CreationGrant {
    /// Issue only from an actual catalog commit/recovery, under the exact current
    /// nonserving owner/root/boot binding. A structural intent cannot call this.
    // Return the owned charged receipt on refusal; no fallible rollback box.
    #[allow(clippy::result_large_err)]
    pub fn from_catalog(
        ctx: &ShardContext,
        owner: &super::PartitionOwner,
        receipt: crate::catalog::CommittedCreation,
    ) -> Result<Self, (crate::catalog::CommittedCreation, CreationError)> {
        let intent = *receipt.intent();
        let valid = owner.verify_storage().is_ok()
            && receipt.current()
            && receipt.boot == owner.authority().broker_incarnation()
            && receipt.root.same_root(owner.root())
            && receipt.root.identity() == owner.root().identity()
            && owner.phase() == super::Phase::Nonserving
            && owner.identity() == intent.identity
            && owner.authority_revision() == intent.catalog_revision
            && owner.binding().config == intent.config_revision
            && owner.binding().epoch == intent.creation_epoch
            && owner.authority().operation() == intent.operation
            && owner.authority().lifecycle() == AuthorityLifecycle::Preparing
            && ctx.validate(&owner.binding().owner).is_ok()
            && receipt.root.validate(ctx).is_ok();
        if !valid {
            return Err((receipt, CreationError::Binding));
        }
        if let Err(error) = owner.install_catalog_role(&receipt) {
            let error = match error {
                super::StorageError::Pressure(error) => CreationError::Pressure(error),
                _ => CreationError::Binding,
            };
            return Err((receipt, error));
        }
        let representation = match ctx
            .memory()
            .pool(crate::resources::Pool::Native)
            .try_reserve(crate::resources::Capacity::new(
                std::mem::size_of::<Self>() as u64,
                1,
            )) {
            Ok(l) => l,
            Err(e) => return Err((receipt, CreationError::Pressure(e))),
        };
        let root = match receipt.root.try_clone() {
            Ok(r) => r,
            Err(e) => return Err((receipt, CreationError::Pressure(e))),
        };
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"KASCADA-CATALOG-CREATION-V1");
        for id in [
            intent.identity.partition.cluster().as_bytes(),
            intent.identity.partition.topic().as_bytes(),
            intent.identity.broker.as_bytes(),
            intent.identity.directory.as_bytes(),
        ] {
            hash.update(id);
        }
        hash.update(intent.identity.partition.index().to_le_bytes());
        hash.update(intent.operation);
        for n in [
            intent.catalog_revision,
            intent.config_revision.get(),
            intent.creation_epoch.get() as u64,
            intent.creation_broker_incarnation,
            intent.segment_generation,
            intent.checkpoint_generation,
            intent.generation_high_water,
            intent.checkpoint_revision,
            intent.state_revision,
            intent.broker_time as u64,
        ] {
            hash.update(n.to_le_bytes());
        }
        Ok(Self {
            intent,
            root,
            binding: owner.binding().clone(),
            authority: owner.authority(),
            intent_sha256: hash.finalize().into(),
            _representation: representation,
            catalog: Some(receipt),
            #[cfg(test)]
            _fixture_disk: None,
        })
    }
    pub(crate) fn intent(&self) -> &CreationIntent {
        &self.intent
    }
    pub(crate) fn binding(&self) -> &Binding {
        &self.binding
    }
    pub(crate) fn authority(&self) -> AuthorityInput {
        self.authority
    }
    pub(crate) fn root(&self) -> &RootLease {
        &self.root
    }
    pub(crate) fn intent_sha256(&self) -> [u8; 32] {
        self.intent_sha256
    }
    pub(crate) fn validate(&self, ctx: &ShardContext) -> Result<(), CreationError> {
        self.intent.validate()?;
        if self
            .catalog
            .as_ref()
            .is_some_and(|receipt| !receipt.current())
        {
            return Err(CreationError::Binding);
        }
        ctx.validate(&self.binding.owner)
            .map_err(|_| CreationError::Binding)?;
        self.root
            .validate(ctx)
            .map_err(|_| CreationError::Binding)?;
        if self.binding.partition != self.intent.identity.partition
            || self.binding.config != self.intent.config_revision
            || self.authority.lifecycle() != AuthorityLifecycle::Preparing
            || self.authority.operation() != self.intent.operation
            || self.authority.broker_incarnation() < self.intent.creation_broker_incarnation
        {
            return Err(CreationError::Binding);
        }
        Ok(())
    }
}

/// Isolated test authority, not a formatter/plugin/installed feature.
/// Exactly one issuance per partition in an isolated root/runtime; process recovery reconstructs
/// the durable intent under a fresh owner and charges its existing physical file.
#[cfg(test)]
pub(crate) mod qualification {
    use super::*;
    use crate::{
        buffer::OwnedBuffer,
        cpu::{CpuValue, CpuWork},
        disk::{DiskClass, PhysicalDisk},
        identity::{BrokerUuid, ClusterId, DirectoryId, PartitionId, TopicId},
        io::{IoAdapter, IoError, publication::PublicationPolicy},
        resources::{Capacity, Pool},
        storage::{PartitionOwner, Phase, StorageError},
    };
    use std::{mem::size_of, rc::Rc};
    // Default fixture identity only; every issuer derives its own complete key.
    pub(crate) const NAME: &str = ".qualification-creation.01010101010101010101010101010101-02020202020202020202020202020202-00000000.intent";
    pub(crate) const LENGTH: usize = 272;
    struct IntentNames {
        final_name: [u8; 128],
        temporary: [u8; 128],
        len: usize,
        _credit: Lease,
    }
    impl IntentNames {
        fn prepare(ctx: &ShardContext, intent: CreationIntent) -> Result<Self, CreationError> {
            let credit = ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(size_of::<Self>() as u64, 1))?;
            let mut names = Self {
                final_name: [0; 128],
                temporary: [0; 128],
                len: 0,
                _credit: credit,
            };
            let prefix = b".qualification-creation.";
            names.final_name[..prefix.len()].copy_from_slice(prefix);
            names.len = prefix.len();
            let partition = intent.identity.partition;
            let index = partition.index().to_be_bytes();
            for (n, key) in [
                partition.cluster().as_bytes().as_slice(),
                partition.topic().as_bytes().as_slice(),
                index.as_slice(),
            ]
            .into_iter()
            .enumerate()
            {
                if n != 0 {
                    names.final_name[names.len] = b'-';
                    names.len += 1;
                }
                for &byte in key {
                    let digits = b"0123456789abcdef";
                    names.final_name[names.len] = digits[(byte >> 4) as usize];
                    names.final_name[names.len + 1] = digits[(byte & 15) as usize];
                    names.len += 2;
                }
            }
            names.final_name[names.len..names.len + 7].copy_from_slice(b".intent");
            names.len += 7;
            names.temporary[..names.len].copy_from_slice(&names.final_name[..names.len]);
            names.temporary[names.len..names.len + 4].copy_from_slice(b".new");
            Ok(names)
        }
        fn final_name(&self) -> &str {
            std::str::from_utf8(&self.final_name[..self.len]).expect("fixed ASCII intent name")
        }
        fn temporary(&self) -> &str {
            std::str::from_utf8(&self.temporary[..self.len + 4])
                .expect("fixed ASCII temporary name")
        }
    }
    impl From<IoError> for CreationError {
        fn from(e: IoError) -> Self {
            Self::Io(e)
        }
    }
    impl From<ReserveError> for CreationError {
        fn from(e: ReserveError) -> Self {
            Self::Pressure(e)
        }
    }
    fn buffer(ctx: &ShardContext, bytes: usize) -> Result<OwnedBuffer, CreationError> {
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Native), bytes)
            .map_err(|e| CreationError::System(std::io::Error::other(e.to_string())))
    }
    pub(crate) fn encode(
        intent: CreationIntent,
        root: &RootLease,
    ) -> Result<[u8; LENGTH], CreationError> {
        intent.validate()?;
        let mut b = [0u8; LENGTH];
        b[..8].copy_from_slice(b"KASCQCI1");
        b[8..10].copy_from_slice(&1u16.to_le_bytes());
        b[10..12].copy_from_slice(&(LENGTH as u16).to_le_bytes());
        b[16..24].copy_from_slice(&root.identity().device().to_le_bytes());
        b[24..32].copy_from_slice(&root.identity().inode().to_le_bytes());
        b[32..48].copy_from_slice(intent.identity.partition.cluster().as_bytes());
        b[48..64].copy_from_slice(intent.identity.partition.topic().as_bytes());
        b[64..80].copy_from_slice(intent.identity.broker.as_bytes());
        b[80..96].copy_from_slice(intent.identity.directory.as_bytes());
        b[96..100].copy_from_slice(&intent.identity.partition.index().to_le_bytes());
        b[100..104].copy_from_slice(&intent.creation_epoch.get().to_le_bytes());
        b[104..120].copy_from_slice(&intent.operation);
        for (at, n) in [
            (120, intent.catalog_revision),
            (128, intent.config_revision.get()),
            (136, intent.state_revision),
            (144, intent.checkpoint_revision),
            (152, intent.segment_generation),
            (160, intent.checkpoint_generation),
            (168, intent.generation_high_water),
            (184, intent.creation_broker_incarnation),
            (232, 1),
            (248, 160),
        ] {
            b[at..at + 8].copy_from_slice(&n.to_le_bytes());
        }
        b[176..184].copy_from_slice(&intent.broker_time.to_le_bytes());
        let crc = crc32c::crc32c(&b[..268]);
        b[268..].copy_from_slice(&crc.to_le_bytes());
        Ok(b)
    }
    pub(crate) fn decode(bytes: &[u8], root: &RootLease) -> Result<CreationIntent, CreationError> {
        if bytes.len() != LENGTH
            || &bytes[..8] != b"KASCQCI1"
            || bytes[8..10] != 1u16.to_le_bytes()
            || bytes[10..12] != (LENGTH as u16).to_le_bytes()
            || bytes[12..16] != [0; 4]
            || bytes[256..268] != [0; 12]
            || crc32c::crc32c(&bytes[..268]) != u32::from_le_bytes(bytes[268..].try_into().unwrap())
        {
            return Err(CreationError::Intent);
        }
        let u = |at| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let s = |at| i64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        if u(16) != root.identity().device()
            || u(24) != root.identity().inode()
            || [192, 200, 208, 216, 224, 240].iter().any(|&at| u(at) != 0)
            || u(232) != 1
            || u(248) != 160
        {
            return Err(CreationError::Intent);
        }
        let invalid = |_| CreationError::Intent;
        let identity = StorageIdentity {
            partition: PartitionId::new(
                ClusterId::from_bytes(bytes[32..48].try_into().unwrap()).map_err(invalid)?,
                TopicId::from_bytes(bytes[48..64].try_into().unwrap()).map_err(invalid)?,
                i32::from_le_bytes(bytes[96..100].try_into().unwrap()),
            )
            .map_err(invalid)?,
            broker: BrokerUuid::from_bytes(bytes[64..80].try_into().unwrap()).map_err(invalid)?,
            directory: DirectoryId::from_bytes(bytes[80..96].try_into().unwrap())
                .map_err(invalid)?,
        };
        let intent = CreationIntent {
            identity,
            operation: bytes[104..120].try_into().unwrap(),
            catalog_revision: u(120),
            config_revision: ConfigVersion::new(u(128)).map_err(invalid)?,
            state_revision: u(136),
            checkpoint_revision: u(144),
            segment_generation: u(152),
            checkpoint_generation: u(160),
            generation_high_water: u(168),
            broker_time: s(176),
            creation_broker_incarnation: u(184),
            creation_epoch: LeaderEpoch::new(i32::from_le_bytes(
                bytes[100..104].try_into().unwrap(),
            ))
            .map_err(invalid)?,
        };
        intent.validate()?;
        Ok(intent)
    }
    struct Draft {
        root: RootLease,
        binding: Binding,
        authority: AuthorityInput,
        representation: Lease,
    }
    fn draft(
        ctx: &ShardContext,
        root: &RootLease,
        owner: &PartitionOwner,
        intent: CreationIntent,
    ) -> Result<Draft, CreationError> {
        intent.validate()?;
        owner.ensure_fixture_role().map_err(|error| match error {
            StorageError::Pressure(error) => CreationError::Pressure(error),
            _ => CreationError::Binding,
        })?;
        ctx.validate(&owner.binding().owner)
            .map_err(|_| CreationError::Binding)?;
        root.validate(ctx)?;
        let authority = owner.authority();
        if !root.same_root(owner.root())
            || root.identity() != owner.root().identity()
            || owner.phase() != Phase::Nonserving
            || owner.identity() != intent.identity
            || owner.authority_revision() != intent.catalog_revision
            || owner.binding().config != intent.config_revision
            || authority.lifecycle() != AuthorityLifecycle::Preparing
            || authority.operation() != intent.operation
            || authority.broker_incarnation() < intent.creation_broker_incarnation
        {
            return Err(CreationError::Binding);
        }
        let representation = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<CreationGrant>() as u64, 1))?;
        Ok(Draft {
            root: root.try_clone()?,
            binding: owner.binding().clone(),
            authority,
            representation,
        })
    }
    async fn digest(ctx: &ShardContext, bytes: &[u8]) -> Result<[u8; 32], CreationError> {
        let mut input = buffer(ctx, bytes.len())?;
        input.as_mut_slice().copy_from_slice(bytes);
        let input = input
            .try_share(ctx.memory().pool(Pool::Native))
            .map_err(|(_, e)| CreationError::System(std::io::Error::other(e.to_string())))?;
        let r = ctx
            .cpu()
            .submit(
                ctx,
                CpuWork::Digest {
                    input,
                    range: 0..bytes.len(),
                },
            )
            .map_err(|(_, e)| CreationError::Cpu(e))?;
        match r.await.into_value(ctx).map_err(CreationError::Cpu)? {
            CpuValue::Digests(d) => Ok(d.sha256),
            _ => Err(CreationError::Intent),
        }
    }
    async fn read_intent(
        ctx: &ShardContext,
        io: &Rc<IoAdapter>,
        root: &RootLease,
        expected: CreationIntent,
    ) -> Result<(CreationIntent, [u8; 32], crate::io::FileHandle), CreationError> {
        let names = IntentNames::prepare(ctx, expected)?;
        let r = io.open_at(root, names.final_name(), false)?;
        let file = r.wait()?.await??;
        drop(r);
        let r = io
            .read_at(&file, buffer(ctx, LENGTH + 1)?, 0)
            .map_err(|(_, e)| CreationError::Io(e))?;
        let result = r.wait()?.await?;
        drop(r);
        if result.bytes_completed != LENGTH || result.result.is_err() {
            return Err(CreationError::Intent);
        }
        let bytes = &result.buffer.as_slice()[..LENGTH];
        let intent = decode(bytes, root)?;
        if intent != expected {
            return Err(CreationError::Intent);
        }
        let sha = digest(ctx, bytes).await?;
        // The helper verifies the same named regular inode and nlink==1, then
        // actually reestablishes file/root-directory durability before issuance.
        let receipt = io.root_directory(root)?;
        let directory = receipt.wait()?.await??;
        drop(receipt);
        let receipt = io.synchronize_existing_file(&directory, names.final_name(), &file)?;
        let witness = receipt.wait()?.await??;
        drop(receipt);
        let identity = file.identity()?;
        if !witness.matches(&identity) {
            return Err(CreationError::Intent);
        }
        drop(witness);
        drop(identity);
        drop(directory);
        Ok((intent, sha, file))
    }
    fn finish(
        draft: Draft,
        intent: CreationIntent,
        sha: [u8; 32],
        disk: PhysicalDisk,
        ctx: &ShardContext,
    ) -> Result<CreationGrant, CreationError> {
        let grant = CreationGrant {
            intent,
            root: draft.root,
            binding: draft.binding,
            authority: draft.authority,
            intent_sha256: sha,
            _representation: draft.representation,
            catalog: None,
            _fixture_disk: Some(disk),
        };
        grant.validate(ctx)?;
        Ok(grant)
    }
    pub(crate) async fn persist_and_issue(
        ctx: &ShardContext,
        io: &Rc<IoAdapter>,
        root: &RootLease,
        owner: &PartitionOwner,
        intent: CreationIntent,
    ) -> Result<CreationGrant, CreationError> {
        let draft = draft(ctx, root, owner, intent)?;
        let names = IntentNames::prepare(ctx, intent)?;
        let bytes = encode(intent, root)?;
        let expected_sha = digest(ctx, &bytes).await?;
        let mut output = buffer(ctx, LENGTH)?;
        output.as_mut_slice().copy_from_slice(&bytes);
        let pending = ctx
            .disk()
            .try_preclaim_object(DiskClass::Temporary, LENGTH as u64)?;
        let pending = pending
            .preclaim_destination(ctx.disk(), DiskClass::Catalog)
            .map_err(|(_, e)| CreationError::Pressure(e))?;
        let r = io.root_directory(root)?;
        let directory = r.wait()?.await??;
        drop(r);
        let permit = io
            .prepare_publication(
                &directory,
                &[],
                names.temporary(),
                names.final_name(),
                PublicationPolicy::NewGeneration,
                output,
            )
            .map_err(|(_, e)| CreationError::Io(e))?;
        let mut disk = pending.bind_file_identity(permit.file_identity()?).retain();
        let r = permit.execute();
        let result = r.wait()?.await?;
        drop(r);
        let published = result.result.map_err(|e| CreationError::System(e.error))?;
        let (file, directory, witness) = published.into_parts();
        disk.resolve_published(witness)
            .map_err(|_| CreationError::Intent)?;
        drop(file);
        drop(directory);
        // Separate verification can refuse availability but cannot issue a grant
        // or authorize generation files. The durable intent then awaits recovery.
        let (actual, sha, file) = read_intent(ctx, io, root, intent).await?;
        drop(file);
        if actual != intent || sha != expected_sha {
            return Err(CreationError::Intent);
        }
        finish(draft, intent, sha, disk, ctx)
    }
    pub(crate) async fn recover_and_issue(
        ctx: &ShardContext,
        io: &Rc<IoAdapter>,
        root: &RootLease,
        owner: &PartitionOwner,
        expected: CreationIntent,
    ) -> Result<CreationGrant, CreationError> {
        let draft = draft(ctx, root, owner, expected)?;
        let (actual, sha, file) = read_intent(ctx, io, root, expected).await?;
        if actual != expected {
            return Err(CreationError::Intent);
        }
        let disk = ctx
            .disk()
            .try_preclaim_object(DiskClass::Catalog, LENGTH as u64)?
            .bind_file_identity(file.identity()?)
            .retain();
        drop(file);
        finish(draft, actual, sha, disk, ctx)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{qualification as q, *};
    use crate::{
        codec::envelope::StorageIdentity,
        config::BrokerConfig,
        identity::{
            AssignmentGeneration, BrokerUuid, ClusterId, DirectoryId, PartitionId, TopicId,
        },
        io::IoAdapter,
        resources::{Capacity, Count, Pool},
        routing::Partitions,
        runtime::{Foundation, WorkerError},
        storage::{PartitionOwner, TopicLimits},
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    use std::{
        future::Future,
        path::{Path, PathBuf},
        rc::Rc,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
            mpsc,
        },
        time::Duration,
    };
    const WAIT: Duration = Duration::from_secs(10);
    fn error(e: impl ToString) -> WorkerError {
        WorkerError(e.to_string())
    }
    pub(crate) struct Fixture(pub(crate) PathBuf);
    impl Fixture {
        pub(crate) fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "kascada-creation-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }
    pub(crate) fn definition() -> CreationIntent {
        CreationIntent {
            identity: StorageIdentity {
                partition: PartitionId::new(
                    ClusterId::from_bytes([1; 16]).unwrap(),
                    TopicId::from_bytes([2; 16]).unwrap(),
                    0,
                )
                .unwrap(),
                broker: BrokerUuid::from_bytes([3; 16]).unwrap(),
                directory: DirectoryId::from_bytes([4; 16]).unwrap(),
            },
            operation: [5; 16],
            catalog_revision: 9,
            config_revision: ConfigVersion::new(1).unwrap(),
            creation_epoch: LeaderEpoch::new(7).unwrap(),
            creation_broker_incarnation: 1,
            segment_generation: 1,
            checkpoint_generation: 2,
            generation_high_water: 2,
            checkpoint_revision: 1,
            state_revision: 1,
            broker_time: 0,
        }
    }
    pub(crate) fn check<F, U>(path: &Path, boot: u64, epoch: i32, assignment: u64, check: F)
    where
        F: Fn(ShardContext, Rc<IoAdapter>, RootLease, PartitionOwner, CreationIntent) -> U
            + Send
            + Sync
            + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        check_with_config(
            path,
            boot,
            epoch,
            assignment,
            BrokerConfig {
                shards: 2,
                ..Default::default()
            },
            check,
        );
    }
    pub(crate) fn check_with_config<F, U>(
        path: &Path,
        boot: u64,
        epoch: i32,
        assignment: u64,
        config: BrokerConfig,
        check: F,
    ) where
        F: Fn(ShardContext, Rc<IoAdapter>, RootLease, PartitionOwner, CreationIntent) -> U
            + Send
            + Sync
            + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        check_on_shard(
            path,
            FixtureOwner {
                boot,
                epoch,
                assignment,
                shard: 0,
            },
            config,
            check,
        );
    }
    pub(crate) struct FixtureOwner {
        pub(crate) boot: u64,
        pub(crate) epoch: i32,
        pub(crate) assignment: u64,
        pub(crate) shard: usize,
    }
    /// Isolated qualification adapter; production routing remains unchanged.
    pub(crate) fn check_on_shard<F, U>(
        path: &Path,
        fixture: FixtureOwner,
        config: BrokerConfig,
        check: F,
    ) where
        F: Fn(ShardContext, Rc<IoAdapter>, RootLease, PartitionOwner, CreationIntent) -> U
            + Send
            + Sync
            + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        check_on_partition(path, fixture, config, 0, check);
    }
    pub(crate) fn check_on_partition<F, U>(
        path: &Path,
        fixture: FixtureOwner,
        config: BrokerConfig,
        partition: u32,
        check: F,
    ) where
        F: Fn(ShardContext, Rc<IoAdapter>, RootLease, PartitionOwner, CreationIntent) -> U
            + Send
            + Sync
            + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        check_owner_set(path, fixture, config, false, partition, WAIT, check);
    }
    /// Finite qualification deadline for a bounded full-state matrix. Ordinary
    /// fixtures retain their existing deadline; production runtime is unchanged.
    pub(crate) fn check_with_timeout<F, U>(path: &Path, timeout: Duration, check: F)
    where
        F: Fn(ShardContext, Rc<IoAdapter>, RootLease, PartitionOwner, CreationIntent) -> U
            + Send
            + Sync
            + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        check_owner_set(
            path,
            FixtureOwner {
                boot: 1,
                epoch: 7,
                assignment: 1,
                shard: 0,
            },
            BrokerConfig {
                shards: 2,
                ..Default::default()
            },
            false,
            0,
            timeout,
            check,
        );
    }
    /// Both owners run concurrently in one Foundation with distinct partitions and a shared broker root.
    pub(crate) fn check_on_owners<F, U>(path: &Path, config: BrokerConfig, check: F)
    where
        F: Fn(ShardContext, Rc<IoAdapter>, RootLease, PartitionOwner, CreationIntent) -> U
            + Send
            + Sync
            + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        check_owner_set(
            path,
            FixtureOwner {
                boot: 1,
                epoch: 7,
                assignment: 1,
                shard: 0,
            },
            config,
            true,
            0,
            WAIT,
            check,
        );
    }
    fn check_owner_set<F, U>(
        path: &Path,
        fixture: FixtureOwner,
        config: BrokerConfig,
        all: bool,
        partition: u32,
        timeout: Duration,
        check: F,
    ) where
        F: Fn(ShardContext, Rc<IoAdapter>, RootLease, PartitionOwner, CreationIntent) -> U
            + Send
            + Sync
            + 'static,
        U: Future<Output = Result<(), WorkerError>> + 'static,
    {
        let FixtureOwner {
            boot,
            epoch,
            assignment,
            shard,
        } = fixture;
        assert!(u64::try_from(shard).unwrap() < config.shards);
        if all {
            assert_eq!(config.shards, 2);
        }
        let config = config.validate().unwrap();
        let driver = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
            Ok("native") => DriverMode::Native,
            Ok("polling") | Err(_) => DriverMode::Polling,
            _ => panic!("driver"),
        };
        let workers = WorkerOptions {
            driver,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap();
        let path = path.to_path_buf();
        let check = Arc::new(check);
        let expected = if all { config.raw().shards as usize } else { 1 };
        let (tx, rx) = mpsc::sync_channel(expected);
        let (root_tx, root_rx) = mpsc::sync_channel::<RootLease>(1);
        let root_rx = Arc::new(std::sync::Mutex::new(root_rx));
        let mut f = Foundation::start(workers, move |ctx| {
            let (root_tx, root_rx) = (root_tx.clone(), root_rx.clone());
            let (path, check, tx) = (path.clone(), check.clone(), tx.clone());
            async move {
                if all || ctx.shard() == shard {
                    let io = IoAdapter::new(&ctx).map_err(error)?;
                    let root = if all && ctx.shard() != 0 {
                        let deadline = std::time::Instant::now() + timeout;
                        loop {
                            let result = root_rx.lock().unwrap().try_recv();
                            match result {
                                Ok(root) => break root,
                                Err(mpsc::TryRecvError::Empty) => {
                                    if std::time::Instant::now() >= deadline {
                                        return Err(error("root handoff timed out"));
                                    }
                                    compio::time::sleep(Duration::from_millis(1)).await;
                                }
                                Err(e) => return Err(error(e)),
                            }
                        }
                    } else {
                        let r = RootLease::acquire(&ctx, &io, &path).map_err(error)?;
                        let root = r
                            .wait()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .map_err(error)?;
                        drop(r);
                        if all {
                            root_tx
                                .try_send(root.try_clone().map_err(error)?)
                                .map_err(error)?;
                        }
                        root
                    };
                    let mut intent = definition();
                    let index = if all { ctx.shard() as u32 } else { partition };
                    intent.identity.partition = PartitionId::new(
                        intent.identity.partition.cluster(),
                        intent.identity.partition.topic(),
                        i32::try_from(index).map_err(error)?,
                    )
                    .map_err(error)?;
                    intent.operation[0] = 5 + index as u8;
                    let binding = Binding {
                        partition: intent.identity.partition,
                        owner: ctx.token(),
                        assignment: AssignmentGeneration::new(assignment).unwrap(),
                        config: intent.config_revision,
                        epoch: LeaderEpoch::new(epoch).unwrap(),
                    };
                    let mut routes = Partitions::<1>::new(&ctx).map_err(error)?;
                    routes.insert(&ctx, binding.clone()).map_err(error)?;
                    let authority = AuthorityInput::new(
                        root.identity(),
                        intent.identity,
                        binding.assignment,
                        binding.config,
                        binding.epoch,
                        intent.catalog_revision,
                        boot,
                        intent.operation,
                        AuthorityLifecycle::Preparing,
                    )
                    .map_err(error)?;
                    let owner = PartitionOwner::bind(
                        &ctx,
                        root.try_clone().unwrap(),
                        routes.claim_storage(&ctx, binding.partition).unwrap(),
                        authority,
                        TopicLimits {
                            native_bytes: 1048576,
                            expanded_bytes: 16777216,
                            records: 65536,
                        },
                    )
                    .map_err(error)?;
                    check(ctx.clone(), io, root, owner, intent).await?;
                    tx.try_send(()).map_err(error)?;
                }
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        let done: Vec<_> = (0..expected).map(|_| rx.recv_timeout(timeout)).collect();
        let report = f.drain(timeout).unwrap();
        assert!(report.failure.is_none(), "{:?}", report.failure);
        for result in done {
            result.unwrap();
        }
        assert!(f.snapshot().threads_joined);
        for p in Pool::ALL {
            assert_eq!(f.memory().pool(p).used(), Capacity::ZERO, "{p:?}");
        }
        for c in Count::ALL {
            assert_eq!(f.counts().budget(c).used(), Capacity::ZERO, "{c:?}");
        }
        // Persistent qualification intent remains physically charged; normal
        // host fixture cleanup is deliberately not a witnessed disk refund.
    }
    #[test]
    fn strict_intent_codec_matches_independent_literal_and_rejects_damage() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |_, _, root, _, intent| async move {
            let bytes = q::encode(intent, &root).map_err(error)?;
            assert_eq!(q::decode(&bytes, &root).map_err(error)?, intent);
            let text =
                include_str!("../../tests/fixtures/storage-v1/qualification-creation-intent.hex");
            let digits: String = text.chars().filter(|c| !c.is_whitespace()).collect();
            let literal: Vec<u8> = (0..digits.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).unwrap())
                .collect();
            let mut normalized = bytes;
            normalized[16..24].copy_from_slice(&11u64.to_le_bytes());
            normalized[24..32].copy_from_slice(&22u64.to_le_bytes());
            let crc = crc32c::crc32c(&normalized[..268]);
            normalized[268..].copy_from_slice(&crc.to_le_bytes());
            assert_eq!(normalized.as_slice(), literal);
            for n in 0..q::LENGTH {
                assert!(q::decode(&bytes[..n], &root).is_err());
            }
            let mut trailing = bytes.to_vec();
            trailing.push(0);
            assert!(q::decode(&trailing, &root).is_err());
            for at in [
                0, 8, 10, 12, 16, 24, 32, 48, 64, 80, 104, 120, 136, 144, 152, 160, 168, 184, 192,
                200, 208, 216, 224, 232, 240, 248, 256,
            ] {
                let mut broken = bytes;
                broken[at] ^= 1;
                // The structural codec need not reject a structurally legal foreign
                // UUID/revision/time: exact expected-intent comparison does that.
                if [32, 48, 64, 80, 104, 120, 136, 144].contains(&at) {
                    if [136, 144].contains(&at) {
                        broken[at..at + 8].copy_from_slice(&2u64.to_le_bytes());
                    }
                    let crc = crc32c::crc32c(&broken[..268]);
                    broken[268..].copy_from_slice(&crc.to_le_bytes());
                    assert_ne!(q::decode(&broken, &root).map_err(error)?, intent);
                } else {
                    assert!(q::decode(&broken, &root).is_err());
                }
            }
            Ok(())
        });
    }
    #[test]
    fn durable_fixture_publication_reopens_before_issuing_grant() {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            |ctx, io, root, owner, intent| async move {
                let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                    .await
                    .map_err(error)?;
                grant.validate(&ctx).map_err(error)?;
                assert_eq!(grant.intent(), &intent);
                assert_eq!(grant.binding().epoch, intent.creation_epoch);
                assert_eq!(grant.root().identity(), root.identity());
                assert_ne!(grant.intent_sha256(), [0; 32]);
                Ok(())
            },
        );
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 1);
        assert_eq!(
            std::fs::read(fixture.0.join(q::NAME)).unwrap().len(),
            q::LENGTH
        );
    }
    #[test]
    fn missing_or_foreign_intent_cannot_issue_or_recreate() {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            |ctx, io, root, owner, intent| async move {
                assert!(
                    q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .is_err()
                );
                Ok(())
            },
        );
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
        check(
            &fixture.0,
            1,
            7,
            1,
            |ctx, io, root, owner, intent| async move {
                drop(
                    q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .map_err(error)?,
                );
                Ok(())
            },
        );
        let original = std::fs::read(fixture.0.join(q::NAME)).unwrap();
        check(
            &fixture.0,
            2,
            9,
            2,
            |ctx, io, root, owner, mut intent| async move {
                intent.state_revision += 1;
                assert!(
                    q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .is_err()
                );
                Ok(())
            },
        );
        assert_eq!(std::fs::read(fixture.0.join(q::NAME)).unwrap(), original);
    }
    #[test]
    fn issuance_pressure_and_invalid_reservations_fail_before_namespace_mutation() {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            |ctx, io, root, owner, mut intent| async move {
                intent.generation_high_water = 1;
                assert!(
                    q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .is_err()
                );
                intent.generation_high_water = 2;
                intent.broker_time = -1;
                assert!(
                    q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .is_err()
                );
                intent.broker_time = 0;
                let budget = ctx.memory().pool(Pool::Native);
                let held = budget
                    .try_reserve(Capacity::new(budget.limit().bytes - budget.used().bytes, 0))
                    .unwrap();
                assert!(matches!(
                    q::persist_and_issue(&ctx, &io, &root, &owner, intent).await,
                    Err(CreationError::Pressure(_))
                ));
                drop(held);
                Ok(())
            },
        );
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
    }
    #[test]
    fn linked_or_corrupt_durable_intent_cannot_reissue_authority() {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            |ctx, io, root, owner, intent| async move {
                drop(
                    q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .map_err(error)?,
                );
                Ok(())
            },
        );
        let path = fixture.0.join(q::NAME);
        let original = std::fs::read(&path).unwrap();
        let alias = fixture.0.join("intent-alias");
        std::fs::hard_link(&path, &alias).unwrap();
        check(
            &fixture.0,
            2,
            9,
            2,
            |ctx, io, root, owner, intent| async move {
                assert!(
                    q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .is_err()
                );
                Ok(())
            },
        );
        assert_eq!(std::fs::read(&path).unwrap(), original);
        std::fs::remove_file(alias).unwrap();
        let mut damaged = original.clone();
        damaged[104] ^= 1;
        std::fs::write(&path, &damaged).unwrap();
        check(
            &fixture.0,
            2,
            9,
            2,
            |ctx, io, root, owner, intent| async move {
                assert!(
                    q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .is_err()
                );
                Ok(())
            },
        );
        assert_eq!(std::fs::read(&path).unwrap(), damaged);
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 1);
    }
    #[test]
    fn foreign_definition_and_stale_incarnation_refuse_before_persistence() {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            |ctx, io, root, owner, intent| async move {
                let candidates = [
                    CreationIntent {
                        operation: [6; 16],
                        ..intent
                    },
                    CreationIntent {
                        catalog_revision: 10,
                        ..intent
                    },
                    CreationIntent {
                        config_revision: ConfigVersion::new(2).unwrap(),
                        ..intent
                    },
                    CreationIntent {
                        creation_broker_incarnation: 2,
                        ..intent
                    },
                    CreationIntent {
                        identity: StorageIdentity {
                            directory: DirectoryId::from_bytes([6; 16]).unwrap(),
                            ..intent.identity
                        },
                        ..intent
                    },
                ];
                for candidate in candidates {
                    assert!(matches!(
                        q::persist_and_issue(&ctx, &io, &root, &owner, candidate).await,
                        Err(CreationError::Binding)
                    ));
                }
                Ok(())
            },
        );
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
    }
    #[test]
    fn durable_grant_restores_across_actual_processes() {
        let fixture = Fixture::new();
        for phase in ["issue", "recover"] {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::creation::tests::grant_restore_subprocess",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("KASCADA_QUALIFICATION_CREATION_CHILD", phase)
                .env("KASCADA_QUALIFICATION_CREATION_ROOT", &fixture.0)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
        }
        assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 1);
    }
    #[test]
    fn grant_restore_subprocess() {
        let Ok(phase) = std::env::var("KASCADA_QUALIFICATION_CREATION_CHILD") else {
            return;
        };
        let path = PathBuf::from(std::env::var_os("KASCADA_QUALIFICATION_CREATION_ROOT").unwrap());
        let recovering = phase == "recover";
        assert!(recovering || phase == "issue");
        check(
            &path,
            if recovering { 2 } else { 1 },
            if recovering { 9 } else { 7 },
            if recovering { 2 } else { 1 },
            move |ctx, io, root, owner, intent| async move {
                let grant = if recovering {
                    q::recover_and_issue(&ctx, &io, &root, &owner, intent).await
                } else {
                    q::persist_and_issue(&ctx, &io, &root, &owner, intent).await
                }
                .map_err(error)?;
                grant.validate(&ctx).map_err(error)?;
                assert_eq!(grant.intent().creation_epoch.get(), 7);
                assert_eq!(grant.intent().creation_broker_incarnation, 1);
                assert_eq!(grant.binding().epoch.get(), if recovering { 9 } else { 7 });
                assert_eq!(
                    grant.binding().assignment.get(),
                    if recovering { 2 } else { 1 }
                );
                assert_eq!(
                    grant.authority().broker_incarnation(),
                    if recovering { 2 } else { 1 }
                );
                if !recovering {
                    // Abruptly terminate the issuing process after actual durable
                    // intent publication/readback, before any generation file exists.
                    std::process::exit(0);
                }
                Ok(())
            },
        );
    }
}
