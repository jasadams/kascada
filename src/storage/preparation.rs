//! Canonical initial preparation below catalog lifecycle and Serving barriers.
use super::{
    AdmissionScope, AuthorityLifecycle, PartitionOwner, StorageError,
    creation::{CreationGrant, CreationIntent},
};
use crate::{
    buffer::{OwnedBuffer, SharedBuffer},
    codec::{
        CodecError,
        envelope::{PayloadDigest, SegmentHeader, SnapshotHeader, SnapshotKind, StorageIdentity},
        state::{CheckpointReference, InventoryEntry, Limits, RecordKind, SourcePosition},
        storage_encode::{Checkpoint, PartitionState, Payload, Planner},
    },
    cpu::{CpuFailure, CpuValue, CpuWork},
    disk::{BoundPendingPhysicalDisk, DiskClass, PendingPhysicalDisk, PhysicalDisk},
    io::{
        CloseObservation, ExistingFile, FileHandle, IoAdapter, IoError, OrphanFile, OwnedOperation,
        PhysicalCloseWitness, Receipt,
        publication::{DirectoryHandle, NamespaceRetirement, PublicationFile, PublicationPolicy},
    },
    resources::{Capacity, Count, Lease, Pool},
    runtime::{ShardContext, TaskPermit},
};
use std::{fmt, mem::size_of, rc::Rc};

const LENGTHS: [usize; 3] = [160, 224, 340];
const FINALS: [&str; 3] = [
    "segment-0000000000000001.log",
    "checkpoint-0000000000000002",
    "partition.state",
];

#[derive(Debug)]
pub enum PreparationError {
    Ownership(StorageError),
    Authority,
    Encoding(CodecError),
    Io(IoError),
    Pressure,
    Damage,
    Cpu(CpuFailure),
    Publication,
}
impl fmt::Display for PreparationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "partition preparation: {self:?}")
    }
}
impl std::error::Error for PreparationError {}
impl From<IoError> for PreparationError {
    fn from(e: IoError) -> Self {
        Self::Io(e)
    }
}
impl From<CodecError> for PreparationError {
    fn from(e: CodecError) -> Self {
        Self::Encoding(e)
    }
}

/// Exact storage evidence, below catalog activation and client visibility.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreparedStorage {
    identity: StorageIdentity,
    root: super::root::RootInode,
    operation: [u8; 16],
    catalog_revision: u64,
    checkpoint_revision: u64,
    state_revision: u64,
    config_revision: u64,
    segment_generation: u64,
    checkpoint_generation: u64,
    generation_high_water: u64,
    creation_epoch: i32,
    initial_broker_time: i64,
    current_epoch: i32,
    broker_incarnation: u64,
    assignment_generation: u64,
    l: i64,
    c: i64,
    group_sequence: u64,
    source_position: u64,
    intent_sha256: [u8; 32],
    segment_sha256: [u8; 32],
    checkpoint_sha256: [u8; 32],
    state_sha256: [u8; 32],
    inventory_sha256: [u8; 32],
    segment_header: SegmentHeader,
}
impl PreparedStorage {
    pub fn identity(&self) -> StorageIdentity {
        self.identity
    }
    pub fn root(&self) -> super::root::RootInode {
        self.root
    }
    pub fn operation(&self) -> [u8; 16] {
        self.operation
    }
    pub fn catalog_revision(&self) -> u64 {
        self.catalog_revision
    }
    pub fn checkpoint_revision(&self) -> u64 {
        self.checkpoint_revision
    }
    pub fn state_revision(&self) -> u64 {
        self.state_revision
    }
    pub fn config_revision(&self) -> u64 {
        self.config_revision
    }
    pub fn segment_generation(&self) -> u64 {
        self.segment_generation
    }
    pub fn checkpoint_generation(&self) -> u64 {
        self.checkpoint_generation
    }
    pub fn generation_high_water(&self) -> u64 {
        self.generation_high_water
    }
    pub fn initial_broker_time(&self) -> i64 {
        self.initial_broker_time
    }
    pub fn creation_epoch(&self) -> i32 {
        self.creation_epoch
    }
    pub fn current_epoch(&self) -> i32 {
        self.current_epoch
    }
    pub fn broker_incarnation(&self) -> u64 {
        self.broker_incarnation
    }
    pub fn assignment_generation(&self) -> u64 {
        self.assignment_generation
    }
    pub fn l(&self) -> i64 {
        self.l
    }
    pub fn c(&self) -> i64 {
        self.c
    }
    pub fn group_sequence(&self) -> u64 {
        self.group_sequence
    }
    pub fn source_position(&self) -> u64 {
        self.source_position
    }
    pub fn intent_sha256(&self) -> [u8; 32] {
        self.intent_sha256
    }
    pub fn segment_sha256(&self) -> [u8; 32] {
        self.segment_sha256
    }
    pub fn checkpoint_sha256(&self) -> [u8; 32] {
        self.checkpoint_sha256
    }
    pub fn state_sha256(&self) -> [u8; 32] {
        self.state_sha256
    }
    /// Historic header decoded from the exact image qualified and published by preparation.
    pub(crate) fn segment_header(&self) -> SegmentHeader {
        self.segment_header
    }
    /// Digest of the exact qualified field-4 payload, including its row count.
    pub fn inventory_sha256(&self) -> [u8; 32] {
        self.inventory_sha256
    }
}

/// Canonical descriptors stay private: future reads clone these exact FileCores.
pub struct PreparedPartition {
    pub(crate) owner: PartitionOwner,
    pub(crate) files: [FileHandle; 3],
    pub(crate) directory: DirectoryHandle,
    pub(crate) disk: [PhysicalDisk; 3],
    pub(super) evidence: PreparedStorage,
    pub(super) _representation: Lease,
}
impl PreparedPartition {
    pub fn evidence(&self) -> &PreparedStorage {
        &self.evidence
    }
    pub fn owner(&self) -> &PartitionOwner {
        &self.owner
    }
    pub fn root_identity(&self) -> super::root::RootInode {
        self.directory.root_identity()
    }
    pub fn retained_file_count(&self) -> usize {
        self.files.len()
    }
    pub fn retained_capacity(&self) -> Capacity {
        self.disk.iter().fold(Capacity::ZERO, |sum, file| {
            Capacity::new(
                sum.bytes + file.charge().bytes,
                sum.items + file.charge().items,
            )
        })
    }
}
/// Mutation failures retain physical obligations and an Offline owner. Proven
/// admission refusals return the original nonserving owner and creation grant.
/// Drop never claims a physical disk refund.
pub struct PreparationFailure {
    pub owner: PartitionOwner,
    pub error: PreparationError,
    pub(crate) files: [Option<FileHandle>; 3],
    pub(crate) disk: [Option<PhysicalDisk>; 3],
    _representation: Lease,
    orphan_files: [Option<FileHandle>; 3],
    orphans: [Option<PhysicalDisk>; 3],
    _orphan_closes: [Option<CloseObservation>; 3],
    _orphan_retirements: [Option<NamespaceRetirement>; 3],
    _orphan_closed: [Option<PhysicalCloseWitness>; 3],
    _grant: CreationGrant,
    _directory: Option<DirectoryHandle>,
    reversible: bool,
}
impl PreparationFailure {
    /// Return original ownership only for a proven pre-mutation admission refusal.
    /// Damage, stale authority and uncertain publication stay Offline.
    #[allow(clippy::result_large_err)]
    pub fn into_refusal(self) -> Result<(PartitionOwner, CreationGrant, PreparationError), Self> {
        if !self.reversible {
            return Err(self);
        }
        Ok((self.owner, self._grant, self.error))
    }

    pub fn retained_file_count(&self) -> usize {
        self.files
            .iter()
            .chain(self.orphan_files.iter())
            .filter(|file| file.is_some())
            .count()
    }
    pub fn retained_capacity(&self) -> Capacity {
        self.disk
            .iter()
            .chain(self.orphans.iter())
            .flatten()
            .fold(Capacity::ZERO, |sum, file| {
                Capacity::new(
                    sum.bytes + file.charge().bytes,
                    sum.items + file.charge().items,
                )
            })
    }
}
pub struct PreparationPermit {
    owner: PartitionOwner,
    grant: CreationGrant,
    io: Rc<IoAdapter>,
    output: OwnedOperation<Result<PreparedPartition, PreparationFailure>>,
    task: TaskPermit,
    plan: Plan,
    #[cfg(test)]
    fault: Option<(usize, crate::io::publication::FixturePublicationFault)>,
    #[cfg(test)]
    pause: Option<(
        usize,
        crate::io::publication::FixturePublicationBoundary,
        crate::io::publication::FixturePublicationGate,
    )>,
}
struct Plan {
    buffers: [Option<OwnedBuffer>; 3],
    validation: [Option<SharedBuffer>; 3],
    pending: [Option<PendingPhysicalDisk>; 3],
    hashes: [[u8; 32]; 3],
    inventory_sha256: [u8; 32],
    segment_header: SegmentHeader,
    names: Names,
    _operation: AdmissionScope,
    representation: Lease,
    _snapshot: Lease,
}
struct Names {
    directory: [u8; 64],
    directory_len: usize,
    temporary: [[u8; 64]; 3],
}
pub(crate) fn directory_name(intent: &CreationIntent) -> [u8; 59] {
    Names::new(intent).directory[..59]
        .try_into()
        .expect("fixed canonical namespace")
}
impl Names {
    fn new(intent: &CreationIntent) -> Self {
        let mut directory = [0; 64];
        directory[..6].copy_from_slice(b"topic-");
        hex(
            intent.identity.partition.topic().as_bytes(),
            &mut directory[6..38],
        );
        directory[38..49].copy_from_slice(b"-partition-");
        let mut number = intent.identity.partition.index() as u32;
        for slot in directory[49..59].iter_mut().rev() {
            *slot = b'0' + (number % 10) as u8;
            number /= 10;
        }
        let mut temporary = [[0; 64]; 3];
        for (index, name) in temporary.iter_mut().enumerate() {
            name[..5].copy_from_slice(b".new-");
            hex(&intent.operation, &mut name[5..37]);
            name[37] = b'-';
            name[38] = b'0' + index as u8;
        }
        Self {
            directory,
            directory_len: 59,
            temporary,
        }
    }
    fn directory(&self) -> &str {
        std::str::from_utf8(&self.directory[..self.directory_len]).expect("ASCII namespace")
    }
    fn temporary(&self, index: usize) -> &str {
        std::str::from_utf8(&self.temporary[index][..39]).expect("ASCII namespace")
    }
}
fn hex(source: &[u8], out: &mut [u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for (value, pair) in source.iter().zip(out.as_chunks_mut::<2>().0) {
        pair[0] = HEX[(value >> 4) as usize];
        pair[1] = HEX[(value & 15) as usize];
    }
}

impl PartitionOwner {
    /// No mutation on refusal; exclusive owner and original grant are returned.
    #[allow(clippy::result_large_err)]
    pub fn prepare_empty(
        self,
        grant: CreationGrant,
        io: &Rc<IoAdapter>,
    ) -> Result<PreparationPermit, (Self, CreationGrant, PreparationError)> {
        let prepare = (|| {
            let ctx = self.context();
            self.verify_storage().map_err(PreparationError::Ownership)?;
            grant
                .validate(ctx)
                .map_err(|_| PreparationError::Authority)?;
            let b = grant.binding();
            let a = grant.authority();
            if grant.intent().identity != self.identity()
                || grant.root().identity() != self.root().identity()
                || !b.owner.same_runtime(&self.binding().owner)
                || b.owner.shard() != self.binding().owner.shard()
                || b.assignment != self.binding().assignment
                || b.config != self.binding().config
                || b.epoch != self.binding().epoch
                || a.operation() != self.authority().operation()
                || a.broker_incarnation() != self.authority().broker_incarnation()
                || self.authority().lifecycle() != AuthorityLifecycle::Preparing
                || grant.intent().catalog_revision != self.authority_revision()
            {
                return Err(PreparationError::Authority);
            }
            let operation = self
                .admit_storage(
                    size_of::<Plan>()
                        + size_of::<PreparedPartition>().max(size_of::<PreparationFailure>())
                        + 2 * LENGTHS.iter().sum::<usize>(),
                )
                .map_err(PreparationError::Ownership)?;
            let representation = ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(
                    size_of::<PreparedPartition>().max(size_of::<PreparationFailure>()) as u64,
                    1,
                ))
                .map_err(|_| PreparationError::Pressure)?;
            let (buffers, hashes) = encode_empty(ctx, grant.intent())?;
            // Four fixed fields, 52 exact payload bytes; no live inventory scan.
            let inventory_sha256 = inventory_digest(buffers[2].as_slice())?;
            let segment_header =
                SegmentHeader::decode_for(buffers[0].as_slice(), grant.intent().identity)?;
            let mut validation = std::array::from_fn(|_| None);
            let mut pending = std::array::from_fn(|_| None);
            for (index, buffer) in buffers.iter().enumerate() {
                let mut copy =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), LENGTHS[index])
                        .map_err(|_| PreparationError::Pressure)?;
                copy.as_mut_slice().copy_from_slice(buffer.as_slice());
                validation[index] = Some(
                    copy.try_share(ctx.memory().pool(Pool::Checkpoint))
                        .map_err(|_| PreparationError::Pressure)?,
                );
                let class = if index == 0 {
                    DiskClass::Log
                } else {
                    DiskClass::Checkpoint
                };
                let claim = ctx
                    .disk()
                    .try_preclaim_object(DiskClass::Temporary, LENGTHS[index] as u64)
                    .map_err(|_| PreparationError::Pressure)?;
                pending[index] = Some(
                    claim
                        .preclaim_destination(ctx.disk(), class)
                        .map_err(|_| PreparationError::Pressure)?,
                );
            }
            let output = io.precharge_owned()?;
            let snapshot = ctx
                .counts()
                .budget(Count::SnapshotJobs)
                .try_reserve(Capacity::new(0, 1))
                .map_err(|_| PreparationError::Pressure)?;
            let task = ctx
                .reserve_task(64 * 1024)
                .map_err(|_| PreparationError::Pressure)?;
            Ok((
                output,
                task,
                Plan {
                    buffers: buffers.map(Some),
                    validation,
                    pending,
                    hashes,
                    inventory_sha256,
                    segment_header,
                    names: Names::new(grant.intent()),
                    _operation: operation,
                    representation,
                    _snapshot: snapshot,
                },
            ))
        })();
        match prepare {
            Ok((output, task, plan)) => Ok(PreparationPermit {
                owner: self,
                grant,
                io: io.clone(),
                output,
                task,
                plan,
                #[cfg(test)]
                fault: None,
                #[cfg(test)]
                pause: None,
            }),
            Err(error) => Err((self, grant, error)),
        }
    }
}

fn payload(out: &mut [u8], value: Payload<'_>) -> Result<(), PreparationError> {
    let mut planner = Planner::new(value, Limits::default())?;
    if !planner.step(128)? {
        return Err(PreparationError::Encoding(CodecError::Pressure));
    }
    let mut cursor = planner.finish()?.cursor(out)?;
    if !cursor.step(65536)? {
        return Err(PreparationError::Encoding(CodecError::Pressure));
    }
    Ok(())
}
fn digest(bytes: &[u8]) -> Result<crate::codec::envelope::Digests, PreparationError> {
    let mut digest = PayloadDigest::new(bytes.len());
    if !digest.step(bytes, 65536)? {
        return Err(PreparationError::Encoding(CodecError::Pressure));
    }
    Ok(digest.finish()?)
}
fn snapshot(
    buffer: &mut OwnedBuffer,
    kind: SnapshotKind,
    intent: &CreationIntent,
    revision: u64,
) -> Result<(), PreparationError> {
    let data = buffer.as_mut_slice();
    let header = SnapshotHeader {
        kind,
        identity: intent.identity,
        revision,
        payload_length: (data.len() - 112) as u64,
        payload_crc: digest(&data[112..])?.crc32c,
    };
    header.encode((&mut data[..112]).try_into().expect("fixed header"), 340)?;
    Ok(())
}
/// Only the fixed empty definition: at most 724 input bytes, no collection scan.
fn encode_empty(
    ctx: &ShardContext,
    intent: &CreationIntent,
) -> Result<([OwnedBuffer; 3], [[u8; 32]; 3]), PreparationError> {
    let mut segment = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), 160)
        .map_err(|_| PreparationError::Pressure)?;
    SegmentHeader {
        identity: intent.identity,
        leader_epoch: intent.creation_epoch.get(),
        generation: 1,
        base_offset: 0,
        predecessor_generation: 0,
        predecessor_c: 0,
    }
    .encode(segment.as_mut_slice().try_into().expect("fixed header"))?;
    let mut checkpoint = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), 224)
        .map_err(|_| PreparationError::Pressure)?;
    payload(
        &mut checkpoint.as_mut_slice()[112..],
        Payload::Checkpoint(Checkpoint {
            l: 0,
            c: 0,
            source: SourcePosition {
                generation: 1,
                group_sequence: 0,
                byte_position: 160,
            },
            epochs: &[],
            producers: &[],
            coordinator: &[],
            last_broker_time: intent.broker_time,
        }),
    )?;
    snapshot(
        &mut checkpoint,
        SnapshotKind::Checkpoint,
        intent,
        intent.checkpoint_revision,
    )?;
    let checkpoint_sha = digest(checkpoint.as_slice())?.sha256;
    let inventory = [InventoryEntry {
        generation: 1,
        base: 0,
        status: 2,
        terminal_c: -1,
        terminal_seal_end: 0,
        terminal_group_sequence: 0,
    }];
    let mut state = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), 340)
        .map_err(|_| PreparationError::Pressure)?;
    payload(
        &mut state.as_mut_slice()[112..],
        Payload::PartitionState(PartitionState {
            generation_high_water: 2,
            l: 0,
            active_generation: 1,
            inventory: &inventory,
            checkpoint: CheckpointReference {
                generation: 2,
                c: 0,
                group_sequence: 0,
                byte_position: 160,
                sha256: checkpoint_sha,
            },
            lifecycle_operation: intent.operation,
            format_config_revision: intent.config_revision.get(),
            pending_roll: None,
        }),
    )?;
    snapshot(
        &mut state,
        SnapshotKind::State,
        intent,
        intent.state_revision,
    )?;
    let hashes = [
        digest(segment.as_slice())?.sha256,
        checkpoint_sha,
        digest(state.as_slice())?.sha256,
    ];
    Ok(([segment, checkpoint, state], hashes))
}

// Uses the shared wire field selector; this initial image is fixed-size and its
// whole-file CPU validation/digest is still required before evidence publication.
fn inventory_digest(state: &[u8]) -> Result<[u8; 32], PreparationError> {
    let payload = state.get(112..).ok_or(PreparationError::Damage)?;
    for field in
        crate::codec::state::RecordRef::payload(RecordKind::PartitionState, payload).fields()
    {
        let field = field?;
        if field.id == 4 {
            if field.bytes.len() != 52 {
                return Err(PreparationError::Damage);
            }
            return Ok(digest(field.bytes)?.sha256);
        }
    }
    Err(PreparationError::Damage)
}

impl PreparationPermit {
    #[cfg(test)]
    fn fixture_fail(
        mut self,
        index: usize,
        fault: crate::io::publication::FixturePublicationFault,
    ) -> Self {
        self.fault = Some((index, fault));
        self
    }
    #[cfg(test)]
    fn fixture_pause(
        mut self,
        index: usize,
        boundary: crate::io::publication::FixturePublicationBoundary,
        gate: crate::io::publication::FixturePublicationGate,
    ) -> Self {
        self.pause = Some((index, boundary, gate));
        self
    }
    /// Accepted work is owned by the runtime; dropping the receipt drops interest.
    pub fn execute(self) -> Receipt<Result<PreparedPartition, PreparationFailure>> {
        let Self {
            owner,
            grant,
            io,
            output,
            task,
            plan,
            #[cfg(test)]
            fault,
            #[cfg(test)]
            pause,
        } = self;
        let work = Work {
            owner,
            grant,
            io: io.clone(),
            plan,
            files: std::array::from_fn(|_| None),
            disk: std::array::from_fn(|_| None),
            directory: None,
            orphan_files: std::array::from_fn(|_| None),
            orphans: std::array::from_fn(|_| None),
            orphan_closes: std::array::from_fn(|_| None),
            orphan_retirements: std::array::from_fn(|_| None),
            orphan_closed: std::array::from_fn(|_| None),
            mutation_started: false,
            #[cfg(test)]
            fault,
            #[cfg(test)]
            pause,
        };
        let future = work.run();
        #[cfg(test)]
        assert!(std::mem::size_of_val(&future) <= 64 * 1024);
        io.start_owned(output, task, future)
    }
}
struct Work {
    owner: PartitionOwner,
    grant: CreationGrant,
    io: Rc<IoAdapter>,
    plan: Plan,
    files: [Option<FileHandle>; 3],
    disk: [Option<PhysicalDisk>; 3],
    directory: Option<DirectoryHandle>,
    #[cfg(test)]
    fault: Option<(usize, crate::io::publication::FixturePublicationFault)>,
    #[cfg(test)]
    pause: Option<(
        usize,
        crate::io::publication::FixturePublicationBoundary,
        crate::io::publication::FixturePublicationGate,
    )>,
    orphan_files: [Option<FileHandle>; 3],
    orphans: [Option<PhysicalDisk>; 3],
    orphan_closes: [Option<CloseObservation>; 3],
    orphan_retirements: [Option<NamespaceRetirement>; 3],
    orphan_closed: [Option<PhysicalCloseWitness>; 3],
    mutation_started: bool,
}
impl Work {
    async fn qualify(&mut self) -> Result<(), PreparationError> {
        let ctx = self.owner.context();
        for (index, length) in LENGTHS.iter().copied().enumerate() {
            let source = self.plan.validation[index]
                .take()
                .expect("precharged immutable definition");
            if index != 0 {
                let receipt = ctx
                    .cpu()
                    .submit(
                        ctx,
                        CpuWork::ValidateState {
                            input: source.try_clone().map_err(|_| PreparationError::Pressure)?,
                            range: 112..length,
                            kind: if index == 1 {
                                RecordKind::Checkpoint
                            } else {
                                RecordKind::PartitionState
                            },
                            nested: false,
                        },
                    )
                    .map_err(|(_, failure)| PreparationError::Cpu(failure))?;
                match receipt
                    .await
                    .into_value(ctx)
                    .map_err(PreparationError::Cpu)?
                {
                    CpuValue::State(Ok(_)) => {}
                    CpuValue::Failed(failure) => return Err(PreparationError::Cpu(failure)),
                    _ => return Err(PreparationError::Cpu(CpuFailure::InvalidInput)),
                }
            }
            let receipt = ctx
                .cpu()
                .submit(
                    ctx,
                    CpuWork::Digest {
                        input: source,
                        range: 0..length,
                    },
                )
                .map_err(|(_, failure)| PreparationError::Cpu(failure))?;
            match receipt
                .await
                .into_value(ctx)
                .map_err(PreparationError::Cpu)?
            {
                CpuValue::Digests(d) if d.sha256 == self.plan.hashes[index] => {}
                CpuValue::Failed(failure) => return Err(PreparationError::Cpu(failure)),
                _ => return Err(PreparationError::Cpu(CpuFailure::InvalidInput)),
            }
        }
        Ok(())
    }
    // Owned error data remains inline; no fallible post-mutation error box.
    #[allow(clippy::result_large_err)]
    async fn run(mut self) -> Result<PreparedPartition, PreparationFailure> {
        if let Err(error) = self.prepare().await {
            let reversible = !self.mutation_started
                && self.disk.iter().all(Option::is_none)
                && self.orphans.iter().all(Option::is_none)
                && matches!(
                    error,
                    PreparationError::Pressure
                        | PreparationError::Cpu(CpuFailure::Pressure)
                        | PreparationError::Io(IoError::Admission(_))
                        | PreparationError::Ownership(StorageError::Pressure(_))
                );
            if !reversible {
                self.owner.fence();
            }
            return Err(PreparationFailure {
                owner: self.owner,
                error,
                files: self.files,
                disk: self.disk,
                orphan_files: self.orphan_files,
                orphans: self.orphans,
                _orphan_closes: self.orphan_closes,
                _orphan_retirements: self.orphan_retirements,
                _orphan_closed: self.orphan_closed,
                _grant: self.grant,
                _directory: self.directory,
                reversible,
                _representation: self.plan.representation,
            });
        }
        let intent = self.grant.intent();
        let evidence = PreparedStorage {
            identity: intent.identity,
            root: self.grant.root().identity(),
            operation: intent.operation,
            catalog_revision: intent.catalog_revision,
            checkpoint_revision: intent.checkpoint_revision,
            state_revision: intent.state_revision,
            config_revision: intent.config_revision.get(),
            segment_generation: 1,
            checkpoint_generation: 2,
            generation_high_water: 2,
            creation_epoch: intent.creation_epoch.get(),
            initial_broker_time: intent.broker_time,
            current_epoch: self.owner.binding().epoch.get(),
            broker_incarnation: self.owner.authority().broker_incarnation(),
            assignment_generation: self.owner.binding().assignment.get(),
            l: 0,
            c: 0,
            group_sequence: 0,
            source_position: 160,
            intent_sha256: self.grant.intent_sha256(),
            segment_sha256: self.plan.hashes[0],
            checkpoint_sha256: self.plan.hashes[1],
            state_sha256: self.plan.hashes[2],
            inventory_sha256: self.plan.inventory_sha256,
            segment_header: self.plan.segment_header,
        };
        Ok(PreparedPartition {
            owner: self.owner,
            files: self.files.map(|file| file.expect("all durably prepared")),
            disk: self
                .disk
                .map(|disk| disk.expect("all physical objects accounted")),
            directory: self.directory.expect("published common directory"),
            evidence,
            _representation: self.plan.representation,
        })
    }
    async fn prepare(&mut self) -> Result<(), PreparationError> {
        self.qualify().await?;
        self.owner
            .verify_storage()
            .map_err(PreparationError::Ownership)?;
        self.grant
            .validate(self.owner.context())
            .map_err(|_| PreparationError::Authority)?;
        let root_receipt = self.io.root_directory(self.grant.root())?;
        let root = root_receipt.wait()?.await??;
        drop(root_receipt);
        let receipt = self
            .io
            .open_descendant_directory(&root, &[self.plan.names.directory()])?;
        let opened = receipt.wait()?.await?;
        drop(receipt);
        let existing = match opened {
            Ok(directory) => Some(directory),
            Err(IoError::System(error)) if error.raw_os_error() == Some(libc::ENOENT) => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(directory) = &existing {
            let allowed = [
                FINALS[0],
                FINALS[1],
                FINALS[2],
                self.plan.names.temporary(0),
                self.plan.names.temporary(1),
                self.plan.names.temporary(2),
            ];
            let receipt = self.io.inventory_directory(directory, allowed)?;
            receipt.wait()?.await??;
            drop(receipt);
            // Classify every exact final before touching storage. A published
            // state with a missing dependency is damage, not a fresh fallback.
            for (index, name) in FINALS.iter().enumerate() {
                let receipt = self.io.open_directory_file(directory, name)?;
                let opened = receipt.wait()?.await?;
                drop(receipt);
                match opened {
                    Ok(file) => {
                        let buffer = OwnedBuffer::try_zeroed(
                            self.owner.context().memory().pool(Pool::Checkpoint),
                            LENGTHS[index] + 1,
                        )
                        .map_err(|_| PreparationError::Pressure)?;
                        let receipt = self
                            .io
                            .read_at(&file, buffer, 0)
                            .map_err(|(_, error)| PreparationError::Io(error))?;
                        let read = receipt.wait()?.await?;
                        drop(receipt);
                        // EOF is reported as a short read. Exact byte equality
                        // binds all identity/revision/hash fields to the intent.
                        if read.result.is_err()
                            || read.bytes_completed != LENGTHS[index]
                            || &read.buffer.as_slice()[..LENGTHS[index]]
                                != self.plan.buffers[index]
                                    .as_ref()
                                    .expect("definition retained")
                                    .as_slice()
                        {
                            return Err(PreparationError::Damage);
                        }
                        self.files[index] = Some(file);
                    }
                    Err(IoError::System(error)) if error.raw_os_error() == Some(libc::ENOENT) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            if (self.files[1].is_some() && self.files[0].is_none())
                || (self.files[2].is_some() && (self.files[0].is_none() || self.files[1].is_none()))
            {
                return Err(PreparationError::Damage);
            }
        }
        // The intent determines these three temporary names. Only a bounded
        // exact prefix of this operation's definition is an eligible orphan;
        // unknown/oversized/mismatching objects are damage and stay untouched.
        let mut orphan_files: [Option<FileHandle>; 3] = std::array::from_fn(|_| None);
        let mut orphan_pending = std::array::from_fn::<_, 3, _>(|_| None);
        if let Some(directory) = &existing {
            for index in 0..3 {
                let receipt = self
                    .io
                    .open_directory_file(directory, self.plan.names.temporary(index))?;
                let opened = receipt.wait()?.await?;
                drop(receipt);
                let file = match opened {
                    Ok(file) => file,
                    Err(IoError::System(error)) if error.raw_os_error() == Some(libc::ENOENT) => {
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                let receipt = self.io.file_metadata(&file)?;
                let metadata = receipt.wait()?.await??;
                drop(receipt);
                if metadata.length > LENGTHS[index] as u64 || metadata.links != 1 {
                    return Err(PreparationError::Damage);
                }
                let mut claim = Some(
                    self.owner
                        .context()
                        .disk()
                        .try_preclaim_object(DiskClass::Temporary, metadata.length)
                        .map_err(|_| PreparationError::Pressure)?,
                );
                let buffer = OwnedBuffer::try_zeroed(
                    self.owner.context().memory().pool(Pool::Checkpoint),
                    metadata.length as usize + 1,
                )
                .map_err(|_| PreparationError::Pressure)?;
                let receipt = self
                    .io
                    .read_at(&file, buffer, 0)
                    .map_err(|(_, error)| PreparationError::Io(error))?;
                let read = receipt.wait()?.await?;
                drop(receipt);
                let length = metadata.length as usize;
                if read.result.is_err()
                    || read.bytes_completed != length
                    || read.buffer.as_slice()[..length]
                        != self.plan.buffers[index]
                            .as_ref()
                            .expect("definition retained")
                            .as_slice()[..length]
                {
                    return Err(PreparationError::Damage);
                }
                orphan_pending[index] = Some(
                    claim
                        .take()
                        .expect("preclaimed actual orphan")
                        .bind_file_identity(file.identity()?),
                );
                orphan_files[index] = Some(file);
            }
        }
        let mut requests: [Option<PublicationFile<'_>>; 3] = std::array::from_fn(|_| None);
        let mut missing_slots = [0usize; 3];
        let mut missing_count = 0;
        for (index, name) in FINALS.iter().enumerate() {
            if self.files[index].is_none() {
                missing_slots[missing_count] = index;
                requests[missing_count] = Some(PublicationFile {
                    temporary: self.plan.names.temporary(index),
                    final_name: name,
                    // Initial state is also exclusive: a mismatching existing
                    // state cannot be hidden by the later replacement policy.
                    policy: if index == 2 {
                        PublicationPolicy::NewPartitionState
                    } else {
                        PublicationPolicy::NewGeneration
                    },
                    buffer: self.plan.buffers[index].take().expect("missing definition"),
                });
                missing_count += 1;
            }
        }
        let ancestors = [self.plan.names.directory()];
        let has_missing = requests.iter().any(Option::is_some);
        let bundle = if has_missing {
            Some(
                self.io
                    .prepare_publication_bundle(&root, &ancestors, requests)
                    .map_err(|(_, error)| PreparationError::Io(error))?,
            )
        } else {
            None
        };
        #[cfg(test)]
        let bundle = bundle.map(|mut bundle| {
            if let Some((index, fault)) = self.fault {
                let slot = missing_slots[..missing_count]
                    .iter()
                    .position(|&missing| missing == index)
                    .expect("fault targets a missing file");
                bundle = bundle.fixture_fail(slot, fault);
            }
            if let Some((index, boundary, gate)) = self.pause.take() {
                let slot = missing_slots[..missing_count]
                    .iter()
                    .position(|&missing| missing == index)
                    .expect("pause targets missing file");
                bundle.fixture_pause_after(slot, boundary, gate);
            }
            bundle
        });
        let dense_ids = match &bundle {
            Some(bundle) => bundle.file_identities()?,
            None => std::array::from_fn(|_| None),
        };
        let mut ids = std::array::from_fn::<_, 3, _>(|_| None);
        for (slot, identity) in dense_ids.into_iter().enumerate() {
            if let Some(identity) = identity {
                ids[missing_slots[slot]] = Some(identity);
            }
        }
        let mut bound: [Option<BoundPendingPhysicalDisk>; 3] = std::array::from_fn(|_| None);
        for (index, identity) in ids.into_iter().enumerate() {
            let identity = match identity {
                Some(identity) => identity,
                None => self.files[index]
                    .as_ref()
                    .expect("existing canonical file")
                    .identity()?,
            };
            bound[index] = Some(
                self.plan.pending[index]
                    .take()
                    .expect("complete disk plan")
                    .bind_file_identity(identity),
            );
        }
        let mut closes = std::array::from_fn::<_, 3, _>(|_| None);
        for (index, file) in orphan_files.iter().enumerate() {
            if let Some(file) = file {
                closes[index] = Some(file.observe_close()?);
            }
        }
        let reconciliation = if let Some(directory) = &existing {
            let canonical = std::array::from_fn(|index| {
                self.files[index].as_ref().map(|file| ExistingFile {
                    file,
                    name: FINALS[index],
                })
            });
            let orphans = std::array::from_fn(|index| {
                orphan_files[index].as_ref().map(|file| OrphanFile {
                    file,
                    name: self.plan.names.temporary(index),
                })
            });
            Some(
                self.io
                    .prepare_reconciliation(&root, &ancestors, directory, canonical, orphans)?,
            )
        } else {
            None
        };
        // Every file, namespace action, helper/control result and actual-close
        // observer is admitted before the first mutation. Two serial plans use
        // at most the shard's two synchronization allowances.
        for (index, claim) in bound.iter_mut().enumerate() {
            if self.files[index].is_some() {
                self.disk[index] = Some(claim.take().expect("complete disk plan").retain());
            }
        }
        self.orphans = orphan_pending.map(|claim| claim.map(BoundPendingPhysicalDisk::retain));
        self.orphan_files = orphan_files;
        self.orphan_closes = closes;
        self.directory = existing;
        if let Some(reconciliation) = reconciliation {
            let receipt = reconciliation.execute().map_err(|(_, error)| error)?;
            self.mutation_started = true;
            let result = receipt.wait()?.await?;
            drop(receipt);
            for (index, publication) in result.existing.into_iter().enumerate() {
                if let Some(publication) = publication {
                    self.disk[index]
                        .as_mut()
                        .expect("accounted existing object")
                        .resolve_published(publication)
                        .map_err(|_| PreparationError::Publication)?;
                }
            }
            for (index, retirement) in result.orphans.into_iter().enumerate() {
                if let Some(retirement) = retirement {
                    self.orphan_retirements[index] = Some(retirement);
                    drop(self.orphan_files[index].take());
                    let closed = self.orphan_closes[index]
                        .take()
                        .expect("preaccepted close observer")
                        .wait()
                        .await?;
                    let namespace = self.orphan_retirements[index]
                        .take()
                        .expect("actual namespace barrier");
                    let physical = self.orphans[index].take().expect("accounted actual orphan");
                    if let Err((physical, namespace, closed)) =
                        physical.confirm_removed(namespace, closed)
                    {
                        self.orphans[index] = Some(physical);
                        self.orphan_retirements[index] = Some(namespace);
                        self.orphan_closed[index] = Some(closed);
                        return Err(PreparationError::Publication);
                    }
                }
            }
            if let Some(failure) = result.failure {
                return Err(PreparationError::Io(IoError::System(failure.error)));
            }
        }
        if let Some(bundle) = bundle {
            // Missing-file reservations remain reversible throughout existing
            // reconciliation. Retain only when their creation plan can execute.
            for (index, claim) in bound.into_iter().enumerate() {
                if let Some(claim) = claim {
                    self.disk[index] = Some(claim.retain());
                }
            }
            self.mutation_started = true;
            let receipt = bundle.execute();
            let result = receipt.wait()?.await?;
            drop(receipt);
            let mut failed = false;
            for (slot, result) in result.files.into_iter().enumerate() {
                if let Some(result) = result {
                    let index = missing_slots[slot];
                    match result.result {
                        Ok(published) => {
                            let (file, directory, publication) = published.into_parts();
                            self.disk[index]
                                .as_mut()
                                .expect("accounted object")
                                .resolve_published(publication)
                                .map_err(|_| PreparationError::Publication)?;
                            self.files[index] = Some(file);
                            self.directory = Some(directory);
                        }
                        Err(error) => {
                            if let Some(artifact) = error.artifact {
                                self.files[index] = Some(artifact.file);
                                self.directory = Some(artifact.directory);
                            }
                            failed = true;
                        }
                    }
                }
            }
            for (slot, witness) in result.unattempted.into_iter().enumerate() {
                if let Some(witness) = witness {
                    let index = missing_slots[slot];
                    self.disk[index]
                        .take()
                        .expect("preclaimed unstarted file")
                        .confirm_unattempted(witness)
                        .map_err(|_| PreparationError::Publication)?;
                }
            }
            if failed {
                return Err(PreparationError::Publication);
            }
        }
        // The preaccepted bundle synchronizes every existing/new ancestor before
        // publication. A fully existing attempt uses the preaccepted serial
        // reconciliation namespace barrier; no fresh post-mutation job is allowed.
        self.owner
            .verify_storage()
            .map_err(PreparationError::Ownership)?;
        self.grant
            .validate(self.owner.context())
            .map_err(|_| PreparationError::Authority)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod crash_tests;

#[cfg(test)]
mod namespace_tests;
