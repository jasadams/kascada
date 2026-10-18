//! Borrowed, versioned state shapes. Full validation belongs to bounded CPU work,
//! not an owner-side array scan. No catalog or partition writer is activated.
use super::{CodecError as E, FieldIter, Reader, Result};

pub const VALIDATION_QUANTUM: usize = 65_536;
const DEPTH: usize = 8;
const FIELDS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordKind {
    PartitionState,
    Checkpoint,
    Index,
    GroupGeneration,
    GroupState,
    Member,
    Protocol,
    OffsetValue,
    TopicFence,
    IssuedGeneration,
    CompletedAssignment,
    TerminalGroup,
    OffsetCommit,
    OffsetExpiry,
    TopicIncarnationFence,
    CatalogIdentity,
    TopicDefinition,
    TopicConfig,
    PartitionDefinition,
    PreparedStorageReceipt,
    FenceReceipt,
    CleanupEntry,
    TransactionState,
    TransactionPartition,
    TransactionTransition,
    TransactionRetire,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArrayKind {
    Inventory,
    Epochs,
    Producers,
    Sparse,
    Members,
    Protocols,
    Partitions,
    Prepared,
    Fences,
    Cleanup,
    Replicas,
    TransactionPartitions,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueKind {
    U8,
    U16,
    U32,
    U64,
    I16,
    I32,
    I64,
    Bool,
    Uuid,
    Digest32,
    String,
    Bytes,
    NullableString,
    NullableBytes,
    NullableI32,
    NullableI64,
    Record(RecordKind),
    Array(ArrayKind),
    CheckpointReference,
    SourcePosition,
    PendingRoll,
    CoordinatorSnapshot,
}
#[derive(Clone, Copy, Debug)]
pub struct FieldSpec {
    pub id: u16,
    pub name: &'static str,
    pub kind: ValueKind,
}
macro_rules! fields {
    ($($id:literal:$name:literal=>$kind:expr),* $(,)?) => { &[$(FieldSpec{id:$id,name:$name,kind:$kind}),*] };
}
impl RecordKind {
    pub fn fields(self) -> &'static [FieldSpec] {
        use ArrayKind as A;
        use RecordKind as R;
        use ValueKind as V;
        match self {
            R::TransactionState => {
                fields![1:"producerId"=>V::I64,2:"producerEpoch"=>V::I16,3:"previousProducerId"=>V::NullableI64,4:"previousEpoch"=>V::NullableI32,5:"revision"=>V::U64,6:"cycle"=>V::U64,7:"status"=>V::U8,8:"timeoutMs"=>V::I32,9:"startTime"=>V::NullableI64,10:"deadline"=>V::NullableI64,11:"retireAfter"=>V::NullableI64,12:"partitions"=>V::Array(A::TransactionPartitions),13:"reason"=>V::U8,14:"operation"=>V::Uuid,15:"brokerTime"=>V::I64,16:"retentionMs"=>V::I64]
            }
            R::TransactionPartition => {
                fields![1:"topicId"=>V::Uuid,2:"partition"=>V::I32,3:"markerComplete"=>V::Bool,4:"markerOffset"=>V::I64,5:"sourceGeneration"=>V::U64,6:"groupSequence"=>V::U64,7:"sealEnd"=>V::U64,8:"sealC"=>V::I64]
            }
            R::TransactionTransition => {
                fields![1:"transactionalId"=>V::String,2:"action"=>V::U8,3:"expectedRevision"=>V::U64,4:"expectedProducerId"=>V::I64,5:"expectedEpoch"=>V::I16,6:"expectedCycle"=>V::U64,7:"nextState"=>V::Record(R::TransactionState)]
            }
            R::TransactionRetire => {
                fields![1:"transactionalId"=>V::String,2:"expectedRevision"=>V::U64,3:"expectedProducerId"=>V::I64,4:"expectedEpoch"=>V::I16,5:"expectedCycle"=>V::U64,6:"expectedRetireAfter"=>V::I64]
            }
            R::PartitionState => {
                fields![1:"generationHighWater"=>V::U64,2:"L"=>V::I64,3:"activeGeneration"=>V::U64,4:"inventory"=>V::Array(A::Inventory),5:"checkpoint"=>V::CheckpointReference,6:"lifecycleOperation"=>V::Uuid,7:"formatConfigRevision"=>V::U64,8:"pendingRoll"=>V::PendingRoll]
            }
            R::Checkpoint => {
                fields![1:"L"=>V::I64,2:"C"=>V::I64,3:"source"=>V::SourcePosition,4:"epochs"=>V::Array(A::Epochs),5:"producers"=>V::Array(A::Producers),6:"coordinator"=>V::CoordinatorSnapshot,7:"lastBrokerTime"=>V::I64]
            }
            R::Index => {
                fields![1:"generation"=>V::U64,2:"coveredC"=>V::I64,3:"entries"=>V::Array(A::Sparse)]
            }
            R::GroupGeneration => {
                fields![1:"issuedFloor"=>V::I32,2:"completedGeneration"=>V::I32,3:"completedStatus"=>V::U8,4:"recoveryRejoinTimeoutMs"=>V::I32,5:"operation"=>V::Uuid,6:"brokerTime"=>V::I64]
            }
            R::GroupState => {
                fields![1:"completedGeneration"=>V::I32,2:"status"=>V::U8,3:"managedHistory"=>V::Bool,4:"protocolType"=>V::NullableString,5:"selectedProtocol"=>V::NullableString,6:"leaderMemberId"=>V::NullableString,7:"members"=>V::Array(A::Members),8:"emptySince"=>V::NullableI64,9:"stateRevision"=>V::U64,10:"operation"=>V::Uuid,11:"brokerTime"=>V::I64]
            }
            R::Member => {
                fields![1:"memberId"=>V::String,2:"instanceId"=>V::NullableString,3:"sessionTimeoutMs"=>V::I32,4:"rebalanceTimeoutMs"=>V::I32,5:"protocols"=>V::Array(A::Protocols),6:"subscription"=>V::Bytes,7:"assignment"=>V::Bytes]
            }
            R::Protocol => {
                fields![1:"name"=>V::String,2:"metadata"=>V::Bytes,3:"preferenceOrdinal"=>V::U32]
            }
            R::OffsetValue => {
                fields![1:"status"=>V::U8,2:"nextReadOffset"=>V::NullableI64,3:"leaderEpoch"=>V::NullableI32,4:"metadata"=>V::NullableBytes,5:"entryVersion"=>V::U64,6:"commitTime"=>V::NullableI64,7:"operation"=>V::Uuid,8:"tombstoneTime"=>V::NullableI64]
            }
            R::TopicFence => {
                fields![1:"deleteOperation"=>V::Uuid,2:"catalogDeleteRevision"=>V::U64,3:"fenceVersion"=>V::U64,4:"brokerTime"=>V::I64,5:"cleanupComplete"=>V::Bool,6:"segmentGeneration"=>V::U64,7:"groupSequence"=>V::U64,8:"sealEndPosition"=>V::U64,9:"commandOffset"=>V::I64,10:"sealC"=>V::I64]
            }
            R::IssuedGeneration => {
                fields![1:"groupId"=>V::String,2:"expectedIssuedFloor"=>V::I32,3:"expectedCompletedGeneration"=>V::I32,4:"newIssuedFloor"=>V::I32,5:"rejoinTimeoutMs"=>V::I32]
            }
            R::CompletedAssignment => {
                fields![1:"groupId"=>V::String,2:"issuedGeneration"=>V::I32,3:"state"=>V::Record(R::GroupState)]
            }
            R::TerminalGroup => {
                fields![1:"groupId"=>V::String,2:"retainedIssuedFloor"=>V::I32,3:"state"=>V::Record(R::GroupState)]
            }
            R::OffsetCommit => {
                fields![1:"groupId"=>V::String,2:"topicId"=>V::Uuid,3:"partition"=>V::I32,4:"expectedVersion"=>V::U64,5:"value"=>V::Record(R::OffsetValue),6:"groupStateRevision"=>V::U64,7:"managedHistory"=>V::Bool,8:"protocolType"=>V::NullableString]
            }
            R::OffsetExpiry => {
                fields![1:"groupId"=>V::String,2:"topicId"=>V::Uuid,3:"partition"=>V::I32,4:"expectedVersion"=>V::U64,5:"expectedCommitTime"=>V::I64,6:"groupStateRevision"=>V::U64,7:"expirationTime"=>V::I64,8:"value"=>V::Record(R::OffsetValue)]
            }
            R::TopicIncarnationFence => {
                fields![1:"topicId"=>V::Uuid,2:"deleteRevision"=>V::U64,3:"expectedVersion"=>V::U64,4:"newVersion"=>V::U64,5:"cleanupComplete"=>V::Bool]
            }
            R::CatalogIdentity => {
                fields![1:"clusterId"=>V::Uuid,2:"brokerUuid"=>V::Uuid,3:"brokerId"=>V::I32,4:"directoryId"=>V::Uuid,5:"brokerIncarnation"=>V::U64,6:"bootstrapStatus"=>V::U8,7:"schemaVersion"=>V::U32,8:"catalogRevision"=>V::U64,9:"producerIdHighWater"=>V::I64,10:"mappingVersion"=>V::U32,11:"bucketCount"=>V::U32,12:"internalTopicId"=>V::Uuid,13:"producerExpirationMs"=>V::I64,14:"offsetRetentionMs"=>V::I64,15:"lastBrokerTime"=>V::I64]
            }
            R::TopicDefinition => {
                fields![1:"topicId"=>V::Uuid,2:"name"=>V::String,3:"configRevision"=>V::U64,4:"status"=>V::U8,5:"operation"=>V::Uuid,6:"lifecycleRevision"=>V::U64,7:"internal"=>V::Bool,8:"config"=>V::Record(R::TopicConfig),9:"partitions"=>V::Array(A::Partitions),10:"prepared"=>V::Array(A::Prepared),11:"fences"=>V::Array(A::Fences),12:"cleanup"=>V::Array(A::Cleanup),13:"brokerTime"=>V::I64]
            }
            R::TopicConfig => {
                fields![1:"cleanupPolicy"=>V::U8,2:"compressionType"=>V::U8,3:"timestampType"=>V::U8,4:"maxMessageBytes"=>V::U32,5:"retentionMs"=>V::I64,6:"retentionBytes"=>V::I64,7:"segmentBytes"=>V::U64,8:"segmentMs"=>V::I64,9:"overrideMask"=>V::U16]
            }
            R::PartitionDefinition => {
                fields![1:"index"=>V::I32,2:"leaderEpoch"=>V::I32,3:"replicationFactor"=>V::I16,4:"replicas"=>V::Array(A::Replicas),5:"preparationOperation"=>V::Uuid]
            }
            R::PreparedStorageReceipt => {
                fields![1:"partitionIndex"=>V::I32,2:"operation"=>V::Uuid,3:"formatConfigRevision"=>V::U64,4:"partitionStateRevision"=>V::U64,5:"partitionStateHash"=>V::Digest32,6:"checkpointGeneration"=>V::U64,7:"checkpointHash"=>V::Digest32,8:"segmentGeneration"=>V::U64,9:"segmentHeaderHash"=>V::Digest32]
            }
            R::FenceReceipt => {
                fields![1:"bucketIndex"=>V::I32,2:"deleteOperation"=>V::Uuid,3:"internalTopicId"=>V::Uuid,4:"commandOffset"=>V::I64,5:"groupSequence"=>V::U64,6:"sealC"=>V::I64,7:"catalogDeleteRevision"=>V::U64,8:"segmentGeneration"=>V::U64,9:"sealEndPosition"=>V::U64]
            }
            R::CleanupEntry => {
                fields![1:"objectKind"=>V::U8,2:"index"=>V::I32,3:"status"=>V::U8,4:"operation"=>V::Uuid]
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub bytes: usize,
    pub string_bytes: usize,
    pub metadata_bytes: usize,
    pub producers: u32,
    pub epochs: u32,
    pub members: u32,
    pub partitions: u32,
    pub inventory: u32,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            bytes: 32 * 1024 * 1024,
            string_bytes: 32767,
            metadata_bytes: 4096,
            producers: 4096,
            epochs: 4096,
            members: 64,
            partitions: 128,
            inventory: 512,
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct RecordRef<'a> {
    kind: RecordKind,
    fields: &'a [u8],
    nested: bool,
}
impl<'a> RecordRef<'a> {
    /// Constant-work version/framing only. Validation must finish before use.
    pub fn nested(kind: RecordKind, bytes: &'a [u8]) -> Result<Self> {
        let mut r = Reader::new(bytes);
        if r.u16()? != 1 {
            return Err(E::Version);
        }
        if r.u16()? != 0 {
            return Err(E::Reserved);
        }
        Ok(Self {
            kind,
            fields: r.take(r.remaining())?,
            nested: true,
        })
    }
    pub fn payload(kind: RecordKind, bytes: &'a [u8]) -> Self {
        Self {
            kind,
            fields: bytes,
            nested: false,
        }
    }
    pub(crate) fn field_bytes(self) -> &'a [u8] {
        self.fields
    }
    pub fn kind(self) -> RecordKind {
        self.kind
    }
    pub fn fields(self) -> TypedFieldIter<'a> {
        TypedFieldIter {
            kind: self.kind,
            iter: FieldIter::new(self.fields),
        }
    }
    pub fn validator<'s>(
        self,
        limits: Limits,
        scratch: &'s mut [u8],
    ) -> Result<ShapeValidator<'a, 's>> {
        ShapeValidator::new(self, limits, scratch)
    }
    /// Worker-side convenience only; array contents remain separately validated.
    pub fn field(self, id: u16, limits: Limits) -> Result<ValueRef<'a>> {
        for field in self.fields() {
            let field = field?;
            if field.id > id {
                return Err(E::MissingField);
            }
            if field.id == id {
                return decode_value(
                    field.spec.ok_or(E::UnknownRequired)?.kind,
                    field.bytes,
                    limits,
                );
            }
        }
        Err(E::MissingField)
    }
}
pub struct TypedField<'a> {
    pub id: u16,
    pub spec: Option<&'static FieldSpec>,
    pub bytes: &'a [u8],
}
pub struct TypedFieldIter<'a> {
    kind: RecordKind,
    iter: FieldIter<'a>,
}
impl<'a> Iterator for TypedFieldIter<'a> {
    type Item = Result<TypedField<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        let field = match self.iter.next()? {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        let spec = self.kind.fields().iter().find(|s| s.id == field.id);
        Some(match spec {
            Some(spec) if field.required => Ok(TypedField {
                id: field.id,
                spec: Some(spec),
                bytes: field.bytes,
            }),
            Some(_) => Err(E::Flags),
            None if field.required => Err(E::UnknownRequired),
            None => Ok(TypedField {
                id: field.id,
                spec: None,
                bytes: field.bytes,
            }),
        })
    }
}
#[derive(Clone, Copy, Debug)]
pub enum ValueRef<'a> {
    U8(u8),
    U16(u16),
    U32(u32),
    U64(u64),
    I16(i16),
    I32(i32),
    I64(i64),
    Bool(bool),
    Uuid([u8; 16]),
    Digest32([u8; 32]),
    String(&'a [u8]),
    Bytes(&'a [u8]),
    NullableString(Option<&'a [u8]>),
    NullableBytes(Option<&'a [u8]>),
    NullableI32(Option<i32>),
    NullableI64(Option<i64>),
    Record(RecordRef<'a>),
    Array(ArrayRef<'a>),
    CheckpointReference(CheckpointReference),
    SourcePosition(SourcePosition),
    PendingRoll(Option<PendingRoll>),
    CoordinatorSnapshot(&'a [u8]),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourcePosition {
    pub generation: u64,
    pub group_sequence: u64,
    pub byte_position: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointReference {
    pub generation: u64,
    pub c: i64,
    pub group_sequence: u64,
    pub byte_position: u64,
    pub sha256: [u8; 32],
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingRoll {
    pub operation: [u8; 16],
    pub old_generation: u64,
    pub new_generation: u64,
    pub successor_base: i64,
    pub predecessor_c: i64,
}
fn uuid(r: &mut Reader<'_>) -> Result<[u8; 16]> {
    let v = r.take(16)?.try_into().unwrap();
    if v == [0; 16] {
        Err(E::Identity)
    } else {
        Ok(v)
    }
}
fn vector<'a>(r: &mut Reader<'a>, max: usize) -> Result<&'a [u8]> {
    let n = r.u32()? as usize;
    if n > max {
        return Err(E::Length);
    }
    r.take(n)
}
fn present(r: &mut Reader<'_>) -> Result<bool> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(E::Flags),
    }
}
pub fn decode_value<'a>(kind: ValueKind, bytes: &'a [u8], limits: Limits) -> Result<ValueRef<'a>> {
    use ValueKind as K;
    use ValueRef as V;
    if bytes.len() > limits.bytes {
        return Err(E::Length);
    }
    let mut r = Reader::new(bytes);
    let value = match kind {
        K::U8 => V::U8(r.u8()?),
        K::U16 => V::U16(r.u16()?),
        K::U32 => V::U32(r.u32()?),
        K::U64 => V::U64(r.u64()?),
        K::I16 => V::I16(r.i16()?),
        K::I32 => V::I32(r.i32()?),
        K::I64 => V::I64(r.i64()?),
        K::Bool => V::Bool(present(&mut r)?),
        K::Uuid => V::Uuid(uuid(&mut r)?),
        K::Digest32 => V::Digest32(r.take(32)?.try_into().unwrap()),
        K::String => V::String(vector(&mut r, limits.string_bytes)?),
        K::Bytes => V::Bytes(vector(&mut r, limits.bytes)?),
        K::NullableString => V::NullableString(if present(&mut r)? {
            Some(vector(&mut r, limits.string_bytes)?)
        } else {
            None
        }),
        K::NullableBytes => V::NullableBytes(if present(&mut r)? {
            Some(vector(&mut r, limits.bytes)?)
        } else {
            None
        }),
        K::NullableI32 => V::NullableI32(if present(&mut r)? {
            Some(r.i32()?)
        } else {
            None
        }),
        K::NullableI64 => V::NullableI64(if present(&mut r)? {
            Some(r.i64()?)
        } else {
            None
        }),
        K::Record(kind) => V::Record(RecordRef::nested(kind, r.take(r.remaining())?)?),
        K::Array(kind) => V::Array(ArrayRef::new(kind, r.take(r.remaining())?, limits)?),
        K::CheckpointReference => V::CheckpointReference(CheckpointReference {
            generation: r.u64()?,
            c: r.i64()?,
            group_sequence: r.u64()?,
            byte_position: r.u64()?,
            sha256: r.take(32)?.try_into().unwrap(),
        }),
        K::SourcePosition => V::SourcePosition(SourcePosition {
            generation: r.u64()?,
            group_sequence: r.u64()?,
            byte_position: r.u64()?,
        }),
        K::PendingRoll => V::PendingRoll(if r.remaining() == 0 {
            None
        } else {
            Some(PendingRoll {
                operation: uuid(&mut r)?,
                old_generation: r.u64()?,
                new_generation: r.u64()?,
                successor_base: r.i64()?,
                predecessor_c: r.i64()?,
            })
        }),
        K::CoordinatorSnapshot => V::CoordinatorSnapshot(r.take(r.remaining())?),
    };
    r.finish()?;
    Ok(value)
}

#[derive(Clone, Copy, Debug)]
pub struct ArrayRef<'a> {
    pub kind: ArrayKind,
    pub count: u32,
    body: &'a [u8],
}
impl<'a> ArrayRef<'a> {
    pub(crate) fn record_bytes(self) -> &'a [u8] {
        self.body
    }
    pub fn new(kind: ArrayKind, bytes: &'a [u8], limits: Limits) -> Result<Self> {
        let mut r = Reader::new(bytes);
        let count = r.u32()?;
        let (cap, min) = match kind {
            ArrayKind::Inventory => (limits.inventory, 48),
            ArrayKind::Epochs => (limits.epochs, 12),
            ArrayKind::Producers => (limits.producers, 36),
            ArrayKind::Sparse => ((limits.bytes / 28).try_into().map_err(|_| E::Overflow)?, 28),
            ArrayKind::Members => (limits.members, 8),
            ArrayKind::Protocols => ((limits.bytes / 8).try_into().map_err(|_| E::Overflow)?, 8),
            ArrayKind::Partitions
            | ArrayKind::TransactionPartitions
            | ArrayKind::Prepared
            | ArrayKind::Fences
            | ArrayKind::Cleanup => (limits.partitions, 8),
            ArrayKind::Replicas => (1, 4),
        };
        if count > cap || u64::from(count) * min > r.remaining() as u64 {
            return Err(E::Length);
        }
        Ok(Self {
            kind,
            count,
            body: r.take(r.remaining())?,
        })
    }
    pub fn iter(self) -> ArrayIter<'a> {
        ArrayIter {
            kind: self.kind,
            left: self.count,
            reader: Reader::new(self.body),
            failed: false,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InventoryEntry {
    pub generation: u64,
    pub base: i64,
    pub status: u8,
    pub terminal_c: i64,
    pub terminal_seal_end: u64,
    pub terminal_group_sequence: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochEntry {
    pub epoch: i32,
    pub start: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SparseEntry {
    pub offset: i64,
    pub position: u64,
    pub batch_length: u32,
    pub max_timestamp: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryRange {
    pub first_sequence: i32,
    pub last_sequence: i32,
    pub base: i64,
    pub last: i64,
    pub max_timestamp: i64,
}
#[derive(Clone, Copy, Debug)]
pub struct ProducerRef<'a> {
    pub producer_id: i64,
    pub epoch: i16,
    pub next_sequence: i32,
    pub last_broker_time: i64,
    pub activity_revision: u64,
    pub retry_count: u32,
    retries: &'a [u8],
}
impl<'a> ProducerRef<'a> {
    pub fn retries(self) -> RetryIter<'a> {
        RetryIter(Reader::new(self.retries))
    }
}
pub struct RetryIter<'a>(Reader<'a>);
impl Iterator for RetryIter<'_> {
    type Item = Result<RetryRange>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.0.remaining() == 0 {
            return None;
        }
        Some((|| {
            Ok(RetryRange {
                first_sequence: self.0.i32()?,
                last_sequence: self.0.i32()?,
                base: self.0.i64()?,
                last: self.0.i64()?,
                max_timestamp: self.0.i64()?,
            })
        })())
    }
}
#[derive(Clone, Copy, Debug)]
pub enum ArrayItem<'a> {
    Inventory(InventoryEntry),
    Epoch(EpochEntry),
    Producer(ProducerRef<'a>),
    Sparse(SparseEntry),
    Replica(i32),
    Record(RecordRef<'a>),
}
pub struct ArrayIter<'a> {
    kind: ArrayKind,
    left: u32,
    reader: Reader<'a>,
    failed: bool,
}
impl<'a> ArrayIter<'a> {
    fn item(&mut self) -> Result<ArrayItem<'a>> {
        let r = &mut self.reader;
        Ok(match self.kind {
            ArrayKind::Inventory => {
                let generation = r.u64()?;
                let base = r.i64()?;
                let status = r.u8()?;
                if r.take(7)? != [0; 7] {
                    return Err(E::Reserved);
                }
                ArrayItem::Inventory(InventoryEntry {
                    generation,
                    base,
                    status,
                    terminal_c: r.i64()?,
                    terminal_seal_end: r.u64()?,
                    terminal_group_sequence: r.u64()?,
                })
            }
            ArrayKind::Epochs => ArrayItem::Epoch(EpochEntry {
                epoch: r.i32()?,
                start: r.i64()?,
            }),
            ArrayKind::Sparse => ArrayItem::Sparse(SparseEntry {
                offset: r.i64()?,
                position: r.u64()?,
                batch_length: r.u32()?,
                max_timestamp: r.i64()?,
            }),
            ArrayKind::Replicas => ArrayItem::Replica(r.i32()?),
            ArrayKind::Producers => {
                let producer_id = r.i64()?;
                let epoch = r.i16()?;
                if r.u16()? != 0 {
                    return Err(E::Reserved);
                }
                let next_sequence = r.i32()?;
                let last_broker_time = r.i64()?;
                let activity_revision = r.u64()?;
                let retry_count = r.u32()?;
                if retry_count > 5 {
                    return Err(E::Length);
                }
                ArrayItem::Producer(ProducerRef {
                    producer_id,
                    epoch,
                    next_sequence,
                    last_broker_time,
                    activity_revision,
                    retry_count,
                    retries: r.take(retry_count as usize * 32)?,
                })
            }
            kind => {
                let length = r.u32()? as usize;
                let record = match kind {
                    ArrayKind::Members => RecordKind::Member,
                    ArrayKind::Protocols => RecordKind::Protocol,
                    ArrayKind::Partitions => RecordKind::PartitionDefinition,
                    ArrayKind::Prepared => RecordKind::PreparedStorageReceipt,
                    ArrayKind::Fences => RecordKind::FenceReceipt,
                    ArrayKind::Cleanup => RecordKind::CleanupEntry,
                    ArrayKind::TransactionPartitions => RecordKind::TransactionPartition,
                    _ => unreachable!(),
                };
                ArrayItem::Record(RecordRef::nested(record, r.take(length)?)?)
            }
        })
    }
}
impl<'a> Iterator for ArrayIter<'a> {
    type Item = Result<ArrayItem<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self.left == 0 {
            if self.reader.remaining() != 0 {
                self.failed = true;
                return Some(Err(E::Trailing));
            }
            return None;
        }
        self.left -= 1;
        let result = self.item();
        self.failed = result.is_err();
        Some(result)
    }
}

#[derive(Default)]
struct Facts {
    active: u32,
    preparing: u32,
    last_sealed: Option<InventoryEntry>,
    preparing_entry: Option<InventoryEntry>,
    max_retry_last: Option<i64>,
    max_producer_time: Option<i64>,
    max_epoch_start: Option<i64>,
    first_epoch_start: Option<i64>,
}
struct RecordFrame<'a> {
    record: RecordRef<'a>,
    iter: FieldIter<'a>,
    values: [Option<ValueRef<'a>>; FIELDS],
    seen: u16,
    leader_found: bool,
    selected_metadata: Option<&'a [u8]>,
    facts: Facts,
}
struct ArrayFrame<'a> {
    array: ArrayRef<'a>,
    iter: ArrayIter<'a>,
    previous: Option<ArrayItem<'a>>,
    cleared: usize,
    last_name: Option<&'a [u8]>,
    last_index: Option<i32>,
    last_transaction_partition: Option<([u8; 16], [u8; 4])>,
}
// The fixed stack is charged before admission. Boxing a frame would introduce
// an uncharged allocation and weaken the explicit depth/memory bound.
#[allow(clippy::large_enum_variant)]
enum Frame<'a> {
    Record(RecordFrame<'a>),
    Array(ArrayFrame<'a>),
    InventoryCheckpoint {
        iter: ArrayIter<'a>,
        generation: u64,
    },
    Coordinator(super::coordinator::SnapshotScan<'a>),
    Bytes {
        left: &'a [u8],
        right: &'a [u8],
        position: usize,
    },
}
#[derive(Clone, Copy)]
enum Root<'a> {
    Record(RecordRef<'a>),
    Snapshot(super::coordinator::SnapshotRef<'a>),
}
pub struct ValidationScratch;
impl ValidationScratch {
    pub fn bytes_for(input_len: usize) -> Result<usize> {
        input_len.checked_add(63).map(|n| n / 64).ok_or(E::Overflow)
    }
}
pub struct ShapeValidator<'a, 's> {
    root: Root<'a>,
    limits: Limits,
    stack: [Option<Frame<'a>>; DEPTH],
    depth: usize,
    done: bool,
    failed: bool,
    scratch: &'s mut [u8],
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub done: bool,
    pub items: usize,
    pub bytes: usize,
}
pub struct ValidatedRecord<'a> {
    record: RecordRef<'a>,
}
pub struct CopyCursor<'a> {
    source: &'a [u8],
    prefix: bool,
    position: usize,
}
impl CopyCursor<'_> {
    /// Bounded copy into caller-precharged output. Returns total written offset.
    pub fn step(&mut self, out: &mut [u8], max_bytes: usize) -> Result<Progress> {
        if max_bytes == 0 {
            return Err(E::Pressure);
        }
        let prefix = if self.prefix { 4 } else { 0 };
        let total = self.source.len().checked_add(prefix).ok_or(E::Overflow)?;
        if out.len() < total {
            return Err(E::Length);
        }
        let end = total.min(
            self.position
                .checked_add(max_bytes.min(VALIDATION_QUANTUM))
                .ok_or(E::Overflow)?,
        );
        let original_position = self.position;
        let header = [1, 0, 0, 0];
        while self.position < end && self.position < prefix {
            out[self.position] = header[self.position];
            self.position += 1;
        }
        let start = self.position;
        if start < end {
            out[start..end].copy_from_slice(&self.source[start - prefix..end - prefix]);
            self.position = end;
        }
        Ok(Progress {
            done: self.position == total,
            items: 1,
            bytes: end - original_position,
        })
    }
}
impl<'a> ValidatedRecord<'a> {
    pub fn record(&self) -> RecordRef<'a> {
        self.record
    }
    pub fn encode_cursor(&self) -> CopyCursor<'a> {
        CopyCursor {
            source: self.record.fields,
            prefix: self.record.nested,
            position: 0,
        }
    }
}
impl<'a, 's> ShapeValidator<'a, 's> {
    pub fn new(root: RecordRef<'a>, limits: Limits, scratch: &'s mut [u8]) -> Result<Self> {
        if limits.string_bytes > 32767 {
            return Err(E::Length);
        }
        if root.fields.len() > limits.bytes {
            return Err(E::Length);
        }
        if scratch.len() < ValidationScratch::bytes_for(root.fields.len())? {
            return Err(E::Pressure);
        }
        let mut v = Self {
            root: Root::Record(root),
            limits,
            stack: std::array::from_fn(|_| None),
            depth: 0,
            done: false,
            failed: false,
            scratch,
        };
        v.push_record(root)?;
        Ok(v)
    }
    pub fn snapshot(
        root: super::coordinator::SnapshotRef<'a>,
        limits: Limits,
        scratch: &'s mut [u8],
    ) -> Result<Self> {
        if limits.string_bytes > 32767 {
            return Err(E::Length);
        }
        root.validate_header()?;
        if root.encoded_len() > limits.bytes {
            return Err(E::Length);
        }
        if scratch.len() < ValidationScratch::bytes_for(root.encoded_len())? {
            return Err(E::Pressure);
        }
        let mut v = Self {
            root: Root::Snapshot(root),
            limits,
            stack: std::array::from_fn(|_| None),
            depth: 0,
            done: false,
            failed: false,
            scratch,
        };
        v.push(Frame::Coordinator(super::coordinator::SnapshotScan::new(
            root, limits,
        )))?;
        Ok(v)
    }
    fn push(&mut self, f: Frame<'a>) -> Result<()> {
        if self.depth == DEPTH {
            return Err(E::Length);
        }
        self.stack[self.depth] = Some(f);
        self.depth += 1;
        Ok(())
    }
    fn push_record(&mut self, record: RecordRef<'a>) -> Result<()> {
        self.push(Frame::Record(RecordFrame {
            record,
            iter: FieldIter::new(record.fields),
            values: [None; FIELDS],
            seen: 0,
            leader_found: false,
            selected_metadata: None,
            facts: Facts::default(),
        }))
    }
    pub fn step(&mut self, max_items: usize, max_bytes: usize) -> Result<Progress> {
        if self.failed {
            return Err(E::Semantics);
        }
        if max_items == 0 || max_bytes < VALIDATION_QUANTUM {
            return Err(E::Pressure);
        }
        let result = self.step_inner(max_items.min(256), max_bytes.min(VALIDATION_QUANTUM));
        self.failed = result.is_err();
        result
    }
    fn step_inner(&mut self, max_items: usize, max_bytes: usize) -> Result<Progress> {
        let mut items = 0;
        let mut bytes = 0;
        while self.depth > 0 && items < max_items && bytes + 32780 <= max_bytes {
            let index = self.depth - 1;
            let frame = self.stack[index].take().unwrap();
            match frame {
                Frame::Record(mut f) => match f.iter.next() {
                    Some(field) => {
                        items += 1;
                        let field = field?;
                        bytes += 8;
                        let spec = f.record.kind.fields().iter().find(|s| s.id == field.id);
                        let Some(spec) = spec else {
                            if field.required {
                                return Err(E::UnknownRequired);
                            }
                            self.stack[index] = Some(Frame::Record(f));
                            continue;
                        };
                        if !field.required {
                            return Err(E::Flags);
                        }
                        let value = decode_value(spec.kind, field.bytes, self.limits)?;
                        match value {
                            ValueRef::String(v) | ValueRef::NullableString(Some(v)) => {
                                std::str::from_utf8(v).map_err(|_| E::Semantics)?;
                                bytes += v.len() + 5
                            }
                            _ => bytes += 64.min(field.bytes.len()),
                        }
                        let collision_check = if f.record.kind == RecordKind::PartitionState
                            && spec.id == 5
                        {
                            let ValueRef::CheckpointReference(reference) = value else {
                                return Err(E::Semantics);
                            };
                            let ValueRef::Array(inventory) = f.values[3].ok_or(E::MissingField)?
                            else {
                                return Err(E::Semantics);
                            };
                            Some((inventory.iter(), reference.generation))
                        } else {
                            None
                        };
                        f.values[spec.id as usize - 1] = Some(value);
                        f.seen |= 1 << (spec.id - 1);
                        self.stack[index] = Some(Frame::Record(f));
                        if let Some((iter, generation)) = collision_check {
                            self.push(Frame::InventoryCheckpoint { iter, generation })?;
                        }
                        match value {
                            ValueRef::Record(r) => self.push_record(r)?,
                            ValueRef::Array(array) => self.push(Frame::Array(ArrayFrame {
                                array,
                                iter: array.iter(),
                                previous: None,
                                cleared: 0,
                                last_name: None,
                                last_index: None,
                                last_transaction_partition: None,
                            }))?,
                            ValueRef::CoordinatorSnapshot(v) if !v.is_empty() => self.push(
                                Frame::Coordinator(super::coordinator::SnapshotScan::new(
                                    super::coordinator::SnapshotRef::new(v, self.limits)?,
                                    self.limits,
                                )),
                            )?,
                            _ => {}
                        }
                    }
                    None => {
                        if bytes != 0 {
                            self.stack[index] = Some(Frame::Record(f));
                            break;
                        }
                        items += 1;
                        bytes = VALIDATION_QUANTUM;
                        let required = u16::MAX >> (16 - f.record.kind.fields().len());
                        if f.seen != required {
                            return Err(E::MissingField);
                        }
                        validate_record(f.record.kind, &f.values, self.limits)?;
                        validate_facts(&f)?;
                        self.depth -= 1;
                        self.record_done(f)?;
                    }
                },
                Frame::Array(mut f) => {
                    if f.array.kind == ArrayKind::Protocols {
                        let need = (f.array.count as usize).div_ceil(8);
                        if need > self.scratch.len() {
                            return Err(E::Pressure);
                        }
                        if f.cleared < need {
                            let end = need.min(f.cleared + max_bytes - bytes);
                            self.scratch[f.cleared..end].fill(0);
                            bytes += end - f.cleared;
                            items += 1;
                            f.cleared = end;
                            self.stack[index] = Some(Frame::Array(f));
                            continue;
                        }
                    }
                    items += 1;
                    match f.iter.next() {
                        Some(item) => {
                            let item = item?;
                            bytes += 196;
                            validate_item(item, f.previous)?;
                            if index > 0
                                && let Some(Frame::Record(parent)) = &mut self.stack[index - 1]
                            {
                                observe_item(parent, item)?;
                            }
                            f.previous = Some(item);
                            self.stack[index] = Some(Frame::Array(f));
                            if let ArrayItem::Record(r) = item {
                                self.push_record(r)?;
                            }
                        }
                        None => {
                            self.depth -= 1;
                        }
                    }
                }
                Frame::Coordinator(mut scan) => {
                    if bytes != 0 {
                        self.stack[index] = Some(Frame::Coordinator(scan));
                        break;
                    }
                    items += 1;
                    bytes = VALIDATION_QUANTUM;
                    match scan.step()? {
                        super::coordinator::ScanStep::Record(r) => {
                            self.stack[index] = Some(Frame::Coordinator(scan));
                            self.push_record(r)?
                        }
                        super::coordinator::ScanStep::Pending => {
                            self.stack[index] = Some(Frame::Coordinator(scan))
                        }
                        super::coordinator::ScanStep::Done => {
                            scan.finish()?;
                            self.depth -= 1;
                        }
                    }
                }
                Frame::InventoryCheckpoint {
                    mut iter,
                    generation,
                } => {
                    items += 1;
                    bytes += 48;
                    if let Some(item) = iter.next() {
                        let ArrayItem::Inventory(entry) = item? else {
                            return Err(E::Semantics);
                        };
                        if entry.generation == generation {
                            return Err(E::Semantics);
                        }
                        self.stack[index] = Some(Frame::InventoryCheckpoint { iter, generation });
                    } else {
                        self.depth -= 1;
                    }
                }
                Frame::Bytes {
                    left,
                    right,
                    position,
                } => {
                    if left.len() != right.len() {
                        return Err(E::Semantics);
                    }
                    let end = left.len().min(position + (max_bytes - bytes) / 2);
                    if left[position..end] != right[position..end] {
                        return Err(E::Semantics);
                    }
                    bytes += (end - position) * 2;
                    items += 1;
                    if end == left.len() {
                        self.depth -= 1;
                    } else {
                        self.stack[index] = Some(Frame::Bytes {
                            left,
                            right,
                            position: end,
                        });
                    }
                }
            }
        }
        self.done = self.depth == 0;
        Ok(Progress {
            done: self.done,
            items,
            bytes,
        })
    }
    fn record_done(&mut self, child: RecordFrame<'a>) -> Result<()> {
        if child.record.kind == RecordKind::TransactionPartition {
            let ValueRef::Uuid(topic) = value(&child.values, 1)? else {
                return Err(E::Semantics);
            };
            let partition = i32::try_from(num(&child.values, 2)?).map_err(|_| E::Overflow)?;
            if self.depth > 0
                && let Some(Frame::Array(array)) = &mut self.stack[self.depth - 1]
            {
                let key = (topic, partition.to_le_bytes());
                if array
                    .last_transaction_partition
                    .is_some_and(|old| old >= key)
                {
                    return Err(E::Order);
                }
                array.last_transaction_partition = Some(key);
            }
            if self.depth >= 2
                && let Some(Frame::Record(parent)) = &mut self.stack[self.depth - 2]
                && parent.record.kind == RecordKind::TransactionState
                && matches!(value(&child.values, 3)?, ValueRef::Bool(true))
            {
                parent.facts.active += 1;
            }
        }
        if child.record.kind == RecordKind::GroupState
            && num(&child.values, 2)? == 2
            && !child.leader_found
        {
            return Err(E::Semantics);
        }
        if self.depth == 0 {
            return Ok(());
        }
        if let Some(Frame::Coordinator(scan)) = &mut self.stack[self.depth - 1] {
            scan.record_done(child.record)?;
            return Ok(());
        }
        let mut compare = None;
        if let Some(Frame::Array(array)) = &mut self.stack[self.depth - 1] {
            let field_id = match child.record.kind {
                RecordKind::Member | RecordKind::Protocol => Some(1),
                RecordKind::PartitionDefinition
                | RecordKind::PreparedStorageReceipt
                | RecordKind::FenceReceipt => Some(1),
                _ => None,
            };
            if let Some(id) = field_id {
                let current = value(&child.values, id)?;
                if let ValueRef::String(name) = current {
                    if array.array.kind == ArrayKind::Protocols {
                        let ordinal = num(&child.values, 3)? as usize;
                        if ordinal >= array.array.count as usize {
                            return Err(E::Order);
                        }
                        let (byte, bit) = (ordinal / 8, 1u8 << (ordinal % 8));
                        if self.scratch[byte] & bit != 0 {
                            return Err(E::Order);
                        }
                        self.scratch[byte] |= bit;
                    }
                    // Store last completed string key in array frame via a separate
                    // fixed previous-key field (set below after comparison).
                    if let Some(last) = array.last_name
                        && last >= name
                    {
                        return Err(E::Order);
                    }
                    array.last_name = Some(name);
                } else if let ValueRef::I32(partition) = current {
                    if array.array.kind == ArrayKind::Partitions {
                        let expected = array.array.count - array.iter.left - 1;
                        if partition != expected as i32 {
                            return Err(E::Order);
                        }
                    } else if array.last_index.is_some_and(|last| last >= partition) {
                        return Err(E::Order);
                    }
                    array.last_index = Some(partition);
                }
            }
        }
        if child.record.kind == RecordKind::Protocol {
            let ValueRef::String(name) = value(&child.values, 1)? else {
                return Err(E::Semantics);
            };
            let ValueRef::Bytes(metadata) = value(&child.values, 2)? else {
                return Err(E::Semantics);
            };
            let selected = self.stack[..self.depth]
                .iter()
                .rev()
                .filter_map(|f| match f {
                    Some(Frame::Record(r)) if r.record.kind == RecordKind::GroupState => {
                        Some(value(&r.values, 5))
                    }
                    _ => None,
                })
                .next()
                .transpose()?;
            if matches!(selected,Some(ValueRef::NullableString(Some(s)))if s==name) {
                for frame in self.stack[..self.depth].iter_mut().rev() {
                    if let Some(Frame::Record(member)) = frame
                        && member.record.kind == RecordKind::Member
                    {
                        member.selected_metadata = Some(metadata);
                        break;
                    }
                }
            }
        }
        if child.record.kind == RecordKind::Member {
            let ValueRef::String(name) = value(&child.values, 1)? else {
                return Err(E::Semantics);
            };
            for frame in self.stack[..self.depth].iter_mut().rev() {
                if let Some(Frame::Record(group)) = frame
                    && group.record.kind == RecordKind::GroupState
                {
                    let ValueRef::NullableString(leader) = value(&group.values, 6)? else {
                        return Err(E::Semantics);
                    };
                    if leader == Some(name) {
                        group.leader_found = true;
                    }
                    let ValueRef::Bytes(subscription) = value(&child.values, 6)? else {
                        return Err(E::Semantics);
                    };
                    compare = Some((child.selected_metadata.ok_or(E::Semantics)?, subscription));
                    break;
                }
            }
        }
        if let Some((left, right)) = compare {
            self.push(Frame::Bytes {
                left,
                right,
                position: 0,
            })?;
        }
        Ok(())
    }
    pub fn finish(self) -> Result<ValidatedRecord<'a>> {
        match self.root {
            Root::Record(record) if self.done && !self.failed => Ok(ValidatedRecord { record }),
            _ => Err(E::MissingField),
        }
    }
    pub fn finish_document(self) -> Result<()> {
        if self.done && !self.failed {
            Ok(())
        } else {
            Err(E::MissingField)
        }
    }
    pub(crate) fn finish_with_scratch(self) -> Result<(Option<ValidatedRecord<'a>>, &'s mut [u8])> {
        if !self.done || self.failed {
            return Err(E::MissingField);
        }
        let record = match self.root {
            Root::Record(record) => Some(ValidatedRecord { record }),
            Root::Snapshot(snapshot) => {
                let _ = snapshot;
                None
            }
        };
        Ok((record, self.scratch))
    }
}
fn validate_item(item: ArrayItem<'_>, previous: Option<ArrayItem<'_>>) -> Result<()> {
    match item {
        ArrayItem::Inventory(v) => {
            if v.generation == 0 || v.base < 0 || !(1..=3).contains(&v.status) {
                return Err(E::Semantics);
            }
            if v.status == 3 {
                if v.terminal_c < v.base
                    || v.terminal_seal_end < 160
                    || v.terminal_group_sequence == 0
                {
                    return Err(E::Semantics);
                }
            } else if v.terminal_c != -1
                || v.terminal_seal_end != 0
                || v.terminal_group_sequence != 0
            {
                return Err(E::Semantics);
            }
            if let Some(ArrayItem::Inventory(p)) = previous
                && (v.generation <= p.generation || v.base < p.base)
            {
                return Err(E::Order);
            }
        }
        ArrayItem::Epoch(v) => {
            if v.epoch < 0 || v.start < 0 {
                return Err(E::Semantics);
            }
            if let Some(ArrayItem::Epoch(p)) = previous
                && (v.epoch <= p.epoch || v.start <= p.start)
            {
                return Err(E::Order);
            }
        }
        ArrayItem::Sparse(v) => {
            if v.offset < 0 || v.position < 160 || v.batch_length < 61 {
                return Err(E::Semantics);
            }
            if let Some(ArrayItem::Sparse(p)) = previous
                && (v.offset <= p.offset || v.position <= p.position)
            {
                return Err(E::Order);
            }
        }
        ArrayItem::Replica(v) => {
            if v < 0 {
                return Err(E::Identity);
            }
        }
        ArrayItem::Producer(v) => {
            if v.producer_id < 0
                || v.epoch < 0
                || v.next_sequence < 0
                || v.activity_revision == 0
                || v.retry_count == 0
            {
                return Err(E::Semantics);
            }
            if let Some(ArrayItem::Producer(p)) = previous
                && v.producer_id <= p.producer_id
            {
                return Err(E::Order);
            }
            let mut last: Option<RetryRange> = None;
            for range in v.retries() {
                let r = range?;
                if r.first_sequence < 0 || r.last_sequence < 0 || r.base < 0 || r.last < r.base {
                    return Err(E::Semantics);
                }
                let delta =
                    (i64::from(r.last_sequence) - i64::from(r.first_sequence)).rem_euclid(1 << 31);
                if delta != r.last - r.base || delta >= 65536 {
                    return Err(E::Semantics);
                }
                if let Some(p) = last
                    && (r.base <= p.last
                        || r.first_sequence
                            != ((i64::from(p.last_sequence) + 1) % (1 << 31)) as i32)
                {
                    return Err(E::Order);
                }
                last = Some(r);
            }
            if v.next_sequence != ((i64::from(last.unwrap().last_sequence) + 1) % (1 << 31)) as i32
            {
                return Err(E::Semantics);
            }
        }
        ArrayItem::Record(_) => {}
    }
    Ok(())
}
fn value<'a>(v: &[Option<ValueRef<'a>>; FIELDS], id: usize) -> Result<ValueRef<'a>> {
    v[id - 1].ok_or(E::MissingField)
}
fn num(v: &[Option<ValueRef<'_>>; FIELDS], id: usize) -> Result<i128> {
    Ok(match value(v, id)? {
        ValueRef::U8(n) => n.into(),
        ValueRef::U16(n) => n.into(),
        ValueRef::U32(n) => n.into(),
        ValueRef::U64(n) => n.into(),
        ValueRef::I16(n) => n.into(),
        ValueRef::I32(n) => n.into(),
        ValueRef::I64(n) => n.into(),
        _ => return Err(E::Semantics),
    })
}
fn count(v: &[Option<ValueRef<'_>>; FIELDS], id: usize) -> Result<u32> {
    match value(v, id)? {
        ValueRef::Array(a) => Ok(a.count),
        _ => Err(E::Semantics),
    }
}
fn nonzero(v: &[Option<ValueRef<'_>>; FIELDS], ids: &[usize]) -> Result<()> {
    for id in ids {
        if num(v, *id)? <= 0 {
            return Err(E::Semantics);
        }
    }
    Ok(())
}
fn validate_record(
    kind: RecordKind,
    v: &[Option<ValueRef<'_>>; FIELDS],
    limits: Limits,
) -> Result<()> {
    use RecordKind as R;
    use ValueRef as V;
    match kind {
        R::TransactionState => {
            let status = num(v, 7)?;
            if num(v, 1)? < 0 || num(v, 2)? < 0 || !(1..=6).contains(&status) || num(v, 15)? < 0 {
                return Err(E::Semantics);
            }
            nonzero(v, &[5, 8, 16])?;
            let previous = match (value(v, 3)?, value(v, 4)?) {
                (V::NullableI64(None), V::NullableI32(None)) => false,
                (V::NullableI64(Some(pid)), V::NullableI32(Some(epoch)))
                    if pid >= 0
                        && (0..=32767).contains(&epoch)
                        && ((i128::from(pid) == num(v, 1)?
                            && i128::from(epoch) + 1 == num(v, 2)?)
                            || (i128::from(pid) < num(v, 1)?
                                && epoch == i32::from(i16::MAX)
                                && num(v, 2)? == 0)) =>
                {
                    true
                }
                _ => return Err(E::Semantics),
            };
            let optional_time = |id| match value(v, id)? {
                V::NullableI64(t) if t.is_none_or(|t| t >= 0) => Ok(t),
                _ => Err(E::Semantics),
            };
            let start = optional_time(9)?;
            let deadline = optional_time(10)?;
            let retirement = optional_time(11)?;
            let reason = num(v, 13)?;
            if status == 1 {
                if start.is_some() || deadline.is_some() || count(v, 12)? != 0 || reason != 0 {
                    return Err(E::Semantics);
                }
            } else if previous
                || (status <= 4 && count(v, 12)? == 0)
                || (status >= 5 && count(v, 12)? != 0)
                || num(v, 6)? == 0
                || start.is_none()
                || deadline.map(i128::from) != start.map(|s| i128::from(s) + num(v, 8).unwrap())
                || i128::from(start.unwrap()) > num(v, 15)?
                || !match status {
                    2 => reason == 0,
                    3 | 5 => reason == 1,
                    _ => (1..=3).contains(&reason),
                }
            {
                return Err(E::Semantics);
            }
            if status == 1 || status >= 5 {
                if retirement.map(i128::from) != Some(num(v, 15)? + num(v, 16)?) {
                    return Err(E::Semantics);
                }
            } else if retirement.is_some() {
                return Err(E::Semantics);
            }
        }
        R::TransactionPartition => {
            if num(v, 2)? < 0 {
                return Err(E::Semantics);
            }
            let complete = matches!(value(v, 3)?, V::Bool(true));
            if complete {
                nonzero(v, &[5, 6, 7])?;
                if num(v, 4)? < 0 || num(v, 4)? >= num(v, 8)? {
                    return Err(E::Semantics);
                }
            } else if num(v, 4)? != -1 || [5, 6, 7, 8].into_iter().any(|id| num(v, id) != Ok(0)) {
                return Err(E::Semantics);
            }
        }
        R::TransactionTransition => {
            if !(1..=6).contains(&num(v, 2)?) || num(v, 4)? < -1 || num(v, 5)? < -1 {
                return Err(E::Semantics);
            }
            match value(v, 1)? {
                V::String(id) if !id.is_empty() => (),
                _ => return Err(E::Identity),
            }
        }
        R::TransactionRetire => {
            nonzero(v, &[2])?;
            if num(v, 3)? < 0 || num(v, 4)? < 0 || num(v, 6)? < 0 {
                return Err(E::Semantics);
            }
            match value(v, 1)? {
                V::String(id) if !id.is_empty() => (),
                _ => return Err(E::Identity),
            }
        }
        R::PartitionState => {
            nonzero(v, &[1, 7])?;
            if num(v, 2)? < 0 {
                return Err(E::Semantics);
            }
            let V::CheckpointReference(c) = value(v, 5)? else {
                return Err(E::Semantics);
            };
            if c.generation == 0
                || i128::from(c.c) < num(v, 2)?
                || !valid_anchor(c.group_sequence, c.byte_position)
                || u128::from(c.generation) > num(v, 1)? as u128
            {
                return Err(E::Semantics);
            }
            let V::PendingRoll(roll) = value(v, 8)? else {
                return Err(E::Semantics);
            };
            if let Some(r) = roll
                && (r.old_generation == 0
                    || r.new_generation <= r.old_generation
                    || r.new_generation > num(v, 1)? as u64
                    || r.successor_base != r.predecessor_c
                    || r.predecessor_c < 0)
            {
                return Err(E::Semantics);
            }
        }

        R::Checkpoint => {
            if num(v, 1)? < 0 || num(v, 2)? < num(v, 1)? {
                return Err(E::Semantics);
            }
            let V::SourcePosition(s) = value(v, 3)? else {
                return Err(E::Semantics);
            };
            if s.generation == 0 || !valid_anchor(s.group_sequence, s.byte_position) {
                return Err(E::Semantics);
            }
            if let V::CoordinatorSnapshot(bytes) = value(v, 6)?
                && !bytes.is_empty()
                && i128::from(super::coordinator::SnapshotRef::new(bytes, limits)?.command_offset)
                    + 1
                    != num(v, 2)?
            {
                return Err(E::Semantics);
            }
        }
        R::Index => {
            nonzero(v, &[1])?;
            if num(v, 2)? < 0 {
                return Err(E::Semantics);
            }
        }
        R::GroupGeneration => {
            let issued = num(v, 1)?;
            let completed = num(v, 2)?;
            if issued < -1
                || completed < -1
                || issued < completed
                || !(1..=3).contains(&num(v, 3)?)
                || num(v, 4)? < 0
            {
                return Err(E::Semantics);
            }
        }
        R::GroupState => {
            if num(v, 1)? < -1 || !(1..=3).contains(&num(v, 2)?) {
                return Err(E::Semantics);
            }
            nonzero(v, &[9])?;
            let stable = num(v, 2)? == 2;
            let members = count(v, 7)?;
            let V::NullableString(protocol) = value(v, 4)? else {
                return Err(E::Semantics);
            };
            let V::NullableString(selected) = value(v, 5)? else {
                return Err(E::Semantics);
            };
            let V::NullableString(leader) = value(v, 6)? else {
                return Err(E::Semantics);
            };
            let V::Bool(managed) = value(v, 3)? else {
                return Err(E::Semantics);
            };
            let V::NullableI64(empty) = value(v, 8)? else {
                return Err(E::Semantics);
            };
            if stable {
                if num(v, 1)? < 0
                    || members == 0
                    || !managed
                    || protocol.is_none()
                    || selected.is_none()
                    || leader.is_none()
                    || empty.is_some()
                {
                    return Err(E::Semantics);
                }
            } else if members != 0 || leader.is_some() || selected.is_some() || empty.is_none() {
                return Err(E::Semantics);
            }
            if !managed && (protocol.is_some() || num(v, 1)? >= 0) {
                return Err(E::Semantics);
            }
        }
        R::Member => {
            nonzero(v, &[3, 4])?;
            if matches!(value(v,1)?,V::String(s) if s.is_empty()) {
                return Err(E::Semantics);
            }
            if matches!(value(v, 2)?, V::NullableString(Some(_))) || count(v, 5)? == 0 {
                return Err(E::Semantics);
            }
        }
        R::Protocol => {
            if matches!(value(v,1)?,V::String(s) if s.is_empty()) {
                return Err(E::Semantics);
            }
        }
        R::OffsetValue => {
            nonzero(v, &[5])?;
            let V::NullableI64(offset) = value(v, 2)? else {
                return Err(E::Semantics);
            };
            let V::NullableI32(epoch) = value(v, 3)? else {
                return Err(E::Semantics);
            };
            let V::NullableBytes(metadata) = value(v, 4)? else {
                return Err(E::Semantics);
            };
            let V::NullableI64(time) = value(v, 6)? else {
                return Err(E::Semantics);
            };
            let V::NullableI64(tombstone) = value(v, 8)? else {
                return Err(E::Semantics);
            };
            if metadata.is_some_and(|s| s.len() > limits.metadata_bytes)
                || epoch.is_some_and(|e| e < -1)
            {
                return Err(E::Semantics);
            }
            match num(v, 1)? {
                1 => {
                    if offset.is_none() || epoch.is_none() || time.is_none() || tombstone.is_some()
                    {
                        return Err(E::Semantics);
                    }
                }
                2 => {
                    if offset.is_some()
                        || epoch.is_some()
                        || metadata.is_some()
                        || time.is_some()
                        || tombstone.is_none()
                    {
                        return Err(E::Semantics);
                    }
                }
                _ => return Err(E::Semantics),
            }
        }
        R::TopicFence => {
            nonzero(v, &[2, 3, 6, 7])?;
            if num(v, 8)? < 320 || num(v, 9)? < 0 || num(v, 10)? <= num(v, 9)? {
                return Err(E::Semantics);
            }
        }
        R::IssuedGeneration => {
            if num(v, 2)? < -1
                || num(v, 3)? < -1
                || num(v, 2)? < num(v, 3)?
                || num(v, 4)? <= num(v, 2)?
                || num(v, 4)? < 0
                || num(v, 5)? <= 0
            {
                return Err(E::Semantics);
            }
        }
        R::CompletedAssignment | R::TerminalGroup => {
            let V::Record(state) = value(v, 3)? else {
                return Err(E::Semantics);
            };
            let generation = state.field(1, limits)?;
            if !matches!(generation,V::I32(g) if i128::from(g)==num(v,2)?) {
                return Err(E::Semantics);
            }
            let V::U8(status) = state.field(2, limits)? else {
                return Err(E::Semantics);
            };
            if (kind == R::CompletedAssignment && status != 2)
                || (kind == R::TerminalGroup && status == 2)
            {
                return Err(E::Semantics);
            }
        }
        R::OffsetCommit | R::OffsetExpiry => {
            if num(v, 3)? < 0 {
                return Err(E::Identity);
            }
            let value_id = if kind == R::OffsetCommit { 5 } else { 8 };
            let V::Record(offset) = value(v, value_id)? else {
                return Err(E::Semantics);
            };
            let V::U64(version) = offset.field(5, limits)? else {
                return Err(E::Semantics);
            };
            let expected = num(v, 4)? as u64;
            if expected.checked_add(1) != Some(version) {
                return Err(E::Semantics);
            }
            let V::U8(status) = offset.field(1, limits)? else {
                return Err(E::Semantics);
            };
            if status != if kind == R::OffsetCommit { 1 } else { 2 } {
                return Err(E::Semantics);
            }
        }
        R::TopicIncarnationFence => {
            nonzero(v, &[2, 4])?;
            if (num(v, 3)? as u64).checked_add(1) != Some(num(v, 4)? as u64) {
                return Err(E::Semantics);
            }
        }
        R::CatalogIdentity => {
            nonzero(v, &[7, 8, 10, 11, 13, 14])?;
            if num(v, 7)? != 1 || (num(v, 6)? == 2 && num(v, 5)? == 0) {
                return Err(E::Semantics);
            }
            if num(v, 3)? < 0
                || num(v, 9)? < 0
                || num(v, 10)? != 1
                || num(v, 11)? > i128::from(limits.partitions)
                || !(1..=2).contains(&num(v, 6)?)
            {
                return Err(E::Semantics);
            }
        }
        R::TopicDefinition => {
            nonzero(v, &[3, 6])?;
            if !(1..=5).contains(&num(v, 4)?) || count(v, 9)? == 0 {
                return Err(E::Semantics);
            }
            if matches!(value(v,2)?,V::String(s) if s.is_empty()||s.len()>249) {
                return Err(E::Semantics);
            }
            if num(v, 4)? == 2 && count(v, 10)? != count(v, 9)? {
                return Err(E::Semantics);
            }
        }
        R::TopicConfig => {
            if num(v, 1)? != 1
                || num(v, 2)? != 1
                || num(v, 3)? != 1
                || num(v, 4)? == 0
                || num(v, 4)? > 1048576
                || num(v, 5)? < -1
                || num(v, 6)? < -1
                || num(v, 7)? == 0
                || num(v, 8)? <= 0
                || num(v, 9)? > 255
            {
                return Err(E::Semantics);
            }
        }
        R::PartitionDefinition => {
            if num(v, 1)? < 0 || num(v, 2)? < 0 || num(v, 3)? != 1 || count(v, 4)? != 1 {
                return Err(E::Semantics);
            }
        }
        R::PreparedStorageReceipt => {
            if num(v, 1)? < 0 {
                return Err(E::Identity);
            }
            nonzero(v, &[3, 4, 6, 8])?;
            for id in [5, 7, 9] {
                if !matches!(value(v, id)?, V::Digest32(_)) {
                    return Err(E::Length);
                }
            }
        }
        R::FenceReceipt => {
            if num(v, 1)? < 0 || num(v, 4)? < 0 || num(v, 6)? <= num(v, 4)? || num(v, 9)? < 320 {
                return Err(E::Semantics);
            }
            nonzero(v, &[5, 7, 8])?;
        }
        R::CleanupEntry => {
            if !(1..=3).contains(&num(v, 1)?) || !(1..=2).contains(&num(v, 3)?) || num(v, 2)? < -1 {
                return Err(E::Semantics);
            }
        }
    }
    Ok(())
}

fn valid_anchor(sequence: u64, position: u64) -> bool {
    if sequence == 0 {
        position == 160
    } else {
        position >= 320
    }
}
fn observe_item(parent: &mut RecordFrame<'_>, item: ArrayItem<'_>) -> Result<()> {
    match (parent.record.kind, item) {
        (RecordKind::PartitionState, ArrayItem::Inventory(e)) => {
            if e.generation > num(&parent.values, 1)? as u64 {
                return Err(E::Semantics);
            }
            match e.status {
                3 => {
                    if parent.facts.active != 0 || parent.facts.preparing != 0 {
                        return Err(E::Order);
                    }
                    parent.facts.last_sealed = Some(e)
                }
                2 => {
                    parent.facts.active += 1;
                    if e.generation != num(&parent.values, 3)? as u64 {
                        return Err(E::Semantics);
                    }
                }
                1 => {
                    parent.facts.preparing += 1;
                    parent.facts.preparing_entry = Some(e)
                }
                _ => unreachable!(),
            }
        }
        (RecordKind::Checkpoint, ArrayItem::Epoch(e)) => {
            parent.facts.first_epoch_start.get_or_insert(e.start);
            parent.facts.max_epoch_start = Some(e.start);
        }
        (RecordKind::Checkpoint, ArrayItem::Producer(p)) => {
            parent.facts.max_producer_time = Some(
                parent
                    .facts
                    .max_producer_time
                    .map_or(p.last_broker_time, |t| t.max(p.last_broker_time)),
            );
            for retry in p.retries() {
                let last = retry?.last;
                parent.facts.max_retry_last =
                    Some(parent.facts.max_retry_last.map_or(last, |v| v.max(last)));
            }
        }
        (RecordKind::Index, ArrayItem::Sparse(e))
            if i128::from(e.offset) >= num(&parent.values, 2)? =>
        {
            return Err(E::Semantics);
        }
        _ => {}
    }
    Ok(())
}
fn validate_facts(frame: &RecordFrame<'_>) -> Result<()> {
    let v = &frame.values;
    let f = &frame.facts;
    match frame.record.kind {
        RecordKind::TransactionState => {
            let status = num(v, 7)?;
            if status == 2 && f.active != 0 {
                return Err(E::Semantics);
            }
        }
        RecordKind::PartitionState => {
            let ValueRef::PendingRoll(roll) = value(v, 8)? else {
                return Err(E::Semantics);
            };
            match roll {
                None => {
                    if f.active != 1 || f.preparing != 0 {
                        return Err(E::Semantics);
                    }
                }
                Some(r) => {
                    let old = f.last_sealed.ok_or(E::Semantics)?;
                    let new = f.preparing_entry.ok_or(E::Semantics)?;
                    if num(v, 3)? != 0
                        || f.active != 0
                        || f.preparing != 1
                        || old.generation != r.old_generation
                        || old.terminal_c != r.predecessor_c
                        || new.generation != r.new_generation
                        || new.base != r.successor_base
                    {
                        return Err(E::Semantics);
                    }
                }
            }
        }
        RecordKind::Checkpoint => {
            let c = num(v, 2)?;
            if f.first_epoch_start
                .is_some_and(|start| i128::from(start) > num(v, 1).unwrap_or(-1))
                || f.max_retry_last.is_some_and(|last| i128::from(last) >= c)
                || f.max_epoch_start.is_some_and(|start| i128::from(start) > c)
                || f.max_producer_time
                    .is_some_and(|time| i128::from(time) > num(v, 7).unwrap_or(-1))
                || (c > 0 && count(v, 4)? == 0)
            {
                return Err(E::Semantics);
            }
            let ValueRef::SourcePosition(source) = value(v, 3)? else {
                return Err(E::Semantics);
            };
            if source.group_sequence == 0 && (c != 0 || count(v, 4)? != 0 || count(v, 5)? != 0) {
                return Err(E::Semantics);
            }
        }
        _ => {}
    }
    Ok(())
}
