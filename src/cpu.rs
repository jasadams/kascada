//! Fixed CPU work adapters. No arbitrary callbacks or mutable partition state.
use crate::{
    buffer::{OwnedBuffer, SharedBuffer},
    codec::envelope::{Digests, FrameHeader, PayloadDigest},
    codec::native::{
        NativeError, NativeHeaderMutation, NativeLimits, NativeMode, NativeSummary, NativeValidator,
    },
    codec::{
        CodecError,
        coordinator::{CommandRef, CommandType, CommandValidator, KeyRef, SnapshotRef},
        state::{Limits as StateLimits, RecordKind, RecordRef, ShapeValidator, ValidationScratch},
    },
    config::ValidatedConfig,
    resources::{
        Budget, Capacity, Count, CountBudgets, Lease, MemoryBudgets, Pool, Reservation,
        ReserveError,
    },
    runtime::{OwnerToken, ShardContext, WorkerError},
    shared::LeasedArc,
};
#[cfg(test)]
use std::sync::Condvar;
use std::{
    future::Future,
    mem::size_of,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    thread::{self, JoinHandle, ThreadId},
};
mod dispatch;
use dispatch::{DispatchBuilder, WaitCell};
pub mod checkpoint;
mod image;
mod roll;
pub use checkpoint::{
    CheckpointInput, CheckpointMetadata, CheckpointStaging, EncodedCheckpoint,
    InventoryCaptureSummary, StateMetadata,
};
pub use roll::{EncodedRoll, RollInput, RollMetadata, RollStaging};
pub(crate) mod framing;
pub use framing::{FrameGroupContext, FrameGroupInput, FramedGroup};
const MAX_JOBS: usize = 4;
/// Validation authority owns the exact immutable source. Diagnostics cannot
/// reconstruct this non-clonable capability from a copied summary or checksum.
///
/// ```compile_fail
/// use kascada::{buffer::SharedBuffer, cpu::ValidatedNative};
/// fn substitute(mut proof: ValidatedNative, other: SharedBuffer) {
///     proof.input = other;
/// }
/// ```
pub struct ValidatedNative {
    input: SharedBuffer,
    range: Range<usize>,
    summary: NativeSummary,
    mode: NativeMode,
    limits: NativeLimits,
    owner: OwnerToken,
    scope: Option<crate::storage::AdmissionScope>,
    coordinator: Option<CommandType>,
    _credit: Lease,
}
impl ValidatedNative {
    /// Read-only replay binding. Producer authority checking remains separate.
    pub(crate) fn check_stored(
        &self,
        ctx: &ShardContext,
        scope: &crate::storage::AdmissionScope,
        input: &SharedBuffer,
    ) -> Result<(), CpuFailure> {
        ctx.validate_assignment(&self.owner)
            .map_err(|_| CpuFailure::StaleOwner)?;
        scope.validate_accepted(ctx)?;
        let limits = &ctx.config().raw().limits;
        if self.mode != NativeMode::Stored
            || !self.scope.as_ref().is_some_and(|s| s.same(scope))
            || self.range != (0..input.as_slice().len())
            || self.input.as_slice().as_ptr() != input.as_slice().as_ptr()
            || self.input.as_slice().len() != input.as_slice().len()
            || self.limits.native_bytes > limits.native_batch_bytes as usize
            || self.limits.expanded_bytes > limits.expanded_batch_bytes as usize
            || self.limits.records > limits.records_per_batch as u32
        {
            return Err(CpuFailure::InvalidInput);
        }
        Ok(())
    }
    pub(crate) fn coordinator(&self) -> Option<CommandType> {
        self.coordinator
    }
    pub fn summary(&self) -> &NativeSummary {
        &self.summary
    }
    pub(crate) fn source_range(&self) -> Range<usize> {
        self.range.clone()
    }
    pub(crate) fn source_pin(
        &self,
    ) -> Result<(SharedBuffer, Range<usize>), crate::buffer::BufferError> {
        Ok((self.input.try_clone()?, self.range.clone()))
    }
    pub fn source(&self) -> &[u8] {
        &self.input.as_slice()[self.range.clone()]
    }
    pub(crate) fn scope(&self) -> Option<&crate::storage::AdmissionScope> {
        self.scope.as_ref()
    }
    pub(crate) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.check_binding(ctx, false)
    }
    fn check_binding(&self, ctx: &ShardContext, accepted: bool) -> Result<(), CpuFailure> {
        if accepted {
            ctx.validate_assignment(&self.owner)
        } else {
            ctx.validate(&self.owner)
        }
        .map_err(|_| CpuFailure::StaleOwner)?;
        let limits = &ctx.config().raw().limits;
        if self.mode != NativeMode::Producer
            || self.scope.as_ref().is_some_and(|scope| scope.is_replay())
            || self.limits.native_bytes > limits.native_batch_bytes as usize
            || self.limits.expanded_bytes > limits.expanded_batch_bytes as usize
            || self.limits.records > limits.records_per_batch as u32
        {
            return Err(CpuFailure::InvalidInput);
        }
        if let Some(scope) = &self.scope {
            if accepted {
                scope.validate_accepted(ctx)?;
            } else {
                scope.validate(ctx)?;
            }
        }
        Ok(())
    }
}
/// Exact native source qualified as one complete coordinator command.
/// Construction is private to the bounded CPU worker; it grants no commitment.
pub struct ValidatedCoordinator {
    pub(crate) native: ValidatedNative,
    pub(crate) command_type: CommandType,
}
impl ValidatedCoordinator {
    pub fn command_type(&self) -> CommandType {
        self.command_type
    }
}
/// Assigned header plus its exact validated source, still speculative. Neither
/// this capability nor a CPU completion is a synchronized commit receipt.
pub struct AssignedNative {
    validated: ValidatedNative,
    header: [u8; 61],
}
impl AssignedNative {
    pub fn header(&self) -> &[u8; 61] {
        &self.header
    }
    pub fn payload(&self) -> &[u8] {
        &self.validated.source()[61..]
    }
    pub fn summary(&self) -> &NativeSummary {
        self.validated.summary()
    }
    pub(crate) fn scope(&self) -> Option<&crate::storage::AdmissionScope> {
        self.validated.scope()
    }
    pub(crate) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.validated.check(ctx)
    }
}
const _: () = assert!(size_of::<ValidatedCoordinator>() <= size_of::<AssignedNative>());
pub enum CoordinatorDocument {
    Snapshot,
    Command { key_range: Range<usize> },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CpuFailure {
    InvalidInput,
    OffloadRequired,
    Pressure,
    Closed,
    WrongPool,
    StaleOwner,
    WorkerPanicked,
    Cancelled,
}
impl std::fmt::Display for CpuFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CPU adapter: {self:?}")
    }
}
impl std::error::Error for CpuFailure {}
// Closed inline ownership avoids an allocation before admission/refusal. The
// actual enum footprint is included in every Job/completion resource plan.
#[allow(clippy::large_enum_variant)]
pub enum CpuWork {
    /// Typed state scans are offload-only; never migrate mutable partition state.
    ValidateState {
        input: SharedBuffer,
        range: Range<usize>,
        kind: RecordKind,
        nested: bool,
    },
    ValidateCoordinator {
        input: SharedBuffer,
        range: Range<usize>,
        document: CoordinatorDocument,
    },
    QualifyCoordinator {
        native: ValidatedNative,
    },
    /// Replay-only qualification of the exact Stored proof and accepted scope.
    QualifyStoredCoordinator {
        native: ValidatedNative,
    },
    /// CRC-32C of exactly the selected immutable bytes.
    Checksum {
        input: SharedBuffer,
        range: Range<usize>,
    },
    /// Packed little-endian u64 records to packed big-endian records. This is a
    /// bounded primitive, not a Kafka/storage envelope serializer.
    SerializeU64 {
        input: SharedBuffer,
        range: Range<usize>,
    },
    /// Full selected immutable bytes, incrementally SHA256 and CRC32C.
    Digest {
        input: SharedBuffer,
        range: Range<usize>,
    },
    /// Native magic-2 validation; scratch and counts follow validated broker limits.
    ValidateNative {
        input: SharedBuffer,
        range: Range<usize>,
        mode: NativeMode,
        scope: Option<crate::storage::AdmissionScope>,
    },
    /// Frame CRC excludes bytes24..28 of the fixed copied header.
    FrameChecksum {
        input: SharedBuffer,
        range: Range<usize>,
        header: [u8; 32],
    },
    /// Plan broker-assigned header bytes from a validated immutable native input.
    FrameGroup {
        input: FrameGroupInput,
    },
    Checkpoint {
        input: CheckpointInput,
    },
    Roll {
        input: RollInput,
    },
    AssignNative {
        validated: ValidatedNative,
        base_offset: i64,
        leader_epoch: i32,
    },
}
impl CpuWork {
    fn input(&self) -> Option<(&SharedBuffer, &Range<usize>)> {
        match self {
            Self::Checksum { input, range }
            | Self::SerializeU64 { input, range }
            | Self::Digest { input, range }
            | Self::ValidateNative { input, range, .. }
            | Self::FrameChecksum { input, range, .. } => Some((input, range)),
            Self::FrameGroup { .. } | Self::Checkpoint { .. } | Self::Roll { .. } => None,
            Self::AssignNative { validated, .. } => Some((&validated.input, &validated.range)),
            Self::QualifyCoordinator { native } | Self::QualifyStoredCoordinator { native } => {
                Some((&native.input, &native.range))
            }
            Self::ValidateState { input, range, .. }
            | Self::ValidateCoordinator { input, range, .. } => Some((input, range)),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuStats {
    pub bytes: usize,
    pub records: usize,
    pub yields: usize,
    pub execution_thread: ThreadId,
    pub cooperative: bool,
}
pub enum CpuValue {
    State(std::result::Result<RecordKind, CodecError>),
    Coordinator(std::result::Result<Option<CommandType>, CodecError>),
    CoordinatorNative(std::result::Result<ValidatedCoordinator, CodecError>),
    Checksum(u32),
    Serialized(OwnedBuffer),
    Digests(Digests),
    Native(std::result::Result<ValidatedNative, NativeError>),
    NativeHeader(std::result::Result<AssignedNative, NativeError>),
    FramedGroup(std::result::Result<FramedGroup, CpuFailure>),
    Checkpoint(std::result::Result<EncodedCheckpoint, CpuFailure>),
    Roll(std::result::Result<EncodedRoll, CpuFailure>),
    Failed(CpuFailure),
}
struct CompletionState {
    value: Option<(CpuValue, CpuStats)>,
    terminal: bool,
    execution_retired: bool,
    result_consumed: bool,
    waker: Option<Waker>,
    drain_waker: Option<Waker>,
}
struct ExecutionCredits {
    _base: Reservation<3>,
    growth_local: Option<Lease>,
    growth_validation: Option<Lease>,
}
struct Completion {
    state: Mutex<CompletionState>,
    owner: OwnerToken,
    credits: Mutex<Option<ExecutionCredits>>,
}
impl Completion {
    fn retire_execution(&self) -> bool {
        let (credits, wake) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.execution_retired = true;
            let credits = state.result_consumed.then(|| {
                self.credits
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
            });
            (credits, (state.waker.take(), state.drain_waker.take()))
        };
        drop(credits);
        // Actual Job destruction precedes notifications; neither mutex is held.
        let first = wake
            .0
            .is_none_or(|w| catch_unwind(AssertUnwindSafe(|| w.wake())).is_ok());
        let second = wake
            .1
            .is_none_or(|w| catch_unwind(AssertUnwindSafe(|| w.wake())).is_ok());
        first && second
    }
    fn consume_result(&self) {
        let credits = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.result_consumed = true;
            state.execution_retired.then(|| {
                self.credits
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
            })
        };
        drop(credits);
    }
}
/// The job's original funded reference. This field must be destroyed LAST,
/// after every accepted input, scratch buffer and worker representation field.
struct ExecutionRetirement(Option<LeasedArc<Completion>>);
impl ExecutionRetirement {
    fn get(&self) -> &Completion {
        self.0.as_ref().expect("live CPU job").get()
    }
    fn try_clone(&self) -> Result<LeasedArc<Completion>, ReserveError> {
        self.0.as_ref().expect("live CPU job").try_clone()
    }
}
impl Drop for ExecutionRetirement {
    fn drop(&mut self) {
        if let Some(completion) = self.0.take()
            && !completion.get().retire_execution()
        {
            // Destructor fallback must not throw while another failure unwinds.
            completion.get().owner.report_cpu_notification_failure();
        }
    }
}
/// Consuming or dropping a completed result ends its execution-quota interest.
/// The returned value retains its own source/output/scope allocation leases.
struct ResultConsumption(LeasedArc<Completion>);
impl ResultConsumption {
    fn get(&self) -> &Completion {
        self.0.get()
    }
}
impl Drop for ResultConsumption {
    fn drop(&mut self) {
        self.get().consume_result();
    }
}
pub struct CpuReceipt {
    completion: Option<LeasedArc<Completion>>,
}
pub struct CpuCompletion {
    value: CpuValue,
    stats: CpuStats,
    _retention: ResultConsumption,
}
impl CpuCompletion {
    pub fn value(&self) -> &CpuValue {
        &self.value
    }
    pub fn stats(&self) -> CpuStats {
        self.stats
    }
    /// Returning during drain is allowed; another owner/runtime cannot apply it.
    pub fn validate(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        ctx.validate_assignment(&self._retention.get().owner)
            .map_err(|_| CpuFailure::StaleOwner)?;
        if let CpuValue::FramedGroup(Ok(group)) = &self.value {
            group.check(ctx)?;
        }
        if let CpuValue::Roll(Ok(roll)) = &self.value {
            roll.check(ctx)?;
        }
        Ok(())
    }
    /// Move terminal source authority out without retaining execution-job slots.
    /// Actual worker retirement gates release; watcher control stays separately funded.
    pub fn into_value(self, ctx: &ShardContext) -> Result<CpuValue, CpuFailure> {
        self.validate(ctx)?;
        Ok(self.value)
    }
}
impl Future for CpuReceipt {
    type Output = CpuCompletion;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let value = {
            let completion = self
                .completion
                .as_ref()
                .expect("polled completed CPU receipt");
            let mut state = completion
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match (state.terminal && state.execution_retired)
                .then(|| state.value.take())
                .flatten()
            {
                Some(value) => Some(value),
                None => {
                    state.waker = Some(cx.waker().clone());
                    None
                }
            }
        };
        match value {
            None => Poll::Pending,
            Some((value, stats)) => Poll::Ready(CpuCompletion {
                value,
                stats,
                _retention: ResultConsumption(self.completion.take().expect("live receipt")),
            }),
        }
    }
}
impl Drop for CpuReceipt {
    fn drop(&mut self) {
        if let Some(completion) = &self.completion {
            completion
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .waker = None;
            completion.get().consume_result();
        }
    }
}

#[cfg(test)]
mod retirement_tests;
struct Job {
    proof_credit: Option<Lease>,
    state_limits: Option<StateLimits>,
    state_result: Option<std::result::Result<RecordKind, CodecError>>,
    coordinator_result: Option<std::result::Result<Option<CommandType>, CodecError>>,
    work: Option<CpuWork>,
    output: Option<OwnedBuffer>,
    cursor: usize,
    crc: u32,
    digest: Option<PayloadDigest>,
    digests: Option<Digests>,
    native: Option<NativeValidator>,
    native_limits: Option<NativeLimits>,
    native_result: Option<std::result::Result<NativeSummary, NativeError>>,
    native_records: usize,
    header_plan: Option<NativeHeaderMutation>,
    header_result: Option<std::result::Result<[u8; 61], NativeError>>,
    group_result: Option<Result<(), CpuFailure>>,
    finished: bool,
    yields: usize,
    // Keep LAST: Drop records execution retirement only after every preceding
    // work/scratch/proof field has really retired. Do not move above those fields.
    completion: ExecutionRetirement,
}
impl Job {
    /// Borrowed validators live only inside this worker stack frame. No unsafe
    /// self-referential job and no duplicate owner-side validation implementation.
    fn run_document(&mut self, bytes: usize, items: usize) -> bool {
        let Some(limits) = self.state_limits else {
            return false;
        };
        let (input, range) = self
            .work
            .as_ref()
            .unwrap()
            .input()
            .expect("single source document");
        let source = &input.as_slice()[range.clone()];
        let scratch = self
            .output
            .as_mut()
            .expect("precharged shape workspace")
            .as_mut_slice();
        let mut totals = (0usize, 0usize, 0usize);
        let result = (|| match self.work.as_ref().unwrap() {
            CpuWork::ValidateState { kind, nested, .. } => {
                let record = if *nested {
                    RecordRef::nested(*kind, source)?
                } else {
                    RecordRef::payload(*kind, source)
                };
                run_shape(
                    record.validator(limits, scratch)?,
                    bytes,
                    items,
                    &mut totals,
                )?;
                Ok(Some(*kind))
            }
            CpuWork::QualifyCoordinator { native }
            | CpuWork::QualifyStoredCoordinator { native } => {
                let envelope = crate::codec::coordinator::NativeCommandRef::parse(source)?;
                let key = KeyRef::decode(envelope.key, limits)?;
                let command = CommandRef::new(envelope.value, limits.bytes)?;
                if i64::from_be_bytes(source[27..35].try_into().unwrap()) != command.broker_time
                    || i64::from_be_bytes(source[35..43].try_into().unwrap()) != command.broker_time
                {
                    return Err(CodecError::Semantics);
                }
                let scope = native.scope().ok_or(CodecError::Identity)?;
                let (bucket, buckets) = scope
                    .role()
                    .map_err(|_| CodecError::Identity)?
                    .ok_or(CodecError::Identity)?;
                if let Some(group) = key.routing_id() {
                    use sha2::Digest;
                    let hash = sha2::Sha256::digest(group);
                    if u64::from_be_bytes(hash[..8].try_into().unwrap()) % u64::from(buckets)
                        != u64::from(bucket)
                    {
                        return Err(CodecError::Identity);
                    }
                }
                let mut validator = CommandValidator::new(command, key, limits, scratch)?;
                loop {
                    let progress = validator.step(items, bytes)?;
                    totals.0 += progress.bytes;
                    totals.1 += progress.items;
                    if progress.done {
                        break;
                    }
                    totals.2 += 1;
                    thread::yield_now();
                }
                validator.finish()?;
                self.coordinator_result = Some(Ok(Some(command.command_type)));
                Ok(None)
            }
            CpuWork::ValidateCoordinator {
                document: CoordinatorDocument::Snapshot,
                ..
            } => {
                run_shape(
                    SnapshotRef::new(source, limits)?.validator(limits, scratch)?,
                    bytes,
                    items,
                    &mut totals,
                )?;
                Ok(None)
            }
            CpuWork::ValidateCoordinator {
                document: CoordinatorDocument::Command { key_range },
                ..
            } => {
                let key = KeyRef::decode(&input.as_slice()[key_range.clone()], limits)?;
                let command = CommandRef::new(source, limits.bytes)?;
                let mut validator = CommandValidator::new(command, key, limits, scratch)?;
                loop {
                    let progress = validator.step(items, bytes)?;
                    totals.0 += progress.bytes;
                    totals.1 += progress.items;
                    if progress.done {
                        break;
                    }
                    totals.2 += 1;
                    thread::yield_now();
                }
                validator.finish()?;
                self.coordinator_result = Some(Ok(Some(command.command_type)));
                Ok(None)
            }
            _ => unreachable!("document plan for fixed variants"),
        })();
        match self.work.as_ref().unwrap() {
            CpuWork::ValidateState { .. } => {
                self.state_result = Some(result.map(|kind| kind.expect("typed record")))
            }
            CpuWork::ValidateCoordinator { .. }
            | CpuWork::QualifyCoordinator { .. }
            | CpuWork::QualifyStoredCoordinator { .. } => {
                if result.is_err() {
                    self.coordinator_result = Some(result.map(|_| None));
                } else if self.coordinator_result.is_none() {
                    self.coordinator_result = Some(Ok(None));
                }
            }
            _ => unreachable!(),
        }
        self.cursor = totals.0;
        self.native_records = totals.1;
        self.yields = totals.2;
        true
    }
    fn step(&mut self, bytes: usize, records: usize) -> bool {
        if let Some(CpuWork::Roll { input }) = self.work.as_mut() {
            if input.needs_validation() {
                let (b, c, y, result) = input.run_validation(bytes, records);
                self.cursor += b;
                self.native_records += c;
                self.yields += y;
                if result.is_err() {
                    self.group_result = Some(result);
                    return true;
                }
                return false;
            }
            let (b, c, result) = input.step(bytes, records);
            self.cursor += b;
            self.native_records += c;
            if let Some(result) = result {
                self.group_result = Some(result);
                return true;
            }
            return false;
        }
        if let Some(CpuWork::Checkpoint { input }) = self.work.as_mut() {
            if input.needs_validation() {
                let (b, c, y, result) = input.run_validation(bytes, records);
                self.cursor += b;
                self.native_records += c;
                self.yields += y;
                if result.is_err() {
                    self.group_result = Some(result);
                    return true;
                }
                return false;
            }
            let (used_bytes, used_cells, result) = input.step(bytes, records);
            self.cursor += used_bytes;
            self.native_records += used_cells;
            if let Some(result) = result {
                self.group_result = Some(result);
                return true;
            }
            return false;
        }
        if let Some(CpuWork::FrameGroup { input }) = self.work.as_mut() {
            let (used_bytes, used_cells, result) = input.step(bytes, records);
            self.cursor += used_bytes;
            self.native_records += used_cells;
            if let Some(result) = result {
                self.group_result = Some(result);
                return true;
            }
            return false;
        }
        let (input, range) = self
            .work
            .as_ref()
            .expect("owned CPU work")
            .input()
            .expect("single source");
        let len = range.end - range.start;
        if let Some(plan) = self.header_plan.as_mut() {
            match plan.step(
                &input.as_slice()[range.clone()],
                bytes.min(crate::codec::envelope::WORK_BYTES),
            ) {
                Ok(progress) => {
                    self.cursor += progress.bytes;
                    if let Some(header) = progress.header {
                        self.header_result = Some(Ok(header));
                        self.header_plan.take();
                        return true;
                    }
                    return false;
                }
                Err(error) => {
                    self.header_result = Some(Err(error));
                    self.header_plan.take();
                    return true;
                }
            }
        }
        if let Some(native) = self.native.as_mut() {
            let workspace = self
                .output
                .as_mut()
                .map_or(&mut [][..], |o| o.as_mut_slice());
            match native.step(
                &input.as_slice()[range.clone()],
                workspace,
                bytes.min(crate::codec::envelope::WORK_BYTES),
                records.min(256) as u32,
            ) {
                Ok(progress) => {
                    self.cursor += progress.bytes;
                    self.native_records += progress.records as usize;
                    if let Some(summary) = progress.summary {
                        self.native_result = Some(Ok(summary));
                        self.native.take();
                        return true;
                    }
                    return false;
                }
                Err(error) => {
                    self.native_result = Some(Err(error));
                    self.native.take();
                    return true;
                }
            }
        }
        if let Some(digest) = self.digest.as_mut() {
            let done = digest
                .step(&input.as_slice()[range.clone()], bytes)
                .expect("validated digest quantum");
            self.cursor = digest.position();
            if done {
                self.digests = Some(
                    self.digest
                        .take()
                        .unwrap()
                        .finish()
                        .expect("complete digest"),
                );
            }
            return done;
        }
        let serial = matches!(self.work, Some(CpuWork::SerializeU64 { .. }));
        if !serial {
            let n = bytes
                .min(crate::codec::envelope::WORK_BYTES)
                .min(len - self.cursor);
            self.crc = crc32c::crc32c_append(
                self.crc,
                &input.as_slice()[range.start + self.cursor..range.start + self.cursor + n],
            );
            self.cursor += n;
            return self.cursor == len;
        }
        let mut used_bytes = 0;
        let mut used_records = usize::from(serial && !self.cursor.is_multiple_of(8));
        while self.cursor < len && used_bytes < bytes {
            if serial && self.cursor.is_multiple_of(8) {
                if used_records == records {
                    break;
                }
                used_records += 1;
            }
            if serial {
                let source = range.start + (self.cursor / 8) * 8 + (7 - self.cursor % 8);
                self.output
                    .as_mut()
                    .expect("preallocated serialization output")
                    .as_mut_slice()[self.cursor] = input.as_slice()[source];
            }
            self.cursor += 1;
            used_bytes += 1;
        }
        self.cursor == len
    }
    fn complete(&mut self, failure: Option<CpuFailure>, cooperative: bool) {
        if self.finished {
            return;
        }
        let stats = CpuStats {
            bytes: self.cursor,
            records: if matches!(self.work, Some(CpuWork::SerializeU64 { .. })) {
                self.cursor / 8
            } else if matches!(
                self.work,
                Some(
                    CpuWork::ValidateNative { .. }
                        | CpuWork::FrameGroup { .. }
                        | CpuWork::Checkpoint { .. }
                        | CpuWork::Roll { .. }
                        | CpuWork::ValidateState { .. }
                        | CpuWork::ValidateCoordinator { .. }
                        | CpuWork::QualifyCoordinator { .. }
                        | CpuWork::QualifyStoredCoordinator { .. }
                )
            ) {
                self.native_records
            } else {
                0
            },
            yields: self.yields,
            execution_thread: thread::current().id(),
            cooperative,
        };
        let value = match failure {
            Some(error) => CpuValue::Failed(error),
            None => match self.work.as_ref().expect("owned work") {
                CpuWork::ValidateState { .. } => {
                    CpuValue::State(self.state_result.take().expect("terminal state scan"))
                }
                CpuWork::ValidateCoordinator { .. } => CpuValue::Coordinator(
                    self.coordinator_result
                        .take()
                        .expect("terminal coordinator scan"),
                ),
                CpuWork::QualifyCoordinator { .. } | CpuWork::QualifyStoredCoordinator { .. } => {
                    let result = self
                        .coordinator_result
                        .take()
                        .expect("terminal coordinator qualification");
                    CpuValue::CoordinatorNative(result.map(|kind| {
                        let (CpuWork::QualifyCoordinator { mut native }
                        | CpuWork::QualifyStoredCoordinator { mut native }) =
                            self.work.take().unwrap()
                        else {
                            unreachable!()
                        };
                        let command_type = kind.expect("command kind");
                        native.coordinator = Some(command_type);
                        ValidatedCoordinator {
                            native,
                            command_type,
                        }
                    }))
                }
                CpuWork::Checksum { .. } | CpuWork::FrameChecksum { .. } => {
                    CpuValue::Checksum(self.crc)
                }
                CpuWork::Digest { .. } => {
                    CpuValue::Digests(self.digests.take().expect("complete digests"))
                }
                CpuWork::ValidateNative { .. } => {
                    let result = self
                        .native_result
                        .take()
                        .expect("terminal native validation");
                    CpuValue::Native(result.map(|summary| {
                        let CpuWork::ValidateNative {
                            input,
                            range,
                            mode,
                            scope,
                        } = self.work.take().unwrap()
                        else {
                            unreachable!()
                        };
                        let limits = self.native_limits.expect("captured native limits");
                        ValidatedNative {
                            input,
                            range,
                            summary,
                            mode,
                            limits,
                            owner: self.completion.get().owner.clone(),
                            scope,
                            coordinator: None,
                            _credit: self.proof_credit.take().expect("precharged proof"),
                        }
                    }))
                }
                CpuWork::AssignNative { .. } => {
                    let result = self.header_result.take().expect("terminal header plan");
                    CpuValue::NativeHeader(result.map(|header| {
                        let CpuWork::AssignNative { validated, .. } = self.work.take().unwrap()
                        else {
                            unreachable!()
                        };
                        AssignedNative { validated, header }
                    }))
                }
                CpuWork::FrameGroup { .. } => {
                    let result = self.group_result.take().expect("terminal framing");
                    CpuValue::FramedGroup(result.map(|()| {
                        let CpuWork::FrameGroup { input } = self.work.take().unwrap() else {
                            unreachable!()
                        };
                        input.finish()
                    }))
                }
                CpuWork::Checkpoint { .. } => {
                    let result = self.group_result.take().expect("terminal checkpoint");
                    CpuValue::Checkpoint(result.map(|()| {
                        let CpuWork::Checkpoint { input } = self.work.take().unwrap() else {
                            unreachable!()
                        };
                        input.finish()
                    }))
                }
                CpuWork::Roll { .. } => {
                    let result = self.group_result.take().expect("terminal roll");
                    CpuValue::Roll(result.map(|()| {
                        let CpuWork::Roll { input } = self.work.take().unwrap() else {
                            unreachable!()
                        };
                        input.finish()
                    }))
                }
                CpuWork::SerializeU64 { .. } => {
                    CpuValue::Serialized(self.output.take().expect("reserved output"))
                }
            },
        };
        {
            let mut state = self
                .completion
                .get()
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.value = Some((value, stats));
            state.terminal = true;
        }
        self.finished = true;
    }
}
fn run_shape(
    mut validator: ShapeValidator<'_, '_>,
    bytes: usize,
    items: usize,
    totals: &mut (usize, usize, usize),
) -> std::result::Result<(), CodecError> {
    loop {
        let progress = validator.step(items, bytes)?;
        totals.0 += progress.bytes;
        totals.1 += progress.items;
        if progress.done {
            break;
        }
        totals.2 += 1;
        thread::yield_now();
    }
    validator.finish_document()
}
impl Job {
    /// Move the ORIGINAL funded completion reference past actual Job destruction.
    /// Caller updates physical running occupancy before publishing retirement.
    fn retire(mut self) -> LeasedArc<Completion> {
        assert!(
            self.finished,
            "CPU result must be published before retirement"
        );
        let completion = self.completion.0.take().expect("live CPU job");
        drop(self);
        completion
    }
    fn refuse(mut self, reason: CpuFailure) -> (CpuWork, CpuFailure) {
        // No CPU execution was accepted. Refund execution/result credits now;
        // a prelaunched bounded watcher retains only its control/task footprint.
        self.completion
            .get()
            .credits
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        self.output.take();
        self.complete(Some(reason), false);
        (self.work.take().expect("refused immutable work"), reason)
    }
}
// A direct observer used to independently verify the readiness predicate.
#[cfg(test)]
struct DrainWatcher {
    completion: LeasedArc<Completion>,
}
#[cfg(test)]
impl Future for DrainWatcher {
    type Output = Result<(), WorkerError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self
            .completion
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.terminal && state.execution_retired {
            Poll::Ready(Ok(()))
        } else {
            state.drain_waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
#[cfg(test)]
impl Drop for DrainWatcher {
    fn drop(&mut self) {
        self.completion
            .get()
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain_waker = None;
    }
}
impl Drop for Job {
    fn drop(&mut self) {
        self.complete(Some(CpuFailure::WorkerPanicked), false);
    }
}
struct Queue {
    jobs: [Option<Job>; MAX_JOBS],
    head: usize,
    len: usize,
    running: usize,
    queued_high_water: usize,
    running_high_water: usize,
    closed: bool,
    failed: bool,
}
#[cfg(test)]
struct Diagnostic {
    hold: bool,
    entered: bool,
    retirement_hold: bool,
    retirement_entered: bool,
}
struct Shared {
    queue: Mutex<Queue>,
    worker_thread: std::sync::OnceLock<thread::Thread>,
    waiters: [WaitCell; MAX_JOBS],
    closed: std::sync::atomic::AtomicBool,
    notification_failed: std::sync::atomic::AtomicBool,
    locals: [Option<Budget>; 2],
    validation: Budget,
    jobs: Budget,
    native: Budget,
    shards: usize,
    job_limit: usize,
    max_bytes: usize,
    max_records: usize,
    step_bytes: usize,
    step_records: usize,
    failure_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    refusals: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    diagnostic: (Mutex<Diagnostic>, Condvar),
    #[cfg(test)]
    panic_next: std::sync::atomic::AtomicBool,
}
/// Offload execution occupancy; `jobs` also includes cooperative jobs and
/// completed results that have not been consumed. Watcher control is funded separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuSnapshot {
    pub queued: usize,
    pub running: usize,
    pub queued_high_water: usize,
    pub running_high_water: usize,
    pub queue_capacity: usize,
    pub refusals: u64,
    pub closed: bool,
    pub failed: bool,
    pub jobs: crate::resources::BudgetSnapshot,
}
pub struct CpuHandle {
    shared: LeasedArc<Shared>,
}
/// Supervisor-owned prestarted pool. Only this object joins, never CpuHandle Drop.
pub struct CpuPool {
    shared: LeasedArc<Shared>,
    worker: Option<JoinHandle<()>>,
    failure: bool,
}
impl CpuPool {
    pub fn start(
        config: &ValidatedConfig,
        memory: &Arc<MemoryBudgets>,
        counts: &Arc<CountBudgets>,
    ) -> Result<Self, WorkerError> {
        let raw = config.raw();
        if raw.cpu_workers != 1 || raw.shards > 2 || raw.limits.validation_jobs > MAX_JOBS as u64 {
            return Err(WorkerError(
                "CPU adapter profile requires one worker, <=2 shards and <=4 jobs".into(),
            ));
        }
        let native = memory.pool(Pool::Native);
        let mut locals: [Option<Budget>; 2] = [None, None];
        for local in locals.iter_mut().take(raw.shards as usize) {
            *local = Some(
                Budget::try_new(
                    native,
                    Capacity::new(
                        memory.pool(Pool::Validation).limit().bytes / raw.shards,
                        raw.limits.validation_jobs_per_shard,
                    ),
                )
                .map_err(|e| WorkerError(e.to_string()))?,
            );
        }
        let shared = LeasedArc::try_new(
            native,
            Shared {
                queue: Mutex::new(Queue {
                    jobs: std::array::from_fn(|_| None),
                    head: 0,
                    len: 0,
                    running: 0,
                    queued_high_water: 0,
                    running_high_water: 0,
                    closed: false,
                    failed: false,
                }),
                worker_thread: std::sync::OnceLock::new(),
                waiters: std::array::from_fn(|_| WaitCell::new()),
                closed: std::sync::atomic::AtomicBool::new(false),
                notification_failed: std::sync::atomic::AtomicBool::new(false),
                locals,
                validation: memory.pool(Pool::Validation).clone(),
                jobs: counts.budget(Count::ValidationJobs).clone(),
                native: native.clone(),
                shards: raw.shards as usize,
                job_limit: raw.limits.validation_jobs as usize,
                max_bytes: raw.limits.expanded_batch_bytes as usize,
                max_records: raw.limits.records_per_batch as usize,
                step_bytes: raw.limits.cooperative_bytes as usize,
                step_records: raw.limits.cooperative_records as usize,
                failure_hook: Mutex::new(None),
                refusals: std::sync::atomic::AtomicU64::new(0),
                #[cfg(test)]
                diagnostic: (
                    Mutex::new(Diagnostic {
                        hold: false,
                        entered: false,
                        retirement_hold: false,
                        retirement_entered: false,
                    }),
                    Condvar::new(),
                ),
                #[cfg(test)]
                panic_next: std::sync::atomic::AtomicBool::new(false),
            },
        )
        .map_err(|(_, e)| WorkerError(e.to_string()))?;
        let producer = shared.try_clone().map_err(|e| WorkerError(e.to_string()))?;
        let worker = thread::Builder::new()
            .name("kascada-cpu-0".into())
            .spawn(move || worker_loop(producer))
            .map_err(|e| WorkerError(format!("CPU worker startup: {e}")))?;
        Ok(Self {
            shared,
            worker: Some(worker),
            failure: false,
        })
    }
    pub fn handle(&self) -> Result<CpuHandle, ReserveError> {
        Ok(CpuHandle {
            shared: self.shared.try_clone()?,
        })
    }
    /// Bounded lifecycle notification only; never a CPU-job callback.
    pub(crate) fn set_failure_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self
            .shared
            .get()
            .failure_hook
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(hook);
    }
    /// Supervisor only: close admission, drain finite accepted jobs, join worker.
    pub fn close_and_join(&mut self) -> Result<(), WorkerError> {
        {
            let mut queue = self.shared.get().queue_lock();
            queue.closed = true;
            self.shared
                .get()
                .closed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.shared.get().wake_worker();
        if let Some(worker) = self.worker.take() {
            self.failure |= worker.join().is_err();
        }
        self.failure |= self.shared.get().queue_lock().failed;
        self.failure |= self
            .shared
            .get()
            .notification_failed
            .load(std::sync::atomic::Ordering::Acquire);
        if self.failure {
            Err(WorkerError(
                "CPU worker panicked; accepted jobs terminal and worker joined".into(),
            ))
        } else {
            Ok(())
        }
    }
}
impl Drop for CpuPool {
    fn drop(&mut self) {
        let _ = self.close_and_join();
    }
}
fn worker_loop(shared: LeasedArc<Shared>) {
    shared
        .get()
        .worker_thread
        .set(thread::current())
        .expect("one CPU worker");
    loop {
        if shared
            .get()
            .notification_failed
            .load(std::sync::atomic::Ordering::Acquire)
        {
            fail_worker(&shared);
            return;
        }
        let job = {
            let mut queue = shared.get().queue_lock();
            if shared
                .get()
                .notification_failed
                .load(std::sync::atomic::Ordering::Acquire)
            {
                drop(queue);
                fail_worker(&shared);
                return;
            }
            if queue.len == 0 {
                let closed = queue.closed;
                drop(queue); // Notify only after the actual mutex release.
                if closed {
                    if shared
                        .get()
                        .notification_failed
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        fail_worker(&shared);
                    }
                    return;
                }
                thread::park(); // unpark token closes check-empty/park race.
                continue;
            }
            let head = queue.head;
            queue.head = (head + 1) % MAX_JOBS;
            queue.len -= 1;
            queue.running += 1;
            queue.running_high_water = queue.running_high_water.max(queue.running);
            queue.jobs[head].take().expect("occupied CPU slot")
        };
        let mut job = job;
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            #[cfg(test)]
            {
                let (lock, changed) = &shared.get().diagnostic;
                let mut gate = lock.lock().unwrap();
                gate.entered = true;
                changed.notify_all();
                while gate.hold {
                    let (next, timed) = changed
                        .wait_timeout(gate, std::time::Duration::from_secs(10))
                        .unwrap();
                    gate = next;
                    assert!(!timed.timed_out(), "diagnostic gate deadline");
                }
            }
            #[cfg(test)]
            if shared
                .get()
                .panic_next
                .swap(false, std::sync::atomic::Ordering::AcqRel)
            {
                panic!("diagnostic CPU worker panic");
            }
            if !job.run_document(
                shared.get().step_bytes.min(65536),
                shared.get().step_records.min(256),
            ) {
                while !job.step(shared.get().step_bytes, shared.get().step_records) {
                    job.yields += 1;
                    thread::yield_now();
                }
            }
            job.complete(None, false);
            #[cfg(test)]
            {
                let (lock, changed) = &shared.get().diagnostic;
                let mut gate = lock.lock().unwrap();
                gate.retirement_entered = true;
                changed.notify_all();
                while gate.retirement_hold {
                    let (next, timed) = changed
                        .wait_timeout(gate, std::time::Duration::from_secs(10))
                        .unwrap();
                    gate = next;
                    assert!(!timed.timed_out(), "diagnostic retirement gate deadline");
                }
            }
        }));
        if outcome.is_err() {
            job.complete(Some(CpuFailure::WorkerPanicked), false);
        }
        let completion = job.retire();
        {
            let mut queue = shared.get().queue_lock();
            queue.running -= 1;
        }
        let notified = completion.get().retire_execution();
        if outcome.is_err() || !notified {
            fail_worker(&shared);
            return;
        }
    }
}
// Close and take the bounded queue before invoking any user notification.
// Reentrant wakers may inspect/submit without acquiring a held queue mutex.
fn fail_worker(shared: &LeasedArc<Shared>) {
    let queued = {
        let mut queue = shared.get().queue_lock();
        queue.failed = true;
        queue.closed = true;
        shared
            .get()
            .closed
            .store(true, std::sync::atomic::Ordering::Release);
        queue.len = 0;
        queue.head = 0;
        std::mem::replace(&mut queue.jobs, std::array::from_fn(|_| None))
    };
    for mut job in queued.into_iter().flatten() {
        job.complete(Some(CpuFailure::WorkerPanicked), false);
        let completion = job.retire();
        let _ = completion.get().retire_execution();
    }
    shared.get().wake_worker();
    let hook = shared
        .get()
        .failure_hook
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    if let Some(hook) = hook {
        hook();
    }
}
impl CpuHandle {
    pub fn snapshot(&self) -> CpuSnapshot {
        let shared = self.shared.get();
        let q = shared.queue_lock();
        CpuSnapshot {
            queued: q.len,
            running: q.running,
            queued_high_water: q.queued_high_water,
            running_high_water: q.running_high_water,
            queue_capacity: shared.job_limit,
            refusals: shared.refusals.load(std::sync::atomic::Ordering::Relaxed),
            closed: q.closed,
            failed: q.failed,
            jobs: shared.jobs.snapshot(),
        }
    }
    pub fn try_clone(&self) -> Result<Self, ReserveError> {
        Ok(Self {
            shared: self.shared.try_clone()?,
        })
    }
    // Refusal returns the original inline immutable work; boxing would allocate
    // before admission and obscure the ownership/credit rollback contract.
    #[allow(clippy::result_large_err)]
    fn prepare(
        &self,
        ctx: &ShardContext,
        work: CpuWork,
    ) -> Result<(Job, CpuReceipt), (CpuWork, CpuFailure)> {
        self.prepare_core(ctx, work, false)
    }
    #[allow(clippy::result_large_err)]
    fn prepare_core(
        &self,
        ctx: &ShardContext,
        work: CpuWork,
        empty_builder: bool,
    ) -> Result<(Job, CpuReceipt), (CpuWork, CpuFailure)> {
        let shared = self.shared.get();
        if ctx.shard() >= shared.shards
            || !shared.native.same_budget(ctx.memory().pool(Pool::Native))
            || !shared
                .validation
                .same_budget(ctx.memory().pool(Pool::Validation))
            || !shared
                .jobs
                .same_budget(ctx.counts().budget(Count::ValidationJobs))
        {
            return Err((work, CpuFailure::WrongPool));
        }
        if ctx.validate(&ctx.token()).is_err() {
            return Err((work, CpuFailure::Closed));
        }
        let single = work.input();
        let length = match &work {
            CpuWork::FrameGroup { input } => {
                if shared.step_bytes < 512 || shared.step_records < 32 {
                    return Err((work, CpuFailure::InvalidInput));
                }
                let checked = if empty_builder {
                    input.check_empty(ctx)
                } else {
                    input.check(ctx)
                };
                if let Err(error) = checked {
                    return Err((work, error));
                }
                input.source_bytes()
            }
            CpuWork::Checkpoint { input } => {
                if shared.step_bytes < 65536 || shared.step_records < 4 {
                    return Err((work, CpuFailure::InvalidInput));
                }
                if let Err(e) = input.check(ctx) {
                    return Err((work, e));
                }
                input.source_bytes()
            }
            CpuWork::Roll { input } => {
                if shared.step_bytes < 65536 || shared.step_records < 8 {
                    return Err((work, CpuFailure::InvalidInput));
                }
                if let Err(e) = input.check(ctx) {
                    return Err((work, e));
                }
                input.source_bytes()
            }
            _ => {
                let (input, range) = single.expect("single source");
                if range.start > range.end || range.end > input.capacity() {
                    return Err((work, CpuFailure::InvalidInput));
                }
                range.end - range.start
            }
        };
        let document = matches!(
            work,
            CpuWork::ValidateState { .. }
                | CpuWork::ValidateCoordinator { .. }
                | CpuWork::QualifyCoordinator { .. }
                | CpuWork::QualifyStoredCoordinator { .. }
        );
        if document && shared.step_bytes < 65536 {
            return Err((work, CpuFailure::InvalidInput));
        }
        let mut state_limits = if document {
            let raw = ctx.config().raw();
            Some(StateLimits {
                bytes: raw.limits.snapshot_staging_bytes as usize,
                string_bytes: 32767,
                metadata_bytes: raw.limits.offset_metadata_bytes as usize,
                producers: raw.limits.producers_per_partition as u32,
                epochs: raw.limits.epochs_per_partition as u32,
                members: raw.limits.members_per_group as u32,
                partitions: raw.limits.partitions as u32,
                inventory: raw.disk.physical_objects as u32,
            })
        } else {
            None
        };
        if let CpuWork::QualifyCoordinator { native }
        | CpuWork::QualifyStoredCoordinator { native } = &work
        {
            let checked = if matches!(&work, CpuWork::QualifyStoredCoordinator { .. }) {
                native
                    .scope()
                    .ok_or(CpuFailure::InvalidInput)
                    .and_then(|scope| native.check_stored(ctx, scope, &native.input))
            } else {
                native.check(ctx)
            };
            if let Err(error) = checked {
                return Err((work, error));
            }
            if length > ctx.config().raw().limits.internal_command_bytes as usize
                || !matches!(native.scope().map(|scope| scope.role()), Some(Ok(Some(_))))
            {
                return Err((work, CpuFailure::InvalidInput));
            }
            state_limits.as_mut().unwrap().bytes =
                ctx.config().raw().limits.internal_command_bytes as usize;
        }
        let mut key_bytes = 0;
        if let CpuWork::ValidateCoordinator {
            document: CoordinatorDocument::Command { key_range },
            ..
        } = &work
        {
            if key_range.start > key_range.end || key_range.end > single.unwrap().0.capacity() {
                return Err((work, CpuFailure::InvalidInput));
            }
            key_bytes = key_range.end - key_range.start;
            if key_bytes > 32795
                || !matches!(crate::codec::internal_batch_size(key_bytes,length),Ok(n) if n<=ctx.config().raw().limits.internal_command_bytes as usize)
            {
                return Err((work, CpuFailure::InvalidInput));
            }
            state_limits.as_mut().unwrap().bytes =
                ctx.config().raw().limits.internal_command_bytes as usize;
        }
        if matches!(work, CpuWork::Digest { .. }) && shared.step_bytes < 2 {
            return Err((work, CpuFailure::InvalidInput));
        }
        let serial = matches!(work, CpuWork::SerializeU64 { .. });
        let crc = if let CpuWork::FrameChecksum { header, .. } = &work {
            match FrameHeader::decode(header, ctx.config().raw().limits.native_batch_bytes) {
                Ok(parsed) if parsed.payload_length == length as u64 => {
                    crc32c::crc32c_append(crc32c::crc32c(&header[..24]), &header[28..])
                }
                _ => return Err((work, CpuFailure::InvalidInput)),
            }
        } else {
            0
        };
        let input_limit = state_limits.map_or_else(
            || {
                if matches!(work, CpuWork::Digest { .. }) {
                    ctx.config().raw().limits.snapshot_staging_bytes as usize
                } else {
                    shared.max_bytes
                }
            },
            |s| s.bytes,
        );
        if (!matches!(
            work,
            CpuWork::FrameGroup { .. } | CpuWork::Checkpoint { .. } | CpuWork::Roll { .. }
        ) && length > input_limit)
            || (serial && (!length.is_multiple_of(8) || length / 8 > shared.max_records))
        {
            return Err((work, CpuFailure::InvalidInput));
        }
        let mut native_limits = None;
        let native = if let CpuWork::ValidateNative { mode, scope, .. } = &work {
            if *mode != NativeMode::Stored && scope.as_ref().is_some_and(|scope| scope.is_replay())
            {
                return Err((work, CpuFailure::InvalidInput));
            }
            if let Some(scope) = scope
                && let Err(error) = scope.validate(ctx)
            {
                return Err((work, error));
            }
            if shared.step_bytes < 64 || shared.step_records == 0 {
                return Err((work, CpuFailure::InvalidInput));
            }
            let limits = scope.as_ref().map_or(
                NativeLimits {
                    native_bytes: ctx.config().raw().limits.native_batch_bytes as usize,
                    expanded_bytes: shared.max_bytes,
                    records: shared.max_records as u32,
                },
                |scope| scope.limits(),
            );
            native_limits = Some(limits);
            match NativeValidator::new(
                &single.unwrap().0.as_slice()[single.unwrap().1.clone()],
                limits,
                *mode,
            ) {
                Ok(validator) => Some(validator),
                Err(_) => return Err((work, CpuFailure::InvalidInput)),
            }
        } else {
            None
        };
        let header_plan = if let CpuWork::AssignNative {
            validated,
            base_offset,
            leader_epoch,
            ..
        } = &work
        {
            if let Err(error) = validated.check(ctx) {
                return Err((work, error));
            }
            if validated
                .scope()
                .is_some_and(|scope| scope.epoch() != *leader_epoch)
            {
                return Err((work, CpuFailure::InvalidInput));
            }
            if shared.step_bytes < 64
                || length > ctx.config().raw().limits.native_batch_bytes as usize
            {
                return Err((work, CpuFailure::InvalidInput));
            }
            match NativeHeaderMutation::new(
                &single.unwrap().0.as_slice()[single.unwrap().1.clone()],
                validated.summary(),
                *base_offset,
                *leader_epoch,
            ) {
                Ok(plan) => Some(plan),
                Err(_) => return Err((work, CpuFailure::InvalidInput)),
            }
        } else {
            None
        };
        let output_length = if serial {
            length
        } else if document {
            match ValidationScratch::bytes_for(length) {
                Ok(n) => n.max(1),
                Err(_) => return Err((work, CpuFailure::InvalidInput)),
            }
        } else {
            native.as_ref().map_or(0, NativeValidator::workspace_len)
        };
        let output_charge = if output_length != 0 {
            match OwnedBuffer::charge(output_length) {
                Ok(c) => c.bytes,
                Err(_) => return Err((work, CpuFailure::InvalidInput)),
            }
        } else {
            0
        };
        let terminal = ctx.config().raw().limits.terminal_reserve_bytes;
        let execution = match (length as u64)
            .checked_add(terminal)
            .and_then(|n| n.checked_add(size_of::<Job>() as u64))
            .and_then(|n| n.checked_add(key_bytes as u64))
            .and_then(|n| {
                n.checked_add(if document {
                    size_of::<ShapeValidator<'static, 'static>>()
                        .max(size_of::<CommandValidator<'static, 'static>>())
                        as u64
                } else {
                    0
                })
            }) {
            Some(n) => n,
            None => return Err((work, CpuFailure::InvalidInput)),
        };
        let validation_total = match execution.checked_add(output_charge) {
            Some(n) => n,
            None => return Err((work, CpuFailure::InvalidInput)),
        };
        // The group's already charged Native plan/header output remains retained
        // by this job and must also fit the existing per-shard CPU quota.
        let retained_group = match &work {
            CpuWork::FrameGroup { input } => input.retained_charge(),
            CpuWork::Checkpoint { input } => input.retained_charge(),
            CpuWork::Roll { input } => input.retained_charge(),
            _ => 0,
        };
        let total = match validation_total.checked_add(retained_group) {
            Some(n) => n,
            None => return Err((work, CpuFailure::InvalidInput)),
        };
        // A permanently oversized plan is invalid, never retryable pressure.
        let mut pressure = false;
        for (budget, charge) in [
            (
                shared.locals[ctx.shard()].as_ref().expect("local quota"),
                Capacity::new(total, 1),
            ),
            (
                &shared.validation,
                Capacity::new(validation_total, 1 + u64::from(output_length != 0)),
            ),
            (&shared.jobs, Capacity::new(0, 1)),
        ] {
            if let Err(error) = budget.check(charge) {
                if error == ReserveError::Impossible {
                    return Err((work, CpuFailure::InvalidInput));
                }
                pressure = true;
            }
        }
        if pressure {
            return Err((work, CpuFailure::Pressure));
        }
        let credits = match Reservation::try_acquire([
            (
                shared.locals[ctx.shard()]
                    .as_ref()
                    .expect("configured CPU local quota"),
                Capacity::new(total, 1),
            ),
            (&shared.validation, Capacity::new(execution, 1)),
            (&shared.jobs, Capacity::new(0, 1)),
        ]) {
            Ok(c) => c,
            Err(_) => return Err((work, CpuFailure::Pressure)),
        };
        let proof_credit = if native.is_some() {
            match ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(size_of::<AssignedNative>() as u64, 1))
            {
                Ok(credit) => Some(credit),
                Err(_) => return Err((work, CpuFailure::Pressure)),
            }
        } else {
            None
        };
        let output = if output_length != 0 {
            match OwnedBuffer::try_zeroed(&shared.validation, output_length) {
                Ok(buffer) => Some(buffer),
                Err(_) => return Err((work, CpuFailure::Pressure)),
            }
        } else {
            None
        };
        let completion = match LeasedArc::try_new(
            &shared.native,
            Completion {
                state: Mutex::new(CompletionState {
                    value: None,
                    terminal: false,
                    execution_retired: false,
                    result_consumed: false,
                    waker: None,
                    drain_waker: None,
                }),
                owner: ctx.token(),
                credits: Mutex::new(Some(ExecutionCredits {
                    _base: credits,
                    growth_local: None,
                    growth_validation: None,
                })),
            },
        ) {
            Ok(c) => c,
            Err(_) => return Err((work, CpuFailure::Pressure)),
        };
        let reference = match completion.try_clone() {
            Ok(r) => r,
            Err(_) => return Err((work, CpuFailure::Pressure)),
        };
        let digest = if matches!(work, CpuWork::Digest { .. }) {
            Some(PayloadDigest::new(length))
        } else {
            None
        };
        Ok((
            Job {
                state_limits,
                state_result: None,
                coordinator_result: None,
                work: Some(work),
                output,
                completion: ExecutionRetirement(Some(reference)),
                cursor: 0,
                crc,
                digest,
                digests: None,
                native,
                native_result: None,
                native_limits,
                proof_credit,
                native_records: 0,
                header_plan,
                header_result: None,
                group_result: None,
                finished: false,
                yields: 0,
            },
            CpuReceipt {
                completion: Some(completion),
            },
        ))
    }
    /// All dispatch custody is prepared before acceptance. Temporary mutex
    /// contention parks the owned task; it never becomes quota refusal.
    #[allow(clippy::result_large_err)]
    pub fn submit(
        &self,
        ctx: &ShardContext,
        work: CpuWork,
    ) -> Result<CpuReceipt, (CpuWork, CpuFailure)> {
        let result = (|| {
            let (job, receipt) = self.prepare(ctx, work)?;
            if ctx.validate(&ctx.token()).is_err()
                || self
                    .shared
                    .get()
                    .closed
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(job.refuse(CpuFailure::Closed));
            }
            let dispatch = match Self::prepare_dispatch(ctx, &self.shared, &job) {
                Ok(dispatch) => dispatch,
                Err(reason) => return Err(job.refuse(reason)),
            };
            dispatch.publish(job);
            Ok(receipt)
        })();
        if result.is_err() {
            crate::resources::increment(&self.shared.get().refusals);
        }
        result
    }
    /// Typed small-work helper scheduled as an owned runtime task. Every poll does
    /// at most configured bytes/records; dropping its receipt never cancels it.
    #[allow(clippy::result_large_err)]
    pub fn submit_cooperative(
        &self,
        ctx: &ShardContext,
        work: CpuWork,
    ) -> Result<CpuReceipt, (CpuWork, CpuFailure)> {
        let result = self.submit_cooperative_inner(ctx, work);
        if result.is_err() {
            crate::resources::increment(&self.shared.get().refusals);
        }
        result
    }
    #[allow(clippy::result_large_err)]
    fn submit_cooperative_inner(
        &self,
        ctx: &ShardContext,
        work: CpuWork,
    ) -> Result<CpuReceipt, (CpuWork, CpuFailure)> {
        if matches!(
            work,
            CpuWork::ValidateState { .. }
                | CpuWork::ValidateCoordinator { .. }
                | CpuWork::QualifyCoordinator { .. }
                | CpuWork::QualifyStoredCoordinator { .. }
                | CpuWork::FrameGroup { .. }
                | CpuWork::Checkpoint { .. }
                | CpuWork::Roll { .. }
        ) {
            return Err((work, CpuFailure::OffloadRequired));
        }
        let (mut job, receipt) = self.prepare(ctx, work)?;
        let max = size_of::<Cooperative>();
        let permit = match ctx.reserve_task(max) {
            Ok(p) => p,
            Err(_) => {
                job.finished = true;
                return Err((
                    job.work.take().expect("refused cooperative work"),
                    CpuFailure::Pressure,
                ));
            }
        };
        let closed = self
            .shared
            .get()
            .closed
            .load(std::sync::atomic::Ordering::Acquire);
        if closed {
            return Err(job.refuse(CpuFailure::Closed));
        }
        let future = Cooperative {
            job: Some(job),
            bytes: self.shared.get().step_bytes,
            records: self.shared.get().step_records,
        };
        match permit.launch(future) {
            Ok(()) => Ok(receipt),
            Err((_permit, mut future, _)) => {
                let job = future.job.as_mut().expect("unlaunched work");
                job.finished = true;
                Err((
                    job.work.take().expect("unlaunched work"),
                    CpuFailure::Pressure,
                ))
            }
        }
    }
}
struct Cooperative {
    job: Option<Job>,
    bytes: usize,
    records: usize,
}
impl Future for Cooperative {
    type Output = Result<(), WorkerError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (bytes, records) = (self.bytes, self.records);
        if self
            .job
            .as_mut()
            .expect("live cooperative job")
            .step(bytes, records)
        {
            let mut job = self.job.take().expect("live cooperative job");
            job.complete(None, true);
            let completion = job.retire();
            let result = if completion.get().retire_execution() {
                Ok(())
            } else {
                completion.get().owner.report_cpu_notification_failure();
                Err(WorkerError("CPU completion waker panicked".into()))
            };
            Poll::Ready(result)
        } else {
            self.job.as_mut().unwrap().yields += 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}
impl Drop for Cooperative {
    fn drop(&mut self) {
        if let Some(mut job) = self.job.take() {
            job.complete(Some(CpuFailure::WorkerPanicked), true);
            let completion = job.retire();
            if !completion.get().retire_execution() {
                completion.get().owner.report_cpu_notification_failure();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::BrokerConfig,
        runtime::{Foundation, Phase},
        worker_config::{
            CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy, WorkerOptions,
            apply_current_affinity,
        },
    };
    use std::{
        sync::{atomic::Ordering, mpsc},
        time::{Duration, Instant},
    };
    const DEADLINE: Duration = Duration::from_secs(5);
    fn workers() -> crate::worker_config::ValidatedWorkers {
        let config = BrokerConfig::default().validate().unwrap();
        let mode = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
            Ok("native") => DriverMode::Native,
            _ => DriverMode::Polling,
        };
        WorkerOptions {
            driver: mode,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(
            &config,
            CpuEnvironment {
                allowed_cpus: apply_current_affinity(None).unwrap(),
                visible_quotas: vec![],
                quota_discovery: QuotaDiscovery::VisibleHierarchy,
                provenance: "CPU failure fixture".into(),
            },
        )
        .unwrap()
    }
    fn input(ctx: &ShardContext) -> CpuWork {
        let mut input = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 9).unwrap();
        input.as_mut_slice().copy_from_slice(b"123456789");
        CpuWork::Checksum {
            input: input.try_share(ctx.memory().pool(Pool::Ingress)).unwrap(),
            range: 0..9,
        }
    }
    async fn entered(handle: &CpuHandle) -> Result<(), WorkerError> {
        let until = Instant::now() + DEADLINE;
        while !handle.shared.get().diagnostic.0.lock().unwrap().entered {
            if Instant::now() > until {
                return Err(WorkerError("CPU diagnostic entry deadline".into()));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    }
    fn release(handle: &CpuHandle) {
        handle.shared.get().diagnostic.0.lock().unwrap().hold = false;
        handle.shared.get().diagnostic.1.notify_all();
    }
    #[test]
    fn dropped_offload_waiter_remains_in_owner_deadline_drain_until_real_terminal() {
        let (tx, rx) = mpsc::sync_channel(1);
        let mut foundation = Foundation::start(workers(), move |ctx| {
            let tx = tx.clone();
            async move {
                ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
                let receipt = ctx
                    .cpu()
                    .submit(&ctx, input(&ctx))
                    .map_err(|(_, e)| WorkerError(e.to_string()))?;
                entered(ctx.cpu()).await?;
                drop(receipt);
                tx.try_send(ctx.cpu().try_clone().unwrap())
                    .map_err(|_| WorkerError("diagnostic channel".into()))?;
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        let handle = rx.recv_timeout(DEADLINE).unwrap();
        let timed_out = foundation.drain(Duration::ZERO).is_err();
        let held_jobs = foundation
            .counts()
            .budget(Count::ValidationJobs)
            .used()
            .items;
        release(&handle);
        drop(handle);
        let finished = foundation.drain(DEADLINE).unwrap();
        assert!(timed_out);
        assert_eq!(held_jobs, 1);
        assert!(finished.failure.is_none());
        assert_eq!(
            foundation.counts().budget(Count::ValidationJobs).used(),
            Capacity::ZERO
        );
        for pool in [Pool::Ingress, Pool::Native, Pool::Validation] {
            assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
        }
    }
    #[test]
    fn cancelled_native_job_keeps_decompression_scratch_until_real_terminal() {
        let (tx, rx) = mpsc::sync_channel(1);
        let mut foundation = Foundation::start(workers(), move |ctx| {
            let tx = tx.clone();
            async move {
                ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
                let bytes = include_bytes!("../tools/codec-fixtures/vectors/java-lz4.batch");
                let mut input =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).unwrap();
                input.as_mut_slice().copy_from_slice(bytes);
                let input = input.try_share(ctx.memory().pool(Pool::Ingress)).unwrap();
                let receipt = ctx
                    .cpu()
                    .submit(
                        &ctx,
                        CpuWork::ValidateNative {
                            input,
                            range: 0..bytes.len(),
                            mode: NativeMode::Producer,
                            scope: None,
                        },
                    )
                    .map_err(|(_, e)| WorkerError(e.to_string()))?;
                entered(ctx.cpu()).await?;
                drop(receipt);
                tx.try_send(ctx.cpu().try_clone().unwrap())
                    .map_err(|_| WorkerError("diagnostic channel".into()))?;
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        let handle = rx.recv_timeout(DEADLINE).unwrap();
        assert!(foundation.drain(Duration::ZERO).is_err());
        assert!(foundation.memory().pool(Pool::Validation).used().bytes >= 16 * 1024 * 1024);
        assert_eq!(
            foundation
                .counts()
                .budget(Count::ValidationJobs)
                .used()
                .items,
            1
        );
        release(&handle);
        drop(handle);
        let finished = foundation.drain(DEADLINE).unwrap();
        assert!(finished.failure.is_none());
        for pool in Pool::ALL {
            assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
        }
        for count in Count::ALL {
            assert_eq!(foundation.counts().budget(count).used(), Capacity::ZERO);
        }
    }
    #[test]
    fn panicking_active_and_queued_wakers_do_not_interrupt_failure_cleanup() {
        struct PanicWake(std::sync::atomic::AtomicUsize);
        impl std::task::Wake for PanicWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::AcqRel);
                panic!("diagnostic completion notification panic");
            }
        }
        let wakes = Arc::new(PanicWake(std::sync::atomic::AtomicUsize::new(0)));
        let (tx, rx) = mpsc::sync_channel(1);
        let observed = wakes.clone();
        let mut foundation = Foundation::start(workers(), move |ctx| {
            let tx = tx.clone();
            let observed = observed.clone();
            async move {
                ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
                let mut first = ctx
                    .cpu()
                    .submit(&ctx, input(&ctx))
                    .map_err(|(_, e)| WorkerError(e.to_string()))?;
                entered(ctx.cpu()).await?;
                let mut second = ctx
                    .cpu()
                    .submit(&ctx, input(&ctx))
                    .map_err(|(_, e)| WorkerError(e.to_string()))?;
                {
                    let waker = Waker::from(observed.clone());
                    let mut cx = Context::from_waker(&waker);
                    assert!(Pin::new(&mut first).poll(&mut cx).is_pending());
                    assert!(Pin::new(&mut second).poll(&mut cx).is_pending());
                }
                ctx.cpu()
                    .shared
                    .get()
                    .panic_next
                    .store(true, Ordering::Release);
                release(ctx.cpu());
                let until = Instant::now() + DEADLINE;
                loop {
                    let terminal = |receipt: &CpuReceipt| {
                        receipt
                            .completion
                            .as_ref()
                            .unwrap()
                            .get()
                            .state
                            .lock()
                            .unwrap()
                            .terminal
                    };
                    if terminal(&first)
                        && terminal(&second)
                        && observed.0.load(Ordering::Acquire) == 2
                    {
                        break;
                    }
                    if Instant::now() > until {
                        return Err(WorkerError("panic notification cleanup deadline".into()));
                    }
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                let (first, second) = (first.await, second.await);
                assert!(matches!(
                    first.value(),
                    CpuValue::Failed(CpuFailure::WorkerPanicked)
                ));
                assert!(matches!(
                    second.value(),
                    CpuValue::Failed(CpuFailure::WorkerPanicked)
                ));
                assert_eq!(ctx.counts().budget(Count::ValidationJobs).used().items, 2);
                drop(first);
                drop(second);
                tx.try_send(())
                    .map_err(|_| WorkerError("diagnostic channel".into()))?;
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        let done = rx.recv_timeout(DEADLINE);
        let until = Instant::now() + DEADLINE;
        while foundation.phase() == Phase::Ready && Instant::now() < until {
            thread::sleep(Duration::from_millis(1));
        }
        let failed = foundation.phase() == Phase::Failed;
        let drained = foundation.drain(DEADLINE).unwrap();
        done.unwrap();
        assert_eq!(wakes.0.load(Ordering::Acquire), 2);
        assert!(
            failed,
            "failure hook must run after all queued terminal notifications"
        );
        assert!(drained.failure.is_some());
        assert_eq!(
            foundation.counts().budget(Count::ValidationJobs).used(),
            Capacity::ZERO
        );
        for pool in [Pool::Ingress, Pool::Native, Pool::Validation] {
            assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
        }
    }
    #[test]
    fn worker_panic_fails_active_and_queued_receipts_and_closes_broker_admission() {
        let (tx, rx) = mpsc::sync_channel(1);
        let mut foundation = Foundation::start(workers(), move |ctx| {
            let tx = tx.clone();
            async move {
                ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
                let first = ctx
                    .cpu()
                    .submit(&ctx, input(&ctx))
                    .map_err(|(_, e)| WorkerError(e.to_string()))?;
                entered(ctx.cpu()).await?;
                let second = ctx
                    .cpu()
                    .submit(&ctx, input(&ctx))
                    .map_err(|(_, e)| WorkerError(e.to_string()))?;
                assert_eq!(ctx.counts().budget(Count::ValidationJobs).used().items, 2);
                ctx.cpu()
                    .shared
                    .get()
                    .panic_next
                    .store(true, Ordering::Release);
                release(ctx.cpu());
                let (first, second) = (first.await, second.await);
                assert!(matches!(
                    first.value(),
                    CpuValue::Failed(CpuFailure::WorkerPanicked)
                ));
                assert!(matches!(
                    second.value(),
                    CpuValue::Failed(CpuFailure::WorkerPanicked)
                ));
                first
                    .validate(&ctx)
                    .map_err(|e| WorkerError(e.to_string()))?;
                second
                    .validate(&ctx)
                    .map_err(|e| WorkerError(e.to_string()))?;
                assert_eq!(ctx.counts().budget(Count::ValidationJobs).used().items, 2);
                drop(first);
                drop(second);
                tx.try_send(())
                    .map_err(|_| WorkerError("diagnostic channel".into()))?;
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        let done = rx.recv_timeout(DEADLINE);
        let until = Instant::now() + DEADLINE;
        while foundation.phase() == Phase::Ready && Instant::now() < until {
            thread::sleep(Duration::from_millis(1));
        }
        let failed = foundation.phase() == Phase::Failed;
        let drained = foundation.drain(DEADLINE).unwrap();
        done.unwrap();
        assert!(failed);
        assert!(drained.failure.is_some());
        assert!(foundation.token(0).is_none());
        assert_eq!(
            foundation.counts().budget(Count::ValidationJobs).used(),
            Capacity::ZERO
        );
        for pool in [Pool::Ingress, Pool::Native, Pool::Validation] {
            assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
        }
    }
}
