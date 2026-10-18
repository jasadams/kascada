//! Typed internal commands/snapshot keys. This is a codec, not a coordinator.
use super::state::{Limits, RecordKind, RecordRef, ShapeValidator, ValueRef};
use super::{CodecError as E, Reader, Result};

pub const COMMAND_BYTES: usize = 1_048_576;
pub const SNAPSHOT_ENTRIES: u32 = 65_536 + 128 + 1_024 + 64;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyRef<'a> {
    GroupGeneration(&'a [u8]),
    GroupState(&'a [u8]),
    Offset {
        group: &'a [u8],
        topic: [u8; 16],
        partition: i32,
    },
    TopicFence([u8; 16]),
    TransactionState(&'a [u8]),
}
fn identity(r: &mut Reader<'_>) -> Result<[u8; 16]> {
    let id = r.take(16)?.try_into().unwrap();
    if id == [0; 16] {
        Err(E::Identity)
    } else {
        Ok(id)
    }
}
fn group<'a>(r: &mut Reader<'a>, limits: Limits) -> Result<&'a [u8]> {
    let n = r.u32()? as usize;
    if n > limits.string_bytes {
        return Err(E::Length);
    }
    r.take(n)
}
impl<'a> KeyRef<'a> {
    /// Constant framing/length work. UTF8 belongs to bounded worker validation.
    pub fn decode(bytes: &'a [u8], limits: Limits) -> Result<Self> {
        let mut r = Reader::new(bytes);
        if r.u16()? != 1 {
            return Err(E::Version);
        }
        let key = match r.u16()? {
            1 => Self::GroupGeneration(group(&mut r, limits)?),
            2 => Self::GroupState(group(&mut r, limits)?),
            3 => Self::Offset {
                group: group(&mut r, limits)?,
                topic: identity(&mut r)?,
                partition: r.i32()?,
            },
            4 => Self::TopicFence(identity(&mut r)?),
            5 => Self::TransactionState(group(&mut r, limits)?),
            _ => return Err(E::Version),
        };
        r.finish()?;
        if matches!(key,Self::Offset{partition,..} if partition<0) {
            return Err(E::Identity);
        }
        Ok(key)
    }
    pub fn group(self) -> Option<&'a [u8]> {
        match self {
            Self::GroupGeneration(g) | Self::GroupState(g) | Self::Offset { group: g, .. } => {
                Some(g)
            }
            Self::TopicFence(_) | Self::TransactionState(_) => None,
        }
    }
    /// Routing may share a bucket; semantic namespaces never share a row.
    pub fn routing_id(self) -> Option<&'a [u8]> {
        match self {
            Self::TransactionState(id) => Some(id),
            _ => self.group(),
        }
    }
    pub fn record_kind(self) -> RecordKind {
        match self {
            Self::GroupGeneration(_) => RecordKind::GroupGeneration,
            Self::GroupState(_) => RecordKind::GroupState,
            Self::Offset { .. } => RecordKind::OffsetValue,
            Self::TopicFence(_) => RecordKind::TopicFence,
            Self::TransactionState(_) => RecordKind::TransactionState,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum CommandType {
    IssuedGeneration = 1,
    CompletedAssignment = 2,
    TerminalGroup = 3,
    OffsetCommitVector = 4,
    OffsetExpiryVector = 5,
    TopicIncarnationFence = 6,
    TransactionTransition = 7,
    TransactionRetire = 8,
}
impl CommandType {
    pub fn entry_kind(self) -> RecordKind {
        match self {
            Self::IssuedGeneration => RecordKind::IssuedGeneration,
            Self::CompletedAssignment => RecordKind::CompletedAssignment,
            Self::TerminalGroup => RecordKind::TerminalGroup,
            Self::OffsetCommitVector => RecordKind::OffsetCommit,
            Self::OffsetExpiryVector => RecordKind::OffsetExpiry,
            Self::TopicIncarnationFence => RecordKind::TopicIncarnationFence,
            Self::TransactionTransition => RecordKind::TransactionTransition,
            Self::TransactionRetire => RecordKind::TransactionRetire,
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct CommandRef<'a> {
    pub command_type: CommandType,
    pub operation: [u8; 16],
    pub broker_time: i64,
    pub entry_count: u32,
    body: &'a [u8],
}
impl<'a> CommandRef<'a> {
    pub fn new(value: &'a [u8], max_bytes: usize) -> Result<Self> {
        if value.len() > max_bytes.min(COMMAND_BYTES) {
            return Err(E::Length);
        }
        let mut r = Reader::new(value);
        if r.u16()? != 1 {
            return Err(E::Version);
        }
        let command_type = match r.u16()? {
            1 => CommandType::IssuedGeneration,
            2 => CommandType::CompletedAssignment,
            3 => CommandType::TerminalGroup,
            4 => CommandType::OffsetCommitVector,
            5 => CommandType::OffsetExpiryVector,
            6 => CommandType::TopicIncarnationFence,
            7 => CommandType::TransactionTransition,
            8 => CommandType::TransactionRetire,
            _ => return Err(E::Version),
        };
        let operation = identity(&mut r)?;
        let broker_time = r.i64()?;
        let entry_count = r.u32()?;
        if entry_count == 0
            || entry_count > 65536
            || u64::from(entry_count) * 8 > r.remaining() as u64
            || (!matches!(
                command_type,
                CommandType::OffsetCommitVector | CommandType::OffsetExpiryVector
            ) && entry_count != 1)
        {
            return Err(E::Length);
        }
        Ok(Self {
            command_type,
            operation,
            broker_time,
            entry_count,
            body: r.take(r.remaining())?,
        })
    }
    pub fn entries(self) -> CommandIter<'a> {
        CommandIter {
            kind: self.command_type.entry_kind(),
            left: self.entry_count,
            reader: Reader::new(self.body),
            failed: false,
        }
    }
    pub fn validate_key(self, key: KeyRef<'a>) -> Result<()> {
        match (self.command_type, key) {
            (CommandType::IssuedGeneration, KeyRef::GroupGeneration(_))
            | (
                CommandType::CompletedAssignment
                | CommandType::TerminalGroup
                | CommandType::OffsetCommitVector
                | CommandType::OffsetExpiryVector,
                KeyRef::GroupState(_),
            )
            | (CommandType::TopicIncarnationFence, KeyRef::TopicFence(_)) => Ok(()),
            (
                CommandType::TransactionTransition | CommandType::TransactionRetire,
                KeyRef::TransactionState(id),
            ) if !id.is_empty() => Ok(()),
            _ => Err(E::Semantics),
        }
    }
}
pub struct CommandIter<'a> {
    kind: RecordKind,
    left: u32,
    reader: Reader<'a>,
    failed: bool,
}
impl<'a> Iterator for CommandIter<'a> {
    type Item = Result<RecordRef<'a>>;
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
        let result = (|| {
            let n = self.reader.u32()? as usize;
            RecordRef::nested(self.kind, self.reader.take(n)?)
        })();
        self.failed = result.is_err();
        Some(result)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SnapshotRef<'a> {
    pub command_offset: i64,
    pub entry_count: u32,
    body: &'a [u8],
}
impl<'a> SnapshotRef<'a> {
    pub fn new(bytes: &'a [u8], limits: Limits) -> Result<Self> {
        if bytes.len() > limits.bytes {
            return Err(E::Length);
        }
        let mut r = Reader::new(bytes);
        if r.u16()? != 1 {
            return Err(E::Version);
        }
        if r.u16()? != 0 {
            return Err(E::Reserved);
        }
        let command_offset = r.i64()?;
        let entry_count = r.u32()?;
        if command_offset < -1
            || entry_count > SNAPSHOT_ENTRIES
            || u64::from(entry_count) * 8 > r.remaining() as u64
        {
            return Err(E::Length);
        }
        Ok(Self {
            command_offset,
            entry_count,
            body: r.take(r.remaining())?,
        })
    }
    pub(crate) fn validate_header(self) -> Result<()> {
        if self.command_offset < -1
            || self.entry_count > SNAPSHOT_ENTRIES
            || u64::from(self.entry_count) * 8 > self.body.len() as u64
        {
            return Err(E::Length);
        }
        Ok(())
    }
    pub fn entries(self, limits: Limits) -> SnapshotIter<'a> {
        SnapshotIter {
            reader: Reader::new(self.body),
            left: self.entry_count,
            previous: None,
            limits,
            failed: false,
        }
    }
    pub fn encoded_len(self) -> usize {
        16 + self.body.len()
    }
    pub fn validator<'s>(
        self,
        limits: Limits,
        scratch: &'s mut [u8],
    ) -> Result<ShapeValidator<'a, 's>> {
        ShapeValidator::snapshot(self, limits, scratch)
    }
}
#[derive(Clone, Copy, Debug)]
pub struct SnapshotEntry<'a> {
    pub encoded_key: &'a [u8],
    pub key: KeyRef<'a>,
    pub value: RecordRef<'a>,
}
pub struct SnapshotIter<'a> {
    reader: Reader<'a>,
    left: u32,
    previous: Option<&'a [u8]>,
    limits: Limits,
    failed: bool,
}
impl<'a> Iterator for SnapshotIter<'a> {
    type Item = Result<SnapshotEntry<'a>>;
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
        let result = (|| {
            let n = self.reader.u32()? as usize;
            let encoded_key = self.reader.take(n)?;
            if self.previous.is_some_and(|p| p >= encoded_key) {
                return Err(E::Order);
            }
            let key = KeyRef::decode(encoded_key, self.limits)?;
            let n = self.reader.u32()? as usize;
            let value = RecordRef::nested(key.record_kind(), self.reader.take(n)?)?;
            self.previous = Some(encoded_key);
            Ok(SnapshotEntry {
                encoded_key,
                key,
                value,
            })
        })();
        self.failed = result.is_err();
        Some(result)
    }
}
#[derive(Clone, Copy)]
struct GroupSummary<'a> {
    group: &'a [u8],
    issued: i32,
    completed: i32,
    status: u8,
    timeout: i32,
    seen: bool,
}
/// Fixed-cap incremental parent frame; children are validated by the same state
/// walker. No recursive full snapshot validation in a shape step.
pub(crate) enum ScanStep<'a> {
    Record(RecordRef<'a>),
    Pending,
    Done,
}
struct Pending<'a> {
    record: RecordRef<'a>,
    key: KeyRef<'a>,
    left: usize,
    right: usize,
    utf8_done: bool,
}
pub(crate) struct SnapshotScan<'a> {
    iter: SnapshotIter<'a>,
    current: Option<KeyRef<'a>>,
    pending: Option<Pending<'a>>,
    groups: [Option<GroupSummary<'a>>; 64],
    group_count: usize,
    offset_count: u32,
    fence_count: u32,
    member_count: u32,
    transaction_count: u32,
    command_offset: i64,
    limits: Limits,
}
fn group_order(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    (a.len() as u32)
        .to_le_bytes()
        .cmp(&(b.len() as u32).to_le_bytes())
        .then_with(|| a.cmp(b))
}
impl<'a> SnapshotScan<'a> {
    pub(crate) fn new(snapshot: SnapshotRef<'a>, limits: Limits) -> Self {
        Self {
            iter: snapshot.entries(limits),
            current: None,
            pending: None,
            groups: [None; 64],
            group_count: 0,
            offset_count: 0,
            fence_count: 0,
            member_count: 0,
            transaction_count: 0,
            command_offset: snapshot.command_offset,
            limits,
        }
    }
    pub(crate) fn step(&mut self) -> Result<ScanStep<'a>> {
        if let Some(mut p) = self.pending.take() {
            if !p.utf8_done {
                if let Some(group) = p.key.routing_id() {
                    std::str::from_utf8(group).map_err(|_| E::Semantics)?;
                }
                p.utf8_done = true;
                self.pending = Some(p);
                return Ok(ScanStep::Pending);
            }
            match p.key {
                KeyRef::TransactionState(id) => {
                    if id.is_empty() {
                        return Err(E::Identity);
                    }
                    self.transaction_count += 1;
                    if self.transaction_count > 64 {
                        return Err(E::Pressure);
                    }
                }
                KeyRef::GroupGeneration(group) => {
                    if self.group_count == 64 {
                        return Err(E::Pressure);
                    }
                    let ValueRef::I32(issued) = p.record.field(1, self.limits)? else {
                        return Err(E::Semantics);
                    };
                    let ValueRef::I32(completed) = p.record.field(2, self.limits)? else {
                        return Err(E::Semantics);
                    };
                    let ValueRef::U8(status) = p.record.field(3, self.limits)? else {
                        return Err(E::Semantics);
                    };
                    let ValueRef::I32(timeout) = p.record.field(4, self.limits)? else {
                        return Err(E::Semantics);
                    };
                    self.groups[self.group_count] = Some(GroupSummary {
                        group,
                        issued,
                        completed,
                        status,
                        timeout,
                        seen: false,
                    });
                    self.group_count += 1;
                }
                KeyRef::GroupState(group) | KeyRef::Offset { group, .. } => {
                    if p.left == p.right {
                        return Err(E::MissingField);
                    }
                    let middle = (p.left + p.right) / 2;
                    let item = self.groups[middle].as_mut().unwrap();
                    match group_order(item.group, group) {
                        std::cmp::Ordering::Less => {
                            p.left = middle + 1;
                            self.pending = Some(p);
                            return Ok(ScanStep::Pending);
                        }
                        std::cmp::Ordering::Greater => {
                            p.right = middle;
                            self.pending = Some(p);
                            return Ok(ScanStep::Pending);
                        }
                        std::cmp::Ordering::Equal => {}
                    }
                    if matches!(p.key, KeyRef::GroupState(_)) {
                        let ValueRef::I32(generation) = p.record.field(1, self.limits)? else {
                            return Err(E::Semantics);
                        };
                        let ValueRef::U8(status) = p.record.field(2, self.limits)? else {
                            return Err(E::Semantics);
                        };
                        let ValueRef::Bool(managed) = p.record.field(3, self.limits)? else {
                            return Err(E::Semantics);
                        };
                        if item.seen
                            || generation != item.completed
                            || status != item.status
                            || item.issued < generation
                            || (!managed && generation >= 0)
                            || (item.timeout == 0
                                && (managed
                                    || item.issued != -1
                                    || generation != -1
                                    || status == 2))
                        {
                            return Err(E::Semantics);
                        }
                        let ValueRef::Array(members) = p.record.field(7, self.limits)? else {
                            return Err(E::Semantics);
                        };
                        self.member_count = self
                            .member_count
                            .checked_add(members.count)
                            .ok_or(E::Overflow)?;
                        if self.member_count > 1024 {
                            return Err(E::Pressure);
                        }
                        item.seen = true;
                    } else {
                        if !item.seen {
                            return Err(E::MissingField);
                        }
                        self.offset_count += 1;
                        if self.offset_count > 65536 {
                            return Err(E::Pressure);
                        }
                    }
                }
                KeyRef::TopicFence(_) => {
                    let ValueRef::I64(command_offset) = p.record.field(9, self.limits)? else {
                        return Err(E::Semantics);
                    };
                    let ValueRef::I64(seal_c) = p.record.field(10, self.limits)? else {
                        return Err(E::Semantics);
                    };
                    if command_offset > self.command_offset
                        || i128::from(seal_c) > i128::from(self.command_offset) + 1
                    {
                        return Err(E::Semantics);
                    }
                    self.fence_count += 1;
                    if self.fence_count > 1024 {
                        return Err(E::Pressure);
                    }
                }
            }
            return Ok(ScanStep::Pending);
        }
        match self.iter.next() {
            Some(entry) => {
                let entry = entry?;
                self.current = Some(entry.key);
                Ok(ScanStep::Record(entry.value))
            }
            None => Ok(ScanStep::Done),
        }
    }
    pub(crate) fn record_done(&mut self, record: RecordRef<'a>) -> Result<()> {
        let key = self.current.take().ok_or(E::Semantics)?;
        self.pending = Some(Pending {
            record,
            key,
            left: 0,
            right: self.group_count,
            utf8_done: false,
        });
        Ok(())
    }
    pub(crate) fn finish(&self) -> Result<()> {
        if self.current.is_some()
            || self.pending.is_some()
            || self.groups.iter().flatten().any(|v| !v.seen)
        {
            Err(E::MissingField)
        } else {
            Ok(())
        }
    }
}

/// Key/entry linkage and assigned values after bounded structural validation.
/// This does not apply a command to authority or check historical live state.
pub fn validate_entry(
    command: CommandRef<'_>,
    key: KeyRef<'_>,
    entry: RecordRef<'_>,
    limits: Limits,
) -> Result<()> {
    command.validate_key(key)?;
    if entry.kind() != command.command_type.entry_kind() {
        return Err(E::Semantics);
    }
    match key {
        KeyRef::GroupGeneration(group)
        | KeyRef::GroupState(group)
        | KeyRef::TransactionState(group) => {
            if !matches!(entry.field(1,limits)?,ValueRef::String(g) if g==group) {
                return Err(E::Identity);
            }
        }
        KeyRef::TopicFence(topic) => {
            if !matches!(entry.field(1,limits)?,ValueRef::Uuid(id) if id==topic) {
                return Err(E::Identity);
            }
        }
        KeyRef::Offset { .. } => return Err(E::Semantics),
    }
    let nested = match command.command_type {
        CommandType::CompletedAssignment | CommandType::TerminalGroup => Some((3, 10, 11)),
        CommandType::OffsetCommitVector => Some((5, 7, 6)),
        CommandType::OffsetExpiryVector => Some((8, 7, 8)),
        CommandType::TransactionTransition => Some((7, 14, 15)),
        _ => None,
    };
    if let Some((field, op, time)) = nested {
        let ValueRef::Record(value) = entry.field(field, limits)? else {
            return Err(E::Semantics);
        };
        if !matches!(value.field(op,limits)?,ValueRef::Uuid(id) if id==command.operation) {
            return Err(E::Identity);
        }
        let matching = match value.field(time, limits)? {
            ValueRef::I64(t) => t == command.broker_time,
            ValueRef::NullableI64(Some(t)) => t == command.broker_time,
            _ => false,
        };
        if !matching {
            return Err(E::Semantics);
        }
        if command.command_type == CommandType::TerminalGroup
            && !matches!(value.field(8,limits)?,ValueRef::NullableI64(Some(t)) if t==command.broker_time)
        {
            return Err(E::Semantics);
        }
    }
    if command.command_type == CommandType::OffsetExpiryVector
        && !matches!(entry.field(7,limits)?,ValueRef::I64(t) if t==command.broker_time)
    {
        return Err(E::Semantics);
    }
    Ok(())
}

/// Validate one command entry at a time on the worker; queue-level application
/// preconditions remain the independent state oracle/recovery engine's job.
pub struct CommandValidator<'a, 's> {
    command: CommandRef<'a>,
    key: KeyRef<'a>,
    iter: CommandIter<'a>,
    current: Option<RecordRef<'a>>,
    shape: Option<ShapeValidator<'a, 's>>,
    workspace: Option<&'s mut [u8]>,
    previous: Option<([u8; 16], [u8; 4])>,
    limits: Limits,
    done: bool,
    failed: bool,
    key_validated: bool,
}
impl<'a, 's> CommandValidator<'a, 's> {
    pub fn new(
        command: CommandRef<'a>,
        key: KeyRef<'a>,
        limits: Limits,
        scratch: &'s mut [u8],
    ) -> Result<Self> {
        if limits.string_bytes > 32767
            || key
                .routing_id()
                .is_some_and(|group| group.len() > limits.string_bytes)
            || command.entry_count == 0
            || command.entry_count > 65536
            || u64::from(command.entry_count) * 8 > command.body.len() as u64
            || (!matches!(
                command.command_type,
                CommandType::OffsetCommitVector | CommandType::OffsetExpiryVector
            ) && command.entry_count != 1)
        {
            return Err(E::Length);
        }
        if command.operation == [0; 16]
            || matches!(key, KeyRef::TopicFence(topic) if topic == [0; 16])
        {
            return Err(E::Identity);
        }
        command.validate_key(key)?;
        if scratch.len() < super::state::ValidationScratch::bytes_for(32 + command.body.len())? {
            return Err(E::Pressure);
        }
        Ok(Self {
            command,
            key,
            iter: command.entries(),
            current: None,
            shape: None,
            workspace: Some(scratch),
            previous: None,
            limits,
            done: false,
            failed: false,
            key_validated: false,
        })
    }
    pub fn step(&mut self, max_items: usize, max_bytes: usize) -> Result<super::state::Progress> {
        if self.failed {
            return Err(E::Semantics);
        }
        if max_items == 0 || max_bytes < 65536 {
            return Err(E::Pressure);
        }
        let result = self.step_inner(max_items, max_bytes);
        self.failed = result.is_err();
        result
    }
    fn step_inner(&mut self, max_items: usize, max_bytes: usize) -> Result<super::state::Progress> {
        if !self.key_validated {
            let bytes = if let Some(group) = self.key.routing_id() {
                std::str::from_utf8(group).map_err(|_| E::Semantics)?;
                group.len()
            } else {
                0
            };
            self.key_validated = true;
            return Ok(super::state::Progress {
                done: false,
                items: 1,
                bytes,
            });
        }
        if let Some(shape) = &mut self.shape {
            let mut progress = shape.step(max_items, max_bytes)?;
            if progress.done {
                let (_, scratch) = self.shape.take().unwrap().finish_with_scratch()?;
                self.workspace = Some(scratch);
            }
            progress.done = false;
            return Ok(progress);
        }
        if let Some(entry) = self.current.take() {
            validate_entry(self.command, self.key, entry, self.limits)?;
            if matches!(
                self.command.command_type,
                CommandType::OffsetCommitVector | CommandType::OffsetExpiryVector
            ) {
                let ValueRef::Uuid(topic) = entry.field(2, self.limits)? else {
                    return Err(E::Semantics);
                };
                let ValueRef::I32(partition) = entry.field(3, self.limits)? else {
                    return Err(E::Semantics);
                };
                let next = (topic, partition.to_le_bytes());
                if self.previous.is_some_and(|p| p >= next) {
                    return Err(E::Order);
                }
                self.previous = Some(next);
            }
            return Ok(super::state::Progress {
                done: false,
                items: 1,
                bytes: 65536,
            });
        }
        if let Some(entry) = self.iter.next() {
            let entry = entry?;
            self.current = Some(entry);
            self.shape = Some(entry.validator(self.limits, self.workspace.take().unwrap())?);
        } else {
            self.done = true;
        }
        Ok(super::state::Progress {
            done: self.done,
            items: 1,
            bytes: 4,
        })
    }
    pub fn finish(self) -> Result<()> {
        if self.done && !self.failed {
            Ok(())
        } else {
            Err(E::MissingField)
        }
    }
}

/// Exact one-record, uncompressed native command envelope. This parser consumes
/// facts only: its caller must first qualify native CRC/record framing against
/// the immutable source and bind the source to its partition/owner capability.
#[derive(Clone, Copy, Debug)]
pub struct NativeCommandRef<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
}
impl<'a> NativeCommandRef<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < 61 || bytes.len() > COMMAND_BYTES {
            return Err(E::Length);
        }
        if bytes[16] != 2
            || i16::from_be_bytes(bytes[21..23].try_into().unwrap()) != 0
            || i32::from_be_bytes(bytes[23..27].try_into().unwrap()) != 0
            || i64::from_be_bytes(bytes[43..51].try_into().unwrap()) != -1
            || i16::from_be_bytes(bytes[51..53].try_into().unwrap()) != -1
            || i32::from_be_bytes(bytes[53..57].try_into().unwrap()) != -1
            || i32::from_be_bytes(bytes[57..61].try_into().unwrap()) != 1
            || i32::from_be_bytes(bytes[8..12].try_into().unwrap()) as i64 + 12
                != bytes.len() as i64
        {
            return Err(E::Semantics);
        }
        let mut cursor = 61;
        let length = native_varint(bytes, &mut cursor, 5)?;
        if length < 0 || usize::try_from(length).ok() != Some(bytes.len() - cursor) {
            return Err(E::Length);
        }
        if bytes.get(cursor) != Some(&0) {
            return Err(E::Reserved);
        }
        cursor += 1;
        if native_varint(bytes, &mut cursor, 10)? != 0 || native_varint(bytes, &mut cursor, 5)? != 0
        {
            return Err(E::Semantics);
        }
        let key = native_bytes(bytes, &mut cursor)?;
        let value = native_bytes(bytes, &mut cursor)?;
        if native_varint(bytes, &mut cursor, 5)? != 0 || cursor != bytes.len() {
            return Err(E::Trailing);
        }
        Ok(Self { key, value })
    }
}
fn native_varint(bytes: &[u8], cursor: &mut usize, max: usize) -> Result<i64> {
    let mut value = 0u64;
    for index in 0..max {
        let byte = *bytes.get(*cursor).ok_or(E::Length)?;
        *cursor += 1;
        if index == 9 && byte > 1 {
            return Err(E::Overflow);
        }
        value |= u64::from(byte & 127) << (index * 7);
        if byte & 128 == 0 {
            // Reject noncanonical encodings; all produced command envelopes use
            // the minimum representation, independently of the general codec.
            if index != 0 && byte == 0 {
                return Err(E::Semantics);
            }
            return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
        }
    }
    Err(E::Overflow)
}
fn native_bytes<'a>(bytes: &'a [u8], cursor: &mut usize) -> Result<&'a [u8]> {
    let length = native_varint(bytes, cursor, 5)?;
    let length = usize::try_from(length).map_err(|_| E::Length)?;
    let end = cursor.checked_add(length).ok_or(E::Overflow)?;
    let value = bytes.get(*cursor..end).ok_or(E::Length)?;
    *cursor = end;
    Ok(value)
}

/// Constant-work envelope plan. Caller-owned output is filled in <=64KiB
/// chunks; CRC calculation belongs to the existing CPU checksum worker.
#[derive(Clone, Copy, Debug)]
pub struct NativeCommandPlan {
    prefix: [u8; 96],
    prefix_len: usize,
    key_len: usize,
    value_len: usize,
    key_length: [u8; 5],
    key_length_len: usize,
    value_length: [u8; 5],
    value_length_len: usize,
    length: usize,
}
fn put_varint(value: usize, output: &mut [u8]) -> Result<usize> {
    let mut value = u64::try_from(value)
        .map_err(|_| E::Overflow)?
        .checked_mul(2)
        .ok_or(E::Overflow)?;
    for (index, byte) in output.iter_mut().enumerate() {
        *byte = (value & 127) as u8;
        value >>= 7;
        if value == 0 {
            return Ok(index + 1);
        }
        *byte |= 128;
    }
    Err(E::Overflow)
}
impl NativeCommandPlan {
    pub fn new(key_len: usize, value_len: usize, broker_time: i64, limit: usize) -> Result<Self> {
        if broker_time < 0 || key_len == 0 || value_len == 0 {
            return Err(E::Semantics);
        }
        let mut plan = Self {
            prefix: [0; 96],
            prefix_len: 0,
            key_len,
            value_len,
            key_length: [0; 5],
            key_length_len: 0,
            value_length: [0; 5],
            value_length_len: 0,
            length: 0,
        };
        plan.key_length_len = put_varint(key_len, &mut plan.key_length)?;
        plan.value_length_len = put_varint(value_len, &mut plan.value_length)?;
        let record_len = 4usize
            .checked_add(plan.key_length_len)
            .and_then(|n| n.checked_add(key_len))
            .and_then(|n| n.checked_add(plan.value_length_len))
            .and_then(|n| n.checked_add(value_len))
            .ok_or(E::Overflow)?;
        let record_length_len = put_varint(record_len, &mut plan.prefix[61..66])?;
        plan.prefix_len = 61 + record_length_len + 3; // attributes, timestamp delta, offset delta
        plan.length = 61 + record_length_len + record_len;
        if plan.length > limit.min(COMMAND_BYTES) || plan.length > i32::MAX as usize {
            return Err(E::Length);
        }
        plan.prefix[8..12].copy_from_slice(&((plan.length - 12) as i32).to_be_bytes());
        plan.prefix[12..16].copy_from_slice(&(-1i32).to_be_bytes());
        plan.prefix[16] = 2;
        plan.prefix[27..35].copy_from_slice(&broker_time.to_be_bytes());
        plan.prefix[35..43].copy_from_slice(&broker_time.to_be_bytes());
        plan.prefix[43..51].copy_from_slice(&(-1i64).to_be_bytes());
        plan.prefix[51..53].copy_from_slice(&(-1i16).to_be_bytes());
        plan.prefix[53..57].copy_from_slice(&(-1i32).to_be_bytes());
        plan.prefix[57..61].copy_from_slice(&1i32.to_be_bytes());
        Ok(plan)
    }
    pub fn encoded_len(self) -> usize {
        self.length
    }
    pub fn copy_step(
        self,
        key: &[u8],
        value: &[u8],
        output: &mut [u8],
        cursor: &mut usize,
    ) -> Result<bool> {
        if key.len() != self.key_len
            || value.len() != self.value_len
            || output.len() != self.length
            || *cursor > self.length
        {
            return Err(E::Length);
        }
        let zero = [0u8];
        let segments: [&[u8]; 6] = [
            &self.prefix[..self.prefix_len],
            &self.key_length[..self.key_length_len],
            key,
            &self.value_length[..self.value_length_len],
            value,
            &zero,
        ];
        let end = (*cursor + 65536).min(self.length);
        let mut start = 0;
        for segment in segments {
            let segment_end = start + segment.len();
            let from = (*cursor).max(start);
            let to = end.min(segment_end);
            if from < to {
                output[from..to].copy_from_slice(&segment[from - start..to - start]);
            }
            start = segment_end;
        }
        *cursor = end;
        Ok(end == self.length)
    }
}
