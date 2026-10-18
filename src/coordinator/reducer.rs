//! Deterministic v1 coordinator transitions. Facts are not append authority.
use crate::codec::{
    CodecError,
    coordinator::{CommandRef, CommandType},
    state::{Limits, RecordRef, ValueRef},
};

type Result<T> = std::result::Result<T, CodecError>;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Generation {
    pub issued: i32,
    pub completed: i32,
    pub status: u8,
    pub timeout_ms: i32,
    pub operation: [u8; 16],
    pub broker_time: i64,
}
#[derive(Clone, Copy, Debug)]
pub struct Group<'a> {
    pub generation: Generation,
    pub state: GroupState<'a>,
}
#[derive(Clone, Copy, Debug)]
pub enum GroupState<'a> {
    /// Exact implicit state required by the frozen command registry.
    Initial {
        managed: bool,
        operation: [u8; 16],
        broker_time: i64,
    },
    Record(RecordRef<'a>),
}
impl<'a> GroupState<'a> {
    pub fn revision(self, limits: Limits) -> Result<u64> {
        match self {
            Self::Initial { .. } => Ok(1),
            Self::Record(r) => u64_field(r, 9, limits),
        }
    }
    pub fn managed(self, limits: Limits) -> Result<bool> {
        match self {
            Self::Initial { managed, .. } => Ok(managed),
            Self::Record(r) => bool_field(r, 3, limits),
        }
    }
    pub fn protocol(self, limits: Limits) -> Result<Option<&'a [u8]>> {
        match self {
            Self::Initial { .. } => Ok(None),
            Self::Record(r) => match r.field(4, limits)? {
                ValueRef::NullableString(v) => Ok(v),
                _ => Err(CodecError::Semantics),
            },
        }
    }
    pub fn members(self, limits: Limits) -> Result<u32> {
        match self {
            Self::Initial { .. } => Ok(0),
            Self::Record(r) => match r.field(7, limits)? {
                ValueRef::Array(a) => Ok(a.count),
                _ => Err(CodecError::Semantics),
            },
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fence {
    pub operation: [u8; 16],
    pub broker_time: i64,
    pub version: u64,
    pub delete_revision: u64,
    pub cleanup_complete: bool,
}
#[derive(Clone, Copy, Debug)]
pub struct Before<'a> {
    pub group: Option<Group<'a>>,
    pub offset: Option<RecordRef<'a>>,
    pub fence: Option<Fence>,
}
#[derive(Clone, Copy, Debug)]
pub enum Effect<'a> {
    Group(Group<'a>),
    Offset {
        /// Only created for a genuinely missing group. Existing partners remain
        /// byte-for-byte unchanged, including across a delayed admitted commit.
        initial: Option<Group<'a>>,
        value: RecordRef<'a>,
    },
    Fence(Fence),
}
fn i32_field(r: RecordRef<'_>, id: u16, limits: Limits) -> Result<i32> {
    match r.field(id, limits)? {
        ValueRef::I32(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn i64_field(r: RecordRef<'_>, id: u16, limits: Limits) -> Result<i64> {
    match r.field(id, limits)? {
        ValueRef::I64(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn u64_field(r: RecordRef<'_>, id: u16, limits: Limits) -> Result<u64> {
    match r.field(id, limits)? {
        ValueRef::U64(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn bool_field(r: RecordRef<'_>, id: u16, limits: Limits) -> Result<bool> {
    match r.field(id, limits)? {
        ValueRef::Bool(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn record_field(r: RecordRef<'_>, id: u16, limits: Limits) -> Result<RecordRef<'_>> {
    match r.field(id, limits)? {
        ValueRef::Record(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn initial(command: CommandRef<'_>, managed: bool, issued: i32, timeout_ms: i32) -> Group<'_> {
    Group {
        generation: Generation {
            issued,
            completed: -1,
            status: 1,
            timeout_ms,
            operation: command.operation,
            broker_time: command.broker_time,
        },
        state: GroupState::Initial {
            managed,
            operation: command.operation,
            broker_time: command.broker_time,
        },
    }
}
/// Apply a structurally qualified entry against its exact journal-position
/// projection. The caller must stage the entire command, enforce aggregate
/// bounds and source identity, and publish only after canonical commitment.
/// This function neither mutates authority nor establishes a successful receipt.
pub fn reduce<'a>(
    command: CommandRef<'a>,
    entry: RecordRef<'a>,
    before: Before<'a>,
    limits: Limits,
) -> Result<Effect<'a>> {
    use CommandType as C;
    if entry.kind() != command.command_type.entry_kind() || command.broker_time < 0 {
        return Err(CodecError::Semantics);
    }
    match command.command_type {
        C::IssuedGeneration => {
            let old_issued = before.group.map_or(-1, |g| g.generation.issued);
            let old_completed = before.group.map_or(-1, |g| g.generation.completed);
            let issued = i32_field(entry, 4, limits)?;
            let timeout = i32_field(entry, 5, limits)?;
            if i32_field(entry, 2, limits)? != old_issued
                || i32_field(entry, 3, limits)? != old_completed
                || issued <= old_issued.max(old_completed)
                || issued < 0
                || timeout <= 0
            {
                return Err(CodecError::Semantics);
            }
            let mut after = before
                .group
                .unwrap_or_else(|| initial(command, true, issued, timeout));
            after.generation.issued = issued;
            after.generation.timeout_ms = timeout;
            after.generation.operation = command.operation;
            after.generation.broker_time = command.broker_time;
            Ok(Effect::Group(after))
        }
        C::CompletedAssignment | C::TerminalGroup => {
            let mut after = before.group.ok_or(CodecError::Semantics)?;
            let value = record_field(entry, 3, limits)?;
            let ValueRef::U8(status) = value.field(2, limits)? else {
                return Err(CodecError::Semantics);
            };
            let state = GroupState::Record(value);
            let generation = i32_field(value, 1, limits)?;
            if i32_field(entry, 2, limits)? != after.generation.issued
                || generation != after.generation.issued
                || generation < after.generation.completed
                || Some(state.revision(limits)?) != after.state.revision(limits)?.checked_add(1)
            {
                return Err(CodecError::Semantics);
            }
            if command.command_type == C::TerminalGroup {
                if !matches!(status, 1 | 3)
                    || state.managed(limits)?
                        != (after.state.managed(limits)? || after.generation.issued >= 0)
                    || state.protocol(limits)? != after.state.protocol(limits)?
                {
                    return Err(CodecError::Semantics);
                }
            } else if status != 2 || !state.managed(limits)? {
                return Err(CodecError::Semantics);
            }
            after.generation.completed = generation;
            after.generation.status = status;
            after.generation.operation = command.operation;
            after.generation.broker_time = command.broker_time;
            after.state = state;
            Ok(Effect::Group(after))
        }
        C::OffsetCommitVector | C::OffsetExpiryVector => {
            if before.fence.is_some() {
                return Err(CodecError::Identity);
            }
            let expected = u64_field(entry, 4, limits)?;
            let version = before
                .offset
                .map(|r| u64_field(r, 5, limits))
                .transpose()?
                .unwrap_or(0);
            let value = record_field(
                entry,
                if command.command_type == C::OffsetCommitVector {
                    5
                } else {
                    8
                },
                limits,
            )?;
            if expected != version || expected.checked_add(1) != Some(u64_field(value, 5, limits)?)
            {
                return Err(CodecError::Semantics);
            }
            let admitted = u64_field(entry, 6, limits)?;
            let fresh = if let Some(group) = before.group {
                if admitted > group.state.revision(limits)? {
                    return Err(CodecError::Semantics);
                }
                None
            } else if command.command_type == C::OffsetCommitVector
                && admitted == 0
                && !bool_field(entry, 7, limits)?
                && matches!(entry.field(8, limits)?, ValueRef::NullableString(None))
            {
                Some(initial(command, false, -1, 0))
            } else {
                return Err(CodecError::Semantics);
            };
            if command.command_type == C::OffsetExpiryVector {
                let old = before.offset.ok_or(CodecError::Semantics)?;
                if admitted == 0
                    || !matches!(old.field(1, limits)?, ValueRef::U8(1))
                    || !matches!(old.field(6, limits)?, ValueRef::NullableI64(Some(t)) if t == i64_field(entry, 5, limits)?)
                {
                    return Err(CodecError::Semantics);
                }
            }
            Ok(Effect::Offset {
                initial: fresh,
                value,
            })
        }
        C::TopicIncarnationFence => {
            let expected = u64_field(entry, 3, limits)?;
            let after = Fence {
                operation: command.operation,
                broker_time: command.broker_time,
                version: u64_field(entry, 4, limits)?,
                delete_revision: u64_field(entry, 2, limits)?,
                cleanup_complete: bool_field(entry, 5, limits)?,
            };
            if expected != before.fence.map_or(0, |f| f.version)
                || expected.checked_add(1) != Some(after.version)
                || after.delete_revision == 0
                || before.fence.is_some_and(|old| {
                    old.delete_revision != after.delete_revision
                        || (old.cleanup_complete && !after.cleanup_complete)
                })
            {
                return Err(CodecError::Semantics);
            }
            Ok(Effect::Fence(after))
        }
        C::TransactionTransition | C::TransactionRetire => Err(CodecError::Semantics),
    }
}

/// Borrowed deterministic transaction facts. No live issuance capability is
/// conferred by this decoder/reducer; the canonical owner must enforce that.
#[derive(Clone, Copy, Debug)]
pub struct Transaction<'a>(
    pub RecordRef<'a>,
    pub(crate) Option<crate::codec::state::ArrayRef<'a>>,
);
impl<'a> Transaction<'a> {
    pub(crate) fn record(record: RecordRef<'a>) -> Self {
        Self(record, None)
    }
    pub fn pid(self) -> Result<i64> {
        i64_field(self.0, 1, Limits::default())
    }
    pub fn epoch(self) -> Result<i16> {
        match self.0.field(2, Limits::default())? {
            ValueRef::I16(v) => Ok(v),
            _ => Err(CodecError::Semantics),
        }
    }
    pub fn revision(self) -> Result<u64> {
        u64_field(self.0, 5, Limits::default())
    }
    pub fn cycle(self) -> Result<u64> {
        u64_field(self.0, 6, Limits::default())
    }
    pub fn status(self) -> Result<u8> {
        byte_field(self.0, 7)
    }
    pub fn partitions(self) -> Result<crate::codec::state::ArrayRef<'a>> {
        self.1.map(Ok).unwrap_or_else(|| self.markers())
    }
    /// Per-transition marker state is separate from stable enrollment identity.
    pub fn markers(self) -> Result<crate::codec::state::ArrayRef<'a>> {
        match self.0.field(12, Limits::default())? {
            ValueRef::Array(v) => Ok(v),
            _ => Err(CodecError::Semantics),
        }
    }
}
pub(crate) fn byte_field(r: RecordRef<'_>, id: u16) -> Result<u8> {
    match r.field(id, Limits::default())? {
        ValueRef::U8(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn nullable_time(r: RecordRef<'_>, id: u16) -> Result<Option<i64>> {
    match r.field(id, Limits::default())? {
        ValueRef::NullableI64(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn epoch_field(r: RecordRef<'_>, id: u16) -> Result<i16> {
    match r.field(id, Limits::default())? {
        ValueRef::I16(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn same_fields(a: RecordRef<'_>, b: RecordRef<'_>, ids: &[u16]) -> Result<()> {
    // Fixed typed scalar fields only. Comparing record bytes would accidentally
    // compare operation/time and turn optional unknown fields into authority.
    for id in ids {
        let equal = match (
            a.field(*id, Limits::default())?,
            b.field(*id, Limits::default())?,
        ) {
            (ValueRef::I64(a), ValueRef::I64(b)) => a == b,
            (ValueRef::I32(a), ValueRef::I32(b)) => a == b,
            (ValueRef::I16(a), ValueRef::I16(b)) => a == b,
            (ValueRef::U64(a), ValueRef::U64(b)) => a == b,
            (ValueRef::U8(a), ValueRef::U8(b)) => a == b,
            (ValueRef::Bool(a), ValueRef::Bool(b)) => a == b,
            (ValueRef::Uuid(a), ValueRef::Uuid(b)) => a == b,
            (ValueRef::NullableI64(a), ValueRef::NullableI64(b)) => a == b,
            (ValueRef::NullableI32(a), ValueRef::NullableI32(b)) => a == b,
            _ => false,
        };
        if !equal {
            return Err(CodecError::Semantics);
        }
    }
    Ok(())
}
/// Scalar phase is fixed work. Membership is checked separately, one pair per
/// continuation, so no owner turn hides a full membership scan.
pub fn transaction_transition<'a>(
    command: CommandRef<'a>,
    entry: RecordRef<'a>,
    before: Option<Transaction<'a>>,
) -> Result<Option<Transaction<'a>>> {
    let l = Limits::default();
    let retire = command.command_type == CommandType::TransactionRetire;
    if !retire && command.command_type != CommandType::TransactionTransition {
        return Err(CodecError::Semantics);
    }
    let base = if retire { 2 } else { 3 };
    if u64_field(entry, base, l)? != before.map(|v| v.revision()).transpose()?.unwrap_or(0)
        || i64_field(entry, base + 1, l)? != before.map(|v| v.pid()).transpose()?.unwrap_or(-1)
        || epoch_field(entry, base + 2)? != before.map(|v| v.epoch()).transpose()?.unwrap_or(-1)
        || u64_field(entry, base + 3, l)? != before.map(|v| v.cycle()).transpose()?.unwrap_or(0)
        || before.is_some_and(|v| i64_field(v.0, 15, l).is_ok_and(|t| t > command.broker_time))
    {
        return Err(CodecError::Semantics);
    }
    if retire {
        let old = before.ok_or(CodecError::Semantics)?;
        let time = nullable_time(old.0, 11)?.ok_or(CodecError::Semantics)?;
        if !matches!(old.status()?, 1 | 5 | 6)
            || i64_field(entry, 6, l)? != time
            || command.broker_time < time
        {
            return Err(CodecError::Semantics);
        }
        return Ok(None);
    }
    let after = Transaction::record(record_field(entry, 7, l)?);
    if after.revision()?
        != before
            .map(|v| v.revision())
            .transpose()?
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(CodecError::Overflow)?
    {
        return Err(CodecError::Semantics);
    }
    let action = byte_field(entry, 2)?;
    if action == 1 {
        if after.status()? != 1 {
            return Err(CodecError::Semantics);
        }
        if let Some(old) = before {
            if !matches!(old.status()?, 1 | 5 | 6)
                || after.cycle()? != old.cycle()?
                || !((after.pid()? == old.pid()?
                    && old.epoch()?.checked_add(1) == Some(after.epoch()?))
                    || (old.epoch()? == i16::MAX
                        && after.pid()? > old.pid()?
                        && after.epoch()? == 0))
            {
                return Err(CodecError::Semantics);
            }
            if nullable_time(after.0, 3)?.is_some()
                && (nullable_time(after.0, 3)? != Some(old.pid()?)
                    || !matches!(after.0.field(4,l)?,ValueRef::NullableI32(Some(e)) if e == i32::from(old.epoch()?)))
            {
                return Err(CodecError::Semantics);
            }
        } else if after.epoch()? != 0 || after.cycle()? != 0 || nullable_time(after.0, 3)?.is_some()
        {
            return Err(CodecError::Semantics);
        }
        return Ok(Some(after));
    }
    let old = before.ok_or(CodecError::Semantics)?;
    same_fields(old.0, after.0, &[1, 2, 8, 16])?;
    match action {
        2 => {
            if after.status()? != 2 || !matches!(old.status()?, 1 | 2 | 5 | 6) {
                return Err(CodecError::Semantics);
            }
            if old.status()? == 2 {
                same_fields(old.0, after.0, &[6, 9, 10])?;
                if command.broker_time >= nullable_time(old.0, 10)?.ok_or(CodecError::Semantics)? {
                    return Err(CodecError::Semantics);
                }
            } else if old.cycle()?.checked_add(1) != Some(after.cycle()?)
                || nullable_time(after.0, 9)? != Some(command.broker_time)
            {
                return Err(CodecError::Semantics);
            }
            if after.partitions()?.count
                <= if old.status()? == 2 {
                    old.partitions()?.count
                } else {
                    0
                }
            {
                return Err(CodecError::Semantics);
            }
        }
        3 | 4 => {
            same_fields(old.0, after.0, &[6, 9, 10])?;
            if old.status()? != 2 || after.status()? != action {
                return Err(CodecError::Semantics);
            }
            let deadline = nullable_time(old.0, 10)?.ok_or(CodecError::Semantics)?;
            if (action == 3 && command.broker_time >= deadline)
                || (byte_field(after.0, 13)? == 2 && command.broker_time < deadline)
            {
                return Err(CodecError::Semantics);
            }
        }
        5 | 6 => {
            same_fields(old.0, after.0, &[6, 9, 10, 13])?;
            if !matches!(old.status()?, 3 | 4)
                || after.status()?
                    != if action == 5 {
                        old.status()?
                    } else {
                        old.status()? + 2
                    }
            {
                return Err(CodecError::Semantics);
            }
        }
        _ => return Err(CodecError::Semantics),
    }
    Ok(Some(after))
}

fn partition_at<'a>(
    state: Transaction<'a>,
    cursor: usize,
) -> Result<Option<(RecordRef<'a>, usize)>> {
    let bytes = state.markers()?.record_bytes();
    if cursor == bytes.len() {
        return Ok(None);
    }
    let mut r = crate::codec::Reader::new(bytes.get(cursor..).ok_or(CodecError::Length)?);
    let n = r.u32()? as usize;
    let record = RecordRef::nested(
        crate::codec::state::RecordKind::TransactionPartition,
        r.take(n)?,
    )?;
    Ok(Some((record, cursor + 4 + n)))
}
fn partition_key(r: RecordRef<'_>) -> Result<([u8; 16], [u8; 4])> {
    let ValueRef::Uuid(topic) = r.field(1, Limits::default())? else {
        return Err(CodecError::Semantics);
    };
    Ok((topic, i32_field(r, 2, Limits::default())?.to_le_bytes()))
}
/// Check at most one member pair. Cursors are byte positions into validated,
/// immutable typed arrays; the caller retains their exact source pins.
pub fn transaction_members_step(
    action: u8,
    before: Option<Transaction<'_>>,
    after: Transaction<'_>,
    positions: &mut [usize; 3],
) -> Result<bool> {
    if action == 1 {
        return Ok(true);
    }
    if action == 6 {
        if after.markers()?.count != 0 {
            return Err(CodecError::Semantics);
        }
        let old = before.ok_or(CodecError::Semantics)?;
        return match partition_at(old, positions[0])? {
            None => Ok(true),
            Some((record, next)) => {
                if !bool_field(record, 3, Limits::default())? {
                    return Err(CodecError::Semantics);
                }
                positions[0] = next;
                Ok(false)
            }
        };
    }
    let old = before.filter(|v| action != 2 || v.status().is_ok_and(|s| s == 2));
    let a = old
        .map(|v| partition_at(v, positions[0]))
        .transpose()?
        .flatten();
    let b = partition_at(after, positions[1])?;
    match (a, b) {
        (None, None) if action != 5 || positions[2] > 0 => Ok(true),
        (None, Some((_, next))) if action == 2 => {
            positions[1] = next;
            Ok(false)
        }
        (Some((a, na)), Some((b, nb))) => {
            let order = partition_key(a)?.cmp(&partition_key(b)?);
            if action == 2 && order.is_gt() {
                positions[1] = nb;
                return Ok(false);
            }
            if !order.is_eq() {
                return Err(CodecError::Semantics);
            }
            if action == 5 && !bool_field(a, 3, Limits::default())? {
                // Only incomplete entries may gain immutable receipt coordinates.
                if !bool_field(b, 3, Limits::default())? {
                    same_fields(a, b, &[3, 4, 5, 6, 7, 8])?;
                } else {
                    positions[2] += 1;
                }
            } else {
                same_fields(a, b, &[3, 4, 5, 6, 7, 8])?;
            }
            positions[0] = na;
            positions[1] = nb;
            Ok(false)
        }
        _ => Err(CodecError::Semantics),
    }
}
