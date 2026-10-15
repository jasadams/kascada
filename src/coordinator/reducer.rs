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
    }
}
