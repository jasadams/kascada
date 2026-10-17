//! Source-preserving, speculative group images. No synchronization authority.
use super::*;
use crate::codec::envelope::{CommitSeal, FrameKind, PartitionCommand};
use crate::storage::AdmissionScope;
use sha2::{Digest, Sha256};

pub const MAX_FRAMES: usize = 32;
pub const MAX_PIECES: usize = 65;
pub const MAX_HEADER_BYTES: usize = 3080;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameGroupContext {
    pub group_sequence: u64,
    pub previous_seal_end: u64,
    pub first_frame_ordinal: u64,
    pub previous_c: i64,
    pub next_c: i64,
    pub leader_epoch: i32,
}
// The fixed plan charges every discriminated entry, including unused capacity.
#[allow(clippy::large_enum_variant)]
pub(crate) enum FrameInput {
    Native {
        validated: ValidatedNative,
        base_offset: i64,
        companion_effect: Option<u8>,
    },
    Command {
        command: PartitionCommand,
        effect_index: Option<u8>,
    },
}
#[derive(Clone, Copy)]
enum Piece {
    Header { start: usize, len: usize },
    Source { frame: usize },
}
struct Plan {
    scope: AdmissionScope,
    context: FrameGroupContext,
    frames: [Option<FrameInput>; MAX_FRAMES],
    pieces: [Option<Piece>; MAX_PIECES],
    starts: [usize; MAX_FRAMES],
    counts: [usize; MAX_FRAMES],
    piece_starts: [usize; MAX_FRAMES],
    headers: OwnedBuffer,
    frame_count: usize,
    piece_count: usize,
    header_end: usize,
    image_len: usize,
    source_bytes: usize,
    worker: Worker,
}
/// Only the canonical driver can construct this complete typed CPU plan.
pub struct FrameGroupInput {
    plan: Box<Plan>,
    _credit: Lease,
}
/// An immutable speculative image, retaining every original validation source.
pub struct FramedGroup {
    input: FrameGroupInput,
}
impl FramedGroup {
    pub fn piece_count(&self) -> usize {
        self.input.plan.piece_count
    }
    pub fn piece(&self, index: usize) -> Option<&[u8]> {
        self.input.plan.piece(index)
    }
    pub fn context(&self) -> FrameGroupContext {
        self.input.plan.context
    }
    pub fn image_len(&self) -> usize {
        self.input.plan.image_len
    }
    pub fn seal_end(&self) -> u64 {
        self.context().previous_seal_end + self.image_len() as u64
    }
    pub fn rolling_crc(&self) -> u32 {
        self.input.plan.worker.rolling
    }
    pub fn sha256(&self) -> [u8; 32] {
        self.input.plan.worker.hash.expect("finished group hash")
    }
    pub(crate) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.input.check_accepted(ctx)
    }
    pub(crate) fn matches_scope(&self, scope: &AdmissionScope) -> bool {
        self.input.plan.scope.same(scope)
    }
    /// Assigned immutable native header from the exact completed frame. Command
    /// frames and out-of-range indices have no native header authority.
    #[cfg(test)]
    pub(crate) fn replace_native_source_fixture(
        &mut self,
        frame: usize,
        new: ValidatedNative,
    ) -> ValidatedNative {
        let Some(FrameInput::Native { validated, .. }) = self
            .input
            .plan
            .frames
            .get_mut(frame)
            .and_then(Option::as_mut)
        else {
            panic!("native frame")
        };
        assert_eq!(validated.source().len(), new.source().len());
        std::mem::replace(validated, new)
    }
    pub(crate) fn native_source(&self, frame_index: usize) -> Option<&ValidatedNative> {
        match self.input.plan.frames.get(frame_index)?.as_ref()? {
            FrameInput::Native { validated, .. } => Some(validated),
            _ => None,
        }
    }
    pub(crate) fn native_header(&self, frame_index: usize) -> Option<&[u8; 61]> {
        let plan = &self.input.plan;
        if !matches!(
            plan.frames.get(frame_index)?.as_ref()?,
            FrameInput::Native { .. }
        ) {
            return None;
        }
        let start = plan.starts[frame_index];
        plan.headers
            .as_slice()
            .get(start.checked_add(32)?..start.checked_add(93)?)?
            .try_into()
            .ok()
    }
}
impl Plan {
    fn piece(&self, index: usize) -> Option<&[u8]> {
        match self.pieces.get(index)?.as_ref()? {
            Piece::Header { start, len } => Some(&self.headers.as_slice()[*start..*start + *len]),
            Piece::Source { frame } => match self.frames[*frame].as_ref()? {
                FrameInput::Native { validated, .. } => Some(&validated.source()[61..]),
                _ => unreachable!(),
            },
        }
    }
}
impl FrameGroupInput {
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare(
        ctx: &ShardContext,
        scope: AdmissionScope,
        context: FrameGroupContext,
        frames: [Option<FrameInput>; MAX_FRAMES],
    ) -> Result<Self, ([Option<FrameInput>; MAX_FRAMES], AdmissionScope, CpuFailure)> {
        let shape = inspect(
            ctx,
            &scope,
            context,
            &frames.each_ref().map(Option::as_ref),
            false,
        );
        let (frame_count, source_bytes, image_len) = match shape {
            Ok(x) => x,
            Err(e) => return Err((frames, scope, e)),
        };
        Self::allocate(
            ctx,
            scope,
            context,
            frames,
            (frame_count, source_bytes, image_len),
            0,
        )
    }
    #[allow(clippy::result_large_err)]
    fn allocate(
        ctx: &ShardContext,
        scope: AdmissionScope,
        context: FrameGroupContext,
        frames: [Option<FrameInput>; MAX_FRAMES],
        shape: (usize, usize, usize),
        extra: usize,
    ) -> Result<Self, ([Option<FrameInput>; MAX_FRAMES], AdmissionScope, CpuFailure)> {
        let (frame_count, source_bytes, image_len) = shape;
        let credit = match ctx.memory().pool(Pool::Native).try_reserve(Capacity::new(
            (size_of::<Plan>() + size_of::<Self>() + size_of::<FramedGroup>() + extra) as u64,
            1,
        )) {
            Ok(x) => x,
            Err(e) => {
                return Err((
                    frames,
                    scope,
                    if e == ReserveError::Impossible {
                        CpuFailure::InvalidInput
                    } else {
                        CpuFailure::Pressure
                    },
                ));
            }
        };
        let headers =
            match OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Validation), MAX_HEADER_BYTES) {
                Ok(x) => x,
                Err(
                    crate::buffer::BufferError::Reservation(ReserveError::Impossible)
                    | crate::buffer::BufferError::InvalidLayout,
                ) => return Err((frames, scope, CpuFailure::InvalidInput)),
                Err(_) => return Err((frames, scope, CpuFailure::Pressure)),
            };
        Ok(Self {
            plan: Box::new(Plan {
                scope,
                context,
                frames,
                pieces: [None; MAX_PIECES],
                starts: [0; MAX_FRAMES],
                counts: [0; MAX_FRAMES],
                piece_starts: [0; MAX_FRAMES],
                headers,
                frame_count,
                piece_count: 0,
                header_end: 0,
                image_len,
                source_bytes,
                worker: Worker::new(),
            }),
            _credit: credit,
        })
    }
    fn empty(
        ctx: &ShardContext,
        scope: AdmissionScope,
        context: FrameGroupContext,
    ) -> Result<Self, (AdmissionScope, CpuFailure)> {
        if let Err(e) = scope.validate(ctx) {
            return Err((scope, e));
        }
        if !valid_empty_context(&scope, context) {
            return Err((scope, CpuFailure::InvalidInput));
        }
        Self::allocate(
            ctx,
            scope,
            context,
            std::array::from_fn(|_| None),
            (0, 0, 104),
            size_of::<FramingPermit>() + size_of::<FramingMembership<'static>>(),
        )
        .map_err(|(_, scope, e)| (scope, e))
    }
    pub(super) fn check_empty(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        self.plan.scope.validate(ctx)?;
        if self.plan.frame_count != 0
            || self.plan.frames.iter().any(Option::is_some)
            || !valid_empty_context(&self.plan.scope, self.plan.context)
        {
            return Err(CpuFailure::InvalidInput);
        }
        Ok(())
    }
    pub(super) fn check(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        inspect(
            ctx,
            &self.plan.scope,
            self.plan.context,
            &self.plan.frames.each_ref().map(Option::as_ref),
            false,
        )
        .map(|_| ())
    }
    pub(super) fn check_accepted(&self, ctx: &ShardContext) -> Result<(), CpuFailure> {
        inspect(
            ctx,
            &self.plan.scope,
            self.plan.context,
            &self.plan.frames.each_ref().map(Option::as_ref),
            true,
        )
        .map(|_| ())
    }
    pub(super) fn retained_charge(&self) -> u64 {
        self._credit.charge().bytes
            + OwnedBuffer::charge(MAX_HEADER_BYTES)
                .expect("fixed bounded header layout")
                .bytes
    }
    pub(super) fn source_bytes(&self) -> usize {
        self.plan.source_bytes
    }
    pub(super) fn step(
        &mut self,
        bytes: usize,
        cells: usize,
    ) -> (usize, usize, Option<Result<(), CpuFailure>>) {
        // Move only the small cursor/state object; all retained payloads stay in place.
        let mut worker = std::mem::replace(&mut self.plan.worker, Worker::new());
        let result = worker.step(&mut self.plan, bytes.min(65536), cells.min(128));
        #[cfg(test)]
        {
            worker.max_turn_bytes = worker.max_turn_bytes.max(result.0);
            worker.max_turn_cells = worker.max_turn_cells.max(result.1);
            worker.turns += 1;
        }
        self.plan.worker = worker;
        result
    }
    pub(super) fn finish(self) -> FramedGroup {
        FramedGroup { input: self }
    }
}
fn valid_empty_context(scope: &AdmissionScope, c: FrameGroupContext) -> bool {
    c.leader_epoch == scope.epoch()
        && c.group_sequence > 0
        && c.previous_seal_end >= 160
        && c.previous_c >= 0
        && c.next_c == c.previous_c
        && c.first_frame_ordinal < u64::MAX
        && c.previous_seal_end.checked_add(160).is_some()
}
fn inspect(
    ctx: &ShardContext,
    scope: &AdmissionScope,
    c: FrameGroupContext,
    frames: &[Option<&FrameInput>; MAX_FRAMES],
    accepted: bool,
) -> Result<(usize, usize, usize), CpuFailure> {
    if accepted {
        scope.validate_accepted(ctx)?;
    } else {
        scope.validate(ctx)?;
    }
    if c.leader_epoch != scope.epoch()
        || c.group_sequence == 0
        || c.previous_seal_end < 160
        || c.previous_c < 0
        || c.next_c < c.previous_c
    {
        return Err(CpuFailure::InvalidInput);
    }
    let mut count = 0;
    let mut source = 0usize;
    let mut image = 104usize;
    let mut next = c.previous_c;
    let mut ended = false;
    let mut effects = 0u32;
    for (i, frame) in frames.iter().enumerate() {
        let Some(frame) = frame else {
            ended = true;
            continue;
        };
        if ended {
            return Err(CpuFailure::InvalidInput);
        }
        count += 1;
        let length = match frame {
            FrameInput::Native {
                validated,
                base_offset,
                companion_effect,
            } => {
                validated.check_binding(ctx, accepted)?;
                if !validated.scope().is_some_and(|s| s.same(scope)) || *base_offset != next {
                    return Err(CpuFailure::InvalidInput);
                }
                let last = base_offset
                    .checked_add(validated.summary().records() as i64 - 1)
                    .ok_or(CpuFailure::InvalidInput)?;
                next = last.checked_add(1).ok_or(CpuFailure::InvalidInput)?;
                if validated.summary().producer_id() >= 0 {
                    match frames.get(i + 1).and_then(Option::as_ref) {
                        Some(FrameInput::Command {
                            command:
                                PartitionCommand::ProducerActivity {
                                    producer_id,
                                    epoch,
                                    batch_base_offset,
                                    batch_last_offset,
                                    ..
                                },
                            effect_index,
                        }) if *producer_id == validated.summary().producer_id()
                            && *epoch == validated.summary().producer_epoch()
                            && *batch_base_offset == *base_offset
                            && *batch_last_offset == last
                            && companion_effect.is_some()
                            && companion_effect == effect_index => {}
                        _ => return Err(CpuFailure::InvalidInput),
                    }
                } else if companion_effect.is_some() {
                    return Err(CpuFailure::InvalidInput);
                }
                source = source
                    .checked_add(validated.source().len())
                    .ok_or(CpuFailure::InvalidInput)?;
                validated.source().len()
            }
            FrameInput::Command {
                command,
                effect_index,
            } => {
                command.validate().map_err(|_| CpuFailure::InvalidInput)?;
                match (command, effect_index) {
                    (PartitionCommand::EpochStart { .. }, None) => (),
                    (
                        PartitionCommand::ProducerActivity { .. }
                        | PartitionCommand::ProducerExpire { .. },
                        Some(index),
                    ) if *index < 32 => {
                        let bit = 1u32 << *index;
                        if effects & bit != 0 {
                            return Err(CpuFailure::InvalidInput);
                        }
                        effects |= bit;
                    }
                    _ => return Err(CpuFailure::InvalidInput),
                }
                match command {
                    PartitionCommand::ProducerActivity {
                        assigned_broker_time_ms,
                        ..
                    } => {
                        if *assigned_broker_time_ms < 0
                            || effect_index.is_none()
                            || i == 0
                            || !matches!(
                                frames[i - 1],
                                Some(FrameInput::Native {
                                    companion_effect: Some(_),
                                    ..
                                })
                            )
                        {
                            return Err(CpuFailure::InvalidInput);
                        }
                    }
                    PartitionCommand::EpochStart {
                        leader_epoch,
                        start_offset,
                        ..
                    } => {
                        if *leader_epoch != c.leader_epoch
                            || *start_offset != next
                            || count != 1
                            || frames.iter().skip(i + 1).any(Option::is_some)
                        {
                            return Err(CpuFailure::InvalidInput);
                        }
                    }
                    PartitionCommand::ProducerExpire {
                        expiration_broker_time_ms,
                        ..
                    } if *expiration_broker_time_ms < 0 => return Err(CpuFailure::InvalidInput),
                    _ => (),
                }
                command.encoded_len()
            }
        };
        image = image
            .checked_add(32)
            .and_then(|n| n.checked_add(length))
            .ok_or(CpuFailure::InvalidInput)?;
    }
    if count == 0
        || next != c.next_c
        || c.first_frame_ordinal
            .checked_add(count as u64)
            .and_then(|ordinal| ordinal.checked_add(1))
            .is_none()
        || c.previous_seal_end.checked_add(image as u64).is_none()
    {
        return Err(CpuFailure::InvalidInput);
    }
    Ok((count, source, image))
}
#[derive(Clone, Copy)]
enum Phase {
    Encode,
    Assign,
    AssignedHeader,
    FrameCrc,
    Rolling,
    Seal,
    SealCrc,
    Hash,
    Done,
}
struct Worker {
    phase: Phase,
    frame: usize,
    piece: usize,
    cursor: usize,
    crc: u32,
    rolling: u32,
    assignment: Option<NativeHeaderMutation>,
    assigned_header: Option<[u8; 61]>,
    sha: Sha256,
    hash: Option<[u8; 32]>,
    #[cfg(test)]
    max_turn_bytes: usize,
    #[cfg(test)]
    max_turn_cells: usize,
    #[cfg(test)]
    turns: usize,
}
impl Worker {
    fn new() -> Self {
        Self {
            phase: Phase::Encode,
            frame: 0,
            piece: 0,
            cursor: 0,
            crc: 0,
            rolling: 0,
            assignment: None,
            assigned_header: None,
            sha: Sha256::new(),
            hash: None,
            #[cfg(test)]
            max_turn_bytes: 0,
            #[cfg(test)]
            max_turn_cells: 0,
            #[cfg(test)]
            turns: 0,
        }
    }
    fn step(
        &mut self,
        p: &mut Plan,
        mut bytes: usize,
        mut cells: usize,
    ) -> (usize, usize, Option<Result<(), CpuFailure>>) {
        let original = (bytes, cells);
        let result = (|| {
            while bytes > 0 && cells >= 32 {
                cells -= 32;
                match self.phase {
                    Phase::Encode => {
                        if bytes < 256 {
                            break;
                        }
                        bytes -= 256;
                        let start = p.header_end;
                        p.starts[self.frame] = start;
                        p.piece_starts[self.frame] = p.piece_count;
                        let (kind, length, combined) = match p.frames[self.frame].as_ref().unwrap()
                        {
                            FrameInput::Native {
                                validated,
                                base_offset,
                                ..
                            } => {
                                self.assignment = Some(
                                    NativeHeaderMutation::new(
                                        validated.source(),
                                        validated.summary(),
                                        *base_offset,
                                        p.context.leader_epoch,
                                    )
                                    .map_err(|_| CpuFailure::InvalidInput)?,
                                );
                                (FrameKind::Native, validated.source().len(), 93)
                            }
                            FrameInput::Command { command, .. } => {
                                command
                                    .encode(
                                        &mut p.headers.as_mut_slice()
                                            [start + 32..start + 32 + command.encoded_len()],
                                    )
                                    .map_err(|_| CpuFailure::InvalidInput)?;
                                (
                                    FrameKind::PartitionCommand,
                                    command.encoded_len(),
                                    32 + command.encoded_len(),
                                )
                            }
                        };
                        let header = FrameHeader {
                            kind,
                            payload_length: length as u64,
                            ordinal: p.context.first_frame_ordinal + self.frame as u64,
                            checksum: 0,
                        };
                        header
                            .encode(
                                (&mut p.headers.as_mut_slice()[start..start + 32])
                                    .try_into()
                                    .unwrap(),
                                u64::MAX,
                            )
                            .map_err(|_| CpuFailure::InvalidInput)?;
                        p.pieces[p.piece_count] = Some(Piece::Header {
                            start,
                            len: combined,
                        });
                        p.piece_count += 1;
                        p.counts[self.frame] = 1;
                        if kind == FrameKind::Native {
                            p.pieces[p.piece_count] = Some(Piece::Source { frame: self.frame });
                            p.piece_count += 1;
                            p.counts[self.frame] = 2;
                        }
                        p.header_end += combined;
                        self.cursor = 0;
                        self.piece = p.piece_count - p.counts[self.frame];
                        self.crc = 0;
                        self.phase = if self.assignment.is_some() {
                            Phase::Assign
                        } else {
                            Phase::FrameCrc
                        };
                    }
                    Phase::Assign => {
                        if bytes < 192 {
                            break;
                        }
                        let FrameInput::Native { validated, .. } =
                            p.frames[self.frame].as_ref().unwrap()
                        else {
                            unreachable!()
                        };
                        // Reserve the complete quantum before visiting bytes: even
                        // a failing original-CRC check has consumed both passes.
                        let quantum = bytes - 128;
                        bytes = 0;
                        let progress = self
                            .assignment
                            .as_mut()
                            .unwrap()
                            .step(validated.source(), quantum)
                            .map_err(|_| CpuFailure::InvalidInput)?;
                        bytes = quantum - progress.bytes;
                        if let Some(header) = progress.header {
                            self.assigned_header = Some(header);
                            self.assignment = None;
                            self.phase = Phase::AssignedHeader;
                        } else {
                            break;
                        }
                    }
                    Phase::AssignedHeader => {
                        if bytes < 61 {
                            break;
                        }
                        bytes -= 61;
                        p.headers.as_mut_slice()
                            [p.starts[self.frame] + 32..p.starts[self.frame] + 93]
                            .copy_from_slice(&self.assigned_header.take().unwrap());
                        self.phase = Phase::FrameCrc;
                    }
                    Phase::FrameCrc | Phase::SealCrc => {
                        let seal = matches!(self.phase, Phase::SealCrc);
                        let first = if seal {
                            p.piece_count - 1
                        } else {
                            p.piece_starts[self.frame]
                        };
                        let end = if seal {
                            p.piece_count
                        } else {
                            first + p.counts[self.frame]
                        };
                        if self.piece == end {
                            if bytes < 4 {
                                break;
                            }
                            bytes -= 4;
                            let start = if seal {
                                p.header_end - 104
                            } else {
                                p.starts[self.frame]
                            };
                            p.headers.as_mut_slice()[start + 24..start + 28]
                                .copy_from_slice(&self.crc.to_le_bytes());
                            self.cursor = 0;
                            self.piece = first;
                            self.phase = if seal {
                                self.piece = 0;
                                Phase::Hash
                            } else {
                                Phase::Rolling
                            };
                            continue;
                        }
                        let slice = p.piece(self.piece).unwrap();
                        if self.piece == first && self.cursor == 24 {
                            self.cursor = 28;
                            continue;
                        }
                        let end = if self.piece == first && self.cursor < 24 {
                            24
                        } else {
                            slice.len()
                        };
                        let n = bytes.min(end - self.cursor);
                        self.crc =
                            crc32c::crc32c_append(self.crc, &slice[self.cursor..self.cursor + n]);
                        bytes -= n;
                        self.cursor += n;
                        if self.cursor == slice.len() {
                            self.piece += 1;
                            self.cursor = 0;
                        }
                    }
                    Phase::Rolling => {
                        let end = p.piece_starts[self.frame] + p.counts[self.frame];
                        if self.piece == end {
                            self.frame += 1;
                            self.cursor = 0;
                            self.phase = if self.frame == p.frame_count {
                                Phase::Seal
                            } else {
                                Phase::Encode
                            };
                            continue;
                        }
                        let slice = p.piece(self.piece).unwrap();
                        let n = bytes.min(slice.len() - self.cursor);
                        self.rolling = crc32c::crc32c_append(
                            self.rolling,
                            &slice[self.cursor..self.cursor + n],
                        );
                        bytes -= n;
                        self.cursor += n;
                        if self.cursor == slice.len() {
                            self.piece += 1;
                            self.cursor = 0;
                        }
                    }
                    Phase::Seal => {
                        if bytes < 208 {
                            break;
                        }
                        bytes -= 208;
                        let c = p.context;
                        let start = p.header_end;
                        CommitSeal {
                            group_sequence: c.group_sequence,
                            previous_seal_end: c.previous_seal_end,
                            first_frame_ordinal: c.first_frame_ordinal,
                            data_frame_count: p.frame_count as u32,
                            previous_c: c.previous_c,
                            next_c: c.next_c,
                            seal_end: c.previous_seal_end + p.image_len as u64,
                            leader_epoch: c.leader_epoch,
                            rolling_group_crc: self.rolling,
                        }
                        .encode(
                            (&mut p.headers.as_mut_slice()[start + 32..start + 104])
                                .try_into()
                                .unwrap(),
                        )
                        .map_err(|_| CpuFailure::InvalidInput)?;
                        FrameHeader {
                            kind: FrameKind::CommitSeal,
                            payload_length: 72,
                            ordinal: c.first_frame_ordinal + p.frame_count as u64,
                            checksum: 0,
                        }
                        .encode(
                            (&mut p.headers.as_mut_slice()[start..start + 32])
                                .try_into()
                                .unwrap(),
                            u64::MAX,
                        )
                        .map_err(|_| CpuFailure::InvalidInput)?;
                        p.pieces[p.piece_count] = Some(Piece::Header { start, len: 104 });
                        p.piece_count += 1;
                        p.header_end += 104;
                        self.crc = 0;
                        self.cursor = 0;
                        self.piece = p.piece_count - 1;
                        self.phase = Phase::SealCrc;
                    }
                    Phase::Hash => {
                        if self.piece == p.piece_count {
                            // SHA's bounded padding/finalization and copied digest also
                            // consume byte work, independently of visiting input pieces.
                            if bytes < 256 {
                                break;
                            }
                            bytes -= 256;
                            self.hash = Some(self.sha.clone().finalize().into());
                            self.phase = Phase::Done;
                            continue;
                        }
                        let slice = p.piece(self.piece).unwrap();
                        let n = bytes.min(slice.len() - self.cursor);
                        self.sha.update(&slice[self.cursor..self.cursor + n]);
                        bytes -= n;
                        self.cursor += n;
                        if self.cursor == slice.len() {
                            self.piece += 1;
                            self.cursor = 0;
                        }
                    }
                    Phase::Done => return Ok(true),
                }
            }
            Ok(matches!(self.phase, Phase::Done))
        })();
        (
            original.0 - bytes,
            original.1 - cells,
            match result {
                Ok(false) => None,
                Ok(true) => Some(Ok(())),
                Err(e) => Some(Err(e)),
            },
        )
    }
}

#[cfg(test)]
mod tests;

/// One complete membership unit; idempotent native/activity pairs stay together.
// Its maximum inline layout is precharged in the empty fixed plan.
#[allow(clippy::large_enum_variant)]
pub(crate) enum GroupMember {
    Native {
        validated: ValidatedNative,
        base_offset: i64,
        companion: Option<(PartitionCommand, u8)>,
    },
    Command {
        command: PartitionCommand,
        effect_index: Option<u8>,
    },
}
impl GroupMember {
    fn into_frames(self) -> [Option<FrameInput>; 2] {
        match self {
            Self::Native {
                validated,
                base_offset,
                companion,
            } => [
                Some(FrameInput::Native {
                    validated,
                    base_offset,
                    companion_effect: companion.map(|(_, i)| i),
                }),
                companion.map(|(command, index)| FrameInput::Command {
                    command,
                    effect_index: Some(index),
                }),
            ],
            Self::Command {
                command,
                effect_index,
            } => [
                Some(FrameInput::Command {
                    command,
                    effect_index,
                }),
                None,
            ],
        }
    }
    fn from_frames(mut frames: [Option<FrameInput>; 2]) -> Self {
        match frames[0].take().expect("complete membership") {
            FrameInput::Native {
                validated,
                base_offset,
                ..
            } => Self::Native {
                validated,
                base_offset,
                companion: frames[1].take().map(|f| {
                    let FrameInput::Command {
                        command,
                        effect_index,
                    } = f
                    else {
                        unreachable!()
                    };
                    (command, effect_index.expect("native companion"))
                }),
            },
            FrameInput::Command {
                command,
                effect_index,
            } => Self::Command {
                command,
                effect_index,
            },
        }
    }
}
/// Linear preaccepted CPU obligation. The tracked watcher exists before any
/// collecting membership, assignment or producer projection may be mutated.
pub(crate) struct FramingPermit {
    shared: LeasedArc<Shared>,
    dispatch: Option<DispatchBuilder>,
    job: Option<Job>,
    receipt: Option<CpuReceipt>,
}
pub(crate) struct FramingMembership<'a> {
    permit: &'a mut FramingPermit,
    frames: [Option<FrameInput>; 2],
    shape: (usize, usize, usize),
    context: FrameGroupContext,
    local: Option<Lease>,
    validation: Option<Lease>,
}
impl CpuHandle {
    pub(crate) fn prepare_framing(
        &self,
        ctx: &ShardContext,
        scope: AdmissionScope,
        context: FrameGroupContext,
    ) -> Result<FramingPermit, (AdmissionScope, CpuFailure)> {
        let input = FrameGroupInput::empty(ctx, scope, context)?;
        let shared = match self.shared.try_clone() {
            Ok(shared) => shared,
            Err(_) => return Err((input.into_scope(), CpuFailure::Pressure)),
        };
        let (job, receipt) = match self.prepare_core(ctx, CpuWork::FrameGroup { input }, true) {
            Ok(x) => x,
            Err((CpuWork::FrameGroup { input }, e)) => return Err((input.into_scope(), e)),
            Err(_) => unreachable!(),
        };
        let dispatch = match Self::prepare_dispatch(ctx, &self.shared, &job) {
            Ok(dispatch) => dispatch,
            Err(reason) => {
                let (CpuWork::FrameGroup { input }, _) = job.refuse(reason) else {
                    unreachable!()
                };
                return Err((input.into_scope(), reason));
            }
        };
        Ok(FramingPermit {
            shared,
            dispatch: Some(dispatch),
            job: Some(job),
            receipt: Some(receipt),
        })
    }
}
impl FrameGroupInput {
    fn into_scope(self) -> AdmissionScope {
        let Plan { scope, .. } = *self.plan;
        scope
    }
}
impl FramingPermit {
    fn input(&self) -> &FrameGroupInput {
        let Some(CpuWork::FrameGroup { input }) = self.job.as_ref().unwrap().work.as_ref() else {
            unreachable!()
        };
        input
    }
    pub(crate) fn frame_count(&self) -> usize {
        self.input().plan.frame_count
    }
    pub(crate) fn image_len(&self) -> usize {
        self.input().plan.image_len
    }
    pub(crate) fn context(&self) -> FrameGroupContext {
        self.input().plan.context
    }
    #[allow(clippy::result_large_err)]
    pub(crate) fn reserve_member<'a>(
        &'a mut self,
        ctx: &ShardContext,
        member: GroupMember,
    ) -> Result<FramingMembership<'a>, (GroupMember, CpuFailure)> {
        let frames = member.into_frames();
        let staged = (|| {
            let input = self.input();
            let plan = &input.plan;
            plan.scope.validate(ctx)?;
            let additional = usize::from(frames[1].is_some()) + 1;
            if plan.frame_count + additional > MAX_FRAMES {
                return Err(CpuFailure::InvalidInput);
            }
            let mut references = plan.frames.each_ref().map(Option::as_ref);
            references[plan.frame_count] = frames[0].as_ref();
            if additional == 2 {
                references[plan.frame_count + 1] = frames[1].as_ref();
            }
            let mut context = plan.context;
            if let Some(FrameInput::Native {
                validated,
                base_offset,
                ..
            }) = frames[0].as_ref()
            {
                context.next_c = base_offset
                    .checked_add(validated.summary().records() as i64)
                    .ok_or(CpuFailure::InvalidInput)?;
            }
            let shape = inspect(ctx, &plan.scope, context, &references, false)?;
            let delta = shape
                .1
                .checked_sub(plan.source_bytes)
                .ok_or(CpuFailure::InvalidInput)? as u64;
            let shared = self.shared.get();
            let local = shared.locals[ctx.shard()].as_ref().unwrap();
            let completion = self.job.as_ref().unwrap().completion.get();
            // This owner-side mutex is never held by a CPU worker while it runs
            // algorithms; only this undispatched linear plan can grow its cells.
            {
                let credits = completion.credits.lock().unwrap_or_else(|e| e.into_inner());
                let credits = credits.as_ref().expect("undispatched execution credits");
                let base = credits._base.charges();
                let local_total = base[0]
                    .bytes
                    .checked_add(
                        credits
                            .growth_local
                            .as_ref()
                            .map_or(0, |c| c.charge().bytes),
                    )
                    .and_then(|n| n.checked_add(delta));
                let validation_total = base[1]
                    .bytes
                    .checked_add(
                        credits
                            .growth_validation
                            .as_ref()
                            .map_or(0, |c| c.charge().bytes),
                    )
                    .and_then(|n| n.checked_add(delta))
                    .and_then(|n| {
                        n.checked_add(OwnedBuffer::charge(MAX_HEADER_BYTES).unwrap().bytes)
                    });
                if local_total.is_none_or(|n| n > local.limit().bytes)
                    || validation_total.is_none_or(|n| n > shared.validation.limit().bytes)
                {
                    return Err(CpuFailure::InvalidInput);
                }
            }
            let local_credit = local
                .try_reserve(Capacity::new(delta, 0))
                .map_err(reserve_failure)?;
            let validation = shared
                .validation
                .try_reserve(Capacity::new(delta, 0))
                .map_err(reserve_failure)?;
            Ok((shape, context, local_credit, validation))
        })();
        match staged {
            Ok((shape, context, local, validation)) => Ok(FramingMembership {
                permit: self,
                frames,
                shape,
                context,
                local: Some(local),
                validation: Some(validation),
            }),
            Err(e) => Err((GroupMember::from_frames(frames), e)),
        }
    }
    /// Accepted work has one terminal outcome. Queue failure is an engine fence,
    /// never a pre-mutation ownership refusal or permission to replay projection.
    pub(crate) fn freeze_and_dispatch(mut self, ctx: &ShardContext) -> CpuReceipt {
        let mut job = self.job.take().unwrap();
        let valid = (|| {
            ctx.validate_assignment(&job.completion.get().owner)
                .map_err(|_| CpuFailure::StaleOwner)?;
            let Some(CpuWork::FrameGroup { input }) = job.work.as_ref() else {
                unreachable!()
            };
            input.check_accepted(ctx)
        })();
        if let Err(e) = valid {
            job.complete(Some(e), false);
            return self.receipt.take().unwrap();
        }
        self.dispatch.take().unwrap().publish(job);
        self.receipt.take().unwrap()
    }
}
fn reserve_failure(e: ReserveError) -> CpuFailure {
    if e == ReserveError::Impossible {
        CpuFailure::InvalidInput
    } else {
        CpuFailure::Pressure
    }
}
impl Drop for FramingPermit {
    fn drop(&mut self) {
        if let Some(mut job) = self.job.take() {
            job.complete(Some(CpuFailure::Cancelled), false);
        }
    }
}
impl FramingMembership<'_> {
    pub(crate) fn image_len(&self) -> usize {
        self.shape.2
    }
    #[cfg(test)]
    pub(crate) fn frame_count(&self) -> usize {
        self.shape.0
    }
    #[cfg(test)]
    pub(crate) fn next_c(&self) -> i64 {
        self.context.next_c
    }
    /// Return the exact original source/command if another staged plan refuses.
    pub(crate) fn into_member(self) -> GroupMember {
        GroupMember::from_frames(self.frames)
    }
    pub(crate) fn commit(mut self) {
        let job = self.permit.job.as_mut().unwrap();
        {
            let mut credits = job
                .completion
                .get()
                .credits
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let credits = credits.as_mut().expect("accepted execution credits");
            for (cell, donor) in [
                (&mut credits.growth_local, self.local.take().unwrap()),
                (
                    &mut credits.growth_validation,
                    self.validation.take().unwrap(),
                ),
            ] {
                if let Some(held) = cell {
                    held.try_merge(donor)
                        .expect("same bounded preaccepted CPU growth budget");
                } else {
                    *cell = Some(donor)
                }
            }
        }
        let Some(CpuWork::FrameGroup { input }) = job.work.as_mut() else {
            unreachable!()
        };
        let plan = &mut input.plan;
        let start = plan.frame_count;
        plan.frames[start] = self.frames[0].take();
        if self.shape.0 == start + 2 {
            plan.frames[start + 1] = self.frames[1].take();
        }
        (plan.frame_count, plan.source_bytes, plan.image_len) = self.shape;
        plan.context = self.context;
    }
}
