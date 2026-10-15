//! Observational bounded scan of one canonical committed segment prefix.
//! Framing/structural replay is shared with recovery; no producer state is restored.
use super::*;
use crate::{
    buffer::OwnedBuffer,
    codec::{
        envelope::{FrameHeader, FrameKind, PartitionCommand, SegmentHeader},
        framing_scan::{FramingAnchor, FramingScan},
        native::{NativeLimits, NativeMode, NativeValidator},
    },
    storage::{
        AdmissionScope,
        replay_group::{GroupReplay, ReplayAnchor},
        segment_inventory::SegmentPin,
    },
};
use sha2::{Digest, Sha256};

pub(super) struct Bounds {
    pub source: SegmentKey,
    pub header: SegmentHeader,
    pub predecessor: Option<FramingAnchor>,
    pub end: u64,
    pub sequence: u64,
    pub c: i64,
    pub offset: i64,
    pub timestamp: Option<i64>,
}
/// One disposable, validated lower bound. No file pin, producer state or
/// mutable table position is retained; only this module can construct it.
pub(super) struct Hint {
    source: SegmentKey,
    framing: FramingScan,
    anchor: ReplayAnchor,
    position: u64,
}
pub(super) struct Found {
    pub hint: Hint,
    pub native: OwnedBuffer,
    pub range: NativeRange,
    pub receipt: CommittedAppend,
    pub position: Option<readback::CommittedPosition>,
}
async fn turn(
    ctx: &crate::runtime::ShardContext,
    scope: &AdmissionScope,
) -> Result<(), AppendError> {
    yield_turn().await;
    ctx.reap_bounded().map_err(|_| AppendError::Offline)?;
    yield_turn().await;
    scope.validate_accepted(ctx)?;
    Ok(())
}
async fn read(
    ctx: &crate::runtime::ShardContext,
    io: &Rc<IoAdapter>,
    pin: &SegmentPin,
    offset: u64,
    length: usize,
) -> Result<OwnedBuffer, AppendError> {
    ctx.reap_bounded().map_err(|_| AppendError::Offline)?;
    let buffer = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Response), length)
        .map_err(|_| AppendError::Pressure)?;
    let receipt = pin
        .prepare_read(io, buffer, offset)
        .map_err(|(_, e)| match e {
            IoError::Admission(_) => AppendError::Pressure,
            IoError::Closed | IoError::StaleOwner => AppendError::Closed,
            other => AppendError::Io(other),
        })?
        .execute();
    let completed = receipt.wait()?.await?;
    receipt.validate_owner(ctx)?;
    completed
        .result
        .map_err(|e| AppendError::Io(IoError::System(e)))?;
    if completed.bytes_completed != length {
        return Err(AppendError::Damage);
    }
    Ok(completed.buffer)
}
pub(super) async fn run(
    ctx: &crate::runtime::ShardContext,
    io: &Rc<IoAdapter>,
    scope: &AdmissionScope,
    pin: SegmentPin,
    bounds: Bounds,
    hint: Option<Hint>,
) -> Result<Option<Found>, AppendError> {
    scope.validate_accepted(ctx)?;
    #[cfg(test)]
    {
        let gate = {
            let mut slot = FIXTURE_GATE.lock().unwrap();
            if slot
                .as_ref()
                .is_some_and(|(root, _)| *root == scope.root_inode())
            {
                slot.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.owner_wait().await.map_err(|_| AppendError::Offline)?;
        }
    }
    let header = read(ctx, io, &pin, 0, 160).await?;
    let decoded = SegmentHeader::decode_for(header.as_slice(), scope.identity())
        .map_err(|_| AppendError::Damage)?;
    if decoded != bounds.header || bounds.end < 160 {
        return Err(AppendError::Damage);
    }
    let mut framing = if decoded.generation != 1 && bounds.predecessor.is_none() {
        FramingScan::retained(header.as_slice(), scope.identity())
    } else {
        FramingScan::new(header.as_slice(), scope.identity(), bounds.predecessor)
    }
    .map_err(|_| AppendError::Damage)?;
    drop(header);
    let mut anchor = ReplayAnchor {
        l: decoded.base_offset,
        c: decoded.base_offset,
        leader_epoch: decoded.leader_epoch,
        broker_time: 0,
        last_epoch: None,
    };
    let mut position = 160u64;
    if let Some(hint) = hint
        && bounds.timestamp.is_none()
        && hint.source == bounds.source
        && hint.framing.header() == bounds.header
        && hint.anchor.c <= bounds.offset
        && hint.anchor.c <= bounds.c
        && hint.position <= bounds.end
        && hint.framing.end_at(hint.position).is_ok_and(|end| {
            end.unsealed_frames == 0 && end.anchor.group_sequence <= bounds.sequence
        })
    {
        framing = hint.framing;
        anchor = hint.anchor;
        position = hint.position;
    }
    let mut group =
        Some(GroupReplay::structural(anchor, MEMBERS).map_err(|_| AppendError::Damage)?);
    let mut digest = Sha256::new();
    let mut candidate: Option<(
        OwnedBuffer,
        NativeRange,
        Option<readback::CommittedPosition>,
    )> = None;
    let mut found = None;
    while position < bounds.end {
        scope.validate_accepted(ctx)?;
        if position.checked_add(32).is_none_or(|end| end > bounds.end) {
            return Err(AppendError::Damage);
        }
        let header = read(ctx, io, &pin, position, 32).await?;
        let encoded: [u8; 32] = header
            .as_slice()
            .try_into()
            .map_err(|_| AppendError::Damage)?;
        drop(header);
        let maximum = ctx.config().raw().limits.native_batch_bytes.max(72);
        let frame = FrameHeader::decode(&encoded, maximum).map_err(|_| AppendError::Damage)?;
        let payload_position = position.checked_add(32).ok_or(AppendError::Damage)?;
        let end = payload_position
            .checked_add(frame.payload_length)
            .ok_or(AppendError::Damage)?;
        if end > bounds.end {
            return Err(AppendError::Damage);
        }
        let payload = read(
            ctx,
            io,
            &pin,
            payload_position,
            frame.payload_length as usize,
        )
        .await?;
        let mut check = framing
            .frame(position, &encoded, payload.as_slice(), maximum)
            .map_err(|_| AppendError::Damage)?;
        loop {
            let done = check.step(65_536).map_err(|_| AppendError::Damage)?;
            turn(ctx, scope).await?;
            if done {
                break;
            }
        }
        let seal = check.finish().map_err(|_| AppendError::Damage)?;
        digest.update(encoded);
        for bytes in payload.as_slice().chunks(65_536) {
            digest.update(bytes);
            turn(ctx, scope).await?;
        }
        match frame.kind {
            FrameKind::Native => {
                let raw = &ctx.config().raw().limits;
                let limits = NativeLimits {
                    native_bytes: raw.native_batch_bytes as usize,
                    expanded_bytes: raw.expanded_batch_bytes as usize,
                    records: raw.records_per_batch as u32,
                };
                let mut validator =
                    NativeValidator::new(payload.as_slice(), limits, NativeMode::Stored)
                        .map_err(|_| AppendError::Damage)?;
                if let Some(timestamp) = bounds.timestamp {
                    validator.seek_timestamp(timestamp);
                }
                let mut workspace = if payload.as_slice().get(22).is_some_and(|b| b & 7 == 3) {
                    Some(
                        OwnedBuffer::try_zeroed(
                            ctx.memory().pool(Pool::Validation),
                            limits.expanded_bytes,
                        )
                        .map_err(|_| AppendError::Pressure)?,
                    )
                } else {
                    None
                };
                let summary = loop {
                    let scratch = workspace
                        .as_mut()
                        .map_or(&mut [][..], OwnedBuffer::as_mut_slice);
                    let step = validator
                        .step(payload.as_slice(), scratch, 65_536, 128)
                        .map_err(|_| AppendError::Damage)?;
                    turn(ctx, scope).await?;
                    if let Some(summary) = step.summary {
                        break summary;
                    }
                };
                group
                    .as_mut()
                    .ok_or(AppendError::Damage)?
                    .native(&summary)
                    .map_err(|_| AppendError::Damage)?;
                let (base, epoch) = summary.stored_position().ok_or(AppendError::Damage)?;
                let last = base
                    .checked_add(i64::from(summary.last_offset_delta()))
                    .ok_or(AppendError::Damage)?;
                let timestamp = validator.timestamp_match();
                let matches = if bounds.timestamp.is_some() {
                    timestamp.is_some() && last >= bounds.offset
                } else {
                    base <= bounds.offset && bounds.offset <= last
                };
                if matches && candidate.is_none() && found.is_none() {
                    let range = NativeRange {
                        pid: summary.producer_id(),
                        producer_epoch: summary.producer_epoch(),
                        first_sequence: summary.base_sequence(),
                        last_sequence: summary.last_sequence(),
                        base,
                        last,
                        max_timestamp: summary.max_timestamp(),
                        native_position: payload_position,
                        native_bytes: summary.native_bytes(),
                        expanded_bytes: summary.expanded_bytes(),
                        compression: summary.compression(),
                        frame: 0,
                        expected_header: Some(payload.as_slice()[..61].try_into().unwrap()),
                    };
                    let point = timestamp.map(|(delta, timestamp)| readback::CommittedPosition {
                        offset: base + i64::from(delta),
                        timestamp,
                        epoch,
                    });
                    candidate = Some((payload, range, point));
                }
            }
            FrameKind::PartitionCommand => {
                let command = PartitionCommand::decode(payload.as_slice())
                    .map_err(|_| AppendError::Damage)?;
                group
                    .as_mut()
                    .ok_or(AppendError::Damage)?
                    .command(command, None)
                    .map_err(|_| AppendError::Damage)?;
            }
            FrameKind::CommitSeal => {
                let seal = seal.ok_or(AppendError::Damage)?;
                anchor = group
                    .take()
                    .ok_or(AppendError::Damage)?
                    .finish(seal)
                    .map_err(|_| AppendError::Damage)?
                    .anchor();
                let hash = std::mem::take(&mut digest).finalize().into();
                if let Some((native, range, point)) = candidate.take() {
                    if seal.group_sequence > bounds.sequence || seal.next_c > bounds.c {
                        return Err(AppendError::Damage);
                    }
                    found = Some(Found {
                        hint: Hint {
                            source: bounds.source,
                            framing: framing.clone(),
                            anchor,
                            position: end,
                        },
                        native,
                        range,
                        receipt: CommittedAppend {
                            base_offset: range.base,
                            last_offset: range.last,
                            max_timestamp: range.max_timestamp,
                            leader_epoch: seal.leader_epoch,
                            group_sequence: seal.group_sequence,
                            seal_end: seal.seal_end,
                            image_sha256: hash,
                        },
                        position: point,
                    });
                }
                if found.is_some() && (decoded.generation == 1 || bounds.predecessor.is_some()) {
                    scope.validate_accepted(ctx)?;
                    return Ok(found);
                }
                group = Some(
                    GroupReplay::structural(anchor, MEMBERS).map_err(|_| AppendError::Damage)?,
                );
            }
        }
        position = end;
        turn(ctx, scope).await?;
    }
    let end = framing
        .end_at(bounds.end)
        .map_err(|_| AppendError::Damage)?;
    if end.unsealed_frames != 0
        || end.anchor.c != bounds.c
        || end.anchor.group_sequence != bounds.sequence
        || candidate.is_some()
    {
        return Err(AppendError::Damage);
    }
    scope.validate_accepted(ctx)?;
    Ok(found)
}

#[cfg(test)]
static FIXTURE_GATE: std::sync::Mutex<
    Option<(
        crate::storage::root::RootInode,
        crate::io::publication::FixturePublicationGate,
    )>,
> = std::sync::Mutex::new(None);
#[cfg(test)]
pub(super) fn fixture_gate(
    root: crate::storage::root::RootInode,
    gate: crate::io::publication::FixturePublicationGate,
) {
    let mut slot = FIXTURE_GATE.lock().unwrap();
    assert!(slot.is_none(), "one qualified scan fixture");
    *slot = Some((root, gate));
}
