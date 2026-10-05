//! Actual journal composition plus labelled mutations; no production reader claim.
use kascada::{
    codec::{
        envelope::*,
        framing_scan::{FramingAnchor, FramingScan},
        native::{NativeLimits, NativeMode, NativeSummary, NativeValidator},
    },
    storage::{
        reducer::{EpochPoint, ProducerState, ReducerError},
        replay_group::{GroupReplay, ReplayAnchor},
    },
};
use std::collections::BTreeMap;
macro_rules! actual {
    ($name:literal) => {
        include_bytes!(concat!("../tools/storage-fixtures/framing-scan/", $name)).as_slice()
    };
}
const NONE: [&[u8]; 4] = [
    actual!("java-none-multiroll-segment-0000000000000001.log"),
    actual!("java-none-multiroll-segment-0000000000000003.log"),
    actual!("java-none-multiroll-segment-0000000000000005.log"),
    actual!("java-none-multiroll-segment-0000000000000006.log"),
];
const LZ4: [&[u8]; 4] = [
    actual!("java-lz4-multiroll-segment-0000000000000001.log"),
    actual!("java-lz4-multiroll-segment-0000000000000003.log"),
    actual!("java-lz4-multiroll-segment-0000000000000005.log"),
    actual!("java-lz4-multiroll-segment-0000000000000006.log"),
];
fn native(bytes: &[u8], mode: NativeMode, quantum: usize) -> NativeSummary {
    let mut v = NativeValidator::new(
        bytes,
        NativeLimits {
            native_bytes: 1 << 20,
            expanded_bytes: 1 << 24,
            records: 65536,
        },
        mode,
    )
    .unwrap();
    let mut workspace = vec![0; v.workspace_len()]; // Test-only workspace.
    for _ in 0..100_000 {
        let step = v.step(bytes, &mut workspace, quantum, 1).unwrap();
        assert!(step.bytes <= quantum && step.records <= 1);
        if let Some(summary) = step.summary {
            return summary;
        }
    }
    panic!("fixture progress bound")
}
fn anchor() -> ReplayAnchor {
    ReplayAnchor {
        l: 0,
        c: 0,
        leader_epoch: 7,
        broker_time: 0,
        last_epoch: None,
    }
}
fn members(image: &[u8]) -> impl Iterator<Item = (usize, FrameHeader, &[u8])> {
    let mut at = SEGMENT_LEN;
    std::iter::from_fn(move || {
        if at == image.len() {
            return None;
        }
        let offset = at;
        let header = FrameHeader::decode(&image[at..at + FRAME_LEN], 1 << 20).unwrap();
        at += FRAME_LEN;
        let payload = &image[at..at + header.payload_length as usize];
        at += payload.len();
        Some((offset, header, payload))
    })
}
fn replay(
    image: &[u8],
    predecessor: Option<FramingAnchor>,
    state: &mut ReplayAnchor,
    producers: &mut BTreeMap<i64, ProducerState>,
    epochs: &mut Vec<EpochPoint>,
    quantum: usize,
) -> Result<FramingAnchor, ReducerError> {
    let header = SegmentHeader::decode(&image[..SEGMENT_LEN]).unwrap();
    let mut framing =
        FramingScan::new(&image[..SEGMENT_LEN], header.identity, predecessor).unwrap();
    let mut group = GroupReplay::new(*state, 32)?;
    for (at, h, payload) in members(image) {
        let encoded = image[at..at + FRAME_LEN].try_into().unwrap();
        let mut frame = framing.frame(at as u64, encoded, payload, 1 << 20).unwrap();
        while !frame.step(quantum).unwrap() {}
        let seal = frame.finish().unwrap();
        match h.kind {
            FrameKind::Native => group.native(&native(payload, NativeMode::Stored, quantum))?,
            FrameKind::PartitionCommand => {
                let command = PartitionCommand::decode(payload).unwrap();
                let base = match command {
                    PartitionCommand::ProducerActivity { producer_id, .. }
                    | PartitionCommand::ProducerExpire { producer_id, .. } => {
                        producers.get(&producer_id).copied()
                    }
                    PartitionCommand::EpochStart { .. } => None,
                };
                group.command(command, base)?;
            }
            FrameKind::CommitSeal => {
                let projection = group.finish(seal.unwrap())?;
                // Test-only committed projection, published strictly after seal.
                for effect in projection.producers() {
                    if let Some(after) = effect.after {
                        producers.insert(effect.producer_id, after);
                    } else {
                        producers.remove(&effect.producer_id);
                    }
                }
                for effect in projection.epochs() {
                    if effect.replace_last {
                        epochs.pop().unwrap();
                    }
                    epochs.push(effect.point);
                }
                *state = projection.anchor();
                group = GroupReplay::new(*state, 32)?;
            }
        }
    }
    let end = framing.end_at(image.len() as u64).unwrap();
    assert_eq!(end.unsealed_frames, 0);
    Ok(end.anchor)
}
#[test]
fn actual_none_lz4_sources_derive_full_producer_epoch_and_time_transitions() {
    for (images, last_time) in [(NONE, 1791175173946), (LZ4, 1791175174501)] {
        for quantum in [64, 127, 65536] {
            let mut state = anchor();
            let mut producers = BTreeMap::new();
            let mut epochs = Vec::new();
            let mut previous = None;
            for (index, image) in images.into_iter().enumerate() {
                let end = replay(
                    image,
                    previous,
                    &mut state,
                    &mut producers,
                    &mut epochs,
                    quantum,
                )
                .unwrap();
                assert_eq!(state.c, [3, 6, 9, 9][index]);
                assert_eq!(end.group_sequence, [2, 3, 4, 4][index]);
                previous = Some(end);
            }
            assert_eq!(
                state,
                ReplayAnchor {
                    l: 0,
                    c: 9,
                    leader_epoch: 7,
                    broker_time: last_time,
                    last_epoch: Some(EpochPoint { epoch: 7, start: 0 })
                }
            );
            assert_eq!(epochs, [EpochPoint { epoch: 7, start: 0 }]);
            assert_eq!(producers.len(), 1);
            let p = producers[&42];
            assert_eq!(
                (
                    p.epoch,
                    p.next_sequence,
                    p.activity_revision,
                    p.last_broker_time
                ),
                (2, 7, 3, last_time)
            );
            let ranges: Vec<_> = p
                .ranges()
                .map(|r| {
                    (
                        r.base,
                        r.last,
                        r.first_sequence,
                        r.last_sequence,
                        r.max_timestamp,
                    )
                })
                .collect();
            assert_eq!(
                ranges,
                [
                    (0, 2, i32::MAX - 1, 0, 1010),
                    (3, 5, 1, 3, 1010),
                    (6, 8, 4, 6, 1010)
                ]
            );
        }
    }
}
// Independent direct CRC concatenation, used only to repair labelled mutations.
fn repair(image: &mut [u8]) {
    let mut at = SEGMENT_LEN;
    let mut rolling = 0u32;
    while at < image.len() {
        let n = u64::from_le_bytes(image[at + 8..at + 16].try_into().unwrap()) as usize;
        let end = at + FRAME_LEN + n;
        if image[at + 4] == 3 {
            image[at + 32 + 64..at + 32 + 68].copy_from_slice(&rolling.to_le_bytes());
        }
        let mut bytes = image[at..at + 24].to_vec();
        bytes.extend_from_slice(&image[at + 28..end]);
        image[at + 24..at + 28].copy_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
        if image[at + 4] == 3 {
            rolling = 0;
        } else {
            rolling = crc32c::crc32c_append(rolling, &image[at..end]);
        }
        at = end;
    }
}
fn framing_accepts(image: &[u8]) {
    let header = SegmentHeader::decode(&image[..SEGMENT_LEN]).unwrap();
    let mut scan = FramingScan::new(&image[..SEGMENT_LEN], header.identity, None).unwrap();
    for (at, _, payload) in members(image) {
        let mut f = scan
            .frame(
                at as u64,
                image[at..at + FRAME_LEN].try_into().unwrap(),
                payload,
                1 << 20,
            )
            .unwrap();
        while !f.step(65536).unwrap() {}
        f.finish().unwrap();
    }
    assert_eq!(scan.end_at(image.len() as u64).unwrap().unsealed_frames, 0);
}
#[test]
fn repaired_envelopes_cannot_hide_native_position_companion_or_derived_seal_errors() {
    for (offset, bytes) in [
        (352, 1i64.to_be_bytes().to_vec()), // Assigned Native base (excluded from Native CRC).
        (364, 8i32.to_be_bytes().to_vec()), // Assigned leader epoch (also excluded).
        (2512 + 32 + 4, 43i64.to_le_bytes().to_vec()), // Activity's different PID.
        (2512 + 32 + 32, 2u64.to_le_bytes().to_vec()), // Incorrect activity revision.
        (2592 + 32 + 40, 4i64.to_le_bytes().to_vec()), // CRC-valid seal disagrees with records.
    ] {
        let mut image = NONE[0].to_vec();
        image[offset..offset + bytes.len()].copy_from_slice(&bytes);
        repair(&mut image);
        framing_accepts(&image);
        assert!(
            replay(
                &image,
                None,
                &mut anchor(),
                &mut BTreeMap::new(),
                &mut Vec::new(),
                64
            )
            .is_err()
        );
    }
}
fn tracked(offset: i64, sequence: i32) -> NativeSummary {
    let (_, _, payload) = members(NONE[0])
        .find(|(_, h, _)| h.kind == FrameKind::Native)
        .unwrap();
    let mut bytes = payload.to_vec();
    bytes[..8].copy_from_slice(&offset.to_be_bytes());
    bytes[53..57].copy_from_slice(&sequence.to_be_bytes());
    let crc = crc32c::crc32c(&bytes[21..]);
    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
    native(&bytes, NativeMode::Stored, 64)
}
fn activity(base: i64, revision: u64, time: i64) -> PartitionCommand {
    PartitionCommand::ProducerActivity {
        producer_id: 42,
        epoch: 2,
        batch_base_offset: base,
        batch_last_offset: base + 2,
        activity_revision: revision,
        assigned_broker_time_ms: time,
    }
}
fn ready() -> ReplayAnchor {
    ReplayAnchor {
        last_epoch: Some(EpochPoint { epoch: 7, start: 0 }),
        ..anchor()
    }
}
fn seal(count: u32, c: i64, epoch: i32) -> CommitSeal {
    // Labelled isolated seal facts; this helper does not qualify physical framing.
    CommitSeal {
        group_sequence: 1,
        previous_seal_end: 160,
        first_frame_ordinal: 0,
        data_frame_count: count,
        previous_c: 0,
        next_c: c,
        seal_end: 8192,
        leader_epoch: epoch,
        rolling_group_crc: 0,
    }
}
#[test]
fn same_group_expiry_tombstone_overrides_a_stale_committed_producer() {
    let mut g = GroupReplay::new(ready(), 32).unwrap();
    let first = tracked(0, i32::MAX - 1);
    g.native(&first).unwrap();
    g.command(activity(0, 1, 100), None).unwrap();
    let mut separate = GroupReplay::new(ready(), 32).unwrap();
    separate.native(&first).unwrap();
    separate.command(activity(0, 1, 100), None).unwrap();
    let stale = separate
        .finish(seal(2, 3, 7))
        .unwrap()
        .producers()
        .next()
        .unwrap()
        .after;
    let expiry = PartitionCommand::ProducerExpire {
        producer_id: 42,
        expected_epoch: 2,
        expected_last_offset: 2,
        expected_activity_revision: 1,
        expiration_broker_time_ms: 101,
    };
    g.command(expiry, None).unwrap(); // Resolves prior staged insertion.
    g.native(&tracked(3, 0)).unwrap();
    g.command(activity(3, 1, 102), stale).unwrap(); // Tombstone overrides stale base.
    let result = g.finish(seal(5, 6, 7)).unwrap();
    let effects: Vec<_> = result.producers().collect();
    assert_eq!(effects.len(), 3);
    assert_eq!(effects[1].after, None);
    let final_state = effects[2].after.unwrap();
    assert_eq!(
        (final_state.activity_revision, final_state.next_sequence),
        (1, 3)
    );
    assert_eq!(result.anchor().broker_time, 102);
}
#[test]
fn missing_companions_duplicates_time_regression_and_pressure_never_release_projection() {
    let first = tracked(0, i32::MAX - 1);
    let mut g = GroupReplay::new(ready(), 32).unwrap();
    g.native(&first).unwrap();
    assert!(g.finish(seal(1, 3, 7)).is_err());
    let mut g = GroupReplay::new(ready(), 32).unwrap();
    g.native(&first).unwrap();
    assert!(g.native(&tracked(3, 1)).is_err());
    assert_eq!(
        g.command(activity(0, 1, 100), None),
        Err(ReducerError::Offline)
    );
    assert!(g.finish(seal(1, 3, 7)).is_err());
    for (second, companion) in [
        (tracked(3, i32::MAX - 1), activity(3, 2, 101)),
        (tracked(3, 1), activity(3, 2, 99)),
    ] {
        let mut g = GroupReplay::new(ready(), 32).unwrap();
        g.native(&first).unwrap();
        g.command(activity(0, 1, 100), None).unwrap();
        g.native(&second).unwrap();
        assert!(g.command(companion, None).is_err());
        assert!(g.finish(seal(4, 6, 7)).is_err());
    }
    let mut g = GroupReplay::new(anchor(), 32).unwrap();
    for epoch in 7..39 {
        g.command(
            PartitionCommand::EpochStart {
                leader_epoch: epoch,
                start_offset: 0,
                catalog_revision: 9,
            },
            None,
        )
        .unwrap();
    }
    assert_eq!(g.finish(seal(32, 0, 38)).unwrap().epochs().count(), 32);
    let mut g = GroupReplay::new(anchor(), 1).unwrap();
    g.command(
        PartitionCommand::EpochStart {
            leader_epoch: 7,
            start_offset: 0,
            catalog_revision: 9,
        },
        None,
    )
    .unwrap();
    assert_eq!(g.native(&first), Err(ReducerError::Pressure));
    assert!(g.finish(seal(1, 0, 7)).is_err());
}

#[test]
fn untracked_native_preserves_time_and_requires_stored_position_and_epoch_start() {
    let (_, _, payload) = members(NONE[0])
        .find(|(_, h, _)| h.kind == FrameKind::Native)
        .unwrap();
    let mut bytes = payload.to_vec();
    bytes[43..51].copy_from_slice(&(-1i64).to_be_bytes());
    bytes[51..53].copy_from_slice(&(-1i16).to_be_bytes());
    bytes[53..57].copy_from_slice(&(-1i32).to_be_bytes());
    let crc = crc32c::crc32c(&bytes[21..]);
    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
    let stored = native(&bytes, NativeMode::Stored, 64);
    let producer = native(&bytes, NativeMode::Producer, 64);
    let mut g = GroupReplay::new(ready(), 32).unwrap();
    assert_eq!(g.native(&producer), Err(ReducerError::Invalid));
    assert!(g.finish(seal(1, 3, 7)).is_err());
    let mut g = GroupReplay::new(anchor(), 32).unwrap();
    assert_eq!(g.native(&stored), Err(ReducerError::Invalid));
    let mut g = GroupReplay::new(
        ReplayAnchor {
            broker_time: 50,
            ..ready()
        },
        32,
    )
    .unwrap();
    g.native(&stored).unwrap();
    let projection = g.finish(seal(1, 3, 7)).unwrap();
    assert_eq!(projection.anchor().c, 3);
    assert_eq!(projection.anchor().broker_time, 50);
    assert_eq!(projection.producers().count(), 0);
    let mut g = GroupReplay::new(ready(), 32).unwrap();
    assert_eq!(
        g.command(activity(0, 1, 100), None),
        Err(ReducerError::Invalid)
    );
    // Expiry time can satisfy per-producer monotonicity yet violate global time.
    let mut first = GroupReplay::new(ready(), 32).unwrap();
    first.native(&tracked(0, i32::MAX - 1)).unwrap();
    first.command(activity(0, 1, 100), None).unwrap();
    let result = first.finish(seal(2, 3, 7)).unwrap();
    let base = result.producers().next().unwrap().after;
    let mut g = GroupReplay::new(
        ReplayAnchor {
            broker_time: 150,
            ..result.anchor()
        },
        32,
    )
    .unwrap();
    assert_eq!(
        g.command(
            PartitionCommand::ProducerExpire {
                producer_id: 42,
                expected_epoch: 2,
                expected_last_offset: 2,
                expected_activity_revision: 1,
                expiration_broker_time_ms: 149
            },
            base
        ),
        Err(ReducerError::Invalid)
    );
}
