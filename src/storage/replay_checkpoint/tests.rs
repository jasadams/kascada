use super::*;
use crate::{
    codec::storage_encode::{OwnedCheckpoint, OwnedProducer, Plan},
    runtime::ShardContext,
    storage::replay_workspace::ReplayWorkspace,
};
use crate::{
    codec::{
        envelope::*,
        framing_scan::{FramingAnchor, FramingScan},
        native::{NativeLimits, NativeMode, NativeSummary, NativeValidator},
    },
    runtime::WorkerError,
    storage::creation::tests::{Fixture, check},
};
use std::{future::poll_fn, task::Poll};
macro_rules! actual {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../tools/storage-fixtures/framing-scan/",
            $name
        ))
        .as_slice()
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
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
async fn yield_turn() {
    let mut first = true;
    poll_fn(|cx| {
        if first {
            first = false;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await
}
async fn workspace(ctx: &ShardContext, p: u32, e: u32) -> ReplayWorkspace {
    let mut init = ReplayWorkspace::prepare(
        ctx,
        Limits {
            producers: p,
            epochs: e,
            ..Limits::default()
        },
        7,
        0,
    )
    .unwrap();
    while !init.step(128).unwrap() {
        yield_turn().await;
    }
    init.finish().ok().unwrap()
}
fn native(bytes: &[u8]) -> NativeSummary {
    let mut v = NativeValidator::new(
        bytes,
        NativeLimits {
            native_bytes: 1 << 20,
            expanded_bytes: 1 << 20,
            records: 65536,
        },
        NativeMode::Stored,
    )
    .unwrap();
    let mut scratch = vec![0; v.workspace_len()]; // Test-only validator backing.
    loop {
        let step = v.step(bytes, &mut scratch, 64, 1).unwrap();
        assert!(step.bytes <= 64 && step.records <= 1);
        if let Some(s) = step.summary {
            return s;
        }
    }
}
fn seal(c: i64, next: i64, frames: u32, epoch: i32) -> CommitSeal {
    // Synthetic semantic operand, deliberately not a framing/source proof.
    CommitSeal {
        group_sequence: 1,
        previous_seal_end: 160,
        first_frame_ordinal: 0,
        data_frame_count: frames,
        previous_c: c,
        next_c: next,
        seal_end: 4096,
        leader_epoch: epoch,
        rolling_group_crc: 0,
    }
}
async fn apply(w: &mut ReplayWorkspace) -> usize {
    let mut steps = 0;
    loop {
        steps += 1;
        if w.step_apply(128).unwrap() {
            return steps;
        }
        assert!(w.anchor().is_err());
        yield_turn().await;
        assert!(steps < 10000);
    }
}
async fn epoch(w: &mut ReplayWorkspace, epoch: i32) {
    let c = w.anchor().unwrap().c;
    w.begin_group(32).unwrap();
    w.command(PartitionCommand::EpochStart {
        leader_epoch: epoch,
        start_offset: c,
        catalog_revision: 1,
    })
    .unwrap();
    w.finish_group(seal(c, c, 1, epoch)).unwrap();
    apply(w).await;
}
fn changed(pid: i64, base: i64, seq: i32) -> NativeSummary {
    let image = NONE[0];
    let mut at = 160;
    let mut bytes = loop {
        let h = FrameHeader::decode(&image[at..at + 32], 1 << 20).unwrap();
        let start = at + 32;
        let end = start + h.payload_length as usize;
        if h.kind == FrameKind::Native {
            break image[start..end].to_vec();
        }
        at = end;
    };
    bytes[..8].copy_from_slice(&base.to_be_bytes());
    bytes[43..51].copy_from_slice(&pid.to_be_bytes());
    if pid == -1 {
        bytes[51..53].copy_from_slice(&(-1i16).to_be_bytes());
    }
    bytes[53..57].copy_from_slice(&seq.to_be_bytes());
    let crc = crc32c::crc32c(&bytes[21..]);
    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
    native(&bytes)
}
fn append_in_group(
    w: &mut ReplayWorkspace,
    pid: i64,
    base: i64,
    seq: i32,
    revision: u64,
    time: i64,
) {
    let s = changed(pid, base, seq);
    w.native(&s).unwrap();
    w.command(PartitionCommand::ProducerActivity {
        producer_id: pid,
        epoch: s.producer_epoch(),
        batch_base_offset: base,
        batch_last_offset: base + i64::from(s.records()) - 1,
        activity_revision: revision,
        assigned_broker_time_ms: time,
    })
    .unwrap();
}
async fn append(w: &mut ReplayWorkspace, pid: i64, time: i64) {
    let c = w.anchor().unwrap().c;
    let epoch = w.anchor().unwrap().leader_epoch;
    w.begin_group(32).unwrap();
    append_in_group(w, pid, c, 0, 1, time);
    w.finish_group(seal(c, c + 3, 2, epoch)).unwrap();
    apply(w).await;
}
async fn source(
    w: &mut ReplayWorkspace,
    image: &[u8],
    previous: Option<FramingAnchor>,
) -> FramingAnchor {
    let header = SegmentHeader::decode(&image[..160]).unwrap();
    let mut scan = FramingScan::new(&image[..160], header.identity, previous).unwrap();
    let mut at = 160;
    while at < image.len() {
        if w.anchor().is_ok() {
            w.begin_group(32).unwrap();
        }
        let h = FrameHeader::decode(&image[at..at + 32], 1 << 20).unwrap();
        let end = at + 32 + h.payload_length as usize;
        let payload = &image[at + 32..end];
        let mut frame = scan
            .frame(
                at as u64,
                image[at..at + 32].try_into().unwrap(),
                payload,
                1 << 20,
            )
            .unwrap();
        while !frame.step(64).unwrap() {
            yield_turn().await;
        }
        let qualified = frame.finish().unwrap();
        match h.kind {
            FrameKind::Native => w.native(&native(payload)).unwrap(),
            FrameKind::PartitionCommand => w
                .command(PartitionCommand::decode(payload).unwrap())
                .unwrap(),
            FrameKind::CommitSeal => {
                w.finish_group(qualified.unwrap()).unwrap();
                apply(w).await;
            }
        }
        at = end;
        yield_turn().await;
    }
    let end = scan.end_at(image.len() as u64).unwrap();
    assert_eq!(end.unsealed_frames, 0);
    assert_eq!(w.anchor().unwrap().c, end.anchor.c);
    end.anchor
}
fn payload(w: &ReplayWorkspace, source: SourcePosition) -> Vec<u8> {
    // Test-only serializer input allocations. Never used to seed replay.
    let a = w.anchor().unwrap();
    let epochs: Vec<_> = (0..w.epoch_len().unwrap())
        .map(|i| {
            let p = w.epoch(i).unwrap().unwrap();
            crate::codec::state::EpochEntry {
                epoch: p.epoch,
                start: p.start,
            }
        })
        .collect();
    let producers: Vec<_> = (0..w.producer_len().unwrap())
        .map(|i| {
            let p = w.producer_at(i).unwrap().unwrap();
            let empty = crate::codec::state::RetryRange {
                first_sequence: 0,
                last_sequence: 0,
                base: 0,
                last: 0,
                max_timestamp: 0,
            };
            let mut retries = [empty; 5];
            let mut n = 0;
            for range in p.ranges() {
                retries[n] = range;
                n += 1;
            }
            OwnedProducer {
                producer_id: p.producer_id,
                epoch: p.epoch,
                next_sequence: p.next_sequence,
                last_broker_time: p.last_broker_time,
                activity_revision: p.activity_revision,
                retries,
                retry_count: n,
            }
        })
        .collect();
    let retries = producers.iter().map(|p| p.retry_count).sum();
    let plan = Plan::owned_checkpoint(
        OwnedCheckpoint {
            l: a.l,
            c: a.c,
            source,
            epochs: &epochs,
            producers: &producers,
            coordinator: &[],
            last_broker_time: a.broker_time,
        },
        Limits::default(),
        retries,
    )
    .unwrap();
    let mut bytes = vec![0; plan.encoded_len()];
    let mut cursor = plan.cursor(&mut bytes).unwrap();
    while !cursor.step_cells(64, 8).unwrap() {}
    bytes
}
fn compare(
    bytes: &[u8],
    w: &ReplayWorkspace,
    src: SourcePosition,
    quantum: usize,
) -> Result<usize> {
    let mut cursor = CheckpointComparison::new(bytes, w, src, Limits::default())?;
    let mut steps = 0;
    loop {
        steps += 1;
        if cursor.step(quantum)? {
            break;
        }
        assert!(steps < 10000);
    }
    cursor.finish()?;
    Ok(steps)
}
fn field(bytes: &[u8], id: u16) -> (usize, usize, usize) {
    let mut at = 0;
    loop {
        let n = u32::from_le_bytes(bytes[at + 4..at + 8].try_into().unwrap()) as usize;
        if u16::from_le_bytes(bytes[at..at + 2].try_into().unwrap()) == id {
            return (at, at + 8, at + 8 + n);
        }
        at += 8 + n;
    }
}
#[test]
fn actual_none_lz4_source_facts_and_all_seven_fields_compare() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        for (images, recorded_cp) in [
            (
                NONE,
                include_bytes!("fixtures/none-checkpoint-7").as_slice(),
            ),
            (LZ4, include_bytes!("fixtures/lz4-checkpoint-7").as_slice()),
        ] {
            let mut w = workspace(&ctx, 8, 8).await;
            let mut previous = None;
            // Header-only fourth source must not replace the committed CP source.
            for image in &images[..3] {
                previous = Some(source(&mut w, image, previous).await);
            }
            let anchor = previous.unwrap();
            let src = SourcePosition {
                generation: 5,
                group_sequence: anchor.group_sequence,
                byte_position: images[2].len() as u64,
            };
            let header = SnapshotHeader::decode(&recorded_cp[..112], 1 << 20).unwrap();
            assert_eq!(header.kind, SnapshotKind::Checkpoint);
            assert_eq!(recorded_cp.len(), 112 + header.payload_length as usize);
            assert_eq!(crc32c::crc32c(&recorded_cp[112..]), header.payload_crc);
            let bytes = recorded_cp[112..].to_vec();
            assert_eq!(bytes, payload(&w, src)); // Independent recorded issuer bytes.

            assert!(compare(&bytes, &w, src, 32).unwrap() > 1);
            for id in [1, 2, 3, 7] {
                let mut bad = bytes.clone();
                let (_, at, _) = field(&bad, id);
                bad[at] ^= 1;
                assert!(compare(&bad, &w, src, 128).is_err(), "field {id}");
            }
            let mut foreign = src;
            foreign.generation += 1;
            assert!(compare(&bytes, &w, foreign, 128).is_err());
            let mut bad = bytes.clone();
            let (_, at, _) = field(&bad, 4);
            bad[at + 4] ^= 1;
            assert!(compare(&bad, &w, src, 128).is_err());
            for delta in [0, 8, 16, 24, 32, 36 + 8] {
                let mut bad = bytes.clone();
                let (_, at, _) = field(&bad, 5);
                bad[at + 4 + delta] ^= 1;
                assert!(
                    compare(&bad, &w, src, 128).is_err(),
                    "producer byte {delta}"
                );
            }
        }
        Ok(())
    });
}
#[test]
fn exact_array_probe_full_tlv_eof_and_sticky_refusal() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 8, 8).await;
        epoch(&mut w, 7).await;
        append(&mut w, 42, 1).await;
        let src = SourcePosition {
            generation: 1,
            group_sequence: 2,
            byte_position: 4096,
        };
        let bytes = payload(&w, src);
        for id in [4, 5, 6] {
            let mut bad = bytes.clone();
            let (header, _, end) = field(&bad, id);
            let len = u32::from_le_bytes(bad[header + 4..header + 8].try_into().unwrap());
            bad[header + 4..header + 8].copy_from_slice(&(len + 1).to_le_bytes());
            bad.insert(end, 0);
            assert!(
                compare(&bad, &w, src, 128).is_err(),
                "trailing array/coordinator {id}"
            );
        }
        for tail in [
            vec![0],
            vec![8, 0, 1, 0, 0, 0, 0, 0],
            vec![7, 0, 1, 0, 0, 0, 0, 0],
        ] {
            let mut bad = bytes.clone();
            bad.extend(tail);
            let mut c = CheckpointComparison::new(&bad, &w, src, Limits::default()).unwrap();
            while matches!(c.step(32), Ok(false)) {}
            assert!(c.step(128).is_err());
            assert!(c.finish().is_err());
        }
        let mut optional = bytes.clone();
        optional.extend([8, 0, 0, 0, 3, 0, 0, 0, 1, 2, 3]);
        assert!(compare(&optional, &w, src, 32).is_ok());
        let (_, _, last) = field(&bytes, 6);
        assert!(compare(&bytes[..last], &w, src, 128).is_err());
        let mut wrong_count = bytes.clone();
        let (_, at, _) = field(&wrong_count, 5);
        wrong_count[at] = 0;
        assert!(compare(&wrong_count, &w, src, 128).is_err());
        Ok(())
    });
}
#[test]
fn producer_turns_are_indexed_bounded_and_order_is_exact() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 64, 8).await;
        epoch(&mut w, 7).await;
        for pid in (0..20).rev() {
            append(&mut w, pid, 20 - pid).await;
        }
        let src = SourcePosition {
            generation: 1,
            group_sequence: 21,
            byte_position: 4096,
        };
        let bytes = payload(&w, src);
        let mut c = CheckpointComparison::new(&bytes, &w, src, Limits::default()).unwrap();
        let mut previous = 0;
        while !c.step(128).unwrap() {
            if let Some(Rows::Producer { index, .. }) = &c.rows {
                assert!(*index - previous <= 4);
                previous = *index;
            }
        }
        c.finish().unwrap();
        let mut bad = bytes.clone();
        let (_, at, _) = field(&bad, 5);
        // One-retry rows are exactly68 bytes. Swap two individually valid rows.
        let a = bad[at + 4..at + 72].to_vec();
        let b = bad[at + 72..at + 140].to_vec();
        bad[at + 4..at + 72].copy_from_slice(&b);
        bad[at + 72..at + 140].copy_from_slice(&a);
        assert!(compare(&bad, &w, src, 128).is_err());
        assert!(w.producer_at(20).unwrap().is_none());
        w.begin_group(32).unwrap();
        assert!(w.producer_at(0).is_err());
        assert!(CheckpointComparison::new(&bytes, &w, src, Limits::default()).is_err());
        w.abandon_group();
        Ok(())
    });
}
#[test]
fn nonzero_origin_and_completion_require_no_new_admission() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut init = ReplayWorkspace::prepare(
            &ctx,
            Limits {
                producers: 8,
                epochs: 8,
                ..Limits::default()
            },
            7,
            42,
        )
        .unwrap();
        while !init.step(128).unwrap() {
            yield_turn().await;
        }
        let w = init.finish().ok().unwrap();
        let src = SourcePosition {
            generation: 1,
            group_sequence: 0,
            byte_position: 160,
        };
        let bytes = payload(&w, src);
        let budget = ctx.memory().pool(crate::resources::Pool::Checkpoint);
        let cap = budget.limit();
        let usage = budget.used();
        let held = budget
            .try_reserve(crate::resources::Capacity::new(
                cap.bytes - usage.bytes,
                cap.items - usage.items,
            ))
            .unwrap();
        let before = budget.used();
        assert!(compare(&bytes, &w, src, 32).is_ok());
        assert_eq!(budget.used(), before);
        let mut bad = bytes.clone();
        let (_, at, _) = field(&bad, 7);
        bad[at..at + 8].copy_from_slice(&0i64.to_le_bytes());
        assert!(compare(&bad, &w, src, 128).is_err());
        let mut cursor = CheckpointComparison::new(&bytes, &w, src, Limits::default()).unwrap();
        assert!(cursor.finish().is_err());
        assert!(cursor.step(31).is_err());
        assert!(cursor.step(128).is_err());
        assert!(
            CheckpointComparison::operand_bytes()
                >= size_of::<CheckpointComparison>() + size_of::<ProducerState>()
        );
        drop(held);
        Ok(())
    });
}

#[test]
fn every_retry_slot_is_compared_without_seeding_from_checkpoint() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 8, 8).await;
        epoch(&mut w, 7).await;
        for i in 0..5 {
            let c = w.anchor().unwrap().c;
            w.begin_group(32).unwrap();
            append_in_group(&mut w, 42, c, (i * 3) as i32, (i + 1) as u64, i + 1);
            w.finish_group(seal(c, c + 3, 2, 7)).unwrap();
            apply(&mut w).await;
        }
        let src = SourcePosition {
            generation: 1,
            group_sequence: 6,
            byte_position: 4096,
        };
        let bytes = payload(&w, src);
        assert!(compare(&bytes, &w, src, 128).is_ok());
        let (_, at, _) = field(&bytes, 5);
        assert_eq!(w.producer_at(0).unwrap().unwrap().ranges().count(), 5);
        for i in 0..5 {
            let mut bad = bytes.clone();
            // Max timestamp is canonically legal when changed, but not equal.
            bad[at + 4 + 36 + i * 32 + 24] ^= 1;
            assert!(compare(&bad, &w, src, 128).is_err(), "retry {i}");
        }
        Ok(())
    });
}
