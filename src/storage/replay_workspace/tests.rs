use super::*;
use crate::{
    codec::{
        envelope::*,
        framing_scan::{FramingAnchor, FramingScan},
        native::{NativeLimits, NativeMode, NativeValidator},
    },
    resources::Count,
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
        if w.phase == Phase::Ready {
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
#[test]
fn actual_none_lz4_chain_values_flow_through_same_workspace() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        for (images, time) in [(NONE, 1791175173946), (LZ4, 1791175174501)] {
            let mut w = workspace(&ctx, 8, 8).await;
            let mut previous = None;
            for image in images {
                previous = Some(source(&mut w, image, previous).await);
            }
            assert_eq!(w.anchor().unwrap().c, 9);
            assert_eq!(w.anchor().unwrap().broker_time, time);
            assert_eq!(w.producer_len().unwrap(), 1);
            assert_eq!(w.epoch_len().unwrap(), 1);
            assert_eq!(w.epoch(0).unwrap(), Some(EpochPoint { epoch: 7, start: 0 }));
            let p = w.producer(42).unwrap().unwrap();
            assert_eq!(p.next_sequence, 7);
            assert_eq!(p.activity_revision, 3);
            assert_eq!(
                p.ranges().map(|r| (r.base, r.last)).collect::<Vec<_>>(),
                vec![(0, 2), (3, 5), (6, 8)]
            );
        }
        Ok(())
    });
}
#[test]
fn chronological_full_capacity_refuses_new_before_later_expiry() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 1, 2).await;
        epoch(&mut w, 7).await;
        append(&mut w, 42, 1).await;
        let old = w.producer(42).unwrap().unwrap();
        let c = w.anchor().unwrap().c;
        w.begin_group(32).unwrap();
        append_in_group(&mut w, 43, c, 0, 1, 2);
        w.command(PartitionCommand::ProducerExpire {
            producer_id: 42,
            expected_epoch: old.epoch,
            expected_last_offset: old.ranges().last().unwrap().last,
            expected_activity_revision: old.activity_revision,
            expiration_broker_time_ms: 3,
        })
        .unwrap();
        w.finish_group(seal(c, c + 3, 3, 7)).unwrap();
        assert_eq!(w.step_apply(128), Err(ReducerError::Pressure));
        assert!(w.anchor().is_err());
        assert!(w.producer(42).is_err());
        assert!(w.begin_group(32).is_err());
        Ok(())
    });
}
#[test]
fn expiry_before_insert_and_same_pid_recreation_preserve_order() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 1, 2).await;
        epoch(&mut w, 7).await;
        append(&mut w, 42, 1).await;
        let old = w.producer(42).unwrap().unwrap();
        let c = w.anchor().unwrap().c;
        w.begin_group(32).unwrap();
        w.command(PartitionCommand::ProducerExpire {
            producer_id: 42,
            expected_epoch: old.epoch,
            expected_last_offset: 2,
            expected_activity_revision: 1,
            expiration_broker_time_ms: 2,
        })
        .unwrap();
        append_in_group(&mut w, 42, c, 0, 1, 3);
        w.finish_group(seal(c, c + 3, 3, 7)).unwrap();
        apply(&mut w).await;
        let p = w.producer(42).unwrap().unwrap();
        assert_eq!(p.activity_revision, 1);
        assert_eq!(p.next_sequence, 3);
        assert_eq!(
            p.ranges().map(|r| (r.base, r.last)).collect::<Vec<_>>(),
            vec![(3, 5)]
        );
        assert_eq!(w.producer_len().unwrap(), 1);
        Ok(())
    });
}
#[test]
fn sorted_shifts_are_persistent_and_zero_budget_or_abandonment_fences() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 64, 2).await;
        epoch(&mut w, 7).await;
        for pid in (1..41).rev() {
            append(&mut w, pid, 41 - pid).await;
            yield_turn().await;
        }
        assert!(
            w.producers.cells[..40]
                .windows(2)
                .all(|pair| pair[0].unwrap().producer_id < pair[1].unwrap().producer_id)
        );
        let c = w.anchor().unwrap().c;
        w.begin_group(32).unwrap();
        append_in_group(&mut w, 0, c, 0, 1, 41);
        w.finish_group(seal(c, c + 3, 2, 7)).unwrap();
        assert!(!w.step_apply(128).unwrap()); // Installs insertion cursor only.
        assert!(!w.step_apply(128).unwrap());
        assert!(matches!(
            w.operands.apply.as_ref().unwrap().shift,
            Some(Shift::Insert { next: 24, .. })
        ));
        assert_eq!(w.producer_len, 40);
        assert!(w.anchor().is_err());
        assert!(!w.step_apply(128).unwrap());
        assert!(matches!(
            w.operands.apply.as_ref().unwrap().shift,
            Some(Shift::Insert { next: 8, .. })
        ));
        apply(&mut w).await;
        assert_eq!(w.producer_len().unwrap(), 41);
        assert!(w.producer(0).unwrap().is_some());
        let c = w.anchor().unwrap().c;
        w.begin_group(32).unwrap();
        append_in_group(&mut w, 100, c, 0, 1, 50);
        w.finish_group(seal(c, c + 3, 2, 7)).unwrap();
        assert_eq!(w.step_apply(0), Err(ReducerError::Invalid));
        assert!(w.anchor().is_err());
        let mut abandoned = workspace(&ctx, 1, 1).await;
        abandoned.begin_group(32).unwrap();
        abandoned.abandon_group();
        assert!(abandoned.anchor().is_err());
        assert_eq!(
            abandoned.command(PartitionCommand::EpochStart {
                leader_epoch: 7,
                start_offset: 0,
                catalog_revision: 1
            }),
            Err(ReducerError::Offline)
        );
        Ok(())
    });
}
#[test]
fn same_start_epoch_transfers_capacity_but_later_append_refuses() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 2, 1).await;
        epoch(&mut w, 7).await;
        epoch(&mut w, 8).await;
        assert_eq!(w.epoch(0).unwrap(), Some(EpochPoint { epoch: 8, start: 0 }));
        // A separate epoch7 projection with actual native content establishes
        // a later start; its epoch8 append must exceed the one-slot capacity.
        let mut w = workspace(&ctx, 2, 1).await;
        epoch(&mut w, 7).await;
        append(&mut w, 42, 1).await;
        let c = w.anchor().unwrap().c;
        w.begin_group(32).unwrap();
        w.command(PartitionCommand::EpochStart {
            leader_epoch: 8,
            start_offset: c,
            catalog_revision: 1,
        })
        .unwrap();
        w.finish_group(seal(c, c, 1, 8)).unwrap();
        while !w.operands.apply.as_ref().unwrap().producer_done {
            assert!(!w.step_apply(128).unwrap());
        }
        assert_eq!(w.step_apply(128), Err(ReducerError::Pressure));
        assert!(w.anchor().is_err());
        Ok(())
    });
}
#[test]
fn paid_maximum_initialization_pressure_and_partial_disposal_conserve_exact_credit() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let before = pool.used();
        let producers = ctx.counts().budget(Count::Producers).used();
        let epochs = ctx.counts().budget(Count::Epochs).used();
        let limits = Limits::default();
        let mut init = ReplayWorkspace::prepare(&ctx, limits, 7, 0).unwrap();
        let charged = pool.used();
        assert_eq!(charged.items - before.items, 3);
        assert_eq!(
            charged.bytes - before.bytes,
            (4096 * size_of::<Option<ProducerState>>()
                + 4096 * size_of::<Option<EpochPoint>>()
                + ReplayWorkspace::operand_bytes()) as u64
        );
        assert!(!init.step(128).unwrap());
        assert_eq!(init.workspace.as_ref().unwrap().producers.cells.len(), 16);
        assert!(init.finish().is_err());
        assert_eq!(pool.used(), before);
        let mut init = ReplayWorkspace::prepare(&ctx, limits, 7, 0).unwrap();
        let mut steps = 0;
        while !init.step(128).unwrap() {
            steps += 1;
            yield_turn().await;
        }
        assert_eq!(steps, 511);
        let w = init.finish().ok().unwrap();
        assert!(w.producer(4095).unwrap().is_none());
        drop(w);
        assert_eq!(pool.used(), before);
        let used = pool.used();
        let limit = pool.limit();
        let pressure = pool
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .unwrap();
        assert!(matches!(
            ReplayWorkspace::prepare(&ctx, limits, 7, 0),
            Err(ReducerError::Pressure)
        ));
        drop(pressure);
        assert_eq!(pool.used(), before);
        assert_eq!(ctx.counts().budget(Count::Producers).used(), producers);
        assert_eq!(ctx.counts().budget(Count::Epochs).used(), epochs);
        eprintln!(
            "replay workspace max: ProducerCell={} EpochCell={} operands={} bytes={} items=3",
            size_of::<Option<ProducerState>>(),
            size_of::<Option<EpochPoint>>(),
            ReplayWorkspace::operand_bytes(),
            charged.bytes - before.bytes
        );
        Ok(())
    });
}

#[test]
fn accepted_workspace_group_and_apply_need_no_fresh_memory_admission() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, io, _, _, _| async move {
        let mut w = workspace(&ctx, 2, 2).await;
        epoch(&mut w, 7).await;
        let summary = changed(42, 0, 0);
        // Replies precede destruction of helper inputs/output aliases. Pool
        // outstanding reaches zero only after run returns and those tails drop.
        let mut waiter = ctx.file_helpers().capacity_waiter().map_err(error)?;
        compio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                waiter.reset();
                ctx.reap_bounded().map_err(error)?;
                let snapshot = ctx.snapshot();
                // Wildcard fixture root/owner inputs have already dropped.
                // Join their lifetime/acquisition/close tasks as well as the
                // helper tail; a retiring lifetime may dispatch another close.
                if snapshot.tasks == 0
                    && snapshot.helpers.outstanding == 0
                    && io.snapshot().jobs.current.items == 0
                {
                    break;
                }
                if snapshot.helpers.outstanding != 0 {
                    waiter.wait().await.map_err(error)?;
                } else {
                    yield_turn().await;
                }
            }
            Ok::<(), WorkerError>(())
        })
        .await
        .map_err(error)??;
        drop(waiter);
        let checkpoint = ctx.memory().pool(Pool::Checkpoint);
        let native = ctx.memory().pool(Pool::Native);
        let fill = |pool: &crate::resources::Budget| {
            let used = pool.used();
            let limit = pool.limit();
            pool.try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .unwrap()
        };
        let cp_pressure = fill(checkpoint);
        let native_pressure = fill(native);
        w.begin_group(32).unwrap();
        w.native(&summary).unwrap();
        w.command(PartitionCommand::ProducerActivity {
            producer_id: 42,
            epoch: summary.producer_epoch(),
            batch_base_offset: 0,
            batch_last_offset: 2,
            activity_revision: 1,
            assigned_broker_time_ms: 1,
        })
        .unwrap();
        w.finish_group(seal(0, 3, 2, 7)).unwrap();
        apply(&mut w).await;
        assert_eq!(w.anchor().unwrap().c, 3);
        assert_eq!(checkpoint.used(), checkpoint.limit());
        assert_eq!(native.used(), native.limit());
        drop(native_pressure);
        drop(cp_pressure);
        drop(w);
        Ok(())
    });
}

#[test]
fn mid_apply_capacity_error_quarantines_changed_private_values() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 1, 2).await;
        epoch(&mut w, 7).await;
        append(&mut w, 42, 1).await;
        w.begin_group(32).unwrap();
        append_in_group(&mut w, 42, 3, 3, 2, 2);
        append_in_group(&mut w, 43, 6, 0, 1, 3);
        w.finish_group(seal(3, 9, 4, 7)).unwrap();
        assert!(!w.step_apply(128).unwrap()); // Existing PID update applies first.
        assert_eq!(w.producers.cells[0].unwrap().activity_revision, 2);
        assert_eq!(w.step_apply(128), Err(ReducerError::Pressure));
        assert_eq!(w.anchor.c, 3); // Scalar boundary has not published.
        assert!(w.anchor().is_err());
        assert!(w.producer(42).is_err());
        assert!(w.epoch(0).is_err());
        assert!(w.phase == Phase::Failed);
        Ok(())
    });
}

#[test]
fn explicit_origin_time_is_preserved_and_never_derived_from_checkpoint() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let limits = Limits {
            producers: 2,
            epochs: 2,
            ..Limits::default()
        };
        assert!(matches!(
            ReplayWorkspace::prepare(&ctx, limits, 7, -1),
            Err(ReducerError::Invalid)
        ));
        let mut initial = ReplayWorkspace::prepare(&ctx, limits, 7, 42).unwrap();
        while !initial.step(128).unwrap() {
            yield_turn().await;
        }
        let mut w = initial.finish().ok().unwrap();
        assert_eq!(w.anchor().unwrap().broker_time, 42);
        epoch(&mut w, 7).await;
        assert_eq!(w.anchor().unwrap().broker_time, 42);
        w.begin_group(32).unwrap();
        w.native(&changed(-1, 0, -1)).unwrap();
        w.finish_group(seal(0, 3, 1, 7)).unwrap();
        apply(&mut w).await;
        assert_eq!(w.anchor().unwrap().broker_time, 42);
        assert_eq!(w.producer_len().unwrap(), 0);
        w.begin_group(32).unwrap();
        let summary = changed(42, 3, 0);
        w.native(&summary).unwrap();
        assert_eq!(
            w.command(PartitionCommand::ProducerActivity {
                producer_id: 42,
                epoch: summary.producer_epoch(),
                batch_base_offset: 3,
                batch_last_offset: 5,
                activity_revision: 1,
                assigned_broker_time_ms: 41,
            }),
            Err(ReducerError::Invalid)
        );
        assert!(w.anchor().is_err());
        Ok(())
    });
}

#[test]
fn only_unapplied_unsealed_operands_can_be_discarded() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
        let mut w = workspace(&ctx, 2, 2).await;
        epoch(&mut w, 7).await;
        append(&mut w, 42, 1).await;
        let before = w.anchor().unwrap();
        let producer = w.producer(42).unwrap().unwrap();
        let checkpoint = ctx.memory().pool(Pool::Checkpoint).used();
        w.begin_group(32).unwrap();
        append_in_group(&mut w, 42, before.c, 3, 2, 2);
        w.discard_unsealed().unwrap();
        assert_eq!(w.anchor().unwrap().c, before.c);
        assert_eq!(
            w.producer(42).unwrap().unwrap().next_sequence,
            producer.next_sequence
        );
        assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), checkpoint);
        assert!(w.discard_unsealed().is_err()); // Ready is not a collecting tail.
        w.begin_group(32).unwrap();
        append_in_group(&mut w, 42, before.c, 3, 2, 2);
        w.finish_group(seal(before.c, before.c + 3, 2, 7)).unwrap();
        assert!(w.discard_unsealed().is_err()); // Applying cannot reset partial state.
        apply(&mut w).await;
        assert_eq!(w.anchor().unwrap().c, before.c + 3);
        w.begin_group(32).unwrap();
        w.abandon_group();
        assert!(w.discard_unsealed().is_err()); // sticky failure remains fenced.
        Ok(())
    });
}
