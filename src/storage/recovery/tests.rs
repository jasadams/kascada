use super::*;
use crate::runtime::WorkerError;
use crate::storage::creation::tests::{Fixture, check};
use sha2::{Digest, Sha256};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/docs/evidence/kas-18/current-integrated/multiroll-polling"
);
fn fixture(codec: &str) -> Fixture {
    let f = Fixture::new();
    for name in [
        "partition.state",
        "checkpoint-0000000000000007",
        "segment-0000000000000001.log",
        "segment-0000000000000003.log",
        "segment-0000000000000005.log",
        "segment-0000000000000006.log",
    ] {
        std::fs::copy(
            format!("{ROOT}/java-{codec}-multiroll-{name}"),
            f.0.join(name),
        )
        .unwrap();
    }
    f
}
pub(super) fn rewrite(image: &[u8], id: u16, replacement: &[u8]) -> Vec<u8> {
    let mut out = image[..112].to_vec();
    let mut at = 112;
    while at < image.len() {
        let field = u16::from_le_bytes(image[at..at + 2].try_into().unwrap());
        let n = u32::from_le_bytes(image[at + 4..at + 8].try_into().unwrap()) as usize;
        if field == id {
            out.extend_from_slice(&image[at..at + 4]);
            out.extend_from_slice(&(replacement.len() as u32).to_le_bytes());
            out.extend_from_slice(replacement);
        } else {
            out.extend_from_slice(&image[at..at + 8 + n]);
        }
        at += 8 + n;
    }
    let mut header = crate::codec::envelope::SnapshotHeader::decode(&out[..112], 1 << 24).unwrap();
    header.payload_length = (out.len() - 112) as u64;
    header.payload_crc = crc32c::crc32c(&out[112..]);
    header
        .encode((&mut out[..112]).try_into().unwrap(), 1 << 24)
        .unwrap();
    out
}
pub(super) fn field(image: &[u8], id: u16) -> &[u8] {
    let mut at = 112;
    loop {
        let n = u32::from_le_bytes(image[at + 4..at + 8].try_into().unwrap()) as usize;
        if u16::from_le_bytes(image[at..at + 2].try_into().unwrap()) == id {
            return &image[at + 8..at + 8 + n];
        }
        at += 8 + n;
    }
}
fn install_cp(f: &Fixture, cp: &[u8]) {
    std::fs::write(f.0.join("checkpoint-0000000000000007"), cp).unwrap();
    let state = std::fs::read(f.0.join("partition.state")).unwrap();
    let mut reference = field(&state, 5).to_vec();
    reference[32..64].copy_from_slice(&Sha256::digest(cp));
    std::fs::write(f.0.join("partition.state"), rewrite(&state, 5, &reference)).unwrap();
}
#[test]
fn real_stable_close_reopen_checkpoint_state_and_expired_producers() {
    for codec in ["none", "lz4"] {
        for expired in [false, true] {
            let f = fixture(codec);
            if expired {
                let cp = std::fs::read(f.0.join("checkpoint-0000000000000007")).unwrap();
                let cp = rewrite(&cp, 5, &0u32.to_le_bytes());
                let hash: [u8; 32] = Sha256::digest(&cp).into();
                std::fs::write(f.0.join("checkpoint-0000000000000007"), &cp).unwrap();
                let state = std::fs::read(f.0.join("partition.state")).unwrap();
                let mut at = 112;
                loop {
                    let n = u32::from_le_bytes(state[at + 4..at + 8].try_into().unwrap()) as usize;
                    if u16::from_le_bytes(state[at..at + 2].try_into().unwrap()) == 5 {
                        let mut reference = state[at + 8..at + 8 + n].to_vec();
                        reference[32..64].copy_from_slice(&hash);
                        std::fs::write(f.0.join("partition.state"), rewrite(&state, 5, &reference))
                            .unwrap();
                        break;
                    }
                    at += 8 + n;
                }
            }
            // Two independent owner/root lifetimes open the same durable files.
            for boot in [1, 2] {
                check(
                    &f.0,
                    boot,
                    7,
                    boot,
                    move |ctx, io, root, owner, _| async move {
                        let receipt = io.root_directory(&root).map_err(error)?;
                        let dir = receipt
                            .wait()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .map_err(error)?;
                        receipt.validate_owner(&ctx).map_err(error)?;
                        drop(receipt);
                        let result = replay_stable(
                            owner,
                            io,
                            &dir,
                            Origin {
                                epoch: 7,
                                broker_time: 0,
                            },
                        )
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                        let w = result.workspace();
                        let a = w.anchor().map_err(error)?;
                        assert_eq!((a.l, a.c, a.leader_epoch), (0, 9, 7));
                        assert_eq!(w.producer_len().unwrap(), usize::from(!expired));
                        assert_eq!(w.epoch_len().unwrap(), 1);
                        if !expired {
                            let p = w.producer(42).unwrap().unwrap();
                            assert_eq!((p.epoch, p.next_sequence, p.activity_revision), (2, 7, 3));
                            assert_eq!(p.ranges().count(), 3);
                        }
                        assert!(result.accounted());
                        assert_eq!(result.imported(), 6);
                        assert_eq!(result.state().header().revision, 11);
                        assert_eq!(result.checkpoint().header().revision, 3);
                        Ok(())
                    },
                );
            }
        }
    }
}
#[test]
fn missing_required_and_complete_corrupt_sources_refuse_without_mutation() {
    for damage in 0..9 {
        let f = fixture("none");
        let name = match damage {
            0 => "partition.state",
            1 => "checkpoint-0000000000000007",
            2 | 8 => "segment-0000000000000006.log",
            7 => "segment-0000000000000005.log",
            _ => "segment-0000000000000001.log",
        };
        if damage <= 2 || damage == 7 {
            std::fs::remove_file(f.0.join(name)).unwrap();
        } else {
            let mut image = std::fs::read(f.0.join(name)).unwrap();
            match damage {
                3 => image[200] ^= 1,
                4 => image.truncate(image.len() - 1),
                5 => image[0] ^= 1,
                8 => image.push(0),
                _ => image[176] ^= 1,
            }
            std::fs::write(f.0.join(name), image).unwrap();
        }
        let before = std::fs::read(f.0.join(name)).ok();
        check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            assert!(
                replay_stable(
                    owner,
                    io,
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0
                    }
                )
                .map_err(error)?
                .await
                .is_err()
            );
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join(name)).ok(), before);
    }
}

#[test]
fn retained_prefix_deletion_and_expired_checkpoint_do_not_resurrect_producers() {
    for deleted in [1, 2] {
        let f = fixture("none");
        let l = i64::from(deleted) * 3;
        let cp = std::fs::read(f.0.join("checkpoint-0000000000000007")).unwrap();
        let cp = rewrite(&rewrite(&cp, 1, &l.to_le_bytes()), 5, &0u32.to_le_bytes());
        install_cp(&f, &cp);
        let state = std::fs::read(f.0.join("partition.state")).unwrap();
        let old = field(&state, 4);
        let mut rows = (4u32 - deleted as u32).to_le_bytes().to_vec();
        rows.extend_from_slice(&old[4 + deleted as usize * 48..]);
        let state = rewrite(&rewrite(&state, 4, &rows), 2, &l.to_le_bytes());
        std::fs::write(f.0.join("partition.state"), state).unwrap();
        for generation in [1, 3].into_iter().take(deleted as usize) {
            std::fs::remove_file(f.0.join(format!("segment-{generation:016x}.log"))).unwrap();
        }
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            let result = replay_stable(
                owner,
                io,
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await
            .map_err(error)?;
            assert_eq!(
                (
                    result.workspace().anchor().unwrap().l,
                    result.workspace().anchor().unwrap().c
                ),
                (l, 9)
            );
            assert_eq!(result.workspace().producer_len().unwrap(), 0);
            assert_eq!(result.workspace().epoch_len().unwrap(), 1);
            Ok(())
        });
    }
}

pub(super) fn active_group_fixture() -> (Fixture, Vec<u8>) {
    active_group_fixture_for("none")
}
pub(super) fn active_group_fixture_for(codec: &str) -> (Fixture, Vec<u8>) {
    use crate::codec::envelope::{CommitSeal, FrameHeader, FrameKind, PartitionCommand};
    let f = fixture(codec);
    let mut group = std::fs::read(f.0.join("segment-0000000000000005.log")).unwrap();
    let active = std::fs::read(f.0.join("segment-0000000000000006.log")).unwrap();
    group[..160].copy_from_slice(&active);
    let native = 192;
    group[native..native + 8].copy_from_slice(&9i64.to_be_bytes());
    group[native + 53..native + 57].copy_from_slice(&7i32.to_be_bytes());
    let native_end = native
        + FrameHeader::decode(&group[160..192], 1 << 20)
            .unwrap()
            .payload_length as usize;
    let native_crc = crc32c::crc32c(&group[native + 21..native_end]);
    group[native + 17..native + 21].copy_from_slice(&native_crc.to_be_bytes());
    let PartitionCommand::ProducerActivity {
        assigned_broker_time_ms: previous_time,
        ..
    } = PartitionCommand::decode(&group[native_end + 32..native_end + 80]).unwrap()
    else {
        panic!("real predecessor activity command")
    };
    let command = PartitionCommand::ProducerActivity {
        producer_id: 42,
        epoch: 2,
        batch_base_offset: 9,
        batch_last_offset: 11,
        activity_revision: 4,
        assigned_broker_time_ms: previous_time.checked_add(1).unwrap(),
    };
    command
        .encode(&mut group[native_end + 32..native_end + 80])
        .unwrap();
    let seal_at = native_end + 80;
    let mut seal = CommitSeal::decode(&group[seal_at + 32..]).unwrap();
    seal.previous_c = 9;
    seal.next_c = 12;
    seal.group_sequence = 5;
    seal.encode((&mut group[seal_at + 32..]).try_into().unwrap())
        .unwrap();
    crate::storage::source_replay::tests::repair(&mut group);
    assert_eq!(
        FrameHeader::decode(&group[160..192], 1 << 20).unwrap().kind,
        FrameKind::Native
    );
    let expected = group[native..native_end].to_vec();
    std::fs::write(f.0.join("segment-0000000000000006.log"), &group).unwrap();
    (f, expected)
}
#[test]
fn complete_active_group_with_unknown_prior_reply_is_adopted_and_read_back_exactly() {
    let (f, expected) = active_group_fixture();
    for boot in [1, 2] {
        let expected = expected.clone();
        check(&f.0, boot, 7, boot, move |ctx, io, root, owner, _| {
            let expected = expected.clone();
            async move {
                let receipt = io.root_directory(&root).map_err(error)?;
                let dir = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                receipt.validate_owner(&ctx).map_err(error)?;
                drop(receipt);
                let mut result = replay_stable(
                    owner,
                    io.clone(),
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?
                .await
                .map_err(error)?;
                let p = result.workspace().producer(42).unwrap().unwrap();
                assert_eq!(result.workspace().anchor().unwrap().c, 12);
                assert_eq!(
                    (p.next_sequence, p.activity_revision, p.ranges().count()),
                    (10, 4, 4)
                );
                let bytes = result
                    .read_source(3, 192, 2160)
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(bytes.as_slice(), expected);
                Ok(())
            }
        });
    }
}
#[test]
fn checkpoint_and_complete_crc_valid_structural_damage_refuse() {
    for damage in 0..5 {
        let f = fixture("none");
        if damage < 2 {
            let mut cp = std::fs::read(f.0.join("checkpoint-0000000000000007")).unwrap();
            if damage == 0 {
                cp[112..114].copy_from_slice(&99u16.to_le_bytes());
            } else {
                let source = field(&cp, 3).to_vec();
                let mut bad = source.clone();
                bad[8..16].copy_from_slice(&5u64.to_le_bytes());
                cp = rewrite(&cp, 3, &bad);
            }
            let mut header =
                crate::codec::envelope::SnapshotHeader::decode(&cp[..112], 1 << 24).unwrap();
            header.payload_crc = crc32c::crc32c(&cp[112..]);
            header
                .encode((&mut cp[..112]).try_into().unwrap(), 1 << 24)
                .unwrap();
            install_cp(&f, &cp);
        } else {
            let path = f.0.join("segment-0000000000000005.log");
            let mut image = std::fs::read(&path).unwrap();
            if damage == 2 {
                image[192 + 57..192 + 61].copy_from_slice(&0i32.to_be_bytes());
                let crc = crc32c::crc32c(&image[192 + 21..2352]);
                image[192 + 17..192 + 21].copy_from_slice(&crc.to_be_bytes());
            } else if damage == 3 {
                image[160 + 16..160 + 24].copy_from_slice(&1u64.to_le_bytes());
            } else {
                image[2352 + 32 + 2] ^= 1;
            }
            crate::storage::source_replay::tests::repair(&mut image);
            std::fs::write(path, image).unwrap();
        }
        check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            assert!(
                replay_stable(
                    owner,
                    io,
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0
                    }
                )
                .map_err(error)?
                .await
                .is_err()
            );
            Ok(())
        });
    }
}

#[test]
fn entry_pressure_and_unpolled_drop_refund_exactly_without_open_or_disk_import() {
    for pressure in [false, true] {
        let f = fixture("none");
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            let pool = ctx.memory().pool(Pool::Checkpoint);
            let baseline = pool.used();
            let hold = if pressure {
                let limit = pool.limit();
                Some(
                    pool.try_reserve(Capacity::new(
                        limit.bytes - baseline.bytes,
                        limit.items - baseline.items,
                    ))
                    .unwrap(),
                )
            } else {
                None
            };
            let before = pool.used();
            let future = replay_stable(
                owner,
                io,
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            );
            if pressure {
                assert!(future.is_err());
            } else {
                let future = future.map_err(error)?;
                assert!(pool.used().bytes > before.bytes);
                drop(future);
            }
            assert_eq!(pool.used(), before);
            assert_eq!(ctx.disk().ordinary_used(), Capacity::ZERO);
            drop(hold);
            assert_eq!(pool.used(), baseline);
            Ok(())
        });
    }
}
#[test]
fn entered_replay_cancellation_retires_real_import_and_returns_no_result() {
    use crate::resources::Count;
    use std::task::Poll;
    let f = fixture("none");
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        let receipt = io.root_directory(&root).map_err(error)?;
        let dir = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        receipt.validate_owner(&ctx).map_err(error)?;
        drop(receipt);
        let before = ctx.memory().pool(Pool::Checkpoint).used();
        let mut future = Box::pin(
            replay_stable(
                owner,
                io,
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?,
        );
        std::future::poll_fn(|cx| {
            assert!(matches!(future.as_mut().poll(cx), Poll::Pending));
            Poll::Ready(())
        })
        .await;
        drop(future);
        for _ in 0..1024 {
            ctx.reap_bounded().map_err(error)?;
            turn().await;
        }
        assert_eq!(ctx.counts().budget(Count::FileJobs).used().items, 0);
        assert_eq!(ctx.snapshot().helpers.outstanding, 0);
        assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), before);
        Ok(())
    });
}

#[test]
fn retained_provisional_sequence_cannot_bypass_checkpoint_or_terminal_anchors() {
    use crate::codec::envelope::CommitSeal;
    for matching_terminal in [false, true] {
        let f = fixture("none");
        let cp = std::fs::read(f.0.join("checkpoint-0000000000000007")).unwrap();
        install_cp(&f, &rewrite(&cp, 1, &6i64.to_le_bytes()));
        let state = std::fs::read(f.0.join("partition.state")).unwrap();
        let inventory = field(&state, 4);
        let mut rows = 2u32.to_le_bytes().to_vec();
        rows.extend_from_slice(&inventory[4 + 96..]);
        if matching_terminal {
            rows[4 + 40..4 + 48].copy_from_slice(&5u64.to_le_bytes());
        }
        let state = rewrite(&rewrite(&state, 4, &rows), 2, &6i64.to_le_bytes());
        std::fs::write(f.0.join("partition.state"), state).unwrap();
        for generation in [1, 3] {
            std::fs::remove_file(f.0.join(format!("segment-{generation:016x}.log"))).unwrap();
        }
        let path = f.0.join("segment-0000000000000005.log");
        let mut source = std::fs::read(&path).unwrap();
        let mut seal = CommitSeal::decode(&source[2464..]).unwrap();
        seal.group_sequence = 5;
        seal.encode((&mut source[2464..]).try_into().unwrap())
            .unwrap();
        crate::storage::source_replay::tests::repair(&mut source);
        std::fs::write(path, source).unwrap();
        check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            assert!(
                replay_stable(
                    owner,
                    io,
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0
                    }
                )
                .map_err(error)?
                .await
                .is_err()
            );
            Ok(())
        });
    }
}

#[test]
fn long_required_history_recovers_below_cached_handle_limit_and_retires_on_drop() {
    use crate::storage::creation::tests::check_with_config;
    use crate::{config::BrokerConfig, resources::Count};
    let f = long_fixture();
    let mut config = BrokerConfig {
        shards: 1,
        ..Default::default()
    };
    config.limits.cached_file_handles = 5;
    check_with_config(
        &f.0,
        1,
        7,
        1,
        config,
        |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            assert_eq!(ctx.counts().budget(Count::CachedFiles).used().items, 2);
            let before = ctx.memory().pool(Pool::Checkpoint).used();
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used().items;
            let result = replay_stable(
                owner,
                io,
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await
            .map_err(error)?;
            assert_eq!(result.workspace().anchor().unwrap().c, 12);
            assert_eq!(ctx.counts().budget(Count::CachedFiles).used().items, 5);
            assert!(
                ctx.counts()
                    .budget(Count::CachedFiles)
                    .snapshot()
                    .high_water
                    .items
                    <= 5
            );
            assert!(ctx.counts().budget(Count::FileDescriptors).used().items <= descriptors + 3);
            let physical = ctx.disk().ordinary_used();
            assert_eq!(physical.items, 8);
            drop(result);
            let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while ctx.memory().pool(Pool::Checkpoint).used() != before
                || ctx.counts().budget(Count::CachedFiles).used().items != 2
                || ctx.counts().budget(Count::FileJobs).used().items != 0
                || ctx.snapshot().helpers.outstanding != 0
            {
                assert!(std::time::Instant::now() < end);
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().ordinary_used(), physical);
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used().items,
                descriptors
            );
            Ok(())
        },
    );
}

fn long_fixture() -> Fixture {
    use crate::codec::envelope::{
        CommitSeal, FrameHeader, FrameKind, PartitionCommand, SegmentHeader,
    };
    let f = fixture("none");
    // Split two independently sealed real groups into two sources.
    let first = std::fs::read(f.0.join("segment-0000000000000001.log")).unwrap();
    let mut second = first[..160].to_vec();
    let mut header = SegmentHeader::decode(&second).unwrap();
    header.generation = 2;
    header.predecessor_generation = 1;
    header
        .encode((&mut second[..]).try_into().unwrap())
        .unwrap();
    second.extend_from_slice(&first[320..]);
    let mut at = 160;
    let mut ordinal = 0u64;
    while at < second.len() {
        let frame = FrameHeader::decode(&second[at..at + 32], 1 << 20).unwrap();
        second[at + 16..at + 24].copy_from_slice(&ordinal.to_le_bytes());
        if frame.kind == FrameKind::CommitSeal {
            let mut seal = CommitSeal::decode(&second[at + 32..]).unwrap();
            seal.previous_seal_end = 160;
            seal.first_frame_ordinal = 0;
            seal.seal_end -= 160;
            seal.encode((&mut second[at + 32..]).try_into().unwrap())
                .unwrap();
        }
        at += 32 + frame.payload_length as usize;
        ordinal += 1u64;
    }
    crate::storage::source_replay::tests::repair(&mut second);
    std::fs::write(f.0.join("segment-0000000000000001.log"), &first[..320]).unwrap();
    std::fs::write(f.0.join("segment-0000000000000002.log"), second).unwrap();
    let path = f.0.join("segment-0000000000000003.log");
    let mut third = std::fs::read(&path).unwrap();
    let mut header = SegmentHeader::decode(&third[..160]).unwrap();
    header.predecessor_generation = 2;
    header
        .encode((&mut third[..160]).try_into().unwrap())
        .unwrap();
    std::fs::write(path, third).unwrap();
    // Complete the real unknown-reply native group in gen6 and add successor Active.
    let mut group = std::fs::read(f.0.join("segment-0000000000000005.log")).unwrap();
    let active = std::fs::read(f.0.join("segment-0000000000000006.log")).unwrap();
    group[..160].copy_from_slice(&active);
    group[192..200].copy_from_slice(&9i64.to_be_bytes());
    group[245..249].copy_from_slice(&7i32.to_be_bytes());
    let crc = crc32c::crc32c(&group[213..2352]);
    group[209..213].copy_from_slice(&crc.to_be_bytes());
    PartitionCommand::ProducerActivity {
        producer_id: 42,
        epoch: 2,
        batch_base_offset: 9,
        batch_last_offset: 11,
        activity_revision: 4,
        assigned_broker_time_ms: 1791175173947,
    }
    .encode(&mut group[2384..2432])
    .unwrap();
    let mut seal = CommitSeal::decode(&group[2464..]).unwrap();
    seal.previous_c = 9;
    seal.next_c = 12;
    seal.group_sequence = 5;
    seal.encode((&mut group[2464..]).try_into().unwrap())
        .unwrap();
    crate::storage::source_replay::tests::repair(&mut group);
    std::fs::write(f.0.join("segment-0000000000000006.log"), group).unwrap();
    let mut active = active;
    let mut header = SegmentHeader::decode(&active).unwrap();
    header.generation = 8;
    header.base_offset = 12;
    header.predecessor_generation = 6;
    header.predecessor_c = 12;
    header
        .encode((&mut active[..]).try_into().unwrap())
        .unwrap();
    std::fs::write(f.0.join("segment-0000000000000008.log"), active).unwrap();
    let state = std::fs::read(f.0.join("partition.state")).unwrap();
    let old = field(&state, 4);
    let mut rows = 6u32.to_le_bytes().to_vec();
    let mut first = old[4..52].to_vec();
    first[24..32].copy_from_slice(&0i64.to_le_bytes());
    first[32..40].copy_from_slice(&320u64.to_le_bytes());
    first[40..48].copy_from_slice(&1u64.to_le_bytes());
    rows.extend(first);
    let mut second = old[4..52].to_vec();
    second[..8].copy_from_slice(&2u64.to_le_bytes());
    second[32..40].copy_from_slice(&2536u64.to_le_bytes());
    rows.extend(second);
    rows.extend_from_slice(&old[52..148]);
    let mut sealed = old[148..196].to_vec();
    sealed[16] = 3;
    sealed[24..32].copy_from_slice(&12i64.to_le_bytes());
    sealed[32..40].copy_from_slice(&2536u64.to_le_bytes());
    sealed[40..48].copy_from_slice(&5u64.to_le_bytes());
    rows.extend(sealed);
    let mut active = old[148..196].to_vec();
    active[..8].copy_from_slice(&8u64.to_le_bytes());
    active[8..16].copy_from_slice(&12i64.to_le_bytes());
    rows.extend(active);
    let state = rewrite(&state, 4, &rows); // Field3 is Active generation.
    let state = rewrite(
        &rewrite(&state, 1, &8u64.to_le_bytes()),
        3,
        &8u64.to_le_bytes(),
    );
    std::fs::write(f.0.join("partition.state"), state).unwrap();
    f
}

#[test]
fn partial_backing_allocation_refusal_retires_imported_state_exactly() {
    use crate::resources::Count;
    for fail_at in 0..4 {
        let f = fixture("none");
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            let before = ctx.memory().pool(Pool::Checkpoint).used();
            let cached = ctx.counts().budget(Count::CachedFiles).used();
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            ALLOCATION_FAILURE.with(|remaining| remaining.set(Some(fail_at)));
            let result = replay_stable(
                owner,
                io,
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await;
            ALLOCATION_FAILURE.with(|remaining| remaining.set(None));
            assert!(result.is_err());
            drop(result);
            let physical = ctx.disk().ordinary_used();
            assert!(physical.items >= 1);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while ctx.memory().pool(Pool::Checkpoint).used() != before
                || ctx.counts().budget(Count::CachedFiles).used() != cached
                || ctx.counts().budget(Count::FileJobs).used().items != 0
                || ctx.snapshot().helpers.outstanding != 0
            {
                assert!(std::time::Instant::now() < deadline);
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(
                ctx.counts().budget(Count::FileDescriptors).used(),
                descriptors
            );
            assert_eq!(ctx.disk().ordinary_used(), physical);
            Ok(())
        });
    }
}
#[test]
fn long_history_refusal_and_entered_cancellation_preserve_actual_retirement_bounds() {
    use crate::storage::creation::tests::check_with_config;
    use crate::{config::BrokerConfig, resources::Count};
    for cancel in [false, true] {
        let f = long_fixture();
        if !cancel {
            let path = f.0.join("segment-0000000000000006.log");
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[220] ^= 1;
            std::fs::write(path, bytes).unwrap();
        }
        let mut config = BrokerConfig {
            shards: 1,
            ..Default::default()
        };
        config.limits.cached_file_handles = 5;
        check_with_config(
            &f.0,
            1,
            7,
            1,
            config,
            move |ctx, io, root, owner, _| async move {
                let receipt = io.root_directory(&root).map_err(error)?;
                let dir = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                receipt.validate_owner(&ctx).map_err(error)?;
                drop(receipt);
                let before = ctx.memory().pool(Pool::Checkpoint).used();
                let cached = ctx.counts().budget(Count::CachedFiles).used();
                let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
                let mut future = Box::pin(
                    replay_stable(
                        owner,
                        io,
                        &dir,
                        Origin {
                            epoch: 7,
                            broker_time: 0,
                        },
                    )
                    .map_err(error)?,
                );
                if cancel {
                    std::future::poll_fn(|cx| {
                        assert!(future.as_mut().poll(cx).is_pending());
                        if ctx.disk().ordinary_used().items >= 5 {
                            std::task::Poll::Ready(())
                        } else {
                            cx.waker().wake_by_ref();
                            std::task::Poll::Pending
                        }
                    })
                    .await;
                    drop(future);
                } else {
                    assert!(future.await.is_err());
                }
                let physical = ctx.disk().ordinary_used();
                assert!(physical.items >= 5);
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while ctx.memory().pool(Pool::Checkpoint).used() != before
                    || ctx.counts().budget(Count::CachedFiles).used() != cached
                    || ctx.counts().budget(Count::FileJobs).used().items != 0
                    || ctx.snapshot().helpers.outstanding != 0
                {
                    assert!(std::time::Instant::now() < deadline);
                    ctx.reap_bounded().map_err(error)?;
                    turn().await;
                }
                assert!(
                    ctx.counts()
                        .budget(Count::CachedFiles)
                        .snapshot()
                        .high_water
                        .items
                        <= 5
                );
                assert_eq!(
                    ctx.counts().budget(Count::FileDescriptors).used(),
                    descriptors
                );
                assert_eq!(ctx.disk().ordinary_used(), physical);
                Ok(())
            },
        );
    }
}

fn sync_fixture(
    target: Option<(&str, crate::io::FixtureBarrier)>,
    gate: Option<crate::io::publication::FixturePublicationGate>,
    fail: bool,
) -> crate::io::FixtureReconciliation {
    crate::io::FixtureReconciliation {
        target: target.map(|(n, b)| (n.to_owned(), b)),
        gate,
        fail,
        panic: false,
        trace: Default::default(),
    }
}
struct SyncFixtureReset;
impl Drop for SyncFixtureReset {
    fn drop(&mut self) {
        crate::io::RECONCILIATION_FIXTURE.with(|f| *f.borrow_mut() = None);
    }
}
fn install_sync_fixture(fixture: crate::io::FixtureReconciliation) -> SyncFixtureReset {
    crate::io::RECONCILIATION_FIXTURE.with(|f| *f.borrow_mut() = Some(fixture.into_shared()));
    SyncFixtureReset
}

#[test]
fn recovered_d_c_requires_all_real_source_state_checkpoint_name_and_root_barriers() {
    use crate::io::FixtureBarrier;
    for codec in ["none", "lz4"] {
        let f = fixture(codec);
        let before: Vec<_> = std::fs::read_dir(&f.0)
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                (path.clone(), std::fs::read(path).unwrap())
            })
            .collect();
        check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let dir = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let fixture = sync_fixture(None, None, false);
            let trace = fixture.trace.clone();
            let _reset = install_sync_fixture(fixture);
            let recovered = replay_and_resynchronize_stable(
                owner,
                io,
                &dir,
                &[],
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await
            .map_err(error)?;
            assert_eq!(
                (
                    recovered.durable(),
                    recovered.replay().workspace().anchor().unwrap().c
                ),
                (9, 9)
            );
            assert_eq!(recovered.replay().state().header().revision, 11);
            assert_eq!(recovered.replay().checkpoint().header().revision, 3);
            assert_eq!(ctx.disk().ordinary_used().items, 6);
            let trace = trace.lock().unwrap();
            assert_eq!(trace.len(), 18);
            for name in [
                "segment-0000000000000001.log",
                "segment-0000000000000003.log",
                "segment-0000000000000005.log",
                "segment-0000000000000006.log",
                "partition.state",
                "checkpoint-0000000000000007",
            ] {
                assert_eq!(
                    trace
                        .iter()
                        .filter(|(n, b)| n == name && *b == FixtureBarrier::File)
                        .count(),
                    1
                );
                assert_eq!(
                    trace
                        .iter()
                        .filter(|(n, b)| n == name && *b == FixtureBarrier::Name)
                        .count(),
                    1
                );
            }
            assert_eq!(
                trace
                    .iter()
                    .filter(|(_, b)| *b == FixtureBarrier::Root)
                    .count(),
                6
            );
            Ok(())
        });
        for (path, bytes) in before {
            assert_eq!(std::fs::read(path).unwrap(), bytes);
        }
    }
}

#[test]
fn every_required_barrier_error_refuses_recovered_d_c_without_mutating_bytes() {
    use crate::io::FixtureBarrier;
    let mut targets = vec![("", FixtureBarrier::Root)];
    for name in [
        "segment-0000000000000001.log",
        "segment-0000000000000003.log",
        "segment-0000000000000005.log",
        "segment-0000000000000006.log",
        "partition.state",
        "checkpoint-0000000000000007",
    ] {
        targets.push((name, FixtureBarrier::File));
        targets.push((name, FixtureBarrier::Name));
    }
    for target in targets {
        let f = fixture("none");
        let state = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let dir = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let fixture = sync_fixture(Some(target), None, true);
            let trace = fixture.trace.clone();
            let _reset = install_sync_fixture(fixture);
            let recovered = replay_and_resynchronize_stable(
                owner,
                io.clone(),
                &dir,
                &[],
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await;
            assert!(
                matches!(recovered, Err(RecoveryError::Import(super::super::reconciliation_custody::ImportError::Io(crate::io::IoError::System(ref e)))) if e.raw_os_error() == Some(libc::EIO)),
                "target {target:?}, recovered {:?}, trace {:?}",
                recovered.as_ref().map(|_| ()),
                trace.lock().unwrap()
            );
            assert_eq!(
                trace.lock().unwrap().last(),
                Some(&(target.0.to_owned(), target.1)),
                "target {target:?}, recovered {:?}",
                recovered.as_ref().map(|_| ())
            );
            let physical = ctx.disk().ordinary_used();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while ctx.snapshot().helpers.outstanding != 0 || io.snapshot().jobs.current.items != 0 {
                assert!(std::time::Instant::now() < deadline);
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().ordinary_used(), physical);
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), state);
    }
}

#[test]
fn persisted_unobserved_active_group_qualifies_only_after_resync_and_restarts_exactly() {
    let (f, expected) = active_group_fixture();
    for boot in [1, 2] {
        let expected = expected.clone();
        check(&f.0, boot, 7, boot, move |ctx, io, root, owner, _| {
            let expected = expected.clone();
            async move {
                let r = io.root_directory(&root).map_err(error)?;
                let dir = r
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(r);
                let mut recovered = replay_and_resynchronize_stable(
                    owner,
                    io,
                    &dir,
                    &[],
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?
                .await
                .map_err(error)?;
                assert_eq!(recovered.durable(), 12);
                let p = recovered
                    .replay()
                    .workspace()
                    .producer(42)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    (p.next_sequence, p.activity_revision, p.ranges().count()),
                    (10, 4, 4)
                );
                assert_eq!(
                    recovered
                        .replay
                        .read_source(3, 192, 2160)
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .as_slice(),
                    expected
                );
                assert_eq!(ctx.disk().ordinary_used().items, 6);
                Ok(())
            }
        });
    }
}

#[test]
fn late_held_sync_drop_and_pressure_cannot_qualify_or_retire_accepted_custody() {
    use crate::{
        io::{FixtureBarrier, publication::FixturePublicationGate},
        resources::Count,
    };
    for cancel in [false, true] {
        let f = fixture("none");
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let dir = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let gate = FixturePublicationGate::new();
            let _reset = install_sync_fixture(sync_fixture(
                Some(("partition.state", FixtureBarrier::Name)),
                Some(gate.clone()),
                false,
            ));
            let before = ctx.memory().pool(Pool::Checkpoint).used();
            let cached = ctx.counts().budget(Count::CachedFiles).used();
            let mut future = Box::pin(
                replay_and_resynchronize_stable(
                    owner,
                    io.clone(),
                    &dir,
                    &[],
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?,
            );
            std::future::poll_fn(|cx| {
                assert!(future.as_mut().poll(cx).is_pending());
                if gate.entered() {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            assert_eq!(ctx.disk().ordinary_used().items, 6);
            assert_eq!(io.snapshot().sync_active, 1);
            let descriptors = ctx.counts().budget(Count::FileDescriptors).used();
            let physical = ctx.disk().ordinary_used();
            let pool = ctx.memory().pool(Pool::Native);
            let pressure = if cancel {
                None
            } else {
                Some(
                    pool.try_reserve(Capacity::new(pool.limit().bytes - pool.used().bytes, 0))
                        .unwrap(),
                )
            };
            if cancel {
                drop(future);
                for _ in 0..32 {
                    ctx.reap_bounded().map_err(error)?;
                    turn().await;
                }
                assert_eq!(io.snapshot().sync_active, 1);
                // Source/CP may retire, but the accepted state/root pins survive.
                assert!(ctx.counts().budget(Count::FileDescriptors).used().items >= 3);
                assert!(
                    ctx.counts().budget(Count::FileDescriptors).used().items <= descriptors.items
                );
            } else {
                gate.release();
                assert!(future.await.is_err());
            }
            gate.release();
            drop(pressure);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while ctx.memory().pool(Pool::Checkpoint).used() != before
                || ctx.counts().budget(Count::CachedFiles).used() != cached
                || io.snapshot().jobs.current.items != 0
                || ctx.snapshot().helpers.outstanding != 0
            {
                assert!(std::time::Instant::now() < deadline);
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().ordinary_used(), physical);
            Ok(())
        });
    }
}

#[test]
fn nested_ancestor_barriers_and_exact_directory_binding_gate_recovered_d_c() {
    use crate::io::FixtureBarrier;
    for target in [
        None,
        Some(FixtureBarrier::AncestorChild(0)),
        Some(FixtureBarrier::AncestorParent(0)),
        Some(FixtureBarrier::AncestorChild(1)),
        Some(FixtureBarrier::AncestorParent(1)),
    ] {
        let f = fixture("none");
        let files: Vec<_> = std::fs::read_dir(&f.0)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        std::fs::create_dir_all(f.0.join("a/b")).unwrap();
        for path in files {
            std::fs::rename(&path, f.0.join("a/b").join(path.file_name().unwrap())).unwrap();
        }
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let root_dir = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let r = io
                .open_descendant_directory(&root_dir, &["a", "b"])
                .map_err(error)?;
            let dir = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let fixture = sync_fixture(target.map(|b| ("", b)), None, target.is_some());
            let trace = fixture.trace.clone();
            let _reset = install_sync_fixture(fixture);
            let result = replay_and_resynchronize_stable(
                owner,
                io,
                &root_dir,
                &["a", "b"],
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await;
            if let Some(target) = target {
                assert!(result.is_err());
                assert_eq!(trace.lock().unwrap().last(), Some(&(String::new(), target)));
            } else {
                assert_eq!(result.map_err(error)?.durable(), 9);
                let trace = trace.lock().unwrap();
                for b in [
                    FixtureBarrier::AncestorChild(0),
                    FixtureBarrier::AncestorParent(0),
                    FixtureBarrier::AncestorChild(1),
                    FixtureBarrier::AncestorParent(1),
                ] {
                    assert_eq!(trace.iter().filter(|(_, barrier)| *barrier == b).count(), 6);
                }
                assert_eq!(trace.len(), 36);
            }
            ctx.validate(&ctx.token()).map_err(error)?;
            Ok(())
        });
    }
}

#[test]
fn six_source_resynchronization_preserves_five_cached_descriptor_bound() {
    use crate::{
        config::BrokerConfig, resources::Count, storage::creation::tests::check_with_config,
    };
    let f = long_fixture();
    let mut config = BrokerConfig {
        shards: 1,
        ..Default::default()
    };
    config.limits.cached_file_handles = 5;
    check_with_config(
        &f.0,
        1,
        7,
        1,
        config,
        |ctx, io, root, owner, _| async move {
            let r = io.root_directory(&root).map_err(error)?;
            let dir = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let recovered = replay_and_resynchronize_stable(
                owner,
                io,
                &dir,
                &[],
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await
            .map_err(error)?;
            assert_eq!(recovered.durable(), 12);
            assert_eq!(recovered.replay().imported(), 8);
            assert_eq!(ctx.disk().ordinary_used().items, 8);
            assert!(
                ctx.counts()
                    .budget(Count::CachedFiles)
                    .snapshot()
                    .high_water
                    .items
                    <= 5
            );
            Ok(())
        },
    );
}

const ACTIVE: &str = "segment-0000000000000006.log";
#[test]
fn active_crash_tails_truncate_sync_and_repeat_reopen_without_speculative_state() {
    use crate::codec::envelope::FrameHeader;
    for codec in ["none", "lz4"] {
        let (base, _) = active_group_fixture_for(codec);
        let group = std::fs::read(base.0.join(ACTIVE)).unwrap();
        let native_end = 192
            + FrameHeader::decode(&group[160..192], 1 << 20)
                .unwrap()
                .payload_length as usize;
        let seal = native_end + 80;
        // Every incomplete framing region and valid complete unsealed prefix.
        for cut in [
            161,
            191,
            192,
            193,
            native_end - 1,
            native_end,
            native_end + 1,
            native_end + 32,
            native_end + 79,
            seal,
            seal + 1,
            seal + 31,
            seal + 32,
            group.len() - 1,
        ] {
            let (f, _) = active_group_fixture_for(codec);
            std::fs::write(f.0.join(ACTIVE), &group[..cut]).unwrap();
            for boot in [1, 2] {
                let charged_bytes: u64 = std::fs::read_dir(&f.0)
                    .unwrap()
                    .map(|e| e.unwrap().metadata().unwrap().len())
                    .sum();
                check(
                    &f.0,
                    boot,
                    7,
                    boot,
                    move |ctx, io, root, owner, _| async move {
                        let receipt = io.root_directory(&root).map_err(error)?;
                        let dir = receipt
                            .wait()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .map_err(error)?;
                        drop(receipt);
                        let mut recovered = replay_and_resynchronize_stable(
                            owner,
                            io,
                            &dir,
                            &[],
                            &dir,
                            Origin {
                                epoch: 7,
                                broker_time: 0,
                            },
                        )
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                        assert_eq!(recovered.durable(), 9);
                        let p = recovered
                            .replay()
                            .workspace()
                            .producer(42)
                            .unwrap()
                            .unwrap();
                        assert_eq!(
                            (p.next_sequence, p.activity_revision, p.ranges().count()),
                            (7, 3, 3)
                        );
                        assert_eq!(
                            recovered
                                .replay
                                .read_source(3, 0, 160)
                                .map_err(error)?
                                .await
                                .map_err(error)?
                                .as_slice()
                                .len(),
                            160
                        );
                        assert!(
                            recovered
                                .replay
                                .read_source(3, 160, 1)
                                .map_err(error)?
                                .await
                                .is_err()
                        );
                        assert!(recovered.replay.accounted());
                        assert_eq!(ctx.disk().ordinary_used(), Capacity::new(charged_bytes, 6));
                        Ok(())
                    },
                );
                assert_eq!(std::fs::read(f.0.join(ACTIVE)).unwrap(), group[..160]);
            }
        }
    }
}

#[test]
fn valid_unknown_reply_group_before_short_tail_remains_exactly_adopted() {
    for codec in ["none", "lz4"] {
        let (f, expected) = active_group_fixture_for(codec);
        let prefix = std::fs::read(f.0.join(ACTIVE)).unwrap();
        let mut tail = prefix.clone();
        tail.extend_from_slice(b"KFR");
        std::fs::write(f.0.join(ACTIVE), tail).unwrap();
        for boot in [1, 2] {
            let expected = expected.clone();
            check(&f.0, boot, 7, boot, move |ctx, io, root, owner, _| {
                let expected = expected.clone();
                async move {
                    let receipt = io.root_directory(&root).map_err(error)?;
                    let dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let mut recovered = replay_and_resynchronize_stable(
                        owner,
                        io,
                        &dir,
                        &[],
                        &dir,
                        Origin {
                            epoch: 7,
                            broker_time: 0,
                        },
                    )
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                    assert_eq!(recovered.durable(), 12);
                    assert_eq!(
                        recovered
                            .replay()
                            .workspace()
                            .producer(42)
                            .unwrap()
                            .unwrap()
                            .next_sequence,
                        10
                    );
                    assert_eq!(
                        recovered
                            .replay
                            .read_source(3, 192, expected.len())
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .as_slice(),
                        expected
                    );
                    assert_eq!(ctx.disk().ordinary_used().items, 6);
                    Ok(())
                }
            });
            assert_eq!(std::fs::read(f.0.join(ACTIVE)).unwrap(), prefix);
        }
    }
}

#[test]
fn active_complete_damage_and_required_or_sealed_short_bytes_never_truncate() {
    use crate::codec::envelope::FrameHeader;
    for damage in 0..9 {
        let (f, _) = active_group_fixture();
        let mut image = std::fs::read(f.0.join(ACTIVE)).unwrap();
        let native_end = 192
            + FrameHeader::decode(&image[160..192], 1 << 20)
                .unwrap()
                .payload_length as usize;
        let mut name = ACTIVE;
        match damage {
            0 => image[200] ^= 1, // complete Native damage
            1 => {
                image[176..184].copy_from_slice(&1u64.to_le_bytes());
                image.truncate(193);
            } // impossible ordinal even if short
            2 => {
                image[168..176].copy_from_slice(&u64::MAX.to_le_bytes());
                image.truncate(193);
            }
            3 => {
                image[native_end] ^= 1;
                image.truncate(native_end + 80);
            } // valid unsealed Native then bad header
            4 => {
                image[native_end + 40] ^= 1;
                image.truncate(native_end + 80);
            } // complete unsealed command CRC damage
            5 => {
                let last = image.len() - 1;
                image[last] ^= 1;
            } // complete bad final seal
            6 => {
                name = "segment-0000000000000005.log";
                image = std::fs::read(f.0.join(name)).unwrap();
                image.pop();
            }
            7 => {
                name = "segment-0000000000000005.log";
                image = std::fs::read(f.0.join(name)).unwrap();
                image.push(0);
            }
            8 => {
                // The required CP is not yet reached: no fallback to Active header.
                let cp = std::fs::read(f.0.join("checkpoint-0000000000000007")).unwrap();
                let mut source = field(&cp, 3).to_vec();
                source[..8].copy_from_slice(&6u64.to_le_bytes());
                source[16..24].copy_from_slice(&(image.len() as u64).to_le_bytes());
                install_cp(&f, &rewrite(&cp, 3, &source));
                image.truncate(161);
            }
            _ => unreachable!(),
        }
        std::fs::write(f.0.join(name), &image).unwrap();
        for boot in [1, 2] {
            check(&f.0, boot, 7, boot, |_ctx, io, root, owner, _| async move {
                let receipt = io.root_directory(&root).map_err(error)?;
                let dir = receipt
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(receipt);
                assert!(
                    replay_and_resynchronize_stable(
                        owner,
                        io,
                        &dir,
                        &[],
                        &dir,
                        Origin {
                            epoch: 7,
                            broker_time: 0
                        }
                    )
                    .map_err(error)?
                    .await
                    .is_err()
                );
                Ok(())
            });
            assert_eq!(std::fs::read(f.0.join(name)).unwrap(), image);
        }
    }
}

#[test]
fn active_tail_truncate_and_sync_failures_never_qualify_recovery() {
    use crate::io::{FixtureBarrier, FixtureReconciliation};
    for barrier in [
        FixtureBarrier::Truncate,
        FixtureBarrier::Truncated,
        FixtureBarrier::File,
        FixtureBarrier::Name,
    ] {
        let (f, _) = active_group_fixture();
        let prefix = std::fs::read(f.0.join(ACTIVE)).unwrap();
        let mut image = prefix.clone();
        image.push(0);
        std::fs::write(f.0.join(ACTIVE), &image).unwrap();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(receipt);
            crate::io::RECONCILIATION_FIXTURE.with(|f| {
                *f.borrow_mut() = Some(
                    FixtureReconciliation {
                        target: Some((ACTIVE.to_owned(), barrier)),
                        gate: None,
                        fail: true,
                        panic: false,
                        trace: Default::default(),
                    }
                    .into_shared(),
                )
            });
            let result = replay_and_resynchronize_stable(
                owner,
                io,
                &dir,
                &[],
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await;
            crate::io::RECONCILIATION_FIXTURE.with(|f| *f.borrow_mut() = None);
            assert!(result.is_err());
            assert_eq!(ctx.disk().ordinary_used().items, 6);
            Ok(())
        });
        assert_eq!(
            std::fs::read(f.0.join(ACTIVE)).unwrap().as_slice(),
            if barrier == FixtureBarrier::Truncate {
                image.as_slice()
            } else {
                prefix.as_slice()
            }
        );
        // A fresh owner inspects the actual unknown-outcome image and synchronizes.
        check(&f.0, 2, 7, 2, |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(receipt);
            let recovered = replay_and_resynchronize_stable(
                owner,
                io,
                &dir,
                &[],
                &dir,
                Origin {
                    epoch: 7,
                    broker_time: 0,
                },
            )
            .map_err(error)?
            .await
            .map_err(error)?;
            assert_eq!(recovered.durable(), 12);
            assert_eq!(ctx.disk().ordinary_used().items, 6);
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join(ACTIVE)).unwrap(), prefix);
    }
}

#[test]
fn held_truncation_drop_and_pressure_keep_actual_custody() {
    use crate::{
        io::{FixtureBarrier, publication::FixturePublicationGate},
        resources::Count,
    };
    use std::{future::Future, task::Poll};
    for mode in 0..2 {
        let (f, _) = active_group_fixture();
        let prefix = std::fs::read(f.0.join(ACTIVE)).unwrap();
        let mut image = prefix.clone();
        image.push(0);
        std::fs::write(f.0.join(ACTIVE), &image).unwrap();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(receipt);
            let gate = FixturePublicationGate::new();
            let fixture = sync_fixture(
                Some((ACTIVE, FixtureBarrier::Truncated)),
                Some(gate.clone()),
                false,
            );
            let _reset = install_sync_fixture(fixture);
            let before = ctx.memory().pool(Pool::Checkpoint).used();
            let cached = ctx.counts().budget(Count::CachedFiles).used();
            let mut future = Box::pin(
                replay_and_resynchronize_stable(
                    owner,
                    io.clone(),
                    &dir,
                    &[],
                    &dir,
                    Origin {
                        epoch: 7,
                        broker_time: 0,
                    },
                )
                .map_err(error)?,
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            std::future::poll_fn(|cx| {
                assert!(std::time::Instant::now() < deadline);
                assert!(future.as_mut().poll(cx).is_pending());
                if gate.entered() {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            assert_eq!(io.snapshot().sync_active, 1);
            let physical = ctx.disk().ordinary_used();
            assert_eq!(physical.items, 6);
            let pressure = if mode == 1 {
                let pool = ctx.memory().pool(Pool::Native);
                Some(
                    pool.try_reserve(Capacity::new(pool.limit().bytes - pool.used().bytes, 0))
                        .unwrap(),
                )
            } else {
                None
            };
            if mode == 0 {
                drop(future);
                for _ in 0..32 {
                    ctx.reap_bounded().map_err(error)?;
                    turn().await;
                }
                assert_eq!(io.snapshot().sync_active, 1);
                assert!(ctx.counts().budget(Count::FileDescriptors).used().items >= 3);
            } else {
                gate.release();
                assert!(future.await.is_err());
            }
            gate.release();
            drop(pressure);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while ctx.memory().pool(Pool::Checkpoint).used() != before
                || ctx.counts().budget(Count::CachedFiles).used() != cached
                || io.snapshot().jobs.current.items != 0
                || ctx.snapshot().helpers.outstanding != 0
            {
                assert!(std::time::Instant::now() < deadline);
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().ordinary_used(), physical);
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join(ACTIVE)).unwrap(), prefix);
    }
}

#[path = "artifact_tests.rs"]
mod artifacts;

#[test]
fn coordinator_recovery_refuses_checkpoint_anchor_without_snapshot() {
    let f = fixture("none");
    let original_state = std::fs::read(f.0.join("partition.state")).unwrap();
    let original_checkpoint = std::fs::read(f.0.join("checkpoint-0000000000000007")).unwrap();
    check(&f.0, 1, 7, 1, |ctx, io, root, owner, _| async move {
        owner.install_fixture_role(true, 1).map_err(error)?;
        let receipt = io.root_directory(&root).map_err(error)?;
        let dir = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(receipt);
        let result = replay_stable(
            owner,
            io,
            &dir,
            Origin {
                epoch: 7,
                broker_time: 0,
            },
        )
        .map_err(error)?
        .await;
        assert!(matches!(
            result,
            Err(RecoveryError::Source(
                crate::storage::source_replay::ReplayError::Damage
            ))
        ));
        assert_eq!(
            ctx.counts()
                .budget(crate::resources::Count::Groups)
                .used()
                .items,
            0
        );
        for count in [
            crate::resources::Count::Members,
            crate::resources::Count::Offsets,
        ] {
            assert_eq!(ctx.counts().budget(count).used().items, 0);
        }
        Ok(())
    });
    assert_eq!(
        std::fs::read(f.0.join("partition.state")).unwrap(),
        original_state
    );
    assert_eq!(
        std::fs::read(f.0.join("checkpoint-0000000000000007")).unwrap(),
        original_checkpoint
    );
}
