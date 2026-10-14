use super::super::tests::{active_group_fixture_for, field, rewrite};
use super::*;
use crate::{
    runtime::WorkerError,
    storage::creation::tests::{Fixture, check},
};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn pending_fixture() -> Fixture {
    pending_fixture_for("none")
}
fn pending_fixture_for(codec: &str) -> Fixture {
    let (f, _) = active_group_fixture_for(codec);
    let state = std::fs::read(f.0.join("partition.state")).unwrap();
    let mut inventory = field(&state, 4).to_vec();
    inventory[..4].copy_from_slice(&5u32.to_le_bytes());
    let old = 4 + 3 * 48;
    inventory[old + 16..old + 24].copy_from_slice(&3u64.to_le_bytes());
    inventory[old + 24..old + 32].copy_from_slice(&12i64.to_le_bytes());
    inventory[old + 32..old + 40].copy_from_slice(
        &(std::fs::metadata(f.0.join("segment-0000000000000006.log"))
            .unwrap()
            .len())
        .to_le_bytes(),
    );
    inventory[old + 40..old + 48].copy_from_slice(&5u64.to_le_bytes());
    for value in [8u64, 12, 1, u64::MAX, 0, 0] {
        inventory.extend_from_slice(&value.to_le_bytes());
    }
    let mut pending = vec![91u8; 16];
    for value in [6u64, 8, 12, 12] {
        pending.extend_from_slice(&value.to_le_bytes());
    }
    let mut state = rewrite(&state, 1, &8u64.to_le_bytes());
    state = rewrite(&state, 3, &0u64.to_le_bytes());
    state = rewrite(&state, 4, &inventory);
    state = rewrite(&state, 8, &pending);
    let mut header =
        crate::codec::envelope::SnapshotHeader::decode(&state[..112], 1 << 24).unwrap();
    header.revision = 12;
    header
        .encode((&mut state[..112]).try_into().unwrap(), 1 << 24)
        .unwrap();
    std::fs::write(f.0.join("partition.state"), state).unwrap();
    f
}
fn existing_fixture_for(codec: &str) -> Fixture {
    let f = pending_fixture_for(codec);
    let id = crate::storage::creation::tests::definition().identity;
    let header = SegmentHeader {
        identity: id,
        leader_epoch: 7,
        generation: 8,
        base_offset: 12,
        predecessor_generation: 6,
        predecessor_c: 12,
    };
    let mut bytes = [0; 160];
    header.encode(&mut bytes).unwrap();
    std::fs::write(f.0.join("segment-0000000000000008.log"), bytes).unwrap();
    f
}
fn existing_fixture() -> Fixture {
    existing_fixture_for("none")
}
// Independent TLV/frontier oracle: no live CPU encoder or publication declaration.
fn active_image(before: &[u8]) -> Vec<u8> {
    let mut rows = field(before, 4).to_vec();
    let n = rows.len();
    rows[n - 32..n - 24].copy_from_slice(&2u64.to_le_bytes());
    let expected = rewrite(&rewrite(before, 3, &8u64.to_le_bytes()), 4, &rows);
    let mut expected = rewrite(&expected, 8, &[]);
    let mut h = crate::codec::envelope::SnapshotHeader::decode(&expected[..112], 1 << 24).unwrap();
    h.revision = 13;
    h.encode((&mut expected[..112]).try_into().unwrap(), 1 << 24)
        .unwrap();
    expected
}
async fn directory(
    ctx: &crate::runtime::ShardContext,
    io: &Rc<IoAdapter>,
    root: &crate::storage::root::RootLease,
) -> std::result::Result<DirectoryHandle, WorkerError> {
    let r = io.root_directory(root).map_err(error)?;
    let d = r
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    r.validate_owner(ctx).map_err(error)?;
    Ok(d)
}
#[test]
fn absent_successor_resumes_exact_intent_and_reopens_stable_with_newer_owner_epoch() {
    for codec in ["none", "lz4"] {
        let f = pending_fixture_for(codec);
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let result = resume_absent_successor(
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
                (result.generation, result.state_revision, result.operation),
                (8, 13, [91; 16])
            );
            let anchor = result.intent_replay.workspace.anchor().map_err(error)?;
            assert_eq!((anchor.l, anchor.c, anchor.leader_epoch), (0, 12, 7));
            let p = result
                .intent_replay
                .workspace
                .producer(42)
                .unwrap()
                .unwrap();
            assert_eq!(
                (p.next_sequence, p.activity_revision, p.ranges().count()),
                (10, 4, 4)
            );
            assert_eq!(result.successor.disk().charge().bytes, 160);
            assert!(result.active_state.disk().charge().bytes > 112);
            Ok(())
        });
        let active = std::fs::read(f.0.join("partition.state")).unwrap();
        assert_eq!(field(&active, 1), field(&before, 1));
        assert_eq!(field(&active, 3), &8u64.to_le_bytes());
        assert_eq!(field(&active, 5), field(&before, 5));
        assert_eq!(field(&active, 6), field(&before, 6));
        assert_eq!(field(&active, 8), &[]);
        let mut expected_rows = field(&before, 4).to_vec();
        let n = expected_rows.len();
        expected_rows[n - 32..n - 24].copy_from_slice(&2u64.to_le_bytes());
        assert_eq!(field(&active, 4), expected_rows);
        // Complete-byte oracle uses independent TLV replacement, not the live
        // roll serializer or its CPU declarations.
        let expected = rewrite(&rewrite(&before, 3, &8u64.to_le_bytes()), 4, &expected_rows);
        let mut expected = rewrite(&expected, 8, &[]);
        let mut envelope =
            crate::codec::envelope::SnapshotHeader::decode(&expected[..112], 1 << 24).unwrap();
        envelope.revision = 13;
        envelope
            .encode((&mut expected[..112]).try_into().unwrap(), 1 << 24)
            .unwrap();
        assert_eq!(active, expected);
        let header = std::fs::read(f.0.join("segment-0000000000000008.log")).unwrap();
        let id = crate::storage::creation::tests::definition().identity;
        let header = SegmentHeader::decode_for(&header, id).unwrap();
        assert_eq!(
            (
                header.generation,
                header.base_offset,
                header.predecessor_generation,
                header.predecessor_c,
                header.leader_epoch
            ),
            (8, 12, 6, 12, 7)
        );
        check(&f.0, 3, 9, 3, |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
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
            .await
            .map_err(error)?;
            assert_eq!(result.durable(), 12);
            assert!(result.replay().accounted());
            Ok(())
        });
    }
}
#[test]
fn absent_resume_refuses_missing_required_active_existing_successor_and_changed_intent() {
    for damage in 0..6 {
        let f = pending_fixture();
        match damage {
            0 => {
                std::fs::remove_file(f.0.join("segment-0000000000000005.log")).unwrap();
            }
            1 => {
                std::fs::write(f.0.join("segment-0000000000000008.log"), b"conflict").unwrap();
            }
            2 => {
                let s = std::fs::read(f.0.join("partition.state")).unwrap();
                let mut p = field(&s, 8).to_vec();
                p[32..40].copy_from_slice(&13i64.to_le_bytes());
                std::fs::write(f.0.join("partition.state"), rewrite(&s, 8, &p)).unwrap();
            }
            3 => {
                let s = std::fs::read(f.0.join("partition.state")).unwrap();
                std::fs::write(
                    f.0.join("partition.state"),
                    rewrite(&s, 1, &9u64.to_le_bytes()),
                )
                .unwrap();
            }
            4 => {
                let s = std::fs::read(f.0.join("partition.state")).unwrap();
                let mut rows = field(&s, 4).to_vec();
                let n = rows.len();
                rows[n - 32..n - 24].copy_from_slice(&2u64.to_le_bytes());
                let s = rewrite(&rewrite(&s, 8, &[]), 3, &8u64.to_le_bytes());
                std::fs::write(f.0.join("partition.state"), rewrite(&s, 4, &rows)).unwrap();
            }
            _ => {
                let s = std::fs::read(f.0.join("segment-0000000000000006.log")).unwrap();
                let mut s = s;
                s[200] ^= 1;
                std::fs::write(f.0.join("segment-0000000000000006.log"), s).unwrap();
            }
        }
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            assert!(
                resume_absent_successor(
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
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
        if damage != 1 {
            assert!(!f.0.join("segment-0000000000000008.log").exists());
        }
    }
}

use crate::io::publication::{
    FixturePublicationBoundary as Boundary, FixturePublicationFault as Fault,
    FixturePublicationGate as Gate,
};
struct Release(Gate);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}
async fn reach<F: Future<Output = Result<ResumedRoll>>>(future: &mut Pin<Box<F>>, gate: &Gate) {
    std::future::poll_fn(|cx| {
        if let Poll::Ready(result) = future.as_mut().poll(cx) {
            panic!(
                "resume completed before gate: {:?}; entered={}",
                result.as_ref().map(|_| ()),
                gate.entered()
            );
        }
        if gate.entered() {
            Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
#[test]
fn remaining_plan_pressure_refuses_before_any_mutation() {
    for disk_pressure in [false, true] {
        let f = pending_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let gate = Gate::new();
            let _release = Release(gate.clone());
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    after_replay: Some(gate.clone()),
                    ..Default::default()
                })
            });
            let mut future = Box::pin(
                resume_absent_successor(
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
                .map_err(error)?,
            );
            reach(&mut future, &gate).await;
            let memory = ctx.memory().pool(Pool::Native);
            let pressure = if disk_pressure {
                None
            } else {
                Some(
                    memory
                        .try_reserve(Capacity::new(memory.limit().bytes - memory.used().bytes, 0))
                        .unwrap(),
                )
            };
            let disk = if disk_pressure {
                Some(
                    ctx.disk()
                        .try_preclaim_object(
                            DiskClass::Temporary,
                            ctx.config().raw().disk.temporary_bytes,
                        )
                        .unwrap(),
                )
            } else {
                None
            };
            gate.release();
            assert!(future.await.is_err());
            drop((pressure, disk));
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
        assert!(!f.0.join("segment-0000000000000008.log").exists());
    }
}
#[test]
fn dropped_interest_at_header_barriers_drains_and_preserves_intent() {
    for boundary in [None, Some(Boundary::FileSync), Some(Boundary::Rename)] {
        let f = pending_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let gate = Gate::new();
            let _release = Release(gate.clone());
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    after_header: boundary.is_none().then(|| gate.clone()),
                    pause: boundary.map(|b| (0, b, gate.clone())),
                    ..Default::default()
                })
            });
            let scope = owner.admit_storage(0).map_err(error)?;
            let mut future = Box::pin(
                resume_absent_successor(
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
            reach(&mut future, &gate).await;
            drop(future);
            assert!(scope.verify_handle(&ctx).is_err());
            gate.release();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while io.snapshot().jobs.current.items != 0 || ctx.snapshot().helpers.outstanding != 0 {
                assert!(std::time::Instant::now() < deadline);
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().ordinary_used().items, 7);
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
        assert_eq!(
            std::fs::metadata(f.0.join("segment-0000000000000008.log"))
                .unwrap()
                .len(),
            160
        );
    }
}
#[test]
fn failed_header_or_final_publication_never_claims_a_known_outcome() {
    for index in [0, 1] {
        let f = pending_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    fault: Some((index, Fault::DirectorySync)),
                    ..Default::default()
                })
            });
            let scope = owner.admit_storage(0).map_err(error)?;
            assert!(
                resume_absent_successor(
                    owner,
                    io.clone(),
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
            assert!(scope.verify_handle(&ctx).is_err());
            Ok(())
        });
        let after = std::fs::read(f.0.join("partition.state")).unwrap();
        assert_eq!(field(&after, 1), field(&before, 1));
        if index == 0 {
            assert_eq!(after, before);
        } else {
            assert_eq!(field(&after, 3), &8u64.to_le_bytes());
            assert_eq!(field(&after, 8), &[]);
        }
    }
}

const CRASH_ROOT: &str = "KASCADA_ABSENT_RESUME_CRASH_ROOT";
const CRASH_STAGE: &str = "KASCADA_ABSENT_RESUME_CRASH_STAGE";
const CRASH_CHILD: &str =
    "storage::recovery::roll_resume::tests::absent_resume_crash_child_entrypoint";
#[test]
fn absent_resume_crash_child_entrypoint() {
    use std::io::Write;
    let Some(path) = std::env::var_os(CRASH_ROOT) else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let stage: usize = std::env::var(CRASH_STAGE).unwrap().parse().unwrap();
    assert!(stage < 4);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let notifier = std::thread::spawn(move || {
        rx.recv_timeout(std::time::Duration::from_secs(20)).unwrap();
        let mut out = std::io::stdout().lock();
        writeln!(out, "ABSENT-RESUME-READY").unwrap();
        out.flush().unwrap();
    });
    check(&path, 2, 8, 2, move |ctx, io, root, owner, _| {
        let tx = tx.clone();
        async move {
            let dir = directory(&ctx, &io, &root).await?;
            let gate = Gate::new();
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    pause: Some((
                        stage / 2,
                        if stage.is_multiple_of(2) {
                            Boundary::FileSync
                        } else {
                            Boundary::Rename
                        },
                        gate.clone(),
                    )),
                    ..Default::default()
                })
            });
            let mut future = Box::pin(
                resume_absent_successor(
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
                .map_err(error)?,
            );
            reach(&mut future, &gate).await;
            tx.try_send(()).map_err(error)?;
            future.await.map_err(error)?;
            Err(error(
                "child should have been killed at actual publication boundary",
            ))
        }
    });
    notifier.join().unwrap();
}
#[test]
fn actual_sigkill_at_each_remaining_boundary_preserves_high_water_and_exact_intent() {
    use std::{
        io::BufRead,
        os::unix::process::ExitStatusExt,
        process::{Command, Stdio},
    };
    for stage in 0..4 {
        let f = pending_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CRASH_CHILD, "--nocapture"])
            .env(CRASH_ROOT, &f.0)
            .env(CRASH_STAGE, stage.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            for line in std::io::BufReader::new(stdout).lines() {
                if line.unwrap().contains("ABSENT-RESUME-READY") {
                    let _ = tx.try_send(());
                    break;
                }
            }
        });
        let ready = rx.recv_timeout(std::time::Duration::from_secs(25));
        child.kill().unwrap();
        let status = child.wait().unwrap();
        reader.join().unwrap();
        ready.unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        let after = std::fs::read(f.0.join("partition.state")).unwrap();
        assert_eq!(field(&after, 1), field(&before, 1));
        if stage < 3 {
            assert_eq!(after, before);
        } else {
            assert_eq!(field(&after, 8), &[]);
            assert_eq!(field(&after, 3), &8u64.to_le_bytes());
        }
        check(&f.0, 3, 9, 3, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            if stage == 0 {
                // The synced temporary header is not the canonical successor.
                // It remains an explicit artifact, not evidence of publication.
                let result = resume_absent_successor(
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
                // Its exact operation temporary conflicts. KAS-49 owns artifacts;
                // resume must refuse rather than adopt/overwrite it.
                assert!(result.is_err());
            } else if stage < 3 {
                assert!(
                    resume_absent_successor(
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
            } else {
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
                .await
                .map_err(error)?;
                assert_eq!(result.durable(), 12);
            }
            Ok(())
        });
    }
}

fn advanced_epoch_fixture() -> Fixture {
    use crate::codec::envelope::{CommitSeal, FrameHeader, FrameKind, PartitionCommand};
    let f = pending_fixture();
    let first = std::fs::read(f.0.join("segment-0000000000000001.log")).unwrap();
    let old = std::fs::read(f.0.join("segment-0000000000000006.log")).unwrap();
    let mut image = old[..160].to_vec();
    let mut epoch_group = first[160..320].to_vec();
    PartitionCommand::EpochStart {
        leader_epoch: 8,
        start_offset: 9,
        catalog_revision: 9,
    }
    .encode(&mut epoch_group[32..56])
    .unwrap();
    let mut seal = CommitSeal::decode(&epoch_group[88..]).unwrap();
    seal.group_sequence = 5;
    seal.previous_c = 9;
    seal.next_c = 9;
    seal.previous_seal_end = 160;
    seal.seal_end = 320;
    seal.leader_epoch = 8;
    seal.encode((&mut epoch_group[88..]).try_into().unwrap())
        .unwrap();
    image.extend_from_slice(&epoch_group);
    image.extend_from_slice(&old[160..]);
    image[364..368].copy_from_slice(&8i32.to_be_bytes());
    let mut at = 320;
    while at < image.len() {
        let mut header = FrameHeader::decode(&image[at..at + 32], 1 << 20).unwrap();
        header.ordinal += 2;
        header
            .encode((&mut image[at..at + 32]).try_into().unwrap(), 1 << 20)
            .unwrap();
        if header.kind == FrameKind::CommitSeal {
            let mut seal = CommitSeal::decode(&image[at + 32..]).unwrap();
            seal.group_sequence = 6;
            seal.first_frame_ordinal += 2;
            seal.previous_seal_end = 320;
            seal.seal_end += 160;
            seal.leader_epoch = 8;
            seal.encode((&mut image[at + 32..]).try_into().unwrap())
                .unwrap();
        }
        at += 32 + header.payload_length as usize;
    }
    let end = image.len() as u64;
    crate::storage::source_replay::tests::repair(&mut image);
    std::fs::write(f.0.join("segment-0000000000000006.log"), image).unwrap();
    let state = std::fs::read(f.0.join("partition.state")).unwrap();
    let mut rows = field(&state, 4).to_vec();
    let old = 4 + 3 * 48;
    rows[old + 32..old + 40].copy_from_slice(&end.to_le_bytes());
    rows[old + 40..old + 48].copy_from_slice(&6u64.to_le_bytes());
    std::fs::write(f.0.join("partition.state"), rewrite(&state, 4, &rows)).unwrap();
    f
}
#[test]
fn successor_epoch_comes_from_terminal_seal_and_refuses_assignment_below_it() {
    for assignment_epoch in [7, 9] {
        let f = advanced_epoch_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(
            &f.0,
            2,
            assignment_epoch,
            2,
            move |ctx, io, root, owner, _| async move {
                let dir = directory(&ctx, &io, &root).await?;
                let result = resume_absent_successor(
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
                if assignment_epoch == 7 {
                    assert!(result.is_err());
                } else {
                    let result = result.map_err(error)?;
                    assert_eq!(
                        result
                            .intent_replay
                            .workspace
                            .anchor()
                            .unwrap()
                            .leader_epoch,
                        8
                    );
                }
                Ok(())
            },
        );
        if assignment_epoch == 7 {
            assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
            assert!(!f.0.join("segment-0000000000000008.log").exists());
        } else {
            let id = crate::storage::creation::tests::definition().identity;
            let old = std::fs::read(f.0.join("segment-0000000000000006.log")).unwrap();
            assert_eq!(
                SegmentHeader::decode_for(&old[..160], id)
                    .unwrap()
                    .leader_epoch,
                7
            );
            let header = std::fs::read(f.0.join("segment-0000000000000008.log")).unwrap();
            assert_eq!(
                SegmentHeader::decode_for(&header, id).unwrap().leader_epoch,
                8
            );
        }
    }
}

#[test]
fn qualified_optional_extension_cannot_bypass_exact_regenerated_intent_hash() {
    let f = pending_fixture();
    let before = std::fs::read(f.0.join("partition.state")).unwrap();
    let mut extended = before;
    extended.extend_from_slice(&9u16.to_le_bytes());
    extended.extend_from_slice(&0u16.to_le_bytes());
    extended.extend_from_slice(&3u32.to_le_bytes());
    extended.extend_from_slice(&[1, 2, 3]);
    // The independent rewrite updates the envelope after adding a codec-valid
    // unknown optional field. Projection ignores it; whole-intent equality must
    // still reject a reconstructed image that omits its bytes.
    let extended = rewrite(&extended, 1, &8u64.to_le_bytes());
    std::fs::write(f.0.join("partition.state"), &extended).unwrap();
    check(&f.0, 2, 8, 2, |ctx, io, root, owner, _| async move {
        let dir = directory(&ctx, &io, &root).await?;
        let result = resume_absent_successor(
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
        assert!(matches!(
            result,
            Err(RecoveryError::Cpu(crate::cpu::CpuFailure::InvalidInput))
        ));
        Ok(())
    });
    assert_eq!(
        std::fs::read(f.0.join("partition.state")).unwrap(),
        extended
    );
    assert!(!f.0.join("segment-0000000000000008.log").exists());
}

#[test]
fn existing_successor_resumes_exact_intent_and_reopens_stable_with_newer_owner_epoch() {
    for codec in ["none", "lz4"] {
        let f = existing_fixture_for(codec);
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        use std::os::unix::fs::MetadataExt;
        let inode = std::fs::metadata(f.0.join("segment-0000000000000008.log"))
            .unwrap()
            .ino();
        check(&f.0, 2, 8, 2, |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let result = resume_existing_successor(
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
                (result.generation, result.state_revision, result.operation),
                (8, 13, [91; 16])
            );
            let anchor = result.intent_replay.workspace.anchor().map_err(error)?;
            assert_eq!((anchor.l, anchor.c, anchor.leader_epoch), (0, 12, 7));
            let p = result
                .intent_replay
                .workspace
                .producer(42)
                .unwrap()
                .unwrap();
            assert_eq!(
                (p.next_sequence, p.activity_revision, p.ranges().count()),
                (10, 4, 4)
            );
            assert_eq!(result.successor.disk().charge().bytes, 160);
            assert!(result.active_state.disk().charge().bytes > 112);
            Ok(())
        });
        assert_eq!(
            std::fs::metadata(f.0.join("segment-0000000000000008.log"))
                .unwrap()
                .ino(),
            inode
        );
        let active = std::fs::read(f.0.join("partition.state")).unwrap();
        assert_eq!(field(&active, 1), field(&before, 1));
        assert_eq!(field(&active, 3), &8u64.to_le_bytes());
        assert_eq!(field(&active, 5), field(&before, 5));
        assert_eq!(field(&active, 6), field(&before, 6));
        assert_eq!(field(&active, 8), &[]);
        let mut expected_rows = field(&before, 4).to_vec();
        let n = expected_rows.len();
        expected_rows[n - 32..n - 24].copy_from_slice(&2u64.to_le_bytes());
        assert_eq!(field(&active, 4), expected_rows);
        // Complete-byte oracle uses independent TLV replacement, not the live
        // roll serializer or its CPU declarations.
        let expected = rewrite(&rewrite(&before, 3, &8u64.to_le_bytes()), 4, &expected_rows);
        let mut expected = rewrite(&expected, 8, &[]);
        let mut envelope =
            crate::codec::envelope::SnapshotHeader::decode(&expected[..112], 1 << 24).unwrap();
        envelope.revision = 13;
        envelope
            .encode((&mut expected[..112]).try_into().unwrap(), 1 << 24)
            .unwrap();
        assert_eq!(active, expected);
        let header = std::fs::read(f.0.join("segment-0000000000000008.log")).unwrap();
        let id = crate::storage::creation::tests::definition().identity;
        let header = SegmentHeader::decode_for(&header, id).unwrap();
        assert_eq!(
            (
                header.generation,
                header.base_offset,
                header.predecessor_generation,
                header.predecessor_c,
                header.leader_epoch
            ),
            (8, 12, 6, 12, 7)
        );
        check(&f.0, 3, 9, 3, |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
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
            .await
            .map_err(error)?;
            assert_eq!(result.durable(), 12);
            assert!(result.replay().accounted());
            Ok(())
        });
    }
}

#[test]
fn existing_remaining_plan_pressure_refuses_before_any_mutation() {
    for disk_pressure in [false, true] {
        let f = existing_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let gate = Gate::new();
            let _release = Release(gate.clone());
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    after_replay: Some(gate.clone()),
                    ..Default::default()
                })
            });
            let mut future = Box::pin(
                resume_existing_successor(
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
                .map_err(error)?,
            );
            reach(&mut future, &gate).await;
            let memory = ctx.memory().pool(Pool::Native);
            let pressure = if disk_pressure {
                None
            } else {
                Some(
                    memory
                        .try_reserve(Capacity::new(memory.limit().bytes - memory.used().bytes, 0))
                        .unwrap(),
                )
            };
            let disk = if disk_pressure {
                Some(
                    ctx.disk()
                        .try_preclaim_object(
                            DiskClass::Temporary,
                            ctx.config().raw().disk.temporary_bytes,
                        )
                        .unwrap(),
                )
            } else {
                None
            };
            gate.release();
            assert!(future.await.is_err());
            drop((pressure, disk));
            Ok(())
        });
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
        assert_eq!(
            std::fs::metadata(f.0.join("segment-0000000000000008.log"))
                .unwrap()
                .len(),
            160
        );
    }
}
#[test]
fn existing_dropped_interest_at_state_barriers_drains_and_preserves_intent() {
    for boundary in [Some(Boundary::FileSync), Some(Boundary::Rename)] {
        let f = existing_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let gate = Gate::new();
            let _release = Release(gate.clone());
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    after_header: boundary.is_none().then(|| gate.clone()),
                    pause: boundary.map(|b| (0, b, gate.clone())),
                    ..Default::default()
                })
            });
            let scope = owner.admit_storage(0).map_err(error)?;
            let mut future = Box::pin(
                resume_existing_successor(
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
            reach(&mut future, &gate).await;
            drop(future);
            assert!(scope.verify_handle(&ctx).is_err());
            gate.release();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while io.snapshot().jobs.current.items != 0 || ctx.snapshot().helpers.outstanding != 0 {
                assert!(std::time::Instant::now() < deadline);
                ctx.reap_bounded().map_err(error)?;
                turn().await;
            }
            assert_eq!(ctx.disk().ordinary_used().items, 8);
            Ok(())
        });
        // An admitted final-state stage drains even when interest disappears.
        assert_eq!(
            std::fs::read(f.0.join("partition.state")).unwrap(),
            active_image(&before)
        );
        assert_eq!(
            std::fs::metadata(f.0.join("segment-0000000000000008.log"))
                .unwrap()
                .len(),
            160
        );
    }
}
#[test]
fn existing_failed_final_publication_never_claims_a_known_outcome() {
    {
        let index = 0;
        let f = existing_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    fault: Some((index, Fault::DirectorySync)),
                    ..Default::default()
                })
            });
            let scope = owner.admit_storage(0).map_err(error)?;
            assert!(
                resume_existing_successor(
                    owner,
                    io.clone(),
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
            assert!(scope.verify_handle(&ctx).is_err());
            Ok(())
        });
        let after = std::fs::read(f.0.join("partition.state")).unwrap();
        assert_eq!(field(&after, 1), field(&before, 1));
        assert_eq!(after, active_image(&before));
    }
}

#[test]
fn existing_successor_conflicts_and_nonempty_content_refuse_without_mutation() {
    for damage in 0..9 {
        let f = existing_fixture();
        let path = f.0.join("segment-0000000000000008.log");
        let mut bytes = std::fs::read(&path).unwrap();
        if damage < 6 {
            let mut h = SegmentHeader::decode(&bytes).unwrap();
            match damage {
                0 => h.identity.broker = crate::identity::BrokerUuid::from_bytes([99; 16]).unwrap(),
                1 => h.generation = 9,
                2 => {
                    h.base_offset = 13;
                    h.predecessor_c = 13;
                }
                3 => h.predecessor_generation = 5,
                4 => {
                    h.predecessor_c = 11;
                    h.base_offset = 11;
                }
                _ => h.leader_epoch = 8,
            }
            h.encode((&mut bytes[..]).try_into().unwrap()).unwrap();
        } else if damage == 6 {
            bytes.push(0);
        } else if damage == 7 {
            bytes.truncate(159);
        } else {
            bytes[100] ^= 1;
        }
        std::fs::write(&path, &bytes).unwrap();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            assert!(
                resume_existing_successor(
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
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
    }
}

const EXISTING_CRASH_ROOT: &str = "KASCADA_EXISTING_RESUME_EXISTING_CRASH_ROOT";
const EXISTING_CRASH_STAGE: &str = "KASCADA_EXISTING_RESUME_EXISTING_CRASH_STAGE";
const EXISTING_CRASH_CHILD: &str =
    "storage::recovery::roll_resume::tests::existing_resume_crash_child_entrypoint";
#[test]
fn existing_resume_crash_child_entrypoint() {
    use std::io::Write;
    let Some(path) = std::env::var_os(EXISTING_CRASH_ROOT) else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let stage: usize = std::env::var(EXISTING_CRASH_STAGE)
        .unwrap()
        .parse()
        .unwrap();
    assert!(stage < 2);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let notifier = std::thread::spawn(move || {
        rx.recv_timeout(std::time::Duration::from_secs(20)).unwrap();
        let mut out = std::io::stdout().lock();
        writeln!(out, "EXISTING-RESUME-READY").unwrap();
        out.flush().unwrap();
    });
    check(&path, 2, 8, 2, move |ctx, io, root, owner, _| {
        let tx = tx.clone();
        async move {
            let dir = directory(&ctx, &io, &root).await?;
            let gate = Gate::new();
            FIXTURE.with(|f| {
                *f.borrow_mut() = Some(super::Fixture {
                    pause: Some((
                        stage / 2,
                        if stage.is_multiple_of(2) {
                            Boundary::FileSync
                        } else {
                            Boundary::Rename
                        },
                        gate.clone(),
                    )),
                    ..Default::default()
                })
            });
            let mut future = Box::pin(
                resume_existing_successor(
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
                .map_err(error)?,
            );
            reach(&mut future, &gate).await;
            tx.try_send(()).map_err(error)?;
            future.await.map_err(error)?;
            Err(error(
                "child should have been killed at actual publication boundary",
            ))
        }
    });
    notifier.join().unwrap();
}
#[test]
fn actual_sigkill_existing_remaining_boundaries_preserve_high_water_and_exact_intent() {
    use std::{
        io::BufRead,
        os::unix::process::ExitStatusExt,
        process::{Command, Stdio},
    };
    for stage in 0..2 {
        let f = existing_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", EXISTING_CRASH_CHILD, "--nocapture"])
            .env(EXISTING_CRASH_ROOT, &f.0)
            .env(EXISTING_CRASH_STAGE, stage.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            for line in std::io::BufReader::new(stdout).lines() {
                if line.unwrap().contains("EXISTING-RESUME-READY") {
                    let _ = tx.try_send(());
                    break;
                }
            }
        });
        let ready = rx.recv_timeout(std::time::Duration::from_secs(25));
        child.kill().unwrap();
        let status = child.wait().unwrap();
        reader.join().unwrap();
        ready.unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        let after = std::fs::read(f.0.join("partition.state")).unwrap();
        assert_eq!(field(&after, 1), field(&before, 1));
        if stage < 1 {
            assert_eq!(after, before);
        } else {
            assert_eq!(after, active_image(&before));
        }
        check(&f.0, 3, 9, 3, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            if stage == 0 {
                assert!(
                    resume_existing_successor(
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
            } else {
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
                .await
                .map_err(error)?;
                assert_eq!(result.durable(), 12);
            }
            Ok(())
        });
    }
}

struct HeaderSyncReset;
impl Drop for HeaderSyncReset {
    fn drop(&mut self) {
        crate::io::RECONCILIATION_FIXTURE.with(|f| *f.borrow_mut() = None);
    }
}
#[test]
fn existing_header_real_file_name_barriers_gate_active_and_fail_without_publication() {
    use crate::io::FixtureBarrier;
    for failure in [None, Some(FixtureBarrier::File), Some(FixtureBarrier::Name)] {
        let f = existing_fixture();
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            let fixture = crate::io::FixtureReconciliation {
                target: failure.map(|b| ("segment-0000000000000008.log".to_owned(), b)),
                gate: None,
                fail: failure.is_some(),
                panic: false,
                trace: Default::default(),
            };
            let trace = fixture.trace.clone();
            crate::io::RECONCILIATION_FIXTURE
                .with(|f| *f.borrow_mut() = Some(fixture.into_shared()));
            let _reset = HeaderSyncReset;
            let result = resume_existing_successor(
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
            assert_eq!(result.is_err(), failure.is_some());
            let trace = trace.lock().unwrap();
            assert!(trace.iter().any(|(n,b)| n=="segment-0000000000000008.log" && *b==FixtureBarrier::File));
            if failure != Some(FixtureBarrier::File) {
                assert!(trace.iter().any(
                    |(n, b)| n == "segment-0000000000000008.log" && *b == FixtureBarrier::Name
                ));
            }
            Ok(())
        });
        assert_eq!(
            std::fs::read(f.0.join("partition.state")).unwrap(),
            if failure.is_some() {
                before.clone()
            } else {
                active_image(&before)
            }
        );
        assert!(
            !f.0.join(".kas-5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b-000000000000000c2")
                .exists()
        );
    }
}

#[test]
fn interrupted_absent_header_publication_resumes_existing_exact_operation() {
    use std::{
        io::BufRead,
        os::unix::process::ExitStatusExt,
        process::{Command, Stdio},
    };
    let f = pending_fixture();
    let before = std::fs::read(f.0.join("partition.state")).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CRASH_CHILD, "--nocapture"])
        .env(CRASH_ROOT, &f.0)
        .env(CRASH_STAGE, "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let reader = std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            if line.unwrap().contains("ABSENT-RESUME-READY") {
                let _ = tx.try_send(());
                break;
            }
        }
    });
    let ready = rx.recv_timeout(std::time::Duration::from_secs(25));
    child.kill().unwrap();
    let status = child.wait().unwrap();
    reader.join().unwrap();
    ready.unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
    let path = f.0.join("segment-0000000000000008.log");
    let header = std::fs::read(&path).unwrap();
    check(&f.0, 3, 9, 3, |ctx, io, root, owner, _| async move {
        let dir = directory(&ctx, &io, &root).await?;
        let result = resume_existing_successor(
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
            (result.generation, result.state_revision, result.operation),
            (8, 13, [91; 16])
        );
        let a = result.intent_replay.workspace.anchor().map_err(error)?;
        assert_eq!((a.l, a.c, a.leader_epoch), (0, 12, 7));
        Ok(())
    });
    assert_eq!(std::fs::read(path).unwrap(), header);
    assert_eq!(
        std::fs::read(f.0.join("partition.state")).unwrap(),
        active_image(&before)
    );
}

#[test]
fn ordinary_broker_resume_promotes_exact_pairs_history_and_active_framing_without_double_charge() {
    for codec in ["none", "lz4"] {
        for existing in [false, true] {
            let f = if existing {
                existing_fixture_for(codec)
            } else {
                pending_fixture_for(codec)
            };
            let before = std::fs::read(f.0.join("partition.state")).unwrap();
            let expected_state = active_image(&before);
            let expected_log: u64 = std::fs::read_dir(&f.0)
                .unwrap()
                .map(|p| p.unwrap().path())
                .filter(|p| {
                    p.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("segment-")
                })
                .map(|p| std::fs::metadata(p).unwrap().len())
                .sum::<u64>()
                + if existing { 0 } else { 160 };
            check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
                let dir = directory(&ctx, &io, &root).await?;
                let stable = recover_and_resynchronize_stable(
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
                assert_eq!(stable.durable(), 12);
                assert_eq!(stable.owner().binding().epoch.get(), 8);
                assert!(stable.replay().history.is_some());
                let facts = stable.replay().active_facts.unwrap();
                assert_eq!(
                    (
                        facts.2.anchor.generation,
                        facts.2.anchor.c,
                        facts.2.last_seal_end
                    ),
                    (8, 12, 160)
                );
                assert_eq!(
                    ctx.disk().category_used(DiskClass::Log),
                    expected_log,
                    "resumed files must not be imported/charged twice"
                );
                assert!(stable.replay().accounted());
                Ok(())
            });
            assert_eq!(
                std::fs::read(f.0.join("partition.state")).unwrap(),
                expected_state
            );
        }
    }
}

#[test]
fn ordinary_broker_selector_refuses_missing_active_and_foreign_or_malformed_intent_without_mutation()
 {
    for mutation in 0..4 {
        let f = if mutation == 0 {
            active_group_fixture_for("none").0
        } else {
            pending_fixture()
        };
        if mutation == 0 {
            std::fs::remove_file(f.0.join("segment-0000000000000006.log")).unwrap();
        } else {
            let state = std::fs::read(f.0.join("partition.state")).unwrap();
            let changed = match mutation {
                1 => rewrite(&state, 6, &[0x55; 16]),
                2 => {
                    let mut pending = field(&state, 8).to_vec();
                    pending[16..24].copy_from_slice(&5u64.to_le_bytes());
                    rewrite(&state, 8, &pending)
                }
                3 => {
                    let mut rows = field(&state, 4).to_vec();
                    let n = rows.len();
                    rows[n - 32..n - 24].copy_from_slice(&2u64.to_le_bytes());
                    rewrite(&state, 4, &rows)
                }
                _ => unreachable!(),
            };
            std::fs::write(f.0.join("partition.state"), changed).unwrap();
        }
        let before = std::fs::read(f.0.join("partition.state")).unwrap();
        let had_successor = f.0.join("segment-0000000000000008.log").exists();
        check(&f.0, 2, 8, 2, |ctx, io, root, owner, _| async move {
            let dir = directory(&ctx, &io, &root).await?;
            assert!(
                recover_and_resynchronize_stable(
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
        assert_eq!(std::fs::read(f.0.join("partition.state")).unwrap(), before);
        assert_eq!(
            f.0.join("segment-0000000000000008.log").exists(),
            had_successor
        );
        if mutation == 0 {
            assert!(!f.0.join("segment-0000000000000006.log").exists());
        }
    }
}

#[test]
fn ordinary_resume_postpublication_cancel_and_pressure_fence_and_preserve_retryable_pairs() {
    for pressure in [false, true] {
        for existing in [false, true] {
            let f = if existing {
                existing_fixture()
            } else {
                pending_fixture()
            };
            let before = std::fs::read(f.0.join("partition.state")).unwrap();
            let expected = active_image(&before);
            check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| async move {
                let dir = directory(&ctx, &io, &root).await?;
                let scope = owner.admit_storage(0).map_err(error)?;
                let gate = Gate::new();
                FIXTURE.with(|cell| {
                    *cell.borrow_mut() = Some(super::Fixture {
                        before_promotion: Some(gate.clone()),
                        ..super::Fixture::default()
                    })
                });
                let mut future = Box::pin(
                    recover_and_resynchronize_stable(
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
                    .map_err(error)?,
                );
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                std::future::poll_fn(|cx| {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "promotion gate deadline"
                    );
                    if gate.entered() {
                        return std::task::Poll::Ready(());
                    }
                    assert!(
                        future.as_mut().poll(cx).is_pending(),
                        "recovery completed before promotion hold"
                    );
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                })
                .await;
                let physical = ctx.disk().ordinary_used();
                if pressure {
                    let pool = ctx.memory().pool(Pool::Checkpoint);
                    let used = pool.used();
                    let capacity = pool.limit();
                    let held = pool
                        .try_reserve(Capacity::new(
                            capacity.bytes - used.bytes,
                            capacity.items - used.items,
                        ))
                        .map_err(error)?;
                    gate.release();
                    assert!(
                        matches!(
                            future.as_mut().await,
                            Err(RecoveryError::Snapshot(
                                crate::storage::snapshot_inspection::InspectionError::Pressure(_)
                            ))
                        ),
                        "exhausted promotion must report snapshot admission pressure"
                    );
                    drop(held);
                }
                drop(future);
                assert!(
                    scope.validate_accepted(&ctx).is_err(),
                    "failed promotion must fence this incarnation"
                );
                for _ in 0..8 {
                    turn().await;
                    ctx.reap_bounded().map_err(error)?;
                }
                assert_eq!(
                    ctx.disk().ordinary_used(),
                    physical,
                    "dropping custody is not disk refund"
                );
                Ok(())
            });
            assert_eq!(
                std::fs::read(f.0.join("partition.state")).unwrap(),
                expected
            );
            check(&f.0, 3, 9, 3, |ctx, io, root, owner, _| async move {
                let dir = directory(&ctx, &io, &root).await?;
                let stable = recover_and_resynchronize_stable(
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
                assert_eq!(stable.durable(), 12);
                Ok(())
            });
        }
    }
}

#[test]
fn ordinary_resume_partial_opaque_suffix_shift_cancellation_preserves_disk_and_fresh_restart() {
    let f = pending_fixture();
    for n in 0..32 {
        std::fs::write(f.0.join(format!("opaque-{n:03}")), [n as u8; 7]).unwrap();
    }
    let expected = active_image(&std::fs::read(f.0.join("partition.state")).unwrap());
    check(&f.0, 2, 8, 2, |ctx, io, root, owner, _| async move {
        let dir = directory(&ctx, &io, &root).await?;
        let scope = owner.admit_storage(0).map_err(error)?;
        let gate = Gate::new();
        FIXTURE.with(|cell| {
            *cell.borrow_mut() = Some(super::Fixture {
                install_pause: Some(gate.clone()),
                ..super::Fixture::default()
            })
        });
        let mut future = Box::pin(
            recover_and_resynchronize_stable(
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
            .map_err(error)?,
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        std::future::poll_fn(|cx| {
            assert!(
                std::time::Instant::now() < deadline,
                "partial insertion deadline"
            );
            if gate.entered() {
                return std::task::Poll::Ready(());
            }
            assert!(future.as_mut().poll(cx).is_pending());
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        })
        .await;
        let physical = ctx.disk().ordinary_used();
        drop(future);
        assert!(scope.validate_accepted(&ctx).is_err());
        for _ in 0..8 {
            turn().await;
            ctx.reap_bounded().map_err(error)?;
        }
        assert_eq!(
            ctx.disk().ordinary_used(),
            physical,
            "partial movement cannot refund namespace bytes"
        );
        Ok(())
    });
    assert_eq!(
        std::fs::read(f.0.join("partition.state")).unwrap(),
        expected
    );
    for boot in [3, 4] {
        check(
            &f.0,
            boot,
            7 + boot as i32,
            boot,
            |ctx, io, root, owner, _| async move {
                let dir = directory(&ctx, &io, &root).await?;
                let stable = recover_and_resynchronize_stable(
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
                assert_eq!(stable.durable(), 12);
                assert_eq!(stable.replay().artifact_count(), 32);
                Ok(())
            },
        );
    }
}

#[test]
fn ordinary_resume_postpublication_corruption_or_named_inode_replacement_never_exposes_recovery() {
    for replace in [false, true] {
        let f = pending_fixture();
        let state = f.0.join("partition.state");
        let gate = Gate::new();
        let host_gate = gate.clone();
        let host = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !host_gate.entered() {
                assert!(std::time::Instant::now() < deadline);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let bytes = std::fs::read(&state).unwrap();
            if replace {
                let replacement = state.with_extension("replacement");
                std::fs::write(&replacement, &bytes).unwrap();
                std::fs::rename(replacement, &state).unwrap();
            } else {
                let mut corrupt = bytes;
                *corrupt.last_mut().unwrap() ^= 1;
                std::fs::write(&state, corrupt).unwrap();
            }
            host_gate.release();
        });
        check(&f.0, 2, 8, 2, move |ctx, io, root, owner, _| {
            let gate = gate.clone();
            async move {
                let dir = directory(&ctx, &io, &root).await?;
                let scope = owner.admit_storage(0).map_err(error)?;
                FIXTURE.with(|cell| {
                    *cell.borrow_mut() = Some(super::Fixture {
                        before_promotion: Some(gate),
                        ..super::Fixture::default()
                    })
                });
                assert!(
                    recover_and_resynchronize_stable(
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
                assert!(scope.validate_accepted(&ctx).is_err());
                Ok(())
            }
        });
        host.join().unwrap();
        assert_eq!(
            std::fs::metadata(f.0.join("segment-0000000000000008.log"))
                .unwrap()
                .len(),
            160
        );
    }
}
