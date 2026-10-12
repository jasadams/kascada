use super::*;
use crate::codec::envelope::FrameHeader;
use crate::{
    codec::{envelope::SnapshotKind, state::Limits},
    disk::DiskClass,
    runtime::WorkerError,
    storage::{
        append::tests::{launch_test, wait_test},
        creation::tests::{Fixture, check},
        replay_checkpoint::CheckpointComparison,
        snapshot_inspection::SnapshotInspection,
    },
};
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
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
async fn workspace(ctx: &ShardContext) -> ReplayWorkspace {
    let mut init = ReplayWorkspace::prepare(
        ctx,
        Limits {
            producers: 16,
            epochs: 16,
            ..Limits::default()
        },
        7,
        0,
    )
    .unwrap();
    while !init.step(128).unwrap() {
        turn().await;
    }
    init.finish().ok().unwrap()
}
/// One fresh file/ledger pair from an independent host fixture, never an alias
/// reopened from a live actor. Real metadata determines imported physical bytes.
async fn imported(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &super::super::root::RootLease,
    name: &str,
    class: DiskClass,
) -> Result<StoredFile> {
    let receipt = io.open_at(root, name, false).map_err(ReplayError::Io)?;
    let file = receipt
        .wait()
        .map_err(ReplayError::Io)?
        .await
        .map_err(ReplayError::Io)?
        .map_err(ReplayError::Io)?;
    receipt.validate_owner(ctx).map_err(ReplayError::Io)?;
    drop(receipt);
    let receipt = io.file_metadata(&file).map_err(ReplayError::Io)?;
    let metadata = receipt
        .wait()
        .map_err(ReplayError::Io)?
        .await
        .map_err(ReplayError::Io)?
        .map_err(ReplayError::Io)?;
    receipt.validate_owner(ctx).map_err(ReplayError::Io)?;
    drop(receipt);
    if metadata.links != 1 {
        return Err(ReplayError::Damage);
    }
    let disk = ctx
        .disk()
        .try_preclaim_object(class, metadata.length)
        .map_err(ReplayError::Pressure)?
        .bind_file_identity(file.identity().map_err(ReplayError::Io)?)
        .retain();
    Ok(StoredFile::bound(file, disk))
}
fn expected(index: usize, length: usize) -> InventoryEntry {
    InventoryEntry {
        generation: [1, 3, 5, 6][index],
        base: [0, 3, 6, 9][index],
        status: if index == 3 { 2 } else { 3 },
        terminal_c: if index == 3 { -1 } else { [3, 6, 9][index] },
        terminal_group_sequence: if index == 3 { 0 } else { [2, 3, 4][index] },
        terminal_seal_end: if index == 3 { 0 } else { length as u64 },
    }
}
#[test]
fn original_owned_files_replay_both_codecs_and_compare_real_retained_checkpoint() {
    for (images, checkpoint, broker_time) in [
        (
            NONE,
            include_bytes!("../replay_checkpoint/fixtures/none-checkpoint-7").as_slice(),
            1791175173946i64,
        ),
        (
            LZ4,
            include_bytes!("../replay_checkpoint/fixtures/lz4-checkpoint-7").as_slice(),
            1791175174501i64,
        ),
    ] {
        let fixture = Fixture::new();
        for (i, image) in images.iter().enumerate() {
            std::fs::write(fixture.0.join(format!("source-{i}")), image).unwrap();
        }
        std::fs::write(fixture.0.join("checkpoint"), checkpoint).unwrap();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, _| async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let mut files = Vec::new(); // Fixed four test-only ownership cells.
                    for i in 0..4 {
                        files.push(
                            imported(&ctx, &io, &root, &format!("source-{i}"), DiskClass::Log)
                                .await
                                .map_err(error)?,
                        );
                    }
                    let cp = imported(&ctx, &io, &root, "checkpoint", DiskClass::Checkpoint)
                        .await
                        .map_err(error)?;
                    let cp_file = cp.file();
                    let cp = SnapshotInspection::prepare(
                        &owner,
                        io.clone(),
                        cp.file(),
                        SnapshotKind::Checkpoint,
                    )
                    .map_err(error)?
                    .inspect()
                    .await
                    .map_err(error)?;
                    cp.validate(&owner).map_err(error)?;
                    assert!(cp.matches_file(cp_file));
                    assert!(!cp.matches_file(files[0].file()));
                    assert_eq!(cp.bytes(), checkpoint);
                    let mut projection = workspace(&ctx).await;
                    let mut reader = SourceReplay::prepare(&owner, io.clone(), &mut projection)
                        .map_err(error)?;
                    let mut boundaries = Vec::new(); // Test-only observed diagnostics.
                    for i in 0..4 {
                        reader
                            .begin_source(&files[i], expected(i, images[i].len()))
                            .map_err(error)?;
                        loop {
                            let Some(position) = reader
                                .next_boundary()
                                .map_err(error)?
                                .await
                                .map_err(error)?
                            else {
                                break;
                            };
                            boundaries.push((
                                position.generation,
                                position.group_sequence,
                                reader.workspace().unwrap().anchor().unwrap().c,
                            ));
                            if position.generation == 5 && position.group_sequence == 4 {
                                let _credit = ctx
                                    .memory()
                                    .pool(Pool::Checkpoint)
                                    .try_reserve(Capacity::new(
                                        CheckpointComparison::operand_bytes() as u64,
                                        1,
                                    ))
                                    .map_err(error)?;
                                let mut compare = CheckpointComparison::new(
                                    &cp.bytes()[112..],
                                    reader.workspace().unwrap(),
                                    position,
                                    Limits::default(),
                                )
                                .unwrap();
                                while !compare.step(128).unwrap() {
                                    turn().await;
                                }
                                compare.finish().unwrap();
                            }
                        }
                    }
                    assert_eq!(
                        boundaries,
                        [
                            (1, 0, 0),
                            (1, 1, 0),
                            (1, 2, 3),
                            (3, 2, 3),
                            (3, 3, 6),
                            (5, 3, 6),
                            (5, 4, 9),
                            (6, 4, 9)
                        ]
                    );
                    let final_state = reader.workspace().unwrap();
                    assert_eq!(final_state.anchor().unwrap().broker_time, broker_time);
                    let producer = final_state.producer(42).unwrap().unwrap();
                    assert_eq!(
                        (
                            producer.epoch,
                            producer.next_sequence,
                            producer.activity_revision
                        ),
                        (2, 7, 3)
                    );
                    assert_eq!(final_state.producer_len().unwrap(), 1);
                    assert_eq!(final_state.epoch_len().unwrap(), 1);
                    assert!(
                        reader
                            .begin_source(&files[0], expected(0, images[0].len()))
                            .is_err(),
                        "Active terminal cannot restart lineage"
                    );
                    drop(reader);
                    let mut empty = workspace(&ctx).await;
                    let mut candidate =
                        SourceReplay::prepare(&owner, io.clone(), &mut empty).map_err(error)?;
                    for i in 0..3 {
                        candidate
                            .begin_source(&files[i], expected(i, images[i].len()))
                            .map_err(error)?;
                        while candidate
                            .next_boundary()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .is_some()
                        {}
                    }
                    let mut fabricated = expected(3, images[3].len());
                    fabricated.status = 3;
                    fabricated.terminal_c = 9;
                    fabricated.terminal_group_sequence = 4;
                    fabricated.terminal_seal_end = 160;
                    assert!(
                        candidate.begin_source(&files[3], fabricated).is_err(),
                        "inherited sequence does not prove an actual seal in a header-only successor"
                    );
                    assert!(candidate.workspace().is_err());
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
        for (i, image) in images.iter().enumerate() {
            assert_eq!(
                std::fs::read(fixture.0.join(format!("source-{i}"))).unwrap(),
                *image
            );
        }
        assert_eq!(
            std::fs::read(fixture.0.join("checkpoint")).unwrap(),
            checkpoint
        );
    }
}

// Test-only re-encoding repairs every envelope CRC/rolling link, leaving the
// chosen semantic inconsistency intact so a checksum failure cannot hide it.
pub(crate) fn repair(image: &mut [u8]) {
    use crate::codec::envelope::CommitSeal;
    let mut at = SEGMENT_LEN;
    let mut rolling = 0;
    while at < image.len() {
        let header = FrameHeader::decode(&image[at..at + FRAME_LEN], 1 << 20).unwrap();
        let start = at + FRAME_LEN;
        let end = start + header.payload_length as usize;
        if header.kind == FrameKind::CommitSeal {
            let mut seal = CommitSeal::decode(&image[start..end]).unwrap();
            seal.rolling_group_crc = rolling;
            seal.encode((&mut image[start..end]).try_into().unwrap())
                .unwrap();
        }
        let crc = crc32c::crc32c_append(
            crc32c::crc32c_append(crc32c::crc32c(&image[at..at + 24]), &image[at + 28..start]),
            &image[start..end],
        );
        image[at + 24..at + 28].copy_from_slice(&crc.to_le_bytes());
        if header.kind == FrameKind::CommitSeal {
            rolling = 0;
        } else {
            rolling = crc32c::crc32c_append(rolling, &image[at..end]);
        }
        at = end;
    }
}
#[derive(Clone, Copy, Debug)]
enum Damage {
    PartialTail,
    ExtraTail,
    HeaderGeneration,
    NativePosition,
    NativeCrc,
    EpochStart,
    DeclaredTerminal,
    PreparingContent,
}
#[test]
fn complete_read_checks_and_semantic_replay_reject_original_file_damage() {
    use crate::codec::envelope::SegmentHeader;
    for case in [
        Damage::PartialTail,
        Damage::ExtraTail,
        Damage::HeaderGeneration,
        Damage::NativePosition,
        Damage::NativeCrc,
        Damage::EpochStart,
        Damage::DeclaredTerminal,
        Damage::PreparingContent,
    ] {
        let fixture = Fixture::new();
        let mut image = NONE[0].to_vec(); // Host-only fixture mutation.
        match case {
            Damage::PartialTail => {
                image.pop();
            }
            Damage::ExtraTail => image.push(0),
            Damage::HeaderGeneration => {
                let mut header = SegmentHeader::decode(&image[..160]).unwrap();
                header.generation = 2;
                header
                    .encode((&mut image[..160]).try_into().unwrap())
                    .unwrap();
            }
            Damage::EpochStart => {
                let start = SEGMENT_LEN + FRAME_LEN;
                let command = PartitionCommand::EpochStart {
                    leader_epoch: 7,
                    start_offset: 1,
                    catalog_revision: 9,
                };
                command.encode(&mut image[start..start + 24]).unwrap();
                repair(&mut image);
            }
            Damage::NativePosition | Damage::NativeCrc => {
                let mut at = SEGMENT_LEN;
                loop {
                    let header = FrameHeader::decode(&image[at..at + 32], 1 << 20).unwrap();
                    let start = at + 32;
                    if header.kind == FrameKind::Native {
                        match case {
                            Damage::NativePosition => {
                                image[start..start + 8].copy_from_slice(&1i64.to_be_bytes())
                            }
                            Damage::NativeCrc => image[start + 17] ^= 1,
                            _ => unreachable!(),
                        }
                        break;
                    }
                    at = start + header.payload_length as usize;
                }
                repair(&mut image);
            }
            Damage::DeclaredTerminal | Damage::PreparingContent => {}
        }
        let length = image.len();
        std::fs::write(fixture.0.join("source"), &image).unwrap();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, _| async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let stored = imported(&ctx, &io, &root, "source", DiskClass::Log)
                        .await
                        .map_err(error)?;
                    let mut workspace = workspace(&ctx).await;
                    let mut reader =
                        SourceReplay::prepare(&owner, io, &mut workspace).map_err(error)?;
                    let mut declared = expected(0, length);
                    if matches!(case, Damage::DeclaredTerminal) {
                        declared.terminal_c = 4;
                    }
                    if matches!(case, Damage::PreparingContent) {
                        declared.status = 1;
                        declared.terminal_c = -1;
                        declared.terminal_group_sequence = 0;
                        declared.terminal_seal_end = 0;
                    }
                    reader.begin_source(&stored, declared).map_err(error)?;
                    let mut refused = false;
                    for _ in 0..4 {
                        match reader.next_boundary().map_err(error)?.await {
                            Ok(Some(_)) => {}
                            Ok(None) => panic!("damaged source supplied full terminal: {case:?}"),
                            Err(_) => {
                                refused = true;
                                break;
                            }
                        }
                    }
                    assert!(refused, "{case:?}");
                    assert!(
                        reader.workspace().is_err(),
                        "failed reader cannot expose projection"
                    );
                    assert!(
                        reader.next_boundary().is_err(),
                        "failure must remain sticky"
                    );
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
        assert_eq!(std::fs::read(fixture.0.join("source")).unwrap(), image);
    }
}
#[test]
fn content_bearing_active_source_is_valid_without_sealed_terminal_claim() {
    let fixture = Fixture::new();
    std::fs::write(fixture.0.join("source"), NONE[0]).unwrap();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, _| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let stored = imported(&ctx, &io, &root, "source", DiskClass::Log)
                    .await
                    .map_err(error)?;
                let mut workspace = workspace(&ctx).await;
                let mut reader =
                    SourceReplay::prepare(&owner, io, &mut workspace).map_err(error)?;
                let mut declared = expected(0, NONE[0].len());
                declared.status = 2;
                declared.terminal_c = -1;
                declared.terminal_group_sequence = 0;
                declared.terminal_seal_end = 0;
                reader.begin_source(&stored, declared).map_err(error)?;
                assert_eq!(
                    reader.next_boundary().unwrap().await.unwrap().unwrap(),
                    SourcePosition {
                        generation: 1,
                        group_sequence: 0,
                        byte_position: 160
                    }
                );
                assert_eq!(
                    reader
                        .next_boundary()
                        .unwrap()
                        .await
                        .unwrap()
                        .unwrap()
                        .group_sequence,
                    1
                );
                assert_eq!(
                    reader
                        .next_boundary()
                        .unwrap()
                        .await
                        .unwrap()
                        .unwrap()
                        .group_sequence,
                    2
                );
                assert!(reader.next_boundary().unwrap().await.unwrap().is_none());
                assert_eq!(reader.workspace().unwrap().anchor().unwrap().c, 3);
                assert!(reader.begin_source(&stored, declared).is_err());
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn stored_cpu_proof_rejects_identical_copy_and_producer_or_shifted_range() {
    use crate::{buffer::SharedBuffer, codec::native::NativeMode, cpu::ValidatedNative};
    async fn shared(ctx: &ShardContext, bytes: &[u8]) -> SharedBuffer {
        let mut input =
            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), bytes.len()).unwrap();
        input.as_mut_slice().copy_from_slice(bytes);
        input
            .try_share(ctx.memory().pool(Pool::Checkpoint))
            .ok()
            .unwrap()
    }
    async fn proof(
        ctx: &ShardContext,
        input: &SharedBuffer,
        range: std::ops::Range<usize>,
        mode: NativeMode,
        scope: Option<AdmissionScope>,
    ) -> ValidatedNative {
        let receipt = ctx
            .cpu()
            .submit(
                ctx,
                CpuWork::ValidateNative {
                    input: input.try_clone().unwrap(),
                    range,
                    mode,
                    scope,
                },
            )
            .ok()
            .unwrap();
        match receipt.await.into_value(ctx).unwrap() {
            CpuValue::Native(Ok(value)) => value,
            _ => panic!("test source is a valid complete native batch"),
        }
    }
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, move |ctx, _, _, owner, _| async move {
        let task_ctx = ctx.clone();
        let work = async move {
            let ctx = task_ctx;
            let mut at = SEGMENT_LEN;
            let bytes = loop {
                let h = FrameHeader::decode(&NONE[0][at..at + 32], 1 << 20).unwrap();
                let start = at + 32;
                let end = start + h.payload_length as usize;
                if h.kind == FrameKind::Native {
                    break &NONE[0][start..end];
                }
                at = end;
            };
            let input = shared(&ctx, bytes).await;
            let scope = owner.admit_storage(0).map_err(error)?;
            let checked = proof(
                &ctx,
                &input,
                0..bytes.len(),
                NativeMode::Stored,
                Some(scope.for_work(&ctx, bytes.len()).unwrap()),
            )
            .await;
            assert!(checked.check_stored(&ctx, &scope, &input).is_ok());
            assert!(
                checked.check(&ctx).is_err(),
                "Stored input cannot become Producer authority"
            );
            let copied = shared(&ctx, bytes).await;
            assert_eq!(copied.as_slice(), input.as_slice());
            assert!(
                checked.check_stored(&ctx, &scope, &copied).is_err(),
                "equality does not prove immutable input identity"
            );
            let mut padded = vec![0; bytes.len() + 1]; // Test-only source construction.
            padded[1..].copy_from_slice(bytes);
            let padded = shared(&ctx, &padded).await;
            let shifted = proof(
                &ctx,
                &padded,
                1..bytes.len() + 1,
                NativeMode::Stored,
                Some(scope.for_work(&ctx, bytes.len()).unwrap()),
            )
            .await;
            assert!(
                shifted.check_stored(&ctx, &scope, &padded).is_err(),
                "reader proof binds entire exact payload range"
            );
            let producer_input = shared(
                &ctx,
                include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch"),
            )
            .await;
            let producer = proof(
                &ctx,
                &producer_input,
                0..producer_input.as_slice().len(),
                NativeMode::Producer,
                None,
            )
            .await;
            assert!(
                producer.check(&ctx).is_ok(),
                "existing Producer check stays valid"
            );
            assert!(
                producer
                    .check_stored(&ctx, &scope, &producer_input)
                    .is_err()
            );
            Ok(())
        };
        wait_test(launch_test(&ctx, work)?).await
    });
}
