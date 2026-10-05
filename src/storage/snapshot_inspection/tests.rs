use super::*;
use crate::{
    runtime::WorkerError,
    storage::{
        append::tests::{launch_test, prepared, wait_test},
        creation::tests::{Fixture, check},
    },
};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
#[test]
fn exact_real_prepared_snapshots_are_read_and_qualified_without_mutation() {
    let fixture = Fixture::new();
    let (observed, hashes) = std::sync::mpsc::sync_channel(2);
    check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let observed = observed.clone();
        async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                for (index, kind, expected) in [
                    (
                        1,
                        SnapshotKind::Checkpoint,
                        partition.evidence().checkpoint_sha256(),
                    ),
                    (2, SnapshotKind::State, partition.evidence().state_sha256()),
                ] {
                    let qualified = SnapshotInspection::prepare(
                        partition.owner(),
                        io.clone(),
                        &partition.files[index],
                        kind,
                    )
                    .map_err(error)?
                    .inspect()
                    .await
                    .map_err(error)?;
                    qualified.validate(partition.owner()).map_err(error)?;
                    assert_eq!(qualified.sha256(), expected);
                    assert_eq!(qualified.header().revision, 1);
                    assert_eq!(qualified.header().kind, kind);
                    assert_eq!(qualified.metadata().length, qualified.bytes().len() as u64);
                    assert_eq!(qualified.metadata().links, 1);
                    observed.send(qualified.sha256()).map_err(error)?;
                }
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
    // Foundation has drained here. Independently decode the actual immutable files
    // on the host and compare Python hashlib against the reader's returned hashes.
    let oracle = std::process::Command::new("python3")
        .arg("-c")
        .arg("import sys\nfrom pathlib import Path\nsys.path.insert(0, sys.argv[2])\nfrom storage_oracle import snapshot\nfrom checkpoint_oracle import state_control\nroot=Path(sys.argv[1])\nfor name,decode in [('checkpoint-0000000000000002',snapshot),('partition.state',state_control)]:\n paths=list(root.rglob(name))\n assert len(paths)==1\n view=decode(paths[0].read_bytes())\n assert view['revision']==1 and view['partition']==0\n assert view['identities']==[bytes([n]*16).hex() for n in (1,2,3,4)]\n print(view['sha256'])\n")
        .arg(&fixture.0)
        .arg(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tools"))
        .output()
        .unwrap();
    assert!(
        oracle.status.success(),
        "{}",
        String::from_utf8_lossy(&oracle.stderr)
    );
    let stdout = String::from_utf8(oracle.stdout).unwrap();
    let expected: Vec<_> = hashes
        .try_iter()
        .map(|hash| {
            hash.iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        })
        .collect();
    assert_eq!(expected.len(), 2);
    assert_eq!(stdout.lines().collect::<Vec<_>>(), expected);
}

#[derive(Clone, Copy, Debug)]
enum DamageCase {
    HeaderCrc,
    PayloadCrc,
    WrongIdentity,
    MalformedPayloadWithValidCrc,
    TrailingByte,
    WrongKind,
}
#[test]
fn actual_snapshot_damage_is_rejected_before_any_authority_can_be_returned() {
    for case in [
        DamageCase::HeaderCrc,
        DamageCase::PayloadCrc,
        DamageCase::WrongIdentity,
        DamageCase::MalformedPayloadWithValidCrc,
        DamageCase::TrailingByte,
        DamageCase::WrongKind,
    ] {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let original = SnapshotInspection::prepare(
                        partition.owner(),
                        io.clone(),
                        &partition.files[2],
                        SnapshotKind::State,
                    )
                    .map_err(error)?
                    .inspect()
                    .await
                    .map_err(error)?;
                    if !matches!(case, DamageCase::WrongKind) {
                        let extra = usize::from(matches!(case, DamageCase::TrailingByte));
                        let mut image = OwnedBuffer::try_zeroed(
                            ctx.memory().pool(Pool::Ingress),
                            original.bytes().len() + extra,
                        )
                        .map_err(error)?;
                        image.as_mut_slice()[..original.bytes().len()]
                            .copy_from_slice(original.bytes());
                        match case {
                            DamageCase::HeaderCrc => image.as_mut_slice()[108] ^= 1,
                            DamageCase::PayloadCrc => image.as_mut_slice()[112] ^= 1,
                            DamageCase::WrongIdentity => {
                                image.as_mut_slice()[48] ^= 1;
                                repair_header_crc(image.as_mut_slice());
                            }
                            DamageCase::MalformedPayloadWithValidCrc => {
                                // First required TLV field id becomes zero; both envelope CRCs are repaired.
                                image.as_mut_slice()[112..114].fill(0);
                                let crc = crc32c::crc32c(&image.as_slice()[112..]);
                                image.as_mut_slice()[104..108].copy_from_slice(&crc.to_le_bytes());
                                repair_header_crc(image.as_mut_slice());
                            }
                            DamageCase::TrailingByte => {}
                            DamageCase::WrongKind => unreachable!(),
                        }
                        let expected_length = image.as_slice().len();
                        let receipt = io
                            .write_at(&partition.files[2], image, 0)
                            .map_err(|(_, e)| error(e))?;
                        let completed = receipt.wait().map_err(error)?.await.map_err(error)?;
                        completed.result.as_ref().map_err(error)?;
                        assert_eq!(completed.bytes_completed, expected_length);
                        drop(completed);
                        drop(receipt);
                    }
                    drop(original);
                    let kind = if matches!(case, DamageCase::WrongKind) {
                        SnapshotKind::Checkpoint
                    } else {
                        SnapshotKind::State
                    };
                    let result = SnapshotInspection::prepare(
                        partition.owner(),
                        io,
                        &partition.files[2],
                        kind,
                    )
                    .map_err(error)?
                    .inspect()
                    .await;
                    match (case, result) {
                        (
                            DamageCase::HeaderCrc | DamageCase::PayloadCrc,
                            Err(InspectionError::Codec(CodecError::Checksum)),
                        ) => {}
                        (
                            DamageCase::WrongIdentity | DamageCase::WrongKind,
                            Err(InspectionError::Codec(CodecError::Identity)),
                        ) => {}
                        (
                            DamageCase::MalformedPayloadWithValidCrc,
                            Err(InspectionError::Codec(_)),
                        ) => {}
                        (DamageCase::TrailingByte, Err(InspectionError::Damage)) => {}
                        (_, Err(e)) => panic!("unexpected rejection for {case:?}: {e:?}"),
                        (_, Ok(_)) => panic!("damaged {case:?} snapshot was accepted"),
                    }
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
    }
}
fn repair_header_crc(image: &mut [u8]) {
    let crc = crc32c::crc32c(&image[..108]);
    image[108..112].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn snapshot_inspection_pressure_refunds_and_fencing_invalidates_accepted_evidence() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let mut partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let pool = ctx.memory().pool(Pool::Checkpoint);
                let used = pool.used();
                let limit = pool.limit();
                let hold = pool
                    .try_reserve(Capacity::new(
                        limit.bytes - used.bytes,
                        limit.items - used.items,
                    ))
                    .map_err(error)?;
                assert!(matches!(
                    SnapshotInspection::prepare(
                        partition.owner(),
                        io.clone(),
                        &partition.files[2],
                        SnapshotKind::State
                    ),
                    Err(InspectionError::Pressure(ReserveError::Exhausted))
                ));
                assert_eq!(pool.used(), limit);
                drop(hold);
                assert_eq!(pool.used(), used);
                let inspection = SnapshotInspection::prepare(
                    partition.owner(),
                    io.clone(),
                    &partition.files[2],
                    SnapshotKind::State,
                )
                .map_err(error)?;
                let occupied = pool.used();
                let hold = pool
                    .try_reserve(Capacity::new(
                        limit.bytes - occupied.bytes,
                        limit.items - occupied.items,
                    ))
                    .map_err(error)?;
                // The metadata read is accepted, but the exact image allocation
                // must still refuse pressure without mutating or returning evidence.
                assert!(matches!(
                    inspection.inspect().await,
                    Err(InspectionError::Buffer(BufferError::Reservation(
                        ReserveError::Exhausted
                    )))
                ));
                drop(hold);
                assert_eq!(pool.used(), used);
                assert!(matches!(
                    SnapshotInspection::prepare(
                        partition.owner(),
                        io.clone(),
                        &partition.files[2],
                        SnapshotKind::Index
                    ),
                    Err(InspectionError::Damage)
                ));
                let qualified = SnapshotInspection::prepare(
                    partition.owner(),
                    io.clone(),
                    &partition.files[2],
                    SnapshotKind::State,
                )
                .map_err(error)?
                .inspect()
                .await
                .map_err(error)?;
                let accepted = SnapshotInspection::prepare(
                    partition.owner(),
                    io,
                    &partition.files[2],
                    SnapshotKind::State,
                )
                .map_err(error)?;
                partition.owner.fence();
                assert!(qualified.validate(partition.owner()).is_err());
                assert!(matches!(
                    accepted.inspect().await,
                    Err(InspectionError::Cpu(_))
                ));
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}
