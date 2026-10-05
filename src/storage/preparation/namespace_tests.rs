//! Independent namespace damage fixtures. Durable intent is recorded first;
//! all host mutation/readback occurs outside the owner runtime.
use super::{PreparationError, PreparationFailure, PreparationPermit, PreparedPartition};
use crate::{
    disk::DiskClass,
    io::IoError,
    resources::Capacity,
    runtime::WorkerError,
    storage::{
        Phase,
        creation::{
            qualification as q,
            tests::{Fixture, check},
        },
    },
};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    rc::Rc,
    time::Duration,
};

const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
const FINALS: [&str; 3] = [
    "segment-0000000000000001.log",
    "checkpoint-0000000000000002",
    "partition.state",
];
const TEMPS: [&str; 3] = [
    ".new-05050505050505050505050505050505-0",
    ".new-05050505050505050505050505050505-1",
    ".new-05050505050505050505050505050505-2",
];
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn literal(text: &str) -> Vec<u8> {
    let digits: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).unwrap())
        .collect()
}
fn vectors() -> [Vec<u8>; 3] {
    [
        literal(include_str!(
            "../../../tests/fixtures/storage-v1/segment-header.hex"
        )),
        literal(include_str!(
            "../../../tests/fixtures/storage-v1/empty-checkpoint.hex"
        )),
        literal(include_str!(
            "../../../tests/fixtures/storage-v1/fresh-partition-state.hex"
        )),
    ]
}
fn record_intent(fixture: &Fixture) {
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            Ok(())
        },
    );
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 1);
}
// Fixture backpressure is bounded and retries only the engine's proven
// pre-mutation refusal, preserving its exact owner/grant. Damage never retries.
async fn execute(
    mut permit: PreparationPermit,
) -> Result<Result<PreparedPartition, PreparationFailure>, WorkerError> {
    for attempt in 0..4 {
        let io = Rc::clone(&permit.io);
        let receipt = permit.execute();
        let outcome = receipt.wait().map_err(error)?.await.map_err(error)?;
        drop(receipt);
        match outcome {
            Ok(prepared) => return Ok(Ok(prepared)),
            Err(failure) => match failure.into_refusal() {
                Err(failure) => return Ok(Err(failure)),
                Ok((owner, grant, refusal)) => {
                    if attempt == 3 {
                        return Err(error(refusal));
                    }
                    assert_eq!(owner.phase(), Phase::Nonserving);
                    compio::time::sleep(Duration::from_millis(1)).await;
                    permit = owner
                        .prepare_empty(grant, &io)
                        .map_err(|(_, _, e)| error(e))?;
                }
            },
        }
    }
    unreachable!("bounded fixture retry returns on final iteration")
}
#[derive(Debug, PartialEq, Eq)]
struct Entry {
    name: String,
    device: u64,
    inode: u64,
    links: u64,
    bytes: Option<Vec<u8>>,
    target: Option<PathBuf>,
}
fn snapshot(path: &Path) -> Vec<Entry> {
    let mut entries: Vec<_> = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let path = entry.path();
            let metadata = std::fs::symlink_metadata(&path).unwrap();
            Entry {
                name: entry.file_name().into_string().unwrap(),
                device: metadata.dev(),
                inode: metadata.ino(),
                links: metadata.nlink(),
                bytes: metadata.is_file().then(|| std::fs::read(&path).unwrap()),
                target: metadata
                    .file_type()
                    .is_symlink()
                    .then(|| std::fs::read_link(&path).unwrap()),
            }
        })
        .collect();
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    entries
}
fn refuse_unchanged(fixture: &Fixture, content_damage: bool) {
    let path = fixture.0.join(DIRECTORY);
    let before = snapshot(&path);
    let root_before = snapshot(&fixture.0);
    check(
        &fixture.0,
        2,
        9,
        2,
        move |ctx, io, root, owner, intent| async move {
            let grant = q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            let permit = owner
                .prepare_empty(grant, &io)
                .map_err(|(_, _, e)| error(e))?;
            let failure = match execute(permit).await? {
                Err(failure) => failure,
                Ok(_) => return Err(error("damaged namespace produced PreparedPartition")),
            };
            assert_eq!(failure.owner.phase(), Phase::Offline);
            match &failure.error {
                PreparationError::Damage => {}
                PreparationError::Io(IoError::System(error)) if !content_damage => {
                    assert_eq!(error.raw_os_error(), Some(libc::ENOTRECOVERABLE));
                }
                other => return Err(error(format!("unexpected refusal: {other}"))),
            }
            assert!(
                failure.into_refusal().is_err(),
                "damage was treated as reversible pressure"
            );
            assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
            assert_eq!(ctx.disk().ordinary_used(), Capacity::new(272, 1));
            Ok(())
        },
    );
    assert_eq!(snapshot(&path), before);
    assert_eq!(snapshot(&fixture.0), root_before);
}
#[test]
fn unknown_higher_generation_and_foreign_temporaries_are_never_imported_or_removed() {
    for name in [
        "unexpected",
        "segment-0000000000000003.log",
        "checkpoint-0000000000000004",
        ".new-06060606060606060606060606060606-0",
        ".new-05050505050505050505050505050505-3",
    ] {
        let fixture = Fixture::new();
        record_intent(&fixture);
        let path = fixture.0.join(DIRECTORY);
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join(name), b"foreign bytes must survive").unwrap();
        refuse_unchanged(&fixture, false);
    }
}
#[test]
fn exact_temporary_corruption_and_oversized_prefix_are_damage() {
    for oversized in [false, true] {
        let fixture = Fixture::new();
        record_intent(&fixture);
        let path = fixture.0.join(DIRECTORY);
        std::fs::create_dir(&path).unwrap();
        let mut bytes = vectors()[0].clone();
        if oversized {
            bytes.push(0);
        } else {
            bytes.truncate(17);
            bytes[16] ^= 1;
        }
        std::fs::write(path.join(TEMPS[0]), bytes).unwrap();
        refuse_unchanged(&fixture, true);
    }
}
#[test]
fn exact_final_and_temporary_hardlinks_refuse_without_retiring_either_name() {
    for final_file in [false, true] {
        let fixture = Fixture::new();
        record_intent(&fixture);
        let path = fixture.0.join(DIRECTORY);
        std::fs::create_dir(&path).unwrap();
        let name = if final_file { FINALS[0] } else { TEMPS[0] };
        std::fs::write(
            path.join(name),
            &vectors()[0][..if final_file { 160 } else { 1 }],
        )
        .unwrap();
        // Both links occupy allowed components. Refusal cannot be explained
        // merely by encountering an unknown alias name.
        std::fs::hard_link(path.join(name), path.join(TEMPS[1])).unwrap();
        refuse_unchanged(&fixture, false);
    }
    let fixture = Fixture::new();
    record_intent(&fixture);
    let path = fixture.0.join(DIRECTORY);
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join(FINALS[0]), &vectors()[0]).unwrap();
    std::fs::hard_link(path.join(FINALS[0]), fixture.0.join("outside-alias")).unwrap();
    refuse_unchanged(&fixture, false);
}
#[test]
fn exact_temporary_symlink_and_directory_never_become_cleanup_candidates() {
    for symlink in [false, true] {
        let fixture = Fixture::new();
        record_intent(&fixture);
        let path = fixture.0.join(DIRECTORY);
        std::fs::create_dir(&path).unwrap();
        if symlink {
            std::os::unix::fs::symlink("missing", path.join(TEMPS[0])).unwrap();
        } else {
            std::fs::create_dir(path.join(TEMPS[0])).unwrap();
        }
        refuse_unchanged(&fixture, false);
    }
}
#[test]
fn exact_same_intent_partial_temporary_resumes_each_stage_without_temporary_debt() {
    let expected = vectors();
    for stage in 0..3 {
        let fixture = Fixture::new();
        record_intent(&fixture);
        let path = fixture.0.join(DIRECTORY);
        std::fs::create_dir(&path).unwrap();
        for index in 0..stage {
            std::fs::write(path.join(FINALS[index]), &expected[index]).unwrap();
        }
        let length = expected[stage].len() / 2 + 1;
        std::fs::write(path.join(TEMPS[stage]), &expected[stage][..length]).unwrap();
        check(
            &fixture.0,
            2,
            9,
            2,
            |ctx, io, root, owner, intent| async move {
                let grant = q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                    .await
                    .map_err(error)?;
                let permit = owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?;
                let prepared = execute(permit)
                    .await?
                    .map_err(|failure| error(failure.error))?;
                assert_eq!(prepared.owner().phase(), Phase::Nonserving);
                assert_eq!(prepared.evidence().operation(), [5; 16]);
                assert_eq!(prepared.evidence().generation_high_water(), 2);
                assert_eq!(prepared.evidence().creation_epoch(), 7);
                assert_eq!(prepared.evidence().current_epoch(), 9);
                assert_eq!(prepared.retained_capacity(), Capacity::new(724, 3));
                assert_eq!(prepared.retained_file_count(), 3);
                assert_eq!(ctx.disk().ordinary_used(), Capacity::new(996, 4));
                assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
                Ok(())
            },
        );
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 3);
        for (index, name) in FINALS.iter().enumerate() {
            assert_eq!(std::fs::read(path.join(name)).unwrap(), expected[index]);
        }
        for name in TEMPS {
            assert!(!path.join(name).exists());
        }
    }
}
