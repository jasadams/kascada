//! Actual SIGKILL after real publication barriers, followed by a fresh runtime.
//! This tests process-crash recovery on the same filesystem; it does not simulate
//! power loss or establish device/cache persistence beyond declared fsync assumptions.
use super::*;
use crate::{
    io::publication::{FixturePublicationBoundary as Boundary, FixturePublicationGate as Gate},
    runtime::WorkerError,
    storage::{
        Phase,
        creation::{
            qualification as q,
            tests::{Fixture, check, definition},
        },
    },
};
use std::{
    io::{BufRead, Write},
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(10);
const ROOT_ENV: &str = "KASCADA_PREPARATION_CRASH_ROOT";
const INDEX_ENV: &str = "KASCADA_PREPARATION_CRASH_INDEX";
const READY: &str = "KASCADA_PREPARATION_PHYSICAL_BARRIER_READY";
const CHILD_TEST: &str = "storage::preparation::crash_tests::crash_child_entrypoint";
fn error(error: impl ToString) -> WorkerError {
    WorkerError(error.to_string())
}
fn literal(text: &str) -> Vec<u8> {
    let digits: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
        .collect()
}
fn expected() -> [Vec<u8>; 3] {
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
fn destination(root: &Path) -> PathBuf {
    root.join(Names::new(&definition()).directory())
}
/// Same bounded, explicit pre-mutation backpressure handling as ordinary
/// qualification callers. Mutated/unknown failures are never retried here.
async fn execute(
    mut permit: PreparationPermit,
    pause: Option<(usize, Gate)>,
) -> Result<PreparedPartition, WorkerError> {
    for attempt in 0..4 {
        let io = Rc::clone(&permit.io);
        if let Some((index, gate)) = &pause {
            permit = permit.fixture_pause(*index, Boundary::DirectorySync, gate.clone());
        }
        let receipt = permit.execute();
        let outcome = receipt.wait().map_err(error)?.await.map_err(error)?;
        drop(receipt);
        match outcome {
            Ok(prepared) => return Ok(prepared),
            Err(failure) => match failure.into_refusal() {
                Ok((owner, grant, _)) if attempt < 3 => {
                    compio::time::sleep(Duration::from_millis(1)).await;
                    permit = owner
                        .prepare_empty(grant, &io)
                        .map_err(|(_, _, e)| error(e))?;
                }
                Ok((_, _, refusal)) => return Err(error(refusal)),
                Err(failure) => return Err(error(failure.error)),
            },
        }
    }
    unreachable!("bounded fixture attempts terminate")
}
/// The entrypoint is inert during normal runs. Only the parent test launches it
/// with an isolated root and exact boundary index; it cannot issue production grants.
#[test]
fn crash_child_entrypoint() {
    let Some(root) = std::env::var_os(ROOT_ENV) else {
        return;
    };
    let index: usize = std::env::var(INDEX_ENV).unwrap().parse().unwrap();
    assert!(index < 3);
    let root = PathBuf::from(root);
    let gate = Gate::new();
    let observer = gate.clone();
    let notifier = std::thread::spawn(move || {
        let deadline = Instant::now() + WAIT;
        while !observer.entered() {
            assert!(
                Instant::now() < deadline,
                "physical publication barrier not reached"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let stdout = std::io::stdout();
        let mut output = stdout.lock();
        writeln!(output, "{READY}:{index}").unwrap();
        output.flush().unwrap();
        // Deliberately never release the barrier: the parent kills the entire
        // process before the finite qualification gate timeout. No owner blocks.
    });
    check(&root, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let gate = gate.clone();
        async move {
            let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            let permit = owner
                .prepare_empty(grant, &io)
                .map_err(|(_, _, e)| error(e))?;
            execute(permit, Some((index, gate))).await?;
            Err(error(
                "parent failed to kill process at held physical barrier",
            ))
        }
    });
    notifier.join().unwrap();
}
/// Always reap an owned subprocess, including a failed readiness assertion.
struct KillChild(Child);
impl Drop for KillChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[test]
fn killed_after_each_file_namespace_barrier_recovers_same_intent_in_fresh_runtime() {
    for index in 0..3 {
        let fixture = Fixture::new();
        let mut child = KillChild(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
                .env(ROOT_ENV, &fixture.0)
                .env(INDEX_ENV, index.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let output = child.0.stdout.take().unwrap();
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            for line in std::io::BufReader::new(output).lines().take(32) {
                let line = line.unwrap();
                if line.contains(READY) {
                    ready_tx.send(line).unwrap();
                    return;
                }
            }
        });
        let readiness = ready_rx
            .recv_timeout(WAIT)
            .expect("child did not establish real physical barrier");
        assert!(readiness.contains(&format!("{READY}:{index}")));
        // SIGKILL terminates all owner/helper threads without running Rust drops,
        // normal Foundation drain, or a graceful storage shutdown.
        child.0.kill().unwrap();
        let status = child.0.wait().unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        reader.join().unwrap();
        let physical = destination(&fixture.0);
        let literal = expected();
        for (slot, name) in FINALS.iter().enumerate() {
            if slot <= index {
                assert_eq!(std::fs::read(physical.join(name)).unwrap(), literal[slot]);
            } else {
                assert!(
                    !physical.join(name).exists(),
                    "future file published across held barrier"
                );
            }
        }
        assert_eq!(std::fs::read_dir(&physical).unwrap().count(), index + 1);
        let prefix_inodes: Vec<_> = FINALS
            .iter()
            .take(index + 1)
            .map(|name| {
                let metadata = std::fs::metadata(physical.join(name)).unwrap();
                (metadata.dev(), metadata.ino())
            })
            .collect();
        let intent_before = std::fs::read(fixture.0.join(q::NAME)).unwrap();
        assert_eq!(intent_before.len(), q::LENGTH);
        check(
            &fixture.0,
            2,
            9,
            2,
            |ctx, io, root, owner, intent| async move {
                let grant = q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                    .await
                    .map_err(error)?;
                assert_eq!(grant.intent(), &intent);
                let prepared = execute(
                    owner
                        .prepare_empty(grant, &io)
                        .map_err(|(_, _, e)| error(e))?,
                    None,
                )
                .await?;
                assert_eq!(prepared.owner().phase(), Phase::Nonserving);
                assert_eq!(prepared.evidence().creation_epoch(), 7);
                assert_eq!(prepared.evidence().current_epoch(), 9);
                assert_eq!(prepared.evidence().broker_incarnation(), 2);
                assert_eq!(prepared.evidence().operation(), intent.operation);
                assert_eq!(prepared.evidence().generation_high_water(), 2);
                assert_eq!(prepared.retained_file_count(), 3);
                assert_eq!(prepared.retained_capacity(), Capacity::new(724, 3));
                assert_eq!(ctx.disk().ordinary_used(), Capacity::new(996, 4));
                assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
                Ok(())
            },
        );
        // Inspection happens after actual fresh owner/helper joins. These new
        // host opens compare independent immutable fixture bytes, not encoder output.
        for (slot, name) in FINALS.iter().enumerate() {
            assert_eq!(std::fs::read(physical.join(name)).unwrap(), literal[slot]);
        }
        assert_eq!(std::fs::read_dir(&physical).unwrap().count(), 3);
        for (name, (device, inode)) in FINALS.iter().zip(prefix_inodes) {
            let metadata = std::fs::metadata(physical.join(name)).unwrap();
            assert_eq!(
                (metadata.dev(), metadata.ino()),
                (device, inode),
                "recovery replaced an already published prefix inode"
            );
        }
        assert_eq!(
            std::fs::read(fixture.0.join(q::NAME)).unwrap(),
            intent_before
        );
    }
}
