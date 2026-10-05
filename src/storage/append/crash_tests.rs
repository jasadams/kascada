//! SIGKILL of the actual canonical actor, before sync and after published receipts.
//! This is process-crash image evidence, not power-loss or KAS-17 recovery evidence.
use super::{
    AppendHandle,
    tests::{actor_native, launch_test, prepared, wait_test},
};
use crate::{
    runtime::WorkerError,
    storage::{
        authority::qualification,
        creation::tests::{Fixture, check},
    },
};
use std::{
    future::Future,
    io::{BufRead, Write},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    pin::Pin,
    process::{Child, Command, Stdio},
    sync::mpsc,
    task::{Context, Waker},
    time::{Duration, Instant},
};

const WAIT: Duration = Duration::from_secs(15);
const ROOT_ENV: &str = "KASCADA_APPEND_CRASH_ROOT";
const STAGE_ENV: &str = "KASCADA_APPEND_CRASH_STAGE";
const CODEC_ENV: &str = "KASCADA_APPEND_CRASH_CODEC";
const READY: &str = "KASCADA_APPEND_CRASH_PHYSICAL_STAGE";
const CHILD_TEST: &str = "storage::append::crash_tests::append_crash_child_entrypoint";
const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
const SEGMENT: &str = "segment-0000000000000001.log";
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn source(codec: usize) -> &'static [u8] {
    match codec {
        0 => include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch"),
        1 => include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        _ => panic!("bounded codec index"),
    }
}

/// Inert except for the exact isolated parent-launched child environment.
#[test]
fn append_crash_child_entrypoint() {
    let Some(path) = std::env::var_os(ROOT_ENV) else {
        return;
    };
    let stage: usize = std::env::var(STAGE_ENV).unwrap().parse().unwrap();
    let codec: usize = std::env::var(CODEC_ENV).unwrap().parse().unwrap();
    assert!(stage < 3 && codec < 2);
    let path = PathBuf::from(path);
    // Fixture control is allocated on the host before any owner/native admission.
    // The shard sends one nonblocking terminal stage notification; stdout belongs
    // exclusively to the host notifier, not a blocking shard syscall.
    let (sender, receiver) = mpsc::sync_channel::<()>(1);
    let notifier = std::thread::spawn(move || {
        receiver
            .recv_timeout(WAIT)
            .expect("actor physical stage not reached");
        let mut output = std::io::stdout().lock();
        writeln!(output, "{READY}:{stage}:{codec}").unwrap();
        output.flush().unwrap();
    });
    check(&path, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let sender = sender.clone();
        async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let actor_gate = gate.try_clone().map_err(error)?;
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    2,
                    actor_gate,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, source(codec)).await?;
                let mut ticket = handle
                    .submit(proof, binding, Instant::now() + WAIT)
                    .map_err(|(_, e)| error(e))?;
                gate.entered().await;
                let f = handle.frontiers();
                assert_eq!((f.a, f.d, f.c), (3, 0, 0));
                assert_eq!(io.snapshot().sync_active, 1);
                assert!(
                    Pin::new(&mut ticket)
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                if stage == 1 {
                    gate.release();
                    ticket.await.map_err(|e| error(e.error))?;
                    let f = handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!((f.a, f.d, f.c, f.group_sequence), (3, 3, 3, 2));
                } else if stage == 2 {
                    // Accepted loss of interest neither cancels physical work nor
                    // fabricates a receipt. Flush proves actual later publication.
                    drop(ticket);
                    gate.release();
                    let f = handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!((f.a, f.d, f.c, f.group_sequence), (3, 3, 3, 2));
                }
                sender.try_send(()).map_err(error)?;
                // Parent kills the entire process. Retain gate/handle/IO/root/task;
                // no graceful Foundation shutdown or actor Rust drops may run.
                std::future::pending::<()>().await;
                drop((gate, handle, io, root));
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
    notifier.join().unwrap();
    panic!("parent did not SIGKILL the held child");
}

struct KillChild(Child);
impl Drop for KillChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn literal_segment() -> Vec<u8> {
    let digits: String = include_str!("../../../tests/fixtures/storage-v1/segment-header.hex")
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).unwrap())
        .collect()
}
/// Independently walks fixed wire frame lengths and compares the *entire*
/// original immutable Kafka payload following the assigned native header.
/// This observes readable process-crash bytes; even a complete seal before
/// fdatasync does not establish producer success or power-loss durability.
fn inspect_image<'a>(image: &'a [u8], original: &[u8]) -> &'a [u8] {
    let literal = literal_segment();
    assert_eq!(&image[..160], literal);
    let mut offset = 160;
    let mut kinds = Vec::new();
    let mut native = None;
    while offset < image.len() {
        assert!(image.len() - offset >= 32);
        assert_eq!(&image[offset..offset + 4], b"KFR1");
        let kind = u16::from_le_bytes(image[offset + 4..offset + 6].try_into().unwrap());
        let length =
            u64::from_le_bytes(image[offset + 8..offset + 16].try_into().unwrap()) as usize;
        let end = offset.checked_add(32).unwrap().checked_add(length).unwrap();
        assert!(end <= image.len());
        if kind == 1 {
            assert!(native.is_none());
            native = Some(&image[offset + 32..end]);
        }
        kinds.push(kind);
        offset = end;
    }
    assert_eq!(offset, image.len());
    // EpochStart + seal, NativeBatch + ProducerActivity + seal.
    assert_eq!(kinds, [2, 3, 1, 2, 3]);
    let native = native.unwrap();
    assert_eq!(native.len(), original.len());
    assert_eq!(&native[61..], &original[61..]);
    assert_eq!(i64::from_be_bytes(native[..8].try_into().unwrap()), 0);
    native
}
fn oracle(path: &Path) {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
    let output = Command::new("python3")
        .arg(repo.join("tools/storage_oracle.py"))
        .args(["decode", "--kind", "native_stream", "--native-evidence"])
        .arg(repo.join("tools/codec-fixtures/vectors/java-decoder-evidence.json"))
        .arg("--native-source-dir")
        .arg(repo.join("tools/codec-fixtures/vectors"))
        .arg(path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("\"c\": 3"));
    assert!(text.contains("\"truncate_to\": null"));
    assert_eq!(text.matches("\"sequence\":").count(), 2);
}

#[test]
fn actual_sigkill_before_sync_and_after_published_receipt_or_detached_interest() {
    for codec in 0..2 {
        for stage in 0..3 {
            let fixture = Fixture::new();
            let mut child = KillChild(
                Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
                    .env(ROOT_ENV, &fixture.0)
                    .env(STAGE_ENV, stage.to_string())
                    .env(CODEC_ENV, codec.to_string())
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::inherit())
                    .spawn()
                    .unwrap(),
            );
            let output = child.0.stdout.take().unwrap();
            let (sender, receiver) = mpsc::sync_channel(1);
            let reader = std::thread::spawn(move || {
                for line in std::io::BufReader::new(output).lines().take(64) {
                    let line = line.unwrap();
                    if line.contains(READY) {
                        sender.try_send(line).unwrap();
                        return;
                    }
                }
            });
            let ready = receiver
                .recv_timeout(WAIT)
                .expect("child did not establish asserted actor stage");
            assert!(ready.contains(&format!("{READY}:{stage}:{codec}")));
            child.0.kill().unwrap();
            assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
            reader.join().unwrap();
            let physical = fixture.0.join(DIRECTORY).join(SEGMENT);
            // Fresh host open *after* wait/reap, without child cleanup/fsync.
            let image = std::fs::read(&physical).unwrap();
            let native = inspect_image(&image, source(codec));
            if std::env::var_os("KASCADA_APPEND_CRASH_ORACLE").as_deref()
                == Some(std::ffi::OsStr::new("1"))
            {
                oracle(&physical);
            }
            if let Some(path) = std::env::var_os("KASCADA_APPEND_CRASH_EVIDENCE_DIR") {
                let path = PathBuf::from(path);
                std::fs::create_dir_all(&path).unwrap();
                let codec_name = if codec == 0 { "java-none" } else { "java-lz4" };
                let stage_name = ["before-sync", "acknowledged", "detached-flushed"][stage];
                let stem = format!("{codec_name}-{stage_name}");
                std::fs::write(path.join(format!("{stem}.log")), &image).unwrap();
                std::fs::write(path.join(format!("{stem}.batch")), native).unwrap();
            }
        }
    }
}
