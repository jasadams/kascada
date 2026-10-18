//! Real canonical files and child-process SIGKILL, with independent host oracle.
use super::{
    coordinator_tests::{fence_for, native, qualified, topic, vector},
    tests::{launch_test, prepared, wait_test},
    *,
};
use crate::{
    runtime::WorkerError,
    storage::{
        authority::qualification,
        creation::tests::{Fixture, check, check_with_timeout},
    },
};
use std::{
    io::{BufRead, Write},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::Duration,
};
const WAIT: Duration = Duration::from_secs(30);
const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
const CHILD: &str = "storage::append::coordinator_recovery_tests::coordinator_recovery_child";
const ENV: &str = "KASCADA_COORDINATOR_RECOVERY_ROOT";
const TRANSACTION_ENV: &str = "KASCADA_TRANSACTION_RECOVERY_ROOT";
const TRANSACTION_CHILD: &str =
    "storage::append::coordinator_recovery_tests::transaction_recovery_child";
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
#[test]
fn transaction_recovery_child() {
    let Some(path) = std::env::var_os(TRANSACTION_ENV) else {
        return;
    };
    let path = PathBuf::from(path);
    let mode = std::env::var("KASCADA_TRANSACTION_RECOVERY_MODE").unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let output_path = path.clone();
    let notifier = std::thread::spawn(move || {
        let observation: String = rx.recv_timeout(WAIT).unwrap();
        std::fs::write(output_path.join("transaction-live.txt"), observation).unwrap();
        let mut out = std::io::stdout().lock();
        writeln!(out, "TRANSACTION_READY").unwrap();
        out.flush().unwrap();
    });
    check(&path, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let tx = tx.clone();
        let mode = mode.clone();
        async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                use super::coordinator_tests::{
                    TransactionAction as A, TransactionFixture, transaction_submit,
                };
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                if mode == "before-write" {
                    gate.hold_before_write();
                }
                let handle = if matches!(mode.as_str(), "before-write" | "before-sync") {
                    AppendHandle::start_sync_fixture(
                        partition,
                        io.clone(),
                        None,
                        4,
                        gate.try_clone().map_err(error)?,
                        None,
                    )
                    .await
                } else {
                    AppendHandle::start(partition, io.clone()).await
                }
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let mut state = TransactionFixture::new(b"crash".to_vec(), 500);
                transaction_submit(&ctx, &handle, &binding, &mut state, A::Initialize).await?;
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut state,
                    A::Enroll { topic: 2, count: 2 },
                )
                .await?;
                if mode == "snapshot" {
                    handle
                        .checkpoint([81; 16])
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                }
                if matches!(mode.as_str(), "before-write" | "before-sync") {
                    let mut intent = handle
                        .coordinator_intent()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    let (_, bytes) = state.encode(A::Commit, &intent);
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    intent
                        .authorize_transaction_fixture(&proof)
                        .map_err(error)?;
                    let _accepted = handle
                        .submit_coordinator_intent(
                            proof,
                            intent,
                            binding.clone(),
                            Instant::now() + WAIT,
                        )
                        .map_err(error)?;
                    gate.entered().await;
                    let committed = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(committed.version(), 2);
                    tx.try_send(committed.fixture_observation())
                        .map_err(error)?;
                    std::future::pending::<()>().await;
                }
                if mode != "ongoing" {
                    transaction_submit(&ctx, &handle, &binding, &mut state, A::Commit).await?;
                }
                if matches!(mode.as_str(), "partial" | "snapshot" | "terminal") {
                    transaction_submit(&ctx, &handle, &binding, &mut state, A::PartialMarkers)
                        .await?;
                }
                if mode == "terminal" {
                    transaction_submit(&ctx, &handle, &binding, &mut state, A::Markers).await?;
                    transaction_submit(&ctx, &handle, &binding, &mut state, A::Complete).await?;
                }
                if matches!(mode.as_str(), "snapshot" | "terminal") {
                    handle
                        .checkpoint([82; 16])
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                }
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                tx.try_send(state.fixture_observation()).map_err(error)?;
                std::future::pending::<()>().await;
                drop((state, handle, root, io));
                Ok(())
            })?;
            wait_test(task).await
        }
    });
    notifier.join().unwrap();
}

fn transaction_kill_fixture(mode: &str) -> Fixture {
    let fixture = Fixture::new();
    let mut child = ChildGuard(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                TRANSACTION_CHILD,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(TRANSACTION_ENV, &fixture.0)
            .env("KASCADA_TRANSACTION_RECOVERY_MODE", mode)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let output = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let reader = std::thread::spawn(move || {
        for line in std::io::BufReader::new(output).lines().take(64) {
            if line.unwrap().contains("TRANSACTION_READY") {
                tx.try_send(()).unwrap();
                return;
            }
        }
    });
    rx.recv_timeout(WAIT)
        .expect("child canonical transaction boundary");
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
    reader.join().unwrap();
    fixture
}

fn transaction_crash_case(mode: &str, version: u64, status: u8) {
    let fixture = transaction_kill_fixture(mode);
    let recovered = restart_mode_version(&fixture.0, true, 0, false, 1, version).unwrap();
    let live = std::fs::read_to_string(fixture.0.join("transaction-live.txt")).unwrap();
    if mode != "before-sync" {
        assert_eq!(live, recovered, "{mode}");
    }
    let transaction = recovered
        .lines()
        .find(|line| line.starts_with("T "))
        .unwrap();
    let encoded = transaction.split_whitespace().nth(2).unwrap();
    // The independent physical-log oracle compares ALL bytes below; this
    // direct semantic observation additionally fixes the requested outcome.
    let raw: Vec<u8> = encoded
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
        .collect();
    let record = crate::codec::state::RecordRef::payload(
        crate::codec::state::RecordKind::TransactionState,
        &raw,
    );
    assert!(
        matches!(record.field(7,crate::codec::state::Limits::default()).unwrap(),crate::codec::state::ValueRef::U8(v) if v==status)
    );
    std::fs::write(fixture.0.join("transaction-recovered.txt"), recovered).unwrap();
    let output = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_transaction_oracle.py"
        ))
        .arg("--disk")
        .arg(&fixture.0)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{mode}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!("{mode}: {}", String::from_utf8_lossy(&output.stdout));
    if matches!(mode, "snapshot" | "terminal") {
        let count = std::fs::read_dir(fixture.0.join(DIRECTORY))
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("checkpoint-")
            })
            .count();
        assert_eq!(count, 1, "superseded checkpoint must actually retire");
    }
}

#[test]
fn transaction_actual_sigkill_ongoing() {
    transaction_crash_case("ongoing", 2, 2);
}
#[test]
fn transaction_actual_sigkill_decision() {
    transaction_crash_case("decision", 3, 3);
}
#[test]
fn transaction_actual_sigkill_partial_markers() {
    transaction_crash_case("partial", 4, 3);
}
#[test]
fn transaction_actual_sigkill_replaced_snapshot() {
    transaction_crash_case("snapshot", 4, 3);
}
#[test]
fn transaction_actual_sigkill_terminal_empty_snapshot() {
    transaction_crash_case("terminal", 6, 5);
}
#[test]
fn transaction_actual_sigkill_before_decision_write() {
    transaction_crash_case("before-write", 2, 2);
}
#[test]
fn transaction_actual_sigkill_before_decision_sync() {
    transaction_crash_case("before-sync", 3, 3);
}

#[test]
fn transaction_wrong_bucket_stored_native_recovery_refuses() {
    use sha2::{Digest, Sha256};
    let hash = u64::from_be_bytes(Sha256::digest(b"crash")[..8].try_into().unwrap());
    let buckets = (2..32u32)
        .find(|count| hash % u64::from(*count) != 0)
        .unwrap();
    let fixture = transaction_kill_fixture("ongoing");
    assert!(restart_mode_version(&fixture.0, false, 0, false, buckets, 2).is_none());
}
pub(super) fn commands() -> Vec<Vec<u8>> {
    let mut out: Vec<_> = [
        "issued",
        "completed",
        "offset-commit",
        "terminal",
        "old-admitted-commit",
        "offset-expiry",
        "offset-recreate",
        "issued-again",
        "deleted",
        "standalone-vector",
    ]
    .iter()
    .map(|n| native(&format!("coordinator-{n}")))
    .collect();
    // Retain all committed history beyond the disposable 128 recent descriptors.
    // The third TopicId keeps these updates independent of the later topic fence.
    for version in 0..130 {
        out.push(vector(b"long", &[1, 2], version, 3000 + version));
    }
    out.push(fence_for(topic()));
    out
}
#[test]
fn coordinator_recovery_child() {
    let Some(path) = std::env::var_os(ENV) else {
        return;
    };
    let path = PathBuf::from(path);
    let (tx, rx) = mpsc::sync_channel(1);
    let notifier = std::thread::spawn(move || {
        let observation: String = rx.recv_timeout(WAIT).unwrap();
        std::fs::write(path.join("live.txt"), observation).unwrap();
        let mut out = std::io::stdout().lock();
        writeln!(out, "COORDINATOR_READY").unwrap();
        out.flush().unwrap();
    });
    let path = PathBuf::from(std::env::var_os(ENV).unwrap());
    check(&path, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let tx = tx.clone();
        async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let excluded =
                    std::env::var("KASCADA_KAS63_EXCLUDED_CRASH").is_ok_and(|v| v == "1");
                let gate = crate::io::publication::FixturePublicationGate::new();
                let handle = if excluded {
                    AppendHandle::start_checkpoint_fixture(
                        partition,
                        io.clone(),
                        None,
                        checkpoint::PublicationFixture {
                            fault: None,
                            after_burn: None,
                            pause: Some((
                                2,
                                crate::io::publication::FixturePublicationBoundary::DirectorySync,
                                gate.clone(),
                            )),
                        },
                    )
                    .await
                } else {
                    AppendHandle::start(partition, io.clone()).await
                }
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                for (index, bytes) in commands().into_iter().enumerate() {
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    handle
                        .submit_coordinator(proof, binding.clone(), Instant::now() + WAIT)
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                    if excluded && index == 9 {
                        handle.roll([97; 16]).map_err(error)?.await.map_err(error)?;
                    }
                }
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(state.version(), 141);
                // This child deliberately preserves genesis-only history for
                // its independent source/seal oracle. Snapshot replacement is
                // exercised by the separate repeated canonical lifecycle test.
                if excluded {
                    // Final reference is named but its outcome is still unknown;
                    // no actor disposal can run before the parent kills us.
                    let _ticket = handle.checkpoint([99; 16]).map_err(error)?;
                    gate.wait_entered().await;
                    tx.try_send(state.fixture_observation()).map_err(error)?;
                    std::future::pending::<()>().await;
                }
                tx.try_send(state.fixture_observation()).map_err(error)?;
                std::future::pending::<()>().await;
                drop((state, handle, root, io));
                Ok(())
            })?;
            wait_test(task).await
        }
    });
    notifier.join().unwrap();
}
struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn kill_fixture() -> Fixture {
    kill_fixture_mode(false)
}
fn kill_fixture_mode(excluded: bool) -> Fixture {
    let fixture = Fixture::new();
    let mut child = ChildGuard(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CHILD, "--nocapture", "--test-threads=1"])
            .env(ENV, &fixture.0)
            .env(
                "KASCADA_KAS63_EXCLUDED_CRASH",
                if excluded { "1" } else { "0" },
            )
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let output = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let reader = std::thread::spawn(move || {
        for line in std::io::BufReader::new(output).lines().take(64) {
            if line.unwrap().contains("COORDINATOR_READY") {
                tx.try_send(()).unwrap();
                return;
            }
        }
    });
    rx.recv_timeout(WAIT)
        .expect("child canonical coordinator stage");
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
    reader.join().unwrap();
    fixture
}
fn restart(path: &Path, should_pass: bool) -> Option<String> {
    restart_mode(path, should_pass, 0, false, 1)
}
fn restart_mode(
    path: &Path,
    should_pass: bool,
    cancel: u8,
    pressure: bool,
    buckets: u32,
) -> Option<String> {
    restart_mode_version(path, should_pass, cancel, pressure, buckets, 141)
}
fn restart_mode_version(
    path: &Path,
    should_pass: bool,
    cancel: u8,
    pressure: bool,
    buckets: u32,
    version: u64,
) -> Option<String> {
    let observation = std::sync::Arc::new(std::sync::Mutex::new(None));
    let result_observation = observation.clone();
    check(path, 1, 7, 1, move |ctx, io, root, owner, _| {
        let observation = observation.clone();
        async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, buckets).map_err(error)?;
                let grants = qualification::issue(&ctx, &io, &owner, 42, 46, true).await?;
                let r = io.root_directory(&root).map_err(error)?;
                let rd = r
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(r);
                let r = io
                    .open_descendant_directory(&rd, &[DIRECTORY])
                    .map_err(error)?;
                let dir = r
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(r);
                let pool = ctx.memory().pool(Pool::Coordinator).clone();
                let baseline = pool.used();
                let hold = if pressure {
                    let limit = pool.limit();
                    Some(
                        pool.try_reserve(crate::resources::Capacity::new(
                            limit.bytes - baseline.bytes,
                            limit.items - baseline.items,
                        ))
                        .map_err(error)?,
                    )
                } else {
                    None
                };
                crate::storage::source_replay::COORDINATOR_PAUSE.with(|value| value.set(cancel));
                let work = AppendHandle::recover(
                    owner,
                    io.clone(),
                    &rd,
                    &[DIRECTORY],
                    &dir,
                    RecoveryOrigin {
                        epoch: 7,
                        broker_time: 0,
                    },
                    grants,
                );
                let result = if cancel == 0 {
                    work.await
                } else {
                    use std::future::Future;
                    let mut work = Box::pin(work);
                    std::future::poll_fn(|cx| {
                        assert!(
                            work.as_mut().poll(cx).is_pending(),
                            "recovery escaped before cancellation stage"
                        );
                        if crate::storage::source_replay::COORDINATOR_PAUSE
                            .with(|v| v.get() == cancel + 2)
                        {
                            std::task::Poll::Ready(())
                        } else {
                            std::task::Poll::Pending
                        }
                    })
                    .await;
                    drop(work);
                    crate::storage::source_replay::COORDINATOR_PAUSE.with(|v| v.set(0));
                    let deadline = Instant::now() + WAIT;
                    while pool.used() != baseline {
                        assert!(
                            Instant::now() < deadline,
                            "cancelled coordinator credits did not retire"
                        );
                        ctx.reap_bounded().map_err(error)?;
                        yield_turn().await;
                    }
                    for count in [
                        crate::resources::Count::Groups,
                        crate::resources::Count::Members,
                        crate::resources::Count::Offsets,
                    ] {
                        assert_eq!(ctx.counts().budget(count).used().items, 0);
                    }
                    return Ok(());
                };
                drop(hold);
                if pressure {
                    assert!(matches!(result, Err(AppendError::Pressure)));
                }
                if !should_pass {
                    assert!(result.is_err(), "invalid required history went online");
                    return Ok(());
                }
                let handle = result.map_err(error)?;
                handle.ready().await.map_err(error)?;
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(state.version(), version);
                // Host receives observer bytes only after the runtime has retired.
                let observed = state.fixture_observation();
                *observation.lock().unwrap() = Some(observed);
                drop((state, handle, dir, rd, root, io));
                Ok(())
            })?;
            wait_test(task).await
        }
    });
    result_observation.lock().unwrap().take()
}
#[test]
fn coordinator_recovery_actual_sigkill_genesis_history_and_independent_oracle() {
    let fixture = kill_fixture();
    let recovered = restart(&fixture.0, true).unwrap();
    let live = std::fs::read_to_string(fixture.0.join("live.txt")).unwrap();
    assert_eq!(live, recovered);
    std::fs::write(fixture.0.join("recovered.txt"), recovered).unwrap();
    let output = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_recovery_oracle.py"
        ))
        .arg(&fixture.0)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!("{}", String::from_utf8_lossy(&output.stdout));
}

fn rewrite(fixture: &Fixture, mode: &str) {
    let path = fixture
        .0
        .join(DIRECTORY)
        .join("segment-0000000000000001.log");
    let result = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_recovery_oracle.py"
        ))
        .arg("--rewrite")
        .arg(path)
        .arg(mode)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
#[test]
fn coordinator_recovery_unsupported_required_history_keeps_owner_offline() {
    let fixture = kill_fixture();
    rewrite(&fixture, "unsupported");
    restart(&fixture.0, false);
}
#[test]
fn coordinator_recovery_malformed_required_history_keeps_owner_offline() {
    let fixture = kill_fixture();
    rewrite(&fixture, "malformed");
    restart(&fixture.0, false);
}
#[test]
fn coordinator_recovery_impossible_required_history_keeps_owner_offline() {
    let fixture = kill_fixture();
    rewrite(&fixture, "impossible");
    restart(&fixture.0, false);
}
#[test]
fn coordinator_recovery_native_crc_fault_keeps_owner_offline() {
    let fixture = kill_fixture();
    rewrite(&fixture, "corrupt-native");
    restart(&fixture.0, false);
}
#[test]
fn coordinator_recovery_valid_unsealed_tail_is_discarded() {
    let fixture = kill_fixture();
    rewrite(&fixture, "tail");
    let expected = std::fs::read_to_string(fixture.0.join("live.txt")).unwrap();
    assert_eq!(restart(&fixture.0, true).unwrap(), expected);
}
#[test]
fn coordinator_recovery_full32_retained_proofs_apply_only_after_seal() {
    let fixture = kill_fixture();
    rewrite(&fixture, "full32");
    let actual = restart(&fixture.0, true).unwrap();
    assert!(actual.starts_with("V 141\n"));
    // Reframing changes real fence coordinates, so compare via fresh disk model.
    std::fs::write(fixture.0.join("recovered.txt"), &actual).unwrap();
    let result = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_recovery_oracle.py"
        ))
        .arg("--reframed")
        .arg(&fixture.0)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn coordinator_recovery_cancel_full32_proofs_returns_all_coordinator_credits() {
    let fixture = kill_fixture();
    rewrite(&fixture, "full32");
    restart_mode(&fixture.0, false, 1, false, 1);
}
#[test]
fn coordinator_recovery_cancel_partially_applied_seal_returns_all_coordinator_credits() {
    let fixture = kill_fixture();
    rewrite(&fixture, "full32");
    restart_mode(&fixture.0, false, 2, false, 1);
}
#[test]
fn coordinator_recovery_pressure_refuses_without_serving() {
    let fixture = kill_fixture();
    restart_mode(&fixture.0, false, 0, true, 1);
}
#[test]
fn coordinator_recovery_wrong_bucket_authority_refuses() {
    let fixture = kill_fixture();
    restart_mode(&fixture.0, false, 0, false, 2);
}

#[test]
fn coordinator_snapshot_later_commands_repeated_roll_and_real_reopen_match_model() {
    let fixture = Fixture::new();
    let (tx, rx) = mpsc::sync_channel(1);
    // This finite 271-command/135 durable replacement workload needs its own
    // fixture lifetime under default-parallel qualification. The existing helper
    // bounds BOTH host completion and fixture drain; every operation/pressure
    // deadline and every assertion below remains independently enforced.
    check_with_timeout(&fixture.0, WAIT, move |ctx, io, root, owner, intent| {
        let tx = tx.clone();
        async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let mut inputs = String::new();
                let mut history = commands();
                let terminal_fence = history.pop().expect("independent topic fence");
                // Exceed the former 128 retained checkpoint/source history
                // boundary using complete repeated replacement lifecycles.
                for version in 130..260 {
                    history.push(vector(b"long", &[1, 2], version, 4000 + version));
                }
                history.push(terminal_fence);
                for (index, bytes) in history.into_iter().enumerate() {
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    handle
                        .submit_coordinator(proof, binding.clone(), Instant::now() + WAIT)
                        .map_err(|(_, e)| {
                            error(format!("lifecycle admission index{index}: {e:?}"))
                        })?
                        .await
                        .map_err(|e| {
                            error(format!("lifecycle append index{index}: {:?}", e.error))
                        })?;
                    let f = handle.frontiers();
                    use std::fmt::Write;
                    writeln!(
                        &mut inputs,
                        "{} {} {} {} {} {}",
                        index,
                        f.source_generation,
                        f.group_sequence,
                        f.source_position,
                        f.c,
                        bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
                    )
                    .map_err(error)?;
                    if index == 1
                        || index == 9
                        || index == 49
                        || index == 89
                        || index == 129
                        || index >= 141
                    {
                        // These are ordinary canonical public actor requests;
                        // pressure waits only for the previous accepted lane.
                        let old = handle
                            .coordinator_state()
                            .map_err(error)?
                            .await
                            .map_err(error)?;
                        let old_observation = old.fixture_observation();
                        let slots: Vec<_> = (0..64)
                            .filter_map(|slot| old.group(slot).map(|(id, _)| (slot, id.to_vec())))
                            .collect();
                        let deadline = Instant::now() + WAIT;
                        if index == 1 {
                            let members = ctx.counts().budget(crate::resources::Count::Members);
                            let before = members.used();
                            assert!(before.items > 0);
                            let hold = members
                                .try_reserve(crate::resources::Capacity::new(
                                    0,
                                    members.limit().items - before.items,
                                ))
                                .map_err(error)?;
                            let disk = ctx.disk().ordinary_used();
                            assert!(
                                matches!(
                                    handle.checkpoint([71; 16]).map_err(error)?.await,
                                    Err(AppendError::Pressure)
                                ),
                                "new member representation bypassed its retained quota"
                            );
                            assert_eq!(handle.frontiers().c, 2);
                            assert_eq!(
                                ctx.disk().ordinary_used(),
                                disk,
                                "prepublication pressure mutated physical objects"
                            );
                            assert_eq!(
                                handle
                                    .coordinator_state()
                                    .map_err(error)?
                                    .await
                                    .map_err(error)?
                                    .fixture_observation(),
                                old_observation
                            );
                            drop(hold);
                            while old.retirement_pending() > 0 {
                                if Instant::now() >= deadline {
                                    return Err(error("pressured candidate did not retire"));
                                }
                                yield_turn().await;
                            }
                            assert_eq!(
                                members.used(),
                                before,
                                "failed rebase leaked member credits"
                            );
                        }
                        loop {
                            let mut op = [73; 16];
                            op[14..].copy_from_slice(&(index as u16).to_le_bytes());
                            match handle.checkpoint(op).map_err(error)?.await {
                                Ok(cp) => {
                                    assert_eq!(cp.c, index as i64 + 1);
                                    break;
                                }
                                Err(AppendError::Pressure) if Instant::now() < deadline => {
                                    yield_turn().await
                                }
                                Err(e) => {
                                    return Err(error(format!(
                                        "lifecycle checkpoint index{index}: {e:?}"
                                    )));
                                }
                            }
                        }
                        let rebased = handle
                            .coordinator_state()
                            .map_err(error)?
                            .await
                            .map_err(error)?;
                        assert_eq!(rebased.version(), old.version());
                        assert_eq!(
                            rebased.fixture_source_allocations().len(),
                            1,
                            "live root still retains native command frames after snapshot"
                        );
                        for (slot, id) in slots {
                            assert_eq!(rebased.group(slot).unwrap().0, id);
                        }
                        assert_eq!(
                            old.fixture_observation(),
                            old_observation,
                            "pinned predecessor changed"
                        );
                        drop((rebased, old));
                        loop {
                            let mut op = [74; 16];
                            op[14..].copy_from_slice(&(index as u16).to_le_bytes());
                            match handle.roll(op).map_err(error)?.await {
                                Ok(_) => break,
                                Err(AppendError::Pressure) if Instant::now() < deadline => {
                                    yield_turn().await
                                }
                                Err(e) => {
                                    return Err(error(format!(
                                        "lifecycle roll index{index}: {e:?}"
                                    )));
                                }
                            }
                        }
                    }
                }
                // The final fence remains authoritative after all replacements.
                let before_refusal = handle.frontiers();
                let bytes = vector(b"long", &[1, 2], 260, 9000);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                let refusal = handle
                    .submit_coordinator(proof, binding.clone(), Instant::now() + WAIT)
                    .map_err(|(_, e)| error(e))?
                    .await;
                assert!(matches!(
                    refusal,
                    Err(AppendRejection {
                        error: AppendError::Invalid,
                        ..
                    })
                ));
                assert_eq!(handle.frontiers().a, before_refusal.a);
                assert_eq!(handle.frontiers().c, before_refusal.c);
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let live = state.fixture_observation();
                drop(state);
                handle.fixture_stop();
                let deadline = Instant::now() + WAIT;
                while !handle.fixture_retired() {
                    if Instant::now() >= deadline {
                        return Err(error("checkpoint actor failed to retire"));
                    }
                    yield_turn().await;
                }
                tx.try_send((inputs, live)).map_err(error)?;
                drop((handle, root, io));
                Ok(())
            })?;
            wait_test(task).await
        }
    });
    let (inputs, live) = rx.recv().unwrap();
    std::fs::write(fixture.0.join("inputs.txt"), inputs).unwrap();
    std::fs::write(fixture.0.join("live.txt"), live).unwrap();
    // A distinct runtime opens the actual surviving canonical files and authority.
    let recovered = restart_mode_version(&fixture.0, true, 0, false, 1, 271).unwrap();
    std::fs::write(fixture.0.join("recovered.txt"), recovered).unwrap();
    let output = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_lifecycle_oracle.py"
        ))
        .arg(&fixture.0)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!("{}", String::from_utf8_lossy(&output.stdout));
}

#[test]
fn coordinator_recovery_qualified_final_exclusion_reclaims_present_old_source_and_checkpoint() {
    let fixture = kill_fixture_mode(true);
    let directory = fixture.0.join(DIRECTORY);
    assert!(directory.join("segment-0000000000000001.log").exists());
    assert!(directory.join("checkpoint-0000000000000002").exists());
    // Independently decode all ACTUAL sealed sources before recovery removes
    // the excluded prefix; this oracle never trusts the Rust snapshot reducer.
    let result = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_recovery_oracle.py"
        ))
        .arg("--multi-live")
        .arg(&fixture.0)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let recovered = restart(&fixture.0, true).unwrap();
    std::fs::write(fixture.0.join("recovered.txt"), recovered).unwrap();
    let result = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_recovery_oracle.py"
        ))
        .arg("--observations")
        .arg(&fixture.0)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(!directory.join("segment-0000000000000001.log").exists());
    assert!(!directory.join("checkpoint-0000000000000002").exists());
    assert!(directory.join("segment-0000000000000003.log").exists());
    assert!(directory.join("checkpoint-0000000000000004").exists());
}
