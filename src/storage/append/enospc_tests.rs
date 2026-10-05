//! Opt-in real tmpfs capacity exhaustion; no injected errno or power-loss claim.
use super::{
    tests::{actor_native, launch_test, prepared, wait_test},
    *,
};
use crate::{
    disk::DiskClass,
    io::append_parts::qualification::SyncGate,
    runtime::WorkerError,
    shared::LeasedArc,
    storage::creation::tests::{Fixture, check},
};
use std::{
    ffi::CString,
    io::Write,
    os::unix::ffi::OsStrExt,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}

#[test]
fn actual_tmpfs_enospc_fences_accepted_actor_without_committed_success() {
    let Some(base) = std::env::var_os("KASCADA_APPEND_ENOSPC_ROOT") else {
        eprintln!("NOT EXECUTED: real ENOSPC requires isolated KASCADA_APPEND_ENOSPC_ROOT tmpfs");
        return;
    };
    let base = std::path::PathBuf::from(base);
    let name = CString::new(base.as_os_str().as_bytes()).unwrap();
    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // Host-only qualification: statfs writes the complete output on success.
    assert_eq!(
        unsafe { libc::statfs(name.as_ptr(), stats.as_mut_ptr()) },
        0
    );
    let stats = unsafe { stats.assume_init() };
    assert_eq!(stats.f_type as u64, 0x0102_1994, "isolated tmpfs required");
    let total = stats.f_blocks.checked_mul(stats.f_bsize as u64).unwrap();
    assert!(
        total > 0 && total <= 64 * 1024 * 1024,
        "tmpfs must be <=64MiB"
    );
    let path = base.join(format!("kascada-append-enospc-{}", std::process::id()));
    std::fs::create_dir(&path).unwrap();
    let fixture = Fixture(path.clone());
    let (tx, rx) = mpsc::sync_channel::<LeasedArc<AtomicBool>>(1);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let done_rx = std::sync::Arc::new(std::sync::Mutex::new(done_rx));
    let host = std::thread::spawn(move || {
        let signal = rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path.join("qualification-filler"))
            .unwrap();
        let chunk = [0x79u8; 65536];
        let mut written = 0usize;
        loop {
            assert!(
                written < 32 * 1024 * 1024,
                "bounded fill did not reach ENOSPC"
            );
            match file.write(&chunk) {
                Ok(0) => panic!("unexpected zero host write"),
                Ok(n) => written += n,
                Err(e) if e.raw_os_error() == Some(libc::ENOSPC) => break,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => panic!("host fill: {e}"),
            }
        }
        drop(file);
        signal.get().store(true, Ordering::Release);
        done_tx.try_send(signal).unwrap();
    });
    check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let tx = tx.clone();
        let done_rx = done_rx.clone();
        async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = SyncGate::prepare(&ctx).map_err(error)?;
                let actor_gate = gate.try_clone().map_err(error)?;
                let signal =
                    LeasedArc::try_new(ctx.memory().pool(Pool::Native), AtomicBool::new(false))
                        .map_err(|(_, e)| error(e))?;
                let host_signal = signal.try_clone().map_err(error)?;
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    None,
                    2,
                    actor_gate,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let before = ctx.disk().category_used(DiskClass::Log);
                assert_eq!(before, 320);
                tx.try_send(host_signal).map_err(error)?;
                let deadline = Instant::now() + Duration::from_secs(10);
                while !signal.get().load(Ordering::Acquire) {
                    assert!(Instant::now() < deadline, "host fill deadline");
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                // Recover and retire the exact host alias before qualification
                // can finish; observing the atomic alone would leave a Drop race.
                let returned = loop {
                    match done_rx.lock().unwrap().try_recv() {
                        Ok(alias) => break alias,
                        Err(mpsc::TryRecvError::Empty) => {}
                        Err(e) => return Err(error(e)),
                    }
                    assert!(Instant::now() < deadline, "host alias retirement deadline");
                    compio::time::sleep(Duration::from_millis(1)).await;
                };
                drop((returned, signal));
                let bytes = include_bytes!(
                    "../../../tools/codec-fixtures/vectors/boundaries/native-limit.batch"
                );
                assert_eq!(bytes.len(), 1048576);
                assert_eq!(i64::from_be_bytes(bytes[43..51].try_into().unwrap()), -1);
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let ticket = handle
                    .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                    .map_err(|(_, e)| error(e))?;
                let deadline = Instant::now() + Duration::from_secs(10);
                while gate.failure_code().is_none() {
                    if gate.is_entered() {
                        gate.release();
                        break;
                    }
                    assert!(Instant::now() < deadline, "actual write terminal deadline");
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(
                    gate.failure_code(),
                    Some(libc::ENOSPC),
                    "actual WriteAt errno required"
                );
                let refusal = ticket
                    .await
                    .expect_err("full tmpfs must not publish success");
                assert!(matches!(refusal.error, AppendError::Offline));
                assert!(
                    refusal.native.is_none(),
                    "accepted source cannot be returned"
                );
                let f = handle.frontiers();
                assert_eq!((f.a, f.d, f.c), (1, 0, 0));
                assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                let retained = ctx.disk().category_used(DiskClass::Log);
                assert!(
                    retained >= before + bytes.len() as u64,
                    "complete growth retained on uncertain write"
                );
                drop((gate, handle));
                compio::time::sleep(Duration::from_millis(3)).await;
                assert_eq!(ctx.disk().category_used(DiskClass::Log), retained);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
    host.join().unwrap();
}
