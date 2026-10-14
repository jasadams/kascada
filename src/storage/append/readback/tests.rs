//! Host-side controlled truncation; no production mutation or truncation API.
use super::super::{AppendError, AppendHandle};
use crate::{
    resources::Pool,
    runtime::WorkerError,
    shared::LeasedArc,
    storage::{
        append::tests::{actor_native, launch_test, prepared, wait_test},
        authority::qualification as producer_authority,
        creation::tests::{Fixture, check},
    },
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}

fn committed_eof(bytes: &'static [u8]) {
    let fixture = Fixture::new();
    let root_path = fixture.0.clone();
    let (send, receive) = mpsc::sync_channel::<LeasedArc<AtomicBool>>(1);
    let (retired_send, retired_receive) = mpsc::sync_channel::<()>(1);
    let retired_receive = Arc::new(Mutex::new(retired_receive));
    // Synchronous host filesystem injection runs outside every owner thread.
    // This host control thread is test infrastructure, not a broker helper lane.
    let host = std::thread::spawn(move || {
        let gate = receive.recv_timeout(Duration::from_secs(10)).unwrap();
        let final_path = std::fs::read_dir(root_path)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.is_dir())
            .unwrap()
            .join("segment-0000000000000001.log");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(final_path)
            .unwrap();
        assert!(file.metadata().unwrap().len() > 352 + bytes.len() as u64);
        // Remove exactly the last native byte and all following activity/seal
        // bytes. The committed bound still requires the full native allocation.
        file.set_len(352 + bytes.len() as u64 - 1).unwrap();
        assert_eq!(file.metadata().unwrap().len(), 352 + bytes.len() as u64 - 1);
        drop(file);
        gate.get().store(true, Ordering::Release);
        drop(gate);
        retired_send.try_send(()).unwrap();
    });
    check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let send = send.clone();
        let retired_receive = retired_receive.clone();
        let task_ctx = ctx.clone();
        async move {
            let work = async move {
                let ctx = task_ctx;
                let gate =
                    LeasedArc::try_new(ctx.memory().pool(Pool::Native), AtomicBool::new(false))
                        .map_err(|(_, e)| error(e))?;
                let host_gate = gate.try_clone().map_err(error)?;
                let (_, known) =
                    producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_known(partition, io.clone(), known)
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, bytes).await?;
                let receipt = handle
                    .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                assert_eq!((receipt.base_offset, receipt.last_offset), (0, 2));
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().c,
                        handle.frontiers().d
                    ),
                    (3, 3, 3)
                );
                // The host cannot truncate before the actual commit receipt.
                send.try_send(host_gate).map_err(error)?;
                let deadline = Instant::now() + Duration::from_secs(10);
                while !gate.get().load(Ordering::Acquire) {
                    assert!(Instant::now() < deadline);
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                loop {
                    let done = retired_receive.lock().unwrap().try_recv();
                    match done {
                        Ok(()) => break,
                        Err(mpsc::TryRecvError::Empty) => {
                            assert!(Instant::now() < deadline);
                            compio::time::sleep(Duration::from_millis(1)).await;
                        }
                        Err(e) => return Err(error(e)),
                    }
                }
                drop(gate);
                let result = handle
                    .position(super::PositionQuery::Timestamp(1001))
                    .map_err(error)?
                    .await;
                assert!(
                    matches!(result, Err(AppendError::Damage)),
                    "short committed native returned success or wrong error"
                );
                assert_eq!(
                    (
                        handle.frontiers().a,
                        handle.frontiers().c,
                        handle.frontiers().d
                    ),
                    (3, 3, 3)
                );
                let fenced = match handle.readback(0) {
                    Err(e) => e,
                    Ok(ticket) => ticket
                        .await
                        .err()
                        .ok_or_else(|| error("fenced actor returned readback success"))?,
                };
                assert!(matches!(fenced, AppendError::Offline));
                let fenced = match handle.flush() {
                    Err(e) => e,
                    Ok(ticket) => ticket
                        .await
                        .err()
                        .ok_or_else(|| error("fenced actor returned flush success"))?,
                };
                assert!(matches!(fenced, AppendError::Offline));
                assert_eq!(handle.frontiers().c, 3);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
    host.join().unwrap();
}
#[test]
fn committed_none_eof_is_damage_and_fences_without_success() {
    committed_eof(include_bytes!(
        "../../../../tools/codec-fixtures/vectors/java-none.batch"
    ));
}
#[test]
fn committed_lz4_eof_is_damage_and_fences_without_success() {
    committed_eof(include_bytes!(
        "../../../../tools/codec-fixtures/vectors/java-lz4.batch"
    ));
}
