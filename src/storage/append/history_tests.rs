//! Actual old-segment scans after descriptor eviction, under fault and pressure.
use super::tests::{actor_native_input, launch_test, prepared, wait_test};
use super::*;
use crate::{
    buffer::OwnedBuffer,
    io::publication::FixturePublicationGate,
    resources::Count,
    runtime::{ShardContext, WorkerError},
    storage::{
        authority::qualification,
        creation::tests::{Fixture, check},
    },
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};
static SCAN_SERIAL: Mutex<()> = Mutex::new(());
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
async fn populate(
    ctx: &ShardContext,
    handle: &AppendHandle,
    binding: &Binding,
) -> Result<(), WorkerError> {
    let source = include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
    for n in 0..160 {
        let mut input = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), source.len())
            .map_err(error)?;
        input.as_mut_slice().copy_from_slice(source);
        input.as_mut_slice()[53..57].copy_from_slice(&(n * 3i32).to_be_bytes());
        let crc = crc32c::crc32c(&input.as_slice()[21..]);
        input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
        let proof = actor_native_input(ctx, handle, input).await?;
        let receipt = handle
            .submit(
                proof,
                binding.clone(),
                Instant::now() + Duration::from_secs(5),
            )
            .map_err(|(_, e)| error(e))?
            .await
            .map_err(|e| error(e.error))?;
        assert_eq!(receipt.base_offset, i64::from(n * 3));
    }
    assert_eq!(handle.frontiers().group_sequence, 161);
    Ok(())
}
struct SyncRelease(crate::io::append_parts::qualification::SyncGate);
impl Drop for SyncRelease {
    fn drop(&mut self) {
        self.0.release();
    }
}
struct Release(FixturePublicationGate);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}
#[test]
fn segment_history_cold_scan_pressure_detached_interest_and_captured_upper_bound() {
    let _serial = SCAN_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let inode = root.identity();
                let sync = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let _sync_release = SyncRelease(sync.try_clone().map_err(error)?);
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io,
                    Some(known),
                    162,
                    sync.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                populate(&ctx, &handle, &binding).await?;
                let boundary = handle.frontiers();
                // Scan dispatch itself holds no per-frame IO job. Pressure during
                // actual scan read admission is retriable and cannot fence append.
                let jobs = ctx.counts().budget(Count::FileJobs);
                let held = jobs
                    .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
                    .map_err(error)?;
                let rejected = handle.readback(0).map_err(error)?.await;
                assert!(matches!(rejected, Err(AppendError::Pressure)));
                drop(held);
                assert_eq!(
                    handle.flush().map_err(error)?.await.map_err(error)?,
                    boundary
                );
                let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                assert_eq!((read.base_offset, read.last_offset), (Some(0), Some(2)));
                drop(read);
                // The next old read is accepted and owns its actual source pin.
                // A concurrent append evicts another cache row but cannot broaden C.
                let gate = FixturePublicationGate::new();
                let _release = Release(gate.clone());
                segment_scan::fixture_gate(inode, gate.clone());
                let ticket = handle.readback(3).map_err(error)?;
                gate.wait_entered().await;
                let source =
                    include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                let mut input =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), source.len())
                        .map_err(error)?;
                input.as_mut_slice().copy_from_slice(source);
                input.as_mut_slice()[53..57].copy_from_slice(&480i32.to_be_bytes());
                let crc = crc32c::crc32c(&input.as_slice()[21..]);
                input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                let proof = actor_native_input(&ctx, &handle, input).await?;
                let mut pending = handle
                    .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                    .map_err(|(_, e)| error(e))?;
                sync.entered().await;
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (483, 480));
                std::future::poll_fn(|cx| {
                    use std::future::Future;
                    assert!(matches!(
                        std::pin::Pin::new(&mut pending).poll(cx),
                        std::task::Poll::Pending
                    ));
                    std::task::Poll::Ready(())
                })
                .await;
                // The shared FIFO lane cannot serve reads ahead of its older
                // gated writer. Release only after proving there was no ACK;
                // the read must still retain its earlier captured boundary.
                sync.release();
                let committed = pending.await.map_err(|e| error(e.error))?;
                assert_eq!(committed.base_offset, 480);
                gate.release();
                let read = ticket.await.map_err(error)?;
                assert_eq!(read.c, 480);
                assert_eq!(read.group_sequence, 161);
                assert_eq!(read.base_offset, Some(3));
                drop(read);
                // Repeat with cancelled interest, then require actual scan/source
                // retirement before another successful query. No false ACK exists.
                let gate = FixturePublicationGate::new();
                let _release = Release(gate.clone());
                segment_scan::fixture_gate(inode, gate.clone());
                let ticket = handle.readback(6).map_err(error)?;
                gate.wait_entered().await;
                drop(ticket);
                assert!(matches!(
                    handle.readback(0).map_err(error)?.await,
                    Err(AppendError::Pressure)
                ));
                gate.release();
                let mut done = false;
                for _ in 0..128 {
                    match handle.readback(0).map_err(error)?.await {
                        Ok(read) => {
                            assert_eq!(read.base_offset, Some(0));
                            done = true;
                            break;
                        }
                        Err(AppendError::Pressure) => {
                            compio::time::sleep(Duration::from_millis(1)).await
                        }
                        Err(e) => return Err(error(e)),
                    }
                }
                assert!(
                    done,
                    "cancelled accepted scan did not retire within bounded retries"
                );
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
}

#[test]
fn segment_history_corrupt_old_bytes_and_identity_after_warm_index_fence() {
    for header in [false, true] {
        let fixture = Fixture::new();
        let path = fixture.0.clone();
        let (send, receive) = mpsc::sync_channel::<Arc<AtomicBool>>(1);
        let (finished_send, finished_receive) = mpsc::sync_channel(1);
        let finished_receive = Arc::new(Mutex::new(finished_receive));
        let host = std::thread::spawn(move || {
            let Ok(done) = receive.recv_timeout(Duration::from_secs(20)) else {
                return;
            };
            use std::os::unix::fs::FileExt;
            let directory = std::fs::read_dir(path)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.is_dir())
                .unwrap();
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(directory.join("segment-0000000000000001.log"))
                .unwrap();
            let offset = if header { 16 } else { 352 + 61 };
            let mut byte = [0];
            file.read_exact_at(&mut byte, offset).unwrap();
            byte[0] ^= 1;
            file.write_all_at(&byte, offset).unwrap();
            file.sync_all().unwrap();
            done.store(true, Ordering::Release);
            finished_send.send(()).unwrap();
        });
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
            let send = send.clone();
            let finished = finished_receive.clone();
            async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let handle = AppendHandle::start_known(partition, io, known)
                        .await
                        .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    populate(&ctx, &handle, &binding).await?;
                    let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                    assert_eq!(read.base_offset, Some(0));
                    drop(read);
                    let done = Arc::new(AtomicBool::new(false));
                    send.send(done.clone()).map_err(error)?;
                    for _ in 0..1000 {
                        if done.load(Ordering::Acquire) {
                            break;
                        }
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                    assert!(done.load(Ordering::Acquire));
                    assert!(matches!(
                        handle.readback(0).map_err(error)?.await,
                        Err(AppendError::Damage)
                    ));
                    assert_eq!(handle.frontiers().c, 480);
                    assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                    // Host work is complete before the root/descriptor custody retires.
                    finished.lock().unwrap().try_recv().map_err(error)?;
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
        host.join().unwrap();
    }
}

#[test]
fn segment_history_closing_during_accepted_cold_scan_retires_original_source() {
    let _serial = SCAN_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let gate = FixturePublicationGate::new();
            let observer = gate.clone();
            let work = async move {
                let ctx = task_ctx;
                let stop = ctx.stop()?;
                let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let inode = root.identity();
                let handle = AppendHandle::start_known(partition, io, known)
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                populate(&ctx, &handle, &binding).await?;
                let _release = Release(gate.clone());
                segment_scan::fixture_gate(inode, gate.clone());
                let ticket = handle.readback(0).map_err(error)?;
                // The outer observer is the gate's sole entered subscriber.
                // Its return starts actual supervisor drain and signals this stop.
                stop.await;
                gate.release();
                // A scan still requiring a new per-frame operation refuses Closing;
                // its accepted source custody remains until the terminal and joins.
                assert!(matches!(ticket.await, Err(AppendError::Closed)));
                assert_eq!(handle.frontiers().c, 480);
                assert!(matches!(handle.flush(), Err(AppendError::Closed)));
                Ok(())
            };
            ctx.reserve_task(size_of_val(&work))
                .map_err(error)?
                .launch(work)
                .map_err(|(_, _, e)| error(e))?;
            observer.wait_entered().await;
            Ok(())
        },
    );
}

async fn append_pid(
    ctx: &ShardContext,
    handle: &AppendHandle,
    binding: &Binding,
    source: &[u8],
    pid: i64,
    sequence: i32,
) -> Result<CommittedAppend, WorkerError> {
    let mut input =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), source.len()).map_err(error)?;
    input.as_mut_slice().copy_from_slice(source);
    input.as_mut_slice()[43..51].copy_from_slice(&pid.to_be_bytes());
    input.as_mut_slice()[53..57].copy_from_slice(&sequence.to_be_bytes());
    let crc = crc32c::crc32c(&input.as_slice()[21..]);
    input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
    let proof = actor_native_input(ctx, handle, input).await?;
    handle
        .submit(
            proof,
            binding.clone(),
            Instant::now() + Duration::from_secs(5),
        )
        .map_err(|(_, e)| error(e))?
        .await
        .map_err(|e| error(e.error))
}

#[test]
fn segment_history_exact_five_complete_receipts_after_eviction_and_recovery_both_codecs() {
    for source in [
        include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
        include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
    ] {
        let fixture = Fixture::new();
        let originals = Arc::new(Mutex::new([None; 5]));
        let captured = originals.clone();
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
            let captured = captured.clone();
            async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let handle = AppendHandle::start_known(partition, io, known)
                        .await
                        .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    let mut receipts = [None; 5];
                    for (n, receipt) in receipts.iter_mut().enumerate() {
                        *receipt = Some(
                            append_pid(&ctx, &handle, &binding, source, 42, n as i32 * 3).await?,
                        );
                    }
                    let noise =
                        include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                    for n in 0..160 {
                        append_pid(&ctx, &handle, &binding, noise, 43, n * 3).await?;
                    }
                    assert_eq!(handle.frontiers().group_sequence, 166);
                    for n in (0..5).rev() {
                        let retry =
                            append_pid(&ctx, &handle, &binding, source, 42, n as i32 * 3).await?;
                        assert_eq!(
                            retry,
                            receipts[n].unwrap(),
                            "all receipt fields, including group SHA/seal/epoch/timestamp"
                        );
                    }
                    assert_eq!(handle.frontiers().group_sequence, 166);
                    *captured.lock().unwrap() = receipts;
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
        let expected = *originals.lock().unwrap();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let grants = qualification::issue(&ctx, &io, &owner, 42, 46, true).await?;
                    let receipt = io.root_directory(&root).map_err(error)?;
                    let root_dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let name = "topic-02020202020202020202020202020202-partition-0000000000";
                    let receipt = io
                        .open_descendant_directory(&root_dir, &[name])
                        .map_err(error)?;
                    let dir = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let binding = owner.binding().clone();
                    let handle = AppendHandle::recover(
                        owner,
                        io,
                        &root_dir,
                        &[name],
                        &dir,
                        RecoveryOrigin {
                            epoch: 7,
                            broker_time: intent.broker_time,
                        },
                        grants,
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    for (n, receipt) in expected.iter().enumerate() {
                        let retry =
                            append_pid(&ctx, &handle, &binding, source, 42, n as i32 * 3).await?;
                        assert_eq!(
                            retry,
                            receipt.unwrap(),
                            "full reconstructed receipt after recovery"
                        );
                    }
                    let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                    assert_eq!((read.base_offset, read.c), (Some(0), 495));
                    drop(read);
                    let checkpoint = handle
                        .checkpoint([74; 16])
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(checkpoint.c, 495);
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
    }
}
