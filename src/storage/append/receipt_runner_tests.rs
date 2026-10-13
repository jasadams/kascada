//! Env-gated adapter for the external observer; no alternate storage engine.
use super::{
    tests::{actor_native, launch_test, prepared, wait_test},
    *,
};
use crate::{
    config::BrokerConfig,
    runtime::WorkerError,
    storage::{
        authority::qualification,
        creation::tests::{FixtureOwner, check_on_partition},
    },
};
use sha2::{Digest, Sha256};
use std::{io::Write, path::PathBuf, sync::mpsc, time::Duration};
// Event values are bounded fixed strings, numbers or numeric arrays. Debug
// formatting emits valid JSON for these types; no external/unescaped text.
macro_rules! event {
    ({ $($key:literal : $value:expr),* $(,)? }) => {{
        let fields = [$(format!("{:?}:{:?}", $key, $value)),*];
        format!("{{{}}}", fields.join(","))
    }};
}
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn hash(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|v| format!("{v:02x}"))
        .collect()
}
fn batch(codec: &str, sequence: i32) -> Vec<u8> {
    let mut bytes = match codec {
        "none" => include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").to_vec(),
        "lz4" => include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").to_vec(),
        _ => panic!("codec"),
    };
    bytes[53..57].copy_from_slice(&sequence.to_be_bytes());
    let crc = crc32c::crc32c(&bytes[21..]);
    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
    bytes
}
async fn retained_metadata(
    io: &std::rc::Rc<IoAdapter>,
    root: &crate::storage::root::RootLease,
    directory: &str,
    generation: u64,
) -> Result<crate::io::FileMetadata, WorkerError> {
    let r = io.root_directory(root).map_err(error)?;
    let rd = r
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(r);
    let r = io
        .open_descendant_directory(&rd, &[directory])
        .map_err(error)?;
    let dir = r
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(r);
    let name = format!("segment-{generation:016}.log");
    let r = io.open_directory_file(&dir, &name).map_err(error)?;
    let file = r
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(r);
    let r = io.named_file_metadata(&dir, &file, &name).map_err(error)?;
    let metadata = r
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(r);
    Ok(metadata)
}
#[test]
fn receipt_runner_child() {
    let Some(root) = std::env::var_os("KASCADA_RECEIPT_ROOT") else {
        return;
    };
    let phase = std::env::var("KASCADA_RECEIPT_PHASE").unwrap();
    let case = std::env::var("KASCADA_RECEIPT_CASE").unwrap();
    let codec = std::env::var("KASCADA_RECEIPT_CODEC").unwrap();
    if case == "concurrent" {
        assert_eq!(phase, "write");
        concurrent_child(PathBuf::from(root), codec);
        return;
    }
    let shard = std::env::var("KASCADA_RECEIPT_SHARD")
        .unwrap()
        .parse()
        .unwrap();
    assert!(matches!(phase.as_str(), "write" | "recover" | "verify"));
    assert!(matches!(
        case.as_str(),
        "clean"
            | "kill"
            | "interrupted"
            | "lost"
            | "publication"
            | "pressure"
            | "write-error"
            | "unsealed"
            | "ordinary"
            | "emergency"
    ));
    // All blocking stdout lives on this bounded host notifier, never the shard.
    let (sender, receiver) = mpsc::sync_channel::<String>(8);
    let notifier = std::thread::spawn(move || {
        while let Ok(event) = receiver.recv_timeout(Duration::from_secs(30)) {
            let mut out = std::io::stdout().lock();
            writeln!(out, "KASCADA_RECEIPT_EVENT {event}").unwrap();
            out.flush().unwrap();
            if event == "{\"kind\":\"done\"}" {
                return;
            }
        }
        panic!("receipt adapter failed to complete");
    });
    let completed = sender.clone();
    let partition: u32 = std::env::var("KASCADA_RECEIPT_PARTITION")
        .unwrap_or_else(|_| "0".into())
        .parse()
        .unwrap();
    let directory = format!("topic-02020202020202020202020202020202-partition-{partition:010}");
    check_on_partition(
        &PathBuf::from(root),
        FixtureOwner {
            boot: 1,
            epoch: 7,
            assignment: 1,
            shard,
        },
        BrokerConfig {
            shards: 2,
            ..Default::default()
        },
        partition,
        move |ctx, io, root, owner, intent| {
            let (phase, case, codec, sender) =
                (phase.clone(), case.clone(), codec.clone(), sender.clone());
            let directory = directory.clone();
            let task_ctx = ctx.clone();
            async move {
                let work = async move {
                    let ctx = task_ctx;
                    sender
                        .try_send(event!({"kind":"owner", "shard":ctx.shard()}))
                        .map_err(error)?;
                    let grants =
                        qualification::issue(&ctx, &io, &owner, 42, 46, phase != "write").await?;
                    let binding = owner.binding().clone();
                    let mut emergency = Vec::new();
                    if case == "emergency" {
                        let limits = ctx.config().disk_limits();
                        let before = ctx.disk().emergency_used();
                        assert_eq!(before, Capacity::ZERO);
                        emergency.push(
                            ctx.disk()
                                .try_reserve_emergency(limits.emergency_bytes)
                                .map_err(error)?,
                        );
                        assert!(ctx.disk().try_reserve_emergency(1).is_err());
                        assert_eq!(ctx.disk().emergency_used().bytes, limits.emergency_bytes);
                        drop(emergency.pop());
                        assert_eq!(ctx.disk().emergency_used(), Capacity::ZERO);
                        for _ in 0..limits.emergency_objects {
                            emergency.push(ctx.disk().try_reserve_emergency(0).map_err(error)?);
                        }
                        let full = ctx.disk().ordinary_used();
                        assert!(ctx.disk().try_reserve_emergency(1).is_err());
                        assert_eq!(ctx.disk().ordinary_used(), full);
                        assert_eq!(ctx.disk().emergency_used(), Capacity::ZERO);
                        drop(emergency.pop());
                        emergency.push(
                            ctx.disk()
                                .try_reserve_emergency(limits.emergency_bytes)
                                .map_err(error)?,
                        );
                        assert_eq!(ctx.disk().ordinary_used(), full);
                        sender.try_send(event!({"kind":"reserve_exhaustion", "stage":phase,"pool":"emergency","bytes":limits.emergency_bytes,"objects":limits.emergency_objects,"mechanism":"synthetic-pending-unused-reservations","funded_mutation":"unavailable-no-storage-consumer"})).map_err(error)?;
                    }
                    let mut sync_gate = None;
                    let handle = if phase != "write" {
                        let r = io.root_directory(&root).map_err(error)?;
                        let rd = r
                            .wait()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .map_err(error)?;
                        drop(r);
                        let r = io
                            .open_descendant_directory(&rd, &[&directory])
                            .map_err(error)?;
                        let dir = r
                            .wait()
                            .map_err(error)?
                            .await
                            .map_err(error)?
                            .map_err(error)?;
                        drop(r);
                        AppendHandle::recover(
                            owner,
                            io.clone(),
                            &rd,
                            &[&directory],
                            &dir,
                            RecoveryOrigin {
                                epoch: 7,
                                broker_time: 0,
                            },
                            grants,
                        )
                        .await
                        .map_err(|e| error(("recovered writer start", e)))?
                    } else {
                        let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                        if case == "publication" {
                            AppendHandle::start_checkpoint_fixture(partition, io.clone(), Some(grants.1), checkpoint::PublicationFixture {
                                fault: Some((2, crate::io::publication::FixturePublicationFault::DirectorySync)), pause:None, after_burn:None,
                            }).await.map_err(error)?
                        } else if case == "interrupted"
                            || case == "unsealed"
                            || case == "lost"
                            || case == "pressure"
                            || case == "write-error"
                        {
                            let gate =
                                crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                                    .map_err(error)?;
                            if case == "write-error" {
                                gate.inject_interrupted_short_write_error();
                            }
                            let handle = AppendHandle::start_sync_fixture(
                                partition,
                                io.clone(),
                                Some(grants.1),
                                2,
                                gate.try_clone().map_err(error)?,
                                None,
                            )
                            .await
                            .map_err(error)?;
                            sync_gate = Some(gate);
                            handle
                        } else {
                            AppendHandle::start_known(partition, io.clone(), grants.1)
                                .await
                                .map_err(error)?
                        }
                    };
                    handle
                        .ready()
                        .await
                        .map_err(|e| error(("actor ready", e)))?;
                    if phase != "write" {
                        let restored = handle.frontiers().c;
                        let mut checkpoint_generation = 0;
                        if phase == "recover" {
                            let source = batch(&codec, if restored == 0 { 2147483646 } else { 1 });
                            let proof = actor_native(&ctx, &handle, &source)
                                .await
                                .map_err(|e| error(("native validation", e)))?;
                            let receipt = handle
                                .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                                .map_err(|(_, e)| error(("restart append enqueue", e)))?
                                .await
                                .map_err(|e| error(("restart append", e.error)))?;
                            assert_eq!(
                                (receipt.base_offset, receipt.last_offset),
                                (restored, restored + 2)
                            );
                            sender.try_send(event!({"kind":"receipt", "operation":"restart-append", "base":receipt.base_offset,"last":receipt.last_offset,"content_sha256":hash(&source[61..]),"image_sha256":receipt.image_sha256,"group_sequence":receipt.group_sequence,"source_generation":handle.frontiers().source_generation})).map_err(error)?;
                            let cp = handle
                                .checkpoint([93; 16])
                                .map_err(error)?
                                .await
                                .map_err(error)?;
                            checkpoint_generation = cp.generation;
                        }
                        let c = handle.frontiers().c;
                        for offset in (0..c).step_by(3) {
                            let mut captured = None;
                            for attempt in 1..=32 {
                                match handle.readback(offset).map_err(error)?.await {
                                    Ok(read) => {
                                        captured = Some(read);
                                        break;
                                    }
                                    // Driver rejects before read admission while the prior
                                    // source's physical retirement still owns the slot.
                                    // No accepted/unknown IO outcome is retried.
                                    Err(AppendError::Pressure) => {
                                        sender.try_send(event!({"kind":"readback_refusal", "offset":offset,"attempt":attempt,"outcome":"preadmission-Pressure"})).map_err(error)?;
                                        compio::time::sleep(Duration::from_millis(1)).await;
                                    }
                                    Err(e) => return Err(error(("readback", e))),
                                }
                            }
                            let read = captured.ok_or_else(|| {
                                error(("readback preadmission pressure exhausted", offset))
                            })?;
                            let native = read
                                .native()
                                .ok_or_else(|| error("missing retained batch"))?;
                            sender.try_send(event!({"kind":"readback", "base":read.base_offset.unwrap(),"last":read.last_offset.unwrap(),"content_sha256":hash(&native[61..])})).map_err(error)?;
                        }
                        if phase == "recover" {
                            let mut rolled = None;
                            for attempt in 1..=32 {
                                match handle.roll([94; 16]).map_err(error)?.await {
                                    Ok(receipt) => {
                                        rolled = Some(receipt);
                                        break;
                                    }
                                    Err(AppendError::Pressure) => {
                                        sender.try_send(event!({"kind":"roll_refusal", "attempt":attempt,"outcome":"preflight-Pressure"})).map_err(error)?;
                                        compio::time::sleep(Duration::from_millis(1)).await;
                                    }
                                    Err(e) => return Err(error(("restart roll", e))),
                                }
                            }
                            let rolled = rolled.ok_or_else(|| {
                                error("restart roll preflight pressure exhausted")
                            })?;
                            assert_eq!(rolled.c, c);
                            sender.try_send(event!({"kind":"restart_rolled", "c":c,"source_generation":handle.frontiers().source_generation})).map_err(error)?;
                        }
                        sender.try_send(event!({"kind":"recovered", "restored_c":restored,"c":c,"checkpoint":checkpoint_generation})).map_err(error)?;
                    } else {
                        let source = batch(&codec, 2147483646);
                        if case == "ordinary" {
                            use crate::disk::DiskClass;
                            let before = handle.frontiers();
                            let retained = ctx.disk().category_used(DiskClass::Log);
                            let available = ctx.config().disk_limits().log_bytes - retained;
                            let held = ctx
                                .disk()
                                .try_reserve_class(DiskClass::Log, available)
                                .map_err(error)?;
                            let proof = actor_native(&ctx, &handle, &source).await?;
                            let rejected = handle
                                .submit(
                                    proof,
                                    binding.clone(),
                                    Instant::now() + Duration::from_secs(5),
                                )
                                .map_err(|(_, e)| error(e))?
                                .await
                                .unwrap_err();
                            assert!(matches!(rejected.error, AppendError::Pressure));
                            assert!(rejected.native.is_some());
                            drop(rejected);
                            assert_eq!(handle.frontiers(), before);
                            assert_eq!(
                                ctx.disk().category_used(DiskClass::Log),
                                ctx.config().disk_limits().log_bytes
                            );
                            assert_eq!(ctx.disk().emergency_used(), Capacity::ZERO);
                            drop(held);
                            assert_eq!(ctx.disk().category_used(DiskClass::Log), retained);
                            let temporary = ctx.disk().category_used(DiskClass::Temporary);
                            let held = ctx
                                .disk()
                                .try_reserve_class(
                                    DiskClass::Temporary,
                                    ctx.config().disk_limits().temporary_bytes - temporary,
                                )
                                .map_err(error)?;
                            assert!(matches!(
                                handle.checkpoint([90; 16]).map_err(error)?.await,
                                Err(AppendError::Pressure)
                            ));

                            assert_eq!(handle.frontiers(), before);
                            assert_eq!(ctx.disk().category_used(DiskClass::Log), retained);
                            assert_eq!(ctx.disk().emergency_used(), Capacity::ZERO);
                            drop(held);
                            assert_eq!(ctx.disk().category_used(DiskClass::Temporary), temporary);
                            sender.try_send(event!({"kind":"reserve_exhaustion","pool":"ordinary-Log-and-Temporary","mechanism":"synthetic-pending-unused-reservations","outcome":"prewrite-Pressure-native-returned","source_generation":before.source_generation,"a":before.a,"c":before.c,"retained_log_bytes":retained})).map_err(error)?;
                        }
                        let proof = actor_native(&ctx, &handle, &source).await?;
                        let ticket = handle
                            .submit(
                                proof,
                                binding.clone(),
                                Instant::now() + Duration::from_secs(5),
                            )
                            .map_err(|(_, e)| error(e))?;
                        if case == "write-error" {
                            let result = ticket.await;
                            assert!(result.is_err());
                            assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                            let gate = sync_gate.as_ref().unwrap();
                            assert_eq!(gate.failure_code(), Some(libc::EIO));
                            let offsets = gate.write_attempt_offsets();
                            assert_eq!(offsets[0], offsets[1]);
                            assert_eq!(offsets[2], offsets[0] + 2);
                            assert_eq!(handle.frontiers().c, 0);
                            sender.try_send(event!({"kind":"write_fault", "mechanism":"injected-EINTR-actual-2-byte-write-injected-EIO","attempt_offsets":offsets})).map_err(error)?;
                        } else if let Some(gate) = sync_gate.as_ref() {
                            gate.entered().await;
                            let held = if case == "pressure" {
                                let jobs = ctx.counts().budget(crate::resources::Count::FileJobs);
                                Some(
                                    jobs.try_reserve(Capacity::new(
                                        0,
                                        jobs.limit().items - jobs.used().items,
                                    ))
                                    .map_err(error)?,
                                )
                            } else {
                                None
                            };
                            assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 0));
                            if case == "interrupted" || case == "unsealed" {
                                sender.try_send(event!({"kind":"kill_gate", "mechanism":"actual-SIGKILL-before-fdatasync"})).map_err(error)?;
                                std::future::pending::<()>().await;
                            }
                            if case == "lost" {
                                drop(ticket);
                                gate.release();
                                handle.flush().map_err(error)?.await.map_err(error)?;
                                assert_eq!((handle.frontiers().d, handle.frontiers().c), (3, 3));
                                sender.try_send(event!({"kind":"unknown", "operation":"append-0", "mechanism":"dropped-ticket-flushed"})).map_err(error)?;
                            } else {
                                gate.release();
                                let receipt = ticket.await.map_err(|e| error(e.error))?;
                                sender.try_send(event!({"kind":"receipt", "operation":"append-0", "base":receipt.base_offset,"last":receipt.last_offset,"content_sha256":hash(&source[61..]),"image_sha256":receipt.image_sha256,"group_sequence":receipt.group_sequence,"source_generation":handle.frontiers().source_generation})).map_err(error)?;
                            }
                            drop(held);
                            if case == "pressure" {
                                sender.try_send(event!({"kind":"pressure", "mechanism":"injected-file-job-exhaustion-after-accepted-sync"})).map_err(error)?;
                            }
                        } else {
                            let receipt = ticket.await.map_err(|e| error(e.error))?;
                            sender.try_send(event!({"kind":"receipt", "operation":"append-0", "base":receipt.base_offset,"last":receipt.last_offset,"content_sha256":hash(&source[61..]),"image_sha256":receipt.image_sha256,"group_sequence":receipt.group_sequence,"source_generation":handle.frontiers().source_generation})).map_err(error)?;
                        }
                        if case == "ordinary" {
                            use crate::disk::DiskClass;
                            let before = handle.frontiers();
                            let physical =
                                retained_metadata(&io, &root, &directory, before.source_generation)
                                    .await?;
                            let original =
                                handle.readback(0).map_err(error)?.await.map_err(error)?;
                            let content = hash(
                                original
                                    .native()
                                    .ok_or_else(|| error("committed prefix missing"))?,
                            );
                            drop(original);
                            let retained = ctx.disk().category_used(DiskClass::Log);
                            let held = ctx
                                .disk()
                                .try_reserve_class(
                                    DiskClass::Log,
                                    ctx.config().disk_limits().log_bytes - retained,
                                )
                                .map_err(error)?;
                            let next = batch(&codec, 1);
                            let proof = actor_native(&ctx, &handle, &next).await?;
                            let rejected = handle
                                .submit(
                                    proof,
                                    binding.clone(),
                                    Instant::now() + Duration::from_secs(5),
                                )
                                .map_err(|(_, e)| error(e))?
                                .await
                                .unwrap_err();
                            assert!(
                                matches!(rejected.error, AppendError::Pressure)
                                    && rejected.native.is_some()
                            );
                            drop(rejected);
                            assert_eq!(handle.frontiers(), before);
                            drop(held);
                            assert_eq!(ctx.disk().category_used(DiskClass::Log), retained);
                            let temporary = ctx.disk().category_used(DiskClass::Temporary);
                            let held = ctx
                                .disk()
                                .try_reserve_class(
                                    DiskClass::Temporary,
                                    ctx.config().disk_limits().temporary_bytes - temporary,
                                )
                                .map_err(error)?;
                            assert!(matches!(
                                handle.roll([88; 16]).map_err(error)?.await,
                                Err(AppendError::Pressure)
                            ));
                            assert_eq!(handle.frontiers(), before);
                            drop(held);
                            assert_eq!(ctx.disk().category_used(DiskClass::Temporary), temporary);
                            let original =
                                handle.readback(0).map_err(error)?.await.map_err(error)?;
                            assert_eq!(
                                hash(
                                    original
                                        .native()
                                        .ok_or_else(|| error("prefix lost after refusal"))?
                                ),
                                content
                            );
                            assert_eq!(
                                retained_metadata(&io, &root, &directory, before.source_generation)
                                    .await?,
                                physical
                            );
                            sender.try_send(event!({"kind":"retained_prefix","c":before.c,"source_generation":before.source_generation,"content_sha256":content,"root_device":root.identity().device(),"root_inode":root.identity().inode(),"retained_log_bytes":retained,"file_device":physical.device,"file_inode":physical.inode,"file_bytes":physical.length,"file_links":physical.links})).map_err(error)?;
                        }
                        if case == "kill" {
                            sender.try_send(event!({"kind":"kill_gate", "mechanism":"actual-SIGKILL-after-receipt"})).map_err(error)?;
                            std::future::pending::<()>().await;
                        }
                        if case == "write-error" {
                            // The attempted append is terminal Offline, never retried.
                        } else if case == "publication" {
                            assert!(matches!(
                                handle.checkpoint([91; 16]).map_err(error)?.await,
                                Err(AppendError::Offline)
                            ));
                            assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                            sender.try_send(event!({"kind":"fault", "mechanism":"injected-final-state-directory-sync-error"})).map_err(error)?;
                        } else {
                            handle
                                .checkpoint([91; 16])
                                .map_err(|e| error(("checkpoint enqueue", e)))?
                                .await
                                .map_err(|e| error(("checkpoint", e)))?;
                            let mut rolled = None;
                            let mut refusals = 0;
                            for _ in 0..32 {
                                match handle
                                    .roll([92; 16])
                                    .map_err(|e| error(("roll enqueue", e)))?
                                    .await
                                {
                                    Ok(receipt) => {
                                        rolled = Some(receipt);
                                        break;
                                    }
                                    // The roll actor returns Pressure only before publication
                                    // acceptance. Attempted publication failures fence Offline.
                                    Err(AppendError::Pressure) => {
                                        refusals += 1;
                                        sender.try_send(event!({"kind":"roll_refusal","attempt":refusals,"outcome":"preflight-Pressure"})).map_err(error)?;
                                        compio::time::sleep(Duration::from_millis(1)).await;
                                    }
                                    Err(e) => return Err(error(("roll", e))),
                                }
                            }
                            assert_eq!(
                                rolled
                                    .ok_or_else(|| error((
                                        "roll preflight pressure exhausted",
                                        refusals
                                    )))?
                                    .c,
                                3
                            );
                            sender.try_send(event!({"kind":"rolled", "preflight_pressure_refusals":refusals})).map_err(error)?;
                        }
                    }
                    drop(handle);
                    if case == "emergency" {
                        assert_eq!(
                            ctx.disk().emergency_used().bytes,
                            ctx.config().disk_limits().emergency_bytes
                        );
                        drop(emergency);
                        assert_eq!(ctx.disk().emergency_used(), Capacity::ZERO);
                        sender.try_send(event!({"kind":"reserve_refund","pool":"emergency","bytes":0,"ordinary_mutation":"completed-without-emergency-borrowing"})).map_err(error)?;
                    }
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        },
    );
    // This event follows actual Foundation drain and zero count/byte lease checks.
    // The host ledger does not infer receipts from this success event.
    // The closure's sender is gone; use a separate stdout only after shard join.
    completed.try_send(event!({"kind":"done"})).unwrap();
    notifier.join().unwrap();
}

/// Cross-owner coordination contains flags only, never partition state or receipts.
struct ReleaseSync<'a>(&'a crate::io::append_parts::qualification::SyncGate);
impl Drop for ReleaseSync<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}
fn concurrent_child(root: PathBuf, codec: String) {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let progress = Arc::new(AtomicUsize::new(0));
    let (sender, receiver) = mpsc::sync_channel::<String>(128);
    let notifier = std::thread::spawn(move || {
        while let Ok(event) = receiver.recv_timeout(Duration::from_secs(30)) {
            let mut out = std::io::stdout().lock();
            writeln!(out, "KASCADA_RECEIPT_EVENT {event}").unwrap();
            out.flush().unwrap();
            if event == "{\"kind\":\"done\"}" {
                return;
            }
        }
        panic!("concurrent adapter incomplete");
    });
    let completed = sender.clone();
    crate::storage::creation::tests::check_on_owners(
        &root,
        BrokerConfig {
            shards: 2,
            ..Default::default()
        },
        move |ctx, io, root, owner, intent| {
            let (codec, sender, progress) = (codec.clone(), sender.clone(), progress.clone());
            let task_ctx = ctx.clone();
            async move {
                let task_progress = progress.clone();
                let failed_progress = progress.clone();
                let failed_sender = sender.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let shard = ctx.shard();
                    sender
                        .try_send(event!({"kind":"owner", "shard":shard}))
                        .map_err(error)?;
                    let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let binding = owner.binding().clone();
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                        .map_err(error)?;
                    let _release = ReleaseSync(&gate);
                    let handle = AppendHandle::start_sync_fixture(
                        partition,
                        io.clone(),
                        Some(known),
                        2,
                        gate.try_clone().map_err(error)?,
                        None,
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    let source = batch(&codec, 2147483646);
                    let proof = actor_native(&ctx, &handle, &source).await?;
                    if shard == 1 {
                        let deadline = Instant::now() + Duration::from_secs(5);
                        while task_progress.load(Ordering::Acquire) < 1 {
                            assert!(Instant::now() < deadline, "hot pressure never reached");
                            compio::time::sleep(Duration::from_millis(1)).await;
                        }
                        gate.release();
                        let receipt = handle
                            .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                            .map_err(|(_, e)| error(e))?
                            .await
                            .map_err(|e| error(e.error))?;
                        assert_eq!(task_progress.load(Ordering::Acquire), 1);
                        sender.try_send(event!({"kind":"receipt", "shard":shard,"operation":"cold-0", "base":receipt.base_offset,"last":receipt.last_offset,"content_sha256":hash(&source[61..]),"image_sha256":receipt.image_sha256,"group_sequence":receipt.group_sequence,"source_generation":handle.frontiers().source_generation})).map_err(error)?;
                        sender.try_send(event!({"kind":"cold_progress", "shard":shard,"hot_pending":true,"committed":handle.frontiers().c,"deadline_ms":5000})).map_err(error)?;
                        sender.try_send(event!({"kind":"timings", "shard":shard,"queue_write_hold_sync_ns":gate.timings_ns(),"group":"unavailable-no-collector-hook"})).map_err(error)?;
                        task_progress.store(2, Ordering::Release);
                        ctx.stop()?.await;
                    } else {
                        let first = handle
                            .submit(
                                proof,
                                binding.clone(),
                                Instant::now() + Duration::from_secs(5),
                            )
                            .map_err(|(_, e)| error(e))?;
                        let deadline = Instant::now() + Duration::from_secs(5);
                        while !gate.is_entered() {
                            assert!(Instant::now() < deadline, "hot completion hold not reached");
                            compio::time::sleep(Duration::from_millis(1)).await;
                        }
                        let mut tickets = Vec::with_capacity(32);
                        tickets.push(first);
                        let mut refused = 0;
                        // Exactly 40 attempts; every queued operation owns its source and slot.
                        for _ in 0..40 {
                            let proof = actor_native(&ctx, &handle, &source).await?;
                            match handle.submit(
                                proof,
                                binding.clone(),
                                Instant::now() + Duration::from_secs(5),
                            ) {
                                Ok(ticket) => tickets.push(ticket),
                                Err((proof, AppendError::Pressure)) => {
                                    drop(proof);
                                    refused += 1;
                                }
                                Err((_, e)) => return Err(error(e)),
                            }
                        }
                        assert!(refused > 0 && tickets.len() <= 32);
                        assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 0));
                        sender.try_send(event!({"kind":"hot_pressure", "shard":shard,"accepted":tickets.len(),"preaccept_refusals":refused,"attempts":41,"mechanism":"bounded-mailbox-with-injected-presync-hold"})).map_err(error)?;
                        task_progress.store(1, Ordering::Release);
                        ctx.stop()?.await;
                        assert_eq!(task_progress.load(Ordering::Acquire), 2);
                        let native = ctx.memory().pool(crate::resources::Pool::Native).used();
                        let jobs = ctx
                            .counts()
                            .budget(crate::resources::Count::FileJobs)
                            .used();
                        assert!(native.bytes > 0 && jobs.items > 0);
                        assert!(ctx.is_closing() && ctx.validate(&ctx.token()).is_err());
                        assert_eq!(io.snapshot().sync_active, 1);
                        assert!(
                            std::future::Future::poll(
                                std::pin::Pin::new(tickets.first_mut().unwrap()),
                                &mut std::task::Context::from_waker(std::task::Waker::noop())
                            )
                            .is_pending()
                        );
                        compio::time::sleep(Duration::from_millis(10)).await;
                        assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 0));
                        assert!(gate.is_entered() && gate.failure_code().is_none());
                        assert_eq!(handle.frontiers().d, 0);
                        let local_io = io.snapshot();
                        assert_eq!((local_io.sync_active, local_io.lane_running), (1, 1));
                        assert!(
                            local_io.jobs.current.bytes >= source.len() as u64
                                && local_io.jobs.current.items >= 1
                        );
                        assert!(
                            ctx.memory()
                                .pool(crate::resources::Pool::Native)
                                .used()
                                .bytes
                                >= local_io.jobs.current.bytes
                        );
                        assert!(
                            ctx.memory()
                                .pool(crate::resources::Pool::Ingress)
                                .used()
                                .bytes
                                >= source.len() as u64
                        );
                        assert!(
                            std::future::Future::poll(
                                std::pin::Pin::new(tickets.first_mut().unwrap()),
                                &mut std::task::Context::from_waker(std::task::Waker::noop())
                            )
                            .is_pending()
                        );
                        assert!(matches!(handle.flush(), Err(AppendError::Closed)));
                        sender.try_send(event!({"kind":"closing_stall", "shard":shard,"a":3,"c":0,"native_bytes":native.bytes,"file_jobs":jobs.items,"local_io_bytes":local_io.jobs.current.bytes,"injected_hold_ms":10})).map_err(error)?;
                        gate.release();
                        for (operation, ticket) in tickets.into_iter().enumerate() {
                            let receipt = ticket.await.map_err(|e| error(e.error))?;
                            sender.try_send(event!({"kind":"receipt", "shard":shard,"operation":format!("hot-{operation}"), "base":receipt.base_offset,"last":receipt.last_offset,"content_sha256":hash(&source[61..]),"image_sha256":receipt.image_sha256,"group_sequence":receipt.group_sequence,"source_generation":handle.frontiers().source_generation})).map_err(error)?;
                        }
                        assert_eq!((handle.frontiers().d, handle.frontiers().c), (3, 3));
                        sender.try_send(event!({"kind":"timings", "shard":shard,"queue_write_hold_sync_ns":gate.timings_ns(),"group":"unavailable-no-collector-hook"})).map_err(error)?;
                    }
                    drop(handle);
                    Ok(())
                };
                // The factory returns with hot accepted custody held; the helper then
                // actually closes/drains this same Foundation and joins both owners.
                let monitored = async move {
                    let result = work.await;
                    if let Err(ref failure) = result {
                        let _ = failed_sender.try_send(event!({"kind":"qualification_failure", "error":format!("{failure:?}")}));
                        failed_progress.store(usize::MAX, Ordering::Release);
                    }
                    result
                };
                ctx.reserve_task(size_of_val(&monitored))
                    .map_err(error)?
                    .launch(monitored)
                    .map_err(|(_, _, e)| error(e))?;
                let deadline = Instant::now() + Duration::from_secs(5);
                while progress.load(Ordering::Acquire) < 2 {
                    assert!(Instant::now() < deadline, "cold progress bound exceeded");
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                Ok(())
            }
        },
    );
    completed
        .try_send(event!({"kind":"joined", "owners":2,"volatile_count_bytes_zero":true}))
        .unwrap();
    completed.try_send(event!({"kind":"done"})).unwrap();
    notifier.join().unwrap();
}
