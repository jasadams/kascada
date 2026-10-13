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
        creation::tests::{FixtureOwner, check_on_shard},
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
const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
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
#[test]
fn receipt_runner_child() {
    let Some(root) = std::env::var_os("KASCADA_RECEIPT_ROOT") else {
        return;
    };
    let phase = std::env::var("KASCADA_RECEIPT_PHASE").unwrap();
    let case = std::env::var("KASCADA_RECEIPT_CASE").unwrap();
    let codec = std::env::var("KASCADA_RECEIPT_CODEC").unwrap();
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
    check_on_shard(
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
        move |ctx, io, root, owner, intent| {
            let (phase, case, codec, sender) =
                (phase.clone(), case.clone(), codec.clone(), sender.clone());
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
                            .open_descendant_directory(&rd, &[DIRECTORY])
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
                            &[DIRECTORY],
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
                                assert_eq!(handle.frontiers().c, 3);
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
