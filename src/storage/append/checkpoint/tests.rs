//! Canonical actor checkpoint qualification; no Serving or restart-recovery claim.
use super::super::tests::{actor_native_input, launch_test, prepared, wait_test};
use super::*;
use crate::{
    buffer::OwnedBuffer,
    io::publication::{
        FixturePublicationBoundary as Boundary, FixturePublicationFault as Fault,
        FixturePublicationGate as Gate,
    },
    runtime::WorkerError,
    storage::{
        authority::qualification as authority,
        creation::tests::{Fixture, check},
    },
};
use sha2::Digest;
use std::{future::Future, task::Poll, time::Duration};

const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
const SEQUENCES: [i32; 6] = [2147483646, 1, 4, 7, 10, 13];
pub(super) const NONE: &[u8] =
    include_bytes!("../../../../tools/codec-fixtures/vectors/java-none.batch");
pub(super) const LZ4: &[u8] =
    include_bytes!("../../../../tools/codec-fixtures/vectors/java-lz4.batch");
fn error(value: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{value:?}"))
}
struct ReleaseGate(Gate);
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        self.0.release();
    }
}
pub(super) async fn append(
    ctx: &ShardContext,
    handle: &AppendHandle,
    binding: &Binding,
    bytes: &[u8],
    index: usize,
) -> Result<CommittedAppend, WorkerError> {
    let mut input =
        OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len()).map_err(error)?;
    input.as_mut_slice().copy_from_slice(bytes);
    input.as_mut_slice()[53..57].copy_from_slice(&SEQUENCES[index].to_be_bytes());
    let crc = crc32c::crc32c(&input.as_slice()[21..]);
    input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
    let proof = actor_native_input(ctx, handle, input).await?;
    let result = handle
        .submit(
            proof,
            binding.clone(),
            Instant::now() + Duration::from_secs(5),
        )
        .map_err(|(_, e)| error(e))?
        .await
        .map_err(|r| error(r.error))?;
    assert_eq!(
        (
            result.base_offset,
            result.last_offset,
            result.group_sequence
        ),
        (
            (index * 3) as i64,
            (index * 3 + 2) as i64,
            (index + 2) as u64
        )
    );
    Ok(result)
}
// A committed receipt may precede exact predecessor FD retirement. The actor
// explicitly refuses another metadata operation with reversible Pressure while
// that retirement is pending; it has not reserved/burned another generation.
async fn checkpoint_after_retirement(
    handle: &AppendHandle,
    operation: [u8; 16],
) -> Result<CommittedCheckpoint, WorkerError> {
    for _ in 0..32 {
        match handle.checkpoint(operation).map_err(error)?.await {
            Ok(done) => return Ok(done),
            Err(AppendError::Pressure) => compio::time::sleep(Duration::from_millis(1)).await,
            Err(e) => return Err(error(e)),
        }
    }
    Err(error("checkpoint retirement remained busy"))
}
async fn assert_retired_disk(ctx: &ShardContext, expected: Capacity) -> Result<(), WorkerError> {
    for _ in 0..32 {
        if ctx.disk().ordinary_used() == expected
            && ctx.disk().category_used(DiskClass::Temporary) == 0
        {
            return Ok(());
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    Err(error(format!(
        "replacement did not retire exact disk: actual {:?}, expected {:?}, Temporary {}",
        ctx.disk().ordinary_used(),
        expected,
        ctx.disk().category_used(DiskClass::Temporary)
    )))
}
async fn pending(ticket: &mut CheckpointTicket) {
    poll_fn(|cx| {
        assert!(matches!(Pin::new(&mut *ticket).poll(cx), Poll::Pending));
        Poll::Ready(())
    })
    .await;
}
pub(super) fn field(bytes: &[u8], wanted: u16) -> &[u8] {
    let mut offset = 0;
    while offset < bytes.len() {
        let id = u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap());
        let len = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let value = &bytes[offset + 8..offset + 8 + len];
        if id == wanted {
            return value;
        }
        offset += 8 + len;
    }
    panic!("missing literal field {wanted}")
}
pub(super) fn u64le(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().unwrap())
}
pub(super) fn i64le(bytes: &[u8]) -> i64 {
    i64::from_le_bytes(bytes.try_into().unwrap())
}
pub(super) fn assert_checkpoint(bytes: &[u8], original: &[u8], generation: u64, committed: usize) {
    assert_eq!(&bytes[..8], b"KASCCKP1");
    assert_eq!(bytes.len(), 432);
    assert_eq!(u16::from_le_bytes(bytes[8..10].try_into().unwrap()), 1);
    assert_eq!(u16::from_le_bytes(bytes[10..12].try_into().unwrap()), 112);
    assert_eq!(&bytes[12..16], &[0; 4]);
    for (index, identity) in bytes[16..80].as_chunks::<16>().0.iter().enumerate() {
        assert_eq!(identity, &[index as u8 + 1; 16]);
    }
    assert_eq!(&bytes[80..88], &[0; 8]);
    assert_eq!(u64le(&bytes[96..104]), 320);
    assert_eq!(u64le(&bytes[88..96]), generation - 1);
    assert_eq!(
        crc32c::crc32c(&bytes[..108]),
        u32::from_le_bytes(bytes[108..112].try_into().unwrap())
    );
    assert_eq!(
        crc32c::crc32c(&bytes[112..]),
        u32::from_le_bytes(bytes[104..108].try_into().unwrap())
    );
    let payload = &bytes[112..];
    assert_eq!(i64le(field(payload, 1)), 0);
    assert_eq!(i64le(field(payload, 2)), (committed * 3) as i64);
    let source = field(payload, 3);
    assert_eq!(
        (
            u64le(&source[..8]),
            u64le(&source[8..16]),
            u64le(&source[16..])
        ),
        (
            1,
            (committed + 1) as u64,
            (320 + committed * (original.len() + 216)) as u64
        )
    );
    let epochs = field(payload, 4);
    assert_eq!(epochs, [1, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    let producers = field(payload, 5);
    assert_eq!(u32::from_le_bytes(producers[..4].try_into().unwrap()), 1);
    let producer = &producers[4..];
    assert_eq!(i64le(&producer[..8]), 42);
    assert_eq!(i16::from_le_bytes(producer[8..10].try_into().unwrap()), 2);
    assert_eq!(
        i32::from_le_bytes(producer[12..16].try_into().unwrap()),
        if committed == 5 { 13 } else { 16 }
    );
    assert_eq!(u64le(&producer[24..32]), committed as u64);
    assert_eq!(u32::from_le_bytes(producer[32..36].try_into().unwrap()), 5);
    assert!(i64le(&producer[16..24]) <= i64le(field(payload, 7)));
    let timestamp = i64::from_be_bytes(original[35..43].try_into().unwrap());
    for (position, index) in ((committed - 5)..committed).enumerate() {
        let row = &producer[36 + 32 * position..68 + 32 * position];
        let last = ((i64::from(SEQUENCES[index]) + 2) % (1i64 << 31)) as i32;
        assert_eq!(
            (
                i32::from_le_bytes(row[..4].try_into().unwrap()),
                i32::from_le_bytes(row[4..8].try_into().unwrap()),
                i64le(&row[8..16]),
                i64le(&row[16..24]),
                i64le(&row[24..32])
            ),
            (
                SEQUENCES[index],
                last,
                (index * 3) as i64,
                (index * 3 + 2) as i64,
                timestamp
            )
        );
    }
    assert!(field(payload, 6).is_empty());
}
fn verify_host(
    root: &std::path::Path,
    name: &str,
    original: &[u8],
    first: CommittedCheckpoint,
    second: CommittedCheckpoint,
) {
    let dir = root.join(DIRECTORY);
    for (receipt, count) in [(first, 5usize), (second, 6usize)] {
        let path = dir.join(format!("checkpoint-{:016x}", receipt.generation));
        let bytes = std::fs::read(&path).unwrap();
        assert_checkpoint(&bytes, original, receipt.generation, count);
        assert_eq!(
            <[u8; 32]>::from(sha2::Sha256::digest(&bytes)),
            receipt.checkpoint_sha256
        );
        if std::env::var_os("KASCADA_CHECKPOINT_ORACLE").as_deref()
            == Some(std::ffi::OsStr::new("1"))
        {
            let script = "import sys,json;sys.path.insert(0,'tools');import storage_oracle as o;d=o.snapshot(open(sys.argv[1],'rb').read());c=d['checkpoint'];n=int(sys.argv[2]);assert c['c']==n*3 and c['sequence']==n+1 and c['source']==1 and c['epochs']==[(7,0)];p=c['producers'][0];assert len(c['producers'])==1 and p['pid']==42 and p['epoch']==2 and p['activity']==n and len(p['retries'])==5;print(json.dumps(d,sort_keys=True))";
            let output = std::process::Command::new("python3")
                .args(["-c", script])
                .arg(&path)
                .arg(count.to_string())
                .current_dir(env!("CARGO_MANIFEST_DIR"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            if let Some(export) = std::env::var_os("KASCADA_CHECKPOINT_EVIDENCE_DIR") {
                let export = std::path::PathBuf::from(export);
                std::fs::create_dir_all(&export).unwrap();
                std::fs::write(
                    export.join(format!("{name}-g{}.oracle.json", receipt.generation)),
                    output.stdout,
                )
                .unwrap();
            }
        }
        if let Some(export) = std::env::var_os("KASCADA_CHECKPOINT_EVIDENCE_DIR") {
            let export = std::path::PathBuf::from(export);
            std::fs::create_dir_all(&export).unwrap();
            std::fs::write(
                export.join(format!("{name}-g{}.checkpoint", receipt.generation)),
                bytes,
            )
            .unwrap();
        }
    }
    let state = std::fs::read(dir.join("partition.state")).unwrap();
    assert_eq!(&state[..8], b"KASCSTA1");
    assert_eq!(state.len(), 340);
    assert_eq!(
        crc32c::crc32c(&state[..108]),
        u32::from_le_bytes(state[108..112].try_into().unwrap())
    );
    assert_eq!(
        crc32c::crc32c(&state[112..]),
        u32::from_le_bytes(state[104..108].try_into().unwrap())
    );
    assert_eq!(u64le(&state[88..96]), 5);
    assert_eq!(u64le(field(&state[112..], 1)), 4);
    let reference = field(&state[112..], 5);
    assert_eq!(
        (
            u64le(&reference[..8]),
            i64le(&reference[8..16]),
            u64le(&reference[16..24]),
            u64le(&reference[24..32])
        ),
        (4, 18, 7, second.source.byte_position)
    );
    assert_eq!(&reference[32..], &second.checkpoint_sha256);
    assert_eq!(u64le(field(&state[112..], 3)), 1);
    assert!(field(&state[112..], 8).is_empty());
    let inventory = field(&state[112..], 4);
    assert_eq!(u32::from_le_bytes(inventory[..4].try_into().unwrap()), 1);
    assert_eq!(
        (
            u64le(&inventory[4..12]),
            i64le(&inventory[12..20]),
            inventory[20],
            i64le(&inventory[28..36]),
            u64le(&inventory[36..44]),
            u64le(&inventory[44..52])
        ),
        (1, 0, 2, -1, 0, 0)
    );
    assert_eq!(
        <[u8; 32]>::from(sha2::Sha256::digest(&state)),
        second.state_sha256
    );
    let segment = std::fs::read(dir.join("segment-0000000000000001.log")).unwrap();
    assert_eq!(segment.len(), 320 + 6 * (original.len() + 216));
    for index in 0..6 {
        let start = 320 + index * (original.len() + 216) + 32;
        assert_eq!(
            &segment[start + 61..start + original.len()],
            &original[61..]
        );
        if let Some(export) = std::env::var_os("KASCADA_CHECKPOINT_EVIDENCE_DIR") {
            let export = std::path::PathBuf::from(export);
            std::fs::create_dir_all(&export).unwrap();
            std::fs::write(
                export.join(format!("{name}-native{index}.batch")),
                &segment[start..start + original.len()],
            )
            .unwrap();
        }
    }
    if let Some(export) = std::env::var_os("KASCADA_CHECKPOINT_EVIDENCE_DIR") {
        let export = std::path::PathBuf::from(export);
        std::fs::write(export.join(format!("{name}.partition.state")), state).unwrap();
        std::fs::write(export.join(format!("{name}.segment.log")), segment).unwrap();
    }
}

#[test]
fn actor_checkpoint_captures_five_modular_ranges_preserves_later_commits_and_burns_next_generation()
{
    for (name, bytes) in [("none", NONE), ("lz4", LZ4)] {
        let fixture = Fixture::new();
        let results = std::sync::Arc::new(std::sync::Mutex::new(None));
        let output = results.clone();
        check(&fixture.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
            let output = output.clone();
            async move {
                let worker_ctx = ctx.clone();
                let work = async move {
                    let ctx = worker_ctx;
                    let (_, known) = authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let gate = Gate::new();
                    let _release = ReleaseGate(gate.clone());
                    let handle = AppendHandle::start_checkpoint_fixture(
                        partition,
                        io,
                        Some(known),
                        PublicationFixture {
                            fault: None,
                            pause: None,
                            after_burn: Some(gate.clone()),
                        },
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    for index in 0..5 {
                        append(&ctx, &handle, &binding, bytes, index)
                            .await
                            .map_err(|e| error(format!("initial batch {index}: {e:?}")))?;
                    }
                    assert_eq!(handle.frontiers().c, 15);
                    let before_checkpoint = ctx.disk().ordinary_used();
                    assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
                    let mut first = handle.checkpoint([91; 16]).map_err(error)?;
                    gate.wait_entered().await;
                    pending(&mut first).await;
                    append(&ctx, &handle, &binding, bytes, 5)
                        .await
                        .map_err(|e| error(format!("concurrent sixth: {e:?}")))?;
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!(handle.frontiers().c, 18);
                    gate.release();
                    let first = first
                        .await
                        .map_err(|e| error(format!("first checkpoint: {e:?}")))?;
                    assert_eq!(
                        (
                            first.generation,
                            first.state_revision,
                            first.checkpoint_revision,
                            first.c
                        ),
                        (3, 3, 2, 15)
                    );
                    assert_eq!(handle.frontiers().c, 18);
                    // The source grew once after snapshot capture; CP2 remains,
                    // CP3 adds exactly432 bytes/one object, and replacement state
                    // has the original340-byte footprint after BOTH actual closes.
                    let after_first = Capacity::new(
                        before_checkpoint.bytes + (bytes.len() + 216) as u64 + 432,
                        before_checkpoint.items + 1,
                    );
                    assert_retired_disk(&ctx, after_first).await?;
                    let second = checkpoint_after_retirement(&handle, [92; 16]).await?;
                    assert_eq!(
                        (
                            second.generation,
                            second.state_revision,
                            second.checkpoint_revision,
                            second.c
                        ),
                        (4, 5, 3, 18)
                    );
                    let after_second =
                        Capacity::new(after_first.bytes + 432, after_first.items + 1);
                    assert_retired_disk(&ctx, after_second).await?;
                    assert_eq!(
                        ctx.disk().category_used(DiskClass::Checkpoint),
                        340 + 224 + 432 + 432
                    );
                    *output.lock().unwrap() = Some((first, second));
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        });
        let (first, second) = results.lock().unwrap().take().unwrap();
        verify_host(&fixture.0, name, bytes, first, second);
    }
}

#[test]
fn actor_checkpoint_final_namespace_barrier_delays_ticket_and_detached_interest_finishes() {
    for detached in [false, true] {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let worker_ctx = ctx.clone();
                let work = async move {
                    let ctx = worker_ctx;
                    let (_, known) = authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let gate = Gate::new();
                    let _release = ReleaseGate(gate.clone());
                    let handle = AppendHandle::start_checkpoint_fixture(
                        partition,
                        io,
                        Some(known),
                        PublicationFixture {
                            fault: None,
                            pause: Some((2, Boundary::DirectorySync, gate.clone())),
                            after_burn: None,
                        },
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    append(&ctx, &handle, &binding, LZ4, 0).await?;
                    let mut ticket = handle.checkpoint([93; 16]).map_err(error)?;
                    gate.wait_entered().await;
                    pending(&mut ticket).await;
                    assert_eq!(handle.frontiers().c, 3);
                    if detached {
                        drop(ticket);
                        gate.release();
                        let second = checkpoint_after_retirement(&handle, [94; 16]).await?;
                        assert_eq!((second.generation, second.c), (4, 3));
                    } else {
                        gate.release();
                        let done = ticket.await.map_err(error)?;
                        assert_eq!((done.generation, done.c), (3, 3));
                    }
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
        let dir = fixture.0.join(DIRECTORY);
        assert!(dir.join("checkpoint-0000000000000003").exists());
        if detached {
            assert!(dir.join("checkpoint-0000000000000004").exists());
        }
    }
}

#[test]
fn actor_checkpoint_three_stage_uncertain_io_errors_fence_without_a_success_receipt() {
    for stage in 0..3 {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let worker_ctx = ctx.clone();
                let work = async move {
                    let ctx = worker_ctx;
                    let (_, known) = authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let handle = AppendHandle::start_checkpoint_fixture(
                        partition,
                        io,
                        Some(known),
                        PublicationFixture {
                            fault: Some((stage, Fault::DirectorySync)),
                            pause: None,
                            after_burn: None,
                        },
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    append(&ctx, &handle, &binding, LZ4, 0).await?;
                    let retained_before = ctx.disk().ordinary_used();
                    assert!(handle.checkpoint([95; 16]).map_err(error)?.await.is_err());
                    let retained_after = ctx.disk().ordinary_used();
                    assert_eq!(
                        retained_after.items,
                        retained_before.items + stage as u64 + 1
                    );
                    assert!(retained_after.bytes > retained_before.bytes);
                    assert_eq!(handle.frontiers().c, 3);
                    assert!(matches!(handle.flush(), Err(AppendError::Offline)));
                    assert!(matches!(
                        handle.checkpoint([96; 16]),
                        Err(AppendError::Offline)
                    ));
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
        let dir = fixture.0.join(DIRECTORY);
        assert!(dir.join("segment-0000000000000001.log").exists());
        assert_eq!(dir.join("checkpoint-0000000000000003").exists(), stage > 0);
        let state = std::fs::read(dir.join("partition.state")).unwrap();
        assert_eq!(u64le(field(&state[112..], 1)), 3);
        assert_eq!(u64le(&state[88..96]), if stage == 2 { 3 } else { 2 });
    }
}

#[test]
fn actor_checkpoint_preflight_pressure_preserves_committed_state_and_generation() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let worker_ctx = ctx.clone();
            let work = async move {
                let ctx = worker_ctx;
                let (_, known) = authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_known(partition, io, known)
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                append(&ctx, &handle, &binding, LZ4, 0).await?;
                let before = handle.frontiers();
                let budget = ctx.memory().pool(Pool::Checkpoint);
                let pressure = budget
                    .try_reserve(Capacity::new(budget.limit().bytes - budget.used().bytes, 0))
                    .map_err(error)?;
                assert!(matches!(
                    handle.checkpoint([97; 16]).map_err(error)?.await,
                    Err(AppendError::Cpu(CpuFailure::Pressure))
                ));
                assert_eq!(handle.frontiers(), before);
                drop(pressure);
                let done = handle
                    .checkpoint([98; 16])
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(
                    (
                        done.generation,
                        done.state_revision,
                        done.checkpoint_revision,
                        done.c
                    ),
                    (3, 3, 2, 3)
                );
                assert_eq!(handle.frontiers(), before);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
    let dir = fixture.0.join(DIRECTORY);
    assert!(dir.join("checkpoint-0000000000000003").exists());
    assert!(!dir.join("checkpoint-0000000000000004").exists());
    let state = std::fs::read(dir.join("partition.state")).unwrap();
    assert_eq!(u64le(&state[88..96]), 3);
}
