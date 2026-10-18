//! Actual canonical append/source/commit boundaries with frozen coordinator inputs.
use super::tests::{actor_native, launch_test, prepared, wait_test};
use super::*;
use crate::{
    codec::{
        coordinator::{CommandRef, NativeCommandPlan},
        state::Limits,
    },
    cpu::CpuValue,
    runtime::WorkerError,
    storage::creation::tests::{Fixture, check},
};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
pub(super) fn fixture(name: &str) -> Vec<u8> {
    let text = std::fs::read_to_string(format!(
        "{}/tests/fixtures/storage-v1/{name}.hex",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let hex: String = text.split_whitespace().collect();
    hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
        .collect()
}
pub(super) fn native(name: &str) -> Vec<u8> {
    envelope(&fixture(&format!("{name}-key")), &fixture(name))
}
pub(super) fn envelope(key: &[u8], value: &[u8]) -> Vec<u8> {
    let time = CommandRef::new(value, Limits::default().bytes)
        .unwrap()
        .broker_time;
    let plan = NativeCommandPlan::new(key.len(), value.len(), time, 1048576).unwrap();
    let mut out = vec![0; plan.encoded_len()];
    let mut cursor = 0;
    while !plan.copy_step(key, value, &mut out, &mut cursor).unwrap() {}
    let crc = crc32c::crc32c(&out[21..]);
    out[17..21].copy_from_slice(&crc.to_be_bytes());
    out
}
pub(super) async fn qualified(
    ctx: &crate::runtime::ShardContext,
    handle: &AppendHandle,
    bytes: &[u8],
) -> Result<crate::cpu::ValidatedCoordinator, WorkerError> {
    let proof = actor_native(ctx, handle, bytes).await?;
    let receipt = handle
        .qualify_coordinator(proof)
        .map_err(|(_, e)| error(e))?;
    match receipt.await.into_value(ctx).map_err(error)? {
        CpuValue::CoordinatorNative(Ok(proof)) => Ok(proof),
        CpuValue::CoordinatorNative(Err(e)) => Err(error(e)),
        CpuValue::Failed(e) => Err(error(e)),
        _ => Err(error("coordinator qualification")),
    }
}
struct Release<'a>(&'a crate::io::append_parts::qualification::SyncGate);
impl Drop for Release<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}
#[test]
fn coordinator_canonical_delayed_sync_lost_interest_pending_versions_and_committed_queries() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let work_ctx = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = work_ctx;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let _release = Release(&gate);
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    None,
                    2,
                    gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let bytes = native("coordinator-standalone-vector");
                let raw = actor_native(&ctx, &handle, &bytes).await?;
                assert!(matches!(
                    handle.submit(
                        raw,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(10)
                    ),
                    Err((_, AppendError::Ownership(StorageError::Scope)))
                ));
                let proof = qualified(&ctx, &handle, &bytes).await?;
                let first = handle
                    .submit_coordinator(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?;
                gate.entered().await;
                assert_eq!(handle.frontiers().a, 1);
                assert_eq!(handle.frontiers().c, 0);
                let pinned = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(pinned.version(), 0);
                assert!(pinned.group(0).is_none());
                drop(first);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                let stale = handle
                    .submit_coordinator(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await;
                assert!(matches!(
                    stale,
                    Err(AppendRejection {
                        error: AppendError::Invalid,
                        ..
                    })
                ));
                assert_eq!(handle.frontiers().a, 1);
                gate.release();
                handle.flush().map_err(error)?.await.map_err(error)?;
                let committed = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(committed.version(), 1);
                let (id, group) = committed.group(0).unwrap();
                assert_eq!(id, b"");
                assert_eq!(group.state.revision(Limits::default()).unwrap(), 1);
                assert_eq!(pinned.version(), 0);
                assert!(pinned.group(0).is_none());
                let value = fixture("coordinator-standalone-vector");
                let command = CommandRef::new(&value, Limits::default().bytes).unwrap();
                for entry in command.entries() {
                    let entry = entry.unwrap();
                    let crate::codec::state::ValueRef::Uuid(topic) =
                        entry.field(2, Limits::default()).unwrap()
                    else {
                        panic!()
                    };
                    let crate::codec::state::ValueRef::I32(partition) =
                        entry.field(3, Limits::default()).unwrap()
                    else {
                        panic!()
                    };
                    assert!(committed.offset(0, topic, partition).is_some());
                }
                let snapshot = handle
                    .checkpoint([9; 16])
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!((snapshot.l, snapshot.c), (0, 1));
                assert_eq!(committed.version(), 1);
                assert_eq!(pinned.version(), 0);
                drop(committed);
                drop(pinned);
                drop(handle);
                drop(_release);
                drop(gate);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
#[test]
fn coordinator_canonical_later_entry_refusal_is_atomic_and_fence_receipt_is_exact() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let work_ctx = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = work_ctx;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let mut value = fixture("coordinator-standalone-vector");
                let command = CommandRef::new(&value, Limits::default().bytes).unwrap();
                let entry = command.entries().nth(1).unwrap().unwrap();
                let field = entry
                    .fields()
                    .find(|f| f.as_ref().is_ok_and(|f| f.id == 4))
                    .unwrap()
                    .unwrap();
                let offset = field.bytes.as_ptr() as usize - value.as_ptr() as usize;
                let crate::codec::state::ValueRef::Record(nested) =
                    entry.field(5, Limits::default()).unwrap()
                else {
                    panic!()
                };
                let version = nested
                    .fields()
                    .find(|f| f.as_ref().is_ok_and(|f| f.id == 5))
                    .unwrap()
                    .unwrap();
                let version_offset = version.bytes.as_ptr() as usize - value.as_ptr() as usize;
                value[offset..offset + 8].copy_from_slice(&1u64.to_le_bytes());
                value[version_offset..version_offset + 8].copy_from_slice(&2u64.to_le_bytes());
                let bytes = envelope(&fixture("coordinator-standalone-vector-key"), &value);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                assert!(
                    handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(10)
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .is_err()
                );
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(state.version(), 0);
                assert!(state.group(0).is_none());
                drop(state);
                assert_eq!(handle.frontiers().a, 0);
                let bytes = native("coordinator-topic-fence");
                let proof = qualified(&ctx, &handle, &bytes).await?;
                let committed = handle
                    .submit_coordinator(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let key = fixture("coordinator-topic-fence-key");
                let crate::codec::coordinator::KeyRef::TopicFence(topic) =
                    crate::codec::coordinator::KeyRef::decode(&key, Limits::default()).unwrap()
                else {
                    panic!()
                };
                let (fence, coordinates) = state.fence(topic).unwrap().unwrap();
                assert_eq!(fence.version, 1);
                assert_eq!(coordinates.command_offset, committed.base_offset);
                assert_eq!(coordinates.seal_c, committed.last_offset + 1);
                assert_eq!(coordinates.group_sequence, committed.group_sequence);
                assert_eq!(coordinates.seal_end, committed.seal_end);
                assert_eq!(coordinates.source_generation, 1);
                drop(state);
                drop(handle);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}

fn rewrite_record(
    bytes: &[u8],
    kind: crate::codec::state::RecordKind,
    changes: &[(u16, Vec<u8>)],
) -> Vec<u8> {
    let record = crate::codec::state::RecordRef::nested(kind, bytes).unwrap();
    let mut out = vec![1, 0, 0, 0];
    for field in record.fields() {
        let field = field.unwrap();
        let value = changes
            .iter()
            .find(|(id, _)| *id == field.id)
            .map_or(field.bytes, |(_, v)| v.as_slice());
        out.extend(field.id.to_le_bytes());
        out.extend(1u16.to_le_bytes());
        out.extend((value.len() as u32).to_le_bytes());
        out.extend(value);
    }
    out
}
pub(super) fn vector(group: &[u8], parts: &[i32], version: u64, operation: u64) -> Vec<u8> {
    use crate::codec::state::{RecordKind, ValueRef};
    let value = fixture("coordinator-standalone-vector");
    let command = CommandRef::new(&value, Limits::default().bytes).unwrap();
    let first = command.entries().next().unwrap().unwrap();
    let start = first.field_bytes().as_ptr() as usize - value.as_ptr() as usize - 4;
    let original = &value[start..start + first.field_bytes().len() + 4];
    let ValueRef::Record(offset) = first.field(5, Limits::default()).unwrap() else {
        panic!()
    };
    let start = offset.field_bytes().as_ptr() as usize - value.as_ptr() as usize - 4;
    let offset = &value[start..start + offset.field_bytes().len() + 4];
    let mut op = [1u8; 16];
    op[..8].copy_from_slice(&operation.to_le_bytes());
    let offset = rewrite_record(
        offset,
        RecordKind::OffsetValue,
        &[(5, (version + 1).to_le_bytes().to_vec()), (7, op.to_vec())],
    );
    let mut group_bytes = (group.len() as u32).to_le_bytes().to_vec();
    group_bytes.extend(group);
    let mut command = value[..32].to_vec();
    command[4..20].copy_from_slice(&op);
    command[28..32].copy_from_slice(&(parts.len() as u32).to_le_bytes());
    let mut parts = parts.to_vec();
    parts.sort_by_key(|p| p.to_le_bytes());
    for partition in parts {
        let record = rewrite_record(
            original,
            RecordKind::OffsetCommit,
            &[
                (1, group_bytes.clone()),
                (3, partition.to_le_bytes().to_vec()),
                (4, version.to_le_bytes().to_vec()),
                (5, offset.clone()),
            ],
        );
        command.extend((record.len() as u32).to_le_bytes());
        command.extend(record);
    }
    let mut key = vec![1, 0, 2, 0];
    key.extend(group_bytes);
    envelope(&key, &command)
}
pub(super) fn topic() -> [u8; 16] {
    let value = fixture("coordinator-standalone-vector");
    let command = CommandRef::new(&value, Limits::default().bytes).unwrap();
    let crate::codec::state::ValueRef::Uuid(topic) = command
        .entries()
        .next()
        .unwrap()
        .unwrap()
        .field(2, Limits::default())
        .unwrap()
    else {
        panic!()
    };
    topic
}
pub(super) fn fence_for(topic: [u8; 16]) -> Vec<u8> {
    let mut value = fixture("coordinator-topic-fence");
    let command = CommandRef::new(&value, Limits::default().bytes).unwrap();
    let entry = command.entries().next().unwrap().unwrap();
    let field = entry.fields().next().unwrap().unwrap();
    let offset = field.bytes.as_ptr() as usize - value.as_ptr() as usize;
    value[offset..offset + 16].copy_from_slice(&topic);
    let mut key = vec![1, 0, 4, 0];
    key.extend(topic);
    envelope(&key, &value)
}
fn work_bounds(state: &crate::coordinator::CommittedState) {
    let work = state.work();
    assert!(work.max_turn_cells <= 64);
    assert!(work.max_turn_references <= 192);
    assert!(work.max_turn_bytes <= 131072);
    assert!(work.references <= 1581592);
    assert!(work.comparison_bytes <= 4259710);
    assert!(work.reductions <= 65536);
    assert!(work.old_rows <= 66624);
    assert!(work.output_rows <= 66624);
    assert_eq!(work.fixed_source_allowance, 768 * work.reductions);
    assert_eq!(work.descriptor_allowance, 64 * work.reductions);
    assert_eq!(work.finalization_references, 16);
}
async fn retirement(state: &crate::coordinator::CommittedState) -> Result<(), WorkerError> {
    let deadline = Instant::now() + std::time::Duration::from_secs(30);
    while state.retirement_pending() > 0 {
        if Instant::now() >= deadline {
            return Err(error("retirement deadline"));
        }
        yield_turn().await;
    }
    let work = state.retirement_work();
    assert!(work.max_turn_rows <= 6);
    assert!(work.max_turn_references <= 192);
    assert!(work.max_turn_bytes <= 131072);
    Ok(())
}
#[test]
fn coordinator_canonical_encoded_partition_order_and_committed_topic_fence() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let bytes = vector(b"", &[1, 256, 257], 0, 10);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                handle
                    .submit_coordinator(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let old = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                for partition in [1, 256, 257] {
                    assert!(old.offset(0, topic(), partition).is_some())
                }
                work_bounds(&old);
                let bytes = fence_for(topic());
                let proof = qualified(&ctx, &handle, &bytes).await?;
                handle
                    .submit_coordinator(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                for partition in [1, 256, 257] {
                    assert!(state.offset(0, topic(), partition).is_none());
                    assert!(old.offset(0, topic(), partition).is_some())
                }
                let bytes = vector(b"", &[1], 1, 11);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                assert!(
                    handle
                        .submit_coordinator(
                            proof,
                            binding,
                            Instant::now() + std::time::Duration::from_secs(10)
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .is_err()
                );
                assert_eq!(state.version(), 2);
                let rolled = handle.roll([9; 16]).map_err(error)?.await.map_err(error)?;
                assert_eq!(rolled.c, 2);
                drop(old);
                retirement(&state).await?;
                drop(state);
                drop(handle);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
#[derive(Clone, Copy, Debug)]
enum Fault {
    DelayWrite,
    DelaySync,
    WriteError,
    SyncError,
    CancelBefore,
}
fn fault_case(fault: Fault) {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        move |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let gate = crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                    .map_err(error)?;
                let release = Release(&gate);
                if matches!(fault, Fault::DelayWrite | Fault::WriteError) {
                    gate.hold_before_write();
                }
                if matches!(fault, Fault::WriteError) {
                    gate.inject_interrupted_short_write_error();
                }
                if matches!(fault, Fault::SyncError) {
                    gate.inject_sync_error(libc::EIO);
                }
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    None,
                    2,
                    gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let bytes = vector(b"", &[1, 256, 257], 0, 20);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                let ticket = handle
                    .submit_coordinator(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?;
                if matches!(fault, Fault::CancelBefore) {
                    drop(ticket);
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!(handle.frontiers().a, 0);
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(state.version(), 0);
                    drop(state);
                } else {
                    gate.entered().await;
                    assert_eq!(handle.frontiers().c, 0);
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(state.version(), 0);
                    assert!(state.offset(0, topic(), 1).is_none());
                    gate.release();
                    let outcome = ticket.await;
                    if matches!(fault, Fault::WriteError | Fault::SyncError) {
                        assert!(outcome.is_err());
                        assert_eq!(handle.frontiers().c, 0);
                        assert!(matches!(
                            handle.coordinator_state(),
                            Err(AppendError::Offline)
                        ));
                        assert_eq!(state.version(), 0);
                    } else {
                        outcome.map_err(|e| error(e.error))?;
                        let committed = handle
                            .coordinator_state()
                            .map_err(error)?
                            .await
                            .map_err(error)?;
                        assert_eq!(committed.version(), 1);
                        work_bounds(&committed);
                        drop(committed);
                    }
                    drop(state);
                }
                drop(handle);
                drop(release);
                drop(gate);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
#[test]
fn coordinator_canonical_delayed_write() {
    fault_case(Fault::DelayWrite)
}
#[test]
fn coordinator_canonical_delayed_sync() {
    fault_case(Fault::DelaySync)
}
#[test]
fn coordinator_canonical_failed_write() {
    fault_case(Fault::WriteError)
}
#[test]
fn coordinator_canonical_failed_sync() {
    fault_case(Fault::SyncError)
}
#[test]
fn coordinator_canonical_cancel_before_membership() {
    fault_case(Fault::CancelBefore)
}
#[test]
fn coordinator_canonical_maximum_group_shared_prefix_and_single_key_work() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let mut last = Vec::new();
                for index in 0..64 {
                    let mut id = vec![b'x'; 32765];
                    id.extend(format!("{index:02x}").as_bytes());
                    let bytes = vector(&id, &[0], 0, 100 + index);
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    retirement(&state).await?;
                    drop(state);
                    last = id;
                }
                let bytes = vector(&last, &[0], 1, 200);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                handle
                    .submit_coordinator(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(30),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(state.version(), 65);
                assert!(state.group(63).is_some());
                assert!(state.group(64).is_none());
                let work = state.work();
                assert_eq!(work.reductions, 1);
                assert_eq!(work.old_rows, 128);
                assert_eq!(work.output_rows, 128);
                assert!(work.comparison_bytes > 4_000_000);
                work_bounds(&state);
                retirement(&state).await?;
                assert!(state.retirement_work().rows >= 64 * 128 / 2);
                drop(state);
                drop(handle);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
#[test]
fn coordinator_canonical_largest_admitted_offset_state_and_single_key_work() {
    let files = Fixture::new();
    crate::storage::creation::tests::check_with_timeout(
        &files.0,
        std::time::Duration::from_secs(60),
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let started = Instant::now();
                let mut offsets = 0;
                let mut versions = 0;
                let mut refused = false;
                for batch in 0..64 {
                    let parts: Vec<_> = (batch * 1024..batch * 1024 + 1024).collect();
                    let bytes = vector(b"", &parts, 0, 300 + batch as u64);
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    let result = handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await;
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    retirement(&state).await?;
                    if let Err(e) = result {
                        assert!(matches!(e.error, AppendError::Pressure));
                        assert_eq!(state.version(), versions);
                        refused = true;
                        drop(state);
                        break;
                    }
                    offsets += 1024;
                    versions += 1;
                    assert_eq!(state.version(), versions);
                    work_bounds(&state);
                    drop(state);
                }
                eprintln!(
                    "max-state offsets={offsets} versions={versions} refused={refused} elapsed={:?}",
                    started.elapsed()
                );
                assert!(offsets >= 1024);
                assert!(refused || offsets == 65536);
                let bytes = vector(b"", &[0], 1, 999);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                handle
                    .submit_coordinator(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(30),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(state.version(), versions + 1);
                assert_eq!(state.work().reductions, 1);
                assert_eq!(state.work().old_rows, offsets + 1);
                assert_eq!(state.work().output_rows, offsets + 1);
                work_bounds(&state);
                retirement(&state).await?;
                assert!(state.offset(0, topic(), 0).is_some());
                drop(state);
                drop(handle);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
async fn core_proof(core: &Core, bytes: &[u8]) -> Result<crate::cpu::ValidatedNative, WorkerError> {
    let proof = super::tests::native(core, bytes).await?;
    let ctx = core.partition.owner().context();
    let receipt = ctx
        .cpu()
        .submit(
            ctx,
            crate::cpu::CpuWork::QualifyCoordinator { native: proof },
        )
        .map_err(|(_, e)| error(e))?;
    match receipt.await.into_value(ctx).map_err(error)? {
        CpuValue::CoordinatorNative(Ok(proof)) => Ok(proof.native),
        CpuValue::CoordinatorNative(Err(e)) => Err(error(e)),
        _ => Err(error("typed core proof")),
    }
}
#[test]
fn coordinator_canonical_reordered_and_duplicate_actual_completions_never_publish_wrong_prefix() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            owner.install_fixture_role(true, 1).map_err(error)?;
            let partition = prepared(&ctx, &io, &root, owner, intent).await?;
            let mut core = Core::<CanonicalCustody>::prepare(partition, io, None)
                .await
                .map_err(error)?;
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                let epoch = core.initial_epoch().map_err(error)?;
                let (p, done) = super::tests::sync(&mut core, epoch).await?;
                super::tests::record(&mut core, p, done)?;
                let binding = core.partition.owner().binding().clone();
                let mut first = super::tests::group(&core).await?;
                let proof = core_proof(&core, &vector(b"", &[1], 0, 800)).await?;
                core.admit(
                    &mut first,
                    proof,
                    &binding,
                    110,
                    Instant::now() + std::time::Duration::from_secs(30),
                )
                .await
                .map_err(|(_, e)| error(e))?;
                let proof = core_proof(&core, &vector(b"", &[1], 1, 801)).await?;
                let mut second = core.group(Some(&first)).map_err(error)?;
                core.admit(
                    &mut second,
                    proof,
                    &binding,
                    110,
                    Instant::now() + std::time::Duration::from_secs(30),
                )
                .await
                .map_err(|(_, e)| error(e))?;
                let (mut p1, d1) = super::tests::sync(&mut core, first).await?;
                let (mut p2, d2) = super::tests::sync(&mut core, second).await?;
                assert!(core.publish(&mut p2, &d2).is_err());
                assert_eq!(core.frontiers.c, 0);
                assert_eq!(
                    core.coordinator
                        .as_ref()
                        .unwrap()
                        .committed()
                        .unwrap()
                        .version(),
                    0
                );
                core.publish(&mut p1, &d1).map_err(error)?;
                assert_eq!(core.frontiers.c, 1);
                assert_eq!(
                    core.coordinator
                        .as_ref()
                        .unwrap()
                        .committed()
                        .unwrap()
                        .version(),
                    1
                );
                assert!(core.publish(&mut p1, &d1).is_err());
                assert_eq!(
                    core.coordinator
                        .as_ref()
                        .unwrap()
                        .committed()
                        .unwrap()
                        .version(),
                    1
                );
                core.publish(&mut p2, &d2).map_err(error)?;
                assert_eq!(core.frontiers.c, 2);
                let state = core.coordinator.as_ref().unwrap().committed().unwrap();
                assert_eq!(state.version(), 2);
                work_bounds(&state);
                drop(state);
                drop(d1);
                drop(d2);
                drop(p1);
                drop(p2);
                drop(core);
                drop(root);
                drop(ctx);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
#[derive(Clone, Copy)]
enum Substitution {
    Source,
    Operation,
    Frame,
}
#[test]
fn coordinator_canonical_source_operation_and_frame_substitution_refuse_after_actual_sync() {
    for substitution in [
        Substitution::Source,
        Substitution::Operation,
        Substitution::Frame,
    ] {
        let files = Fixture::new();
        check(
            &files.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let local = ctx.clone();
                let task = launch_test(&ctx, async move {
                    let ctx = local;
                    owner.install_fixture_role(true, 1).map_err(error)?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let mut core = Core::<CanonicalCustody>::prepare(partition, io, None)
                        .await
                        .map_err(error)?;
                    let epoch = core.initial_epoch().map_err(error)?;
                    let (p, d) = super::tests::sync(&mut core, epoch).await?;
                    super::tests::record(&mut core, p, d)?;
                    let binding = core.partition.owner().binding().clone();
                    let bytes = vector(b"", &[1], 0, 900);
                    let proof = core_proof(&core, &bytes).await?;
                    let alternate = core_proof(&core, &bytes).await?;
                    assert_ne!(proof.source().as_ptr(), alternate.source().as_ptr());
                    let mut group = super::tests::group(&core).await?;
                    core.admit(
                        &mut group,
                        proof,
                        &binding,
                        110,
                        Instant::now() + std::time::Duration::from_secs(30),
                    )
                    .await
                    .map_err(|(_, e)| error(e))?;
                    let (mut p, mut d) = super::tests::sync(&mut core, group).await?;
                    assert!(d.result.is_ok());
                    match substitution {
                        Substitution::Source => {
                            drop(d.group.replace_native_source_fixture(0, alternate));
                        }
                        Substitution::Operation => {
                            drop(alternate);
                            let Effect::Coordinator { prepared, .. } =
                                p.effects[0].as_mut().unwrap()
                            else {
                                panic!()
                            };
                            prepared.replace_operation_fixture();
                        }
                        Substitution::Frame => {
                            drop(alternate);
                            let Effect::Coordinator { frame, .. } = p.effects[0].as_mut().unwrap()
                            else {
                                panic!()
                            };
                            *frame = 1;
                        }
                    }
                    assert!(core.publish(&mut p, &d).is_err());
                    assert_eq!(core.frontiers.c, 0);
                    let state = core.coordinator.as_ref().unwrap().committed().unwrap();
                    assert_eq!(state.version(), 0);
                    assert!(state.offset(0, topic(), 1).is_none());
                    drop(state);
                    drop(d);
                    drop(p);
                    drop(core);
                    drop(root);
                    drop(ctx);
                    Ok(())
                })?;
                wait_test(task).await
            },
        );
    }
}

#[test]
fn coordinator_canonical_charged_group_lifecycle_expiry_and_final_pin_refund() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let baseline = ctx.memory().pool(Pool::Coordinator).used();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let names = [
                    "issued",
                    "completed",
                    "offset-commit",
                    "terminal",
                    "old-admitted-commit",
                    "offset-expiry",
                    "offset-recreate",
                ];
                let mut last = None;
                for (index, name) in names.iter().enumerate() {
                    let bytes = native(&format!("coordinator-{name}"));
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(10),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(state.version(), index as u64 + 1);
                    let (_, group) = state.group(0).unwrap();
                    if index == 0 {
                        assert_eq!(
                            (group.generation.issued, group.generation.completed),
                            (0, -1)
                        );
                    }
                    if index == 1 {
                        assert_eq!(group.state.members(Limits::default()).unwrap(), 1);
                    }
                    if index == 3 {
                        assert_eq!(group.state.members(Limits::default()).unwrap(), 0);
                    }
                    work_bounds(&state);
                    drop(last.take());
                    retirement(&state).await?;
                    last = Some(state);
                }
                // Queue capacity is checked before the actor can consume any request.
                let mut queued = Vec::new();
                for _ in 0..32 {
                    queued.push(handle.coordinator_state().map_err(error)?);
                }
                assert!(matches!(
                    handle.coordinator_state(),
                    Err(AppendError::Pressure)
                ));
                for ticket in queued {
                    drop(ticket.await.map_err(error)?);
                }
                handle.fixture_stop();
                let deadline = Instant::now() + std::time::Duration::from_secs(5);
                while !handle.fixture_retired() {
                    if Instant::now() >= deadline {
                        return Err(error("actor retirement deadline"));
                    }
                    yield_turn().await;
                }
                assert!(
                    ctx.counts()
                        .budget(crate::resources::Count::Groups)
                        .used()
                        .items
                        > 0
                );
                assert_eq!(last.as_ref().unwrap().version(), 7);
                drop(handle);
                drop(last);
                let deadline = Instant::now() + std::time::Duration::from_secs(10);
                while ctx.memory().pool(Pool::Coordinator).used() != baseline {
                    if Instant::now() >= deadline {
                        return Err(error(format!(
                            "coordinator final refund {:?} != {:?}",
                            ctx.memory().pool(Pool::Coordinator).used(),
                            baseline
                        )));
                    }
                    yield_turn().await;
                    ctx.reap_bounded()?;
                }
                for count in [
                    crate::resources::Count::Groups,
                    crate::resources::Count::Members,
                    crate::resources::Count::Offsets,
                ] {
                    assert_eq!(ctx.counts().budget(count).used().items, 0);
                }
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}

#[test]
fn coordinator_canonical_query_pins_saturate_root_custody_and_release_pressure() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let mut pins = vec![
                    handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?,
                ];
                for version in 0..35 {
                    let proof =
                        qualified(&ctx, &handle, &vector(b"", &[1], version, 1000 + version))
                            .await?;
                    handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(10),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                    pins.push(
                        handle
                            .coordinator_state()
                            .map_err(error)?
                            .await
                            .map_err(error)?,
                    );
                }
                assert_eq!(pins.len(), 36);
                let proof = qualified(&ctx, &handle, &vector(b"", &[1], 35, 2000)).await?;
                let refusal = handle
                    .submit_coordinator(
                        proof,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .unwrap_err();
                assert!(matches!(refusal.error, AppendError::Pressure));
                assert_eq!(handle.frontiers().c, 35);
                let current = pins.pop().unwrap();
                drop(pins);
                retirement(&current).await?;
                let proof = qualified(&ctx, &handle, &vector(b"", &[1], 35, 2001)).await?;
                handle
                    .submit_coordinator(
                        proof,
                        binding,
                        Instant::now() + std::time::Duration::from_secs(10),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|e| error(e.error))?;
                assert_eq!(handle.frontiers().c, 36);
                drop(current);
                drop(handle);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}

#[test]
fn coordinator_complete_snapshot_capture_and_restore_match_independent_native_model() {
    let files = Fixture::new();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    check(&files.0, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let tx = tx.clone();
        async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                let ctx = local;
                owner.install_fixture_role(true, 1).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                for bytes in super::coordinator_recovery_tests::commands() {
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    handle
                        .submit_coordinator(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|e| error(e.error))?;
                }
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let live = state.fixture_observation();
                let mut capture =
                    crate::coordinator::owner::SnapshotCapture::prepare(&ctx, state, 140)
                        .map_err(error)?;
                let mut turns = 0;
                while !capture.step(&ctx).map_err(error)? {
                    turns += 1;
                    crate::storage::source_replay::turn().await;
                }
                assert!(turns > 20, "capture must yield through full representation");
                let snapshot = capture.finish().map_err(error)?;
                let expected = snapshot.as_slice().to_vec(); // Host observation only.
                let shared = snapshot
                    .try_share(ctx.memory().pool(Pool::Checkpoint))
                    .map_err(|(_, e)| error(e))?;
                let mut restored =
                    crate::coordinator::owner::Owner::prepare(&ctx).map_err(error)?;
                let mut cursor = restored
                    .snapshot_restore(shared, 0..expected.len(), (0, 1))
                    .map_err(error)?;
                while !cursor.step(&ctx).map_err(error)? {
                    crate::storage::source_replay::turn().await;
                }
                restored.finish_snapshot_restore(cursor).map_err(error)?;
                let actual = restored.committed().map_err(error)?.fixture_observation();
                // Initial scalar and exact typed snapshot forms intentionally
                // differ. The independent host model normalizes BOTH forms and
                // compares every persisted field against actual native history.
                assert_eq!(restored.committed().map_err(error)?.version(), 141);
                tx.try_send((expected, live, actual)).map_err(error)?;
                drop((restored, handle, root, io));
                Ok(())
            })?;
            wait_test(task).await
        }
    });
    let (snapshot, live, restored) = rx.recv().unwrap();
    std::fs::write(files.0.join("coordinator.snapshot"), snapshot).unwrap();
    std::fs::write(files.0.join("live.txt"), live).unwrap();
    std::fs::write(files.0.join("restored.txt"), restored).unwrap();
    let output = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/coordinator_snapshot_oracle.py"
        ))
        .arg(&files.0)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!("{}", String::from_utf8_lossy(&output.stdout));
}
