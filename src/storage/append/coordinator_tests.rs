//! Actual canonical append/source/commit boundaries with frozen coordinator inputs.
use super::tests::{actor_native, launch_test, prepared, wait_test};
use super::*;
use crate::{
    codec::{
        coordinator::{CommandRef, NativeCommandPlan},
        state::Limits,
    },
    cpu::CpuValue,
    resources::Count,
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

fn transaction_value(name: &str, operation: [u8; 16], time: i64, start: Option<i64>) -> Vec<u8> {
    use crate::codec::state::ValueRef;
    let mut value = fixture(&format!("transaction-{name}"));
    let command = CommandRef::new(&value, Limits::default().bytes).unwrap();
    let entry = command.entries().next().unwrap().unwrap();
    let ValueRef::Record(state) = entry.field(7, Limits::default()).unwrap() else {
        panic!()
    };
    let status = match state.field(7, Limits::default()).unwrap() {
        ValueRef::U8(v) => v,
        _ => panic!(),
    };
    let base = value.as_ptr() as usize;
    let spans: Vec<_> = state
        .fields()
        .map(|f| {
            let f = f.unwrap();
            (f.id, f.bytes.as_ptr() as usize - base, f.bytes.len())
        })
        .collect();
    for (id, offset, len) in spans {
        match id {
            8 => value[offset..offset + len].copy_from_slice(&30_000i32.to_le_bytes()),
            9 if status != 1 => {
                value[offset + 1..offset + 9].copy_from_slice(&start.unwrap().to_le_bytes())
            }
            10 if status != 1 => value[offset + 1..offset + 9]
                .copy_from_slice(&(start.unwrap() + 30_000).to_le_bytes()),
            11 if status == 1 || status >= 5 => {
                value[offset + 1..offset + 9].copy_from_slice(&(time + 1000).to_le_bytes())
            }
            14 => value[offset..offset + 16].copy_from_slice(&operation),
            15 => value[offset..offset + 8].copy_from_slice(&time.to_le_bytes()),
            _ => (),
        }
    }
    value[4..20].copy_from_slice(&operation);
    value[20..28].copy_from_slice(&time.to_le_bytes());
    value
}

#[test]
fn transaction_canonical_sealed_grant_bypass_refusal_and_complete_snapshot() {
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
                let key = fixture("transaction-key");
                let mut start = None;
                for (index, name) in ["ready", "enroll", "decide", "progress", "complete"]
                    .into_iter()
                    .enumerate()
                {
                    let mut intent = handle
                        .coordinator_intent()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    if name == "enroll" {
                        start = Some(intent.broker_time);
                    }
                    let value =
                        transaction_value(name, intent.operation, intent.broker_time, start);
                    let bytes = envelope(&key, &value);
                    if index == 0 {
                        let proof = qualified(&ctx, &handle, &bytes).await?;
                        let rejection = handle
                            .submit_coordinator(
                                proof,
                                binding.clone(),
                                Instant::now() + std::time::Duration::from_secs(30),
                            )
                            .map_err(|(_, e)| error(e))?
                            .await;
                        assert!(matches!(
                            rejection,
                            Err(AppendRejection {
                                error: AppendError::Invalid,
                                ..
                            })
                        ));
                        assert_eq!(
                            handle
                                .coordinator_state()
                                .map_err(error)?
                                .await
                                .map_err(error)?
                                .version(),
                            0
                        );
                    }
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    intent
                        .authorize_transaction_fixture(&proof)
                        .map_err(error)?;
                    handle
                        .submit_coordinator_intent(
                            proof,
                            intent,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30),
                        )
                        .map_err(error)?
                        .await
                        .map_err(|e| error(e.error))?;
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(state.version(), index as u64 + 1);
                    let (id, transaction) = state.transaction_row(0).unwrap();
                    assert_eq!(id, b"shared");
                    assert_eq!(transaction.revision().map_err(error)?, index as u64 + 1);
                    assert!(state.group(0).is_none());
                }
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(
                    state
                        .transaction_row(0)
                        .unwrap()
                        .1
                        .status()
                        .map_err(error)?,
                    5
                );
                let mut capture =
                    crate::coordinator::owner::SnapshotCapture::prepare(&ctx, state, 4)
                        .map_err(error)?;
                while !capture.step(&ctx).map_err(error)? {
                    crate::storage::source_replay::turn().await;
                }
                let snapshot = capture.finish().map_err(error)?;
                let parsed = crate::codec::coordinator::SnapshotRef::new(
                    snapshot.as_slice(),
                    Limits::default(),
                )
                .map_err(error)?;
                assert_eq!(parsed.entry_count, 1);
                assert!(matches!(
                    parsed
                        .entries(Limits::default())
                        .next()
                        .unwrap()
                        .map_err(error)?
                        .key,
                    crate::codec::coordinator::KeyRef::TransactionState(b"shared")
                ));
                drop(snapshot);
                drop(handle);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
struct Release<'a>(&'a crate::io::append_parts::qualification::SyncGate);

#[derive(Clone)]
pub(super) struct TransactionFixture {
    pub(super) id: Vec<u8>,
    pub(super) pid: i64,
    epoch: i16,
    revision: u64,
    cycle: u64,
    status: u8,
    start: Option<i64>,
    updated: i64,
    timeout: i32,
    retention: i64,
    topic: u8,
    members: usize,
    reason: u8,
    completed_markers: usize,
}
#[derive(Clone, Copy, Debug)]
pub(super) enum TransactionAction {
    Initialize,
    Enroll { topic: u8, count: usize },
    Commit,
    Abort { timeout: bool },
    Markers,
    PartialMarkers,
    Complete,
    Retire,
}
fn transaction_record(fields: Vec<Vec<u8>>) -> Vec<u8> {
    let mut bytes = vec![0; 4 + fields.iter().map(|v| 8 + v.len()).sum::<usize>()];
    bytes[..4].copy_from_slice(&[1, 0, 0, 0]);
    let mut writer = crate::codec::FieldWriter::new(&mut bytes[4..]);
    for (index, field) in fields.iter().enumerate() {
        writer.field(index as u16 + 1, true, field).unwrap();
    }
    writer.finish().unwrap();
    bytes
}
fn transaction_optional(value: Option<i64>) -> Vec<u8> {
    value.map_or_else(
        || vec![0],
        |v| {
            let mut out = vec![1];
            out.extend_from_slice(&v.to_le_bytes());
            out
        },
    )
}
impl TransactionFixture {
    pub(super) fn new(id: Vec<u8>, pid: i64) -> Self {
        Self {
            id,
            pid,
            epoch: 0,
            revision: 0,
            cycle: 0,
            status: 1,
            start: None,
            updated: 0,
            timeout: 30_000,
            retention: 1,
            topic: 2,
            members: 0,
            reason: 0,
            completed_markers: 0,
        }
    }
    fn key(&self) -> Vec<u8> {
        let mut out = vec![1, 0, 5, 0];
        out.extend_from_slice(&(self.id.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.id);
        out
    }
    pub(super) fn encode(
        &self,
        action: TransactionAction,
        intent: &CoordinatorIntent,
    ) -> (Self, Vec<u8>) {
        let mut after = self.clone();
        after.revision += 1;
        after.updated = intent.broker_time;
        let (kind, code) = match action {
            TransactionAction::Initialize => {
                after.status = 1;
                after.members = 0;
                after.start = None;
                after.reason = 0;
                if self.revision > 0 {
                    after.epoch += 1;
                }
                (7, 1)
            }
            TransactionAction::Enroll { topic, count } => {
                if self.status != 2 {
                    after.cycle += 1;
                    after.start = Some(intent.broker_time);
                }
                after.status = 2;
                after.topic = topic;
                after.members = count;
                after.reason = 0;
                after.completed_markers = 0;
                (7, 2)
            }
            TransactionAction::Commit => {
                after.status = 3;
                after.reason = 1;
                (7, 3)
            }
            TransactionAction::Abort { timeout } => {
                after.status = 4;
                after.reason = if timeout { 2 } else { 1 };
                (7, 4)
            }
            TransactionAction::Markers => {
                after.completed_markers = after.members;
                (7, 5)
            }
            TransactionAction::PartialMarkers => {
                after.completed_markers = 1;
                (7, 5)
            }
            TransactionAction::Complete => {
                after.status += 2;
                after.members = 0;
                (7, 6)
            }
            TransactionAction::Retire => (8, 0),
        };
        let mut id = (self.id.len() as u32).to_le_bytes().to_vec();
        id.extend_from_slice(&self.id);
        let entry = if kind == 8 {
            transaction_record(vec![
                id,
                self.revision.to_le_bytes().to_vec(),
                self.pid.to_le_bytes().to_vec(),
                self.epoch.to_le_bytes().to_vec(),
                self.cycle.to_le_bytes().to_vec(),
                (self.updated + self.retention).to_le_bytes().to_vec(),
            ])
        } else {
            let mut members = (after.members as u32).to_le_bytes().to_vec();
            for partition in 0..after.members {
                let done = partition < after.completed_markers;
                let member = transaction_record(vec![
                    vec![after.topic; 16],
                    (partition as i32).to_le_bytes().to_vec(),
                    vec![u8::from(done)],
                    (if done { 3i64 } else { -1 }).to_le_bytes().to_vec(),
                    u64::from(done).to_le_bytes().to_vec(),
                    u64::from(done).to_le_bytes().to_vec(),
                    (if done { 256u64 } else { 0 }).to_le_bytes().to_vec(),
                    (if done { 4i64 } else { 0 }).to_le_bytes().to_vec(),
                ]);
                members.extend_from_slice(&(member.len() as u32).to_le_bytes());
                members.extend_from_slice(&member);
            }
            let state = transaction_record(vec![
                after.pid.to_le_bytes().to_vec(),
                after.epoch.to_le_bytes().to_vec(),
                vec![0],
                vec![0],
                after.revision.to_le_bytes().to_vec(),
                after.cycle.to_le_bytes().to_vec(),
                vec![after.status],
                after.timeout.to_le_bytes().to_vec(),
                transaction_optional(after.start),
                transaction_optional(after.start.map(|t| t + i64::from(after.timeout))),
                transaction_optional(if after.status == 1 || after.status >= 5 {
                    Some(after.updated + after.retention)
                } else {
                    None
                }),
                members,
                vec![after.reason],
                intent.operation.to_vec(),
                after.updated.to_le_bytes().to_vec(),
                after.retention.to_le_bytes().to_vec(),
            ]);
            transaction_record(vec![
                id,
                vec![code],
                self.revision.to_le_bytes().to_vec(),
                (if self.revision == 0 { -1 } else { self.pid })
                    .to_le_bytes()
                    .to_vec(),
                (if self.revision == 0 {
                    -1i16
                } else {
                    self.epoch
                })
                .to_le_bytes()
                .to_vec(),
                self.cycle.to_le_bytes().to_vec(),
                state,
            ])
        };
        let mut value = vec![1, 0, kind, 0];
        value.extend_from_slice(&intent.operation);
        value.extend_from_slice(&intent.broker_time.to_le_bytes());
        value.extend_from_slice(&1u32.to_le_bytes());
        value.extend_from_slice(&(entry.len() as u32).to_le_bytes());
        value.extend_from_slice(&entry);
        (after, envelope(&self.key(), &value))
    }
}
pub(super) async fn transaction_submit(
    ctx: &crate::runtime::ShardContext,
    handle: &AppendHandle,
    binding: &Binding,
    state: &mut TransactionFixture,
    action: TransactionAction,
) -> Result<(), WorkerError> {
    let context = |stage: &str, failure: &dyn std::fmt::Debug| {
        let pools: Vec<_> = crate::resources::Pool::ALL
            .into_iter()
            .map(|pool| (pool, ctx.memory().pool(pool).snapshot()))
            .collect();
        let counts: Vec<_> = Count::ALL
            .into_iter()
            .map(|count| (count, ctx.counts().budget(count).snapshot()))
            .collect();
        WorkerError(format!(
            "transaction id={:?} action={action:?} stage={stage}: {failure:?}; pools={pools:?}; counts={counts:?}",
            state.id
        ))
    };
    let mut intent = handle
        .coordinator_intent()
        .map_err(|e| context("intent admission", &e))?
        .await
        .map_err(|e| context("intent reply", &e))?;
    let (after, bytes) = state.encode(action, &intent);
    let proof = qualified(ctx, handle, &bytes)
        .await
        .map_err(|e| context("native qualification", &e))?;
    intent
        .authorize_transaction_fixture(&proof)
        .map_err(|e| context("grant", &e))?;
    handle
        .submit_coordinator_intent(
            proof,
            intent,
            binding.clone(),
            Instant::now() + std::time::Duration::from_secs(30),
        )
        .map_err(|e| context("submit admission", &e))?
        .await
        .map_err(|e| context("submit reply", &e.error))?;
    *state = after;
    Ok(())
}

#[test]
fn transaction_full_membership_decisions_snapshot_completion_and_next_cycle() {
    use crate::storage::creation::tests::check_with_timeout;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    let files = Fixture::new();
    let exchange = Arc::new(Mutex::new(None::<(Vec<TransactionFixture>, String)>));
    let phase_a = exchange.clone();
    // This full-state workload uses the existing finite per-case allowance for
    // each owner lifetime. CP83, clean close and same-file recovery separate them.
    check_with_timeout(
        &files.0,
        Duration::from_secs(30),
        move |ctx, io, root, owner, intent| {
            let exchange = phase_a.clone();
            async move {
                let local = ctx.clone();
                let task = launch_test(&ctx, async move {
                    let ctx = local;
                    let phase_started = Instant::now();
                    owner.install_fixture_role(true, 1).map_err(|e| {
                        error(("phaseA control", line!(), phase_started.elapsed(), e))
                    })?;
                    crate::storage::authority::qualification::issue(
                        &ctx, &io, &owner, 42, 46, false,
                    )
                    .await
                    .map_err(|e| error(("phaseA authority", phase_started.elapsed(), e)))?;
                    let partition = prepared(&ctx, &io, &root, owner, intent)
                        .await
                        .map_err(|e| error(("phaseA prepare", phase_started.elapsed(), e)))?;
                    let binding = partition.owner().binding().clone();
                    let handle = AppendHandle::start(partition, io.clone())
                        .await
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?;
                    handle.ready().await.map_err(|e| {
                        error(("phaseA control", line!(), phase_started.elapsed(), e))
                    })?;
                    eprintln!(
                        "full8192 phaseA ready elapsed={:?}",
                        phase_started.elapsed()
                    );
                    let mut states: Vec<_> = (0..64)
                        .map(|i| {
                            TransactionFixture::new(format!("tx{i:02}").into_bytes(), 1000 + i)
                        })
                        .collect();
                    for (index, state) in states.iter_mut().enumerate() {
                        if index == 63 {
                            state.timeout = 1;
                        }
                        transaction_submit(
                            &ctx,
                            &handle,
                            &binding,
                            state,
                            TransactionAction::Initialize,
                        )
                        .await?;
                        transaction_submit(
                            &ctx,
                            &handle,
                            &binding,
                            state,
                            TransactionAction::Enroll {
                                topic: 2,
                                count: 128,
                            },
                        )
                        .await?;
                    }
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        8192
                    );
                    let before = handle
                        .coordinator_state()
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?
                        .await
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?;
                    let old_sources = before.fixture_source_allocations();
                    eprintln!(
                        "full8192 phaseA CP81 begin elapsed={:?} C={}",
                        phase_started.elapsed(),
                        handle.frontiers().c
                    );
                    let checkpoint = handle
                        .checkpoint([81; 16])
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?
                        .await
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?;
                    eprintln!(
                        "full8192 phaseA CP81 complete elapsed={:?} C={}",
                        phase_started.elapsed(),
                        handle.frontiers().c
                    );
                    assert_eq!(checkpoint.c, 128);
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        8192
                    );
                    assert!(!old_sources.is_empty());
                    drop(before);
                    let current = handle
                        .coordinator_state()
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?
                        .await
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?;
                    retirement(&current).await?;
                    drop(current);
                    for (index, state) in states.iter_mut().enumerate() {
                        let action = if index == 63 {
                            TransactionAction::Abort { timeout: true }
                        } else {
                            TransactionAction::Commit
                        };
                        transaction_submit(&ctx, &handle, &binding, state, action).await?;
                        if index == 63 {
                            // Preserve and identify the observed default-profile refusal,
                            // then require canonical maintenance to progress AT pressure.
                            let before = handle
                                .coordinator_state()
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?
                                .await
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?;
                            let observation = before.fixture_observation();
                            let version = before.version();
                            let frontiers = handle.frontiers();
                            let ingress = ctx.memory().pool(crate::resources::Pool::Ingress);
                            let refusals = ingress.snapshot().refusals.exhausted;
                            let refused = transaction_submit(
                                &ctx,
                                &handle,
                                &binding,
                                state,
                                TransactionAction::Markers,
                            )
                            .await;
                            assert!(refused.is_err());
                            assert_eq!(ingress.used().items, ingress.limit().items);
                            assert_eq!(ingress.snapshot().refusals.exhausted, refusals + 1);
                            assert_eq!(
                                ctx.counts().budget(Count::TransactionMembers).used().items,
                                8192
                            );
                            let after = handle
                                .coordinator_state()
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?
                                .await
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?;
                            assert_eq!(after.version(), version);
                            assert_eq!(after.fixture_observation(), observation);
                            assert_eq!(
                                before.fixture_source_allocations(),
                                after.fixture_source_allocations()
                            );
                            assert_eq!(
                                (handle.frontiers().a, handle.frontiers().c),
                                (frontiers.a, frontiers.c)
                            );
                            drop(before);
                            drop(after);
                            eprintln!(
                                "full8192 phaseA CP82 begin elapsed={:?} C={}",
                                phase_started.elapsed(),
                                handle.frontiers().c
                            );
                            handle
                                .checkpoint([82; 16])
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?
                                .await
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?;
                            eprintln!(
                                "full8192 phaseA CP82 complete elapsed={:?} C={}",
                                phase_started.elapsed(),
                                handle.frontiers().c
                            );
                            let current = handle
                                .coordinator_state()
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?
                                .await
                                .map_err(|e| {
                                    error(("phaseA control", line!(), phase_started.elapsed(), e))
                                })?;
                            retirement(&current).await?;
                            drop(current);
                            assert_eq!(
                                ctx.counts().budget(Count::TransactionMembers).used().items,
                                8192
                            );
                            assert!(ingress.used().items < ingress.limit().items);
                            eprintln!(
                                "full8192: exact Ingress refusal preserved; canonical checkpoint/rebase retired backing and retry follows"
                            );
                        }
                        transaction_submit(
                            &ctx,
                            &handle,
                            &binding,
                            state,
                            TransactionAction::Markers,
                        )
                        .await?;
                    }
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        8192
                    );
                    // Compact transition backing before holding an external enrollment
                    // pin, so the next-cycle refusal must be membership, not Ingress.
                    eprintln!(
                        "full8192 phaseA CP83 begin elapsed={:?} C={}",
                        phase_started.elapsed(),
                        handle.frontiers().c
                    );
                    handle
                        .checkpoint([83; 16])
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?
                        .await
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?;
                    let current = handle
                        .coordinator_state()
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?
                        .await
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?;
                    retirement(&current).await?;
                    drop(current);
                    let current = handle
                        .coordinator_state()
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?
                        .await
                        .map_err(|e| {
                            error(("phaseA control", line!(), phase_started.elapsed(), e))
                        })?;
                    assert_eq!(current.version(), 256);
                    assert_eq!(ctx.counts().budget(Count::Transactions).used().items, 64);
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        8192
                    );
                    eprintln!(
                        "full8192 phaseA CP83 and retirement complete elapsed={:?} C={}",
                        phase_started.elapsed(),
                        handle.frontiers().c
                    );
                    let expected = current.fixture_observation();
                    assert_eq!(expected.lines().count(), 65);
                    *exchange.lock().unwrap() = Some((states, expected));
                    drop(current);
                    drop(handle);
                    // The actor retains its current root until the outer fixture
                    // requests Stop. check() then drains/joins and independently
                    // asserts EVERY Pool and Count is Capacity::ZERO.

                    drop((root, io));
                    Ok(())
                })?;
                wait_test(task).await
            }
        },
    );
    let expected = exchange.lock().unwrap().as_ref().unwrap().1.clone();
    std::fs::write(files.0.join("transaction-recovered.txt"), &expected).unwrap();
    transaction_physical_oracle(&files.0, "full8192 phaseA CP83");
    let phase_b = exchange.clone();
    let output = Arc::new(Mutex::new(None::<String>));
    let phase_b_output = output.clone();
    check_with_timeout(
        &files.0,
        Duration::from_secs(30),
        move |ctx, io, root, owner, _| {
            let exchange = phase_b.clone();
            let output = phase_b_output.clone();
            async move {
                let local = ctx.clone();
                let task = launch_test(&ctx, async move {
                    let ctx = local;
                    let phase_started = Instant::now();
                    let (mut states, expected) = exchange.lock().unwrap().take().unwrap();
                    owner.install_fixture_role(true, 1).map_err(error)?;
                    let grants = crate::storage::authority::qualification::issue(
                        &ctx, &io, &owner, 42, 46, true,
                    )
                    .await?;
                    let receipt = io.root_directory(&root).map_err(error)?;
                    let rd = receipt
                        .wait()
                        .map_err(error)?
                        .await
                        .map_err(error)?
                        .map_err(error)?;
                    drop(receipt);
                    let receipt = io
                        .open_descendant_directory(
                            &rd,
                            &["topic-02020202020202020202020202020202-partition-0000000000"],
                        )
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
                        io.clone(),
                        &rd,
                        &["topic-02020202020202020202020202020202-partition-0000000000"],
                        &dir,
                        RecoveryOrigin {
                            epoch: 7,
                            broker_time: 0,
                        },
                        grants,
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    let restored = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(restored.version(), 256);
                    assert_eq!(
                        restored.fixture_observation(),
                        expected,
                        "all64 exact raw states survive CP83 recovery"
                    );
                    assert_eq!(ctx.counts().budget(Count::Transactions).used().items, 64);
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        8192
                    );
                    drop(restored);
                    eprintln!(
                        "full8192 phaseB recovered all64 elapsed={:?} C={}",
                        phase_started.elapsed(),
                        handle.frontiers().c
                    );
                    let pinned = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    for state in &mut states {
                        transaction_submit(
                            &ctx,
                            &handle,
                            &binding,
                            state,
                            TransactionAction::Complete,
                        )
                        .await?;
                    }
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        8192,
                        "old decided pin still owns real enrollment"
                    );
                    let frontiers = handle.frontiers();
                    let member_refusals = ctx
                        .counts()
                        .budget(Count::TransactionMembers)
                        .snapshot()
                        .refusals
                        .exhausted;
                    let ingress_refusals = ctx
                        .memory()
                        .pool(crate::resources::Pool::Ingress)
                        .snapshot()
                        .refusals
                        .exhausted;
                    let mut capture = handle
                        .coordinator_intent()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    let (_, bytes) = states[0].encode(
                        TransactionAction::Enroll {
                            topic: 3,
                            count: 128,
                        },
                        &capture,
                    );
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    capture
                        .authorize_transaction_fixture(&proof)
                        .map_err(error)?;
                    let rejected = handle
                        .submit_coordinator_intent(
                            proof,
                            capture,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30),
                        )
                        .map_err(error)?
                        .await;
                    assert!(matches!(
                        rejected,
                        Err(AppendRejection {
                            error: AppendError::Pressure,
                            ..
                        })
                    ));
                    assert_eq!(
                        (handle.frontiers().a, handle.frontiers().c),
                        (frontiers.a, frontiers.c)
                    );
                    assert_eq!(
                        ctx.counts()
                            .budget(Count::TransactionMembers)
                            .snapshot()
                            .refusals
                            .exhausted,
                        member_refusals + 1
                    );
                    assert_eq!(
                        ctx.memory()
                            .pool(crate::resources::Pool::Ingress)
                            .snapshot()
                            .refusals
                            .exhausted,
                        ingress_refusals
                    );
                    drop(pinned);
                    let current = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    retirement(&current).await?;
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        0
                    );
                    assert_eq!(current.retirement_work().max_turn_rows, 4);
                    assert!(current.retirement_work().max_turn_references <= 192);
                    drop(current);
                    for (index, state) in states.iter_mut().enumerate() {
                        transaction_submit(
                            &ctx,
                            &handle,
                            &binding,
                            state,
                            TransactionAction::Enroll {
                                topic: if index % 2 == 0 { 3 } else { 2 },
                                count: 128,
                            },
                        )
                        .await?;
                    }
                    assert_eq!(
                        ctx.counts().budget(Count::TransactionMembers).used().items,
                        8192
                    );
                    let current = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    eprintln!(
                        "full8192 phaseB completed/refunded/nextcycles elapsed={:?} C={}",
                        phase_started.elapsed(),
                        handle.frontiers().c
                    );
                    assert_eq!(current.version(), 384);
                    *output.lock().unwrap() = Some(current.fixture_observation());
                    drop(current);
                    drop(handle);
                    // The actor retains its current root until the outer fixture
                    // requests Stop. check() then drains/joins and independently
                    // asserts EVERY Pool and Count is Capacity::ZERO.

                    drop((dir, rd, root, io));
                    Ok(())
                })?;
                wait_test(task).await
            }
        },
    );
    std::fs::write(
        files.0.join("transaction-recovered.txt"),
        output.lock().unwrap().as_ref().unwrap(),
    )
    .unwrap();
    transaction_physical_oracle(&files.0, "full8192 phaseB complete/refund/nextcycle");
}
fn transaction_physical_oracle(root: &std::path::Path, phase: &str) {
    let result = std::process::Command::new("python3")
        .arg(format!(
            "{}/tools/coordinator_transaction_oracle.py",
            env!("CARGO_MANIFEST_DIR")
        ))
        .arg("--disk")
        .arg(root)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{phase}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    eprintln!("{phase}: {}", String::from_utf8_lossy(&result.stdout));
}

#[test]
fn transaction_identity_quota_churn_last_pin_and_real_group_namespace() {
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
                let bytes = vector(b"shared", &[1], 0, 100);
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
                let mut first = TransactionFixture::new(b"shared".to_vec(), 1000);
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut first,
                    TransactionAction::Initialize,
                )
                .await?;
                for index in 1..64 {
                    let mut state = TransactionFixture::new(
                        format!("quota{index:02}").into_bytes(),
                        1000 + index,
                    );
                    transaction_submit(
                        &ctx,
                        &handle,
                        &binding,
                        &mut state,
                        TransactionAction::Initialize,
                    )
                    .await?;
                }
                assert_eq!(ctx.counts().budget(Count::Transactions).used().items, 64);
                let pinned = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_eq!(pinned.group(0).unwrap().0, b"shared");
                assert!(pinned.offset(0, topic(), 1).is_some());
                let mut extra = TransactionFixture::new(b"quota64".to_vec(), 1064);
                for phase in 0..2 {
                    let before = handle.frontiers();
                    let mut intent = handle
                        .coordinator_intent()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    let (_, bytes) = extra.encode(TransactionAction::Initialize, &intent);
                    let proof = qualified(&ctx, &handle, &bytes).await?;
                    intent
                        .authorize_transaction_fixture(&proof)
                        .map_err(error)?;
                    let result = handle
                        .submit_coordinator_intent(
                            proof,
                            intent,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30),
                        )
                        .map_err(error)?
                        .await;
                    assert!(matches!(
                        result,
                        Err(AppendRejection {
                            error: AppendError::Pressure,
                            ..
                        })
                    ));
                    assert_eq!(
                        (handle.frontiers().a, handle.frontiers().c),
                        (before.a, before.c)
                    );
                    if phase == 0 {
                        compio::time::sleep(std::time::Duration::from_millis(2)).await;
                        transaction_submit(
                            &ctx,
                            &handle,
                            &binding,
                            &mut first,
                            TransactionAction::Retire,
                        )
                        .await?;
                        let state = handle
                            .coordinator_state()
                            .map_err(error)?
                            .await
                            .map_err(error)?;
                        assert_eq!(state.group(0).unwrap().0, b"shared");
                        assert!(state.offset(0, topic(), 1).is_some());
                        assert_eq!(
                            ctx.counts().budget(Count::Transactions).used().items,
                            64,
                            "retired shared TID remains paid by old namespace snapshot"
                        );
                    }
                }
                drop(pinned);
                let state = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                retirement(&state).await?;
                drop(state);
                assert_eq!(ctx.counts().budget(Count::Transactions).used().items, 63);
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut extra,
                    TransactionAction::Initialize,
                )
                .await?;
                for index in 65..71 {
                    compio::time::sleep(std::time::Duration::from_millis(2)).await;
                    transaction_submit(
                        &ctx,
                        &handle,
                        &binding,
                        &mut extra,
                        TransactionAction::Retire,
                    )
                    .await?;
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    retirement(&state).await?;
                    drop(state);
                    extra = TransactionFixture::new(
                        format!("quota{index:02}").into_bytes(),
                        1000 + index,
                    );
                    transaction_submit(
                        &ctx,
                        &handle,
                        &binding,
                        &mut extra,
                        TransactionAction::Initialize,
                    )
                    .await?;
                }
                assert_eq!(ctx.counts().budget(Count::Transactions).used().items, 64);
                assert_eq!(ctx.counts().budget(Count::Groups).used().items, 1);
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
fn transaction_grants_bind_exact_source_capture_and_recreated_identity() {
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
                let mut model = TransactionFixture::new(b"grant".to_vec(), 500);
                let mut a = handle
                    .coordinator_intent()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let mut b = handle
                    .coordinator_intent()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                assert_ne!(a.operation, b.operation);
                assert_eq!(a.state.version(), b.state.version());
                let (_, bytes) = model.encode(TransactionAction::Initialize, &a);
                let proof_a = qualified(&ctx, &handle, &bytes).await?;
                a.authorize_transaction_fixture(&proof_a).map_err(error)?;
                let proof_b = qualified(&ctx, &handle, &bytes).await?;
                assert_ne!(
                    proof_a.native.source().as_ptr(),
                    proof_b.native.source().as_ptr()
                );
                assert!(
                    handle
                        .submit_coordinator_intent(
                            proof_b,
                            a,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30)
                        )
                        .map_err(error)?
                        .await
                        .is_err()
                );
                // Independently valid same-version capture B cannot adopt A's
                // source/operation capability, even with identical logical input.
                b.authorize_transaction_fixture(&proof_a).map_err(error)?;
                assert!(
                    handle
                        .submit_coordinator_intent(
                            proof_a,
                            b,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(30)
                        )
                        .map_err(error)?
                        .await
                        .is_err()
                );
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (0, 0));
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut model,
                    TransactionAction::Initialize,
                )
                .await?;
                let mut old = handle
                    .coordinator_intent()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let (_, bytes) = model.encode(TransactionAction::Initialize, &old);
                let stale = qualified(&ctx, &handle, &bytes).await?;
                old.authorize_transaction_fixture(&stale).map_err(error)?;
                compio::time::sleep(std::time::Duration::from_millis(2)).await;
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut model,
                    TransactionAction::Retire,
                )
                .await?;
                let mut recreated = TransactionFixture::new(b"grant".to_vec(), 501);
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut recreated,
                    TransactionAction::Initialize,
                )
                .await?;
                let before = handle.frontiers();
                assert!(
                    handle
                        .submit_coordinator_intent(
                            stale,
                            old,
                            binding,
                            Instant::now() + std::time::Duration::from_secs(30)
                        )
                        .map_err(error)?
                        .await
                        .is_err()
                );
                assert_eq!(
                    (handle.frontiers().a, handle.frontiers().c),
                    (before.a, before.c)
                );
                let current = handle
                    .coordinator_state()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let state = current.transaction_row(0).unwrap().1;
                assert_eq!(
                    (
                        state.pid().map_err(error)?,
                        state.revision().map_err(error)?,
                        state.cycle().map_err(error)?
                    ),
                    (501, 1, 0)
                );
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
fn transaction_wrong_bucket_live_native_qualification_refuses() {
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let local = ctx.clone();
            let task = launch_test(&ctx, async move {
                use sha2::{Digest, Sha256};
                let ctx = local;
                owner.install_fixture_role(true, 2).map_err(error)?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let handle = AppendHandle::start(partition, io.clone())
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let id = (0..256)
                    .map(|i| format!("foreign{i}").into_bytes())
                    .find(|id| {
                        u64::from_be_bytes(Sha256::digest(id)[..8].try_into().unwrap()) % 2 == 1
                    })
                    .unwrap();
                let model = TransactionFixture::new(id, 500);
                let intent = handle
                    .coordinator_intent()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let (_, bytes) = model.encode(TransactionAction::Initialize, &intent);
                let raw = actor_native(&ctx, &handle, &bytes).await?;
                let receipt = handle.qualify_coordinator(raw).map_err(|(_, e)| error(e))?;
                assert!(matches!(
                    receipt.await.into_value(&ctx).map_err(error)?,
                    CpuValue::CoordinatorNative(Err(crate::codec::CodecError::Identity))
                ));
                assert_eq!((handle.frontiers().a, handle.frontiers().c), (0, 0));
                drop(intent);
                drop(handle);
                drop(root);
                drop(io);
                Ok(())
            })?;
            wait_test(task).await
        },
    );
}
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
fn transaction_fault_case(fault: Fault) {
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
                // Initial EpochStart=group1, initialization=2, enrollment=3;
                // hold the actual decision write/sync at canonical group4.
                let handle = AppendHandle::start_sync_fixture(
                    partition,
                    io.clone(),
                    None,
                    4,
                    gate.try_clone().map_err(error)?,
                    None,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let mut model = TransactionFixture::new(b"fault".to_vec(), 500);
                model.timeout = 200;
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut model,
                    TransactionAction::Initialize,
                )
                .await?;
                transaction_submit(
                    &ctx,
                    &handle,
                    &binding,
                    &mut model,
                    TransactionAction::Enroll { topic: 2, count: 2 },
                )
                .await?;
                let mut intent = handle
                    .coordinator_intent()
                    .map_err(error)?
                    .await
                    .map_err(error)?;
                let (after, bytes) = model.encode(TransactionAction::Commit, &intent);
                let proof = qualified(&ctx, &handle, &bytes).await?;
                intent
                    .authorize_transaction_fixture(&proof)
                    .map_err(error)?;
                let ticket = handle
                    .submit_coordinator_intent(
                        proof,
                        intent,
                        binding.clone(),
                        Instant::now() + std::time::Duration::from_secs(30),
                    )
                    .map_err(error)?;
                if matches!(fault, Fault::CancelBefore) {
                    drop(ticket);
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    assert!(!gate.is_entered());
                    assert_eq!((handle.frontiers().a, handle.frontiers().c), (2, 2));
                    let state = handle
                        .coordinator_state()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(
                        state
                            .transaction_row(0)
                            .unwrap()
                            .1
                            .status()
                            .map_err(error)?,
                        2
                    );
                } else {
                    gate.entered().await;
                    assert_eq!((handle.frontiers().a, handle.frontiers().c), (3, 2));
                    let query = handle
                        .coordinator_query()
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(
                        query
                            .committed
                            .transaction_row(0)
                            .unwrap()
                            .1
                            .status()
                            .map_err(error)?,
                        2
                    );
                    assert_eq!(
                        query
                            .pending
                            .transaction_row(0)
                            .unwrap()
                            .1
                            .status()
                            .map_err(error)?,
                        3
                    );
                    if matches!(fault, Fault::WriteError | Fault::SyncError) {
                        gate.release();
                        let rejection = ticket.await.unwrap_err();
                        // The real helper records IoError::System before fencing;
                        // actor fanout deliberately exposes the declared Offline.
                        assert!(matches!(rejection.error, AppendError::Offline), "{fault:?}");
                        assert_eq!(gate.failure_code(), Some(libc::EIO), "{fault:?}");
                        assert_eq!(handle.frontiers().c, 2);
                        assert!(matches!(
                            handle.coordinator_state(),
                            Err(AppendError::Offline)
                        ));
                        assert_eq!(
                            query
                                .committed
                                .transaction_row(0)
                                .unwrap()
                                .1
                                .status()
                                .map_err(error)?,
                            2
                        );
                        if matches!(fault, Fault::WriteError) {
                            let offsets = gate.write_attempt_offsets();
                            assert_eq!(offsets[0], offsets[1]);
                            assert_eq!(offsets[2], offsets[1] + 2);
                        }
                    } else {
                        // Interest is lost AFTER membership; actual completion must
                        // preserve the already-admitted decision across its deadline.
                        drop(ticket);
                        compio::time::sleep(std::time::Duration::from_millis(250)).await;
                        gate.release();
                        handle.flush().map_err(error)?.await.map_err(error)?;
                        let state = handle
                            .coordinator_state()
                            .map_err(error)?
                            .await
                            .map_err(error)?;
                        assert_eq!(
                            state
                                .transaction_row(0)
                                .unwrap()
                                .1
                                .status()
                                .map_err(error)?,
                            3
                        );
                        assert_eq!(handle.frontiers().c, 3);
                        drop(state);
                        model = after;
                        let mut intent = handle
                            .coordinator_intent()
                            .map_err(error)?
                            .await
                            .map_err(error)?;
                        let (_, bytes) =
                            model.encode(TransactionAction::Abort { timeout: true }, &intent);
                        let proof = qualified(&ctx, &handle, &bytes).await?;
                        intent
                            .authorize_transaction_fixture(&proof)
                            .map_err(error)?;
                        assert!(
                            handle
                                .submit_coordinator_intent(
                                    proof,
                                    intent,
                                    binding,
                                    Instant::now() + std::time::Duration::from_secs(30)
                                )
                                .map_err(error)?
                                .await
                                .is_err()
                        );
                        assert_eq!(handle.frontiers().c, 3);
                    }
                    drop(query);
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
fn transaction_actual_delayed_write_lost_interest() {
    transaction_fault_case(Fault::DelayWrite);
}
#[test]
fn transaction_actual_delayed_sync_lost_interest() {
    transaction_fault_case(Fault::DelaySync);
}
#[test]
fn transaction_actual_failed_write() {
    transaction_fault_case(Fault::WriteError);
}
#[test]
fn transaction_actual_failed_sync() {
    transaction_fault_case(Fault::SyncError);
}
#[test]
fn transaction_cancel_before_membership() {
    transaction_fault_case(Fault::CancelBefore);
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
