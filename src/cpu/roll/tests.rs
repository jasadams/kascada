use super::*;
use crate::codec::state::{ArrayItem, RecordRef, ValueRef};
use crate::storage::creation::tests::{Fixture, check};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn hex(text: &str) -> Vec<u8> {
    let bytes: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|x| u8::from_str_radix(std::str::from_utf8(x).unwrap(), 16).unwrap())
        .collect()
}
fn images(second: bool) -> [Vec<u8>; 4] {
    if second {
        [
            hex(include_str!(
                "../../../tests/fixtures/kas-18/active-state.hex"
            )),
            hex(include_str!(
                "../../../tests/fixtures/kas-18/second-intent-state.hex"
            )),
            hex(include_str!(
                "../../../tests/fixtures/kas-18/second-successor-header.hex"
            )),
            hex(include_str!(
                "../../../tests/fixtures/kas-18/second-active-state.hex"
            )),
        ]
    } else {
        [
            hex(include_str!("../../../tests/fixtures/kas-18/old-state.hex")),
            hex(include_str!(
                "../../../tests/fixtures/kas-18/intent-state.hex"
            )),
            hex(include_str!(
                "../../../tests/fixtures/kas-18/successor-header.hex"
            )),
            hex(include_str!(
                "../../../tests/fixtures/kas-18/active-state.hex"
            )),
        ]
    }
}
fn metadata(old: &[u8], second: bool) -> (RollMetadata, Vec<InventoryEntry>) {
    let record = RecordRef::payload(RecordKind::PartitionState, &old[112..]);
    let field = |n| record.field(n, StateLimits::default()).unwrap();
    let ValueRef::Array(inventory) = field(4) else {
        panic!("inventory")
    };
    let rows: Vec<_> = inventory
        .iter()
        .map(|row| {
            let ArrayItem::Inventory(row) = row.unwrap() else {
                panic!("row")
            };
            row
        })
        .collect();
    let ValueRef::CheckpointReference(cp) = field(5) else {
        panic!("CP")
    };
    let old_header = SegmentHeader::decode(&hex(if second {
        include_str!("../../../tests/fixtures/kas-18/successor-header.hex")
    } else {
        include_str!("../../../tests/fixtures/kas-18/old-header.hex")
    }))
    .unwrap();
    let header = crate::codec::envelope::SnapshotHeader::decode(&old[..112], 65536).unwrap();
    let ValueRef::U64(high) = field(1) else {
        panic!("high")
    };
    let ValueRef::I64(l) = field(2) else {
        panic!("L")
    };
    let ValueRef::U64(active) = field(3) else {
        panic!("active")
    };
    let ValueRef::Uuid(operation) = field(6) else {
        panic!("operation")
    };
    let ValueRef::U64(config) = field(7) else {
        panic!("config")
    };
    let digest = Sha256::digest(&old[168..168 + 4 + rows.len() * 48]).into();
    let c = if second { 21 } else { 18 };
    let sequence = if second { 8 } else { 7 };
    let pos = if second { 2536 } else { 14576 };
    (
        RollMetadata {
            state: StateMetadata {
                generation_high_water: high,
                state_revision: header.revision,
                l,
                active_generation: active,
                inventory: InventoryCaptureSummary {
                    structural_version: 0,
                    count: rows.len() as u32,
                    expected_encoded_sha256: digest,
                },
                previous_checkpoint: cp,
                lifecycle_operation: operation,
                format_config_revision: config,
            },
            previous_state_sha256: Sha256::digest(old).into(),
            old_header,
            terminal: SourcePosition {
                generation: active,
                group_sequence: sequence,
                byte_position: pos,
            },
            terminal_c: c,
            terminal_epoch: 7,
            checkpoint_source: SourcePosition {
                generation: 1,
                group_sequence: cp.group_sequence,
                byte_position: cp.byte_position,
            },
            pending: PendingRoll {
                operation: if second { [0x88; 16] } else { [0x77; 16] },
                old_generation: active,
                new_generation: high + 1,
                successor_base: c,
                predecessor_c: c,
            },
        },
        rows,
    )
}
fn staging(ctx: &ShardContext, rows: &[InventoryEntry]) -> RollStaging {
    let mut s = RollStaging::prepare(ctx, rows.len()).unwrap();
    for row in rows {
        s.inventory_mut().push(*row).unwrap();
    }
    s
}
#[test]
fn actual_cpu_first_and_second_roll_match_independent_complete_images() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        for second in [false, true] {
            let images = images(second);
            let (m, rows) = metadata(&images[0], second);
            let input = staging(&ctx, &rows)
                .into_input(&ctx, m, owner.admit_storage(0).map_err(error)?)
                .map_err(|(_, _, e)| error(e))?;
            let result = ctx
                .cpu()
                .submit(&ctx, CpuWork::Roll { input })
                .map_err(|(_, e)| error(e))?
                .await;
            assert!(!result.stats().cooperative);
            assert_ne!(result.stats().execution_thread, thread::current().id());
            let CpuValue::Roll(Ok(encoded)) = result.into_value(&ctx).map_err(error)? else {
                panic!("roll output")
            };
            assert_eq!(encoded.metadata(), m);
            assert!(encoded.matches_inventory(m.state.inventory));
            assert_eq!(encoded.final_inventory().count, rows.len() as u32 + 1);
            assert_eq!(encoded.final_inventory().structural_version, 1);
            let (outputs, hashes, _, summary) = encoded.into_parts();
            for (i, output) in outputs.iter().enumerate() {
                assert_eq!(output.as_slice(), images[i + 1]);
                assert_eq!(
                    hashes[i],
                    <[u8; 32]>::from(Sha256::digest(output.as_slice()))
                );
            }
            let final_bytes = outputs[2].as_slice();
            assert_eq!(
                summary.expected_encoded_sha256,
                <[u8; 32]>::from(Sha256::digest(
                    &final_bytes[168..168 + 4 + (rows.len() + 1) * 48]
                ))
            );
            drop(outputs);
        }
        Ok(())
    });
}
fn finish(mut input: RollInput) -> (RollInput, Result<(), CpuFailure>) {
    loop {
        if input.needs_validation() {
            let (_, _, _, result) = input.run_validation(65536, 128);
            if result.is_err() {
                return (input, result);
            }
            continue;
        }
        let (b, c, result) = input.step(65536, 128);
        assert!(b <= 65536 && c <= 128);
        if let Some(result) = result {
            return (input, result);
        }
    }
}
#[test]
fn invalid_metadata_and_pressure_return_exact_unchanged_original_staging() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        assert!(matches!(
            RollStaging::prepare(&ctx, 512),
            Err(CpuFailure::InvalidInput)
        ));
        let images = images(false);
        let (m, rows) = metadata(&images[0], false);
        for variant in 0..8 {
            let mut bad = m;
            match variant {
                0 => bad.pending.new_generation += 1,
                1 => bad.pending.old_generation += 1,
                2 => bad.pending.predecessor_c += 1,
                3 => bad.terminal_epoch += 1,
                4 => bad.state.state_revision = u64::MAX,
                5 => {
                    bad.old_header.identity.broker =
                        crate::identity::BrokerUuid::new(u128::from_be_bytes([0x99; 16])).unwrap()
                }
                6 => bad.terminal.byte_position = 160,
                _ => bad.pending.operation = [0; 16],
            }
            let s = staging(&ctx, &rows);
            let ptr = s.plan.original.as_ptr();
            let capacity = s.plan.original.capacity();
            let before = ctx.memory().pool(Pool::Checkpoint).used();
            let scope = owner.admit_storage(0).map_err(error)?;
            let (s, scope, e) = s.into_input(&ctx, bad, scope).err().unwrap();
            assert_eq!(e, CpuFailure::InvalidInput);
            assert_eq!(s.plan.original.as_ptr(), ptr);
            assert_eq!(s.plan.original.capacity(), capacity);
            assert_eq!(&*s.plan.original, &rows);
            assert!(s.plan.derived.is_empty());
            assert!(s.plan.outputs.is_none());
            assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), before);
            drop((s, scope));
        }
        let s = staging(&ctx, &rows);
        let ptr = s.plan.original.as_ptr();
        let budget = ctx.memory().pool(Pool::Checkpoint);
        let baseline = budget.used();
        let limit = budget.limit();
        let pressure = budget
            .try_reserve(Capacity::new(
                limit.bytes - baseline.bytes,
                limit.items - baseline.items,
            ))
            .unwrap();
        let (s, scope, e) = s
            .into_input(&ctx, m, owner.admit_storage(0).map_err(error)?)
            .err()
            .unwrap();
        assert_eq!(e, CpuFailure::Pressure);
        assert_eq!(s.plan.original.as_ptr(), ptr);
        assert_eq!(&*s.plan.original, &rows);
        assert!(s.plan.outputs.is_none());
        assert!(s.plan.derived.is_empty());
        drop((s, scope, pressure));
        Ok(())
    });
}
#[test]
fn changed_original_hash_or_inventory_refuses_before_derived_rows_exist() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let images = images(false);
        let (m, rows) = metadata(&images[0], false);
        for variant in 0..4 {
            let mut bad = m;
            match variant {
                0 => bad.previous_state_sha256[0] ^= 1,
                1 => bad.state.inventory.expected_encoded_sha256[0] ^= 1,
                2 => bad.checkpoint_source.generation = 99,
                _ => bad.old_header.base_offset = 1,
            }
            let input =
                staging(&ctx, &rows).into_input(&ctx, bad, owner.admit_storage(0).map_err(error)?);
            if variant == 3 {
                assert!(matches!(input, Err((_, _, CpuFailure::InvalidInput))));
                continue;
            }
            let input = input.map_err(|(_, _, e)| error(e))?;
            let ptr = input.plan.original.as_ptr();
            let (input, result) = finish(input);
            assert_eq!(result, Err(CpuFailure::InvalidInput));
            assert!(input.plan.derived.is_empty());
            assert_eq!(&*input.plan.original, &rows);
            assert_eq!(input.plan.original.as_ptr(), ptr);
        }
        Ok(())
    });
}
#[test]
fn full_511_to_512_inventory_matches_independent_literals_with_bounded_turns() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let old = include_bytes!("../../../tests/fixtures/kas-18-roll-max/old-state.bin");
        let (mut m, rows) = metadata(old, false);
        m.old_header = SegmentHeader::decode(include_bytes!(
            "../../../tests/fixtures/kas-18-roll-max/old-header.bin"
        ))
        .unwrap();
        m.terminal = SourcePosition {
            generation: 512,
            group_sequence: 511,
            byte_position: 584,
        };
        m.terminal_c = 511;
        m.pending.old_generation = 512;
        m.pending.successor_base = 511;
        m.pending.predecessor_c = 511;
        let input = staging(&ctx, &rows)
            .into_input(&ctx, m, owner.admit_storage(0).map_err(error)?)
            .map_err(|(_, _, e)| error(e))?;
        let pointer = input.plan.original.as_ptr();
        let derived = input.plan.derived.as_ptr();
        let outputs = input
            .plan
            .outputs
            .as_ref()
            .unwrap()
            .each_ref()
            .map(|b| b.as_slice().as_ptr());
        let mut input = input;
        let mut hash_turns = 0;
        let mut copy_turns = 0;
        loop {
            if input.needs_validation() {
                let (_, _, _, result) = input.run_validation(65536, 128);
                result.map_err(error)?;
                continue;
            }
            let stage = input.plan.stage;
            let index = input.plan.index;
            let (b, c, result) = input.step(65536, 128);
            assert!(b <= 65536 && c <= 128, "{stage}:{b}/{c}");
            if stage == 5 || stage == 20 {
                hash_turns += 1;
                if input.plan.stage == stage {
                    assert!(input.plan.index - index <= 42);
                }
            }
            if stage == 6 {
                copy_turns += 1;
                if input.plan.stage == stage {
                    assert!(input.plan.index - index <= 42);
                }
            }
            assert_eq!(input.plan.original.as_ptr(), pointer);
            assert_eq!(input.plan.derived.as_ptr(), derived);
            assert_eq!(
                input
                    .plan
                    .outputs
                    .as_ref()
                    .unwrap()
                    .each_ref()
                    .map(|b| b.as_slice().as_ptr()),
                outputs
            );
            if let Some(result) = result {
                result.map_err(error)?;
                break;
            }
        }
        assert!(hash_turns >= 26 && copy_turns >= 13);
        assert_eq!(&*input.plan.original, &rows);
        assert!(input.plan.validation_peaks.0 <= 65536 && input.plan.validation_peaks.1 <= 128);
        let encoded = input.finish();
        let (images, _, _, summary) = encoded.into_parts();
        for (i, expected) in [
            include_bytes!("../../../tests/fixtures/kas-18-roll-max/intent-state.bin").as_slice(),
            include_bytes!("../../../tests/fixtures/kas-18-roll-max/successor-header.bin")
                .as_slice(),
            include_bytes!("../../../tests/fixtures/kas-18-roll-max/active-state.bin").as_slice(),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(images[i].as_slice(), expected);
        }
        assert_eq!(summary.count, 512);
        drop(images);
        // The same maximum model also traverses real CPU admission/execution;
        // manual steps above qualify each phase's actual work quantum separately.
        let input = staging(&ctx, &rows)
            .into_input(&ctx, m, owner.admit_storage(0).map_err(error)?)
            .map_err(|(_, _, e)| error(e))?;
        let result = ctx
            .cpu()
            .submit(&ctx, CpuWork::Roll { input })
            .map_err(|(_, e)| error(e))?
            .await;
        assert!(!result.stats().cooperative);
        assert_ne!(result.stats().execution_thread, thread::current().id());
        let CpuValue::Roll(Ok(encoded)) = result.into_value(&ctx).map_err(error)? else {
            return Err(error("maximum actual CPU roll"));
        };
        assert!(
            encoded.input.plan.validation_peaks.0 <= 65536
                && encoded.input.plan.validation_peaks.1 <= 128
        );
        let (outputs, _, _, inventory) = encoded.into_parts();
        assert_eq!(inventory.count, 512);
        assert_eq!(
            outputs[0].as_slice(),
            include_bytes!("../../../tests/fixtures/kas-18-roll-max/intent-state.bin")
        );
        assert_eq!(
            outputs[1].as_slice(),
            include_bytes!("../../../tests/fixtures/kas-18-roll-max/successor-header.bin")
        );
        assert_eq!(
            outputs[2].as_slice(),
            include_bytes!("../../../tests/fixtures/kas-18-roll-max/active-state.bin")
        );
        drop(outputs);
        Ok(())
    });
}

struct ReleaseWorker(CpuHandle);
impl Drop for ReleaseWorker {
    fn drop(&mut self) {
        let (lock, changed) = &self.0.shared.get().diagnostic;
        lock.lock().unwrap().hold = false;
        changed.notify_all();
    }
}
#[test]
fn detached_roll_interest_keeps_accepted_backing_until_actual_worker_retires() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let images = images(false);
        let (m, rows) = metadata(&images[0], false);
        let baseline = ctx.memory().pool(Pool::Checkpoint).used();
        let input = staging(&ctx, &rows)
            .into_input(&ctx, m, owner.admit_storage(0).map_err(error)?)
            .map_err(|(_, _, e)| error(e))?;
        let accepted = ctx.memory().pool(Pool::Checkpoint).used();
        let release = ReleaseWorker(ctx.cpu().try_clone().map_err(error)?);
        ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
        let receipt = ctx
            .cpu()
            .submit(&ctx, CpuWork::Roll { input })
            .map_err(|(_, e)| error(e))?;
        drop(receipt);
        assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), accepted);
        assert!(accepted.bytes > baseline.bytes);
        assert_eq!(ctx.cpu().snapshot().jobs.current.items, 1);
        drop(release);
        drop(owner);
        Ok(())
    });
}
#[test]
fn accepted_roll_finishes_in_actual_closing_under_full_preclaimed_pool_pressure() {
    use crate::storage::root::RootLease;
    use crate::{
        config::BrokerConfig,
        io::IoAdapter,
        runtime::Foundation,
        storage::{AuthorityInput, AuthorityLifecycle, PartitionOwner, TopicLimits},
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    let fixture = Fixture::new();
    let path = fixture.0.clone();
    let config = BrokerConfig {
        shards: 1,
        ..BrokerConfig::default()
    }
    .validate()
    .unwrap();
    let mode = match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        _ => DriverMode::Polling,
    };
    let workers = WorkerOptions {
        driver: mode,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (tx, path) = (tx.clone(), path.clone());
        async move {
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let r = RootLease::acquire(&ctx, &io, &path).map_err(error)?;
            let root = r
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(r);
            let definition = crate::storage::creation::tests::definition();
            let binding = crate::routing::Binding {
                partition: definition.identity.partition,
                owner: ctx.token(),
                assignment: crate::identity::AssignmentGeneration::new(1).unwrap(),
                config: definition.config_revision,
                epoch: definition.creation_epoch,
            };
            let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
            routes.insert(&ctx, binding.clone()).map_err(error)?;
            let authority = AuthorityInput::new(
                root.identity(),
                definition.identity,
                binding.assignment,
                binding.config,
                binding.epoch,
                definition.catalog_revision,
                1,
                definition.operation,
                AuthorityLifecycle::Preparing,
            )
            .map_err(error)?;
            let owner = PartitionOwner::bind(
                &ctx,
                root.try_clone().map_err(error)?,
                routes
                    .claim_storage(&ctx, binding.partition)
                    .map_err(error)?,
                authority,
                TopicLimits {
                    native_bytes: 1048576,
                    expanded_bytes: 16777216,
                    records: 65536,
                },
            )
            .map_err(error)?;
            let images = images(false);
            let (m, rows) = metadata(&images[0], false);
            let input = staging(&ctx, &rows)
                .into_input(&ctx, m, owner.admit_storage(0).map_err(error)?)
                .map_err(|(_, _, e)| error(e))?;
            let release = ReleaseWorker(ctx.cpu().try_clone().map_err(error)?);
            ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
            let receipt = ctx
                .cpu()
                .submit(&ctx, CpuWork::Roll { input })
                .map_err(|(_, e)| error(e))?;
            let stop = ctx.stop()?;
            let mut pressure = [None, None, None];
            for (i, pool) in [Pool::Checkpoint, Pool::Native, Pool::Validation]
                .into_iter()
                .enumerate()
            {
                let budget = ctx.memory().pool(pool);
                let used = budget.used();
                let limit = budget.limit();
                pressure[i] = Some(
                    budget
                        .try_reserve(Capacity::new(limit.bytes - used.bytes, 0))
                        .map_err(error)?,
                );
            }
            let jobs = ctx.counts().budget(Count::ValidationJobs);
            let jobs_pressure = jobs
                .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
                .map_err(error)?;
            tx.try_send(()).map_err(error)?;
            stop.await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            assert!(matches!(
                RollStaging::prepare(&ctx, 1),
                Err(CpuFailure::Closed)
            ));
            drop(release);
            let result = receipt.await;
            let CpuValue::Roll(Ok(encoded)) = result.into_value(&ctx).map_err(error)? else {
                return Err(error("Closing roll terminal"));
            };
            let (outputs, _, _, _) = encoded.into_parts();
            for (i, output) in outputs.iter().enumerate() {
                assert_eq!(output.as_slice(), images[i + 1]);
            }
            drop(outputs);
            drop(jobs_pressure);
            drop(pressure);
            drop(owner);
            drop(routes);
            drop(root);
            drop(io);
            Ok(())
        }
    })
    .unwrap();
    rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
    foundation.close();
    let report = foundation
        .drain(std::time::Duration::from_secs(10))
        .unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    for pool in Pool::ALL {
        assert_eq!(
            foundation.memory().pool(pool).used(),
            Capacity::ZERO,
            "{pool:?}"
        );
    }
    for count in Count::ALL {
        assert_eq!(
            foundation.counts().budget(count).used(),
            Capacity::ZERO,
            "{count:?}"
        );
    }
}
#[test]
fn output_scope_cannot_substitute_an_independent_same_identity_claim_and_cpu_refusal_preserves_input()
 {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, root, owner, _| async move {
        let images = images(false);
        let (m, rows) = metadata(&images[0], false);
        let expected = owner.admit_storage(0).map_err(error)?;
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes
            .insert(&ctx, owner.binding().clone())
            .map_err(error)?;
        let foreign = crate::storage::PartitionOwner::bind(
            &ctx,
            root.try_clone().map_err(error)?,
            routes
                .claim_storage(&ctx, owner.identity().partition)
                .map_err(error)?,
            owner.authority(),
            crate::storage::TopicLimits {
                native_bytes: 1048576,
                expanded_bytes: 16777216,
                records: 65536,
            },
        )
        .map_err(error)?;
        let source = foreign.admit_storage(0).map_err(error)?;
        let input = staging(&ctx, &rows)
            .into_input(&ctx, m, foreign.admit_storage(0).map_err(error)?)
            .map_err(|(_, _, e)| error(e))?;
        let pointer = input.plan.original.as_ptr();
        let plan_pointer = (&*input.plan) as *const Plan;
        let budget = ctx.memory().pool(Pool::Validation);
        let used = budget.used();
        let limit = budget.limit();
        let pressure = budget
            .try_reserve(Capacity::new(limit.bytes - used.bytes, 0))
            .map_err(error)?;
        let (work, e) = ctx
            .cpu()
            .submit(&ctx, CpuWork::Roll { input })
            .err()
            .unwrap();
        assert_eq!(e, CpuFailure::Pressure);
        let CpuWork::Roll { input } = work else {
            panic!("returned roll")
        };
        assert_eq!(input.plan.original.as_ptr(), pointer);
        assert_eq!((&*input.plan) as *const Plan, plan_pointer);
        assert_eq!(&*input.plan.original, &rows);
        drop(pressure);
        let (work, e) = ctx
            .cpu()
            .submit_cooperative(&ctx, CpuWork::Roll { input })
            .err()
            .unwrap();
        assert_eq!(e, CpuFailure::OffloadRequired);
        let result = ctx
            .cpu()
            .submit(&ctx, work)
            .map_err(|(_, e)| error(e))?
            .await;
        let CpuValue::Roll(Ok(encoded)) = result.into_value(&ctx).map_err(error)? else {
            return Err(error("scope roll"));
        };
        assert!(encoded.matches_scope(&source));
        assert!(!encoded.matches_scope(&expected));
        // Whole image/hash equality is not owner authority; actor install must match
        // the opaque scope against its original maintenance reservation.
        drop(encoded);
        drop(source);
        drop(expected);
        drop(foreign);
        drop(routes);
        Ok(())
    });
}
