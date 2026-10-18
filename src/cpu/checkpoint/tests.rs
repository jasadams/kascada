use super::*;
use crate::storage::creation::tests::{Fixture, check};
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn literal() -> Vec<u8> {
    let s = include_str!("../../../tests/fixtures/kas-17/checkpoint-five-modular.hex");
    let bytes: Vec<u8> = s.bytes().filter(|c| !c.is_ascii_whitespace()).collect();
    bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 16).unwrap())
        .collect()
}
fn producer(pid: i64) -> OwnedProducer {
    use crate::codec::state::RetryRange as R;
    OwnedProducer {
        producer_id: pid,
        epoch: 2,
        next_sequence: 12,
        last_broker_time: 105,
        activity_revision: 5,
        retry_count: 5,
        retries: [
            R {
                first_sequence: 2147483646,
                last_sequence: 0,
                base: 0,
                last: 2,
                max_timestamp: 1001,
            },
            R {
                first_sequence: 1,
                last_sequence: 3,
                base: 3,
                last: 5,
                max_timestamp: 1002,
            },
            R {
                first_sequence: 4,
                last_sequence: 5,
                base: 6,
                last: 7,
                max_timestamp: 1003,
            },
            R {
                first_sequence: 6,
                last_sequence: 8,
                base: 8,
                last: 10,
                max_timestamp: 1004,
            },
            R {
                first_sequence: 9,
                last_sequence: 11,
                base: 11,
                last: 13,
                max_timestamp: 1005,
            },
        ],
    }
}
fn row() -> InventoryEntry {
    InventoryEntry {
        generation: 1,
        base: 0,
        status: 2,
        terminal_c: -1,
        terminal_seal_end: 0,
        terminal_group_sequence: 0,
    }
}
fn prepare(
    ctx: &ShardContext,
    producers: usize,
    epochs: usize,
) -> Result<CheckpointStaging, CpuFailure> {
    let mut staging = CheckpointStaging::prepare(ctx, producers, epochs, 1)?;
    staging.inventory_mut().push(row())?;
    Ok(staging)
}
fn metadata(identity: StorageIdentity) -> (CheckpointMetadata, StateMetadata) {
    (
        CheckpointMetadata {
            identity,
            revision: 2,
            l: 0,
            c: 14,
            source: SourcePosition {
                generation: 1,
                group_sequence: 6,
                byte_position: 4096,
            },
            last_broker_time: 105,
        },
        StateMetadata {
            generation_high_water: 3,
            state_revision: 1,
            l: 0,
            active_generation: 1,
            inventory: InventoryCaptureSummary {
                structural_version: 0,
                count: 1,
                expected_encoded_sha256: [
                    122, 80, 195, 27, 46, 4, 138, 23, 206, 44, 21, 43, 216, 15, 136, 238, 159, 210,
                    218, 5, 195, 206, 153, 146, 228, 174, 222, 86, 99, 89, 70, 72,
                ],
            },
            previous_checkpoint: CheckpointReference {
                generation: 2,
                c: 0,
                group_sequence: 0,
                byte_position: 160,
                sha256: [6; 32],
            },
            lifecycle_operation: [5; 16],
            format_config_revision: 1,
        },
    )
}
#[test]
fn actual_cpu_chain_matches_independent_five_modular_literal_and_exact_hashes() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 9, 1, |ctx, _, _, owner, _| async move {
        let scope = owner.admit_storage(0).map_err(error)?;
        let (cp, state) = metadata(scope.identity());
        let mut staging = prepare(&ctx, 1, 2).map_err(error)?;
        staging.producers_mut().push(producer(42)).unwrap();
        for row in [
            EpochEntry { epoch: 7, start: 0 },
            EpochEntry { epoch: 9, start: 6 },
        ] {
            staging.epochs_mut().push(row).unwrap();
        }
        let input = staging
            .into_input(&ctx, cp, state, scope, 5)
            .map_err(|(_, _, e)| error(e))?;
        let source = input.plan.producers.as_ptr();
        let outputs = std::array::from_fn::<_, 3, _>(|i| {
            input.plan.initialization.as_ref().unwrap()[i].allocation_address()
        });
        let (work, e) = match ctx
            .cpu()
            .submit_cooperative(&ctx, CpuWork::Checkpoint { input })
        {
            Err(e) => e,
            Ok(_) => panic!("checkpoint must stay offowner"),
        };
        assert_eq!(e, CpuFailure::OffloadRequired);
        let CpuWork::Checkpoint { input } = work else {
            panic!("original variant")
        };
        assert_eq!(input.plan.producers.as_ptr(), source);
        for (i, address) in outputs.iter().enumerate() {
            assert_eq!(
                &input.plan.initialization.as_ref().unwrap()[i].allocation_address(),
                address
            );
        }
        let receipt = ctx
            .cpu()
            .submit(&ctx, CpuWork::Checkpoint { input })
            .map_err(|(_, e)| error(e))?;
        let completion = receipt.await;
        let stats = completion.stats();
        assert!(!stats.cooperative);
        assert_ne!(stats.execution_thread, thread::current().id());
        let output = match completion.into_value(&ctx).map_err(error)? {
            CpuValue::Checkpoint(Ok(output)) => output,
            _ => return Err(error("checkpoint completion failed")),
        };
        output.check(&ctx).map_err(error)?;
        assert_eq!(output.checkpoint_metadata(), cp);
        assert_eq!(output.state_metadata(), state);
        let (buffers, hashes, _, _) = output.into_parts();
        assert_eq!(buffers[1].as_slice(), literal());
        assert_eq!(buffers[1].capacity(), 444);
        assert_eq!(buffers[0].capacity(), 340);
        assert_eq!(buffers[2].capacity(), 340);
        for i in 0..3 {
            let actual: [u8; 32] = Sha256::digest(buffers[i].as_slice()).into();
            assert_eq!(actual, hashes[i]);
        }
        let final_state =
            RecordRef::payload(RecordKind::PartitionState, &buffers[2].as_slice()[112..]);
        let crate::codec::state::ValueRef::CheckpointReference(reference) = final_state
            .field(5, StateLimits::default())
            .map_err(error)?
        else {
            panic!("reference")
        };
        assert_eq!(reference.sha256, hashes[1]);
        assert_eq!(reference.generation, 3);
        Ok(())
    });
}
#[test]
fn every_nonvalidation_worker_quantum_is_bounded_and_merge_sort_preserves_rows() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 9, 1, |ctx, _, _, owner, _| async move {
        let scope = owner.admit_storage(0).map_err(error)?;
        let (cp, state) = metadata(scope.identity());
        let mut staging = prepare(&ctx, 129, 2).map_err(error)?;
        for pid in (0..129).rev() {
            staging.producers_mut().push(producer(pid)).unwrap();
        }
        for row in [
            EpochEntry { epoch: 7, start: 0 },
            EpochEntry { epoch: 9, start: 6 },
        ] {
            staging.epochs_mut().push(row).unwrap();
        }
        let mut input = staging
            .into_input(&ctx, cp, state, scope, 645)
            .map_err(|(_, _, e)| error(e))?;
        let mut turns = 0;
        let allocations = [input.plan.producers.as_ptr(), input.plan.scratch.as_ptr()];
        loop {
            if input.needs_validation() {
                let (_, _, _, result) = input.run_validation(65536, 128);
                result.map_err(error)?;
                continue;
            }
            let (bytes, cells, result) = input.step(usize::MAX, usize::MAX);
            assert!(allocations.contains(&input.plan.producers.as_ptr()));
            assert!(allocations.contains(&input.plan.scratch.as_ptr()));
            assert!(bytes <= 65536, "{bytes}");
            assert!(cells <= 128, "{cells}");
            turns += 1;
            if let Some(result) = result {
                result.map_err(error)?;
                break;
            }
            assert!(turns < 1000);
        }
        assert!(turns > 10);
        assert!(input.plan.validation_peaks.0 <= 65536 && input.plan.validation_peaks.1 <= 128);
        assert!(input.plan.validation_peaks.0 > 0 && input.plan.validation_peaks.1 > 0);
        assert!(
            input
                .plan
                .producers
                .windows(2)
                .all(|w| w[0].producer_id < w[1].producer_id)
        );
        for (pid, p) in input.plan.producers.iter().enumerate() {
            assert_eq!(p.producer_id, pid as i64);
            assert_eq!(p.retries[0], producer(pid as i64).retries[0]);
        }
        Ok(())
    });
}
#[test]
fn staging_refusal_retains_rows_and_scope_and_rejects_mismatched_retry_total() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 9, 1, |ctx, _, _, owner, _| async move {
        let scope = owner.admit_storage(0).map_err(error)?;
        let (mut cp, state) = metadata(scope.identity());
        let mut staging = prepare(&ctx, 1, 2).map_err(error)?;
        staging.producers_mut().push(producer(42)).unwrap();
        let pointer = staging.producers_mut().as_ptr();
        cp.l = 1;
        let (mut staging, scope, e) = match staging.into_input(&ctx, cp, state, scope, 5) {
            Err(v) => v,
            Ok(_) => panic!("foreign frontier accepted"),
        };
        assert_eq!(e, CpuFailure::InvalidInput);
        assert_eq!(staging.producers_mut().as_ptr(), pointer);
        cp.l = 0;
        for row in [
            EpochEntry { epoch: 7, start: 0 },
            EpochEntry { epoch: 9, start: 6 },
        ] {
            staging.epochs_mut().push(row).unwrap();
        }
        let mut input = staging
            .into_input(&ctx, cp, state, scope, 4)
            .map_err(|(_, _, e)| error(e))?;
        loop {
            let (bytes, cells, result) = input.step(65536, 128);
            assert!(bytes <= 65536 && cells <= 128);
            assert_eq!(input.plan.producers.as_ptr(), pointer);
            if let Some(result) = result {
                assert_eq!(result, Err(CpuFailure::InvalidInput));
                break;
            }
            owner_turn().await;
        }
        Ok(())
    });
}

#[test]
fn exact_staging_arrays_and_output_pressure_preserve_original_backing_for_retry() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 9, 1, |ctx, _, _, owner, _| async move {
        let scope = owner.admit_storage(0).map_err(error)?;
        let (cp, state) = metadata(scope.identity());
        let mut staging = prepare(&ctx, 1, 2).map_err(error)?;
        assert_eq!(staging.producers_mut().capacity(), 1);
        staging.producers_mut().push(producer(42)).unwrap();
        let pointer = staging.producers_mut().as_ptr();
        assert_eq!(
            staging.producers_mut().push(producer(43)),
            Err(CpuFailure::InvalidInput)
        );
        assert_eq!(staging.producers_mut().len(), 1);
        for row in [
            EpochEntry { epoch: 7, start: 0 },
            EpochEntry { epoch: 9, start: 6 },
        ] {
            staging.epochs_mut().push(row).unwrap();
        }
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let before = pool.used();
        let limit = pool.limit();
        let saturation = pool
            .try_reserve(Capacity::new(
                limit.bytes - before.bytes,
                limit.items - before.items,
            ))
            .unwrap();
        let (mut staging, scope, e) = match staging.into_input(&ctx, cp, state, scope, 5) {
            Err(e) => e,
            Ok(_) => panic!("pressure accepted"),
        };
        assert_eq!(e, CpuFailure::Pressure);
        assert_eq!(pool.used(), limit);
        assert_eq!(staging.producers_mut().as_ptr(), pointer);
        drop(saturation);
        assert_eq!(pool.used(), before);
        let input = staging
            .into_input(&ctx, cp, state, scope, 5)
            .map_err(|(_, _, e)| error(e))?;
        drop(input);
        Ok(())
    });
}

async fn owner_turn() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await
}
#[test]
fn isolated_owned_committed_capture_matches_expiry_and_empty_epoch_literals() {
    use crate::storage::{
        epoch_owned::OwnedEpochProjection,
        producer_owned::{LookupStep, OwnedProducerTable},
        reducer::{AdmissionResult, BatchTransition},
    };
    // These are owned reducer/codec models. No actor TTL authority, EpochGrant,
    // physical log history, generation burn or publication is fabricated here.
    for mode in 0..4 {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            if mode >= 2 { 9 } else { 7 },
            1,
            move |ctx, _, _, owner, _| async move {
                let mut epochs =
                    OwnedEpochProjection::prepare(&ctx, 4, Budget::new(Capacity::new(0, 4)), 0)
                        .map_err(error)?;
                while !epochs.step(128).map_err(error)? {
                    owner_turn().await;
                }
                owner_turn().await;
                let mut epochs = epochs.finish().map_err(|(_, e)| error(e))?;
                for (epoch, start) in match mode {
                    0 => vec![],
                    1 => vec![(7, 0)],
                    2 => vec![(7, 0), (9, 0)],
                    3 => vec![(7, 0), (9, 6)],
                    _ => unreachable!(),
                } {
                    let mut proposal = epochs
                        .prepare_epoch(epoch, start, epoch, start, 1)
                        .map_err(error)?;
                    proposal.mark_io_started();
                    let mut change = epochs.commit_epoch(proposal).map_err(|(_, e)| error(e))?;
                    while !change.step(128).map_err(error)? {
                        owner_turn().await;
                    }
                }
                owner_turn().await;
                let mut table =
                    OwnedProducerTable::prepare(&ctx, Budget::new(Capacity::new(0, 32)))
                        .map_err(error)?;
                while !table.step(128).map_err(error)? {
                    owner_turn().await;
                }
                owner_turn().await;
                let mut table = table.finish().map_err(|(_, e)| error(e))?;
                if mode == 3 {
                    let mut lookup = table.begin_lookup(42).map_err(error)?;
                    let vacancy = loop {
                        match table.step_lookup(lookup, 128).map_err(|(_, e)| error(e))? {
                            LookupStep::Pending(next) => {
                                lookup = next;
                                owner_turn().await;
                            }
                            LookupStep::Vacant(v) => break v,
                            _ => panic!("empty table"),
                        }
                    };
                    let mut prepared = table.reserve_absent(vacancy).map_err(|(_, e)| error(e))?;
                    let transition = |i: usize| BatchTransition {
                        epoch: 2,
                        first_sequence: [2147483646, 1, 4, 6, 9][i],
                        records: [3, 3, 2, 3, 3][i],
                        base: [0, 3, 6, 8, 11][i],
                        max_timestamp: 1001 + i as i64,
                        broker_time: 101 + i as i64,
                    };
                    let first = match prepared
                        .entry_mut()
                        .admit_batch(transition(0))
                        .map_err(error)?
                    {
                        AdmissionResult::New(e) => e,
                        _ => panic!("new"),
                    };
                    let (key, first) = table
                        .install(prepared, first)
                        .map_err(|(_, _, e)| error(e))?;
                    table
                        .get_mut(&key)
                        .map_err(error)?
                        .commit(first)
                        .map_err(|(_, e)| error(e))?;
                    for i in 1..5 {
                        let next = match table
                            .get_mut(&key)
                            .map_err(error)?
                            .admit_batch(transition(i))
                            .map_err(error)?
                        {
                            AdmissionResult::New(e) => e,
                            _ => panic!("new"),
                        };
                        table
                            .get_mut(&key)
                            .map_err(error)?
                            .commit(next)
                            .map_err(|(_, e)| error(e))?;
                    }
                    let expiry = table
                        .get_mut(&key)
                        .map_err(error)?
                        .admit_expiry(205, 1)
                        .map_err(error)?;
                    assert_eq!(
                        table
                            .get_mut(&key)
                            .map_err(error)?
                            .committed()
                            .unwrap()
                            .activity_revision,
                        5
                    );
                    table
                        .get_mut(&key)
                        .map_err(error)?
                        .commit(expiry)
                        .map_err(|(_, e)| error(e))?;
                    assert!(table.get_mut(&key).map_err(error)?.committed().is_none());
                    table.remove_expired(&key).map_err(error)?;
                    drop(key);
                }
                let mut staging =
                    prepare(&ctx, table.capture_row_capacity(), epochs.len()).map_err(error)?;
                let producer_permit = table.preclaim_committed_capture().map_err(error)?;
                let epoch_permit = epochs.preclaim_committed_capture().map_err(error)?;
                let mut producers = table
                    .begin_committed_capture(producer_permit)
                    .map_err(|(_, e)| error(e))?;
                let mut history = epochs
                    .begin_committed_capture(epoch_permit)
                    .map_err(|(_, e)| error(e))?;
                loop {
                    let before = producers.summary().slots_visited;
                    let done = producers
                        .step_encoded(&table, staging.producers_mut(), 128)
                        .map_err(error)?;
                    assert!(producers.summary().slots_visited - before <= 8);
                    owner_turn().await;
                    if done {
                        break;
                    }
                }
                loop {
                    let before = staging.epochs_mut().len();
                    let done = history
                        .step(&epochs, staging.epochs_mut(), 128)
                        .map_err(error)?;
                    assert!(staging.epochs_mut().len() - before <= 64);
                    owner_turn().await;
                    if done {
                        break;
                    }
                }
                let producers = producers.finish().map_err(|(_, e)| error(e))?;
                let history = history.finish().map_err(|(_, e)| error(e))?;
                assert_eq!(producers.rows, 0);
                assert_eq!(producers.slots_visited, 8192);
                assert_eq!(
                    history.current_epoch,
                    match mode {
                        0 => None,
                        1 => Some(7),
                        _ => Some(9),
                    }
                );
                let scope = owner.admit_storage(0).map_err(error)?;
                let (mut cp, state) = metadata(scope.identity());
                cp.c = if mode == 3 { 14 } else { 0 };
                cp.last_broker_time = if mode == 3 { 205 } else { 0 };
                cp.revision = if mode == 0 { 1 } else { 2 };
                cp.source.group_sequence = [0, 1, 2, 7][mode];
                cp.source.byte_position = [160, 320, 480, 4208][mode];
                let input = staging
                    .into_input(&ctx, cp, state, scope, producers.retries)
                    .map_err(|(_, _, e)| error(e))?;
                let output = ctx
                    .cpu()
                    .submit(&ctx, CpuWork::Checkpoint { input })
                    .map_err(|(_, e)| error(e))?
                    .await
                    .into_value(&ctx)
                    .map_err(error)?;
                let CpuValue::Checkpoint(Ok(output)) = output else {
                    return Err(error("isolated capture encode"));
                };
                let (buffers, _, _, _) = output.into_parts();
                let text = match mode {
                    0 => include_str!("../../../tests/fixtures/kas-17/old-checkpoint.hex"),
                    1 => {
                        include_str!("../../../tests/fixtures/kas-17/checkpoint-initial-epoch.hex")
                    }
                    2 => include_str!(
                        "../../../tests/fixtures/kas-17/checkpoint-same-time-empty.hex"
                    ),
                    3 => include_str!("../../../tests/fixtures/kas-17/checkpoint-expired.hex"),
                    _ => unreachable!(),
                };
                let digits: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
                let expected: Vec<u8> = digits
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 16).unwrap())
                    .collect();
                assert_eq!(buffers[1].as_slice(), expected);
                Ok(())
            },
        );
    }
}

fn inventory_literal(count: usize, slot: usize) -> Vec<u8> {
    let text = match (count, slot) {
        (1, 0) => include_str!("../../../tests/fixtures/kas-18-inventory/inventory-1-burn.hex"),
        (1, 1) => {
            include_str!("../../../tests/fixtures/kas-18-inventory/inventory-1-checkpoint.hex")
        }
        (1, 2) => include_str!("../../../tests/fixtures/kas-18-inventory/inventory-1-final.hex"),
        (2, 0) => include_str!("../../../tests/fixtures/kas-18-inventory/inventory-2-burn.hex"),
        (2, 1) => {
            include_str!("../../../tests/fixtures/kas-18-inventory/inventory-2-checkpoint.hex")
        }
        (2, 2) => include_str!("../../../tests/fixtures/kas-18-inventory/inventory-2-final.hex"),
        (129, 0) => include_str!("../../../tests/fixtures/kas-18-inventory/inventory-129-burn.hex"),
        (129, 1) => {
            include_str!("../../../tests/fixtures/kas-18-inventory/inventory-129-checkpoint.hex")
        }
        (129, 2) => {
            include_str!("../../../tests/fixtures/kas-18-inventory/inventory-129-final.hex")
        }
        (512, 0) => include_str!("../../../tests/fixtures/kas-18-inventory/inventory-512-burn.hex"),
        (512, 1) => {
            include_str!("../../../tests/fixtures/kas-18-inventory/inventory-512-checkpoint.hex")
        }
        (512, 2) => {
            include_str!("../../../tests/fixtures/kas-18-inventory/inventory-512-final.hex")
        }
        _ => panic!("literal count"),
    };
    text.trim()
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}
fn inventory_row(index: usize, count: usize) -> InventoryEntry {
    InventoryEntry {
        generation: 1 + 2 * index as u64,
        base: 14 * index as i64,
        status: if index + 1 == count { 2 } else { 3 },
        terminal_c: if index + 1 == count {
            -1
        } else {
            14 * (index as i64 + 1)
        },
        terminal_seal_end: if index + 1 == count { 0 } else { 4096 },
        terminal_group_sequence: if index + 1 == count {
            0
        } else {
            6 + index as u64
        },
    }
}
fn inventory_metadata(
    identity: StorageIdentity,
    count: usize,
    digest: [u8; 32],
) -> (CheckpointMetadata, StateMetadata) {
    let (mut cp, mut state) = metadata(identity);
    let anchor = count.saturating_sub(2);
    cp.c = if count == 1 {
        14
    } else {
        14 * (count as i64 - 1)
    };
    cp.source.generation = 1 + 2 * anchor as u64;
    cp.source.group_sequence = 6 + anchor as u64;
    state.generation_high_water = 2 * count as u64 + 1;
    state.active_generation = 2 * count as u64 - 1;
    state.inventory = InventoryCaptureSummary {
        structural_version: 91,
        count: count as u32,
        expected_encoded_sha256: digest,
    };
    (cp, state)
}
async fn fill_inventory(staging: &mut CheckpointStaging, count: usize) {
    for index in 0..count {
        staging
            .inventory_mut()
            .push(inventory_row(index, count))
            .unwrap();
        if (index + 1) % 64 == 0 {
            owner_turn().await;
        }
    }
    owner_turn().await;
    staging.producers_mut().push(producer(42)).unwrap();
    staging
        .epochs_mut()
        .push(EpochEntry { epoch: 7, start: 0 })
        .unwrap();
    staging
        .epochs_mut()
        .push(EpochEntry { epoch: 9, start: 6 })
        .unwrap();
    owner_turn().await;
}

#[test]
fn complete_inventory_actual_cpu_matches_independent_1_2_129_512_images() {
    for count in [1, 2, 129, 512] {
        let expected = std::sync::Arc::new(std::array::from_fn::<_, 3, _>(|slot| {
            inventory_literal(count, slot)
        }));
        let digest: [u8; 32] = Sha256::digest(&expected[0][168..172 + count * 48]).into();
        let fixture = Fixture::new();
        check(&fixture.0, 1, 9, 1, move |ctx, _, _, owner, _| {
            let expected = expected.clone();
            async move {
                let scope = owner.admit_storage(0).map_err(error)?;
                let (cp, state) = inventory_metadata(scope.identity(), count, digest);
                let mut staging = CheckpointStaging::prepare(&ctx, 1, 2, count).map_err(error)?;
                assert_eq!(staging.inventory_mut().capacity(), count);
                fill_inventory(&mut staging, count).await;
                let pointer = staging.inventory_mut().as_ptr();
                let input = staging
                    .into_input(&ctx, cp, state, scope, 5)
                    .map_err(|(_, _, e)| error(e))?;
                assert_eq!(input.plan.inventory.as_ptr(), pointer);
                let retained = input.retained_charge();
                assert!(retained >= input.plan.inventory._credit.charge().bytes);
                let receipt = ctx
                    .cpu()
                    .submit(&ctx, CpuWork::Checkpoint { input })
                    .map_err(|(_, e)| error(e))?;
                let completion = receipt.await;
                assert_ne!(completion.stats().execution_thread, thread::current().id());
                let encoded = match completion.into_value(&ctx).map_err(error)? {
                    CpuValue::Checkpoint(Ok(encoded)) => encoded,
                    _ => return Err(error("complete inventory failed")),
                };
                assert_eq!(encoded.input.plan.inventory.as_ptr(), pointer);
                assert_eq!(encoded.state_metadata().inventory, state.inventory);
                assert!(encoded.matches_inventory(state.inventory));
                let stale = InventoryCaptureSummary {
                    structural_version: 92,
                    ..state.inventory
                };
                assert!(!encoded.matches_inventory(stale));
                assert!(encoded.input.plan.validation_peaks.0 <= 65536);
                assert!(encoded.input.plan.validation_peaks.1 <= 128);
                let (outputs, hashes, got_cp, got_state) = encoded.into_parts();
                assert_eq!((got_cp, got_state), (cp, state));
                for slot in 0..3 {
                    assert_eq!(outputs[slot].as_slice(), expected[slot]);
                    assert_eq!(
                        hashes[slot],
                        <[u8; 32]>::from(Sha256::digest(&expected[slot]))
                    );
                }
                assert_eq!(outputs[0].capacity(), 292 + 48 * count);
                Ok(())
            }
        });
    }
}

#[test]
fn complete_inventory_bounds_binding_refusals_preserve_source_and_exact_charges() {
    let expected = inventory_literal(2, 0);
    let digest: [u8; 32] = Sha256::digest(&expected[168..268]).into();
    let fixture = Fixture::new();
    check(&fixture.0, 1, 9, 1, move |ctx, _, _, owner, _| async move {
        let pool = ctx.memory().pool(Pool::Checkpoint);
        let baseline = pool.used();
        assert!(matches!(
            CheckpointStaging::prepare(&ctx, 1, 2, 513),
            Err(CpuFailure::InvalidInput)
        ));
        assert_eq!(pool.used(), baseline);
        let scope = owner.admit_storage(0).map_err(error)?;
        let (cp, mut state) = inventory_metadata(scope.identity(), 2, digest);
        let mut staging = CheckpointStaging::prepare(&ctx, 1, 2, 2).map_err(error)?;
        fill_inventory(&mut staging, 2).await;
        let pointer = staging.inventory_mut().as_ptr();
        let original0 = staging.plan.inventory[0];
        let original1 = staging.plan.inventory[1];
        let before = pool.used();
        state.inventory.count = 1;
        let (mut staging, scope, e) = match staging.into_input(&ctx, cp, state, scope, 5) {
            Err(v) => v,
            Ok(_) => panic!("wrong count accepted"),
        };
        assert_eq!(e, CpuFailure::InvalidInput);
        assert_eq!(pool.used(), before);
        assert_eq!(staging.inventory_mut().as_ptr(), pointer);
        state.inventory.count = 2;
        let limit = pool.limit();
        let saturation = pool
            .try_reserve(Capacity::new(
                limit.bytes - before.bytes,
                limit.items - before.items,
            ))
            .unwrap();
        let (staging, scope, e) = match staging.into_input(&ctx, cp, state, scope, 5) {
            Err(v) => v,
            Ok(_) => panic!("pressure accepted"),
        };
        assert_eq!(e, CpuFailure::Pressure);
        assert_eq!(staging.plan.inventory.as_ptr(), pointer);
        assert_eq!(staging.plan.inventory[0], original0);
        assert_eq!(staging.plan.inventory[1], original1);
        assert_eq!(pool.used(), limit);
        drop(saturation);
        assert_eq!(pool.used(), before);
        let mut input = staging
            .into_input(&ctx, cp, state, scope, 5)
            .map_err(|(_, _, e)| error(e))?;
        // Same count/version but valid different source metadata cannot substitute
        // the cached canonical binding. Immutable allocated source survives refusal.
        input.plan.inventory.rows[0].terminal_seal_end = 8192;
        let altered = input.plan.inventory[0];
        let mut final_result = None;
        for _ in 0..1000 {
            if input.needs_validation() {
                input.run_validation(65536, 128).3.map_err(error)?;
            } else {
                let (bytes, cells, result) = input.step(65536, 128);
                assert!(bytes <= 65536 && cells <= 128);
                if let Some(result) = result {
                    final_result = Some(result);
                    break;
                }
            }
            owner_turn().await;
        }
        assert_eq!(final_result, Some(Err(CpuFailure::InvalidInput)));
        assert_eq!(input.plan.inventory.as_ptr(), pointer);
        assert_eq!(input.plan.inventory[0], altered);
        assert_eq!(input.plan.inventory[1], original1);
        assert_eq!(input.plan.state.unwrap(), state);
        drop(input);
        assert_eq!(pool.used(), baseline);
        Ok(())
    });
}

#[test]
fn complete_inventory_hash_turns_and_malformed_sources_are_bounded() {
    let golden = inventory_literal(512, 0);
    let digest: [u8; 32] = Sha256::digest(&golden[168..172 + 512 * 48]).into();
    let fixture = Fixture::new();
    check(&fixture.0, 1, 9, 1, move |ctx, _, _, owner, _| async move {
        let scope = owner.admit_storage(0).map_err(error)?;
        let (cp, state) = inventory_metadata(scope.identity(), 512, digest);
        let mut staging = CheckpointStaging::prepare(&ctx, 1, 2, 512).map_err(error)?;
        fill_inventory(&mut staging, 512).await;
        let pointer = staging.inventory_mut().as_ptr();
        let mut input = staging
            .into_input(&ctx, cp, state, scope, 5)
            .map_err(|(_, _, e)| error(e))?;
        let mut hashing_turns = 0;
        loop {
            if input.needs_validation() {
                input.run_validation(65536, 128).3.map_err(error)?;
            } else {
                let hash_stage = input.plan.stage == 17;
                let before = input.plan.index;
                let (bytes, cells, done) = input.step(usize::MAX, usize::MAX);
                assert!(bytes <= 65536 && cells <= 128, "{bytes}/{cells}");
                assert_eq!(input.plan.inventory.as_ptr(), pointer);
                if hash_stage {
                    hashing_turns += 1;
                    let after = if input.plan.stage == 17 {
                        input.plan.index
                    } else {
                        input.plan.inventory.len()
                    };
                    assert!(after - before <= 42);
                }
                if let Some(done) = done {
                    done.map_err(error)?;
                    break;
                }
            }
            owner_turn().await;
        }
        assert!(hashing_turns >= 13);
        assert!(input.plan.validation_peaks.1 <= 128);
        drop(input);
        Ok(())
    });
    // Codec/reducer inputs, not forged roll or catalog authority. Each malformed
    // source is independently owned and survives the failed bounded plan.
    let golden = inventory_literal(2, 0);
    let digest: [u8; 32] = Sha256::digest(&golden[168..268]).into();
    let larger = inventory_literal(129, 0);
    let larger_digest: [u8; 32] = Sha256::digest(&larger[168..172 + 129 * 48]).into();
    for mode in 0..6 {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 9, 1, move |ctx, _, _, owner, _| async move {
            let scope = owner.admit_storage(0).map_err(error)?;
            let count = if mode == 5 { 129 } else { 2 };
            let expected_digest = if mode == 5 { larger_digest } else { digest };
            let (mut cp, state) = inventory_metadata(scope.identity(), count, expected_digest);
            let mut staging = CheckpointStaging::prepare(&ctx, 1, 2, count).map_err(error)?;
            fill_inventory(&mut staging, count).await;
            match mode {
                0 => cp.source.generation = 99,
                1 => staging.plan.inventory.rows[1].generation = 1,
                2 => staging.plan.inventory.rows[1].base = 15,
                3 => cp.source.byte_position = 8192,
                // Header-only Active cannot reuse the preceding Sealed seal.
                4 => cp.source.generation = 3,
                // Later Sealed source likewise needs a newer global sequence.
                5 => cp.source.group_sequence -= 1,
                _ => unreachable!(),
            }
            let pointer = staging.inventory_mut().as_ptr();
            let original = [staging.plan.inventory[0], staging.plan.inventory[1]];
            let mut input = staging
                .into_input(&ctx, cp, state, scope, 5)
                .map_err(|(_, _, e)| error(e))?;
            let result = loop {
                if input.needs_validation() {
                    if let Err(e) = input.run_validation(65536, 128).3 {
                        break Err(e);
                    }
                } else {
                    let (bytes, cells, result) = input.step(65536, 128);
                    assert!(bytes <= 65536 && cells <= 128);
                    if let Some(result) = result {
                        break result;
                    }
                }
                owner_turn().await;
            };
            assert_eq!(result, Err(CpuFailure::InvalidInput));
            if mode == 4 || mode == 5 {
                assert_eq!(input.plan.stage, 17);
            }
            assert_eq!(input.plan.inventory.as_ptr(), pointer);
            assert_eq!(input.plan.inventory[0], original[0]);
            assert_eq!(input.plan.inventory[1], original[1]);
            assert_eq!(input.plan.inventory.len(), count);
            Ok(())
        });
    }
}

#[test]
fn internal_replacement_rejects_cut_that_excludes_exact_checkpoint_anchor() {
    // Both candidates satisfy the scalar L <= C check. Only the second keeps
    // the exact generation/position anchor in the encoded surviving suffix.
    for count in [2, 3] {
        // Digest the independent inventory encoding rather than the reducer.
        let mut rows = Vec::new();
        rows.extend_from_slice(&(count as u32).to_le_bytes());
        for i in 0..count {
            let row = inventory_row(i, count);
            rows.extend_from_slice(&row.generation.to_le_bytes());
            rows.extend_from_slice(&row.base.to_le_bytes());
            rows.push(row.status);
            rows.extend_from_slice(&[0; 7]);
            rows.extend_from_slice(&row.terminal_c.to_le_bytes());
            rows.extend_from_slice(&row.terminal_seal_end.to_le_bytes());
            rows.extend_from_slice(&row.terminal_group_sequence.to_le_bytes());
        }
        let digest: [u8; 32] = Sha256::digest(&rows).into();
        let fixture = Fixture::new();
        check(&fixture.0, 1, 9, 1, move |ctx, _, _, owner, _| async move {
            let scope = owner.admit_storage(0).map_err(error)?;
            let (mut cp, state) = inventory_metadata(scope.identity(), count, digest);
            cp.l = 14;
            let mut staging = CheckpointStaging::prepare(&ctx, 1, 2, count).map_err(error)?;
            fill_inventory(&mut staging, count).await;
            staging.set_internal_replacement(1, 14);
            let input = staging
                .into_input(&ctx, cp, state, scope, 5)
                .map_err(|(_, _, e)| error(e))?;
            let receipt = ctx
                .cpu()
                .submit(&ctx, CpuWork::Checkpoint { input })
                .map_err(|(_, e)| error(e))?;
            let value = receipt.await.into_value(&ctx).map_err(error)?;
            if count == 2 {
                assert!(matches!(value, CpuValue::Checkpoint(Err(_))));
            } else {
                let CpuValue::Checkpoint(Ok(encoded)) = value else {
                    return Err(error("surviving exact anchor was refused"));
                };
                assert_eq!(encoded.replacement_selection(), Some((1, 14)));
            }
            Ok(())
        });
    }
}

#[test]
fn coordinator_whole_staging_ceiling_refuses_before_outputs_and_retries_without_leak() {
    let text = include_str!("../../../tests/fixtures/storage-v1/coordinator-final-snapshot.hex");
    let hex: String = text.split_whitespace().collect();
    let bytes: Vec<u8> = hex
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let fixture = Fixture::new();
    check(&fixture.0, 1, 9, 1, move |ctx, _, _, owner, _| {
        let bytes = bytes.clone();
        async move {
            let scope = owner.admit_storage(0).map_err(error)?;
            let (cp, state) = metadata(scope.identity());
            let pool = ctx.memory().pool(Pool::Checkpoint);
            let baseline = pool.used();
            let mut staging = prepare(&ctx, 1, 2).map_err(error)?;
            let mut snapshot = OwnedBuffer::try_zeroed(pool, bytes.len()).map_err(error)?;
            snapshot.as_mut_slice().copy_from_slice(&bytes);
            staging.set_coordinator(snapshot.try_share(pool).map_err(|(_, e)| error(e))?);
            // The intermediate alone is tiny. The full ceiling must also account
            // for capture representations and all simultaneous outputs/workspace.
            staging.set_capture_overhead(ctx.config().raw().limits.snapshot_staging_bytes);
            let before = pool.used();
            let (mut staging, scope, failure) = match staging.into_input(&ctx, cp, state, scope, 5)
            {
                Err(failed) => failed,
                Ok(_) => return Err(error("whole staging ceiling was ignored")),
            };
            assert!(matches!(failure, CpuFailure::Pressure));
            assert_eq!(
                pool.used(),
                before,
                "refusal allocated an output or scratch"
            );
            staging.set_capture_overhead(0);
            let input = staging
                .into_input(&ctx, cp, state, scope, 5)
                .map_err(|(_, _, e)| error(e))?;
            assert!(
                pool.used().bytes > before.bytes,
                "retry did not admit all outputs"
            );
            drop(input);
            assert_eq!(pool.used(), baseline);
            Ok(())
        }
    });
}
