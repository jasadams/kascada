use super::*;
use crate::storage::{
    PartitionOwner,
    creation::tests::{Fixture, check},
};
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
async fn proof(
    ctx: &ShardContext,
    owner: &PartitionOwner,
    bytes: &[u8],
) -> Result<ValidatedNative, WorkerError> {
    let mut buffer = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len() + 16)
        .map_err(error)?;
    buffer.as_mut_slice()[8..8 + bytes.len()].copy_from_slice(bytes);
    let mut source = buffer
        .try_share(ctx.memory().pool(Pool::Ingress))
        .map_err(|(_, e)| error(e))?;
    let mut attempts = 0;
    let receipt = loop {
        match owner.validate_native(source, 8..8 + bytes.len()) {
            Ok(r) => break r,
            Err((returned, _, crate::storage::StorageError::Cpu(CpuFailure::Pressure)))
                if attempts < 4 =>
            {
                source = returned;
                attempts += 1;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err((_, _, e)) => return Err(error(e)),
        }
    };
    match receipt.await.into_value(ctx).map_err(error)? {
        CpuValue::Native(Ok(v)) => Ok(v),
        _ => Err(error("native qualification")),
    }
}
fn context(next: i64) -> FrameGroupContext {
    FrameGroupContext {
        group_sequence: 1,
        previous_seal_end: 160,
        first_frame_ordinal: 0,
        previous_c: 0,
        next_c: next,
        leader_epoch: 7,
    }
}
fn frames(native: ValidatedNative, base: i64, effect: u8) -> [Option<FrameInput>; 32] {
    let mut entries = std::array::from_fn(|_| None);
    let summary = native.summary();
    if summary.producer_id() >= 0 {
        entries[1] = Some(FrameInput::Command {
            command: PartitionCommand::ProducerActivity {
                producer_id: summary.producer_id(),
                epoch: summary.producer_epoch(),
                batch_base_offset: base,
                batch_last_offset: base + summary.records() as i64 - 1,
                activity_revision: 1,
                assigned_broker_time_ms: 1010,
            },
            effect_index: Some(effect),
        });
        entries[0] = Some(FrameInput::Native {
            validated: native,
            base_offset: base,
            companion_effect: Some(effect),
        });
    } else {
        entries[0] = Some(FrameInput::Native {
            validated: native,
            base_offset: base,
            companion_effect: None,
        });
    }
    entries
}
async fn submitted(
    ctx: &ShardContext,
    input: FrameGroupInput,
) -> Result<CpuCompletion, WorkerError> {
    let mut work = CpuWork::FrameGroup { input };
    let mut attempts = 0;
    let receipt = loop {
        match ctx.cpu().submit(ctx, work) {
            Ok(r) => break r,
            Err((returned, CpuFailure::Pressure)) if attempts < 4 => {
                work = returned;
                attempts += 1;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err((_, e)) => return Err(error(e)),
        }
    };
    Ok(receipt.await)
}
async fn execute(
    ctx: &ShardContext,
    input: FrameGroupInput,
) -> Result<(FramedGroup, CpuStats), WorkerError> {
    let completed = submitted(ctx, input).await?;
    let stats = completed.stats();
    match completed.into_value(ctx).map_err(error)? {
        CpuValue::FramedGroup(Ok(v)) => Ok((v, stats)),
        _ => Err(error("group framing")),
    }
}
fn assert_image(group: &FramedGroup) {
    assert!(group.input.plan.worker.max_turn_bytes <= 65536);
    assert!(group.input.plan.worker.max_turn_cells <= 128);
    let mut image = Vec::new();
    for i in 0..group.piece_count() {
        image.extend_from_slice(group.piece(i).unwrap());
    }
    assert_eq!(image.len(), group.image_len());
    assert_eq!(Sha256::digest(&image).as_slice(), group.sha256());
    let mut position = 0;
    let mut rolling = 0;
    let mut ordinal = group.context().first_frame_ordinal;
    loop {
        let header = FrameHeader::decode(&image[position..position + 32], u64::MAX).unwrap();
        let end = position + 32 + header.payload_length as usize;
        assert_eq!(header.ordinal, ordinal);
        ordinal += 1;
        let crc = crc32c::crc32c_append(
            crc32c::crc32c(&image[position..position + 24]),
            &image[position + 28..end],
        );
        assert_eq!(crc, header.checksum);
        if header.kind == FrameKind::CommitSeal {
            let seal = CommitSeal::decode(&image[position + 32..end]).unwrap();
            assert_eq!(seal.rolling_group_crc, rolling);
            assert_eq!(rolling, group.rolling_crc());
            assert_eq!(seal.seal_end, group.seal_end());
            assert_eq!(seal.next_c, group.context().next_c);
            assert_eq!(end, image.len());
            break;
        }
        rolling = crc32c::crc32c_append(rolling, &image[position..end]);
        position = end;
    }
}
#[test]
fn exact_none_and_lz4_sources_remain_readonly_views_with_checked_images() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        for bytes in [
            include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
        ] {
            let native = proof(&ctx, &owner, bytes).await?;
            let original_payload = native.source()[61..].as_ptr();
            let entries = frames(native, 0, 0);
            let scope = owner.admit_storage(0).map_err(error)?;
            let input = FrameGroupInput::prepare(&ctx, scope, context(3), entries)
                .map_err(|(_, _, e)| error(e))?;
            let (group, stats) = execute(&ctx, input).await?;
            assert_eq!(group.piece_count(), 4);
            assert_eq!(group.piece(1).unwrap().as_ptr(), original_payload);
            assert_eq!(group.piece(1).unwrap(), &bytes[61..]);
            assert_eq!(
                group.native_header(0).unwrap().as_slice(),
                &group.piece(0).unwrap()[32..93]
            );
            assert!(group.native_header(1).is_none());
            assert!(group.native_header(32).is_none());
            assert!(group.native_header(usize::MAX).is_none());
            assert_eq!(group.input.plan.header_end, 277);
            assert!(!stats.cooperative);
            assert_ne!(stats.execution_thread, std::thread::current().id());
            assert_image(&group);
        }
        Ok(())
    });
}
#[test]
fn full_32_frame_group_and_legal_oversized_source_are_incremental() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let mut entries = std::array::from_fn(|_| None);
        for i in 0..16 {
            let native = proof(
                &ctx,
                &owner,
                include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
            )
            .await?;
            let mut pair = frames(native, (i * 3) as i64, i as u8);
            entries[i * 2] = pair[0].take();
            entries[i * 2 + 1] = pair[1].take();
        }
        let input = FrameGroupInput::prepare(
            &ctx,
            owner.admit_storage(0).map_err(error)?,
            context(48),
            entries,
        )
        .map_err(|(_, _, e)| error(e))?;
        let (group, _) = execute(&ctx, input).await?;
        assert_eq!(group.piece_count(), 49);
        assert_eq!(group.input.plan.frame_count, 32);
        assert!(group.input.plan.header_end <= MAX_HEADER_BYTES);
        assert_image(&group);
        drop(group);
        let bytes =
            include_bytes!("../../../tools/codec-fixtures/vectors/boundaries/native-limit.batch");
        let native = proof(&ctx, &owner, bytes).await?;
        let payload = native.source()[61..].as_ptr();
        let n = native.summary().records() as i64;
        let input = FrameGroupInput::prepare(
            &ctx,
            owner.admit_storage(0).map_err(error)?,
            context(n),
            frames(native, 0, 0),
        )
        .map_err(|(_, _, e)| error(e))?;
        let (group, stats) = execute(&ctx, input).await?;
        assert_eq!(group.piece(1).unwrap().as_ptr(), payload);
        assert!(stats.yields > 64);
        assert!(stats.bytes > bytes.len() * 4);
        assert_image(&group);
        Ok(())
    });
}
#[test]
fn malformed_companions_scopes_and_pressure_refuse_owned_inputs() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch");
        let native = proof(&ctx, &owner, bytes).await?;
        let mut entries = frames(native, 0, 0);
        entries[1] = None;
        let (entries, scope, e) = match FrameGroupInput::prepare(
            &ctx,
            owner.admit_storage(0).map_err(error)?,
            context(3),
            entries,
        ) {
            Err(e) => e,
            Ok(_) => panic!("missing companion"),
        };
        assert_eq!(e, CpuFailure::InvalidInput);
        assert!(entries[0].is_some());
        drop(entries);
        drop(scope);
        let native = proof(&ctx, &owner, bytes).await?;
        let entries = frames(native, 0, 0);
        let scope = owner.admit_storage(0).map_err(error)?;
        let used = ctx.memory().pool(Pool::Validation).used();
        let limit = ctx.memory().pool(Pool::Validation).limit();
        let pressure = ctx
            .memory()
            .pool(Pool::Validation)
            .try_reserve(Capacity::new(limit.bytes - used.bytes, 0))
            .map_err(error)?;
        let (entries, scope, e) = match FrameGroupInput::prepare(&ctx, scope, context(3), entries) {
            Err(e) => e,
            Ok(_) => panic!("header pressure"),
        };
        assert_eq!(e, CpuFailure::Pressure);
        drop(pressure);
        let input = FrameGroupInput::prepare(&ctx, scope, context(3), entries)
            .map_err(|(_, _, e)| error(e))?;
        let pointer = (&*input.plan) as *const Plan;
        let used = ctx.memory().pool(Pool::Validation).used();
        let limit = ctx.memory().pool(Pool::Validation).limit();
        let pressure = ctx
            .memory()
            .pool(Pool::Validation)
            .try_reserve(Capacity::new(limit.bytes - used.bytes, 0))
            .map_err(error)?;
        let (work, reason) = match ctx.cpu().submit(&ctx, CpuWork::FrameGroup { input }) {
            Err(e) => e,
            Ok(_) => panic!("dispatch pressure"),
        };
        assert_eq!(reason, CpuFailure::Pressure);
        let CpuWork::FrameGroup { input } = work else {
            unreachable!()
        };
        assert_eq!((&*input.plan) as *const Plan, pointer);
        drop(pressure);
        let (work, e) = match ctx
            .cpu()
            .submit_cooperative(&ctx, CpuWork::FrameGroup { input })
        {
            Err(e) => e,
            Ok(_) => panic!("owner framing"),
        };
        assert_eq!(e, CpuFailure::OffloadRequired);
        let CpuWork::FrameGroup { input } = work else {
            unreachable!()
        };
        let (group, _) = execute(&ctx, input).await?;
        assert_image(&group);
        Ok(())
    });
}
#[test]
fn dropped_framing_interest_retains_sources_until_real_worker_retirement() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let native = proof(
            &ctx,
            &owner,
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        )
        .await?;
        let input = FrameGroupInput::prepare(
            &ctx,
            owner.admit_storage(0).map_err(error)?,
            context(3),
            frames(native, 0, 0),
        )
        .map_err(|(_, _, e)| error(e))?;
        ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = true;
        let receipt = ctx
            .cpu()
            .submit(&ctx, CpuWork::FrameGroup { input })
            .map_err(|(_, e)| error(e))?;
        drop(receipt);
        // Accepted work retains the original ingress backing while interest is detached.
        assert!(ctx.memory().pool(Pool::Ingress).used().bytes > 0);
        assert!(ctx.cpu().snapshot().jobs.current.items >= 1);
        ctx.cpu().shared.get().diagnostic.0.lock().unwrap().hold = false;
        ctx.cpu().shared.get().diagnostic.1.notify_all();
        drop(owner);
        Ok(())
    });
}

#[test]
fn independently_bound_foreign_claim_cannot_substitute_for_source_scope() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, root, owner, _| async move {
        let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
        routes
            .insert(&ctx, owner.binding().clone())
            .map_err(error)?;
        let foreign = PartitionOwner::bind(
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
        let native = proof(
            &ctx,
            &owner,
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        )
        .await?;
        let original = native.source().as_ptr();
        let (entries, scope, reason) = match FrameGroupInput::prepare(
            &ctx,
            foreign.admit_storage(0).map_err(error)?,
            context(3),
            frames(native, 0, 0),
        ) {
            Err(e) => e,
            Ok(_) => panic!("foreign claim framed"),
        };
        assert_eq!(reason, CpuFailure::InvalidInput);
        let Some(FrameInput::Native { validated, .. }) = &entries[0] else {
            unreachable!()
        };
        assert_eq!(validated.source().as_ptr(), original);
        drop(entries);
        drop(scope);
        drop(foreign);
        drop(routes);
        Ok(())
    });
}

#[test]
fn independent_native_stream_oracle_accepts_actual_none_and_lz4_images() {
    // GNU host qualification only; static containers deliberately lack Python.
    if std::env::var("KASCADA_FRAMING_ORACLE").as_deref() != Ok("1") {
        return;
    }
    let fixture = Fixture::new();
    let (sender, receiver) = std::sync::mpsc::sync_channel(2);
    check(&fixture.0, 1, 7, 1, move |ctx, _, _, owner, _| {
        let sender = sender.clone();
        async move {
            for bytes in [
                include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
                include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
            ] {
                let mut entries = std::array::from_fn(|_| None);
                entries[0] = Some(FrameInput::Command {
                    command: PartitionCommand::EpochStart {
                        leader_epoch: 7,
                        start_offset: 0,
                        catalog_revision: 9,
                    },
                    effect_index: None,
                });
                let epoch = FrameGroupInput::prepare(
                    &ctx,
                    owner.admit_storage(0).map_err(error)?,
                    context(0),
                    entries,
                )
                .map_err(|(_, _, e)| error(e))?;
                let (epoch, _) = execute(&ctx, epoch).await?;
                assert_eq!(epoch.seal_end(), 320);
                let native = proof(&ctx, &owner, bytes).await?;
                let c = FrameGroupContext {
                    group_sequence: 2,
                    previous_seal_end: 320,
                    first_frame_ordinal: 2,
                    ..context(3)
                };
                let input = FrameGroupInput::prepare(
                    &ctx,
                    owner.admit_storage(0).map_err(error)?,
                    c,
                    frames(native, 0, 0),
                )
                .map_err(|(_, _, e)| error(e))?;
                let (native, _) = execute(&ctx, input).await?;
                // Test-only extraction of this small image; production owns readonly pieces.
                let mut image = Vec::new();
                for group in [&epoch, &native] {
                    for i in 0..group.piece_count() {
                        image.extend_from_slice(group.piece(i).unwrap());
                    }
                }
                sender.try_send(image).map_err(error)?;
            }
            Ok(())
        }
    });
    let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let literal =
        std::fs::read_to_string(repo.join("tests/fixtures/storage-v1/segment-header.hex")).unwrap();
    let digits: String = literal.chars().filter(|c| !c.is_whitespace()).collect();
    let segment: Vec<u8> = (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).unwrap())
        .collect();
    let images: Vec<_> = receiver.try_iter().collect();
    assert_eq!(images.len(), 2);
    for (index, image) in images.into_iter().enumerate() {
        let mut stream = segment.clone();
        stream.extend_from_slice(&image);
        let path = fixture.0.join(format!("cpu-image-{index}.bin"));
        std::fs::write(&path, &stream).unwrap();
        if let Some(directory) = std::env::var_os("KASCADA_FRAMING_EVIDENCE_DIR") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            let name = if index == 0 { "java-none" } else { "java-lz4" };
            std::fs::write(directory.join(format!("{name}.framed.log")), &stream).unwrap();
            // Independently select the native payload following the first seal at320.
            assert_eq!(&stream[320..324], b"KFR1");
            assert_eq!(u16::from_le_bytes(stream[324..326].try_into().unwrap()), 1);
            let length = u64::from_le_bytes(stream[328..336].try_into().unwrap()) as usize;
            std::fs::write(
                directory.join(format!("{name}.framed.batch")),
                &stream[352..352 + length],
            )
            .unwrap();
        }

        let output = std::process::Command::new("python3")
            .arg(repo.join("tools/storage_oracle.py"))
            .args(["decode", "--kind", "native_stream", "--native-evidence"])
            .arg(repo.join("tools/codec-fixtures/vectors/java-decoder-evidence.json"))
            .arg("--native-source-dir")
            .arg(repo.join("tools/codec-fixtures/vectors"))
            .arg(&path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let decoded = String::from_utf8(output.stdout).unwrap();
        assert!(decoded.contains("\"c\": 3"));
        assert!(decoded.contains("\"epoch\": 7"));
        assert_eq!(decoded.matches("\"sequence\":").count(), 2);
        assert!(decoded.contains("\"truncate_to\": null"));
    }
}

#[test]
fn every_source_is_rechecked_and_second_source_corruption_is_terminal() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/librdkafka-none.batch");
        let first = proof(&ctx, &owner, bytes).await?;
        let mut second = proof(&ctx, &owner, bytes).await?;
        // Private qualification attack only: public callers cannot substitute
        // a validated source. Keep the summary/header while changing its body.
        let mut corrupted =
            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len() + 16)
                .map_err(error)?;
        corrupted.as_mut_slice()[8..8 + bytes.len()].copy_from_slice(bytes);
        corrupted.as_mut_slice()[8 + bytes.len() - 1] ^= 1;
        second.input = corrupted
            .try_share(ctx.memory().pool(Pool::Ingress))
            .map_err(|(_, e)| error(e))?;
        let mut entries = std::array::from_fn(|_| None);
        entries[0] = Some(FrameInput::Native {
            validated: first,
            base_offset: 0,
            companion_effect: None,
        });
        entries[1] = Some(FrameInput::Native {
            validated: second,
            base_offset: 3,
            companion_effect: None,
        });
        let input = FrameGroupInput::prepare(
            &ctx,
            owner.admit_storage(0).map_err(error)?,
            context(6),
            entries,
        )
        .map_err(|(_, _, e)| error(e))?;
        let completed = submitted(&ctx, input).await?;
        assert!(completed.stats().bytes > bytes.len() * 6);
        assert!(matches!(
            completed.into_value(&ctx).map_err(error)?,
            CpuValue::FramedGroup(Err(CpuFailure::InvalidInput))
        ));
        Ok(())
    });
}

fn member(native: ValidatedNative, base: i64, effect: u8) -> GroupMember {
    let summary = native.summary();
    let companion = (summary.producer_id() >= 0).then_some((
        PartitionCommand::ProducerActivity {
            producer_id: summary.producer_id(),
            epoch: summary.producer_epoch(),
            batch_base_offset: base,
            batch_last_offset: base + summary.records() as i64 - 1,
            activity_revision: 1,
            assigned_broker_time_ms: 1010,
        },
        effect,
    ));
    GroupMember::Native {
        validated: native,
        base_offset: base,
        companion,
    }
}
async fn preaccepted(
    ctx: &ShardContext,
    owner: &PartitionOwner,
) -> Result<FramingPermit, WorkerError> {
    preaccepted_at(ctx, owner, context(0)).await
}
async fn preaccepted_at(
    ctx: &ShardContext,
    owner: &PartitionOwner,
    c: FrameGroupContext,
) -> Result<FramingPermit, WorkerError> {
    let mut scope = owner.admit_storage(0).map_err(error)?;
    let mut attempts = 0;
    loop {
        match ctx.cpu().prepare_framing(ctx, scope, c) {
            Ok(permit) => return Ok(permit),
            Err((returned, CpuFailure::Pressure)) if attempts < 4 => {
                scope = returned;
                attempts += 1;
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err((_, e)) => return Err(error(e)),
        }
    }
}
#[test]
fn staged_membership_abort_and_donor_pressure_preserve_exact_owned_input() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let native = proof(
            &ctx,
            &owner,
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        )
        .await?;
        let pointer = native.source().as_ptr();
        let mut permit = preaccepted(&ctx, &owner).await?;
        assert_eq!(permit.frame_count(), 0);
        assert_eq!(permit.image_len(), 104);
        assert_eq!(permit.context(), context(0));
        let initial = ctx.cpu().shared.get().locals[ctx.shard()]
            .as_ref()
            .unwrap()
            .used();
        let used = ctx.memory().pool(Pool::Validation).used();
        let limit = ctx.memory().pool(Pool::Validation).limit();
        let pressure = ctx
            .memory()
            .pool(Pool::Validation)
            .try_reserve(Capacity::new(limit.bytes - used.bytes, 0))
            .map_err(error)?;
        let (returned, reason) = match permit.reserve_member(&ctx, member(native, 0, 0)) {
            Err(e) => e,
            Ok(_) => panic!("source donor pressure"),
        };
        assert_eq!(reason, CpuFailure::Pressure);
        assert_eq!(permit.frame_count(), 0);
        assert_eq!(permit.context(), context(0));
        assert_eq!(
            ctx.cpu().shared.get().locals[ctx.shard()]
                .as_ref()
                .unwrap()
                .used(),
            initial
        );
        drop(pressure);
        let staged = permit
            .reserve_member(&ctx, returned)
            .map_err(|(_, e)| error(e))?;
        assert_eq!(staged.frame_count(), 2);
        assert_eq!(staged.next_c(), 3);
        assert_eq!(staged.image_len(), 361);
        let returned = staged.into_member();
        let GroupMember::Native { validated, .. } = &returned else {
            unreachable!()
        };
        assert_eq!(validated.source().as_ptr(), pointer);
        assert_eq!(permit.frame_count(), 0);
        assert_eq!(
            ctx.cpu().shared.get().locals[ctx.shard()]
                .as_ref()
                .unwrap()
                .used(),
            initial
        );
        permit
            .reserve_member(&ctx, returned)
            .map_err(|(_, e)| error(e))?
            .commit();
        assert_eq!(permit.frame_count(), 2);
        assert_eq!(permit.context().next_c, 3);
        let completed = permit.freeze_and_dispatch(&ctx).await;
        let CpuValue::FramedGroup(Ok(group)) = completed.into_value(&ctx).map_err(error)? else {
            return Err(error("preaccepted framing terminal"));
        };
        assert_eq!(group.piece(1).unwrap().as_ptr(), pointer.wrapping_add(61));
        assert_image(&group);
        Ok(())
    });
}
#[test]
fn undispatched_empty_and_abandoned_permits_publish_terminal_and_watcher_retires() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let permit = preaccepted(&ctx, &owner).await?;
        assert!(matches!(
            permit
                .freeze_and_dispatch(&ctx)
                .await
                .into_value(&ctx)
                .map_err(error)?,
            CpuValue::Failed(CpuFailure::InvalidInput)
        ));
        let native = proof(
            &ctx,
            &owner,
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        )
        .await?;
        let mut permit = preaccepted(&ctx, &owner).await?;
        permit
            .reserve_member(&ctx, member(native, 0, 0))
            .map_err(|(_, e)| error(e))?
            .commit();
        // Take the already precharged single reply in this private fixture only.
        let receipt = permit.receipt.take().unwrap();
        drop(permit);
        assert!(matches!(
            receipt.await.into_value(&ctx).map_err(error)?,
            CpuValue::Failed(CpuFailure::Cancelled)
        ));
        for _ in 0..8 {
            ctx.reap().await?;
            if ctx.cpu().snapshot().jobs.current.items == 0 {
                break;
            }
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(ctx.cpu().snapshot().jobs.current.items, 0);
        assert_eq!(ctx.memory().pool(Pool::Ingress).used(), Capacity::ZERO);
        Ok(())
    });
}

#[test]
fn accepted_framing_dispatches_in_actual_supervisor_closing_with_all_pools_saturated() {
    use crate::{
        config::BrokerConfig,
        io::IoAdapter,
        runtime::Foundation,
        storage::{AuthorityInput, AuthorityLifecycle, TopicLimits, root::RootLease},
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    use std::time::Duration;
    let fixture = Fixture::new();
    let path = fixture.0.clone();
    let config = BrokerConfig::default().validate().unwrap();
    let mode = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    let workers = WorkerOptions {
        driver: mode,
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, CpuEnvironment::discover().unwrap())
    .unwrap();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (sender, path) = (sender.clone(), path.clone());
        async move {
            if ctx.shard() != 0 {
                ctx.stop()?.await;
                return Ok(());
            }
            let io = IoAdapter::new(&ctx).map_err(error)?;
            let acquire = RootLease::acquire(&ctx, &io, &path).map_err(error)?;
            let root = acquire
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(acquire);
            let intent = crate::storage::creation::tests::definition();
            let binding = crate::routing::Binding {
                partition: intent.identity.partition,
                owner: ctx.token(),
                assignment: crate::identity::AssignmentGeneration::new(1).unwrap(),
                config: intent.config_revision,
                epoch: intent.creation_epoch,
            };
            let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
            routes.insert(&ctx, binding.clone()).map_err(error)?;
            let authority = AuthorityInput::new(
                root.identity(),
                intent.identity,
                binding.assignment,
                binding.config,
                binding.epoch,
                intent.catalog_revision,
                1,
                intent.operation,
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
            let native = proof(
                &ctx,
                &owner,
                include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
            )
            .await?;
            let mut permit = preaccepted(&ctx, &owner).await?;
            permit
                .reserve_member(&ctx, member(native, 0, 0))
                .map_err(|(_, e)| error(e))?
                .commit();
            let stop = ctx.stop()?;
            let mut pressure = [None, None];
            for (index, pool) in [Pool::Native, Pool::Validation].into_iter().enumerate() {
                let budget = ctx.memory().pool(pool);
                let used = budget.used();
                let limit = budget.limit();
                pressure[index] = Some(
                    budget
                        .try_reserve(Capacity::new(limit.bytes - used.bytes, 0))
                        .map_err(error)?,
                );
            }
            let jobs = ctx.counts().budget(Count::ValidationJobs);
            let jobs_pressure = jobs
                .try_reserve(Capacity::new(0, jobs.limit().items - jobs.used().items))
                .map_err(error)?;
            sender.try_send(()).map_err(error)?;
            stop.await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            let completed = permit.freeze_and_dispatch(&ctx).await;
            let CpuValue::FramedGroup(Ok(group)) = completed.into_value(&ctx).map_err(error)?
            else {
                return Err(error("accepted Closing frame terminal"));
            };
            assert_image(&group);
            // Retire the entire accepted result before refunding the artificial pressure.
            drop(group);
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
    receiver.recv_timeout(Duration::from_secs(10)).unwrap();
    foundation.close();
    let result = foundation.drain(Duration::from_secs(10)).unwrap();
    assert!(result.failure.is_none(), "{:?}", result.failure);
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
fn preaccepted_member_rejects_missing_effect_and_unrepresentable_successor_unchanged() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let native = proof(
            &ctx,
            &owner,
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        )
        .await?;
        let original = native.source().as_ptr();
        let mut permit = preaccepted(&ctx, &owner).await?;
        let (returned, e) = match permit.reserve_member(
            &ctx,
            GroupMember::Native {
                validated: native,
                base_offset: 0,
                companion: None,
            },
        ) {
            Err(e) => e,
            Ok(_) => panic!("missing complete companion"),
        };
        assert_eq!(e, CpuFailure::InvalidInput);
        assert_eq!(permit.frame_count(), 0);
        let GroupMember::Native { validated, .. } = returned else {
            unreachable!()
        };
        assert_eq!(validated.source().as_ptr(), original);
        drop(permit);
        let mut extreme = context(0);
        extreme.first_frame_ordinal = u64::MAX - 2;
        let mut permit = preaccepted_at(&ctx, &owner, extreme).await?;
        let (returned, e) = match permit.reserve_member(&ctx, member(validated, 0, 0)) {
            Err(e) => e,
            Ok(_) => panic!("unrepresentable seal successor"),
        };
        assert_eq!(e, CpuFailure::InvalidInput);
        assert_eq!(permit.frame_count(), 0);
        let GroupMember::Native { validated, .. } = returned else {
            unreachable!()
        };
        assert_eq!(validated.source().as_ptr(), original);
        drop(validated);
        drop(permit);
        Ok(())
    });
}

#[test]
fn preaccepted_epoch_command_matches_independent_literal_without_native_source() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let same_scope = owner.admit_storage(0).map_err(error)?;
        let mut permit = preaccepted(&ctx, &owner).await?;
        let command = GroupMember::Command {
            command: PartitionCommand::EpochStart {
                leader_epoch: 7,
                start_offset: 0,
                catalog_revision: 9,
            },
            effect_index: None,
        };
        let staged = permit
            .reserve_member(&ctx, command)
            .map_err(|(_, e)| error(e))?;
        assert_eq!(staged.image_len(), 160);
        assert_eq!(staged.frame_count(), 1);
        assert_eq!(staged.next_c(), 0);
        staged.commit();
        let completed = permit.freeze_and_dispatch(&ctx).await;
        let CpuValue::FramedGroup(Ok(group)) = completed.into_value(&ctx).map_err(error)? else {
            return Err(error("epoch command framing"));
        };
        assert_eq!(group.piece_count(), 2);
        assert!(group.matches_scope(&same_scope));
        assert_image(&group);
        let literal = include_str!("../../../tests/fixtures/storage-v1/epoch-sealed-segment.hex");
        let digits: String = literal.chars().filter(|c| !c.is_whitespace()).collect();
        let bytes: Vec<u8> = (0..digits.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).unwrap())
            .collect();
        assert!(group.native_header(0).is_none());
        assert_eq!(group.piece(0).unwrap(), &bytes[160..216]);
        assert_eq!(group.piece(1).unwrap(), &bytes[216..320]);
        Ok(())
    });
}

#[test]
fn accepted_framing_membership_waits_for_real_contended_queue_without_fencing_or_new_admission() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let native = proof(
            &ctx,
            &owner,
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        )
        .await?;
        let mut permit = preaccepted(&ctx, &owner).await?;
        permit
            .reserve_member(&ctx, member(native, 0, 0))
            .map_err(|(_, e)| error(e))?
            .commit();
        assert_eq!(permit.context().next_c, 3);
        let (release, holder) = crate::cpu::retirement_tests::held_queue(&ctx, false).await?;
        let receipt = permit.freeze_and_dispatch(&ctx);
        compio::time::sleep(std::time::Duration::from_millis(5)).await;
        assert_eq!(
            ctx.counts()
                .budget(crate::resources::Count::ValidationJobs)
                .used()
                .items,
            1
        );
        assert!(!ctx.is_closing());
        release.try_send(()).map_err(error)?;
        let CpuValue::FramedGroup(Ok(group)) = receipt.await.into_value(&ctx).map_err(error)?
        else {
            return Err(error("accepted framing contention falsely fenced"));
        };
        holder
            .join()
            .map_err(|_| error("qualification queue holder panic"))?;
        assert_image(&group);
        Ok(())
    });
}
