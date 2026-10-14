//! Real actor qualification across multiple source generations. No Serving claim.
use super::tests::{actor_native, actor_native_input, launch_test, prepared, wait_test};
use super::*;
use crate::{
    buffer::OwnedBuffer,
    runtime::WorkerError,
    storage::{
        authority::qualification as producer_authority,
        creation::tests::{Fixture, check},
    },
};

fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}

// A client may retry only checked refusal before the intent mutation. Success
// still proves the same reserved H+1; a persistent capacity limit fails in 5 s.
async fn roll_after_refusal(
    handle: &AppendHandle,
    operation: [u8; 16],
    stage: &str,
) -> Result<CommittedRoll, WorkerError> {
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    let boundary = handle.frontiers();
    let mut refusals = 0usize;
    loop {
        let result = match handle.roll(operation) {
            Ok(ticket) => ticket.await,
            Err(error) => Err(error),
        };
        match result {
            Ok(done) => return Ok(done),
            Err(
                error @ (AppendError::Pressure
                | AppendError::Io(crate::io::IoError::Admission(
                    crate::resources::ReserveError::Exhausted,
                ))),
            ) if Instant::now() < deadline => {
                refusals += 1;
                assert_eq!(
                    handle.frontiers(),
                    boundary,
                    "{stage}: preintent refusal changed committed boundary: {error:?}"
                );
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err(error) => {
                return Err(WorkerError(format!(
                    "{stage}: {error:?} after {refusals} reversible refusals"
                )));
            }
        }
    }
}

#[test]
fn real_roll_preserves_committed_source_and_checkpoint_across_three_segments() {
    for (name, bytes) in [
        (
            "java-none",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
        ),
        (
            "java-lz4",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
        ),
    ] {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let (_, known) =
                        producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let handle = AppendHandle::start_known(partition, io.clone(), known)
                        .await
                        .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    // EpochStart alone cannot seal a content-bearing segment.
                    assert!(matches!(
                        handle.roll([6; 16]).map_err(error)?.await,
                        Err(AppendError::NotReady)
                    ));
                    let proof = actor_native(&ctx, &handle, bytes).await?;
                    let first = handle
                        .submit(
                            proof,
                            binding.clone(),
                            Instant::now() + std::time::Duration::from_secs(5),
                        )
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|r| error(r.error))?;
                    assert_eq!(
                        (first.base_offset, first.last_offset, first.group_sequence),
                        (0, 2, 2)
                    );
                    let boundary = handle.frontiers();
                    let before = handle.readback(0).map_err(error)?.await.map_err(error)?;
                    let exact_first = before.native().unwrap().to_vec();
                    drop(before);
                    let roll = roll_after_refusal(&handle, [7; 16], "first roll").await?;
                    assert_eq!(
                        (
                            roll.old_generation,
                            roll.generation,
                            roll.state_revision,
                            roll.c
                        ),
                        (1, 3, 3, 3)
                    );
                    assert_eq!(
                        (
                            roll.source.generation,
                            roll.source.group_sequence,
                            roll.source.byte_position
                        ),
                        (
                            boundary.source_generation,
                            boundary.group_sequence,
                            boundary.source_position
                        )
                    );
                    assert_eq!(handle.frontiers(), boundary);
                    let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                    assert_eq!(read.native().unwrap(), exact_first.as_slice());
                    drop(read);
                    // Writer is now header-only generation 3; CP must pin Sealed 1.
                    // Roll success may precede release of the maintenance slot.
                    // Pressure is a checked refusal before checkpoint capture;
                    // retry the same operation without changing its boundary.
                    let checkpoint_deadline = Instant::now() + std::time::Duration::from_secs(5);
                    let cp = loop {
                        let result = match handle.checkpoint([9; 16]) {
                            Ok(ticket) => ticket.await,
                            Err(error) => Err(error),
                        };
                        match result {
                            Ok(done) => break done,
                            Err(AppendError::Pressure) => {
                                assert_eq!(handle.frontiers(), boundary);
                                if Instant::now() >= checkpoint_deadline {
                                    return Err(error("first checkpoint maintenance deadline"));
                                }
                                compio::time::sleep(std::time::Duration::from_millis(1)).await;
                            }
                            Err(e) => return Err(error(("first checkpoint", e))),
                        }
                    };
                    assert_eq!((cp.generation, cp.state_revision, cp.c), (4, 5, 3));
                    assert_eq!(cp.source, roll.source);
                    assert_eq!(handle.frontiers(), boundary);
                    // Success may precede actual predecessor-close retirement;
                    // the single maintenance slot refuses overlapping requests.
                    let retirement_deadline = Instant::now() + std::time::Duration::from_secs(5);
                    loop {
                        match handle.roll([10; 16]).map_err(error)?.await {
                            Err(AppendError::Pressure) if Instant::now() < retirement_deadline => {
                                compio::time::sleep(std::time::Duration::from_millis(1)).await;
                            }
                            Err(AppendError::NotReady) => break,
                            outcome => return Err(error(("header-only roll", outcome))),
                        }
                    }
                    for (sequence, offset, source, next_generation, revision, operation) in [
                        (1i32, 3i64, 3u64, 5u64, 7u64, [8; 16]),
                        (4i32, 6i64, 5u64, 6u64, 9u64, [11; 16]),
                    ] {
                        let mut input =
                            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                                .map_err(error)?;
                        input.as_mut_slice().copy_from_slice(bytes);
                        input.as_mut_slice()[53..57].copy_from_slice(&sequence.to_be_bytes());
                        let crc = crc32c::crc32c(&input.as_slice()[21..]);
                        input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                        let proof = actor_native_input(&ctx, &handle, input).await?;
                        let committed = handle
                            .submit(
                                proof,
                                binding.clone(),
                                Instant::now() + std::time::Duration::from_secs(5),
                            )
                            .map_err(|(_, e)| error(e))?
                            .await
                            .map_err(|r| error(("successor native completion", source, r.error)))?;
                        assert_eq!(
                            (committed.base_offset, committed.last_offset),
                            (offset, offset + 2)
                        );
                        let boundary = handle.frontiers();
                        assert_eq!(
                            (
                                boundary.source_generation,
                                boundary.c,
                                boundary.group_sequence
                            ),
                            (source, offset + 3, (offset / 3 + 2) as u64)
                        );
                        let read = handle
                            .readback(offset)
                            .map_err(|e| error(("successor readback enqueue", source, e)))?
                            .await
                            .map_err(|e| error(("successor readback completion", source, e)))?;
                        assert_eq!(
                            (read.base_offset, read.last_offset),
                            (Some(offset), Some(offset + 2))
                        );
                        assert_eq!(&read.native().unwrap()[61..], &bytes[61..]);
                        drop(read);
                        let roll = roll_after_refusal(
                            &handle,
                            operation,
                            &format!("successive roll from generation {source}"),
                        )
                        .await?;
                        assert_eq!(
                            (roll.old_generation, roll.generation, roll.state_revision),
                            (source, next_generation, revision)
                        );
                        assert_eq!(handle.frontiers(), boundary);
                        let oldest = handle.readback(0).map_err(error)?.await.map_err(error)?;
                        assert_eq!(oldest.native().unwrap(), exact_first.as_slice());
                        drop(oldest);
                    }
                    let cp = handle
                        .checkpoint([12; 16])
                        .map_err(|e| error(("final checkpoint enqueue", e)))?
                        .await
                        .map_err(|e| error(("final checkpoint completion", e)))?;
                    assert_eq!(
                        (
                            cp.generation,
                            cp.state_revision,
                            cp.c,
                            cp.source.generation,
                            cp.source.group_sequence
                        ),
                        (7, 11, 9, 5, 4)
                    );
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            },
        );
        // Independent host replay checks every actual source and both checkpoints.
        // Sequence-adjusted inputs retain pinned Java-decoded record bodies;
        // their header expectations are model derivatives, not new client runs.
        let directory = fixture
            .0
            .join("topic-02020202020202020202020202020202-partition-0000000000");
        let script = r#"import sys,json,pathlib,hashlib,copy,struct
sys.path.insert(0,'tools');import storage_oracle as o;import checkpoint_oracle as c
p=pathlib.Path(sys.argv[1]);name=sys.argv[2]
original=pathlib.Path('tools/codec-fixtures/vectors/'+name+'.batch').read_bytes()
e=next(e for e in json.load(open('tools/codec-fixtures/vectors/decoded-original.json')) if e['file']==name+'.batch')
assert hashlib.sha256(original).hexdigest()==e['sha256']
refs=[]
for seq in [2147483646,1,4]:
 raw=bytearray(original);struct.pack_into('>i',raw,53,seq);struct.pack_into('>I',raw,17,o.crc32c(raw[21:]));decoded=copy.deepcopy(e['decoded']);decoded['base_sequence']=seq;decoded['last_sequence']=(seq+2)%(2**31)
 for i,r in enumerate(decoded['records']):r['sequence']=(seq+i)%(2**31)
 refs.append((bytes(raw),dict(source_sha256=hashlib.sha256(raw).hexdigest(),decoded_original=decoded)))
references=o.NativeReferences(refs)
state_raw=(p/'partition.state').read_bytes();state=c.state_control(state_raw)
assert state['revision']==11 and state['state']['active']==6 and state['state']['high_water']==7
journals=[(p/('segment-%016x.log'%g)).read_bytes() for g in [1,3,5,6]]
c.verify_inventory_sources(state,journals,references)
results=[]
for generation,source,committed,sequence in [(4,1,3,2),(7,5,9,4)]:
 raw=(p/('checkpoint-%016x'%generation)).read_bytes();view=o.snapshot(raw);cp=view['checkpoint'];assert (cp['source'],cp['c'],cp['sequence'])==(source,committed,sequence);results.append(c.verify_source_chain(raw,journals,references))
assert state['state']['checkpoint_sha256']==hashlib.sha256((p/'checkpoint-0000000000000007').read_bytes()).hexdigest()
print(json.dumps(dict(state=state,checkpoints=results),sort_keys=True))"#;
        let output = std::process::Command::new("python3")
            .args(["-c", script])
            .arg(&directory)
            .arg(name)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        if let Some(export) = std::env::var_os("KASCADA_ROLL_EVIDENCE_DIR") {
            let export = std::path::PathBuf::from(export);
            std::fs::create_dir_all(&export).unwrap();
            std::fs::write(
                export.join(format!("{name}-multiroll.oracle.json")),
                output.stdout,
            )
            .unwrap();
            for entry in std::fs::read_dir(&directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_file() {
                    std::fs::copy(
                        &path,
                        export.join(format!(
                            "{name}-multiroll-{}",
                            path.file_name().unwrap().to_string_lossy()
                        )),
                    )
                    .unwrap();
                }
            }
        }
    }
}

#[test]
fn repeated_roll_closes_history_beyond_cached_pin_allowance_and_checkpoints_old_source() {
    use crate::{
        config::BrokerConfig, resources::Count, storage::creation::tests::check_with_config,
    };
    const ROLLS: usize = 16;
    const PINS: u64 = 12;
    let fixture = Fixture::new();
    let mut config = BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    config.limits.cached_file_handles = PINS;
    let measured = std::sync::Arc::new(std::sync::Mutex::new(None));
    let output = measured.clone();
    check_with_config(
        &fixture.0,
        1,
        7,
        1,
        config,
        move |ctx, io, root, owner, intent| {
            let output = output.clone();
            async move {
                let task_ctx = ctx.clone();
                let work = async move {
                    let ctx = task_ctx;
                    let bytes =
                        include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                    let (_, known) =
                        producer_authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                    let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                    let binding = partition.owner().binding().clone();
                    let gate = crate::io::publication::FixturePublicationGate::new();
                    struct Release(crate::io::publication::FixturePublicationGate);
                    impl Drop for Release {
                        fn drop(&mut self) {
                            self.0.release();
                        }
                    }
                    let _release = Release(gate.clone());
                    let handle = AppendHandle::start_checkpoint_fixture(
                        partition,
                        io.clone(),
                        Some(known),
                        checkpoint::PublicationFixture {
                            fault: None,
                            pause: None,
                            after_burn: Some(gate.clone()),
                        },
                    )
                    .await
                    .map_err(error)?;
                    handle.ready().await.map_err(error)?;
                    let startup_peak = ctx.snapshot().tasks_high_water;
                    let startup_current = ctx.snapshot().tasks;
                    // One canonical close task per admitted descriptor (PINS), plus
                    // actor, inventory retirement, root lifetime, fixture, one read
                    // and publication/CPU terminal tasks (eight fixed controls).
                    let settled_task_bound = PINS as usize + 8;
                    eprintln!("initial task peak={startup_peak}, tasks={startup_current}");
                    let mut oldest = None;
                    for index in 0..ROLLS {
                        let mut input =
                            OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                                .map_err(error)?;
                        input.as_mut_slice().copy_from_slice(bytes);
                        let sequence = if index == 0 {
                            2147483646
                        } else {
                            (3 * index - 2) as i32
                        };
                        input.as_mut_slice()[53..57].copy_from_slice(&sequence.to_be_bytes());
                        let crc = crc32c::crc32c(&input.as_slice()[21..]);
                        input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                        let proof = actor_native_input(&ctx, &handle, input).await?;
                        let committed = handle
                            .submit(
                                proof,
                                binding.clone(),
                                Instant::now() + std::time::Duration::from_secs(5),
                            )
                            .map_err(|(_, e)| error(e))?
                            .await
                            .map_err(|r| error(r.error))?;
                        assert_eq!(
                            (committed.base_offset, committed.last_offset),
                            ((index * 3) as i64, (index * 3 + 2) as i64)
                        );
                        let boundary = handle.frontiers();
                        let budget = ctx.counts().budget(Count::SnapshotJobs);
                        let snapshot = budget.snapshot();
                        let refused = budget
                            .try_reserve(Capacity::new(
                                0,
                                snapshot.limit.items - snapshot.current.items,
                            ))
                            .map_err(error)?;
                        assert!(matches!(
                            handle.roll([210 + index as u8; 16]).map_err(error)?.await,
                            Err(AppendError::Pressure)
                        ));
                        handle.flush().map_err(error)?.await.map_err(error)?;
                        assert_eq!(handle.frontiers(), boundary);
                        drop(refused);
                        let roll_close_gate = crate::io::publication::FixturePublicationGate::new();
                        let _roll_release = Release(roll_close_gate.clone());
                        if index == 1 {
                            handle.pause_source(
                                driver::SourceBoundary::Retiring,
                                roll_close_gate.clone(),
                            );
                        }
                        let roll = roll_after_refusal(
                            &handle,
                            [30 + index as u8; 16],
                            "bounded retained history",
                        )
                        .await?;
                        assert_eq!(
                            roll.old_generation,
                            if index == 0 { 1 } else { index as u64 + 2 }
                        );
                        assert_eq!(roll.generation, index as u64 + 3);
                        assert_eq!(handle.frontiers(), boundary);
                        if index == 1 {
                            roll_close_gate.wait_entered().await;
                            let pool = ctx.memory().pool(Pool::Checkpoint);
                            let snapshot = pool.snapshot();
                            let pressure = pool
                                .try_reserve(Capacity::new(
                                    snapshot.limit.bytes - snapshot.current.bytes,
                                    snapshot.limit.items - snapshot.current.items,
                                ))
                                .map_err(error)?;
                            roll_close_gate.release();
                            handle.flush().map_err(error)?.await.map_err(error)?;
                            assert_eq!(handle.frontiers(), boundary);
                            drop(pressure);
                            handle.flush().map_err(error)?.await.map_err(error)?;
                        }
                        let sample = ctx.snapshot();
                        assert!(
                            sample.tasks_high_water <= startup_peak,
                            "roll {index} grew task peak beyond fixed prehistory setup"
                        );
                        assert!(
                            sample.tasks <= settled_task_bound,
                            "roll {index} exceeded descriptor plus fixed-control task bound"
                        );
                        let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                        if let Some(expected) = &oldest {
                            assert_eq!(read.native().unwrap(), expected);
                        } else {
                            oldest = Some(read.native().unwrap().to_vec());
                        }
                        drop(read);
                        handle.flush().map_err(error)?.await.map_err(error)?;
                        let cached_before =
                            ctx.counts().budget(Count::CachedFiles).snapshot().current;
                        // Response refusal occurs after successful demand-open. Repeat
                        // on each new historical source, not just the oldest row.
                        let pool = ctx.memory().pool(Pool::Response);
                        let snapshot = pool.snapshot();
                        let refused = pool
                            .try_reserve(Capacity::new(
                                snapshot.limit.bytes - snapshot.current.bytes,
                                snapshot.limit.items - snapshot.current.items,
                            ))
                            .map_err(error)?;
                        assert!(matches!(
                            handle.readback((index * 3) as i64).map_err(error)?.await,
                            Err(AppendError::Pressure)
                        ));
                        handle.flush().map_err(error)?.await.map_err(error)?;
                        assert_eq!(
                            ctx.counts().budget(Count::CachedFiles).snapshot().current,
                            cached_before
                        );
                        assert_eq!(handle.frontiers(), boundary);
                        drop(refused);
                        // Both maintenance prepare refusals follow a successful
                        // source open, before their SnapshotJobs claim.
                        let budget = ctx.counts().budget(Count::SnapshotJobs);
                        let snapshot = budget.snapshot();
                        let refused = budget
                            .try_reserve(Capacity::new(
                                0,
                                snapshot.limit.items - snapshot.current.items,
                            ))
                            .map_err(error)?;
                        assert!(matches!(
                            handle
                                .checkpoint([150 + index as u8; 16])
                                .map_err(error)?
                                .await,
                            Err(AppendError::Pressure)
                        ));
                        handle.flush().map_err(error)?.await.map_err(error)?;
                        assert!(matches!(
                            handle.roll([180 + index as u8; 16]).map_err(error)?.await,
                            Err(AppendError::NotReady)
                        ));
                        handle.flush().map_err(error)?.await.map_err(error)?;
                        assert_eq!(
                            ctx.counts().budget(Count::CachedFiles).snapshot().current,
                            cached_before
                        );
                        assert_eq!(handle.frontiers(), boundary);
                        drop(refused);
                    }
                    let boundary = handle.frontiers();
                    assert_eq!(
                        (boundary.c, boundary.source_generation),
                        ((ROLLS * 3) as i64, ROLLS as u64 + 1)
                    );
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    let log_before_pressure = ctx.disk().category_used(crate::disk::DiskClass::Log);
                    let pool = ctx.memory().pool(Pool::Checkpoint);
                    let unused = pool.snapshot();
                    let pressure = pool
                        .try_reserve(Capacity::new(
                            unused.limit.bytes - unused.current.bytes,
                            unused.limit.items - unused.current.items,
                        ))
                        .map_err(error)?;
                    assert!(matches!(
                        handle.readback(0).map_err(error)?.await,
                        Err(AppendError::Pressure)
                    ));
                    assert_eq!(handle.frontiers(), boundary);
                    assert_eq!(
                        ctx.disk().category_used(crate::disk::DiskClass::Log),
                        log_before_pressure
                    );
                    drop(pressure);
                    let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                    assert_eq!(read.native().unwrap(), oldest.as_ref().unwrap());
                    drop(read);
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    let close_gate = crate::io::publication::FixturePublicationGate::new();
                    let _close_release = Release(close_gate.clone());
                    handle.pause_source(driver::SourceBoundary::Retiring, close_gate.clone());
                    let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                    drop(read);
                    close_gate.wait_entered().await;
                    let snapshot = pool.snapshot();
                    let close_pressure = pool
                        .try_reserve(Capacity::new(
                            snapshot.limit.bytes - snapshot.current.bytes,
                            snapshot.limit.items - snapshot.current.items,
                        ))
                        .map_err(error)?;
                    close_gate.release();
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!(handle.frontiers(), boundary);
                    // The fixed pending key survives pressure; no subsequent
                    // historical selection may overwrite it or open another row.
                    assert!(matches!(
                        handle.readback(3).map_err(error)?.await,
                        Err(AppendError::Pressure)
                    ));
                    assert_eq!(handle.frontiers(), boundary);
                    drop(close_pressure);
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    let read = handle.readback(3).map_err(error)?.await.map_err(error)?;
                    drop(read);
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    // Header-only successor preserves the older sealed committed anchor.
                    let deadline = Instant::now() + std::time::Duration::from_secs(5);
                    let ticket = loop {
                        match handle.checkpoint([100; 16]) {
                            Ok(ticket) => break ticket,
                            Err(AppendError::Pressure) if Instant::now() < deadline => {
                                compio::time::sleep(std::time::Duration::from_millis(1)).await
                            }
                            Err(result) => return Err(error(result)),
                        }
                    };
                    gate.wait_entered().await;
                    // Publication still owns the captured Sealed source pin. A
                    // simultaneous real read must share its incarnation and cannot
                    // cause close/reopen under that accepted capture.
                    let read = handle
                        .readback(((ROLLS - 1) * 3) as i64)
                        .map_err(error)?
                        .await
                        .map_err(error)?;
                    assert_eq!(&read.native().unwrap()[61..], &bytes[61..]);
                    assert_eq!(handle.frontiers(), boundary);
                    drop(read);
                    let snapshot = pool.snapshot();
                    let checkpoint_close_pressure = pool
                        .try_reserve(Capacity::new(
                            snapshot.limit.bytes - snapshot.current.bytes,
                            snapshot.limit.items - snapshot.current.items,
                        ))
                        .map_err(error)?;
                    gate.release();
                    let checkpoint = ticket.await.map_err(error)?;
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!(handle.frontiers(), boundary);
                    drop(checkpoint_close_pressure);
                    handle.flush().map_err(error)?.await.map_err(error)?;
                    assert_eq!(checkpoint.source.generation, ROLLS as u64 + 1);
                    assert_eq!(checkpoint.c, boundary.c);
                    assert_eq!(handle.frontiers(), boundary);
                    // Position scans use the same retained descriptors and paid read flight.
                    for query in [
                        PositionQuery::Earliest,
                        PositionQuery::Timestamp(1001),
                        PositionQuery::Timestamp(1011),
                        PositionQuery::Latest,
                        PositionQuery::Epoch(binding.epoch.get()),
                    ] {
                        // A checkpoint reply is a publication boundary, not a source-close
                        // boundary. Retry only the observed owner-local read-slot refusal;
                        // every previous read/result is dropped and the real actor drains.
                        let mut completed = None;
                        for attempt in 0..16 {
                            let result = handle
                                .position(query)
                                .map_err(|e| error(("retained position enqueue", query, e)))?
                                .await;
                            match result {
                                Ok(read) => {
                                    completed = Some(read);
                                    break;
                                }
                                Err(AppendError::Pressure) => {
                                    let busy = handle
                                        .position_busy()
                                        .ok_or_else(|| error("unclassified position pressure"))?;
                                    assert!(
                                        !busy.0 && (busy.1 || busy.2),
                                        "unsettled historical source slot: {busy:?}"
                                    );
                                    assert_eq!(handle.frontiers(), boundary);
                                    assert_eq!(
                                        handle.startup_evidence().map_err(error)?.epoch,
                                        binding.epoch.get()
                                    );
                                    let cached = ctx.counts().budget(Count::CachedFiles).snapshot();
                                    let descriptors =
                                        ctx.counts().budget(Count::FileDescriptors).snapshot();
                                    eprintln!(
                                        "position source-slot refusal attempt={attempt}, busy={busy:?}, cache={:?}, descriptors={:?}",
                                        cached.current, descriptors.current
                                    );
                                    assert!(
                                        cached.current.items <= PINS
                                            && descriptors.current.items <= PINS + 2
                                    );
                                    compio::time::sleep(std::time::Duration::from_millis(1)).await;
                                }
                                Err(e) => {
                                    return Err(error(("retained position completion", query, e)));
                                }
                            }
                        }
                        let read = completed.ok_or_else(|| {
                            error("source retirement did not settle within16 attempts")
                        })?;
                        let p = read
                            .position
                            .ok_or_else(|| error("missing retained position"))?;
                        let expected = match query {
                            PositionQuery::Earliest => 0,
                            PositionQuery::Timestamp(1001) => 2,
                            PositionQuery::Timestamp(_) => -1,
                            _ => boundary.c,
                        };
                        assert_eq!(p.offset, expected);
                        assert_eq!((read.l, read.c), (boundary.l, boundary.c));
                        drop(read);
                        handle.flush().map_err(error)?.await.map_err(error)?;
                    }
                    let cached = ctx.counts().budget(Count::CachedFiles).snapshot();
                    let descriptors = ctx.counts().budget(Count::FileDescriptors).snapshot();
                    let tasks = ctx.snapshot().tasks_high_water;
                    assert!(cached.high_water.items <= PINS);
                    assert!(descriptors.high_water.items <= PINS + 2);
                    assert!(
                        tasks <= startup_peak,
                        "checkpoint grew task peak beyond fixed prehistory setup"
                    );
                    assert!(ctx.snapshot().tasks <= settled_task_bound);
                    *output.lock().unwrap() = Some((
                        checkpoint,
                        ctx.disk().category_used(crate::disk::DiskClass::Log),
                        cached.high_water.items,
                        descriptors.high_water.items,
                        tasks,
                    ));
                    Ok(())
                };
                wait_test(launch_test(&ctx, work)?).await
            }
        },
    );
    let (checkpoint, log_charge, cached, descriptors, tasks) =
        measured.lock().unwrap().take().unwrap();
    let directory = fixture
        .0
        .join("topic-02020202020202020202020202020202-partition-0000000000");
    let mut log_bytes = 0;
    for generation in std::iter::once(1).chain(3..=ROLLS as u64 + 2) {
        let bytes =
            std::fs::read(directory.join(format!("segment-{generation:016x}.log"))).unwrap();
        let header = crate::codec::envelope::SegmentHeader::decode(&bytes[..160]).unwrap();
        assert_eq!(header.generation, generation);
        log_bytes += bytes.len() as u64;
    }
    assert_eq!(
        log_bytes, log_charge,
        "sole retained physical Log ledgers agree with every real file"
    );
    let script = r#"import sys,json,pathlib,hashlib,copy,struct
sys.path.insert(0,'tools');import storage_oracle as o;import checkpoint_oracle as c
p=pathlib.Path(sys.argv[1]);original=pathlib.Path('tools/codec-fixtures/vectors/java-none.batch').read_bytes()
e=next(e for e in json.load(open('tools/codec-fixtures/vectors/decoded-original.json')) if e['file']=='java-none.batch')
assert hashlib.sha256(original).hexdigest()==e['sha256'];refs=[]
for i in range(16):
 seq=2147483646 if i==0 else 3*i-2
 raw=bytearray(original);struct.pack_into('>i',raw,53,seq);struct.pack_into('>I',raw,17,o.crc32c(raw[21:]));decoded=copy.deepcopy(e['decoded']);decoded['base_sequence']=seq;decoded['last_sequence']=(seq+2)%(2**31)
 for j,r in enumerate(decoded['records']):r['sequence']=(seq+j)%(2**31)
 refs.append((bytes(raw),dict(source_sha256=hashlib.sha256(raw).hexdigest(),decoded_original=decoded)))
references=o.NativeReferences(refs);state=c.state_control((p/'partition.state').read_bytes())
assert (state['revision'],state['state']['active'],state['state']['high_water'])==(35,18,19)
journals=[(p/('segment-%016x.log'%g)).read_bytes() for g in [1]+list(range(3,19))]
c.verify_inventory_sources(state,journals,references)
raw=(p/'checkpoint-0000000000000013').read_bytes();cp=o.snapshot(raw)['checkpoint'];assert (cp['source'],cp['c'],cp['sequence'])==(17,48,17)
c.verify_source_chain(raw,journals,references)
print(json.dumps(dict(rows=17,sealed=16,checkpoint_source=17,c=48),sort_keys=True))"#;
    let oracle = std::process::Command::new("python3")
        .args(["-c", script])
        .arg(&directory)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    assert!(
        oracle.status.success(),
        "{}",
        String::from_utf8_lossy(&oracle.stderr)
    );
    eprintln!("{}", String::from_utf8_lossy(&oracle.stdout));

    assert!(ROLLS as u64 > PINS);
    eprintln!(
        "retained rows={ROLLS}, cached peak={cached}, descriptors peak={descriptors}, tasks peak={tasks}, log bytes={log_charge}, old checkpoint source={}",
        checkpoint.source.generation
    );
}
