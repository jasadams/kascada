//! Automatic roll qualification through real actor admission and physical files.
use super::tests::{actor_native, launch_test, prepared, wait_test};
use super::*;
use crate::{
    config::BrokerConfig,
    runtime::WorkerError,
    storage::{
        authority::qualification as authority,
        creation::tests::{Fixture, check_with_config},
    },
};
use std::time::Duration;

fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
fn qualify(name: &str, content: bool, size: bool) {
    let fixture = Fixture::new();
    let mut config = BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    config.topic.segment_bytes = if size { 1 } else { 16 * 1024 * 1024 };
    config.topic.segment_ms = if size { 3600000 } else { 30 };
    check_with_config(
        &fixture.0,
        1,
        7,
        1,
        config,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) = authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_known(partition, io, known)
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                // A real standalone EpochStart seal exceeds the tiny size threshold.
                // It must not create content age or produce a successor on its own.
                let empty = handle.frontiers();
                compio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(handle.frontiers(), empty);
                if content {
                    let bytes =
                        include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                    let proof = actor_native(&ctx, &handle, bytes).await?;
                    let committed = handle
                        .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                        .map_err(|(_, e)| error(e))?
                        .await
                        .map_err(|r| error(r.error))?;
                    assert_eq!(
                        (
                            committed.base_offset,
                            committed.last_offset,
                            committed.group_sequence
                        ),
                        (0, 2, 2)
                    );
                    let boundary = handle.frontiers();
                    assert_eq!(
                        (
                            boundary.a,
                            boundary.d,
                            boundary.c,
                            boundary.source_generation
                        ),
                        (3, 3, 3, 1)
                    );
                    // No external work wakes the actor here: age expiry must autonomously
                    // roll once, and the header-only successor must remain dormant.
                    compio::time::sleep(Duration::from_millis(250)).await;
                    assert_eq!(handle.frontiers(), boundary);
                }
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
    // Host-side independent decoder sees the actual durable state and both files.
    let script = r#"import sys,json,pathlib,hashlib
sys.path.insert(0,'tools');import storage_oracle as o
p=pathlib.Path(sys.argv[1]);content=int(sys.argv[2]);raw=(p/'partition.state').read_bytes()
s=o.partition_state_payload(raw[112:]);o.require(o.crc32c(raw[:108])==o.number(raw,108,'I'),'state header CRC');o.require(o.crc32c(raw[112:])==o.number(raw,104,'I'),'state payload CRC')
assert s['checkpoint_generation']==2 and s['checkpoint_c']==0 and s['checkpoint_sequence']==0 and s['checkpoint_position']==160
assert 'pending_roll' not in s and s['l']==0
f=o.fields(raw[112:],range(1,9));assert f[6]==bytes([5])*16 and o.number(f[7],0,'Q')==1
logs=sorted(p.glob('segment-*.log'))
if content:
 assert s['active']==s['high_water']==3 and o.number(raw,88,'Q')==3 and len(logs)==2, (s, [str(x) for x in logs])
 old,new=s['inventory'];assert old['generation']==1 and old['status']==3 and old['terminal_c']==3 and old['sequence']==2 and old['end']==logs[0].stat().st_size
 assert new==dict(generation=3,base=3,status=2,terminal_c=-1,end=0,sequence=0)
 h=o.segment(logs[1].read_bytes());oldh=o.segment(logs[0].read_bytes()[:160]);assert h['identities']==oldh['identities']==[(bytes([i])*16).hex() for i in range(1,5)] and h['partition']==oldh['partition']==0 and h['epoch']==oldh['epoch']==7
 assert h['generation']==3 and h['base']==3 and h['predecessor']==1 and h['predecessor_c']==3
else:
 assert s['active']==1 and s['high_water']==2 and o.number(raw,88,'Q')==1 and len(logs)==1 and len(s['inventory'])==1
assert hashlib.sha256((p/'checkpoint-0000000000000002').read_bytes()).hexdigest()==s['checkpoint_sha256']
print(json.dumps(s,sort_keys=True))"#;
    let output = std::process::Command::new("python3")
        .args(["-c", script])
        .arg(fixture.0.join(DIRECTORY))
        .arg(if content { "1" } else { "0" })
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    if let Some(export) = std::env::var_os("KASCADA_ROLL_EVIDENCE_DIR") {
        let export = std::path::PathBuf::from(export);
        std::fs::create_dir_all(&export).unwrap();
        std::fs::write(export.join(format!("{name}.oracle.json")), &output.stdout).unwrap();
        std::fs::write(export.join(format!("{name}.oracle.stderr")), &output.stderr).unwrap();
        for entry in std::fs::read_dir(fixture.0.join(DIRECTORY)).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                std::fs::copy(
                    &path,
                    export.join(format!(
                        "{name}-{}",
                        path.file_name().unwrap().to_string_lossy()
                    )),
                )
                .unwrap();
            }
        }
    }
    assert!(
        output.status.success(),
        "{name}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
#[test]
fn actual_roll_size_committed_content_then_idle_successor() {
    qualify("size", true, true);
}
#[test]
fn actual_roll_age_committed_content_then_idle_successor() {
    qualify("age", true, false);
}
#[test]
fn actual_roll_epoch_only_dormant_size() {
    qualify("epoch-size", false, true);
}
#[test]
fn actual_roll_epoch_only_dormant_age() {
    qualify("epoch-age", false, false);
}

#[test]
fn actual_automatic_roll_closed_source_pressure_parks_then_external_work_resumes() {
    use crate::{
        buffer::OwnedBuffer,
        resources::{Capacity, Count, Pool},
    };
    let fixture = Fixture::new();
    let mut config = BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    config.topic.segment_bytes = 1;
    check_with_config(
        &fixture.0,
        1,
        7,
        1,
        config,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) = authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_known(partition, io, known)
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                let proof = actor_native(&ctx, &handle, bytes).await?;
                handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                compio::time::sleep(Duration::from_millis(150)).await;
                handle.flush().map_err(error)?.await.map_err(error)?;
                let cached = ctx.counts().budget(Count::CachedFiles).snapshot().current;
                let gate = crate::io::publication::FixturePublicationGate::new();
                struct Release(crate::io::publication::FixturePublicationGate);
                impl Drop for Release {
                    fn drop(&mut self) {
                        self.0.release();
                    }
                }
                let _release = Release(gate.clone());
                handle.pause_source(driver::SourceBoundary::AutomaticOpen, gate.clone());
                let mut input =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                        .map_err(error)?;
                input.as_mut_slice().copy_from_slice(bytes);
                input.as_mut_slice()[53..57].copy_from_slice(&1i32.to_be_bytes());
                let crc = crc32c::crc32c(&input.as_slice()[21..]);
                input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                let proof = super::tests::actor_native_input(&ctx, &handle, input).await?;
                let committed = handle
                    .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                assert_eq!((committed.base_offset, committed.last_offset), (3, 5));
                let boundary = handle.frontiers();
                gate.wait_entered().await;
                let pool = ctx.memory().pool(Pool::Checkpoint);
                let snapshot = pool.snapshot();
                let pressure = pool
                    .try_reserve(Capacity::new(
                        snapshot.limit.bytes - snapshot.current.bytes,
                        snapshot.limit.items - snapshot.current.items,
                    ))
                    .map_err(error)?;
                gate.release();
                compio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(handle.frontiers(), boundary);
                assert_eq!(
                    ctx.counts().budget(Count::CachedFiles).snapshot().current,
                    cached
                );
                handle.flush().map_err(error)?.await.map_err(error)?;
                drop(pressure);
                // Existing bounded retry gate wakes only after real external work.
                handle.flush().map_err(error)?.await.map_err(error)?;
                compio::time::sleep(Duration::from_millis(150)).await;
                assert_eq!(handle.frontiers(), boundary);
                let read = handle.readback(0).map_err(error)?.await.map_err(error)?;
                assert_eq!(&read.native().unwrap()[61..], &bytes[61..]);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
    let directory = fixture.0.join(DIRECTORY);
    let logs = std::fs::read_dir(directory)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .filter(|n| n.to_str().unwrap().starts_with("segment-"))
        .count();
    assert_eq!(
        logs, 3,
        "second automatic roll resumed after source admission returned"
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IdleRefundCase {
    Immediate,
    Sustained,
    StopHeld,
}

#[test]
fn actual_automatic_roll_closed_source_pressure_refund_resumes_while_idle() {
    qualify_idle_refund(IdleRefundCase::Immediate);
}
#[test]
fn actual_automatic_roll_sustained_capacity_retry_is_bounded_then_refund_progresses() {
    qualify_idle_refund(IdleRefundCase::Sustained);
}
#[test]
fn actual_automatic_roll_stop_while_capacity_held_disarms_retry_before_refund() {
    qualify_idle_refund(IdleRefundCase::StopHeld);
}
fn qualify_idle_refund(case: IdleRefundCase) {
    use crate::{
        buffer::OwnedBuffer,
        resources::{Capacity, Count, Pool},
    };
    let fixture = Fixture::new();
    let mut config = BrokerConfig {
        shards: 2,
        ..Default::default()
    };
    config.topic.segment_bytes = 1;
    check_with_config(
        &fixture.0,
        1,
        7,
        1,
        config,
        move |ctx, io, root, owner, intent| async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) = authority::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_known(partition, io, known)
                    .await
                    .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let bytes = include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch");
                let proof = actor_native(&ctx, &handle, bytes).await?;
                handle
                    .submit(
                        proof,
                        binding.clone(),
                        Instant::now() + Duration::from_secs(5),
                    )
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                let deadline = Instant::now() + Duration::from_secs(2);
                let first = loop {
                    if let Some(first) = handle.fixture_committed_roll()
                        && handle.fixture_retired_roll_generation() == first.generation
                    {
                        break first;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "first actual automatic publication and matching retirement"
                    );
                    compio::time::sleep(Duration::from_millis(1)).await;
                };
                assert_eq!(
                    (
                        first.old_generation,
                        first.generation,
                        first.c,
                        first.source.generation
                    ),
                    (1, 3, 3, 1)
                );
                handle.flush().map_err(error)?.await.map_err(error)?;
                let cached = ctx.counts().budget(Count::CachedFiles).snapshot().current;
                let gate = crate::io::publication::FixturePublicationGate::new();
                struct Release(crate::io::publication::FixturePublicationGate);
                impl Drop for Release {
                    fn drop(&mut self) {
                        self.0.release();
                    }
                }
                let _release = Release(gate.clone());
                handle.pause_source(driver::SourceBoundary::AutomaticOpen, gate.clone());
                let mut input =
                    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
                        .map_err(error)?;
                input.as_mut_slice().copy_from_slice(bytes);
                input.as_mut_slice()[53..57].copy_from_slice(&1i32.to_be_bytes());
                let crc = crc32c::crc32c(&input.as_slice()[21..]);
                input.as_mut_slice()[17..21].copy_from_slice(&crc.to_be_bytes());
                let proof = super::tests::actor_native_input(&ctx, &handle, input).await?;
                let committed = handle
                    .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                assert_eq!((committed.base_offset, committed.last_offset), (3, 5));
                let boundary = handle.frontiers();
                assert_eq!(
                    boundary.source_generation, 3,
                    "second group uses actual successor"
                );
                let deadline = Instant::now() + Duration::from_secs(2);
                while !gate.entered() {
                    assert!(Instant::now() < deadline, "second AutomaticOpen reached");
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                let parked = crate::io::publication::FixturePublicationGate::new();
                let _parked_release = Release(parked.clone());
                handle.pause_source(
                    driver::SourceBoundary::AutomaticCapacityPark,
                    parked.clone(),
                );
                let pool = ctx.memory().pool(Pool::Checkpoint);
                let snapshot = pool.snapshot();
                let pressure = pool
                    .try_reserve(Capacity::new(
                        snapshot.limit.bytes - snapshot.current.bytes,
                        snapshot.limit.items - snapshot.current.items,
                    ))
                    .map_err(error)?;
                gate.release();
                let deadline = Instant::now() + Duration::from_secs(2);
                while !parked.entered() {
                    assert!(
                        Instant::now() < deadline,
                        "actual capacity-refusal park reached"
                    );
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(handle.frontiers(), boundary);
                assert_eq!(
                    ctx.counts().budget(Count::CachedFiles).snapshot().current,
                    cached
                );
                eprintln!(
                    "exact capacity refusal witnessed; first writer3, committed C6, CachedFiles unchanged"
                );
                assert_eq!(handle.fixture_capacity_refusals(), 1);
                parked.release();
                if case != IdleRefundCase::Immediate {
                    let held_since = Instant::now();
                    while handle.fixture_capacity_refusals() < 3 {
                        assert!(
                            held_since.elapsed() < Duration::from_secs(5),
                            "bounded retry must make timer progress while held"
                        );
                        assert!(
                            handle.fixture_capacity_refusals()
                                <= held_since.elapsed().as_secs() + 2,
                            "capacity retry must not spin"
                        );
                        assert_eq!(handle.frontiers(), boundary);
                        assert_eq!(handle.fixture_committed_roll(), Some(first));
                        assert_eq!(
                            ctx.counts().budget(Count::CachedFiles).snapshot().current,
                            cached
                        );
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                    assert!(
                        handle.fixture_capacity_refusals() <= held_since.elapsed().as_secs() + 2
                    );
                }
                if case == IdleRefundCase::StopHeld {
                    handle.fixture_stop();
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while !handle.fixture_retired() {
                        assert!(
                            Instant::now() < deadline,
                            "Stop must retire with pressure held"
                        );
                        compio::time::sleep(Duration::from_millis(1)).await;
                    }
                    assert_eq!(handle.fixture_committed_roll(), Some(first));
                    drop(pressure);
                    drop(handle);
                    return Ok(());
                }
                drop(pressure);
                // No actor API after refund: these are local read-only snapshots.
                let deadline = Instant::now() + Duration::from_secs(5);
                while !handle
                    .fixture_committed_roll()
                    .is_some_and(|roll| roll.generation > first.generation)
                    && Instant::now() < deadline
                {
                    assert_eq!(handle.frontiers(), boundary);
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                eprintln!(
                    "idle observation ended: {:?}",
                    handle.fixture_committed_roll()
                );
                // Stop has priority over RollDue and clears roll_due; it cannot
                // create the host-side successor required below.
                handle.fixture_stop();
                let deadline = Instant::now() + Duration::from_secs(2);
                while !handle.fixture_retired() {
                    assert!(
                        Instant::now() < deadline,
                        "actual actor retirement after idle observation"
                    );
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(handle.frontiers(), boundary);
                drop(handle);
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        },
    );
    let directory = fixture.0.join(DIRECTORY);
    let script = r#"import sys,json,pathlib,hashlib,copy,struct
sys.path.insert(0,'tools');import storage_oracle as o;import checkpoint_oracle as c
p=pathlib.Path(sys.argv[1]);expect_roll=sys.argv[2]=='true';original=pathlib.Path('tools/codec-fixtures/vectors/java-none.batch').read_bytes()
e=next(e for e in json.load(open('tools/codec-fixtures/vectors/decoded-original.json')) if e['file']=='java-none.batch')
assert hashlib.sha256(original).hexdigest()==e['sha256'];refs=[]
for seq in [2147483646,1]:
 raw=bytearray(original);struct.pack_into('>i',raw,53,seq);struct.pack_into('>I',raw,17,o.crc32c(raw[21:]));decoded=copy.deepcopy(e['decoded']);decoded['base_sequence']=seq;decoded['last_sequence']=(seq+2)%(2**31)
 for i,r in enumerate(decoded['records']):r['sequence']=(seq+i)%(2**31)
 refs.append((bytes(raw),dict(source_sha256=hashlib.sha256(raw).hexdigest(),decoded_original=decoded)))
references=o.NativeReferences(refs);state=c.state_control((p/'partition.state').read_bytes());s=state['state']
assert 'pending_roll' not in s and s['l']==0
if expect_roll:
 assert (state['revision'],s['active'],s['high_water'])==(5,4,4), ('idle refund did not publish third source',state)
 assert len(s['inventory'])==3
 assert [(x['generation'],x['base'],x['status'],x['terminal_c']) for x in s['inventory']]==[(1,0,3,3),(3,3,3,6),(4,6,2,-1)]
 generations=[1,3,4]
else:
 assert (state['revision'],s['active'],s['high_water'])==(3,3,3), ('Stop must not create a successor',state)
 assert [(x['generation'],x['base'],x['status'],x['terminal_c']) for x in s['inventory']]==[(1,0,3,3),(3,3,2,-1)]
 generations=[1,3]
assert sorted(x.name for x in p.glob('segment-*.log'))==['segment-%016x.log'%g for g in generations]
journals=[(p/('segment-%016x.log'%g)).read_bytes() for g in generations]
assert o.native_inventory_chain(journals,references)[-1]['c']==6
c.verify_inventory_sources(state,journals,references)
checkpoint=(p/'checkpoint-0000000000000002').read_bytes();cp=o.snapshot(checkpoint)['checkpoint']
assert (s['checkpoint_generation'],s['checkpoint_c'],s['checkpoint_sequence'],s['checkpoint_position'])==(2,0,0,160)
assert s['checkpoint_sha256']==hashlib.sha256(checkpoint).hexdigest() and (cp['source'],cp['c'],cp['sequence'])==(1,0,0)
c.verify_source_chain(checkpoint,journals,references)
print(json.dumps(dict(state=state,exact_native_records=6,checkpoint_anchor_unchanged=True),sort_keys=True))"#;
    let output = std::process::Command::new("python3")
        .args(["-c", script])
        .arg(&directory)
        .arg(if case == IdleRefundCase::StopHeld {
            "false"
        } else {
            "true"
        })
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    if let Some(export) = std::env::var_os("KASCADA_ROLL_EVIDENCE_DIR") {
        let export = std::path::PathBuf::from(export).join(match case {
            IdleRefundCase::Immediate => "immediate",
            IdleRefundCase::Sustained => "sustained",
            IdleRefundCase::StopHeld => "stop-held",
        });
        std::fs::create_dir_all(&export).unwrap();
        std::fs::write(export.join("idle-refund.oracle.stdout"), &output.stdout).unwrap();
        std::fs::write(export.join("idle-refund.oracle.stderr"), &output.stderr).unwrap();
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                std::fs::copy(&path, export.join(path.file_name().unwrap())).unwrap();
            }
        }
    }
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
