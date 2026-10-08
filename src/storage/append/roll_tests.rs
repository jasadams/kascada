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
