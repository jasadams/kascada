//! Actual SIGKILL roll images; no resumed actor or power-loss claim.
use super::tests::{actor_native, launch_test, prepared, wait_test};
use super::*;
use crate::{
    io::publication::{FixturePublicationBoundary as Boundary, FixturePublicationGate as Gate},
    runtime::WorkerError,
    storage::{
        authority::qualification,
        creation::tests::{Fixture, check},
    },
};
use std::{
    io::{BufRead, Write},
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::Duration,
};
const WAIT: Duration = Duration::from_secs(20);
const ROOT: &str = "KASCADA_ROLL_CRASH_ROOT";
const STAGE: &str = "KASCADA_ROLL_CRASH_STAGE";
const CODEC: &str = "KASCADA_ROLL_CRASH_CODEC";
const READY: &str = "KASCADA_ROLL_CRASH_READY";
const CHILD: &str = "storage::append::roll_crash_tests::roll_crash_child_entrypoint";
const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn source(codec: usize) -> &'static [u8] {
    match codec {
        0 => include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch"),
        1 => include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch"),
        _ => panic!("bounded codec"),
    }
}
enum Report {
    BeforeRoll,
    Intent,
    Ready([[u8; 32]; 2]),
}
struct Release(Gate);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[test]
fn roll_crash_child_entrypoint() {
    let Some(path) = std::env::var_os(ROOT) else {
        return;
    };
    let path = PathBuf::from(path);
    let stage: usize = std::env::var(STAGE).unwrap().parse().unwrap();
    let codec: usize = std::env::var(CODEC).unwrap().parse().unwrap();
    assert!(stage < 3 && codec < 2);
    let baseline = Gate::new();
    let intent_gate = Gate::new();
    let header_gate = Gate::new();
    let (tx, rx) = mpsc::sync_channel::<Report>(2);
    let (host_baseline, host_intent) = (baseline.clone(), intent_gate.clone());
    let directory = path.join(DIRECTORY);
    // Host fixtures read only while the owner is held at the corresponding
    // barrier. No synchronous file reads or stdout on a shard executor.
    let notifier = std::thread::spawn(move || {
        assert!(matches!(rx.recv_timeout(WAIT).unwrap(), Report::BeforeRoll));
        let old = std::fs::read(directory.join("partition.state")).unwrap();
        assert!(old.len() <= 1024);
        host_baseline.release();
        assert!(matches!(rx.recv_timeout(WAIT).unwrap(), Report::Intent));
        assert!(host_intent.entered());
        let intent = std::fs::read(directory.join("partition.state")).unwrap();
        assert!(intent.len() <= 2048);
        assert!(!directory.join("segment-0000000000000003.log").exists());
        let hashes = if stage == 0 {
            [[0; 32]; 2]
        } else {
            host_intent.release();
            match rx.recv_timeout(WAIT).unwrap() {
                Report::Ready(h) => h,
                _ => panic!("final stage expected"),
            }
        };
        let hex = |b: &[u8]| b.iter().map(|v| format!("{v:02x}")).collect::<String>();
        let mut out = std::io::stdout().lock();
        writeln!(
            out,
            "{READY}:{stage}:{codec}:{}:{}:{}:{}",
            hex(&old),
            hex(&intent),
            hex(&hashes[0]),
            hex(&hashes[1])
        )
        .unwrap();
        out.flush().unwrap();
    });
    check(&path, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let (tx, baseline, intent_gate, header_gate) = (
            tx.clone(),
            baseline.clone(),
            intent_gate.clone(),
            header_gate.clone(),
        );
        async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let releases = (
                    Release(baseline.clone()),
                    Release(intent_gate.clone()),
                    Release(header_gate.clone()),
                );
                let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let handle = AppendHandle::start_roll_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    roll::PublicationFixture {
                        fault: None,
                        after_intent: Some(intent_gate.clone()),
                        pause: if stage == 1 {
                            Some((2, Boundary::FileSync, header_gate.clone()))
                        } else {
                            None
                        },
                    },
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                let proof = actor_native(&ctx, &handle, source(codec)).await?;
                let committed = handle
                    .submit(proof, binding, Instant::now() + Duration::from_secs(5))
                    .map_err(|(_, e)| error(e))?
                    .await
                    .map_err(|r| error(r.error))?;
                assert_eq!((committed.last_offset, committed.group_sequence), (2, 2));
                tx.try_send(Report::BeforeRoll).map_err(error)?;
                baseline.owner_wait().await.map_err(error)?;
                let boundary = handle.frontiers();
                let mut ticket = Some(handle.roll([91; 16]).map_err(error)?);
                intent_gate.wait_entered().await;
                assert_eq!(handle.frontiers(), boundary);
                use std::future::Future;
                assert!(
                    std::pin::Pin::new(ticket.as_mut().unwrap())
                        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                        .is_pending()
                );
                tx.try_send(Report::Intent).map_err(error)?;
                if stage == 1 {
                    header_gate.wait_entered().await;
                    assert!(
                        std::pin::Pin::new(ticket.as_mut().unwrap())
                            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                            .is_pending()
                    );
                    assert_eq!(handle.frontiers(), boundary);
                    tx.try_send(Report::Ready([[0; 32]; 2])).map_err(error)?;
                } else if stage == 2 {
                    let result = ticket.take().unwrap().await.map_err(error)?;
                    assert_eq!(
                        (
                            result.old_generation,
                            result.generation,
                            result.state_revision,
                            result.c
                        ),
                        (1, 3, 3, 3)
                    );
                    assert_eq!(handle.frontiers(), boundary);
                    tx.try_send(Report::Ready([result.header_sha256, result.state_sha256]))
                        .map_err(error)?;
                }
                std::future::pending::<()>().await;
                drop((releases, handle, io, root, ticket));
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
    notifier.join().unwrap();
    panic!("parent did not kill held roll child");
}
struct KillChild(Child);
impl Drop for KillChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn actual_sigkill_after_roll_intent_header_and_observed_final_receipt() {
    for codec in 0..2 {
        for stage in 0..3 {
            let fixture = Fixture::new();
            let mut child = KillChild(
                Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", CHILD, "--nocapture", "--test-threads=1"])
                    .env(ROOT, &fixture.0)
                    .env(STAGE, stage.to_string())
                    .env(CODEC, codec.to_string())
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::inherit())
                    .spawn()
                    .unwrap(),
            );
            let stdout = child.0.stdout.take().unwrap();
            let (tx, rx) = mpsc::sync_channel(1);
            let reader = std::thread::spawn(move || {
                for line in std::io::BufReader::new(stdout).lines().take(64) {
                    let line = line.unwrap();
                    if let Some(start) = line.find(READY) {
                        tx.try_send(line[start..].to_owned()).unwrap();
                        return;
                    }
                }
            });
            let ready = rx
                .recv_timeout(WAIT)
                .expect("child exact roll barrier missing");
            child.0.kill().unwrap();
            assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
            reader.join().unwrap();
            let parts: Vec<_> = ready.split(':').collect();
            assert_eq!(parts.len(), 7);
            assert_eq!(parts[1], stage.to_string());
            assert_eq!(parts[2], codec.to_string());
            let unhex = |s: &str| {
                assert!(s.len() <= 4096 && s.len().is_multiple_of(2));
                s.as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>()
            };
            let old = unhex(parts[3]);
            let intent = unhex(parts[4]);
            let images = fixture.0.parent().unwrap().join(format!(
                "roll-images-{}-{stage}-{codec}",
                std::process::id()
            ));
            std::fs::create_dir_all(&images).unwrap();
            std::fs::write(images.join("old-state"), old).unwrap();
            std::fs::write(images.join("intent-state"), intent).unwrap();
            let name = if codec == 0 { "java-none" } else { "java-lz4" };
            let script = r#"import sys,pathlib,json,hashlib
sys.path.insert(0,'tools');import storage_oracle as o;import checkpoint_oracle as c;import roll_oracle as r
p=pathlib.Path(sys.argv[1]);images=pathlib.Path(sys.argv[2]);stage=int(sys.argv[3]);name=sys.argv[4];h_ack,s_ack=sys.argv[5:7]
old_raw=(images/'old-state').read_bytes();intent_raw=(images/'intent-state').read_bytes();state_raw=(p/'partition.state').read_bytes();cp=(p/'checkpoint-0000000000000002').read_bytes();journal=(p/'segment-0000000000000001.log').read_bytes()
old=c.state_control(old_raw);intent=c.state_control(intent_raw);state=c.state_control(state_raw)
original=pathlib.Path('tools/codec-fixtures/vectors/'+name+'.batch').read_bytes();e=next(e for e in json.load(open('tools/codec-fixtures/vectors/decoded-original.json')) if e['file']==name+'.batch');assert hashlib.sha256(original).hexdigest()==e['sha256']
refs=o.NativeReferences([(original,dict(source_sha256=e['sha256'],decoded_original=e['decoded']))]);replay=o.native_stream(journal,refs);assert (replay['c'],replay['groups'][-1]['sequence'],replay['groups'][-1]['end'])==(3,2,len(journal)) and replay['truncate_to'] is None
assert old['revision']==1 and old['state']['high_water']==2 and old['state']['active']==1
assert intent['revision']==2 and intent['state']['high_water']==3 and intent['state']['active']==0
sealed=dict(old['state']['inventory'][0],status=3,terminal_c=3,end=len(journal),sequence=2);successor=dict(generation=3,base=3,status=1,terminal_c=-1,end=0,sequence=0);pending=dict(operation='5b'*16,old_generation=1,new_generation=3,successor_base=3,predecessor_c=3)
assert intent['state']==dict(old['state'],high_water=3,active=0,inventory=[sealed,successor],pending_roll=pending)
for view in [old,intent,state]:r.checkpoint_reference(view,cp)
c.verify_source_chain(cp,[journal],refs)
header=p/'segment-0000000000000003.log';assert header.exists()==(stage!=0)
expected=dict(evidence_kind='expectation-only',scope='qualification-segment-roll',identities=old['identities'],partition=old['partition'],config_revision=1,lifecycle_operation='05'*16,old_state_revision=1,generation=3,old_generation=1,old_epoch=7,terminal_epoch=7,target_epoch=7,c=3,group_sequence=2,seal_end=len(journal),roll_operation='5b'*16)
if stage<2:
 assert state_raw==intent_raw and h_ack==s_ack=='00'*32
 if stage==1:r.preparing_header(intent_raw,header.read_bytes(),expected)
else:
 result=r.roll_publication_sources(old_raw,intent_raw,header.read_bytes(),state_raw,cp,[journal],refs,expected)
 assert hashlib.sha256(header.read_bytes()).hexdigest()==h_ack and hashlib.sha256(state_raw).hexdigest()==s_ack
assert state['revision']==(2 if stage<2 else 3)
print(json.dumps(dict(stage=stage,state=state,old_state=old,intent=intent,source=replay,successor_present=header.exists(),observed_receipt=(stage==2)),sort_keys=True))"#;
            let output = Command::new("python3")
                .args(["-c", script])
                .arg(fixture.0.join(DIRECTORY))
                .arg(&images)
                .arg(stage.to_string())
                .arg(name)
                .arg(parts[5])
                .arg(parts[6])
                .current_dir(env!("CARGO_MANIFEST_DIR"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "stage{stage}/{name}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            if let Some(export) = std::env::var_os("KASCADA_ROLL_CRASH_EVIDENCE_DIR") {
                let export = PathBuf::from(export);
                std::fs::create_dir_all(&export).unwrap();
                let prefix = format!("{name}-stage{stage}");
                std::fs::write(export.join(format!("{prefix}.oracle.json")), &output.stdout)
                    .unwrap();
                for p in [images.join("old-state"), images.join("intent-state")] {
                    std::fs::copy(
                        &p,
                        export.join(format!(
                            "{prefix}-{}",
                            p.file_name().unwrap().to_string_lossy()
                        )),
                    )
                    .unwrap();
                }
                for entry in std::fs::read_dir(fixture.0.join(DIRECTORY)).unwrap() {
                    let p = entry.unwrap().path();
                    if p.is_file() {
                        std::fs::copy(
                            &p,
                            export.join(format!(
                                "{prefix}-{}",
                                p.file_name().unwrap().to_string_lossy()
                            )),
                        )
                        .unwrap();
                    }
                }
            }
            std::fs::remove_dir_all(images).unwrap();
        }
    }
}
