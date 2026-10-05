//! Actual SIGKILL checkpoint images, without an engine restart/recovery claim.
use super::super::{
    AppendHandle,
    tests::{launch_test, prepared, wait_test},
};
use super::{
    PublicationFixture,
    tests::{LZ4, NONE, append, assert_checkpoint, field, i64le, u64le},
};
use crate::{
    io::publication::{FixturePublicationBoundary as Boundary, FixturePublicationGate as Gate},
    runtime::WorkerError,
    storage::{
        authority::qualification,
        creation::tests::{Fixture, check},
    },
};
use sha2::{Digest, Sha256};
use std::{
    io::{BufRead, Write},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::Duration,
};
const WAIT: Duration = Duration::from_secs(20);
const ROOT_ENV: &str = "KASCADA_CHECKPOINT_CRASH_ROOT";
const STAGE_ENV: &str = "KASCADA_CHECKPOINT_CRASH_STAGE";
const CODEC_ENV: &str = "KASCADA_CHECKPOINT_CRASH_CODEC";
const READY: &str = "KASCADA_CHECKPOINT_CRASH_PHYSICAL_STAGE";
const CHILD_TEST: &str =
    "storage::append::checkpoint::crash_tests::checkpoint_crash_child_entrypoint";
const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
fn source(codec: usize) -> &'static [u8] {
    match codec {
        0 => NONE,
        1 => LZ4,
        _ => panic!("bounded codec"),
    }
}
#[test]
fn checkpoint_crash_child_entrypoint() {
    let Some(path) = std::env::var_os(ROOT_ENV) else {
        return;
    };
    let stage: usize = std::env::var(STAGE_ENV).unwrap().parse().unwrap();
    let codec: usize = std::env::var(CODEC_ENV).unwrap().parse().unwrap();
    assert!(stage < 3 && codec < 2);
    let path = PathBuf::from(path);
    // Both control blocks and channel storage exist on the host before the
    // canonical pipeline. Clones below only retain these original controls.
    let gate = Gate::new();
    let host_gate = gate.clone();
    let (sender, receiver) = mpsc::sync_channel::<[[u8; 32]; 2]>(1);
    let notifier = std::thread::spawn(move || {
        let hashes = receiver
            .recv_timeout(WAIT)
            .expect("checkpoint stage not reached");
        let hex = |b: [u8; 32]| b.iter().map(|v| format!("{v:02x}")).collect::<String>();
        let mut out = std::io::stdout().lock();
        writeln!(
            out,
            "{READY}:{stage}:{codec}:{}:{}",
            hex(hashes[0]),
            hex(hashes[1])
        )
        .unwrap();
        out.flush().unwrap();
    });
    check(&path, 1, 7, 1, move |ctx, io, root, owner, intent| {
        let gate = host_gate.clone();
        let sender = sender.clone();
        async move {
            let task_ctx = ctx.clone();
            let work = async move {
                let ctx = task_ctx;
                let (_, known) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                let binding = partition.owner().binding().clone();
                let fixture = PublicationFixture {
                    fault: None,
                    pause: if stage == 1 {
                        Some((2, Boundary::FileSync, gate.clone()))
                    } else {
                        None
                    },
                    after_burn: if stage == 0 { Some(gate.clone()) } else { None },
                };
                let handle = AppendHandle::start_checkpoint_fixture(
                    partition,
                    io.clone(),
                    Some(known),
                    fixture,
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                for index in 0..5 {
                    append(&ctx, &handle, &binding, source(codec), index).await?;
                }
                assert_eq!(handle.frontiers().c, 15);
                let mut ticket = Some(handle.checkpoint([91; 16]).map_err(error)?);
                let mut receipt_hashes = [[0; 32]; 2];
                if stage < 2 {
                    gate.wait_entered().await;
                    use std::future::Future;
                    assert!(
                        std::pin::Pin::new(ticket.as_mut().unwrap())
                            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                            .is_pending()
                    );
                } else {
                    let receipt = ticket.take().unwrap().await.map_err(error)?;
                    receipt_hashes = [receipt.checkpoint_sha256, receipt.state_sha256];
                    assert_eq!(
                        (
                            receipt.generation,
                            receipt.state_revision,
                            receipt.checkpoint_revision,
                            receipt.c
                        ),
                        (3, 3, 2, 15)
                    );
                }
                // Nonblocking owner notification after the asserted physical
                // stage; stdout and all synchronous host IO stay off the shard.
                sender.try_send(receipt_hashes).map_err(error)?;
                std::future::pending::<()>().await;
                drop((gate, handle, io, root, ticket));
                Ok(())
            };
            wait_test(launch_test(&ctx, work)?).await
        }
    });
    notifier.join().unwrap();
    drop(gate);
    panic!("parent did not SIGKILL held checkpoint child");
}
struct KillChild(Child);
impl Drop for KillChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn snapshot(bytes: &[u8], magic: &[u8; 8]) {
    assert!(bytes.len() >= 112 && bytes.len() <= 65536);
    assert_eq!(&bytes[..8], magic);
    assert_eq!(u64le(&bytes[96..104]) as usize, bytes.len() - 112);
    assert_eq!(
        crc32c::crc32c(&bytes[..108]),
        u32::from_le_bytes(bytes[108..112].try_into().unwrap())
    );
    assert_eq!(
        crc32c::crc32c(&bytes[112..]),
        u32::from_le_bytes(bytes[104..108].try_into().unwrap())
    );
    assert_eq!(&bytes[16..32], &[1; 16]);
    assert_eq!(&bytes[32..48], &[2; 16]);
    assert_eq!(&bytes[48..64], &[3; 16]);
    assert_eq!(&bytes[64..80], &[4; 16]);
    assert_eq!(&bytes[80..88], &[0; 8]);
}
fn inspect_source(image: &[u8], original: &[u8]) {
    assert!(image.len() >= 160 && image.len() <= 1048576);
    assert_eq!(&image[..8], b"KASCLOG1");
    let mut offset = 160;
    let mut kinds = Vec::new();
    let mut batches = 0;
    while offset < image.len() {
        assert!(image.len() - offset >= 32);
        let h = &image[offset..offset + 32];
        assert_eq!(&h[..4], b"KFR1");
        let kind = u16::from_le_bytes(h[4..6].try_into().unwrap());
        let length = u64le(&h[8..16]) as usize;
        let end = offset.checked_add(32).unwrap().checked_add(length).unwrap();
        assert!(end <= image.len());
        let payload = &image[offset + 32..end];
        let crc = crc32c::crc32c_append(
            crc32c::crc32c_append(crc32c::crc32c(&h[..24]), &h[28..]),
            payload,
        );
        assert_eq!(crc, u32::from_le_bytes(h[24..28].try_into().unwrap()));
        if kind == 1 {
            assert_eq!(payload.len(), original.len());
            assert_eq!(&payload[61..], &original[61..]);
            assert_eq!(
                i64::from_be_bytes(payload[..8].try_into().unwrap()),
                batches * 3
            );
            assert_eq!(
                crc32c::crc32c(&payload[21..]),
                u32::from_be_bytes(payload[17..21].try_into().unwrap())
            );
            batches += 1;
        }
        kinds.push(kind);
        offset = end;
    }
    let mut expected = vec![2, 3];
    for _ in 0..5 {
        expected.extend([1, 2, 3]);
    }
    assert_eq!(kinds, expected);
    assert_eq!(batches, 5);
}
fn oracle(directory: &Path, stage: usize, codec: usize) -> Vec<u8> {
    // Derivative sequence/CRC mutations need their own pinned Java decode.
    // Python only compares framing/reducer/source projection; it never decodes
    // compressed Kafka records. Each Java subprocess has a finite host timeout.
    let script = r#"
import sys,json,hashlib,struct,subprocess
from pathlib import Path
sys.path.insert(0,'tools')
import storage_oracle as o
import checkpoint_oracle as c
root=Path(sys.argv[1]);stage=int(sys.argv[2]);codec=sys.argv[3]
state=(root/'partition.state').read_bytes();old=(root/'checkpoint-0000000000000002').read_bytes();journal=(root/'segment-0000000000000001.log').read_bytes()
s=c.state_control(state);oldview=o.snapshot(old)
assert s['state']['high_water']==3
assert s['state']['checkpoint_generation']==(2 if stage<2 else 3)
assert s['revision']==(2 if stage<2 else 3)
assert s['identities']==oldview['identities'] and s['partition']==oldview['partition']==0
assert c.state_control(state)['operation']=='05'*16
reference=json.loads(Path('tools/codec-fixtures/vectors/java-decoder-evidence.json').read_text())
original=Path('tools/codec-fixtures/vectors/java-'+codec+'.batch').read_bytes()
entries=[];derivatives=[];at=160;index=0
while at<len(journal):
 kind=struct.unpack_from('<H',journal,at+4)[0];length=struct.unpack_from('<Q',journal,at+8)[0];payload=journal[at+32:at+32+length];at+=32+length
 if kind!=1:continue
 client=bytearray(original);client[53:57]=payload[53:57];client[17:21]=struct.pack('>I',o.crc32c(client[21:]));client=bytes(client)
 assert client[61:]==original[61:] and payload[61:]==original[61:]
 path=root/('oracle-client-'+str(index)+'.batch');path.write_bytes(client)
 command=list(reference['command']);command[-1]=str(path)
 result=subprocess.run(command,capture_output=True,text=True,timeout=30,check=True)
 decoded=json.loads(result.stdout)
 entry={'source':path.name,'source_sha256':hashlib.sha256(client).hexdigest(),'decoded_original':decoded}
 entries.append((client,entry));derivatives.append(entry);index+=1
assert index==5
refs=o.NativeReferences(entries)
replay=o.native_stream(journal,refs);assert replay['c']==15 and replay['truncate_to'] is None and len(replay['groups'])==6
old_source=c.verify_source(old,journal,refs)
cp_path=root/'checkpoint-0000000000000003'
if stage==0:assert not cp_path.exists();captured=None
else:
 cp=cp_path.read_bytes();captured=c.verify_source(cp,journal,refs);assert captured['c']==15 and captured['sequence']==6
 if stage==2:assert s['state']['checkpoint_sha256']==hashlib.sha256(cp).hexdigest()
 else:assert s['state']['checkpoint_sha256']==hashlib.sha256(old).hexdigest()
print(json.dumps({'stage':stage,'state':s,'old_checkpoint':oldview,'old_source':old_source,'candidate_source':captured,'journal':replay,'java_derivatives':derivatives,'scope':'actual process SIGKILL images; no engine restart/recovery or power-loss claim'},sort_keys=True))
"#;
    let output = Command::new("python3")
        .args(["-c", script])
        .arg(directory)
        .arg(stage.to_string())
        .arg(if codec == 0 { "none" } else { "lz4" })
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}
#[test]
fn actual_sigkill_after_burn_after_checkpoint_and_after_acknowledged_final_reference() {
    for codec in 0..2 {
        for stage in 0..3 {
            let fixture = Fixture::new();
            let mut child = KillChild(
                Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
                    .env(ROOT_ENV, &fixture.0)
                    .env(STAGE_ENV, stage.to_string())
                    .env(CODEC_ENV, codec.to_string())
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::inherit())
                    .spawn()
                    .unwrap(),
            );
            let stdout = child.0.stdout.take().unwrap();
            let (sender, receiver) = mpsc::sync_channel(1);
            let reader = std::thread::spawn(move || {
                for line in std::io::BufReader::new(stdout).lines().take(64) {
                    let line = line.unwrap();
                    if line.contains(READY) {
                        sender.try_send(line).unwrap();
                        return;
                    }
                }
            });
            let ready = receiver
                .recv_timeout(WAIT)
                .expect("child physical checkpoint stage missing");
            assert!(ready.contains(&format!("{READY}:{stage}:{codec}")));
            child.0.kill().unwrap();
            assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
            reader.join().unwrap();
            let dir = fixture.0.join(DIRECTORY);
            let state = std::fs::read(dir.join("partition.state")).unwrap();
            let old = std::fs::read(dir.join("checkpoint-0000000000000002")).unwrap();
            let journal = std::fs::read(dir.join("segment-0000000000000001.log")).unwrap();
            snapshot(&state, b"KASCSTA1");
            snapshot(&old, b"KASCCKP1");
            inspect_source(&journal, source(codec));
            assert_eq!(state.len(), 340);
            assert_eq!(old.len(), 224);
            assert_eq!(u64le(&state[88..96]), if stage < 2 { 2 } else { 3 });
            let p = &state[112..];
            assert_eq!(u64le(field(p, 1)), 3);
            assert_eq!(u64le(field(p, 3)), 1);
            assert_eq!(field(p, 6), &[5; 16]);
            assert_eq!(u64le(field(p, 7)), 1);
            let reference = field(p, 5);
            assert_eq!(u64le(&reference[..8]), if stage < 2 { 2 } else { 3 });
            let candidate = dir.join("checkpoint-0000000000000003");
            let cp = if stage == 0 {
                assert!(!candidate.exists());
                None
            } else {
                let cp = std::fs::read(candidate).unwrap();
                snapshot(&cp, b"KASCCKP1");
                assert_checkpoint(&cp, source(codec), 3, 5);
                Some(cp)
            };
            let fields: Vec<_> = ready[ready.find(READY).unwrap()..].split(':').collect();
            assert_eq!(fields.len(), 5);
            let hex = |s: &str| {
                assert_eq!(s.len(), 64);
                let b = s.as_bytes();
                b.as_chunks::<2>()
                    .0
                    .iter()
                    .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>()
            };
            let receipt_cp = hex(fields[3]);
            let receipt_state = hex(fields[4]);
            if stage < 2 {
                assert_eq!(receipt_cp, [0; 32]);
                assert_eq!(receipt_state, [0; 32]);
            } else {
                assert_eq!(receipt_cp, Sha256::digest(cp.as_ref().unwrap()).as_slice());
                assert_eq!(receipt_state, Sha256::digest(&state).as_slice());
            }
            let referenced = if stage < 2 {
                &old
            } else {
                cp.as_ref().unwrap()
            };
            let hash: [u8; 32] = Sha256::digest(referenced).into();
            assert_eq!(&reference[32..], &hash);
            assert_eq!(i64le(&reference[8..16]), if stage < 2 { 0 } else { 15 });
            assert_eq!(u64le(&reference[16..24]), if stage < 2 { 0 } else { 6 });
            assert_eq!(
                u64le(&reference[24..32]),
                if stage < 2 { 160 } else { journal.len() as u64 }
            );
            let oracle = if std::env::var_os("KASCADA_CHECKPOINT_CRASH_ORACLE").as_deref()
                == Some(std::ffi::OsStr::new("1"))
            {
                Some(oracle(&dir, stage, codec))
            } else {
                None
            };
            if let Some(export) = std::env::var_os("KASCADA_CHECKPOINT_CRASH_EVIDENCE_DIR") {
                let export = PathBuf::from(export);
                std::fs::create_dir_all(&export).unwrap();
                let stem = format!(
                    "java-{}-{}",
                    if codec == 0 { "none" } else { "lz4" },
                    ["burn-only", "checkpoint-unreferenced", "acknowledged"][stage]
                );
                for (suffix, bytes) in [
                    ("partition.state", state.as_slice()),
                    ("old-checkpoint", old.as_slice()),
                    ("segment.log", journal.as_slice()),
                ] {
                    std::fs::write(export.join(format!("{stem}.{suffix}")), bytes).unwrap();
                }
                if let Some(cp) = cp {
                    std::fs::write(export.join(format!("{stem}.checkpoint-3")), cp).unwrap();
                }
                if let Some(json) = oracle {
                    std::fs::write(export.join(format!("{stem}.oracle.json")), json).unwrap();
                }
            }
        }
    }
}
