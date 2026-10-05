//! Real roll syscall-prefix/error qualification; not restart or power-loss proof.
use super::tests::{actor_native, launch_test, prepared, wait_test};
use super::*;
use crate::{
    io::publication::FixturePublicationFault as Fault,
    runtime::WorkerError,
    storage::{
        authority::qualification,
        creation::tests::{Fixture, check},
    },
};
use std::time::Duration;

fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
const DIRECTORY: &str = "topic-02020202020202020202020202020202-partition-0000000000";

#[test]
fn actual_roll_each_attempted_stage_error_fences_without_committed_data_loss() {
    for (name, source) in [
        (
            "java-none",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-none.batch").as_slice(),
        ),
        (
            "java-lz4",
            include_bytes!("../../../tools/codec-fixtures/vectors/java-lz4.batch").as_slice(),
        ),
    ] {
        for stage in 0..3 {
            for fault in [
                Fault::Write,
                Fault::FileSync,
                Fault::Rename,
                Fault::DirectorySync,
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
                                qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
                            let partition = prepared(&ctx, &io, &root, owner, intent).await?;
                            let binding = partition.owner().binding().clone();
                            let handle = AppendHandle::start_roll_fixture(
                                partition,
                                io,
                                Some(known),
                                roll::PublicationFixture {
                                    fault: Some((stage, fault)),
                                    pause: None,
                                    after_intent: None,
                                },
                            )
                            .await
                            .map_err(error)?;
                            handle.ready().await.map_err(error)?;
                            let proof = actor_native(&ctx, &handle, source).await?;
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
                            // Each selected failure follows actual exclusive temporary
                            // creation: attempted artifact custody cannot be retried as
                            // an unchanged resource preflight refusal.
                            let result = handle.roll([91; 16]).map_err(error)?.await;
                            assert!(
                                matches!(result, Err(AppendError::Offline)),
                                "{stage}:{fault:?}: {result:?}"
                            );
                            assert_eq!(handle.frontiers(), boundary);
                            assert!(matches!(handle.roll([92; 16]), Err(AppendError::Offline)));
                            Ok(())
                        };
                        wait_test(launch_test(&ctx, work)?).await
                    },
                );
                let script = r#"import sys,json,pathlib,hashlib
sys.path.insert(0,'tools');import storage_oracle as o;import checkpoint_oracle as c;import roll_oracle as r
p=pathlib.Path(sys.argv[1]);name=sys.argv[2];stage=int(sys.argv[3]);fault=sys.argv[4]
original=pathlib.Path('tools/codec-fixtures/vectors/'+name+'.batch').read_bytes()
e=next(e for e in json.load(open('tools/codec-fixtures/vectors/decoded-original.json')) if e['file']==name+'.batch')
assert hashlib.sha256(original).hexdigest()==e['sha256']
refs=o.NativeReferences([(original,dict(source_sha256=e['sha256'],decoded_original=e['decoded']))])
journal=(p/'segment-0000000000000001.log').read_bytes();replay=o.native_stream(journal,refs)
assert replay['c']==3 and replay['groups'][-1]['sequence']==2 and replay['groups'][-1]['end']==len(journal) and replay['truncate_to'] is None
state=c.state_control((p/'partition.state').read_bytes());cp=(p/'checkpoint-0000000000000002').read_bytes()
r.checkpoint_reference(state,cp);c.verify_source_chain(cp,[journal],refs)
rev=1 if stage==0 and fault!='DirectorySync' else (3 if stage==2 and fault=='DirectorySync' else 2)
assert state['revision']==rev and state['state']['high_water']==(2 if rev==1 else 3)
assert state['state']['active']==({1:1,2:0,3:3}[rev])
if rev==2:
 pending=state['state']['pending_roll'];assert pending==dict(operation='5b'*16,old_generation=1,new_generation=3,successor_base=3,predecessor_c=3)
 sealed=state['state']['inventory'][0];assert (sealed['status'],sealed['terminal_c'],sealed['sequence'],sealed['end'])==(3,3,2,len(journal))
else: assert 'pending_roll' not in state['state']
header=p/'segment-0000000000000003.log';present=stage==2 or (stage==1 and fault=='DirectorySync');assert header.exists()==present
if present:
 raw=header.read_bytes();assert len(raw)==160;h=o.segment(raw);assert (h['generation'],h['base'],h['predecessor'],h['predecessor_c'],h['epoch'])==(3,3,1,3,7)
print(json.dumps(dict(stage=stage,fault=fault,state=state,source=replay,successor_present=present),sort_keys=True))"#;
                let output = std::process::Command::new("python3")
                    .args(["-c", script])
                    .arg(fixture.0.join(DIRECTORY))
                    .arg(name)
                    .arg(stage.to_string())
                    .arg(format!("{fault:?}"))
                    .current_dir(env!("CARGO_MANIFEST_DIR"))
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{stage}:{fault:?}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                if let Some(export) = std::env::var_os("KASCADA_ROLL_FAULT_EVIDENCE_DIR") {
                    let export = std::path::PathBuf::from(export);
                    std::fs::create_dir_all(&export).unwrap();
                    std::fs::write(
                        export.join(format!("{name}-stage{stage}-{fault:?}.json")),
                        output.stdout,
                    )
                    .unwrap();
                }
            }
        }
    }
}
