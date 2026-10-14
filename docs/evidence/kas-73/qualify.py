#!/usr/bin/env python3
"""Finite foreground correction inventory; never upgrade refused/blocked checks."""
from pathlib import Path
import argparse,hashlib,json,os,subprocess,time
ROOT=Path(__file__).resolve().parents[3]
OUT=Path(__file__).resolve().parent
parser=argparse.ArgumentParser()
parser.add_argument('--reuse-iteration3',action='store_true')
args=parser.parse_args()
if args.reuse_iteration3:
 OUT=OUT/'rerun-iteration3'
 OUT.mkdir(exist_ok=False)
os.chdir(ROOT)
env=os.environ.copy();env['CARGO_TARGET_DIR']=str(ROOT/'target')
env['KASCADA_KAFKA_CLIENT_CLASSPATH']=subprocess.check_output(['python3','tools/produce/prepare_java.py','--output','/tmp/kascada-java3.4'],text=True).strip()
rows=[]
run_id=str(time.time_ns())
def execute(name,argv):
 start=time.monotonic()
 with (OUT/(name+'.log')).open('w') as log:result=subprocess.run(argv,env=env,stdout=log,stderr=subprocess.STDOUT)
 row=dict(name=name,argv=argv,exit=result.returncode,seconds=round(time.monotonic()-start,3),log=str((OUT/(name+'.log')).relative_to(ROOT)))
 rows.append(row);(OUT/'inventory.json').write_text(json.dumps(rows,indent=2)+'\n');print(name,result.returncode,flush=True)
 return result.returncode
if not args.reuse_iteration3:
 execute('fmt', ['scripts/dev-build','cargo','fmt','--all','--','--check'])
 execute('check',['scripts/dev-build','cargo','check','--locked','--all-targets','-p','kascada'])
 execute('clippy',['scripts/preflight-clippy.sh','-p','kascada'])
 code=execute('test-build',['scripts/dev-build','cargo','test','--locked','--no-fail-fast','-p','kascada','--lib','--no-run'])
else:
 code=0
execute('tools',['python3','-m','unittest','discover','-s','tools/produce','-v'])
if code==0:
 artifact=ROOT/'target/debug/deps/kascada-07c43374dd3a3027'
 inputs=[*ROOT.glob('src/**/*.rs'),*ROOT.glob('tools/produce/*'),ROOT/'Cargo.toml',ROOT/'Cargo.lock']
 (OUT/'current-inputs.json').write_text(json.dumps(dict(base=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),artifact=str(artifact),artifact_sha256=hashlib.sha256(artifact.read_bytes()).hexdigest(),source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in inputs if p.is_file()}),indent=2)+'\n')
 if args.reuse_iteration3:
  receipt=json.loads((Path(__file__).resolve().parent/'iteration-3/current-inputs.json').read_text())
  assert hashlib.sha256(artifact.read_bytes()).hexdigest()==receipt['artifact_sha256']
  for name,digest in receipt['source_sha256'].items():
   assert hashlib.sha256((ROOT/name).read_bytes()).hexdigest()==digest,name
  (OUT/'reused-artifact.json').write_text(json.dumps(receipt,indent=2)+'\n')
 for backend in ['polling','native']:
  env['KASCADA_TEST_DRIVER']=backend
  for label,pattern in [('recovery','storage::recovery::'),('roll','roll'),('bootstrap','bootstrap::')]:
   if args.reuse_iteration3 and (backend=='native' or label=='bootstrap'):continue
   execute(backend+'-'+label,[str(artifact),pattern,'--nocapture','--test-threads=1'])
  execute(backend+'-java',['python3','tools/produce/qualify_faults.py','--test-binary',str(artifact),'--jars',env['KASCADA_KAFKA_CLIENT_CLASSPATH'],'--driver',backend,'--output','/tmp/kas73-current-'+run_id+'-'+backend])
else:
 rows.append(dict(name='selected-runtime-matrix',status='blocked',reason='No current artifact after test-build failure; stale baseline executable cannot substitute'))
 (OUT/'inventory.json').write_text(json.dumps(rows,indent=2)+'\n')
raise SystemExit(1 if any(row.get('exit',0) for row in rows) else 0)
