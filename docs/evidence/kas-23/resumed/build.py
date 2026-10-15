#!/usr/bin/env python3
"""Finite foreground gate/build inventory for this reviewed KAS-23 source."""
import hashlib,json,os,subprocess,time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[4]
OUT=Path(__file__).resolve().parent
ENV=os.environ.copy();ENV['CARGO_TARGET_DIR']=str(ROOT/'target')
ENV['KASCADA_KAFKA_CLIENT_CLASSPATH']=subprocess.check_output(['python3','tools/produce/prepare_java.py','--output','/tmp/kascada-java3.4'],cwd=ROOT,text=True).strip()
COMMANDS=[('fmt',['scripts/dev-build','cargo','fmt','--all','--','--check']),
 ('check',['scripts/dev-build','cargo','check','--locked','--all-targets','-p','kascada']),
 ('clippy',['scripts/preflight-clippy.sh','-p','kascada']),
 ('gnu-tests',['scripts/dev-build','cargo','test','--locked','-p','kascada','--all-targets','--no-run','--message-format=json']),
 ('gnu-broker',['scripts/dev-build','cargo','build','--locked','-p','kascada','--bin','kascada','--message-format=json'])]
sources=sorted({p for directory in ('src','tests','tools','scripts','vendor') for p in (ROOT/directory).rglob('*') if p.is_file() and '__pycache__' not in p.parts and '.git' not in p.parts} | {ROOT/'Cargo.toml',ROOT/'Cargo.lock',ROOT/'rust-toolchain.toml',ROOT/'docs/evidence/kas-3/seccomp-io-uring.json'} | set(OUT.glob('*.py')))
source_hashes={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sources}
(OUT/'source-at-build.json').write_text(json.dumps(source_hashes,indent=2)+'\n')
rows=[]
for name,command in COMMANDS:
 started=time.monotonic();log=OUT/(name+'.log')
 with log.open('w') as output: result=subprocess.run(command,cwd=ROOT,env=ENV,stdout=output,stderr=subprocess.STDOUT)
 rows.append(dict(name=name,command=command,exit=result.returncode,seconds=round(time.monotonic()-started,3),log=str(log.relative_to(ROOT)),sha256=hashlib.sha256(log.read_bytes()).hexdigest()))
 (OUT/'build-inventory.json').write_text(json.dumps(rows,indent=2)+'\n')
 print(name,result.returncode,flush=True)
assert all(hashlib.sha256((ROOT/p).read_bytes()).hexdigest()==h for p,h in source_hashes.items()),'source changed during build'
raise SystemExit(int(any(r['exit'] for r in rows)))
