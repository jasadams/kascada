#!/usr/bin/env python3
"""Bind successful current GNU build outputs to the immutable source snapshot."""
import hashlib,json,subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[4];HERE=Path(__file__).resolve().parent
rows=json.loads((HERE/'build-inventory.json').read_text())
assert rows and all(r['exit']==0 for r in rows),'required build/gate failure'
exe={}
for name in ('gnu-tests','gnu-broker'):
 for line in (HERE/(name+'.log')).read_text().splitlines():
  try:row=json.loads(line)
  except ValueError:continue
  if row.get('reason')!='compiler-artifact' or not row.get('executable'):continue
  target=row['target'];kind=target['kind'];path=row['executable']
  if kind==['lib'] and row['profile']['test']:exe['lib']=path
  elif kind==['test']:exe[target['name']]=path
  elif kind==['bin'] and target['name']=='kascada' and not row['profile']['test']:exe['broker']=path
assert all(k in exe for k in ('lib','broker','transport_contract','replies_contract','resource_contract','routing_contract')),exe
sources=json.loads((HERE/'source-at-build.json').read_text())
assert all(hashlib.sha256((ROOT/p).read_bytes()).hexdigest()==h for p,h in sources.items()),'source changed after build'
artifacts={p:hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in exe.values()}
jars=subprocess.check_output(['python3','tools/produce/prepare_java.py','--output','/tmp/kascada-java3.4'],cwd=ROOT,text=True).strip()
artifacts.update({p:hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in jars.split(':')})
receipt=dict(base=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),source_sha256=sources,artifacts=artifacts,executables=exe,build_inventory_sha256=hashlib.sha256((HERE/'build-inventory.json').read_bytes()).hexdigest(),scope='KAS73 approved source plus current parent validation fixtures; current GNU source-bound artifacts, no physical power-loss claim')
(HERE/'inputs.json').write_text(json.dumps(receipt,indent=2)+'\n')
print(json.dumps(exe,indent=2))
