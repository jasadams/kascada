#!/usr/bin/env python3
"""Finite prebuilt protocol/foundation matrix, actual failures retained."""
import json,os,subprocess,sys
from pathlib import Path
receipt=json.loads(Path(sys.argv[1]).read_text());lib=receipt['executables']['lib'];out=Path(sys.argv[2]);out.mkdir()
commands=[('bootstrap',[lib,'bootstrap::','--nocapture','--test-threads=1']),('protocol',[lib,'protocol::','--nocapture','--test-threads=1'])]
commands += [(name,[receipt['executables'][name],'--nocapture','--test-threads=1']) for name in ('transport_contract','replies_contract','resource_contract','routing_contract')]
rows=[]
for name,command in commands:
 with (out/(name+'.log')).open('w') as log:
  try:
   result=subprocess.run(command,env=os.environ,stdout=log,stderr=subprocess.STDOUT,timeout=240);code=result.returncode
  except subprocess.TimeoutExpired:
   code=124;log.write('finite protocol deadline exceeded\n')
 rows.append(dict(name=name,command=command,exit=code))
 (out/'inventory.json').write_text(json.dumps(rows,indent=2)+'\n');print(name,code,flush=True)
raise SystemExit(int(any(r['exit'] for r in rows)))
