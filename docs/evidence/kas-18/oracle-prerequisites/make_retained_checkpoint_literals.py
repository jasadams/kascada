"""Offline model CP publication after a header-only roll; no actual CP writer."""
from pathlib import Path
import sys,json,struct,hashlib
ROOT=Path(__file__).parent;sys.path.insert(0,str(ROOT/'tools'))
from roll_source_tests import literal,journals,refs
from storage_oracle import native_stream,snapshot,fields
from checkpoint_oracle import normalized_checkpoint
from generate_checkpoint_fixtures import checkpoint
from test_checkpoint_oracle import changed_field
from roll_oracle_tests import rebuild
out=ROOT/'tests/fixtures/kas-18/retained-checkpoint';out.mkdir(exist_ok=True)
for codec in ('none','lz4'):
 raw=journals(codec)[0];replay=native_stream(raw,refs(codec));rows=[]
 for pid,state in sorted(replay['producers'].items()):rows.append(dict(pid=pid,epoch=state['epoch'],next_sequence=state['next_sequence'],time=state['time'],activity=state['activity'],retries=state['retries']))
 cp=checkpoint(18,7,len(raw),replay['epochs'],rows,replay['time'])
 old=literal('active-state');v=fields(old[112:],range(1,9));inventory=bytearray(v[4]);struct.pack_into('<Q',inventory,4+32,len(raw));old=rebuild(old,{4:bytes(inventory)})
 burn=rebuild(old,{1:struct.pack('<Q',4)},revision=4)
 final=rebuild(burn,{5:struct.pack('<QqQQ',4,18,7,len(raw))+hashlib.sha256(cp).digest()},revision=5)
 expected=dict(evidence_kind='expectation-only',scope='qualification-checkpoint',identities=snapshot(cp)['identities'],partition=0,checkpoint_revision=2,old_state_revision=3,generation=4,current_c=18,config_revision=1,lifecycle_operation='05'*16,checkpoint=normalized_checkpoint(snapshot(cp)['checkpoint']))
 for name,data in [('old',old),('burn',burn),('checkpoint',cp),('final',final)]: (out/f'{codec}-{name}.hex').write_text(data.hex()+'\n')
 (out/f'{codec}-expected.json').write_text(json.dumps(expected,indent=2)+'\n')
(out/'literal-sha256.json').write_text(json.dumps({p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(out.iterdir()) if p.name!='literal-sha256.json'},indent=2)+'\n')
