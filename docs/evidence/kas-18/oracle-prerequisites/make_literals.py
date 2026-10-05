"""Offline independent fixture construction; tests read frozen hex, never run this.
No production Rust codec imports. Wire offsets/fields follow the normative design.
"""
import hashlib,json,struct,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent/'tools'))
from storage_oracle import crc32c,fields
ROOT=Path(__file__).parent;OUT=ROOT/'tests/fixtures/kas-18'
def literal(name):return bytes.fromhex((ROOT/'tests/fixtures/kas-17'/f'{name}.hex').read_text())
def save(name,data):
    (OUT/f'{name}.hex').write_text('\n'.join(data.hex()[i:i+64] for i in range(0,len(data.hex()),64))+'\n')
def state(old,revision,changes):
    f=fields(old[112:],range(1,9));f.update(changes)
    payload=b''.join(struct.pack('<HHI',k,1,len(v))+v for k,v in sorted(f.items()))
    header=bytearray(old[:112]);struct.pack_into('<Q',header,88,revision);struct.pack_into('<Q',header,96,len(payload));struct.pack_into('<I',header,104,crc32c(payload));struct.pack_into('<I',header,108,crc32c(header[:108]));return bytes(header)+payload
def entry(generation,base,status,terminal=-1,end=0,sequence=0):return struct.pack('<QqB7xqQQ',generation,base,status,terminal,end,sequence)
def header(old,generation,base,predecessor):
    raw=bytearray(old);struct.pack_into('<QqQq',raw,88,generation,base,predecessor,base);struct.pack_into('<I',raw,156,crc32c(raw[:156]));return bytes(raw)
def seal_frame():
    payload=struct.pack('<QQQI4xqqQi4xI4x',8,160,0,2,18,21,2536,7,0x12345678)
    h=bytearray(struct.pack('<4sHHQQI4x',b'KFR1',3,1,72,2,0));struct.pack_into('<I',h,24,crc32c(h[:24]+h[28:]+payload));return bytes(h)+payload
old=literal('old-state');checkpoint=literal('old-checkpoint')
# Actual source header/terminal came from the separately qualified actor export.
actual=Path('/home/jason/repos/kascada/docs/evidence/kas-17/checkpoint-actor/artifacts/none.segment.log').read_bytes()
old_header=actual[:160];old_seal=actual[-104:];end=len(actual)
intent=state(old,2,{1:struct.pack('<Q',3),3:struct.pack('<Q',0),4:struct.pack('<I',2)+entry(1,0,3,18,end,7)+entry(3,18,1),8:b'\x77'*16+struct.pack('<QQqq',1,3,18,18)})
active=state(intent,3,{3:struct.pack('<Q',3),4:struct.pack('<I',2)+entry(1,0,3,18,end,7)+entry(3,18,2),8:b''})
successor=header(old_header,3,18,1)
second_intent=state(active,4,{1:struct.pack('<Q',4),3:struct.pack('<Q',0),4:struct.pack('<I',3)+entry(1,0,3,18,end,7)+entry(3,18,3,21,2536,8)+entry(4,21,1),8:b'\x88'*16+struct.pack('<QQqq',3,4,21,21)})
second_active=state(second_intent,5,{3:struct.pack('<Q',4),4:struct.pack('<I',3)+entry(1,0,3,18,end,7)+entry(3,18,3,21,2536,8)+entry(4,21,2),8:b''})
for name,data in [('old-state',old),('intent-state',intent),('active-state',active),('checkpoint',checkpoint),('old-header',old_header),('old-seal',old_seal),('successor-header',successor),('second-intent-state',second_intent),('second-active-state',second_active),('second-successor-header',header(old_header,4,21,3)),('second-old-seal',seal_frame())]:save(name,data)
expected=dict(evidence_kind='expectation-only',scope='qualification-segment-roll',identities=[f'{i:02x}'*16 for i in range(1,5)],partition=0,config_revision=1,lifecycle_operation='05'*16,roll_operation='77'*16,old_state_revision=1,old_generation=1,generation=3,c=18,group_sequence=7,seal_end=end,old_epoch=7,terminal_epoch=7,target_epoch=7)
(OUT/'expectation.json').write_text(json.dumps(expected,indent=2,sort_keys=True)+'\n')
second=dict(expected,roll_operation='88'*16,old_state_revision=3,old_generation=3,generation=4,c=21,group_sequence=8,seal_end=2536)
(OUT/'second-expectation.json').write_text(json.dumps(second,indent=2,sort_keys=True)+'\n')
(OUT/'literal-sha256.json').write_text(json.dumps({p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(OUT.glob('*.hex'))},indent=2,sort_keys=True)+'\n')
