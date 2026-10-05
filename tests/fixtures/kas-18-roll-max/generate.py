"""Independent offline stdlib-only wire constructor. Model bytes, not actual commits."""
import struct,hashlib,json
from pathlib import Path
OUT=Path(__file__).parent
SOURCE=Path('/tmp/kascada-kas18-oracle/tests/fixtures/kas-18')
def crc(raw):
    c=0xffffffff
    for b in raw:
        c^=b
        for _ in range(8):c=(c>>1)^(0x82f63b78 if c&1 else 0)
    return c^0xffffffff
def load(name):return bytes.fromhex((SOURCE/(name+'.hex')).read_text())
def field_map(raw):
    result={};cursor=112
    while cursor<len(raw):
        tag,required,n=struct.unpack_from('<HHI',raw,cursor);cursor+=8
        assert required==1 and tag not in result
        result[tag]=raw[cursor:cursor+n];cursor+=n
    assert cursor==len(raw)
    return result
def image(template,revision,fields):
    payload=b''.join(struct.pack('<HHI',i,1,len(b))+b for i,b in sorted(fields.items()))
    h=bytearray(template[:112]);struct.pack_into('<QQ',h,88,revision,len(payload))
    struct.pack_into('<I',h,104,crc(payload));struct.pack_into('<I',h,108,crc(h[:108]))
    return bytes(h)+payload
def row(g,base,status,c=-1,end=0,seq=0):return struct.pack('<QqB7xqQQ',g,base,status,c,end,seq)
def header(template,g,base,pred):
    h=bytearray(template);struct.pack_into('<QqQq',h,88,g,base,pred,base)
    struct.pack_into('<I',h,156,crc(h[:156]));return bytes(h)
def save(name,raw):
    (OUT/(name+'.bin')).write_bytes(raw)
    (OUT/(name+'.hex')).write_text('\n'.join(raw.hex()[n:n+64] for n in range(0,len(raw.hex()),64))+'\n')
if __name__=='__main__':
    old_template=load('old-state');cp=load('checkpoint');header_template=load('old-header')
    rows=[row(1 if n==0 else n+2,n,3,n+1,584,n+1) for n in range(510)]
    rows.append(row(512,510,2))
    f=field_map(old_template);f[1]=struct.pack('<Q',512);f[3]=struct.pack('<Q',512);f[4]=struct.pack('<I',511)+b''.join(rows)
    old=image(old_template,1001,f)
    sealed=row(512,510,3,511,584,511)
    pending=b'\x77'*16+struct.pack('<QQqq',512,513,511,511)
    intent_fields=dict(f);intent_fields.update({1:struct.pack('<Q',513),3:struct.pack('<Q',0),4:struct.pack('<I',512)+b''.join(rows[:-1]+[sealed,row(513,511,1)]),8:pending})
    intent=image(old_template,1002,intent_fields)
    final_fields=dict(intent_fields);final_fields.update({3:struct.pack('<Q',513),4:struct.pack('<I',512)+b''.join(rows[:-1]+[sealed,row(513,511,2)]),8:b''})
    final=image(old_template,1003,final_fields)
    old_header=header(header_template,512,510,511);successor=header(header_template,513,511,512)
    payload=struct.pack('<QQQI4xqqQi4xI4x',511,160,0,2,510,511,584,7,0x12345678)
    h=bytearray(struct.pack('<4sHHQQI4x',b'KFR1',3,1,72,2,0));struct.pack_into('<I',h,24,crc(h[:24]+h[28:]+payload));seal=bytes(h)+payload
    for name,raw in [('old-state',old),('intent-state',intent),('successor-header',successor),('active-state',final),('checkpoint',cp),('old-header',old_header),('old-seal',seal)]:save(name,raw)
    expected=json.loads((SOURCE/'expectation.json').read_text());expected.update(old_state_revision=1001,old_generation=512,generation=513,c=511,group_sequence=511,seal_end=584)
    (OUT/'expectation.json').write_text(json.dumps(expected,indent=2,sort_keys=True)+'\n')
    cp_g,cp_c,cp_seq,cp_pos=struct.unpack_from('<QqQQ',f[5]);metadata=dict(evidence='MODELED wire relationship only; no actual 511-journal/commit/rollingCRC claim',state=dict(generation_high_water=512,state_revision=1001,l=0,active_generation=512,inventory=dict(structural_version=0,count=511,expected_encoded_sha256=hashlib.sha256(f[4]).hexdigest()),previous_checkpoint=dict(generation=cp_g,c=cp_c,group_sequence=cp_seq,byte_position=cp_pos,sha256=f[5][32:].hex()),lifecycle_operation=expected['lifecycle_operation'],format_config_revision=1),previous_state_sha256=hashlib.sha256(old).hexdigest(),old_header=dict(identity=dict(identities=expected['identities'],partition=0),leader_epoch=7,generation=512,base_offset=510,predecessor_generation=511,predecessor_c=510),terminal=dict(generation=512,group_sequence=511,byte_position=584),terminal_c=511,terminal_epoch=7,checkpoint_source=dict(generation=1,group_sequence=0,byte_position=160),pending=dict(operation=expected['roll_operation'],old_generation=512,new_generation=513,successor_base=511,predecessor_c=511),output_sha256=[hashlib.sha256(x).hexdigest() for x in [intent,successor,final]],final_inventory=dict(structural_version=1,count=512,expected_encoded_sha256=hashlib.sha256(final_fields[4]).hexdigest()))
    metadata['all_image_sha256']={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(OUT.glob('*.bin'))}
    (OUT/'metadata.json').write_text(json.dumps(metadata,indent=2,sort_keys=True)+'\n')
    (OUT/'sha256.json').write_text(json.dumps({p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(OUT.glob('*.bin'))},indent=2)+'\n')
