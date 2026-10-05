#!/usr/bin/env python3
"""Independent scalar-wire construction, not a Rust writer or actual journal history."""
import hashlib,json,struct,sys
from pathlib import Path
from storage_oracle import crc32c
ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'tests/fixtures/kas-18-inventory'
CP_TEMPLATE=bytes.fromhex((ROOT/'tests/fixtures/kas-17/checkpoint-five-modular.hex').read_text())
def tlv(k,v):return struct.pack('<HHI',k,1,len(v))+v
def scalar(n,fmt='Q'):return struct.pack('<'+fmt,n)
def envelope(magic,revision,payload):
 h=bytearray(magic+struct.pack('<HHI',1,112,0)+b''.join(bytes([i])*16 for i in range(1,5))+struct.pack('<iIQQI',0,0,revision,len(payload),crc32c(payload))+bytes(4))
 assert len(h)==112
 struct.pack_into('<I',h,108,crc32c(h[:108]));return bytes(h)+payload
def fields(raw):
 p=112;v={}
 while p<len(raw):
  k,f,n=struct.unpack_from('<HHI',raw,p);v[k]=raw[p+8:p+8+n];p+=8+n
 return v
manifest={'scope':'independent-codec-construction-only','row_digest':'SHA256(field4 payload LE count +48-byte rows)','generator_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'files':{}}
for count in (1,2,129,512):
 rows=[]
 for i in range(count):
  active=i==count-1
  rows.append(struct.pack('<QqB7xqQQ',1+2*i,14*i,2 if active else 3,-1 if active else 14*(i+1),0 if active else 4096,0 if active else 6+i))
 inv=scalar(count,'I')+b''.join(rows);anchor=0 if count==1 else count-2
 cpv=fields(CP_TEMPLATE);cpv[2]=scalar(14 if count==1 else 14*(count-1),'q');cpv[3]=struct.pack('<QQQ',1+2*anchor,6+anchor,4096)
 cp=envelope(b'KASCCKP1',2,b''.join(tlv(k,v) for k,v in cpv.items()))
 def state(final):
  ref=struct.pack('<QqQQ',2,0,0,160)+bytes([6])*32
  if final:ref=scalar(2*count+1)+cpv[2]+cpv[3][8:]+hashlib.sha256(cp).digest()
  values=[scalar(2*count+1),scalar(0,'q'),scalar(2*count-1),inv,ref,bytes([5])*16,scalar(1),b'']
  return envelope(b'KASCSTA1',3 if final else 2,b''.join(tlv(k,v) for k,v in enumerate(values,1)))
 for suffix,raw in [('checkpoint',cp),('burn',state(False)),('final',state(True))]:
  name=f'inventory-{count}-{suffix}.hex';(OUT/name).write_text(raw.hex()+'\n');manifest['files'][name]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
 manifest[str(count)]={'inventory_digest':hashlib.sha256(inv).hexdigest(),'source_generation':1+2*anchor,'source_sequence':6+anchor}
(OUT/'provenance.json').write_text(json.dumps(manifest,indent=2)+'\n')
