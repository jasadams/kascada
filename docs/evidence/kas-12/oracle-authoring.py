# One-time fixture authoring: explicit field values/offsets; not imported by oracle.
from pathlib import Path
import struct
import sys
# Require a scratch destination; this program is not part of test execution.
p=Path(sys.argv[1]);p.mkdir(parents=True,exist_ok=False)
def c(b):
 x=0xffffffff
 for v in b:
  x^=v
  for _ in range(8): x=(x>>1)^ (0x82f63b78 if x&1 else 0)
 return x^0xffffffff
def save(n,b):
 (p/(n+'.hex')).write_text('\n'.join(b[i:i+16].hex() for i in range(0,len(b),16))+'\n')
ids=b'\x01'*16+b'\x02'*16+b'\x03'*16+b'\x04'*16
h=b'KASCLOG1'+struct.pack('<HHI',1,160,0)+ids+struct.pack('<iiQqQq',0,7,1,0,0,0)+bytes(36)
assert len(h)==156;h+=struct.pack('<I',c(h));save('segment-header',h)
e=struct.pack('<HHiqQ',1,1,7,0,9);save('epoch-start',e)
a=struct.pack('<HHqhHqqQq',3,1,11,2,0,0,3,1,1000);save('producer-activity',a)
x=struct.pack('<HHqhHqQq',2,1,11,2,0,3,1,2000);save('producer-expire',x)
f=b'KFR1'+struct.pack('<HHQQ',2,1,len(e),0);f+=struct.pack('<II',c(f+bytes(4)+e),0);f+=e;save('epoch-frame',f)
s=struct.pack('<QQQIIqqQiIII',1,160,0,1,0,0,0,320,7,0,c(f),0);assert len(s)==72;save('commit-seal',s)
sf=b'KFR1'+struct.pack('<HHQQ',3,1,72,1);sf+=struct.pack('<II',c(sf+bytes(4)+s),0);sf+=s;save('seal-frame',sf)
save('epoch-sealed-segment',h+f+sf)
values=[struct.pack('<q',0),struct.pack('<q',0),struct.pack('<QQQ',1,0,160),bytes(4),bytes(4),b'',struct.pack('<q',0)]
payload=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in enumerate(values,1));assert len(payload)==112
sh=b'KASCCKP1'+struct.pack('<HHI',1,112,0)+ids+struct.pack('<iIQQI',0,0,1,len(payload),c(payload));assert len(sh)==108;sh+=struct.pack('<I',c(sh));save('snapshot-header',sh);save('empty-checkpoint',sh+payload)

e2=struct.pack('<HHiqQ',1,1,8,0,10)
f2=b'KFR1'+struct.pack('<HHQQ',2,1,24,2);f2+=struct.pack('<II',c(f2+bytes(4)+e2),0);f2+=e2
s2=struct.pack('<QQQIIqqQiIII',2,320,2,1,0,0,0,480,8,0,c(f2),0)
sf2=b'KFR1'+struct.pack('<HHQQ',3,1,72,3);sf2+=struct.pack('<II',c(sf2+bytes(4)+s2),0);sf2+=s2
save('two-epoch-sealed-segment',h+f+sf+f2+sf2)
# A fresh authoritative state references the exact empty checkpoint bytes above.
import hashlib
inv=struct.pack('<I',1)+struct.pack('<QqB7xqQQ',1,0,2,-1,0,0)
ref=struct.pack('<QqQQ',2,0,0,160)+hashlib.sha256(sh+payload).digest()
state_values=[struct.pack('<Q',2),struct.pack('<q',0),struct.pack('<Q',1),inv,ref,bytes([5])*16,struct.pack('<Q',1),b'']
state=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in enumerate(state_values,1));save('fresh-partition-state-payload',state)
# Populated standalone checkpoint: source witnesses are declared codec values,
# not a claim that a matching persisted source-segment fixture exists.
epochs=struct.pack('<Iiqiq',2,7,0,8,3)
ranges=[(2147483646,0,0,2,900),(1,1,3,3,910),(2,2,4,4,920),(3,3,5,5,930),(4,4,6,6,940)]
producers=struct.pack('<IqhHiqQI',1,11,2,0,5,1000,5,5)+b''.join(struct.pack('<iiqqq',*r) for r in ranges)
values2=[struct.pack('<q',0),struct.pack('<q',7),struct.pack('<QQQ',9,5,2048),epochs,producers,b'',struct.pack('<q',1000)]
payload2=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in enumerate(values2,1));save('populated-checkpoint-payload',payload2)
sh2=b'KASCCKP1'+struct.pack('<HHI',1,112,0)+ids+struct.pack('<iIQQI',0,0,6,len(payload2),c(payload2));sh2+=struct.pack('<I',c(sh2));save('populated-checkpoint',sh2+payload2)
# Coordinator literals: explicit typed field bytes and independently stated
# expected normalized snapshots. This author never imports the decoder/model.
def fixed(code,v):return struct.pack('<'+code,v)
def string(v):
 b=v.encode();return fixed('I',len(b))+b
def vector(v):return fixed('I',len(v))+v
def nullable(v):return b'\0' if v is None else b'\1'+v
def record(values):return b'\x01\0\0\0'+b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in enumerate(values,1))
def array(entries):return fixed('I',len(entries))+b''.join(vector(v) for v in entries)
def key(kind,g=None,topic=None,part=None):
 b=struct.pack('<HH',1,kind)
 if kind!=4:b+=string(g)
 if kind in (3,4):b+=topic
 if kind==3:b+=fixed('i',part)
 return b
ops=[bytes([20+i])*16 for i in range(12)];topic=bytes([2])*16;topic_other=bytes([6])*16
protocol=record([string('range'),vector(b'sub'),fixed('I',0)])
member=record([string('m'),nullable(None),fixed('i',10000),fixed('i',30000),array([protocol]),vector(b'sub'),vector(b'assignment')])
def group(gen,status,managed,proto,selected,leader,members,time,revision,op):
 return record([fixed('i',gen),fixed('B',status),fixed('B',managed),nullable(string(proto) if proto is not None else None),nullable(string(selected) if selected is not None else None),nullable(string(leader) if leader is not None else None),array(members),nullable(fixed('q',time) if status!=2 else None),fixed('Q',revision),op,fixed('q',time)])
def generation(issued,completed,status,timeout,op,time):return record([fixed('i',issued),fixed('i',completed),fixed('B',status),fixed('i',timeout),op,fixed('q',time)])
def offset(status,n,epoch,meta,ver,commit,op,tomb):return record([fixed('B',status),nullable(fixed('q',n) if n is not None else None),nullable(fixed('i',epoch) if epoch is not None else None),nullable(vector(meta) if meta is not None else None),fixed('Q',ver),nullable(fixed('q',commit) if commit is not None else None),op,nullable(fixed('q',tomb) if tomb is not None else None)])
def command_file(name,kind,index,entries,key_group='g'):
 body=struct.pack('<HH',1,kind)+ops[index]+fixed('q',100+index)+fixed('I',len(entries))+b''.join(vector(e) for e in entries)
 save(name,body)
 save(name+'-key',key(4,topic=topic) if kind==6 else key(1 if kind==1 else 2,key_group))
def snap(name,command_offset,entries):
 ordered=sorted(entries.items());b=struct.pack('<HHqI',1,0,command_offset,len(ordered))+b''.join(vector(k)+vector(v) for k,v in ordered);save(name,b)
command_file('coordinator-issued',1,0,[record([string('g'),fixed('i',-1),fixed('i',-1),fixed('i',0),fixed('i',30000)])])
state0=group(-1,1,1,None,None,None,[],100,1,ops[0]);gen0=generation(0,-1,1,30000,ops[0],100)
snap('coordinator-after-issued',0,{key(1,'g'):gen0,key(2,'g'):state0})
state1=group(0,2,1,'consumer','range','m',[member],101,2,ops[1])
command_file('coordinator-completed',2,1,[record([string('g'),fixed('i',0),state1])])
gen1=generation(0,0,2,30000,ops[1],101)
snap('coordinator-after-completed',1,{key(1,'g'):gen1,key(2,'g'):state1})
o1=offset(1,7,-1,b'meta',1,102,ops[2],None)
command_file('coordinator-offset-commit',4,2,[record([string('g'),topic,fixed('i',0),fixed('Q',0),o1,fixed('Q',2),b'\1',nullable(string('consumer'))])])
state2=group(0,1,1,'consumer',None,None,[],103,3,ops[3])
command_file('coordinator-terminal',3,3,[record([string('g'),fixed('i',0),state2])])
o2=offset(1,5,-1,None,2,104,ops[4],None)
# This commit was admitted under Stable revision2 but journals after Empty rev3.
command_file('coordinator-old-admitted-commit',4,4,[record([string('g'),topic,fixed('i',0),fixed('Q',1),o2,fixed('Q',2),b'\1',nullable(string('consumer'))])])
o3=offset(2,None,None,None,3,None,ops[5],105)
command_file('coordinator-offset-expiry',5,5,[record([string('g'),topic,fixed('i',0),fixed('Q',2),fixed('q',104),fixed('Q',3),fixed('q',105),o3])])
o4=offset(1,2,8,b'',4,106,ops[6],None)
command_file('coordinator-offset-recreate',4,6,[record([string('g'),topic,fixed('i',0),fixed('Q',3),o4,fixed('Q',3),b'\1',nullable(string('consumer'))])])
command_file('coordinator-issued-again',1,7,[record([string('g'),fixed('i',0),fixed('i',0),fixed('i',1),fixed('i',30000)])])
state3=group(1,3,1,'consumer',None,None,[],108,4,ops[8])
command_file('coordinator-deleted',3,8,[record([string('g'),fixed('i',1),state3])])
command_file('coordinator-topic-fence',6,9,[record([topic,fixed('Q',42),fixed('Q',0),fixed('Q',1),b'\0'])])
fence=record([ops[9],fixed('Q',42),fixed('Q',1),fixed('q',109),b'\0',fixed('Q',9),fixed('Q',10),fixed('Q',3200),fixed('q',9),fixed('q',10)])
standalone_entries=[];standalone_offsets={}
for part in (0,1):
 val=offset(1,part+10,-1,None,1,110,ops[10],None)
 standalone_entries.append(record([string(''),topic_other,fixed('i',part),fixed('Q',0),val,fixed('Q',0),b'\0',nullable(None)]))
 standalone_offsets[key(3,'',topic_other,part)]=val
command_file('coordinator-standalone-vector',4,10,standalone_entries,key_group='')
final={key(1,'g'):generation(1,1,3,30000,ops[8],108),key(2,'g'):state3,key(3,'g',topic,0):o4,key(4,topic=topic):fence,
       key(1,''):generation(-1,-1,1,0,ops[10],110),key(2,''):group(-1,1,0,None,None,None,[],110,1,ops[10])}
final.update(standalone_offsets);snap('coordinator-final-snapshot',10,final)

coord_bytes=bytes.fromhex((p/'coordinator-final-snapshot.hex').read_text())
internal_values=[fixed('q',0),fixed('q',11),struct.pack('<QQQ',9,11,3520),struct.pack('<Iiq',1,7,0),bytes(4),coord_bytes,fixed('q',110)]
internal_payload=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in enumerate(internal_values,1))
internal_header=b'KASCCKP1'+struct.pack('<HHI',1,112,0)+ids+struct.pack('<iIQQI',0,0,7,len(internal_payload),c(internal_payload));internal_header+=fixed('I',c(internal_header))
save('internal-checkpoint',internal_header+internal_payload)

standalone_deleted=group(-1,3,0,None,None,None,[],111,2,ops[11])
command_file('coordinator-standalone-deleted',3,11,[record([string(''),fixed('i',-1),standalone_deleted])],key_group='')
standalone_final=dict(final);standalone_final[key(1,'')]=generation(-1,-1,3,0,ops[11],111);standalone_final[key(2,'')]=standalone_deleted
snap('coordinator-after-standalone-deleted',11,standalone_final)

projection_values=[fixed('q',0),fixed('q',0),struct.pack('<QQQ',1,2,480),struct.pack('<Iiq',1,8,0),bytes(4),b'',fixed('q',0)]
projection_payload=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in enumerate(projection_values,1))
projection_header=b'KASCCKP1'+struct.pack('<HHI',1,112,0)+ids+struct.pack('<iIQQI',0,0,2,len(projection_payload),c(projection_payload));projection_header+=fixed('I',c(projection_header))
save('projected-empty-epochs-checkpoint',projection_header+projection_payload)

protocols65=[record([string(f'p{i:03d}'),vector(b''),fixed('I',64-i)]) for i in range(65)]
member65=record([string('m'),nullable(None),fixed('i',10000),fixed('i',30000),array(protocols65),vector(b''),vector(b'')])
save('member-65-protocols',member65)
