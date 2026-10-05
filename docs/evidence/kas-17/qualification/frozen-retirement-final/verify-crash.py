"""Pinned Java/full native-stream verification of six actual SIGKILL exports."""
import hashlib,json,struct,subprocess,sys
from pathlib import Path
root=Path('/home/jason/repos/kascada');sys.path.insert(0,str(root/'tools'))
from storage_oracle import NativeReferences,native_stream
from verify_framed_native import JARS
images=Path(sys.argv[1]);output=Path(sys.argv[2])
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
jars=[Path.home()/'.m2/repository'/p for p in JARS];decoder=root/'tools/codec-fixtures/Decode.java'
frozen={str(p):sha(p) for p in [*jars,decoder,Path(__file__)]}
def decode(path):
 p=subprocess.run(['java','-cp',':'.join(map(str,jars)),str(decoder),str(path)],capture_output=True,text=True,check=True,timeout=30)
 return json.loads(p.stdout)
scopes={'before-sync':'Readable image after SIGKILL with pending producer ticket before fdatasync; no producer success or power-loss claim',
        'acknowledged':'Readable image after SIGKILL after actual commit receipt; no restart-recovery or power-loss claim',
        'detached-flushed':'Readable image after SIGKILL after accepted interest loss and actual flush publication; no restart-recovery or power-loss claim'}
reports=[]
for codec in ('java-none','java-lz4'):
 source=root/'tools/codec-fixtures/vectors'/(codec+'.batch');original_bytes=source.read_bytes();original=decode(source)
 for stage,scope in scopes.items():
  image=images/(codec+'-'+stage+'.log');extracted=images/(codec+'-'+stage+'.batch')
  before={str(p):sha(p) for p in (source,image,extracted)};raw=image.read_bytes();batch=extracted.read_bytes()
  offset=160;native=None;kinds=[]
  while offset<len(raw):
   if len(raw)-offset<32 or raw[offset:offset+4]!=b'KFR1':raise ValueError('native frame header')
   kind=struct.unpack_from('<H',raw,offset+4)[0];length=struct.unpack_from('<Q',raw,offset+8)[0]
   end=offset+32+length
   if end>len(raw):raise ValueError('truncated export')
   if kind==1:
    if native is not None:raise ValueError('multiple native source')
    native=raw[offset+32:end]
   kinds.append(kind);offset=end
  if kinds!=[2,3,1,2,3] or native!=batch or batch[61:]!=original_bytes[61:]:raise ValueError('independent native extraction/source mismatch')
  assigned=decode(extracted);normalized=dict(assigned)
  if assigned['base_offset']!=0 or assigned['leader_epoch']!=7:raise ValueError('assigned fields')
  normalized['leader_epoch']=original['leader_epoch']
  if normalized!=original:raise ValueError('Java-decoded metadata/records changed')
  journal=native_stream(raw,NativeReferences([(original_bytes,{'source_sha256':sha(source),'decoded_original':original})]))
  if journal['c']!=3 or journal['epoch']!=7 or len(journal['groups'])!=2 or journal['truncate_to'] is not None:raise ValueError('independent native journal')
  if before!={str(p):sha(p) for p in (source,image,extracted)}:raise ValueError('artifacts changed')
  reports.append({'codec':codec,'stage':stage,'scope':scope,'source_sha256':sha(source),'journal_sha256':sha(image),
                  'native_sha256':sha(extracted),'java_original':original,'java_assigned':assigned,'storage':journal,
                  'compressed_body_exact':True,'record_metadata_equal':True})
if frozen!={p:sha(Path(p)) for p in frozen}:raise ValueError('decoder/reference changed')
output.write_text(json.dumps({'success':True,'reference_sha256':frozen,'reports':reports},indent=2)+'\n')
print('Verified six actual SIGKILL images with pinned Java and independent native-stream oracle')
