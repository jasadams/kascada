"""Offline isolated provenance generator. Rolled source is constructed, not a writer commit."""
from pathlib import Path
import json,struct,hashlib,subprocess,sys
ROOT=Path(__file__).parent;sys.path.insert(0,str(ROOT/'tools'))
from storage_oracle import crc32c,NativeReferences,native_stream
from test_native_storage_oracle import group,activity
base=Path('/home/jason/repos/kascada/docs/evidence/kas-17/checkpoint-actor')
out=ROOT/'tests/fixtures/kas-18/sources';out.mkdir(exist_ok=True)
evidence=json.loads((base/'source-java-verification.json').read_text());manifest={}
for codec in ('none','lz4'):
    entries=[]
    for i in range(6):
        original=(base/f'java-derivatives/{codec}-client-{i}.batch').read_bytes()
        ref=evidence['codecs'][codec]['java'][i]['client']
        (out/f'{codec}-client-{i}.batch').write_bytes(original);entries.append(ref)
    raw=(base/f'artifacts/{codec}.segment.log').read_bytes();(out/f'{codec}-actual-g1.log').write_bytes(raw)
    original=bytearray((out/f'{codec}-client-5.batch').read_bytes())
    struct.pack_into('>i',original,53,16);struct.pack_into('>I',original,17,crc32c(original[21:]))
    path=out/f'{codec}-client-6.batch';path.write_bytes(original)
    cmd=json.loads((ROOT/'tools/codec-fixtures/vectors/java-decoder-evidence.json').read_text())['command']
    cmd[-2]=str(ROOT/'tools/codec-fixtures/Decode.java');cmd[-1]=str(path)
    decoded=json.loads(subprocess.check_output(cmd,timeout=30,text=True))
    entries.append(dict(source=path.name,source_sha256=hashlib.sha256(original).hexdigest(),decoded_original=decoded))
    refs=NativeReferences([((out/f'{codec}-client-{i}.batch').read_bytes(),ref) for i,ref in enumerate(entries)])
    prior=native_stream(raw,refs)
    assigned=bytearray(original);struct.pack_into('>q',assigned,0,18);struct.pack_into('>i',assigned,12,7);struct.pack_into('>I',assigned,17,crc32c(assigned[21:]))
    header=bytes.fromhex((ROOT/'tests/fixtures/kas-18/successor-header.hex').read_text())
    rolled=group(header,[(1,bytes(assigned)),(2,activity(base=18,last=20,revision=7,time=prior['time']+1))],previous_c=18,next_c=21,sequence=8)
    (out/f'{codec}-constructed-g3.log').write_bytes(rolled)
    manifest[codec]=dict(references=entries,first='actual KAS17 actor exported journal; frozen source Java evidence copied',second='constructed model fixture, not actual roll writer',java_command=cmd)
(out/'source-references.json').write_text(json.dumps(manifest,indent=2)+'\n')
