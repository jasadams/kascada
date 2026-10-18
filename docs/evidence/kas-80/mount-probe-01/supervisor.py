import json
import sys
from pathlib import Path
sys.path.insert(0, '/home/jason/repos/kascada-wt-kas-80-transaction-contract-capture-20261018/tools/compatibility')
from transaction_contract import Owned, RUNTIME, write, finalize

output=Path('/home/jason/repos/kascada-wt-kas-80-transaction-contract-capture-20261018/docs/evidence/kas-80/mount-probe-01')
output.mkdir(exist_ok=False)
owned=Owned(output)
owned.retention_limit=256*1024
result={'status':'INCOMPLETE','scope':'rootless named tmpfs capability only'}
try:
    volume=owned.create('volume',owned.token+'-probe',['podman','volume','create','--label',owned.label,'--opt','type=tmpfs','--opt','device=tmpfs','--opt','o=size=1048576,nr_inodes=128',owned.token+'-probe'])
    code="import os,json; s=os.statvfs('/probe'); m=[x for x in open('/proc/self/mountinfo') if x.split()[4]=='/probe']; print(json.dumps(dict(bytes=s.f_blocks*s.f_frsize,inodes=s.f_files,mountinfo=m)),flush=True); assert len(m)==1 and ' - tmpfs ' in m[0]; assert 0<s.f_blocks*s.f_frsize<=1048576 and 0<s.f_files<=128; open('/probe/receipt','wb').write(b'bounded probe\\n')"
    name=owned.token+'-probe'
    owned.create('container',name,['podman','run','--network','none','--read-only','--log-driver','none','--name',name,'--label',owned.label,'-v',volume+':/probe:rw','--entrypoint','python3',RUNTIME,'-c',code])
    info=json.loads(owned.call(['podman','container','inspect',name],limit=16*1024))[0]
    mounts=info.get('Mounts',[])
    assert len(mounts)==1 and mounts[0]['Type']=='volume' and mounts[0]['Name']==volume and mounts[0]['Destination']=='/probe',mounts
    result.update(status='PASSED',mounts=mounts)
finally:
    finalize(owned,result)
    for kind in ['container','volume','network']:
        rows=owned.collect(['podman',kind,'ls','--filter','label='+owned.label,'--format','{{json .}}'],timeout=5,limit=16*1024,_cleanup=True)
        assert not rows,(kind,rows)
    write(output/'commands.json',owned.commands)
print(json.dumps(result))
