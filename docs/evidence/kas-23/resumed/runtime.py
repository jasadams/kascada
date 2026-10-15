#!/usr/bin/env python3
"""One finite source-bound final KAS-23 runtime inventory; no repairs inside runs."""
import hashlib,json,os,signal,subprocess,time,uuid
from pathlib import Path
def execute(command, root, env, stdout, stderr, output, name, timeout=10800):
    """Record timeout and always reap the exact owned foreground process."""
    process=subprocess.Popen(command,cwd=root,env=env,stdout=stdout,stderr=stderr,start_new_session=True)
    cleanup={};error=None
    try:
        code=process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        code=124;error='finite outer scenario deadline exceeded'
        unit=next((arg.split('=',1)[1] for arg in command if arg.startswith('--unit=kas23-')),None)
        try:
            if unit:
                try:
                    stopped=subprocess.run(['systemctl','--user','stop',unit],capture_output=True,text=True,timeout=60)
                    cleanup['unit_stop']=dict(unit=unit,exit=stopped.returncode,stdout=stopped.stdout,stderr=stopped.stderr)
                    if stopped.returncode:
                        cleanup['unit_cleanup_incomplete']=True
                except (subprocess.TimeoutExpired,OSError) as stop_error:
                    cleanup['unit_stop']=dict(unit=unit,error=repr(stop_error))
                    cleanup['unit_cleanup_incomplete']=True
        finally:
            # Control failure must never bypass cleanup of our owned process.
            try:
                try:os.killpg(process.pid,signal.SIGINT)
                except ProcessLookupError:pass
                process.wait(timeout=60)
            except (subprocess.TimeoutExpired,OSError) as interrupt_error:
                cleanup['interrupt_error']=repr(interrupt_error)
            finally:
                if process.poll() is None:
                    try:os.killpg(process.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    except OSError as kill_error:
                        cleanup['group_kill_error']=repr(kill_error)
                        process.kill()
                    try:process.wait(timeout=30)
                    except (subprocess.TimeoutExpired,OSError) as reap_error:
                        cleanup['reap_error']=repr(reap_error)
                        cleanup['process_cleanup_incomplete']=True
                cleanup['owned_process_exit']=process.poll()
    record=dict(exit=code,error=error,cleanup=cleanup)
    # Durable scenario inventory precedes the aggregate write and source audit.
    with (output/(name+'.result.json')).open('w') as inventory:
        inventory.write(json.dumps(dict(name=name,command=command,**record),indent=2)+'\n')
        inventory.flush();os.fsync(inventory.fileno())
    return record


def main():
    ROOT=Path(__file__).resolve().parents[4];HERE=Path(__file__).resolve().parent
    OUT=Path('/tmp/kas23-resumed-final-20261015');OUT.mkdir(exist_ok=False)
    receipt=json.loads((HERE/'inputs.json').read_text());exe=receipt['executables']
    jars=subprocess.check_output(['python3','tools/produce/prepare_java.py','--output','/tmp/kascada-java3.4'],cwd=ROOT,text=True).strip()
    ENV=os.environ.copy();ENV['KASCADA_KAFKA_CLIENT_CLASSPATH']=jars
    commands=[]
    for mode in ('polling','native'):
     for mib in (768,1024):
      prefix=f'{mode}-{mib}'
      common=['systemd-run','--user','--wait','--pipe','--collect','--property=CPUQuota=100%',f'--property=MemoryMax={mib}M',f'--property=WorkingDirectory={ROOT}',f'--setenv=KASCADA_TEST_DRIVER={mode}',f'--setenv=KASCADA_KAFKA_CLIENT_CLASSPATH={jars}']
      for name,argv in [('engine',['python3',str(ROOT/'scripts/storage-receipt-runner.py'),'--binary',exe['lib'],'--output',str(OUT/f'engine-{prefix}'),'--driver',mode]),('protocol',['python3',str(HERE/'protocol-inner.py'),str(HERE/'inputs.json'),str(OUT/f'protocol-{prefix}')])]:
       commands.append((f'{name}-{prefix}',common+[f'--unit=kas23-{name}-{prefix}-{uuid.uuid4().hex[:8]}','python3',str(HERE/'constrained-inner.py'),str(OUT/f'{name}-{prefix}-accounting'),*argv],mib))
     commands.append((f'rolling-{mode}',['python3',str(ROOT/'tools/produce/run.py'),'--broker',exe['broker'],'--librdkafka-client','/bin/true','--jars',jars,'--clients','java','--driver',mode,'--readback','--rounds','8','--payload-bytes','600000','--output',str(OUT/f'rolling-{mode}')],None))
     for label,extra in [('faults',[]),('enospc',['--enospc-only'])]:
      commands.append((f'{label}-{mode}',['python3',str(ROOT/'tools/produce/qualify_faults.py'),'--test-binary',exe['lib'],'--artifact-receipt',str(HERE/'inputs.json'),'--jars',jars,'--driver',mode,'--output',str(OUT/f'{label}-{mode}'),*extra],None))
    def unchanged():
     for p,h in receipt['source_sha256'].items():
      assert hashlib.sha256((ROOT/p).read_bytes()).hexdigest()==h,'source changed: '+p
     for p,h in receipt['artifacts'].items():
      assert hashlib.sha256(Path(p).read_bytes()).hexdigest()==h,'artifact changed: '+p
    rows=[]
    for name,command,mib in commands:
     unchanged()
     started=time.monotonic();error=None
     with (OUT/(name+'.stdout')).open('w') as stdout,(OUT/(name+'.stderr')).open('w') as stderr:
      result=execute(command,ROOT,ENV,stdout,stderr,OUT,name)
      code=result['exit'];error=result['error']
     if mib:
      accounting=OUT/f'{name}-accounting/resource.json'
      if accounting.is_file():
       resource=json.loads(accounting.read_text());after=resource['after']
       if after['cpu.max']!='100000 100000' or after['memory.max']!=str(mib*1024*1024) or int(after['memory.peak'])>mib*1024*1024 or any(int(v) for k,v in (line.split() for line in after['memory.events'].splitlines()) if k in ('max','oom','oom_kill')):
        code=code or 1;error=(error+'; ' if error else '')+'kernel limit/peak/OOM check failed'
      else:code=code or 1;error=(error+'; ' if error else '')+'missing full-tree kernel accounting'
     rows.append(dict(name=name,command=command,exit=code,error=error,cleanup=result['cleanup'],seconds=round(time.monotonic()-started,3)))
     (OUT/'inventory.json').write_text(json.dumps(rows,indent=2)+'\n')
     unchanged()
     print(name,code,error or '',flush=True)
    raise SystemExit(int(any(r['exit'] for r in rows)))


if __name__ == "__main__":
    main()
