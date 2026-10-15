import json,os,pathlib,subprocess,sys,time
out=pathlib.Path(sys.argv[1]); out.mkdir(parents=True)
cg=pathlib.Path('/sys/fs/cgroup')/pathlib.Path('/proc/self/cgroup').read_text().strip().split(':')[-1].lstrip('/')
def state():
 return {k:(cg/k).read_text().strip() for k in ('cpu.max','memory.max','memory.peak','memory.events','cpu.stat')}
command=sys.argv[2:]; before=state(); start=time.monotonic()
result=subprocess.run(command,env=os.environ)
record={'command':command,'cgroup':str(cg),'before':before,'after':state(),'exit':result.returncode,'elapsed_seconds':time.monotonic()-start,'environment':{k:v for k,v in os.environ.items() if k.startswith('KASCADA_')},'mechanism':'owned systemd user service CPUQuota=100%; MemoryMax; complete foreground subprocess tree; peak after child exit'}
(out/'resource.json').write_text(json.dumps(record,indent=2)+'\n')
sys.exit(result.returncode)
