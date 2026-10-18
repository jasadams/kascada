#!/usr/bin/env python3
"""One bounded unchanged-artifact diagnostic; source files are only read."""
import hashlib,json,os,pathlib,signal,subprocess,sys,time,traceback
HERE=pathlib.Path(__file__).resolve().parent
ROOT=HERE.parents[2]
MAX_STATE=64*1024
MAX_TOTAL=64*1024*1024
MAX_SAMPLES=3000
MAX_LOG=32*1024*1024

def digest(data):return hashlib.sha256(data).hexdigest()
def emit(path,value):path.write_text(json.dumps(value,indent=2)+'\n')
def proc(pid):
 try:
  raw=pathlib.Path(f'/proc/{pid}/stat').read_text();v=raw[raw.rfind(')')+2:].split()
  return dict(pid=pid,state=v[0],ppid=int(v[1]),pgid=int(v[2]),start_ticks=int(v[19]))
 except (OSError,ValueError,IndexError):return None

def probe(source,destination,remaining):
 # Exactly one bounded read; the hash, retained bytes and decoder share it.
 limit=min(MAX_STATE,max(0,remaining-1))
 with source.open('rb') as stream:data=stream.read(limit+1)
 if len(data)>limit:
  pin=digest(data);(destination/(pin+'.prefix.bin')).write_bytes(data)
  print(json.dumps(dict(raw_sha256=pin,raw_bytes=len(data),observer_cap_refused=True,prefix_only=True)),flush=True)
  raise ValueError('observer state-byte cap; retained prefix only, no decode claim')
 pin=digest(data);target=destination/(pin+'.bin')
 if not target.exists():target.write_bytes(data)
 try:
  sys.path.insert(0,str(ROOT/'tools'))
  import publication_oracle
  view=publication_oracle.state_snapshot(data);state=view['state']
 except Exception:
  print(json.dumps(dict(raw_sha256=pin,raw_bytes=len(data),decode_failed=True)),flush=True)
  raise
 print(json.dumps(dict(raw_sha256=pin,raw_bytes=len(data),revision=view['revision'],
  state={key:state[key] for key in ['active','l','high_water','checkpoint_generation','checkpoint_c','checkpoint_sequence','checkpoint_position']},
  inventory_count=len(state['inventory']),active_above_one=state['active']>1)),flush=True)
 assert state['active']>1,'decoded authoritative active<=1'

if len(sys.argv)>1 and sys.argv[1]=='--probe':
 try:probe(pathlib.Path(sys.argv[2]),pathlib.Path(sys.argv[3]),int(sys.argv[4]))
 except Exception:traceback.print_exc();raise SystemExit(1)
 raise SystemExit(0)

artifact=pathlib.Path('/home/jason/.cache/kascada-kas64-target-20261018/debug/deps/kascada-07c43374dd3a3027')
expected='55bd8e5ee9ce145a30cffc72608da948956cc7dd0865d52cb092a77578cdfc83'
assert digest(artifact.read_bytes())==expected
for item in json.loads((HERE/'transport-source-inputs-07.json').read_text())['entries']:
 assert digest((ROOT/item['path']).read_bytes())==item['sha256'],item['path']
lib_context=sys.argv[1:]==['--lib-context']
assert not sys.argv[1:] or lib_context
dest=HERE/('age-roll-observer-ci49-lib-context' if lib_context else 'age-roll-observer-ci49');dest.mkdir(exist_ok=False);snapshots=dest/'state-bytes';snapshots.mkdir()
command=[str(artifact),'--exact','bootstrap::tests::produce_tests::producer_retry_tests::producer_retry_real_java_defaults_lost_replies_checkpoint_roll_sigkill_recovery','--nocapture']
if lib_context:command=[str(artifact),'--nocapture']
env=dict(os.environ,KASCADA_TEST_DRIVER='polling',RUST_BACKTRACE='1')
start=time.monotonic();log=dest/'test.log';observations=dest/'observations.jsonl';tracked={};samples=0;total=0;charged=0;stopped=None;timedout=False;signals=[]
meta=dict(lib_context=lib_context,command=command,artifact_sha256=expected,source_manifest='transport-source-inputs-07.json',harness_sha256=digest(pathlib.Path(__file__).read_bytes()),environment={'KASCADA_TEST_DRIVER':'polling','RUST_BACKTRACE':'1'},external_bound_seconds=300,limits=dict(samples=MAX_SAMPLES,state_bytes=MAX_STATE,total_read_bytes=MAX_TOTAL,test_log_bytes=MAX_LOG,namespace_entries=64,threads_inspected=128,direct_children=16,probe_seconds=2),observation_scope='Read/hash/decode use one byte string; namespace sizes and process observations are explicitly non-atomic and are not actor-local frontiers.')
parent_identity={'pid':None,'pgid':None,'start_ticks':None}
def matching(identity):
 now=proc(identity['pid'] if identity['pid'] is not None else child.pid)
 if now is None or now['pgid']!=child.pid or now['state']=='Z':return False
 if identity['start_ticks'] is None:
  # Fresh Popen PID remains our unreaped direct child; pin first available ticks.
  if identity is not parent_identity or now['ppid']!=os.getpid() or child.poll() is not None:return False
  identity.update(pid=child.pid,pgid=child.pid,start_ticks=now['start_ticks'])
 return now['start_ticks']==identity['start_ticks']
def send_owned(sig):
 if any(matching(identity) for identity in [parent_identity,*tracked.values()]):
  try:os.killpg(child.pid,sig);signals.append(signal.Signals(sig).name)
  except ProcessLookupError:pass
with log.open('wb',buffering=0) as stream,observations.open('w',buffering=1) as rows:
 child=subprocess.Popen(command,cwd=ROOT,env=env,stdout=stream,stderr=subprocess.STDOUT,start_new_session=True)
 try:
  parent_identity.update(pid=child.pid,pgid=child.pid)
  initial=proc(child.pid)
  if initial is not None:parent_identity.update(initial)
  meta.update(pid=child.pid,process_group=child.pid,parent_identity=dict(parent_identity))
  emit(dest/'outcome.json',meta)
  while child.poll() is None:
   elapsed=time.monotonic()-start
   if elapsed>=300 or log.stat().st_size>MAX_LOG:
    timedout=elapsed>=300;stopped='external deadline' if timedout else 'diagnostic log cap';break
   candidates=set()
   try:
    for index,thread in enumerate(os.scandir(f'/proc/{child.pid}/task')):
     if index==128:break
     try:candidates.update(int(p) for p in pathlib.Path(thread.path,'children').read_text()[:4096].split())
     except (OSError,ValueError):pass
   except OSError:pass
   for pid in sorted(candidates)[:16]:
    info=proc(pid)
    if not info or info['pgid']!=child.pid:continue
    try:
     with open(f'/proc/{pid}/environ','rb') as f:values=f.read(65537)
     if len(values)>65536:continue
     entries=dict(x.split(b'=',1) for x in values.split(b'\0') if b'=' in x)
     value=entries.get(b'KASCADA_PRODUCER_LIFECYCLE_ROOT')
     if value is None:continue
     root=pathlib.Path(os.fsdecode(value))
     if root.parent!=pathlib.Path('/tmp') or not root.name.startswith(f'kascada-bootstrap-{child.pid}-'):continue
     if pid not in tracked and len(tracked)>=16:continue
     tracked.setdefault(pid,dict(info,fixture_root=str(root),qualification_advertised=b'KASCADA_PRODUCER_QUALIFICATION_ADVERTISED' in entries,lifecycle_expire=b'KASCADA_PRODUCER_LIFECYCLE_EXPIRE' in entries))
    except (OSError,ValueError):continue
   if samples<MAX_SAMPLES and charged<MAX_TOTAL:
    for pid,identity in tracked.items():
     info=proc(pid)
     row=dict(elapsed_seconds=round(elapsed,3),child_identity=identity,child_observed=info)
     if info is None or info['start_ticks']!=identity['start_ticks']:row['state_probe']='child gone/reused';rows.write(json.dumps(row)+'\n');continue
     source=pathlib.Path(identity['fixture_root'])/'topic-00000000000000000000000000000037-partition-0000000000'/'partition.state'
     row['state_path']=str(source);listing=[]
     try:
      for index,entry in enumerate(os.scandir(source.parent)):
       if index==64:row['namespace_truncated']=True;break
       try:listing.append(dict(name=entry.name,bytes=entry.stat(follow_symlinks=False).st_size))
       except OSError as error:listing.append(dict(name=entry.name,error=repr(error)))
     except OSError as error:row['namespace_error']=repr(error)
     row['namespace_nonatomic']=listing
     allowance=min(MAX_STATE+1,MAX_TOTAL-charged)
     charged+=allowance # conservative debit precedes every launch, even timeout/refusal
     row['conservative_read_charge']=allowance
     try:
      result=subprocess.run([sys.executable,str(pathlib.Path(__file__).resolve()),'--probe',str(source),str(snapshots),str(allowance)],cwd=ROOT,capture_output=True,text=True,timeout=max(.001,min(2,300-(time.monotonic()-start))))
      row.update(probe_exit=result.returncode,probe_stdout=result.stdout[:16384],probe_stderr=result.stderr[:16384])
      try:decoded=json.loads(result.stdout);row['decoded']=decoded;total+=decoded['raw_bytes']
      except (ValueError,KeyError):pass
     except subprocess.TimeoutExpired:row['probe_timeout']=True
     samples+=1;rows.write(json.dumps(row)+'\n')
     if samples>=MAX_SAMPLES or charged>=MAX_TOTAL:break
   time.sleep(.1)
 finally:
  # Every signal decision rechecks start ticks and exact owned PGID.
  if child.poll() is None or any(matching(identity) for identity in tracked.values()):
   send_owned(signal.SIGTERM)
   end=time.monotonic()+5
   while time.monotonic()<end and any(matching(identity) for identity in [parent_identity,*tracked.values()]):time.sleep(.05)
   send_owned(signal.SIGKILL)
  try:status=child.wait(timeout=5)
  except subprocess.TimeoutExpired:
   send_owned(signal.SIGKILL)
   try:status=child.wait(timeout=5)
   except subprocess.TimeoutExpired:
    meta.update(cleanup_incomplete=True,cleanup_signals=signals,elapsed_seconds=round(time.monotonic()-start,3))
    emit(dest/'outcome.json',meta)
    raise RuntimeError('owned child did not exit within bounded cleanup; no terminal result claimed')
meta.update(exit=status,signal=-status if status<0 else None,timeout=timedout,stop_reason=stopped,elapsed_seconds=round(time.monotonic()-start,3),samples=samples,observed_read_receipts_bytes=total,conservative_read_bytes=charged,tracked_children=list(tracked.values()),cleanup_signals=signals,log_sha256=digest(log.read_bytes()),observations_sha256=digest(observations.read_bytes()))
emit(dest/'outcome.json',meta);print(json.dumps(meta),flush=True)
raise SystemExit(0 if status==0 and not timedout and stopped is None else 1)
