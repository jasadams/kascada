#!/usr/bin/env python3
"""Qualify the isolated F5 execution foundation; this is not a Kafka broker benchmark."""
import argparse
import hashlib
import json
import math
import os
import signal
from pathlib import Path
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[1]
IMAGE = '414a398990af718f018ff9c23cea0e7489b7986eb54f2b1d7cc874c99ebc7364'
LABEL = 'io.kascada.kas11-owner'
INNER = r'''
import json, math, os, pathlib, selectors, signal, statistics, subprocess, sys, tempfile, time

def emit(value):
 print(json.dumps(value,separators=(',',':')),flush=True)

binary, driver, memory, idle, load, cycles = sys.argv[1:]
idle,load,cycles=float(idle),float(load),int(cycles)
cgroup=pathlib.Path('/sys/fs/cgroup')
def pairs(path):
 return {p[0]:int(p[1]) for line in path.read_text().splitlines() if len(p:=line.split())==2}
cgroup_limits={'cpu_max':(cgroup/'cpu.max').read_text().strip(),
        'memory_max':(cgroup/'memory.max').read_text().strip()}
initial_events=pairs(cgroup/'memory.events')
root=pathlib.Path(tempfile.mkdtemp(prefix='kas11-'))/'scratch'
command=[binary,'--driver',driver,'--memory-mib',memory,'--idle-seconds',format(idle+1,'g'),
         '--load-seconds',format(load+cycles,'g'),'--cycles',str(cycles),'--output',str(root)]
process=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,start_new_session=True)
selector=selectors.DefaultSelector()
for pipe,kind in [(process.stdout,'stdout'),(process.stderr,'stderr')]:
 os.set_blocking(pipe.fileno(),False)
 selector.register(pipe,selectors.EVENT_READ,kind)
start=time.monotonic(); deadline=start+idle+load+120
hz=os.sysconf('SC_CLK_TCK')
phase=None; phases=[]; samples=[]; events=[]; buffers={'stdout':b'','stderr':b''}
errors=[]; result=None; ready_received=None; validated_probe=None; stderr_bytes=0; next_sample=start

def sample():
 if process.poll() is not None:
  return None
 now=time.monotonic()
 proc=pathlib.Path('/proc')/str(process.pid)
 try:
  stat=(proc/'stat').read_text().rsplit(')',1)[1].split()
  status={line.split(':',1)[0]:line.split(':',1)[1].strip() for line in (proc/'status').read_text().splitlines()}
  tasks=list((proc/'task').iterdir())
  names={}
  for task in tasks:
   try:
    name=(task/'comm').read_text().strip(); names[name]=names.get(name,0)+1
   except FileNotFoundError: pass
  value={'event':'sample','monotonic':now,'elapsed':now-start,
         'phase':phase['phase'] if phase else None,'cycle':phase['cycle'] if phase else None,
         'cpu_ticks':int(stat[11])+int(stat[12]),'rss_bytes':int(status['VmRSS'].split()[0])*1024,
         'fd_count':len(list((proc/'fd').iterdir())), 'threads':len(tasks),'thread_names':names,
         'memory_current':int((cgroup/'memory.current').read_text()),
         'memory_stat':pairs(cgroup/'memory.stat'),'memory_events':pairs(cgroup/'memory.events'),
         'cpu_stat':pairs(cgroup/'cpu.stat')}
 except (FileNotFoundError,ProcessLookupError):
  return None
 except KeyError:
  if process.poll() is not None or status.get('State','').startswith('Z'):
   return None
  raise RuntimeError('live child lacks required VmRSS/status fields')
 samples.append(value); emit(value)
 if phase: phase['samples'].append(value)
 return value

def handle(line):
 global phase,result,ready_received
 if len(events)>=10000: raise RuntimeError('fixture event count exceeded bound')
 value=json.loads(line,parse_constant=lambda token: (_ for _ in ()).throw(ValueError('nonfinite JSON '+token)))
 if not isinstance(value,dict): raise RuntimeError('fixture event must be an object')
 events.append(value); emit({'event':'fixture','value':value,'received_elapsed':time.monotonic()-start})
 if value.get('event')=='ready':
  if ready_received is not None or phases or phase is not None:
   raise RuntimeError('duplicate or late readiness marker')
  if value['scratch_path']!=str(root) or value['diagnostic'] is not False:
   raise RuntimeError('readiness profile mismatch')
  host,port=value['address'].rsplit(':',1)
  if host!='127.0.0.1' or not 1<=int(port)<=65535:
   raise RuntimeError('readiness listener is not isolated loopback')
  ready_received=time.monotonic()-start
 elif value.get('event')=='phase_start':
  if phase is not None: raise RuntimeError('nested fixture phases')
  name=value['phase']; cycle=value.get('cycle',0)
  if type(cycle) is not int or not 0<=cycle<=cycles:
   raise RuntimeError('invalid phase cycle')
  if name not in ('idle','load','pressure','drain'): raise RuntimeError('unknown phase')
  phase={'phase':name,'cycle':cycle,'start':time.monotonic(),'samples':[]}
  sample()
 elif value.get('event')=='phase_end':
  if phase is None or phase['phase']!=value['phase'] or phase['cycle']!=value.get('cycle',0):
   raise RuntimeError('phase boundary mismatch')
  elapsed=value['elapsed_seconds']
  if type(elapsed) not in (int,float) or not math.isfinite(elapsed) or elapsed<0:
   raise RuntimeError('invalid phase duration')
  sample(); phase['end']=time.monotonic(); phase['fixture_elapsed']=elapsed
  phases.append(phase); phase=None
 elif value.get('event')=='result':
  if result is not None: raise RuntimeError('duplicate fixture result')
  result=value

try:
 while selector.get_map() or process.poll() is None:
  now=time.monotonic()
  if now>deadline: raise TimeoutError('bounded foundation child deadline')
  if now>=next_sample:
   sample(); next_sample=now+0.5
  for key,_ in selector.select(timeout=min(0.25,max(0,next_sample-time.monotonic()))):
   data=os.read(key.fileobj.fileno(),65536)
   kind=key.data
   if not data:
    selector.unregister(key.fileobj)
    if kind=='stdout' and buffers[kind]: raise RuntimeError('unterminated fixture JSON line')
    continue
   if kind=='stderr':
    stderr_bytes+=len(data)
    buffers[kind]=(buffers[kind]+data)[:65536]
   else:
    buffers[kind]+=data
    if len(buffers[kind])>262144: raise RuntimeError('fixture stdout buffer exceeded bound')
    while b'\n' in buffers[kind]:
     line,buffers[kind]=buffers[kind].split(b'\n',1)
     handle(line)
 process.wait(timeout=5)
except BaseException as error:
 errors.append(repr(error))
 try: os.killpg(process.pid,signal.SIGKILL)
 except ProcessLookupError: pass
 try: process.wait(timeout=10)
 except subprocess.TimeoutExpired: errors.append('child reap timeout')
finally:
 selector.close()
 process.stdout.close();process.stderr.close()

if phase is not None:
 errors.append('fixture exited with an unterminated phase')
summaries=[]
for item in phases:
 points=item['samples']
 if len(points)<2 and item['phase'] in ('idle','load'):
  errors.append('measured phase has insufficient live process samples'); continue
 if not points:
  summaries.append({'phase':item['phase'],'cycle':item['cycle'],'sample_count':0,'fixture_elapsed_seconds':item['fixture_elapsed']})
  continue
 first,last=points[0],points[-1]
 seconds=last['monotonic']-first['monotonic']
 cpu=100*(last['cpu_ticks']-first['cpu_ticks'])/hz/seconds if seconds>0 else None
 summary={'phase':item['phase'],'cycle':item['cycle'],'sample_count':len(points),
          'sample_span_seconds':seconds,'fixture_elapsed_seconds':item['fixture_elapsed'],
          'cpu_percent_one_core':cpu,'rss_max_bytes':max(p['rss_bytes'] for p in points),
          'rss_start_bytes':first['rss_bytes'],'rss_end_bytes':last['rss_bytes'],
          'fd_max':max(p['fd_count'] for p in points),'threads_max':max(p['threads'] for p in points),
          'cgroup_memory_max_bytes':max(p['memory_current'] for p in points),
          'cgroup_file_cache_max_bytes':max(p['memory_stat'].get('file',0) for p in points),
          'cpu_stat_delta':{key:last['cpu_stat'].get(key,0)-first['cpu_stat'].get(key,0) for key in set(first['cpu_stat'])|set(last['cpu_stat'])},
          'thread_name_maxima':{name:max(p['thread_names'].get(name,0) for p in points) for name in set().union(*(p['thread_names'] for p in points))}}
 summaries.append(summary)
 if item['phase']=='idle':
  if item['fixture_elapsed']<idle or seconds<idle or cpu is None or not 0<=cpu<=2 or summary['rss_max_bytes']>256*1024**2:
   errors.append('idle duration/CPU/RSS gate failed')
 elif item['phase'] in ('load','pressure') and summary['rss_max_bytes']>512*1024**2:
  errors.append('loaded RSS gate failed')
measured=[p for p in summaries if p['phase'] in ('idle','load')]
if [p['phase'] for p in summaries]!=['idle']+['load']*cycles+['pressure','drain']:
 errors.append('requires exactly one complete idle/load/pressure/drain sequence')
if ready_received is None:
 errors.append('missing isolated runtime/listener readiness marker')
if len(measured)!=cycles+1 or [p['phase'] for p in measured]!=['idle']+['load']*cycles:
 errors.append('requires one idle and ordered configured load cycles')
if [p['cycle'] for p in measured[1:]]!=list(range(1,cycles+1)):
 errors.append('load cycle index mismatch')
if sum(p['sample_span_seconds'] for p in measured[1:])<load:
 errors.append('independently sampled load duration shorter than requested')
final_events=pairs(cgroup/'memory.events')
if any(final_events.get(key,0)!=initial_events.get(key,0) for key in ('oom','oom_kill','oom_group_kill')):
 errors.append('cgroup OOM event observed')
# A positive least-squares slope is evidence for review, not an invented noise threshold.
loaded=[p for p in samples if p['phase']=='load']
postwarm=loaded[len(loaded)//3:]
slope=None
if len(postwarm)>1:
 xs=[p['monotonic'] for p in postwarm]; ys=[p['rss_bytes'] for p in postwarm]
 xm=statistics.mean(xs);ym=statistics.mean(ys)
 denom=sum((x-xm)**2 for x in xs)
 slope=sum((x-xm)*(y-ym) for x,y in zip(xs,ys))/denom if denom else None
if result is None or result.get('pass') is not True:
 errors.append('fixture did not return exactly one passing terminal result')
def validate_shutdown(result):
 # The mask belongs to one selected shutdown sequence, not unrelated cumulative admissions.
 sequence=result['accepted_target_sequence']; mask=result['accepted_target_owners']
 completed=result['cancelled_completed']; terminal=result['cancelled_terminal']
 if (type(sequence) is not int or not 1<=sequence<=2147483647
     or type(mask) is not int or mask!=3
     or type(completed) is not int or completed<2
     or type(terminal) is not int or terminal<completed):
  raise RuntimeError('exact shutdown target must be accepted by both owners and cancelled outcomes terminal')

def validate_cancellation_probe(events,result):
 probes=[event for event in events if event.get('event')=='cancellation_probe']
 if len(probes)!=1:
  raise RuntimeError('requires exactly one ordinary cancellation probe')
 probe=probes[0]; sequence=probe['sequence']; outcomes=probe['owner_errors']; completed=probe['completed']
 if (type(sequence) is not int or not 1<=sequence<=2147483647
     or sequence==result['accepted_target_sequence']
     or not isinstance(outcomes,list) or len(outcomes)!=2
     or any(type(outcome) is not int or outcome!=0 for outcome in outcomes)
     or type(completed) is not int or not 2<=completed<=2**64-1):
  raise RuntimeError('ordinary cancellation must publish both successful owner results, distinct from shutdown')
 return probe

try:
 def bounded_int(value,maximum):
  if type(value) is not int or not 0<=value<=maximum:
   raise RuntimeError('invalid integer or configured maximum exceeded')
  return value
 if result['memory_mib']!=int(memory) or result['diagnostic'] is not False or result['scratch_path']!=str(root):
  raise RuntimeError('fixture profile/path/diagnostic mismatch')
 owners=result['owners']
 if len(owners)!=2 or any(type(o['shard']) is not int for o in owners) or {o['shard'] for o in owners}!={0,1} or len({o['thread'] for o in owners})!=2 or any(o['driver']!=driver for o in owners):
  raise RuntimeError('actual owner identity/driver mismatch')
 for owner in owners:
  helper=owner['helpers']
  if helper['closed'] is not True or helper['failed'] is not False or type(helper['workers']) is not int or helper['workers']!=1:
   raise RuntimeError('actual helper pool did not close/join successfully')
  for key in ('queued','running','outstanding'):
   if type(helper[key]) is not int or helper[key]!=0:
    raise RuntimeError('helper execution retained after joined report')
  for key,limit in [('queued_high_water',2),('running_high_water',1),('outstanding_high_water',2),('refusals',2**64-1)]:
   bounded_int(helper[key],limit)
 lifecycle=result['lifecycle']
 required={'phase':'Joined','runtime_ready':False,'admission_open':False,'owners_configured':2,
           'owners_initialized':2,'runtimes_live':0,'owners_finished':2,'threads_joined':True,
           'failure_present':False,'drain_timeouts':0}
 if any(type(lifecycle[k]) is not type(v) or lifecycle[k]!=v for k,v in required.items()):
  raise RuntimeError('foundation lifecycle did not close and join cleanly')
 pools={'Ingress':(32,256),'Native':(64,256),'Validation':(64,4),'Response':(48,256),
        'Producer':(32,16384),'Coordinator':(32,65536),'Catalog':(32,1024),'Checkpoint':(32,65536)}
 counts={'Connections':128,'Requests':256,'Topics':64,'Partitions':128,'Operations':256,
         'ValidationJobs':4,'FileJobs':16,'SyncJobs':4,'CachedFiles':256,'FileDescriptors':512,
         'Producers':16384,'Groups':64,'Members':1024,'Offsets':65536,'FetchSessions':128,
         'FetchWaits':256,'TopicIdentities':1024,'LifecycleIntents':128,'Epochs':65536,
         'CatalogViews':4,'CatalogCommands':8,'SnapshotJobs':2}
 for kind,key,limits in [('memory','pool',pools),('counts','count',counts)]:
  entries=result[kind]
  if len(entries)!=len(limits) or {entry[key] for entry in entries}!=set(limits):
   raise RuntimeError('missing, duplicate or unknown resource dimensions')
  for entry in entries:
   if type(entry['bytes']) is not int or type(entry['items']) is not int or entry['bytes']!=0 or entry['items']!=0:
    raise RuntimeError('resource credits retained after final drain')
   if kind=='memory':
    byte_limit,item_limit=limits[entry[key]];byte_limit*=1024**2
    if type(entry['limit_bytes']) is not int or type(entry['limit_items']) is not int or entry['limit_bytes']!=byte_limit or entry['limit_items']!=item_limit:
     raise RuntimeError('reported memory limits differ from pinned fixture profile')
    bounded_int(entry['high_bytes'],byte_limit);bounded_int(entry['high_items'],item_limit)
   else:
    if type(entry['limit_items']) is not int or type(entry['high_bytes']) is not int or entry['limit_items']!=limits[entry[key]] or entry['high_bytes']!=0:
     raise RuntimeError('reported count limits/axis differ from pinned fixture profile')
    bounded_int(entry['high_items'],limits[entry[key]])
 observations=result['observations']
 if len(observations)!=2 or any(type(o['shard']) is not int for o in observations) or {o['shard'] for o in observations}!={0,1}:
  raise RuntimeError('missing owner bounded-resource observations')
 for observed in observations:
  maxima={'tasks_max':128,'helpers_running_max':1,'helpers_outstanding_max':2,'helpers_queued_max':2,
          'cpu_running_max':1,'cpu_queued_max':4,'io_jobs_max':8,'io_sync_max':2,
          'io_lane_running_max':1,'io_lane_queued_max':8,'mailbox_max':2}
  if type(observed['helpers_workers']) is not int or type(observed['mailbox_capacity']) is not int or observed['helpers_workers']!=1 or observed['mailbox_capacity']!=2:
   raise RuntimeError('fixture helper/mailbox shape mismatch')
  for key,limit in maxima.items():bounded_int(observed[key],limit)
 for key in ('requests','admitted','terminal','completed','rejected','operation_failed','cpu_refused',
             'io_refused','io_errors','partial_header','partial_body','slow_deadline','cancelled_accepted',
             'cancelled_completed','cancelled_terminal','accepted_target_sequence','accepted_target_owners','wire_replies','session_refused','successful_client_replies','explicit_client_errors'):
  bounded_int(result[key],2**64-1)
 validate_shutdown(result)
 validated_probe=validate_cancellation_probe(events,result)
 if (result['all_zero'] is not True or result['admitted']!=result['terminal']
     or result['admitted']<result['completed'] or result['admitted']==0
     or result['successful_client_replies']==0 or result['rejected']==0 or result['io_errors']==0
     or result['partial_header']!=1 or result['partial_body']!=1 or result['slow_deadline']!=1
     or result['cancelled_accepted']<1 or result['cancelled_completed']<2):
  raise RuntimeError('terminal/outcome/pressure counters fail required contract')
except Exception as error:
 errors.append('independent fixture semantic checks: '+repr(error))
oracle={'scope':'Final bounded scratch snapshot matched against fixture expected slot IDs; live wire order/outcome checks belong to fixture clients, not Kafka durability or recovery.', 'files':[],'verified_written_slots':0,'verified_empty_slots':0}
try:
 expected=result['expected_slots']
 commands=result['expected_slot_commands']
 if not isinstance(commands,list) or len(commands)!=4 or any(not isinstance(part,list) or len(part)!=256 for part in commands):
  raise RuntimeError('oracle requires four exact slot command arrays')
 if not isinstance(expected,list) or len(expected)!=4:
  raise RuntimeError('oracle requires four partition slot arrays')
 for partition,ids in enumerate(expected):
  if not isinstance(ids,list) or len(ids)!=256 or any(type(seq) is not int or not 0<=seq<=2147483647 for seq in ids):
   raise RuntimeError('invalid fixed slot sequence array')
  written=[seq for seq in ids if seq]
  if len(written)!=len(set(written)):
   raise RuntimeError('duplicate sequence in partition snapshot')
  path=root/('partition-'+str(partition)+'.bin')
  data=path.read_bytes() if path.exists() else b''
  if len(data)>256*1024 or len(data)%1024:
   raise RuntimeError('scratch file exceeds fixed slot boundary')
  for slot,seq in enumerate(ids):
   record=data[slot*1024:(slot+1)*1024]
   command=commands[partition][slot]
   if (not isinstance(command,list) or len(command)!=2 or any(type(v) is not int for v in command)
       or not 0<=command[0]<=5 or not 0<=command[1]<=3):
    raise RuntimeError('invalid original slot command metadata')
   if seq==0:
    if record and record!=bytes(1024):
     raise RuntimeError('unwritten scratch slot has nonzero data')
    oracle['verified_empty_slots']+=1
    continue
   if len(record)!=1024:
    raise RuntimeError('expected written slot absent from scratch file')
   header=bytearray(32)
   header[0:2]=(0x7fff).to_bytes(2,'big');header[2:4]=(1).to_bytes(2,'big')
   header[4:8]=seq.to_bytes(4,'big');header[8]=command[0];header[9]=command[1]
   header[12:20]=seq.to_bytes(8,'big');header[20:24]=(1024).to_bytes(4,'big')
   if command[1] not in (partition,partition^2) or record[:32]!=bytes(header):
    raise RuntimeError('scratch fixed header, partition or sequence mismatch')
   payload=bytes((seq*31+i*17)%251 for i in range(32,1024))
   if record[32:]!=payload:
    raise RuntimeError('scratch deterministic payload mismatch')
   oracle['verified_written_slots']+=1
  import hashlib
  oracle['files'].append({'partition':partition,'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest(),
                         'written_slots':len(written)})
 if oracle['verified_written_slots']==0:
  raise RuntimeError('oracle must verify actual written records')
except Exception as error:
 errors.append('independent scratch oracle: '+repr(error))
report={'event':'collector_result','pass':not errors and process.returncode==0,
        'limits':cgroup_limits,'readiness_elapsed_seconds':ready_received,
        'readiness_scope':'Foundation runtimes and raw loopback fixture listener; no partition Serving, Kafka readiness or storage recovery guarantee.',
        'child_exit':process.returncode,'phases':summaries,
        'postwarmup_rss_slope_bytes_per_second':slope,
        'postwarmup_scope':'Least-squares process RSS slope over final two-thirds of loaded samples, excluding inter-cycle gaps and pressure.',
        'postwarmup_sample_count':len(postwarm),
        'postwarmup_start_elapsed_seconds':postwarm[0]['elapsed'] if postwarm else None,
        'requires_independent_trend_review':True,
        'trend_scope':'Short diagnostics report growth; >=600s full load plus raw samples requires independent plateau assessment.',
        'sample_interval_seconds':0.5,'idle_guard_seconds':1,'load_guard_seconds':cycles,'samples':len(samples),
        'process_maxima':{'rss_bytes':max((p['rss_bytes'] for p in samples),default=None),
                          'fd_count':max((p['fd_count'] for p in samples),default=None),
                          'threads':max((p['threads'] for p in samples),default=None)},'memory_events_initial':initial_events,
        'memory_events_final':final_events,'cgroup_scope':'fixture process, collector and filesystem cache; process RSS/CPU exclude collector',
        'memory_events_delta':{key:final_events.get(key,0)-initial_events.get(key,0) for key in set(initial_events)|set(final_events)},
        'stderr_bytes':stderr_bytes,
        'child_stderr':buffers['stderr'].decode(errors='replace'),'ordinary_cancellation_probe':validated_probe,'independent_scratch_oracle':oracle,'fixture_result':result,'errors':errors}
emit(report)
sys.exit(0 if report['pass'] else 1)
''' 


def call(argv, timeout=20):
    process = subprocess.Popen(argv, text=True, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, start_new_session=True)
    try:
        stdout, stderr = process.communicate(timeout=timeout)
        return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)
    except BaseException as error:
        # No control client or descendant can start a late owned container after
        # final ownership discovery. Reap before entering cleanup.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            stdout, stderr = process.communicate(timeout=10)
        except subprocess.TimeoutExpired as reap_error:
            raise RuntimeError(f'control process group {process.pid} failed bounded reap') from reap_error
        if isinstance(error, subprocess.TimeoutExpired):
            raise subprocess.TimeoutExpired(argv, timeout, output=stdout, stderr=stderr) from error
        error.stdout, error.stderr = stdout, stderr
        raise


def interrupted(signum, frame):
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--driver', choices=['native', 'polling'], required=True)
    parser.add_argument('--memory-mib', type=int, choices=[768, 1024], required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--idle-seconds', type=int, default=30)
    parser.add_argument('--load-seconds', type=int, default=30)
    parser.add_argument('--cycles', type=int, default=3)
    args = parser.parse_args()
    if (args.output.exists() or not args.artifact.is_file()
            or not math.isfinite(args.idle_seconds) or not 30 <= args.idle_seconds <= 59
            or not math.isfinite(args.load_seconds) or not 30 <= args.load_seconds <= 1800-args.cycles
            or not 3 <= args.cycles <= 6):
        parser.error('requires new output, static artifact, bounded >=30s phases and 3..6 cycles (including fixture guard seconds)')
    args.artifact = args.artifact.resolve()
    checked = call(['file', str(args.artifact)])
    if checked.returncode or not any(word in checked.stdout for word in ['statically linked', 'static-pie linked']):
        parser.error('artifact must be a static MUSL executable')
    args.output.mkdir(parents=True)
    artifacts = {args.artifact.name: hashlib.sha256(args.artifact.read_bytes()).hexdigest()}
    sources = [*ROOT.glob('src/*.rs'), ROOT/'examples/foundation_qualification.rs',
               ROOT/'Cargo.toml', ROOT/'Cargo.lock', ROOT/'tools/qualify_foundation.py',
               ROOT/'vendor/compio-driver/src/asyncify.rs', ROOT/'vendor/compio-driver/src/fd.rs',
               ROOT/'vendor/compio-driver/src/sys/op/socket/poll.rs',
               ROOT/'docs/evidence/kas-3/seccomp-io-uring.json',
               *ROOT.glob('vendor/compio-driver/src/**/*.rs')]
    hashes = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
              for p in sources if p.is_file()}
    name = 'kascada-kas11-' + uuid.uuid4().hex[:12]
    argv = ['podman', 'create', '--pull=never', '--name', name, '--label', LABEL+'='+name,
            '--network=none', '--cpus=1', '--memory='+str(args.memory_mib)+'m',
            '--security-opt=label=disable', '-v', str(args.artifact.parent)+':/fixture:ro']
    if args.driver == 'native':
        argv += ['--security-opt', 'seccomp='+str(ROOT/'docs/evidence/kas-3/seccomp-io-uring.json')]
    argv += [IMAGE, 'python3', '-c', INNER, '/fixture/'+args.artifact.name,
             args.driver, str(args.memory_mib), str(args.idle_seconds),
             str(args.load_seconds), str(args.cycles)]
    record = {'command': argv, 'requested_idle_seconds':args.idle_seconds,
              'requested_load_seconds':args.load_seconds, 'cycles':args.cycles, 'source_sha256_at_execution': hashes, 'artifact_sha256': artifacts,
              'provenance': 'Frozen source/build commands recorded independently; hashes do not establish binary source provenance alone.',
              'scope': 'F5 isolated foundation, raw synthetic framing and scratch IO; no Kafka compatibility or log durability claim.'}
    try:
        created = call(argv)
        record['create'] = {'exit':created.returncode, 'stdout':created.stdout, 'stderr':created.stderr}
        if created.returncode:
            raise RuntimeError('container creation failed')
        inspected = call(['podman', 'inspect', name])
        metadata = json.loads(inspected.stdout)[0]
        if inspected.returncode or metadata['Config']['Labels'].get(LABEL) != name or metadata['Name'].lstrip('/') != name:
            raise RuntimeError('owned container identity verification failed')
        record['container_id'] = metadata['Id']
        timeout = args.idle_seconds + args.load_seconds + 180
        run = call(['podman', 'start', '-a', name], timeout=timeout)
        (args.output/'stdout.txt').write_text(run.stdout)
        (args.output/'stderr.txt').write_text(run.stderr)
        record['exit'] = run.returncode
        events = [json.loads(line) for line in run.stdout.splitlines()]
        reports = [event for event in events if event.get('event') == 'collector_result']
        if len(reports) != 1:
            raise RuntimeError('requires exactly one independently collected result')
        report = reports[0]
        record['measurement'] = report
        record['acceptance'] = 'Automatic gates only; raw memory trend requires independent review.'
        if report['limits'] != {'cpu_max':'100000 100000', 'memory_max':str(args.memory_mib*1024*1024)}:
            raise RuntimeError('actual cgroup limits differ from requested profile')
        if run.returncode or report.get('pass') is not True:
            raise RuntimeError('foundation qualification failed')
    except BaseException as error:
        record['error'] = repr(error)
        if hasattr(error, 'stdout'):
            (args.output/'stdout.txt').write_text(error.stdout or '')
            (args.output/'stderr.txt').write_text(error.stderr or '')
        raise
    finally:
        errors = []
        try:
            # Name plus unique exact label is the cleanup authority. First try
            # inspect; a bounded label lookup can recover from a control error.
            verified = None
            try:
                inspected = call(['podman', 'inspect', name], timeout=30)
                if inspected.returncode == 0:
                    metadata = json.loads(inspected.stdout)[0]
                    if metadata['Config']['Labels'].get(LABEL) != name or metadata['Name'].lstrip('/') != name:
                        raise RuntimeError('refusing cleanup of an unverified container')
                    verified = metadata['Id']
                else:
                    errors.append('cleanup inspect exit '+str(inspected.returncode)+': '+inspected.stderr)
            except Exception as error:
                errors.append('cleanup inspect: '+repr(error))
            if verified is None:
                found = call(['podman', 'ps', '-a', '--filter', 'label='+LABEL+'='+name,
                              '--format', '{{.ID}} {{.Names}}'], timeout=30)
                if found.returncode:
                    raise RuntimeError('cleanup ownership discovery failed: '+found.stderr)
                matches = [line.split() for line in found.stdout.splitlines() if line.split()[-1:] == [name]]
                if len(matches) > 1:
                    raise RuntimeError('ambiguous cleanup ownership')
                if matches:
                    verified = matches[0][0]
            if verified is not None:
                removed = call(['podman', 'rm', '-f', verified], timeout=60)
                record['cleanup_remove_exit'] = removed.returncode
                if removed.returncode:
                    raise RuntimeError('owned container removal failed: '+removed.stderr)
            absent = call(['podman', 'container', 'exists', name], timeout=30)
            record['cleanup_exists_exit'] = absent.returncode
            if absent.returncode != 1:
                raise RuntimeError('cannot establish container absence')
            record['artifact_sha256_after'] = {args.artifact.name: hashlib.sha256(args.artifact.read_bytes()).hexdigest()}
            record['source_sha256_after'] = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                                               for p in sources if p.is_file()}
            if record['source_sha256_after'] != hashes:
                raise RuntimeError('execution source changed during qualification')
            if record['artifact_sha256_after'] != artifacts:
                raise RuntimeError('test artifacts changed during execution')
        except BaseException as error:
            record['cleanup_error'] = repr(error)
            raise
        finally:
            record['cleanup_diagnostics'] = errors
            (args.output/'verification.json').write_text(json.dumps(record, indent=2)+'\n')


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    main()
