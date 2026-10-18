#!/usr/bin/env python3
"""Owned finite reference capture. --prepare is static only; --capture needs review."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import selectors
import subprocess
import time
import uuid

ROOT=Path(__file__).resolve().parents[2]
EVIDENCE=ROOT/'docs/evidence/kas-80'
ARTIFACTS=Path('/tmp/kascada-kas80-artifacts')
STR=Path('/home/jason/qa-evidence/str146-kafka-readiness-20261018')
PIN=STR/'compact-dev-pin3'
STREAMR='/home/jason/repos/streamr'
COMMIT='c81dbede3399e6ca859aedc6a2285bbba894c08b'
BROKER='075dbe36397d3a1c0a8e52764f1b835f7d0a1c71767bb917d3bbb5f25ec7ab54'
FLINK='cbb65caa37ba6b2107812d32802c87e1bc66029c277812e88bdc7b0b62300fac'
RUNTIME='bad108ab1443e4b6fff271c31476586460a62bf1282857b24e3f1bf30d72aa5e'
SCRIPTS=['kafka-transaction-recovery-supervisor.py','test-native-process-recovery.py']


def sha(path):
    with Path(path).open('rb') as f:
        return hashlib.file_digest(f,'sha256').hexdigest()


def write(path,value):
    data=(json.dumps(value,indent=2,sort_keys=True)+'\n').encode()
    if len(data)>4*1024*1024:raise ValueError('metadata hard limit')
    Path(path).write_bytes(data)


def prepare_fixture():
    original=STR/'tmp/generic-state-fixture-v3'
    fixture=ARTIFACTS/'str-four-record-fixture';fixture.mkdir(exist_ok=True)
    manifest=json.loads((original/'manifest.json').read_text())
    for filename in ['config.json','query.sql','inputs.json','expected.json']:
        assert sha(original/filename)==manifest['sha256'][filename]
        shutil.copyfile(original/filename,fixture/filename)
    for filename in ['inputs.json','expected.json']:
        values=json.loads((fixture/filename).read_text())
        write(fixture/filename,values[:4])
    manifest.update(input_records=4,expected_output_records=4,
        scope='four-record protocol/recovery capture only; full graph/state/frozen65 coverage NOT claimed',
        original_manifest_sha256=sha(original/'manifest.json'))
    manifest['sha256']={f:sha(fixture/f) for f in ['config.json','query.sql','inputs.json','expected.json']}
    write(fixture/'manifest.json',manifest)
    return [dict(path=str(p),sha256=sha(p)) for p in sorted(fixture.iterdir())]


def prepare():
    ARTIFACTS.mkdir(exist_ok=True)
    pins=json.loads((EVIDENCE/'artifact-pins.json').read_text())
    for row in pins['jars']:
        assert sha(row['path'])==row['sha256'],row['path']
    source=json.loads((PIN/'source-manifest.json').read_text())
    assert sha(source['binary'])==source['binary_sha256']=='fcc0760eba30741c700b8d5c8c845640e37e4f6e7b21eb497e532c55764e8d5f'
    assert len(source['compiled_sources'])==1267
    for name,digest in source['compiled_sources'].items():
        assert sha(PIN/'source'/name)==digest,name
    linkage=json.loads((STR/'native-investigation/compact-pin3-native-linkage.json').read_text())
    for row in linkage['preserved_artifacts']:
        assert sha(row['preserved'])==row['sha256']
    scripts=[]
    for name in SCRIPTS:
        data=subprocess.check_output(['git','-C',STREAMR,'show',COMMIT+':scripts/'+name],timeout=10)
        p=ARTIFACTS/name
        p.write_bytes(data)
        scripts.append(dict(path=str(p),sha256=sha(p),source_commit=COMMIT))
    classes=ARTIFACTS/'classes';classes.mkdir(exist_ok=True)
    cp=os.pathsep.join(row['path'] for row in pins['jars'])
    image=json.loads(subprocess.check_output(['podman','image','inspect',FLINK],timeout=10))[0]
    layers=[image['GraphDriver']['Data']['UpperDir']]+image['GraphDriver']['Data']['LowerDir'].split(':')
    systems=[Path(layer)/'opt/java/openjdk' for layer in layers if (Path(layer)/'opt/java/openjdk/lib/modules').is_file()]
    assert len(systems)==1
    system=systems[0]
    assert 'JAVA_VERSION="17.0.15"' in (system/'release').read_text()
    command=['java','-m','jdk.compiler/com.sun.tools.javac.Main','-source','17','-target','17','--system',str(system),'-Xlint:all','-Werror','-cp',cp,'-d',str(classes),
        str(ROOT/'tools/compatibility/TransactionContract.java'),str(ROOT/'tools/compatibility/FlinkTransactionContract.java')]
    compile_result=subprocess.run(command,capture_output=True,text=True,timeout=60)
    (EVIDENCE/'java-compile.log').write_text(compile_result.stdout+compile_result.stderr)
    # Retain actual failed compile before reporting, no runtime fallback.
    write(EVIDENCE/'java-compile.json',dict(command=command,exit=compile_result.returncode,log_sha256=sha(EVIDENCE/'java-compile.log')))
    assert compile_result.returncode==0
    javap=['java','-m','jdk.jdeps/com.sun.tools.javap.Main','-c','-p','-classpath',cp,
        'org.apache.flink.connector.kafka.sink.FlinkKafkaInternalProducer']
    result=subprocess.run(javap,capture_output=True,text=True,timeout=30)
    (EVIDENCE/'flink-producer-bytecode.log').write_text(result.stdout+result.stderr)
    assert result.returncode==0
    assert all(int.from_bytes(p.read_bytes()[6:8],'big')==61 for p in classes.glob('*.class'))
    pins.update(str_capture_fixture=prepare_fixture(),java_system=dict(path=str(system),image=FLINK,modules_sha256=sha(system/'lib/modules'),release_sha256=sha(system/'release')),classpath=cp,classes=[dict(path=str(p),sha256=sha(p)) for p in sorted(classes.glob('*.class'))],
        scripts=scripts,str_binary=dict(path=source['binary'],sha256=source['binary_sha256']),
        str_source_manifest=dict(path=str(PIN/'source-manifest.json'),sha256=sha(PIN/'source-manifest.json')),
        compile_command=command,javap_command=javap,compiler_runtime=subprocess.check_output(['java','--version'],text=True,timeout=10),classfile_major=61,runtime_image_java='Temurin17.0.15+6 (read-only image release metadata)',mode='connector producer-class ONLY, not full Flink job',
        harness=[dict(path=str(p.relative_to(ROOT)),sha256=sha(p)) for p in [Path(__file__),ROOT/'tools/compatibility/transaction_trace.py',ROOT/'tools/compatibility/TransactionContract.java',ROOT/'tools/compatibility/FlinkTransactionContract.java',ROOT/'tools/compatibility/kafka_trace_proxy.py']])
    write(EVIDENCE/'artifact-pins.json',pins)


class ProfileFailure(RuntimeError):
    pass


class Owned:
    """Capture-local hard collectors and exact labelled resource custody."""
    def __init__(self,output):
        self.output=output
        self.token='kas80-'+uuid.uuid4().hex
        self.label='io.kascada.kas80-capture='+self.token
        self.resources=[];self.commands=[]
        self.end=time.monotonic()+840
        self.retained=0
        self.retention_limit=384*1024*1024
        self.cleanup_retained=0
        self.cleanup_limit=8*1024*1024

    def collect(self,args,timeout=30,limit=4*1024*1024,binary=False,check=True,_cleanup=False):
        i=len(self.commands)
        paths=[self.output/f'command-{i:03}.stdout',self.output/f'command-{i:03}.stderr']
        started=time.monotonic_ns();reason=None;status=None
        files=[p.open('wb') for p in paths]
        child=None
        selector=selectors.DefaultSelector()
        counts=[0,0]
        try:
            child=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,start_new_session=True)
            try:
                end=time.monotonic()+timeout
                for index,stream in enumerate([child.stdout,child.stderr]):
                    os.set_blocking(stream.fileno(),False)
                    selector.register(stream,selectors.EVENT_READ,index)
                while selector.get_map():
                    if time.monotonic()>=end:
                        reason='timeout';break
                    for key,_ in selector.select(min(0.1,max(0,end-time.monotonic()))):
                        index=key.data
                        # One overflow byte is inspected but never retained.
                        remaining=min(limit-counts[index],
                            self.cleanup_limit-self.cleanup_retained if _cleanup else self.retention_limit-self.retained)
                        data=os.read(key.fileobj.fileno(),min(65536,max(1,remaining+1)))
                        if not data:
                            selector.unregister(key.fileobj);continue
                        if len(data)>remaining:
                            reason='hard output limit';break
                        if _cleanup:self.cleanup_retained+=len(data)
                        else:self.retained+=len(data) # preclaim BEFORE write
                        counts[index]+=len(data)
                        files[index].write(data)
                    if reason:break
                if not reason:
                    try:status=child.wait(timeout=max(0.001,end-time.monotonic()))
                    except subprocess.TimeoutExpired:reason='timeout'
            finally:
                if child.poll() is None:
                    try:os.killpg(child.pid,15)
                    except ProcessLookupError:pass
                    try:child.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        try:os.killpg(child.pid,9)
                        except ProcessLookupError:pass
                        child.wait(timeout=3)
                status=child.wait(timeout=1)
        finally:
            selector.close()
            if child:
                child.stdout.close();child.stderr.close()
            for f in files:f.close()
        row=dict(command=args,exit=status,refusal=reason,started_monotonic_ns=started,
            finished_monotonic_ns=time.monotonic_ns(),stdout=paths[0].name,stderr=paths[1].name,
            retained_bytes=counts,per_stream_limit=limit,budget='cleanup' if _cleanup else 'work')
        self.commands.append(row)
        assert len(self.commands)<=(256 if _cleanup else 200),'command count limit'
        write(self.output/'commands.json',self.commands)
        if check and (status!=0 or reason):raise ProfileFailure(str((status,reason)))
        return paths[0] if binary else paths[0].read_text().strip()

    def call(self,args,timeout=30,**kw):
        left=self.end-time.monotonic()
        if left<=0:raise ProfileFailure('work deadline')
        return self.collect(args,min(timeout,left),**kw)

    def create(self,kind,name,args,timeout=30):
        assert sum(k==kind for k,n in self.resources)<{'container':7,'volume':10,'network':1}[kind]
        self.resources.append((kind,name)) # reconcile ambiguous create by exact label
        return self.call(args,timeout=timeout)

    def tmpfs(self, role, size, inodes):
        # Podman --tmpfs rejects nr_inodes; the local volume driver passes
        # the exact kernel options. Rootless capability is separately probed.
        name=self.token+'-'+role
        return self.create('volume',name,['podman','volume','create','--label',self.label,
            '--opt','type=tmpfs','--opt','device=tmpfs',
            '--opt',f'o=size={size},nr_inodes={inodes}',name])

    def temporary_root(self, role):
        return self.tmpfs(role+'-tmp',67108864,4096)+':/tmp:rw'

    def cleanup(self):
        rows=[];deadline=time.monotonic()+60
        for kind,name in reversed(self.resources):
            try:
                left=deadline-time.monotonic()
                if left<=0:raise TimeoutError('cleanup deadline')
                text=self.collect(['podman',kind,'inspect',name],min(5,left),limit=128*1024,check=False,_cleanup=True)
                if self.commands[-1]['exit']!=0:
                    self.collect(['podman',kind,'exists',name],min(3,max(0.001,deadline-time.monotonic())),limit=1024,check=False,_cleanup=True)
                    rows.append(dict(kind=kind,name=name,status='absent' if self.commands[-1]['exit']==1 else 'UNKNOWN'));continue
                info=json.loads(text)[0]
                labels=info.get('Labels') or info.get('labels') or info.get('Config',{}).get('Labels') or {}
                if labels.get('io.kascada.kas80-capture')!=self.token:
                    rows.append(dict(kind=kind,name=name,status='FOREIGN preserved'));continue
                identity=info.get('Id') or info.get('id') or info.get('Name')
                if kind=='network' and any(r['kind']=='container' and r['status'] not in ('absent','removed') for r in rows):
                    rows.append(dict(kind=kind,name=name,status='PRESERVED container cleanup incomplete'));continue
                command=['podman',kind,'rm']+(['--force','--time','0'] if kind=='container' else [])+[identity]
                self.collect(command,min(8,max(0.001,deadline-time.monotonic())),limit=128*1024,check=False,_cleanup=True)
                row=self.commands[-1]
                rows.append(dict(kind=kind,name=name,identity=identity,exit=row['exit'],status='removed' if row['exit']==0 and not row['refusal'] else 'FAILED'))
            except (subprocess.TimeoutExpired,ValueError,OSError,TimeoutError,ProfileFailure) as error:
                rows.append(dict(kind=kind,name=name,status='UNKNOWN',error=type(error).__name__))
        write(self.output/'cleanup.json',rows)
        assert all(r['status'] in ('absent','removed') for r in rows),'cleanup incomplete'


class InfrastructureFailure(RuntimeError):
    pass


def run_profiles(java,flink,str_profile,guard):
    rows=[]
    selected=[('java',java),('flink-connector',flink),('str-patched',str_profile)]
    for index,(name,run) in enumerate(selected):
        try:guard()
        except Exception as error:
            rows.extend(dict(profile=n,status='UNRUN',reason='unsafe observer/infrastructure: '+type(error).__name__) for n,f in selected[index:])
            break
        try:
            run();rows.append(dict(profile=name,status='attempted successful'))
        except (ProfileFailure,AssertionError,OSError,ValueError) as error:
            rows.append(dict(profile=name,status='FAILED',error=type(error).__name__,reason=str(error)[:160]))
    return rows


def finalize(owned,result):
    write_error=cleanup_error=None
    try:
        try:write(owned.output/'result.json',result)
        except BaseException as error:write_error=error
    finally:
        try:owned.cleanup()
        except BaseException as error:cleanup_error=error
    if write_error and cleanup_error:
        raise RuntimeError('result write '+type(write_error).__name__+'; cleanup '+type(cleanup_error).__name__) from cleanup_error
    if write_error:raise write_error
    if cleanup_error:raise cleanup_error


def capture(output,include_str):
    assert os.environ.get('RUST_BUILD_QUEUE_HELD'),'shared queue required'
    output=output.resolve();output.mkdir(parents=True,exist_ok=False)
    owned=Owned(output);n=owned.token
    result=dict(status='INCOMPLETE',scope='reference request contract only',full_flink_job=False,frozen_str65_workload=False,
        profiles=[dict(profile=name,status='UNRUN',reason='unsafe infrastructure or prerequisite setup incomplete')
                  for name in ('java','flink-connector','str-patched')])
    try:
        pins=json.loads((EVIDENCE/'artifact-pins.json').read_text())
        for row in pins['jars']+pins['classes']+pins['scripts']+pins['str_capture_fixture']+[pins['str_binary'],pins['reference_rpk']]:
            assert sha(row['path'])==row['sha256']
        for row in pins['harness']:
            assert sha(ROOT/row['path'])==row['sha256']
        for image in [BROKER,FLINK,RUNTIME]:
            assert json.loads(owned.call(['podman','image','inspect',image]))[0]['Id']==image
        net=owned.create('network',n,['podman','network','create','--label',owned.label,n])
        metadata=owned.tmpfs('metadata',1048576,128)
        broker_data=owned.tmpfs('broker-data',2147483648,8192)
        broker=owned.create('container',n+'-broker',['podman','run','-d','--log-driver','none','--read-only','-v',owned.temporary_root('broker'),'--name',n+'-broker','--label',owned.label,'--network',net,'--network-alias','backend','-v',broker_data+':/var/lib/redpanda/data:rw','--entrypoint','/usr/bin/rpk',BROKER,'redpanda','start','--config=/tmp/redpanda.yaml','--mode=dev-container','--smp=1','--memory=512M','--reserve-memory=0M','--overprovisioned','--kafka-addr=0.0.0.0:9093','--advertise-kafka-addr=proxy:9092','--rpc-addr=0.0.0.0:33145','--advertise-rpc-addr=backend:33145'])
        # Broker writes live only in the exact owned finite tmpfs volumes.
        info=json.loads(owned.call(['podman','container','inspect',broker]))[0]
        assert len(info.get('Mounts',[]))==2
        assert all(m.get('Type')=='volume' and m.get('Name') in (broker_data,n+'-broker-tmp') for m in info['Mounts'])
        ready=False
        readiness=[]
        for _ in range(60):
            r=subprocess.run(['podman','exec',broker,'rpk','cluster','info','-X','brokers=localhost:9093'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=5)
            readiness.append(dict(exit=r.returncode,monotonic_ns=time.monotonic_ns()))
            write(output/'reference-readiness.json',readiness)
            if r.returncode==0:
                ready=True;break
            time.sleep(1)
        assert ready,'reference readiness'
        proxy=owned.create('container',n+'-proxy',['podman','run','-d','--log-driver','none','--read-only','-v',owned.temporary_root('proxy'),'--name',n+'-proxy','--label',owned.label,'--network',net,'--network-alias','proxy','--security-opt','label=disable','-v',str(output)+':/evidence:rw','-v',metadata+':/metadata:rw','-v',str(ROOT/'tools/compatibility/transaction_trace.py')+':/trace.py:ro','--entrypoint','python3',RUNTIME,'/trace.py','--output','/evidence/wire','--target-host','backend'])
        for topic in ['java-contract','flink-contract']:
            owned.call(['podman','exec',broker,'rpk','topic','create',topic,'-p','2','-r','1','-X','brokers=localhost:9093'])
        cp=pins['classpath']+os.pathsep+str(ARTIFACTS/'classes')
        def java(role,arguments):
            return owned.create('container',n+'-'+role,['podman','run','--log-driver','none','--read-only','-v',owned.temporary_root(role),'--name',n+'-'+role,'--label',owned.label,'--network',net,'--security-opt','label=disable','-v',str(ARTIFACTS)+':'+str(ARTIFACTS)+':ro','-v',metadata+':/metadata:rw','-v','/tmp/kascada-java3.4:/tmp/kascada-java3.4:ro','--entrypoint','java',FLINK,'-cp',cp,*arguments])
        def java_profile():
            java('java',['TransactionContract','proxy:9092','java-contract',n+'-java'])
        def flink_profile():
            identity=Path('/metadata/flink-identity')
            steps=[]
            try:
                java('flink-prepare',['FlinkTransactionContract','prepare','proxy:9092','flink-contract',n+'-flink',str(identity)])
                steps.append(dict(step='prepare',status='attempted successful'))
            except (ProfileFailure,AssertionError,OSError) as error:
                steps.extend([dict(step='prepare',status='FAILED',error=type(error).__name__),
                    dict(step='resume',status='UNRUN',reason='prepare failed'),dict(step='readback',status='UNRUN',reason='prepare failed')])
                write(output/'flink-steps.json',steps);raise
            for step,arguments in [('resume',['FlinkTransactionContract','resume','proxy:9092','flink-contract',n+'-flink',str(identity)]),('read',['TransactionContract','read-flink','proxy:9092','flink-contract'])]:
                try:
                    java('flink-'+step,arguments);steps.append(dict(step=step,status='attempted successful'))
                except (ProfileFailure,AssertionError,OSError) as error:
                    steps.append(dict(step=step,status='FAILED',error=type(error).__name__))
            write(output/'flink-steps.json',steps)
            if any(x['status']=='FAILED' for x in steps):raise ProfileFailure('connector step failure')
        def str_profile():
            if not include_str:raise ProfileFailure('not selected')
            fixture=ARTIFACTS/'str-four-record-fixture'
            case=Path('/case/str-before')
            pyarrow=Path('/home/jason/qa-evidence/str32-20261010-52391450/python-runtime')
            args=['podman','run','--log-driver','none','--read-only','-v',owned.temporary_root('str'),'--name',n+'-str','--label',owned.label,'--network',net,
                '--security-opt','label=disable','--memory','2G',
                '-v',owned.tmpfs('str-case',268435456,4096)+':/case:rw',
                '-v',str(PIN)+':'+str(PIN)+':ro',
                '-v',str(ARTIFACTS)+':'+str(ARTIFACTS)+':ro',
                '-v',str(STR/'baseline-cp2-attempt1')+':/runner/baseline:ro',
                '-v',str(pyarrow)+':'+str(pyarrow)+':ro',
                '-e','RUST_BUILD_QUEUE_HELD='+os.environ['RUST_BUILD_QUEUE_HELD'],
                '-e','PYTHONDONTWRITEBYTECODE=1','-e','PYTHONPATH='+str(pyarrow),
                '-e','LD_LIBRARY_PATH='+str(PIN/'package/lib'),
                '--entrypoint','python3',RUNTIME,'-c','import time; time.sleep(840)']
            inner=['podman','exec',n+'-str','python3',str(ARTIFACTS/SCRIPTS[0]),
                '--binary',pins['str_binary']['path'],'--helper',str(ARTIFACTS/SCRIPTS[1]),
                '--baseline','/runner/baseline','--case',str(case),'--rpk',pins['reference_rpk']['path'],
                '--namespace','str146-'+n,'--checkpoint-seconds','2','--backend','memory',
                '--scenario','before','--fixture',str(fixture),'--broker','proxy:9092']
            # Unmodified inner supervisor controls worker SIGKILL/recovery and its
            # own independent output oracle; container finally bounds descendants.
            args.insert(2,'-d')
            owned.create('container',n+'-str',args)
            try:
                owned.call(inner,timeout=240)
                actual=json.loads(owned.call(['podman','exec',n+'-str','cat',str(case/'result.json')]))
            finally:
                owned.call(['podman','cp',n+'-str:/case/.','-'],timeout=30,limit=272*1024*1024,binary=True)
            assert actual['status']=='passed' and actual['cleanup']['complete']
            result['str_four_record_capture']=actual

        def observer_guard():
            info=json.loads(owned.call(['podman','container','inspect',proxy]))[0]
            if info['State']['Status']!='running':raise InfrastructureFailure('observer exited; independent capture unsafe')
        result['profiles']=run_profiles(java_profile,flink_profile,str_profile,observer_guard)
        write(output/'profiles.json',result['profiles'])
        owned.call(['podman','stop','--time','10',proxy])
        state=json.loads((output/'wire/result.json').read_text())
        assert state['status']=='CAPTURED_REQUIRES_AUDIT',state
        from transaction_trace import audit
        write(output/'wire-decoded.json',audit(output/'wire'))
        result['status']='CAPTURED_REQUIRES_AUDIT' if all(p['status']=='attempted successful' for p in result['profiles']) else 'PROFILE_FAILURES_CAPTURED'
    finally:
        try:write(output/'profiles.json',result['profiles'])
        finally:finalize(owned,result)
    if result['status']!='CAPTURED_REQUIRES_AUDIT':raise ProfileFailure('selected profile inventory has nonpasses')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--prepare',action='store_true')
    p.add_argument('--capture',type=Path)
    p.add_argument('--include-str',action='store_true')
    a=p.parse_args()
    assert a.prepare != bool(a.capture),'select prepare OR capture'
    def interrupted(signum,frame):
        raise SystemExit(128+signum)
    for sig in (signal.SIGTERM,signal.SIGINT):signal.signal(sig,interrupted)
    if a.prepare:prepare()
    else:capture(a.capture,a.include_str)
