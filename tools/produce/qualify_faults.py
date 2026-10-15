#!/usr/bin/env python3
"""Finite KAS-23 actual Java ACK/fault/readback composition using the existing observer."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import selectors
import signal
import struct
import subprocess
import time
import uuid
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("produce_observer", Path(__file__).with_name("run.py"))
observer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(observer)
ROOT = observer.REPO
CHILD = "bootstrap::tests::readback_tests::kafka_readback_qualification_child"

def marker(process, text, output, timeout=40):
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    collected = bytearray(getattr(process, "marker_pending", b""))
    process.marker_pending = b""
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if text.encode() in collected:
                end = collected.find(b"\n", collected.index(text.encode()))
                if end >= 0:
                    process.marker_pending = bytes(collected[end + 1:])
                    observed = bytes(collected[:end + 1]).decode()
                    observer.persist(output / "child-events.jsonl", dict(marker=text, stdout=observed))
                    return observed
            if selector.select(timeout=.1):
                block = os.read(process.stdout.fileno(), 65536)
                collected.extend(block)
                if len(collected)>1024*1024:
                    raise ValueError("bounded child marker output exceeded")
            if process.poll() is not None:
                raise AssertionError(f"child exited {process.returncode}: {collected.decode()} {process.stderr.read().decode()}")
        raise TimeoutError(text)
    finally:
        selector.close()

def definition(path, root, backend, proxy, phase):
    path.write_text(f"""mode {'format' if phase == 'fresh' else 'existing'}
root {root}
identity 0000000000000000000000000000000b 00000000000000000000000000000016 00000000000000000000000000000021 9
internal 0000000000000000000000000000002c
topic produce-coordinators 0000000000000000000000000000002c 01010101010101010101010101010101 2 100 1048576 16777216 3600000
topic produce-events 00000000000000000000000000000037 02020202020202020202020202020202 2 100 1048576 16777216 3600000
listener produce 127.0.0.1:{backend} 127.0.0.1 {proxy.port}
""")

def start(args, path, fault, output):
    env = os.environ.copy()
    env["KASCADA_TEST_DRIVER"] = args.driver
    env["KASCADA_READBACK_CHILD_DEFINITION"] = str(path)
    env.pop("KASCADA_READBACK_CHILD_FAULT", None)
    if fault:
        env["KASCADA_READBACK_CHILD_FAULT"] = fault
    command = [args.test_binary, "--exact", CHILD, "--nocapture", "--test-threads=1"]
    if getattr(args, "container", None):
        process = args.container_process
        if getattr(args, "container_started_child", False):
            process.stdin.write(("restart" + (" " + fault if fault else "") + "\n").encode()); process.stdin.flush()
        args.container_started_child = True
        marker(process, "Kafka discovery ready", output)
        return process
    process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
    observer.persist(output / "commands.jsonl", dict(command=command, driver=args.driver, definition=str(path), fault=fault))
    try:
        marker(process, "Kafka discovery ready", output)
        return process
    except BaseException:
        if process.poll() is None: process.kill()
        stdout, stderr = process.communicate(timeout=30)
        observer.persist(output / "exits.jsonl", dict(phase="startup-failed", exit=process.returncode, stdout=stdout.decode(), stderr=stderr.decode()))
        raise

def stop(process, output, phase, kill=False):
    if kill:
        process.kill()
    else:
        process.stdin.write(b"stop\n");process.stdin.flush()
    if getattr(process, "container_child", False) and not kill:
        text = marker(process, "CHILD_EXIT 0", output)
        observer.persist(output / "exits.jsonl", dict(phase=phase, exit=0, killed=False, stdout=text, stderr=""))
        return
    stdout, stderr = process.communicate(timeout=30)
    observer.persist(output / "exits.jsonl", dict(phase=phase, exit=process.returncode, killed=kill, stdout=stdout.decode(), stderr=stderr.decode()))
    assert process.returncode == (-signal.SIGKILL if kill else 0), stderr.decode()

def produce(args, proxy, ledger, sources, name, timestamp=1000, expect_failure=False):
    before = len(proxy.captured)
    command = ["java", "-cp", args.jars, str(ROOT / "tools/produce/Produce.java"), f"127.0.0.1:{proxy.port}", args.codec, "all", "1", str(args.payload_bytes), str(timestamp)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=30)
    observer.persist(args.output / "clients.jsonl", dict(operation=name, command=command, exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
    callbacks = [json.loads(line[4:]) for line in result.stdout.splitlines() if line.startswith("ACK ")]
    errors = observer.record_observations(args.output, name, "java", args.codec, "all", proxy.captured[before:], callbacks, ledger, sources)
    if expect_failure:
        assert result.returncode != 0 and not callbacks, "lost response must not yield delivery success"
        assert errors and len(proxy.captured[before:]) == 2
    else:
        assert result.returncode == 0 and not errors and len(callbacks) == 6, (result.stderr, errors)


def case(args, name, fault):
    args.output.mkdir()
    root = args.output / "broker"; root.mkdir()
    ledger, sources = [], {}
    expected = 3
    process = None
    backend = observer.free_port();proxy = observer.Proxy(backend)
    path = args.output / "definition.txt"
    try:
        definition(path, root.resolve(), backend, proxy, "fresh")
        process = start(args, path, fault, args.output)
        produce(args, proxy, ledger, sources, "before-fault")
        assert len(ledger) == 2
        if fault:
            command = fault.split(':')[0]
            process.stdin.write((command + "\n").encode());process.stdin.flush()
            marker(process, "FAULT_RESULT", args.output)
        if name == "lost":
            proxy.drop_produce_reply = True
            produce(args, proxy, ledger, sources, "lost-response", 2000, True)
            assert len(ledger) == 2, "unknown outcomes cannot become ACK receipts"
            expected = 6
        stop(process, args.output, "fault", kill=name in ("lost", "short-tail"));process = None
    finally:
        if process is not None and process.poll() is None:
            process.kill();stdout,stderr=process.communicate(timeout=30)
            observer.persist(args.output / "exits.jsonl", dict(phase="cleanup",exit=process.returncode,stdout=stdout.decode(),stderr=stderr.decode()))
        proxy.close()
    if name == "short-tail":
        active = root / "topic-00000000000000000000000000000037-partition-0000000000" / "segment-0000000000000001.log"
        before = active.read_bytes()
        with active.open("ab") as file:file.write(b"KF");file.flush();os.fsync(file.fileno())
        observer.persist(args.output / "mutations.jsonl", dict(kind="stopped-fixture-short-tail-after-SIGKILL", before_sha256=observer.sha(before), after_sha256=observer.sha(active.read_bytes())))
    backend = observer.free_port();proxy = observer.Proxy(backend,512)
    try:
        definition(path, root.resolve(), backend, proxy, "restart")
        process = start(args, path, None, args.output)
        args.current_epoch=1;args.continued_from=expected
        observer.verify_client(args, proxy, expected, "after-fault-recovery")
        produce(args,proxy,ledger,sources,"continued-append",1000*(expected//3+1))
        expected += 3
        observer.verify_client(args,proxy,expected,"continued-append-readback")
        assert len(ledger)==4
        stop(process, args.output, "recovery");process=None
    finally:
        if process is not None and process.poll() is None:
            process.kill();stdout,stderr=process.communicate(timeout=30)
            observer.persist(args.output / "exits.jsonl", dict(phase="recovery-cleanup",exit=process.returncode,stdout=stdout.decode(),stderr=stderr.decode()))
        proxy.close()
    observer.verify(args, root, ledger, sources, args.output)
    return dict(name=name, codec=args.codec, observed_batches=len(ledger), retained_offsets=expected, exit=0)

# The broker is spawned by the primary container process, never podman exec.
# Staying alive between children preserves the same mounted tmpfs and root.
SUPERVISOR = r"""
import json, os, pathlib, subprocess, sys
root = pathlib.Path('/sys/fs/cgroup')
limits = {p: (root / p).read_text().strip() for p in ('cpu.max', 'memory.max')}
membership = pathlib.Path('/proc/self/cgroup').read_text().strip()
assert membership == '0::/', membership
assert limits == {'cpu.max': '100000 100000', 'memory.max': '805306368'}, limits
mounts = pathlib.Path('/proc/self/mountinfo').read_text()
print('PRIMARY_LIMITS ' + json.dumps(dict(membership=membership, mountinfo=mounts, **limits)), flush=True)
runtime = subprocess.run(['ldd', '/testlib'], capture_output=True, text=True, check=True).stdout
assert 'not found' not in runtime, runtime
print('PRIMARY_RUNTIME ' + json.dumps(dict(ldd=runtime)), flush=True)
pathlib.Path('/enospc/broker').mkdir()
while True:
 child = subprocess.Popen(['/testlib', '--exact',
  'bootstrap::tests::readback_tests::kafka_readback_qualification_child',
  '--nocapture', '--test-threads=1'], stdin=sys.stdin)
 code = child.wait()
 print('CHILD_EXIT ' + str(code), flush=True)
 if code != 0: sys.exit(code)
 os.environ.pop('KASCADA_READBACK_CHILD_FAULT', None)
 command = sys.stdin.readline()
 if not command: break
 parts = command.strip().split()
 assert parts and parts[0] == 'restart' and len(parts) <= 2, repr(command)
 if len(parts) == 2:
  assert parts[1] == 'enospc:0'
  os.environ['KASCADA_READBACK_CHILD_FAULT'] = parts[1]
"""

IMAGE = "414a398990af718f018ff9c23cea0e7489b7986eb54f2b1d7cc874c99ebc7364"
FILL = r"""
import json, os
root='/enospc'; v=os.statvfs(root)
assert v.f_blocks*v.f_frsize==4*1024*1024
written=0
with open(root+'/qualification-filler','xb',buffering=0) as file:
 while True:
  assert written<=4*1024*1024
  try:written+=file.write(b'f'*65536)
  except OSError as e:
   assert e.errno==28
   print(json.dumps(dict(fill_errno=e.errno,bytes_written=written,tmpfs_bytes=v.f_blocks*v.f_frsize)),flush=True)
   break
"""

def control(args, command):
    result=subprocess.run(command,capture_output=True,text=True,timeout=30)
    observer.persist(args.output/'container-commands.jsonl',dict(command=command,exit=result.returncode,stdout=result.stdout,stderr=result.stderr))
    assert result.returncode==0, result.stderr
    return result.stdout

def enospc(args):
    args.output.mkdir()
    args.payload_bytes=16384
    name='kascada-kas23-'+uuid.uuid4().hex[:12]
    args.container=name
    backend=observer.free_port()
    argv=['podman','create','--interactive','--pull=never','--name',name,'--label','io.kascada.kas23-owner='+name,
          '--publish',f'127.0.0.1:{backend}:{backend}','--cgroupns=private','--cpus=1','--memory=768m','--security-opt','label=disable',
          '--tmpfs','/enospc:rw,size=4m','-v',str(Path(args.test_binary).resolve())+':/testlib:ro',
          '-v',str(args.output.resolve())+':/evidence:rw']
    if args.driver=='native':argv+=['--security-opt','seccomp='+str(ROOT/'docs/evidence/kas-3/seccomp-io-uring.json')]
    argv += ['-e','KASCADA_TEST_DRIVER='+args.driver, '-e','KASCADA_READBACK_CHILD_DEFINITION=/evidence/definition.txt', '-e','KASCADA_READBACK_CHILD_FAULT=enospc:0', IMAGE,'python3','-u','-c',SUPERVISOR]
    process=None;proxy=None;ledger=[];sources={}
    try:
        control(args,argv)
        metadata=json.loads(control(args,['podman','inspect',name]))[0]
        assert metadata['Config']['Labels']['io.kascada.kas23-owner']==name
        proxy=observer.Proxy(backend)
        path=args.output/'definition.txt';definition(path,'/enospc/broker',backend,proxy,'fresh')
        path.write_text(path.read_text().replace(f'listener produce 127.0.0.1:{backend}',f'listener produce 0.0.0.0:{backend}'))
        args.container_process=subprocess.Popen(['podman','start','--attach','--interactive',name],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        args.container_process.container_child=True
        process=args.container_process
        marker(process,'PRIMARY_LIMITS',args.output)
        marker(process,'PRIMARY_RUNTIME',args.output)
        control(args,['podman','exec',name,'python3','-c',"import pathlib,json;print(json.dumps({p:pathlib.Path('/sys/fs/cgroup/'+p).read_text() for p in ['cpu.max','memory.max']}))"])
        process=start(args,path,'enospc:0',args.output)
        produce(args,proxy,ledger,sources,'before-enospc')
        assert len(ledger)==2
        control(args,['podman','exec',name,'python3','-c',FILL])
        produce(args,proxy,ledger,sources,'actual-enospc',2000,True)
        assert len(ledger)==2
        assert all(row['error']==56 for row in proxy.captured[-2:]),'actual storage refusal must remain truthful'
        process.stdin.write(b'errno\n');process.stdin.flush()
        text=marker(process,'WRITE_ERRNO',args.output)
        assert 'WRITE_ERRNO Some(28)' in text,'actual canonical WriteAt ENOSPC required'
        control(args,['podman','exec',name,'rm','/enospc/qualification-filler'])
        stop(process,args.output,'enospc');process=None
        proxy.close();proxy=None
        proxy=observer.Proxy(backend,512)
        definition(path,'/enospc/broker',backend,proxy,'restart')
        path.write_text(path.read_text().replace(f'listener produce 127.0.0.1:{backend}',f'listener produce 0.0.0.0:{backend}'))
        process=start(args,path,None,args.output)
        observer.verify_client(args,proxy,3,'after-real-enospc-recovery')
        stop(process,args.output,'enospc-recovery');process=None
        proxy.close();proxy=None
        control(args,['podman','cp',name+':/enospc/broker',str(args.output/'broker')])
        observer.verify(args,args.output/'broker',ledger,sources,args.output)
        control(args,['podman','exec',name,'python3','-c',"import pathlib,json;print(json.dumps({p:pathlib.Path('/sys/fs/cgroup/'+p).read_text() for p in ['memory.peak','memory.events']}))"])
        return dict(name='enospc',codec=args.codec,observed_batches=2,retained_offsets=3,exit=0)
    finally:
        if proxy is not None:proxy.close()
        # Remove the owned container before waiting on attach: removal closes
        # every broker child even when startup or stdin shutdown failed.
        removed=subprocess.run(['podman','rm','--force',name],capture_output=True,text=True,timeout=30)
        observer.persist(args.output/'container-commands.jsonl',dict(command=['podman','rm','--force',name],exit=removed.returncode,stdout=removed.stdout,stderr=removed.stderr))
        primary=getattr(args,'container_process',None)
        if primary is not None:
            try:
                stdout,stderr=primary.communicate(timeout=30)
            except subprocess.TimeoutExpired:
                primary.kill();stdout,stderr=primary.communicate(timeout=30)
            observer.persist(args.output/'exits.jsonl',dict(phase='primary-cleanup',exit=primary.returncode,stdout=stdout.decode(),stderr=stderr.decode()))
        exists=subprocess.run(['podman','container','exists',name],capture_output=True,text=True,timeout=30)
        observer.persist(args.output/'container-commands.jsonl',dict(command=['podman','container','exists',name],exit=exists.returncode,stdout=exists.stdout,stderr=exists.stderr))
        assert removed.returncode==0 and exists.returncode==1,'owned container cleanup'


def validate_receipt(args):
    receipt = json.loads(args.artifact_receipt.read_text())
    artifact = str(Path(args.test_binary).resolve())
    assert receipt['artifacts'][artifact] == observer.sha(Path(artifact).read_bytes()), 'artifact receipt mismatch'
    source_root = args.artifact_source_root.resolve()
    for path, expected in receipt['source_sha256'].items():
        source = (source_root / path).resolve()
        assert source.is_relative_to(source_root), 'source receipt traversal'
        assert observer.sha(source.read_bytes()) == expected, 'source receipt mismatch: ' + path
    observer.persist(args.output / 'artifact-receipt.jsonl', dict(
        artifact=artifact, artifact_sha256=receipt['artifacts'][artifact],
        receipt=str(args.artifact_receipt.resolve()), receipt_sha256=observer.sha(args.artifact_receipt.read_bytes()),
        source_root=str(source_root), source_sha256=receipt['source_sha256'], base=receipt['base']))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--test-binary',required=True)
    parser.add_argument('--artifact-receipt',type=Path,required=True)
    parser.add_argument('--artifact-source-root',type=Path,default=ROOT)
    parser.add_argument('--jars',required=True)
    parser.add_argument('--driver',choices=('native','polling'),required=True)
    parser.add_argument('--enospc-only',action='store_true',help='run owned4MiB tmpfs with current test artifact and pinned container runtime')
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();args.output.mkdir(exist_ok=False)
    validate_receipt(args)
    args.payload_bytes=2048
    inventory=[]
    scenarios=[('lost',None),('short-tail',None)]+[(f'{kind}-{stage}',f'{kind}:{stage}') for kind in ('checkpoint','roll') for stage in range(3)]
    if args.enospc_only:scenarios=[('enospc',None)]
    for codec in ('none','lz4'):
        for name,fault in scenarios:
            local=SimpleNamespace(**vars(args));local.codec=codec;local.output=args.output / (codec+'-'+name)
            try:row=enospc(local) if name=='enospc' else case(local,name,fault)
            except Exception as error:row=dict(name=name,codec=codec,exit=1,error=repr(error))
            inventory.append(row);(args.output/'inventory.json').write_text(json.dumps(inventory,indent=2)+'\n');print(args.driver,codec,name,row['exit'],row.get('error',''),flush=True)
    raise SystemExit(1 if any(row['exit'] for row in inventory) else 0)
if __name__=='__main__':main()
