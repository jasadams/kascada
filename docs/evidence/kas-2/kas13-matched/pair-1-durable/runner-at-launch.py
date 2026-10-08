#!/usr/bin/env python3
"""Finite isolated baseline: strict delivery checks and explicit adverse outcomes."""
import argparse
import hashlib
import json
from pathlib import Path
import signal
import socket
import subprocess
import threading
import time
import urllib.request
import uuid

from sample_resources import sample

ROOT = Path(__file__).resolve().parents[2]
IMAGE = '075dbe36397d3a1c0a8e52764f1b835f7d0a1c71767bb917d3bbb5f25ec7ab54'


def clean(item, expected, verification_only=False):
    """Exit zero alone is not independent verification evidence."""
    result = item.get('result')
    if item.get('exit_code') != 0 or not isinstance(result, dict) or result.get('pass') is not True:
        return False
    verification = result.get('verification', {})
    if not isinstance(verification, dict):
        return False
    counts = verification.get('counts', {})
    if not isinstance(counts, dict):
        return False
    if not (verification.get('pass') is True and verification.get('scope_stable') is True
            and verification.get('missing') == 0 and counts.get('valid_unique') == expected
            and all(counts.get(key) == 0 for key in ('duplicate', 'unexpected', 'corrupt'))):
        return False
    if verification_only:
        return result.get('production') is None
    production = result.get('production', {})
    if not isinstance(production, dict):
        return False
    return (production.get('accepted') == expected and production.get('delivered') == expected
            and production.get('errors') == 0)


def text(value):
    return value.decode(errors='replace') if isinstance(value, bytes) else (value or '')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile', choices=['stock', 'durable'], required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--client', type=Path, default=ROOT/'tools/benchmark/client/target/release/kascada-kafka-probe')
    parser.add_argument('--repeat', type=int, default=3)
    parser.add_argument('--pressure', action='store_true')
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    if any(args.output.iterdir()) or not args.client.is_file() or not 1 <= args.repeat <= 10:
        parser.error('output must be empty, client must exist, repeat must be 1..10')
    prefix = 'kascada-kas2-' + args.profile + '-' + uuid.uuid4().hex[:8]
    token = 'io.kascada.kas2-owner=' + prefix
    broker, volume = prefix+'-broker', prefix+'-data'
    stop_sampler = threading.Event()
    phase, records, thread = 'startup', [], None
    def terminate(signum, frame):
        raise SystemExit(128+signum)
    signal.signal(signal.SIGTERM, terminate)
    def call(*argv, timeout=60):
        result = subprocess.run(['podman', *map(str,argv)], capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError('Podman command failed: '+str(argv[:3])+'\n'+result.stderr[-2000:])
        return result.stdout
    def rpk(*argv):
        return call('exec',broker,'rpk',*argv)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        port = sock.getsockname()[1]
    command = ['run','-d','--security-opt','label=disable','--label',token,'--name',broker,
               '--network',prefix,'--network-alias','redpanda','--cpus=1','--memory=768m',
               '-v',volume+':/var/lib/redpanda/data','-p',f'127.0.0.1:{port}:19092','-p','127.0.0.1::9644',
               IMAGE,'redpanda','start','--mode=dev-container','--smp=1','--memory=512M',
               '--reserve-memory=0M','--overprovisioned',
               '--kafka-addr=internal://0.0.0.0:9092,external://0.0.0.0:19092',
               '--advertise-kafka-addr=internal://redpanda:9092,external://127.0.0.1:'+str(port)]
    if args.profile == 'durable':
        command += ['--unsafe-bypass-fsync=false']
    admin_url = None
    def sampler():
        with (args.output/'resources.jsonl').open('w',buffering=1) as out:
            while not stop_sampler.is_set():
                try:
                    row = sample(broker)
                    row['phase'] = phase
                    out.write(json.dumps(row)+'\n')
                except Exception as exc:
                    out.write(json.dumps(dict(time_unix_ns=time.time_ns(),phase=phase,sample_error=type(exc).__name__))+'\n')
                stop_sampler.wait(.5)
    def refresh_admin():
        nonlocal admin_url
        info = json.loads(call('inspect',broker))[0]
        admin_url = 'http://127.0.0.1:'+info['NetworkSettings']['Ports']['9644/tcp'][0]['HostPort']
        return info
    def ready():
        end = time.monotonic()+60
        while time.monotonic()<end:
            try:
                with urllib.request.urlopen(admin_url+'/v1/status/ready',timeout=2) as response:
                    if response.status == 200:
                        return
            except OSError:
                time.sleep(.5)
        raise RuntimeError('Broker readiness timeout')
    def fresh(topic):
        rpk('topic','create',topic,'-p','3','-r','1')
        if args.profile == 'durable':
            rpk('topic','alter-config',topic,'--set','write.caching=false')
        (args.output/(topic+'-config.txt')).write_text(rpk('topic','describe',topic,'-c'))
    def run_client(label, argv, timeout=240):
        started = time.time_ns()
        try:
            result = subprocess.run(argv,capture_output=True,text=True,timeout=timeout)
            stdout, stderr, code = result.stdout,result.stderr,result.returncode
            timed_out = False
        except subprocess.TimeoutExpired as exc:
            stdout, stderr, code = text(exc.stdout),text(exc.stderr),124
            timed_out = True
        item = dict(label=label,command=argv,start_unix_ns=started,end_unix_ns=time.time_ns(),
                    exit_code=code,timed_out=timed_out,timeout_seconds=timeout)
        (args.output/(label+'-stdout.json')).write_text(stdout)
        (args.output/(label+'-stderr.txt')).write_text(stderr)
        try:
            item['result'] = json.loads(stdout)
        except ValueError:
            item['invalid_result'] = True
        records.append(item)
        (args.output/'results.json').write_text(json.dumps(records,indent=2)+'\n')
        return item
    def probe(label, mode, count, provision=True, timeout=240, **options):
        nonlocal phase
        phase = label
        topic = 'kas2-'+label
        if provision:
            fresh(topic)
        argv = [str(args.client),'--brokers',f'127.0.0.1:{port}','--topic',topic,
                '--run-id',prefix+'-'+label,'--mode',mode,'--records',str(count),
                '--payload-bytes','1024','--partitions','3','--compression','none' if mode=='serial' else 'lz4',
                '--linger-ms','5' if mode=='serial' else '100','--batch-size','1000000',
                '--max-inflight','10000','--max-queue-bytes','33554432']
        for key,value in options.items():
            flag='--'+key.replace('_','-')
            if flag in argv:
                argv[argv.index(flag)+1]=str(value)
            else:
                argv += [flag,str(value)]
        print(args.profile+': '+label,flush=True)
        return run_client(label,argv,timeout)
    def disk_alert_until(degraded):
        deadline=time.monotonic()+45
        last=[]
        while time.monotonic()<deadline:
            with urllib.request.urlopen(admin_url+'/public_metrics',timeout=3) as response:
                body=response.read(8*1024*1024).decode()
            last=[line for line in body.splitlines()
                  if line.startswith('redpanda_storage_disk_free_space_alert{')
                  or line.startswith('redpanda_storage_disk_free_space_alert ')]
            values=[float(line.rsplit(' ',1)[1]) for line in last]
            if values and all(value==2 if degraded else value==0 for value in values):
                return dict(time_unix_ns=time.time_ns(),metric_lines=last)
            time.sleep(1)
        raise RuntimeError('Expected node disk-space alert not reached: '+repr(last))
    cleanup_errors=[]
    try:
        (args.output/'runner-at-launch.py').write_bytes(Path(__file__).read_bytes())
        (args.output/'sampler-at-launch.py').write_bytes((ROOT/'tools/benchmark/sample_resources.py').read_bytes())
        call('network','create','--label',token,prefix)
        call('volume','create','--label',token,volume)
        start = time.monotonic()
        call(*command)
        info = refresh_admin()
        thread = threading.Thread(target=sampler,daemon=True)
        thread.start()
        ready()
        startup_ready_seconds = time.monotonic()-start
        if args.profile == 'durable':
            rpk('cluster','config','set','write_caching_default','false')
        pid = json.loads(call('inspect',broker))[0]['State']['Pid']
        manifest = dict(profile=args.profile,image_id=IMAGE,command=command,
            startup_ready_seconds=startup_ready_seconds,host_bootstrap=f'127.0.0.1:{port}',
            client_sha256=hashlib.sha256(args.client.read_bytes()).hexdigest(),
            runner_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            actual_process_argv=[v.decode() for v in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0') if v],
            storage=rpk('cluster','config','get','storage_min_free_bytes').strip(),
            write_caching_default=rpk('cluster','config','get','write_caching_default').strip(),
            sample_interval_seconds=.5,
            note='One core CPU quota, 768MiB cgroup, 512MiB broker heap; named disk-backed volume; shared developer host.')
        volume_info = json.loads(call('volume','inspect',volume))[0]
        fs = subprocess.run(['findmnt','--json','--target',volume_info['Mountpoint'],
                             '--output','TARGET,SOURCE,FSTYPE,OPTIONS'],
                            capture_output=True,text=True,timeout=10,check=True)
        manifest['volume'] = volume_info
        manifest['volume_filesystem'] = json.loads(fs.stdout)
        (args.output/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
        phase = 'idle'
        print(args.profile+': idle sample',flush=True)
        time.sleep(30)
        for repetition in range(args.repeat):
            for mode,count in [('serial',1000),('bulk',100000)]:
                item = probe(mode+'-'+str(repetition),mode,count)
                if not clean(item,count):
                    raise RuntimeError('Normal baseline failed independent verification: '+item['label'])
        skew = probe('skew-90','bulk',100000,skew=.9)
        if not clean(skew,100000):
            raise RuntimeError('Skew workload failed verification')
        before_restart = dict(
            apparent_bytes=int(call('exec',broker,'du','-sb','/var/lib/redpanda/data').split()[0]),
            allocated_bytes=int(call('exec',broker,'du','-s','-B1','/var/lib/redpanda/data').split()[0]))
        (args.output/'data-size-before-restart.json').write_text(json.dumps(before_restart,indent=2)+'\n')
        phase = 'restart'
        start = time.monotonic()
        call('restart','--time','5',broker)
        info = refresh_admin()
        ready()
        admin_ready_seconds = time.monotonic()-start
        # Preserve every attempt. Admin ready can precede partition recovery;
        # retry verification within a finite window without disguising failures.
        attempts=[]
        deadline = time.monotonic()+120
        for attempt in range(4):
            item = run_client('restart-verify-'+str(attempt),skew['command']+['--verify-only'],
                              timeout=max(1,min(65,deadline-time.monotonic())))
            attempts.append(item['label'])
            if clean(item,100000,True):
                break
            if time.monotonic()>=deadline:
                break
            time.sleep(2)
        restart = dict(admin_ready_seconds=admin_ready_seconds,total_verified_ready_seconds=time.monotonic()-start,
                       verification_exit_code=item['exit_code'],verification_pass=clean(item,100000,True),attempts=attempts,
                       note='Orderly process restart; readiness and verification measured separately; not power loss.')
        (args.output/'restart.json').write_text(json.dumps(restart,indent=2)+'\n')
        if not restart['verification_pass']:
            (args.output/'restart-broker-log.txt').write_text(call('logs',broker))
            raise RuntimeError('Restart verification failed; preserved stdout/stderr for each attempt')
        if args.pressure:
            stress_trials=[]
            for label,count in [('continuous-cpu-pressure',100000),('continuous-cpu-pressure-extended',300000)]:
                phase=label
                call('update','--cpus=.01',broker)
                cpu_start=time.monotonic()
                before_quota=sample(broker)
                try:
                    burst=probe(label,'bulk',count,timeout=150,max_inflight=1000,verify_timeout_secs=20)
                finally:
                    after_quota=sample(broker)
                    quota_wall=time.monotonic()-cpu_start
                    call('update','--cpus=1',broker)
                production=burst.get('result',{}).get('production') or {}
                active_seconds=production.get('elapsed_seconds')
                before_cpu=before_quota.get('cpu.stat',{})
                after_cpu=after_quota.get('cpu.stat',{})
                throttles=after_cpu.get('nr_throttled',0)-before_cpu.get('nr_throttled',0)
                usage=after_cpu.get('usage_usec',0)-before_cpu.get('usage_usec',0)
                qualified=(active_seconds is not None and active_seconds>=30 and throttles>0
                           and after_quota.get('cpu.max','').split()[0]=='1000')
                # The under-quota consumer may run out of its finite deadline.
                # Independently re-read after restoring quota; preserve both outcomes.
                phase=label+'-replay'
                replay=run_client(label+'-replay',burst['command']+['--verify-only'],timeout=120)
                entry=dict(quota_cores=.01,wall_seconds_under_quota=quota_wall,
                    continuous_production_seconds=active_seconds,qualified=qualified,
                    nr_throttled_delta=throttles,cpu_usage_usec_delta=usage,
                    observed_cpu_max=after_quota.get('cpu.max'),before=before_quota,after=after_quota,
                    trial=burst['label'],trial_exit_code=burst['exit_code'],record_cap=count,
                    client_wall_timeout_seconds=150,post_restore_replay_pass=clean(replay,count,True),
                    production_error_count=production.get('errors'),
                    qualification='Single bounded continuous producer burst then verification. >=30s production plus actual quota/throttling required; closed-loop demand, not capacity/open-loop offered-rate proof. Missing records after failed sends are not evidence of acknowledged broker loss.')
                stress_trials.append(entry)
                (args.output/'cpu-pressure.json').write_text(json.dumps(dict(trials=stress_trials,
                    total_record_cap=400000,qualified=any(x['qualified'] for x in stress_trials)),indent=2)+'\n')
                if qualified or active_seconds is None:
                    break
            phase='disk-admission'
            fresh('kas2-disk-rejected')
            before=rpk('cluster','config','get','storage_min_free_bytes').strip()
            high=2**60
            rpk('cluster','config','set','storage_min_free_bytes',str(high))
            try:
                degraded=disk_alert_until(True)
                # Local metric updates before Produce's cached frontend health.
                time.sleep(15)
                pressure=dict(before=before,temporary_threshold_bytes=high,node_disk_alert=degraded,cluster_health=rpk('cluster','health'),
                    note='Simulated low-free-space admission threshold; topic pre-created; no ENOSPC/disk-filling claim.')
                item=probe('disk-rejected','serial',1,provision=False,timeout=45)
                result=item.get('result',{})
                production=result.get('production') or {}
                rejected=(item['exit_code']==2 and not item.get('timed_out') and production.get('delivered')==0
                          and production.get('errors',0)>0 and result.get('verification',{}).get('missing')==1)
                pressure.update(probe_exit_code=item['exit_code'],expected_rejection_observed=rejected)
                (args.output/'disk-admission.json').write_text(json.dumps(pressure,indent=2)+'\n')
                if not rejected:
                    raise RuntimeError('Disk-admission probe did not demonstrate expected failed delivery')
            finally:
                rpk('cluster','config','set','storage_min_free_bytes',before)
                recovered=disk_alert_until(False)
                time.sleep(15)
                (args.output/'disk-recovery-health.json').write_text(json.dumps(recovered,indent=2)+'\n')
            if not clean(probe('disk-recovered','serial',1),1):
                raise RuntimeError('New producer failed after disk threshold restored')
            phase='post-pressure-replay'
            replay=run_client('post-pressure-replay',skew['command']+['--verify-only'],timeout=120)
            if not clean(replay,100000,True):
                raise RuntimeError('Previously acknowledged dataset failed post-pressure replay')
        phase='final'
        (args.output/'data-size.txt').write_text(call('exec',broker,'du','-sb','/var/lib/redpanda/data'))
        (args.output/'final-container.json').write_text(json.dumps({'state':json.loads(call('inspect',broker))[0]['State']},indent=2)+'\n')
        (args.output/'complete.json').write_text(json.dumps(dict(profile=args.profile,complete=True,time_unix_ns=time.time_ns()))+'\n')
    finally:
        stop_sampler.set()
        if thread:
            thread.join(timeout=10)
            if thread.is_alive():
                cleanup_errors.append('sampler did not stop within 10 seconds')
        for kind in ['container','volume','network']:
            try:
                if kind=='container':
                    owned=call('ps','-a','--filter','label='+token,'--format','{{.Names}}').splitlines()
                else:
                    owned=call(kind,'ls','--filter','label='+token,'--format','{{.Name}}').splitlines()
                for name in owned:
                    try:
                        if kind=='container':
                            call('rm','--force','--volumes',name)
                        else:
                            call(kind,'rm',name)
                    except Exception as exc:
                        cleanup_errors.append(str(exc))
            except Exception as exc:
                cleanup_errors.append(str(exc))
        (args.output/'cleanup.json').write_text(json.dumps(dict(errors=cleanup_errors))+'\n')
        if cleanup_errors:
            raise RuntimeError('Cleanup failures: '+repr(cleanup_errors))


if __name__=='__main__':
    main()
