#!/usr/bin/env python3
"""Run an isolated KAS-3 binary under explicit cgroup limits and sample resources."""
import argparse
import hashlib
import json
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent/'benchmark'))
from sample_resources import sample

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backend', choices=['compio','tokio'], required=True)
    parser.add_argument('--driver', choices=['io-uring','poll'], default='io-uring')
    parser.add_argument('--scenario', default='all')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--binary', type=Path, default=ROOT/'tools/runtime-probe/target/x86_64-unknown-linux-musl/release/kascada-runtime-probe')
    parser.add_argument('--image', default='414a398990af')
    parser.add_argument('--seccomp', type=Path)
    parser.add_argument('--cpus', type=float, default=1)
    parser.add_argument('--memory', default='768m')
    parser.add_argument('--duration-seconds', type=int, default=30)
    parser.add_argument('--timeout-seconds', type=int, default=300)
    parser.add_argument('--affinity')
    args = parser.parse_args()
    args.output = args.output.resolve()
    if args.output.exists() or not args.binary.is_file() or not 0 < args.cpus <= 2 or not 1 <= args.duration_seconds <= 60 or not 30 <= args.timeout_seconds <= 600:
        parser.error('new output, existing binary and bounded CPU/duration/deadline required')
    args.output.mkdir(parents=True)
    data = args.output/'fixture'
    data.mkdir()
    name = 'kascada-kas3-' + uuid.uuid4().hex[:8]
    label = 'io.kascada.kas3-owner='+name
    image = subprocess.check_output(['podman','image','inspect',args.image,'--format','{{.Id}}'],text=True,timeout=15).strip()
    argv = ['podman','run','--pull=never','--name',name,'--label',label,'--network=none',
            '--cpus='+str(args.cpus),'--memory='+args.memory,'--security-opt=label=disable',
            '-v',str(args.binary.resolve())+':/tmp/kas3-probe:ro',
            '-v',str(data)+':/evidence:rw']
    if args.seccomp:
        argv += ['--security-opt','seccomp='+str(args.seccomp.resolve())]
    argv += [image,'/tmp/kas3-probe','--backend',args.backend,'--driver',args.driver,
             '--scenario',args.scenario,'--duration-seconds',str(args.duration_seconds),
             '--data-dir','/evidence/data','--output','/evidence/result.json']
    if args.affinity:
        argv += ['--affinity',args.affinity]
    manifest = {'command':argv,'binary_sha256':hashlib.sha256(args.binary.read_bytes()).hexdigest(),
                'image_id':image,'host_load_initial':Path('/proc/loadavg').read_text().strip(),
                'start_unix_ns':time.time_ns(),'sample_delay_seconds':.5,
                'scope':'Opaque real TCP/file I/O runtime experiment; no Kafka or power-loss claim.'}
    if args.seccomp:
        manifest['seccomp_sha256'] = hashlib.sha256(args.seccomp.read_bytes()).hexdigest()
    (args.output/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    stopped = threading.Event()
    process = None
    def interrupt(signum, frame):
        raise SystemExit(128+signum)
    signal.signal(signal.SIGTERM,interrupt)
    signal.signal(signal.SIGINT,interrupt)
    def collect():
        with (args.output/'resources.jsonl').open('w',buffering=1) as handle:
            while not stopped.is_set():
                try:
                    row = sample(name)
                except Exception as exc:
                    row = {'time_unix_ns':time.time_ns(),'sample_error':type(exc).__name__}
                handle.write(json.dumps(row)+'\n')
                stopped.wait(.5)
    collector = threading.Thread(target=collect,daemon=True)
    cleanup = {'errors':[]}
    try:
        with (args.output/'stdout.txt').open('w') as stdout, (args.output/'stderr.txt').open('w') as stderr:
            process = subprocess.Popen(argv,stdout=stdout,stderr=stderr)
            collector.start()
            try:
                code = process.wait(timeout=args.timeout_seconds)
                result = {'exit_code':code,'timed_out':False}
            except subprocess.TimeoutExpired:
                result = {'exit_code':None,'timed_out':True,
                          'note':'External watchdog failure; not graceful shutdown evidence.'}
            if not result['timed_out'] and result['exit_code'] == 0:
                try:
                    report = json.loads((data/'result.json').read_text())
                    phases = report['phases']
                    valid = (report.get('pass') is True and report['config']['backend'] == args.backend
                             and len(phases) == (9 if args.scenario == 'all' else 1)
                             and all(phase.get('pass') is True and phase['budget']['count'] == 0
                                     and phase['budget']['bytes'] == 0
                                     and phase['budget']['acquired'] == phase['budget']['released']
                                     and all(value is True for value in phase['checks'].values())
                                     for phase in phases))
                    verification = []
                    config = report['config']
                    expected_scenarios = ['normal','count_saturation','byte_saturation','oversized','fairness','slow','io_error','disconnect','shutdown'] if args.scenario == 'all' else [args.scenario.replace('-','_')]
                    valid &= [p['scenario'] for p in phases] == expected_scenarios
                    valid &= config['scenario'] == args.scenario.replace('-','_')
                    valid &= config['duration_seconds'] == args.duration_seconds
                    for phase in phases:
                        expected_driver = ('IoUring' if args.driver == 'io-uring' else 'Poll') if args.backend == 'compio' else 'tokio/current_thread'
                        valid &= expected_driver in phase['backend_actual']
                        valid &= bool(phase['checks']) and phase['ordered'] is True
                        valid &= phase['budget']['peak_count'] <= config['count_limit']
                        valid &= phase['budget']['peak_bytes'] <= config['byte_limit']
                        valid &= len(phase['partition_budgets']) == 4
                        valid &= all(b['count'] == 0 and b['bytes'] == 0 and b['acquired'] == b['released'] for b in phase['partition_budgets'])
                        directory = data/'data'/phase['scenario'].replace('_','')
                        hashes, total = [], 0
                        for partition in range(4):
                            digest = hashlib.sha256()
                            with (directory/f'partition-{partition}.log').open('rb') as handle:
                                while chunk := handle.read(65536):
                                    digest.update(chunk)
                                    total += len(chunk)
                            hashes.append(digest.hexdigest())
                        matched = hashes == phase['file_sha256'] and total == phase['file_bytes']
                        valid &= matched
                        verification.append({'scenario':phase['scenario'], 'sha256':hashes, 'bytes':total, 'matched':matched})
                    (args.output/'file-verification.json').write_text(json.dumps(verification,indent=2)+'\n')
                    result['independent_report_validation'] = valid
                except (OSError, ValueError, KeyError, TypeError):
                    result['independent_report_validation'] = False
                if not result['independent_report_validation']:
                    result['validation_error'] = 'No complete passing reconciled result JSON'
            result['end_unix_ns'] = time.time_ns()
            result['wall_seconds'] = (result['end_unix_ns']-manifest['start_unix_ns'])/1e9
            (args.output/'execution.json').write_text(json.dumps(result,indent=2)+'\n')
    finally:
        stopped.set()
        if collector.is_alive():
            collector.join(timeout=10)
            if collector.is_alive(): cleanup['errors'].append('sampler still alive')
        try:
            existence = subprocess.run(['podman','container','exists',name],timeout=15).returncode
            if existence not in (0,1):
                raise RuntimeError('container existence check failed: '+str(existence))
            exists = existence == 0
            if exists:
                info = json.loads(subprocess.check_output(['podman','inspect',name],timeout=15))[0]
                if info['Config']['Labels'].get('io.kascada.kas3-owner') != name:
                    raise RuntimeError('ownership label mismatch')
                (args.output/'final-state.json').write_text(json.dumps(info['State'],indent=2)+'\n')
                subprocess.run(['podman','rm','--force',name],check=True,capture_output=True,timeout=30)
            if process and process.poll() is None:
                process.wait(timeout=15)
        except Exception as exc:
            cleanup['errors'].append(str(exc))
        (args.output/'cleanup.json').write_text(json.dumps(cleanup,indent=2)+'\n')
    if cleanup['errors']:
        raise RuntimeError('cleanup failed: '+repr(cleanup['errors']))
    if result['timed_out'] or result['exit_code'] or result.get('independent_report_validation') is not True:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
