#!/usr/bin/env python3
"""Run canonical append/readback and foundation regressions in an owned limited container."""
import argparse
import hashlib
import json
import os
import signal
from pathlib import Path
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[1]
IMAGE = '414a398990af718f018ff9c23cea0e7489b7986eb54f2b1d7cc874c99ebc7364'
INNER = r'''
import json, os, pathlib, subprocess, sys
limits={'driver':os.environ['KASCADA_TEST_DRIVER'],
 'cpu_max':pathlib.Path('/sys/fs/cgroup/cpu.max').read_text().strip(),
 'memory_max':pathlib.Path('/sys/fs/cgroup/memory.max').read_text().strip()}
selected=os.environ.get('KASCADA_APPEND_TEST_FILTER')
if selected:
 root=os.environ['KASCADA_APPEND_ENOSPC_ROOT']
 v=os.statvfs(root)
 limits.update(enospc_root=root,tmpfs_bytes=v.f_blocks*v.f_frsize,test_filter=selected)
print(json.dumps(limits),flush=True)
failed=False
for name in sys.argv[1:]:
 print('CONTRACT '+name,flush=True)
 argv=['/contracts/'+name]
 if selected: argv += [selected,'--exact']
 argv += ['--test-threads=1']
 result=subprocess.run(argv,timeout=45,capture_output=bool(selected),text=bool(selected))
 if selected:
  print(result.stdout,end='',flush=True)
  print(result.stderr,end='',file=sys.stderr,flush=True)
  if 'test result: ok. 1 passed' not in result.stdout: failed=True
 failed=failed or result.returncode!=0
usage={'memory_peak':pathlib.Path('/sys/fs/cgroup/memory.peak').read_text().strip(),
       'memory_events':dict(line.split() for line in pathlib.Path('/sys/fs/cgroup/memory.events').read_text().splitlines())}
print(json.dumps({'qualification_usage':usage}),flush=True)
sys.exit(1 if failed else 0)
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
    parser.add_argument('--ticket', choices=['kas16', 'kas17'], default='kas16',
                        help='evidence owner for append/checkpoint regression qualification')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--memory-mib', type=int, choices=[768, 1024], required=True)
    parser.add_argument('--artifact', type=Path, action='append', required=True)
    parser.add_argument('--enospc-test', help='exact opt-in ENOSPC lib test in its own 2MiB tmpfs container')
    args = parser.parse_args()
    if args.output.exists() or not args.artifact or any(not p.is_file() for p in args.artifact):
        parser.error('requires a new output directory and built static test artifacts')
    if args.enospc_test and len(args.artifact) != 1:
        parser.error('ENOSPC mode requires exactly one static lib artifact')
    names = [p.name for p in args.artifact]
    if len(set(names)) != len(names) or len({p.resolve().parent for p in args.artifact}) != 1:
        parser.error('artifacts must have unique names in one build directory')
    args.output.mkdir(parents=True)
    artifacts = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in args.artifact}
    artifact_types = {}
    for path in args.artifact:
        result = call(['file', str(path.resolve())])
        if result.returncode or not any(word in result.stdout for word in ['statically linked', 'static-pie linked']):
            parser.error('all test artifacts must be static MUSL binaries')
        artifact_types[path.name] = result.stdout.strip()
    def source_hashes():
        sources = [*ROOT.glob('src/**/*.rs'), *ROOT.glob('tests/**/*.rs'),
                   *ROOT.glob('tests/fixtures/**/*'),
                   *ROOT.glob('vendor/**/*.rs'),
                   *ROOT.glob('vendor/**/Cargo.toml'),
                   *ROOT.glob('vendor/**/README*'),
                   *ROOT.glob('tools/*.py'), *ROOT.glob('tools/codec-fixtures/**/*'),
                   ROOT/'Cargo.toml', ROOT/'Cargo.lock', ROOT/'rust-toolchain.toml',
                   ROOT/'docs/evidence/kas-3/seccomp-io-uring.json',
                   *ROOT.glob('.cargo/*')]
        sources = sorted({p for p in sources if p.is_file() and '__pycache__' not in p.parts})
        return {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sources}
    hashes = source_hashes()
    label = 'io.kascada.' + args.ticket + '-append-owner'
    name = 'kascada-' + args.ticket + '-append-' + uuid.uuid4().hex[:12]
    argv = ['podman', 'create', '--pull=never', '--name', name, '--label', label+'='+name,
            '--network=none', '--cpus=1', '--memory='+str(args.memory_mib)+'m', '--security-opt=label=disable',
            '-e', 'KASCADA_TEST_DRIVER='+args.driver,
            '-v', str(args.artifact[0].resolve().parent)+':/contracts:ro']
    if args.enospc_test:
        argv += ['--tmpfs', '/enospc:rw,size=2m',
                 '-e', 'KASCADA_APPEND_ENOSPC_ROOT=/enospc',
                 '-e', 'KASCADA_APPEND_TEST_FILTER='+args.enospc_test]
    if args.driver == 'native':
        argv += ['--security-opt', 'seccomp='+str(ROOT/'docs/evidence/kas-3/seccomp-io-uring.json')]
    argv += [IMAGE, 'python3', '-c', INNER, *names]
    record = {'command': argv, 'source_sha256_at_execution': hashes, 'artifact_sha256': artifacts, 'artifact_file_types': artifact_types,
              'provenance': 'Build commands and frozen source hashes are recorded separately in verification.json.',
              'scope': 'Canonical append/checkpoint actor, committed readback, fault fixtures and foundation regressions; below Kafka Serving/Arcstream, no restart recovery, physical power-loss or throughput claim.'}
    try:
        created = call(argv)
        record['create'] = {'exit':created.returncode, 'stdout':created.stdout, 'stderr':created.stderr}
        if created.returncode:
            raise RuntimeError('container creation failed')
        inspected = call(['podman', 'inspect', name])
        metadata = json.loads(inspected.stdout)[0]
        if inspected.returncode or metadata['Config']['Labels'].get(label) != name:
            raise RuntimeError('owned container identity verification failed')
        record['container_id'] = metadata['Id']
        run = call(['podman', 'start', '-a', name], timeout=45 * len(names) + 30)
        (args.output/'stdout.txt').write_text(run.stdout)
        (args.output/'stderr.txt').write_text(run.stderr)
        record['exit'] = run.returncode
        limits = json.loads(run.stdout.splitlines()[0])
        expected = {'driver':args.driver, 'cpu_max':'100000 100000', 'memory_max':str(args.memory_mib*1024*1024)}
        if args.enospc_test:
            expected.update(enospc_root='/enospc', tmpfs_bytes=2*1024*1024, test_filter=args.enospc_test)
        assert limits == expected, limits
        record['observed_limits'] = limits
        usage = json.loads(run.stdout.splitlines()[-1])['qualification_usage']
        record['observed_usage'] = usage
        assert int(usage['memory_peak']) <= args.memory_mib*1024*1024, usage
        assert int(usage['memory_events']['oom_kill']) == 0, usage
        if run.returncode:
            raise RuntimeError('contract suite failed')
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
                    if metadata['Config']['Labels'].get(label) != name or metadata['Name'].lstrip('/') != name:
                        raise RuntimeError('refusing cleanup of an unverified container')
                    verified = metadata['Id']
            except Exception as error:
                errors.append('cleanup inspect: '+repr(error))
            if verified is None:
                found = call(['podman', 'ps', '-a', '--filter', 'label='+label+'='+name,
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
            record['source_sha256_after'] = source_hashes()
            record['artifact_sha256_after'] = {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in args.artifact}
            if record['source_sha256_after'] != hashes:
                raise RuntimeError('qualification sources changed during execution')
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
