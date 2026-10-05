#!/usr/bin/env python3
"""Run F5's independent static foundation contract tests in an owned, resource-limited container."""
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
LABEL = 'io.kascada.kas11-contracts-owner'
INNER = r'''
import json, os, pathlib, subprocess, sys
print(json.dumps({'driver':os.environ['KASCADA_TEST_DRIVER'],
 'cpu_max':pathlib.Path('/sys/fs/cgroup/cpu.max').read_text().strip(),
 'memory_max':pathlib.Path('/sys/fs/cgroup/memory.max').read_text().strip()}),flush=True)
failed=False
for name in sys.argv[1:]:
 print('CONTRACT '+name,flush=True)
 result=subprocess.run(['/contracts/'+name,'--test-threads=1'],timeout=45)
 failed=failed or result.returncode!=0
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
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--memory-mib', type=int, choices=[768, 1024], required=True)
    parser.add_argument('--artifact', type=Path, action='append', required=True)
    args = parser.parse_args()
    if args.output.exists() or not args.artifact or any(not p.is_file() for p in args.artifact):
        parser.error('requires a new output directory and built static test artifacts')
    names = [p.name for p in args.artifact]
    if len(set(names)) != len(names) or len({p.resolve().parent for p in args.artifact}) != 1:
        parser.error('artifacts must have unique names in one build directory')
    args.output.mkdir(parents=True)
    artifacts = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in args.artifact}
    for path in args.artifact:
        result = call(['file', str(path.resolve())])
        if result.returncode or not any(word in result.stdout for word in ['statically linked', 'static-pie linked']):
            parser.error('all test artifacts must be static MUSL binaries')
    sources = [*ROOT.glob('src/*.rs'), *ROOT.glob('tests/*.rs'), ROOT/'Cargo.toml',
               ROOT/'Cargo.lock', ROOT/'tools/qualify_foundation_contracts.py',
               ROOT/'vendor/compio-driver/src/asyncify.rs',
               ROOT/'vendor/compio-driver/src/fd.rs',
               ROOT/'vendor/compio-driver/src/sys/op/socket/poll.rs']
    hashes = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sources}
    name = 'kascada-kas11-contracts-' + uuid.uuid4().hex[:12]
    argv = ['podman', 'create', '--pull=never', '--name', name, '--label', LABEL+'='+name,
            '--network=none', '--cpus=1', '--memory='+str(args.memory_mib)+'m', '--security-opt=label=disable',
            '-e', 'KASCADA_TEST_DRIVER='+args.driver,
            '-v', str(args.artifact[0].resolve().parent)+':/contracts:ro']
    if args.driver == 'native':
        argv += ['--security-opt', 'seccomp='+str(ROOT/'docs/evidence/kas-3/seccomp-io-uring.json')]
    argv += [IMAGE, 'python3', '-c', INNER, *names]
    record = {'command': argv, 'source_sha256_at_execution': hashes, 'artifact_sha256': artifacts,
              'provenance': 'Build commands and frozen source hashes are recorded separately in verification.json.',
              'scope': 'F5 independent foundation regressions; integrated resource qualification is recorded separately; no Kafka/durability claim.'}
    try:
        created = call(argv)
        record['create'] = {'exit':created.returncode, 'stdout':created.stdout, 'stderr':created.stderr}
        if created.returncode:
            raise RuntimeError('container creation failed')
        inspected = call(['podman', 'inspect', name])
        metadata = json.loads(inspected.stdout)[0]
        if inspected.returncode or metadata['Config']['Labels'].get(LABEL) != name:
            raise RuntimeError('owned container identity verification failed')
        record['container_id'] = metadata['Id']
        run = call(['podman', 'start', '-a', name], timeout=45 * len(names) + 30)
        (args.output/'stdout.txt').write_text(run.stdout)
        (args.output/'stderr.txt').write_text(run.stderr)
        record['exit'] = run.returncode
        limits = json.loads(run.stdout.splitlines()[0])
        assert limits == {'driver':args.driver, 'cpu_max':'100000 100000', 'memory_max':str(args.memory_mib*1024*1024)}, limits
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
                    if metadata['Config']['Labels'].get(LABEL) != name or metadata['Name'].lstrip('/') != name:
                        raise RuntimeError('refusing cleanup of an unverified container')
                    verified = metadata['Id']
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
            record['artifact_sha256_after'] = {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in args.artifact}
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
