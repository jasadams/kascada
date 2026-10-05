#!/usr/bin/env python3
"""Qualify the actual KAS-8 Foundation example in an isolated, owned container."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools' / 'benchmark'))
from sample_resources import sample


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=['native', 'polling', 'fallback'], default='polling')
    parser.add_argument('--expect-driver', choices=['native', 'polling'])
    parser.add_argument('--failure', choices=['none', 'owner', 'task'], default='none')
    parser.add_argument('--seconds', type=int, default=10)
    parser.add_argument('--cpus', type=float, default=1)
    parser.add_argument('--affinity')
    parser.add_argument('--seccomp', type=Path)
    parser.add_argument('--expect-startup-failure', action='store_true')
    parser.add_argument('--timeout-seconds', type=int, default=90)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--binary', type=Path, default=ROOT / 'target/x86_64-unknown-linux-musl/release/examples/runtime_qualification')
    parser.add_argument('--image', default='414a398990af718f018ff9c23cea0e7489b7986eb54f2b1d7cc874c99ebc7364')
    args = parser.parse_args()
    if (args.output.exists() or not args.binary.is_file() or not 10 <= args.seconds <= 30
            or not math.isfinite(args.cpus) or not 0 < args.cpus <= 2
            or not args.seconds + 20 <= args.timeout_seconds <= 180
            or (args.seccomp is not None and not args.seccomp.is_file())
            or (args.expect_startup_failure and args.mode != 'native')):
        parser.error('requires new output, built example, seconds10..30, CPU(0,2], finite timeout and existing policy; expected startup failure is native-only')
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    name = 'kascada-kas8-' + uuid.uuid4().hex[:12]
    owner_label = 'io.kascada.kas8-owner'
    image = subprocess.check_output(['podman', 'image', 'inspect', args.image, '--format', '{{.Id}}'], text=True, timeout=15).strip()
    binary = args.binary.resolve()
    binary_format = subprocess.check_output(['file', str(binary)], text=True, timeout=10).strip()
    if not ('statically linked' in binary_format or 'static-pie linked' in binary_format):
        parser.error('qualification requires the static musl example binary')
    argv = ['podman', 'run', '--pull=never', '--name', name, '--label', owner_label + '=' + name,
            '--network=none', '--cpus=' + str(args.cpus), '--memory=768m', '--security-opt=label=disable',
            '-v', str(binary) + ':/tmp/qualification:ro']
    if args.seccomp:
        argv += ['--security-opt', 'seccomp=' + str(args.seccomp.resolve())]
    argv += [image, '/tmp/qualification', '--mode', args.mode, '--seconds', str(args.seconds), '--failure', args.failure]
    if args.affinity:
        argv += ['--affinity', args.affinity]
    manifest = {'command': argv, 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                'image_id': image, 'binary_format': binary_format, 'start_unix_ns': time.time_ns(), 'host_load': Path('/proc/loadavg').read_text().strip(),
                'expect_startup_failure': args.expect_startup_failure, 'expect_driver': args.expect_driver,
                'scope': 'Actual KAS-8 supervisor/local-owner qualification; no Kafka, storage durability, adapter or throughput claim.'}
    manifest['source_sha256_at_run'] = {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in [
        'Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml', 'src/runtime.rs', 'src/worker_config.rs',
        'examples/runtime_qualification.rs', 'vendor/compio-driver/src/asyncify.rs']}
    manifest['source_provenance_scope'] = 'Source hashes captured at execution; build from this frozen revision before qualification.'
    if args.seccomp:
        manifest['seccomp_sha256'] = hashlib.sha256(args.seccomp.read_bytes()).hexdigest()
    (args.output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    stop = threading.Event()
    rows = []
    process = None
    cleanup = {'errors': []}
    execution = {'timed_out': False, 'independent_validation': False}

    def collect():
        with (args.output / 'resources.jsonl').open('w', buffering=1) as handle:
            while not stop.is_set():
                try:
                    row = sample(name)
                except Exception as error:
                    row = {'time_unix_ns': time.time_ns(), 'sample_error': type(error).__name__}
                rows.append(row)
                handle.write(json.dumps(row) + '\n')
                stop.wait(.5)

    collector = threading.Thread(target=collect, name='kas8-sampler')

    def interrupt(number, _frame):
        raise SystemExit(128 + number)

    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    try:
        with (args.output / 'stdout.txt').open('w') as stdout, (args.output / 'stderr.txt').open('w') as stderr:
            process = subprocess.Popen(argv, stdout=stdout, stderr=stderr)
            collector.start()
            try:
                execution['exit_code'] = process.wait(timeout=args.timeout_seconds)
            except subprocess.TimeoutExpired:
                execution.update(timed_out=True, exit_code=None)
            stop.set()
            collector.join(timeout=12)
            if collector.is_alive():
                raise RuntimeError('sampler did not stop within bounded join')
            if not execution['timed_out']:
                try:
                    report = json.loads((args.output / 'stdout.txt').read_text())
                    (args.output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
                    if args.expect_startup_failure:
                        valid = (execution['exit_code'] == 1 and report.get('status') == 'startup_failed'
                                 and report.get('pass') is False and report.get('requested_mode') == 'native'
                                 and isinstance(report.get('error'), str) and 'Native startup' in report['error']
                                 and any(reason in report['error'] for reason in ['Function not implemented', 'Operation not permitted']))
                        execution['trial_outcome'] = 'expected_startup_failure'
                    else:
                        owners = report['owners']
                        actual = {owner['actual_driver'] for owner in owners}
                        expected = {'Native'} if args.mode == 'native' else {'Polling'} if args.mode == 'polling' else None
                        if args.expect_driver:
                            expected = {args.expect_driver.title()}
                        valid = (execution['exit_code'] == 0 and report.get('pass') is True
                                 and report['status'] == 'drained' and report['requested_mode'] == args.mode
                                 and report['failure_case'] == args.failure and len(owners) == 2
                                 and {owner['shard'] for owner in owners} == {0, 1}
                                 and len({owner['thread'] for owner in owners}) == 2
                                 and len(actual) == 1 and actual <= {'Native', 'Polling'}
                                 and (expected is None or actual == expected)
                                 and report['owner_joins'] == report['children_done'] == report['owners_done'] == report['helper_jobs_done'] == 2
                                 and len(report['helper_threads']) == 2
                                 and len(set(report['helper_threads'])) == 2
                                 and all(isinstance(identity, str) for identity in report['helper_threads'])
                                 and not set(report['helper_threads']).intersection(owner['thread'] for owner in owners)
                                 and report['phase'] == ('Joined' if args.failure == 'none' else 'Failed')
                                 and args.seconds <= report['idle_seconds'] < args.timeout_seconds
                                 and math.isfinite(report['idle_cpu_percent_one_core'])
                                 and report['idle_cpu_percent_one_core'] >= 0
                                 and report['idle_endpoint_rss_max_bytes'] > 0)
                        if args.mode == 'fallback' and actual == {'Polling'}:
                            reason = report['startup_failure']
                            valid &= isinstance(reason, str) and 'Native startup' in reason
                            if not args.seccomp:
                                valid &= any(text in reason for text in ['Function not implemented', 'Operation not permitted'])
                        else:
                            valid &= report['startup_failure'] is None
                        if args.failure == 'none':
                            valid &= report['drain_failure'] is None
                        else:
                            valid &= isinstance(report['drain_failure'], str) and ('injected ' + args.failure + ' failure') in report['drain_failure']
                        if args.affinity:
                            cpus = [int(cpu) for cpu in args.affinity.split(',')]
                            valid &= all(owner['allowed_cpus'] == [cpus[owner['shard']]] for owner in owners)
                        # Actual cgroup readbacks, independent of CLI configuration.
                        actual_limits = [row for row in rows if row.get('cpu.max') and row.get('memory.max')]
                        expected_quota = args.cpus
                        valid &= bool(actual_limits)
                        for row in actual_limits:
                            quota, period = row['cpu.max'].split()
                            valid &= quota != 'max' and int(period) > 0 and abs(int(quota) / int(period) - expected_quota) < 1e-6
                            valid &= row['memory.max'] == str(768 * 1024 * 1024)
                            valid &= row.get('oom_killed') is not True
                        valid &= any(q['quota_us'] / q['period_us'] <= args.cpus + 1e-6 for q in report['visible_quotas'])
                        execution['trial_outcome'] = 'foundation_contract_pass' if valid else 'foundation_contract_failure'
                    execution['independent_validation'] = bool(valid)
                except (OSError, ValueError, TypeError, KeyError, IndexError, ZeroDivisionError) as error:
                    execution['validation_error'] = type(error).__name__
    finally:
        stop.set()
        if collector.is_alive():
            collector.join(timeout=12)
            if collector.is_alive():
                cleanup['errors'].append('sampler still alive')
        # Stop/reap a still-starting Podman client before the final ownership
        # query; otherwise it could create the owned container after cleanup.
        if process is not None and process.poll() is None:
            try:
                process.terminate()
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    cleanup['errors'].append('podman run client survived kill')
            except Exception as error:
                cleanup['errors'].append('stop podman run client: ' + str(error))
        owned_id = None
        try:
            exists = subprocess.run(['podman', 'container', 'exists', name], timeout=15).returncode
            if exists not in (0, 1):
                raise RuntimeError('container existence query failed')
            if exists == 0:
                info = json.loads(subprocess.check_output(['podman', 'inspect', name], text=True, timeout=15))[0]
                if info['Config']['Labels'].get(owner_label) != name:
                    raise RuntimeError('container ownership label mismatch')
                owned_id = info['Id']
                # Recording failure must never skip removal of verified ownership.
                try:
                    (args.output / 'final-state.json').write_text(json.dumps(info['State'], indent=2) + '\n')
                    if info['State'].get('OOMKilled'):
                        execution['independent_validation'] = False
                        execution['validation_error'] = 'OOMKilled'
                except Exception as error:
                    cleanup['errors'].append('record final state: ' + str(error))
        except Exception as error:
            cleanup['errors'].append('establish ownership: ' + str(error))
            # A bounded exact-label query is a second ownership authority when
            # inspect/existence fails. Never remove a guessed name or another label.
            try:
                listing = subprocess.check_output(['podman', 'ps', '-a', '--no-trunc',
                    '--filter', 'label=' + owner_label + '=' + name,
                    '--format', '{{.ID}}|{{.Names}}'], text=True, timeout=15)
                matches = [line.split('|', 1) for line in listing.splitlines() if '|' in line]
                matches = [identity for identity, container_name in matches
                           if container_name == name and len(identity) == 64
                           and all(c in '0123456789abcdef' for c in identity)]
                if len(matches) == 1:
                    owned_id = matches[0]
                elif matches:
                    raise RuntimeError('ambiguous ownership label query')
            except Exception as error:
                cleanup['errors'].append('ownership fallback query: ' + str(error))
        if owned_id is not None:
            try:
                subprocess.run(['podman', 'rm', '--force', owned_id], check=True, timeout=30, capture_output=True)
            except Exception as error:
                cleanup['errors'].append('remove verified owned container: ' + str(error))
        execution['end_unix_ns'] = time.time_ns()
        (args.output / 'execution.json').write_text(json.dumps(execution, indent=2) + '\n')
        (args.output / 'cleanup.json').write_text(json.dumps(cleanup, indent=2) + '\n')
    print(json.dumps(execution))
    if cleanup['errors'] or execution['timed_out'] or not execution['independent_validation']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
