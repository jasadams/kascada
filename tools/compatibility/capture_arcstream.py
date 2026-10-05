#!/usr/bin/env python3
"""Replay the pinned local Kafka baseline in fresh, disposable Podman containers.

Run only the isolated base-stack fixture; never load Arcstream's local overrides.
This metadata capture is not a throughput or end-to-end acceptance test.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time
import signal
import uuid
import sys


ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / 'docs/evidence/kas-1/artifact-manifest.json'
TOPICS = ['raw-events', 'unified-events', 'identity-merges', 'session-events', 'profile-updates']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--arcstream-root', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--prefix', default='kascada-kas1-replay')
    parser.add_argument('--seconds', type=int, default=90)
    args = parser.parse_args()
    if args.seconds < 75 or not args.prefix.startswith('kascada-kas1-'):
        parser.error('use >=75 seconds and a prefix starting kascada-kas1-')
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    if any(args.output.iterdir()):
        parser.error('output must be empty to preserve capture lineage')
    manifest = json.loads(MANIFEST.read_text())
    images = {i['reference'].rsplit('/', 1)[-1].split(':')[0]: i['image_id'] for i in manifest['images']}
    for name, digest in manifest['file_sha256'].items():
        if name.startswith('deploy/config/flaredb-tables/'):
            if hashlib.sha256((args.arcstream_root / name).read_bytes()).hexdigest() != digest:
                parser.error('FlareDB config differs from pinned manifest: ' + name)
    events = open(args.output / 'scenario.jsonl', 'w', buffering=1)
    created = []
    subscribers = []
    ownership = 'io.kascada.kas1-capture-token=' + uuid.uuid4().hex
    def terminate(signum, frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, terminate)
    def event(kind, **fields):
        events.write(json.dumps(dict(event=kind, time_unix_ns=time.time_ns(), **fields)) + '\n')
    def call(*command, timeout=120):
        result = subprocess.run(['podman', *map(str, command)], capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError('Podman operation failed: ' + str(command[:3]) + '\n' + result.stderr[-2000:])
        return result.stdout
    def start(role, image, command=(), aliases=(), env=None, mounts=(), ports=()):
        name = args.prefix + '-' + role
        argv = ['run', '-d', '--security-opt', 'label=disable', '--label', ownership,
                '--name', name, '--network', args.prefix]
        for alias in aliases:
            argv += ['--network-alias', alias]
        for key, value in (env or {}).items():
            argv += ['-e', key + '=' + value]
        for mount in mounts:
            argv += ['-v', mount]
        for port in ports:
            argv += ['-p', port]
        call(*argv, image, *command)
        created.append(name)
        info = json.loads(call('inspect', name))[0]
        event('container_started', role=role, name=name, image_id=info['Image'], command=list(command),
              environment=env or {}, peer_ip=info['NetworkSettings']['Networks'][args.prefix]['IPAddress'])
        print('Started ' + role, flush=True)
        return name
    def subscribe(name, role):
        info = json.loads(call('inspect', name))[0]
        port = info['NetworkSettings']['Ports']['8080/tcp'][0]['HostPort']
        output = open(args.output / (role + '-subscriptions.jsonl'), 'w')
        process = subprocess.Popen([sys.executable, str(ROOT / 'tools/compatibility/subscribe_query.py'),
                    '--url', 'ws://127.0.0.1:' + port + '/graphql/ws', '--seconds', str(args.seconds + 90)],
                    stdout=output, stderr=subprocess.STDOUT)
        subscribers.append((process, output))
        event('subscription_client_started', role=role, localhost_port=port)
    def ready(command, deadline=60):
        end = time.monotonic() + deadline
        while time.monotonic() < end:
            try:
                return call(*command, timeout=10)
            except (RuntimeError, subprocess.TimeoutExpired):
                time.sleep(1)
        raise RuntimeError('Readiness timeout: ' + str(command))
    try:
        call('network', 'create', '--label', ownership, args.prefix)
        event('scenario_start', manifest_sha256=hashlib.sha256(MANIFEST.read_bytes()).hexdigest())
        broker = start('broker', images['redpanda'], ['redpanda', 'start', '--mode=dev-container', '--smp=1',
                       '--memory=512M', '--reserve-memory=0M', '--overprovisioned', '--kafka-addr=0.0.0.0:9093',
                       '--advertise-kafka-addr=redpanda:9092'], ['capture-broker'])
        proxy = start('proxy', manifest['capture_only_image'], ['python', '/tools/kafka_trace_proxy.py',
                      '--target', 'capture-broker:9093', '--output', '/evidence/requests.jsonl',
                      '--max-connections', '128', '--max-frame-bytes', '16777216'], ['redpanda'],
                      mounts=[str(ROOT / 'tools/compatibility') + ':/tools:ro', str(args.output) + ':/evidence'])
        ready(['exec', broker, 'rpk', 'cluster', 'info', '-X', 'brokers=redpanda:9092'])
        event('provision_start')
        call('exec', broker, 'rpk', 'topic', 'create', *TOPICS, '-p', '3', '-r', '1')
        for topic in TOPICS:
            (args.output / (topic + '-config.txt')).write_text(call('exec', broker, 'rpk', 'topic', 'describe', topic, '-c'))
        event('provision_complete')
        java = '--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED'
        config = 'jobmanager.rpc.address: flink-jobmanager\njobmanager.memory.process.size: 1024m\n' \
                 'taskmanager.memory.process.size: 2048m\ntaskmanager.numberOfTaskSlots: 4\n' \
                 'parallelism.default: 1\nstate.backend: rocksdb\nstate.backend.incremental: true\n' \
                 'execution.checkpointing.interval: 60000\nexecution.checkpointing.min-pause: 30000\n' \
                 'state.checkpoints.dir: file:///flink-checkpoints'
        env = {'FLINK_PROPERTIES': config, 'FLINK_ENV_JAVA_OPTS': java}
        jm = start('jm', images['flink'], ['jobmanager'], ['flink-jobmanager'], env)
        tm = start('tm', images['flink'], ['taskmanager'], env=env)
        # Fresh container-local checkpoint directories: request-capture only.
        # This fixture does not claim shared checkpoint recovery after replacement.
        for node in [jm, tm]:
            call('exec', '--user', '0', node, 'sh', '-c', 'mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints')
        ready(['exec', jm, 'curl', '-sf', 'http://localhost:8081/overview'])
        for cls in ['identity.IdentityResolutionJob', 'profile.ProfileUpdaterJob', 'session.SessionizationJob']:
            output = call('exec', '-e', 'KAFKA_BROKERS=redpanda:9092', jm, '/opt/flink/bin/flink', 'run', '-d',
                          '-m', 'flink-jobmanager:8081', '-c', 'com.pipeline.' + cls, '/opt/flink/jobs/identity-resolution.jar')
            event('job_submitted', class_name=cls, output=output.strip())
        start('flaredb', images['flaredb'], ['--data-dir', '/data', '--http', '0.0.0.0:8099',
              '--load-tables', '/config', '--brokers', 'redpanda:9092'], ['flaredb'],
              mounts=[str(args.arcstream_root / 'deploy/config/flaredb-tables') + ':/config:ro'])
        query_env = {'KAFKA_BROKERS': 'redpanda:9092', 'FLAREDB_URL': 'http://flaredb:8099', 'ENABLE_PLAYGROUND': 'true'}
        query = start('query', images['query-api'], env=query_env, ports=['127.0.0.1::8080'])
        subscribe(query, 'query')
        producer_args = ['--broker=redpanda:9092', '--topic=raw-events', '--tenants=5', '--daily-variance=3.0']
        start('normal', images['event-producer'], [*producer_args, '--target-daily-events=3200000', '--seed=42'])
        start('backfill', images['event-producer'], [*producer_args, '--target-daily-events=10000', '--seed=44',
              '--backfill', '--backfill-start=2026-10-01', '--backfill-end=2026-10-02'])
        time.sleep(10)
        second_query = start('query-rebalance', images['query-api'], env=query_env, ports=['127.0.0.1::8080'])
        subscribe(second_query, 'query-rebalance')
        print('Capturing requests and checkpoint commits', flush=True)
        time.sleep(args.seconds)
        overview = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/overview'))
        (args.output / 'jobs.json').write_text(json.dumps(overview, indent=2) + '\n')
        for job in overview['jobs']:
            checkpoints = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/checkpoints'))
            (args.output / ('checkpoints-' + job['jid'] + '.json')).write_text(json.dumps(checkpoints, indent=2) + '\n')
        event('broker_restart_start')
        call('restart', '--time', '5', broker)
        ready(['exec', broker, 'rpk', 'cluster', 'info', '-X', 'brokers=redpanda:9092'])
        event('broker_restart_complete')
        time.sleep(10)
        event('query_restart_start')
        call('restart', '--time', '2', query)
        info = json.loads(call('inspect', query))[0]
        event('query_restart_complete', role='query',
              peer_ip=info['NetworkSettings']['Networks'][args.prefix]['IPAddress'])
        time.sleep(10)
        event('capture_complete')
    finally:
        cleanup_errors = []
        try:
            for process, output in subscribers:
                try:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                except Exception as exc:
                    cleanup_errors.append(str(exc))
                finally:
                    output.close()
            # Unique ownership labels also discover a run/create that timed out
            # after the engine created it. Never remove a pre-existing name.
            try:
                owned = call('ps', '-a', '--filter', 'label=' + ownership, '--format', '{{.Names}}').splitlines()
            except Exception as exc:
                owned = created
                cleanup_errors.append(str(exc))
            for name in reversed(owned):
                for command in [('stop', '--time', '3', name), ('rm', '--force', '--volumes', name)]:
                    try:
                        call(*command)
                    except Exception as exc:
                        cleanup_errors.append(str(exc))
            try:
                networks = json.loads(call('network', 'ls', '--filter', 'label=' + ownership, '--format', 'json'))
                for network in networks:
                    try:
                        call('network', 'rm', network.get('name', network.get('Name')))
                    except Exception as exc:
                        cleanup_errors.append(str(exc))
            except Exception as exc:
                cleanup_errors.append(str(exc))
            event('cleanup_complete', errors=cleanup_errors)
        finally:
            events.close()
        print('Evidence: ' + str(args.output), flush=True)
        if cleanup_errors:
            raise RuntimeError('Cleanup failures after attempting all owned resources: ' + repr(cleanup_errors))


if __name__ == '__main__':
    main()
