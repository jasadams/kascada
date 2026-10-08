#!/usr/bin/env python3
"""No-proxy isolated Arcstream baseline, pinned to KAS-1 artifacts.

Consumes finite partition high-watermark snapshots and retains IDs/digests,
counts, resource metadata and restart diagnostics. Persistent service data uses
disposable owned volumes; the local ignored deployment override is never loaded.
"""
import argparse
import collections
import datetime as dt
import gzip
import hashlib
import json
import os
import re
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
TOPICS = ['raw-events', 'unified-events', 'identity-merges', 'session-events', 'profile-updates']

def jobs_fully_running(overview):
    jobs = overview.get('jobs', [])
    return (len(jobs) == 3 and {job.get('name') for job in jobs} ==
            {'Identity Resolution', 'Profile Updater', 'Sessionization'} and
            all(job.get('state') == 'RUNNING' and job.get('tasks', {}).get('total', 0) > 0
                and job['tasks'].get('running') == job['tasks']['total'] for job in jobs))



def session_lineage(raw_records, unified_records, output_records, database_rows, expected_ids):
    """Verify fresh business output against input, without assuming exactly-once sinks."""
    expected = collections.Counter((item['tenant_id'], item['session_id'])
        for _, item, _ in raw_records if item['event_id'] in expected_ids)
    canonical = collections.defaultdict(set)
    unified_ids = set()
    for _, item, _ in unified_records:
        if item['event_id'] in expected_ids:
            canonical[(item['tenant_id'], item['session_id'])].add(item['canonical_id'])
            unified_ids.add(item['event_id'])
    def validate(rows):
        matching = [row for row in rows if (row[0], row[1]) in expected]
        identities = {(row[0], row[1]) for row in matching}
        valid = all(row[2] in canonical[(row[0], row[1])] and
                    row[3] == expected[(row[0], row[1])] for row in matching)
        return {'records': len(matching), 'unique_sessions': len(identities),
                'missing_sessions': [list(key) for key in sorted(set(expected) - identities)],
                'counts_and_canonical_lineage_match': valid,
                'duplicate_records': len(matching) - len(identities),
                'passed': bool(expected) and set(expected) <= identities and valid}
    kafka = validate([(item['tenant_id'], item['session_id'], item['canonical_id'], item['event_count'])
        for _, item, _ in output_records])
    database = validate(database_rows)
    return {'expected_sessions': len(expected), 'expected_events': sum(expected.values()),
            'unified_ids_match_input': unified_ids == expected_ids,
            'kafka': kafka, 'database': database,
            'passed': unified_ids == expected_ids and kafka['passed'] and database['passed'],
            'canonical_rule': 'summary identity must occur in unified input for the same tenant/session; identities may merge during a session'}


def resource_rollup(path):
    """Summarize observed gauges; never treat shared-host samples as capacity."""
    result = {}
    for line in path.read_text().splitlines():
        sample = json.loads(line)
        for item in sample.get('stats', []):
            name = item['name']
            role = name.rsplit('-', 1)[-1]
            phase = sample['phase']
            entry = result.setdefault(phase, {}).setdefault(role, {'samples': 0, 'max_cgroup_memory_bytes': 0,
                'max_summed_process_rss_kib': 0, 'max_reported_cpu_percent': 0})
            entry['samples'] += 1
            memory = item['mem_usage'].split(' / ')[0]
            match = re.fullmatch(r'([0-9.]+)([a-zA-Z]+)', memory)
            if match:
                factor = {'B': 1, 'kB': 1000, 'KB': 1000, 'MB': 1000000, 'GB': 1000000000}.get(match.group(2), 0)
                entry['max_cgroup_memory_bytes'] = max(entry['max_cgroup_memory_bytes'], int(float(match.group(1)) * factor))
            rows = sample.get('process_rss_kib_and_lifetime_cpu_percent', {}).get(name, [])[1:]
            rss = sum(int(row.split()[1]) for row in rows if len(row.split()) >= 3)
            entry['max_summed_process_rss_kib'] = max(entry['max_summed_process_rss_kib'], rss)
            entry['max_reported_cpu_percent'] = max(entry['max_reported_cpu_percent'], float(item['cpu_percent'].rstrip('%')))
            entry['last_reported_block_io'] = item.get('block_io')
            entry['last_reported_network_io'] = item.get('net_io')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--arcstream-root', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--prefix', default='kascada-kas2-pipeline')
    parser.add_argument('--recovery-only', action='store_true', help='separate diagnostic: skip session-window acceptance; cannot report full pipeline pass')
    parser.add_argument('--recovery-observation-seconds', type=int, default=180, choices=range(180, 601), metavar='SECONDS', help='observe the entire bounded interval, without early success')
    parser.add_argument('--normal-seconds', type=int, default=65)
    parser.add_argument('--max-wall-seconds', type=int, default=5400, help='overall operation deadline excluding best-effort cleanup')
    parser.add_argument('--backfill-daily-events', type=int, default=10000)
    parser.add_argument('--session-wait-seconds', type=int, default=1860, help='genuine idle processing-time timer wait; pinned image uses 30-minute processing-time timers')
    args = parser.parse_args()
    if not args.prefix.startswith('kascada-kas2-pipeline') or args.normal_seconds < 60 or (not args.recovery_only and args.session_wait_seconds < 1860):
        parser.error('isolated prefix, >=60 normal seconds and >=1860 genuine timer wait required')
    if args.recovery_only:
        args.session_wait_seconds = 0
    if args.max_wall_seconds < 2 * args.session_wait_seconds + 2 * args.normal_seconds + args.recovery_observation_seconds + 180:
        parser.error('overall deadline must cover both genuine timer periods, both producers, recovery observation and >=180 startup/restart seconds')
    operation_deadline = time.monotonic() + args.max_wall_seconds
    cleaning_up = False
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error('output must be empty')
    (output / 'harness-executed.py.gz').write_bytes(gzip.compress(Path(__file__).read_bytes(), mtime=0))
    manifest_path = ROOT / 'docs/evidence/kas-1/artifact-manifest.json'
    manifest = json.loads(manifest_path.read_text())
    images = {i['reference'].rsplit('/', 1)[-1].split(':')[0]: i['image_id'] for i in manifest['images']}
    for path, digest in manifest['file_sha256'].items():
        if path.startswith('deploy/config/flaredb-tables/'):
            if hashlib.sha256((args.arcstream_root / path).read_bytes()).hexdigest() != digest:
                parser.error('changed pinned config: ' + path)
    token = uuid.uuid4().hex
    label = 'io.kascada.kas2-pipeline-token=' + token
    containers, volumes, subscribers = [], [], []
    stop_monitor = threading.Event()
    journal = open(output / 'scenario.jsonl', 'w', buffering=1)
    resources = open(output / 'resources.jsonl', 'w', buffering=1)
    summary = {'status': 'running', 'manifest_sha256': hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
               'arguments': {key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()},
               'host_at_start': {'loadavg': list(os.getloadavg()), 'logical_cpus': os.cpu_count()},
               'run_token': token, 'images': images, 'checks': {}, 'phases': {},
               'scope': 'recovery-only diagnostic; no session-window/full-pipeline claim' if args.recovery_only else 'full business pipeline baseline plus restart checks',
               'harness_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
               'session_timer': {'observed_image_bytecode': 'currentProcessingTime + 1800000 ms, registerProcessingTimeTimer',
                   'source_runtime_mismatch': 'Current checkout uses event-time timers; pinned KAS-1 image uses processing-time. No watermark fixtures are injected.'},
               'durability': {'broker': 'Redpanda v24.3.7 dev-container single replica',
                              'acks': 'existing defaults; all', 'stable_storage_barrier': 'not established; write caching enabled and dev-container unsafe-bypass-fsync=true'},
               'limitations': ['Not Kascada acceptance; synthetic single-node baseline.',
                               'No proxy and no application code or Kafka client settings changed.',
                               'Host CPU is shared, without resource guarantees; wall time includes harness scheduling; no saturation or throughput equivalence claim.']}
    def record(kind, **fields):
        journal.write(json.dumps({'event': kind, 'time_unix_ns': time.time_ns(), **fields}) + '\n')
        print(kind, flush=True)
    def call(*argv, timeout=120, input=None):
        if not cleaning_up:
            remaining = operation_deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('overall pipeline operation deadline exceeded')
            timeout = min(timeout, remaining)
        res = subprocess.run(['podman', *map(str, argv)], input=input, capture_output=True, text=True, timeout=timeout)
        if res.returncode:
            raise RuntimeError('podman ' + ' '.join(map(str, argv[:3])) + ': ' + res.stderr[-1200:])
        return res.stdout + res.stderr if argv[0] == 'logs' else res.stdout
    def volume(role):
        name = args.prefix + '-' + role
        call('volume', 'create', '--label', label, name)
        volumes.append(name)
        return name
    def start(role, image, command=(), aliases=(), env=None, mounts=(), ports=()):
        name = args.prefix + '-' + role
        argv = ['run', '-d', '--pull=never', '--security-opt', 'label=disable', '--label', label,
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
        containers.append(name)
        record('container_started', role=role, image_id=image, command=list(command), environment=env or {})
        return name
    def ready(fn, seconds=120):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            try:
                return fn()
            except Exception as exc:
                last = type(exc).__name__
                time.sleep(1)
        raise RuntimeError('readiness deadline, last error=' + str(last))
    def port(name, internal):
        info = json.loads(call('inspect', name))[0]
        return info['NetworkSettings']['Ports'][str(internal) + '/tcp'][0]['HostPort']
    def http(url, body=None, extra_headers=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(url, data=data, headers={'Content-Type': 'application/json', **(extra_headers or {})})
        with urllib.request.urlopen(req, timeout=15) as response:
            return json.load(response)
    def rpk(*argv, **kwargs):
        return call('exec', broker, 'rpk', *argv, **kwargs)
    def highwater(topic):
        data = json.loads(rpk('topic', 'describe', topic, '-p', '--format', 'json'))
        # rpk JSON shape is versioned: retain raw partition metadata separately.
        parts = data[0]['partitions'] if isinstance(data, list) else data['partitions']
        return {int(x['partition']): int(x.get('high_watermark', x.get('high_watermark_offset', 0))) for x in parts}
    def snapshot(topic):
        hwm = highwater(topic)
        records = []
        for partition, end in hwm.items():
            if not end:
                continue
            raw = rpk('topic', 'consume', topic, '-p', partition, '-o', '0', '-n', end,
                      '--format', '%d\t%k\t%v\n', timeout=90)
            lines = raw.splitlines()
            if len(lines) != end:
                raise RuntimeError('finite snapshot record mismatch ' + topic)
            for line in lines:
                timestamp, key, payload = line.split('\t', 2)
                item = json.loads(payload)
                if topic == 'raw-events':
                    parsed = dt.datetime.fromisoformat(item['event_time'].replace('Z', '+00:00'))
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=dt.timezone.utc)
                    if abs(int(timestamp) - int(parsed.timestamp() * 1000)) > 1:
                        raise RuntimeError('raw Kafka timestamp differs from producer UTC event_time')
                records.append((key, item, len(payload.encode())))
        return records, hwm
    def sql(query):
        return http(flare_url + '/query/sql', {'sql': query})['result_table']['rows']
    def db_ids():
        return {row[0] for row in sql('SELECT event_id FROM events LIMIT 1000000')}
    def settled(expected, seconds=150):
        deadline = time.monotonic() + seconds
        last = set()
        while time.monotonic() < deadline:
            try:
                last = db_ids()
                if expected <= last:
                    return last
            except Exception:
                pass
            time.sleep(3)
        return last
    def sample():
        while not stop_monitor.wait(10):
            try:
                data = json.loads(call('stats', '--no-stream', '--format', 'json', *list(containers), timeout=15))
                process_rss = {}
                for name in list(containers):
                    try:
                        process_rss[name] = call('top', name, 'pid', 'rss', 'pcpu', timeout=10).splitlines()
                    except RuntimeError:
                        pass
                resources.write(json.dumps({'time_unix_ns': time.time_ns(), 'phase': current_phase[0], 'host_loadavg': list(os.getloadavg()), 'stats': data,
                    'process_rss_kib_and_lifetime_cpu_percent': process_rss}) + '\n')
            except Exception as exc:
                resources.write(json.dumps({'time_unix_ns': time.time_ns(), 'error_class': type(exc).__name__}) + '\n')
    def observe_phase(name, expected, seconds):
        verified_start = time.monotonic()
        raw, raw_hwm = snapshot('raw-events')
        unified, unified_hwm = snapshot('unified-events')
        by_id = {item['event_id']: item for _, item, _ in raw}
        unified_ids = {item['event_id'] for _, item, _ in unified}
        database = settled(expected)
        unified, unified_hwm = snapshot('unified-events')
        unified_ids = {item['event_id'] for _, item, _ in unified}
        rows = [row for row in raw if row[1]['event_id'] in expected]
        result = {'producer_wall_seconds': seconds, 'delivery_verification_wall_seconds': time.monotonic() - verified_start, 'raw_records': len(rows), 'raw_unique_ids': len(expected),
                  'raw_payload_bytes': sum(n for _, _, n in rows),
                  'payload_bytes_min': min((n for _, _, n in rows), default=0),
                  'payload_bytes_max': max((n for _, _, n in rows), default=0),
                  'raw_id_sha256': hashlib.sha256('\n'.join(sorted(expected)).encode()).hexdigest(),
                  'verified_unified_ids': len(expected & unified_ids), 'verified_database_ids': len(expected & database),
                  'missing_unified_ids': sorted(expected - unified_ids), 'missing_database_ids': sorted(expected - database),
                  'raw_highwatermarks': raw_hwm, 'unified_highwatermarks': unified_hwm,
                  'same_event_time_and_tenant': all(item.get('event_time') == by_id[item['event_id']].get('event_time') and
                                                   item.get('tenant_id') == by_id[item['event_id']].get('tenant_id')
                                                   for _, item, _ in unified if item['event_id'] in expected),
                  'raw_keys_match_tenant': all(key == item['tenant_id'] for key, item, _ in rows)}
        result['groups'] = {}
        for group in ['flink-identity-resolution', 'flink-profile-updater', 'flink-sessionization', 'query-api-events', 'query-api-subscriptions']:
            try:
                result['groups'][group] = {'describe_text': rpk('group', 'describe', group),
                                         'commits_text': rpk('group', 'describe', group, '-c')}
            except Exception as exc:
                result['groups'][group] = {'unavailable': type(exc).__name__}
        summary['phases'][name] = result
        record('phase_verified', phase=name, raw_ids=len(expected), unified_ids=result['verified_unified_ids'],
               database_ids=result['verified_database_ids'])
        return raw, unified, database
    def stop_owned(name):
        call('stop', '--time', '10', name)
    def handle_signal(signum, frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, handle_signal)
    current_phase = ['startup']
    monitor = threading.Thread(target=sample, daemon=True)
    try:
        startup_start = time.monotonic()
        call('network', 'create', '--internal', '--label', label, args.prefix)
        record('scenario_start', network_external_access=False)
        broker = start('broker', images['redpanda'], ['redpanda', 'start', '--mode=dev-container', '--smp=1',
                       '--memory=512M', '--reserve-memory=0M', '--overprovisioned', '--kafka-addr=0.0.0.0:9092',
                       '--advertise-kafka-addr=redpanda:9092'], ['redpanda'],
                       mounts=[volume('broker-data') + ':/var/lib/redpanda/data'])
        (output / 'broker-container.json').write_text(call('inspect', broker))
        monitor.start()
        ready(lambda: rpk('cluster', 'info'))
        rpk('topic', 'create', *TOPICS, '-p', '3', '-r', '1')
        for topic in TOPICS:
            (output / (topic + '-config.txt')).write_text(rpk('topic', 'describe', topic, '-c'))
        java = '--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED'
        conf = 'jobmanager.rpc.address: flink-jobmanager\njobmanager.memory.process.size: 1024m\n' \
               'taskmanager.memory.process.size: 2048m\ntaskmanager.numberOfTaskSlots: 4\nparallelism.default: 1\n' \
               'state.backend: rocksdb\nstate.backend.incremental: true\nstate.checkpoints.dir: file:///flink-checkpoints\n' \
               'execution.checkpointing.interval: 60000\nexecution.checkpointing.min-pause: 30000\n'
        checkpoints = volume('checkpoints')
        env = {'FLINK_PROPERTIES': conf, 'FLINK_ENV_JAVA_OPTS': java}
        jm = start('jm', images['flink'], ['jobmanager'], ['flink-jobmanager'], env,
                   mounts=[checkpoints + ':/flink-checkpoints'])
        tm = start('tm', images['flink'], ['taskmanager'], env=env, mounts=[checkpoints + ':/flink-checkpoints'])
        call('exec', '--user', '0', jm, 'chown', 'flink:flink', '/flink-checkpoints')
        ready(lambda: call('exec', jm, 'curl', '-sf', 'http://localhost:8081/overview'))
        ready(lambda: True if json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/overview'))['slots-available'] >= 3
              else (_ for _ in ()).throw(RuntimeError('slots unavailable')))
        for cls in ['identity.IdentityResolutionJob', 'profile.ProfileUpdaterJob', 'session.SessionizationJob']:
            text = call('exec', '-e', 'KAFKA_BROKERS=redpanda:9092', jm, '/opt/flink/bin/flink', 'run', '-d',
                        '-m', 'flink-jobmanager:8081', '-c', 'com.pipeline.' + cls, '/opt/flink/jobs/identity-resolution.jar')
            record('job_submitted', class_name=cls, output=text.strip())
        flare = start('flaredb', images['flaredb'], ['--data-dir', '/data', '--http', '0.0.0.0:8099',
                      '--load-tables', '/config', '--brokers', 'redpanda:9092'], ['flaredb'],
                      mounts=[str(args.arcstream_root.resolve() / 'deploy/config/flaredb-tables') + ':/config:ro',
                              volume('flaredb-data') + ':/data'], ports=['127.0.0.1::8099'])
        flare_url = 'http://127.0.0.1:' + port(flare, 8099)
        ready(lambda: sql('SELECT 1'))
        query = start('query', images['query-api'], env={'KAFKA_BROKERS': 'redpanda:9092',
                      'FLAREDB_URL': 'http://flaredb:8099', 'ENABLE_PLAYGROUND': 'true'}, ports=['127.0.0.1::8080'])
        ws_output = open(output / 'subscriptions.jsonl', 'w')
        process = subprocess.Popen([sys.executable, str(ROOT / 'tools/compatibility/subscribe_query.py'),
                      '--url', 'ws://127.0.0.1:' + port(query, 8080) + '/graphql/ws', '--seconds', str(args.session_wait_seconds + args.normal_seconds + 600)],
                      stdout=ws_output, stderr=subprocess.STDOUT)
        subscribers.append((process, ws_output))
        summary['startup_wall_seconds'] = time.monotonic() - startup_start
        record('stack_ready')
        base = ['--broker=redpanda:9092', '--topic=raw-events', '--tenants=5', '--daily-variance=3.0']
        current_phase[0] = 'backfill'
        began = time.monotonic()
        backfill = start('backfill', images['event-producer'], [*base, '--seed=44', '--backfill',
                         '--target-daily-events=' + str(args.backfill_daily_events),
                         '--backfill-start=2026-10-01', '--backfill-end=2026-10-02'])
        ready(lambda: json.loads(call('inspect', backfill))[0]['State']['ExitCode']
              if not json.loads(call('inspect', backfill))[0]['State']['Running']
              else (_ for _ in ()).throw(RuntimeError('backfill still running')), seconds=180)
        backfill_wall = time.monotonic() - began
        log = call('logs', backfill)
        (output / 'backfill-producer.log').write_text(log)
        generated = re.search(r'Done: ([0-9]+) events', log)
        summary['backfill_reported_count'] = int(generated.group(1)) if generated else None
        raw, _ = snapshot('raw-events')
        backfill_ids = {item['event_id'] for _, item, _ in raw}
        observe_phase('backfill', backfill_ids, backfill_wall)
        current_phase[0] = 'normal'
        began = time.monotonic()
        normal = start('normal', images['event-producer'], [*base, '--seed=42', '--target-daily-events=3200000'])
        record('normal_producer_running', duration_seconds=args.normal_seconds)
        time.sleep(args.normal_seconds)
        stop_owned(normal)
        normal_wall = time.monotonic() - began
        (output / 'normal-producer.log').write_text(call('logs', normal))
        raw, _ = snapshot('raw-events')
        normal_ids = {item['event_id'] for _, item, _ in raw} - backfill_ids
        raw, unified, database = observe_phase('normal', normal_ids, normal_wall)
        all_ids = backfill_ids | normal_ids
        business_query = http('http://127.0.0.1:' + port(query, 8080) + '/graphql',
            {'query': '{ tenants { id totalEvents uniqueUsers } }'}, {'x-backend': 'flaredb'})
        summary['graphql_business_query'] = business_query
        current_phase[0] = 'processing_time_session_idle'
        idle_started = time.monotonic()
        record('session_idle_started', seconds=args.session_wait_seconds, no_app_producers_running=True,
               observed_timer='processing time, 1800000 ms')
        idle_deadline = idle_started + args.session_wait_seconds
        while time.monotonic() < idle_deadline:
            time.sleep(min(30, idle_deadline - time.monotonic()))
            overview = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/overview'))
            states = {x['name']: x['state'] for x in overview['jobs']}
            checkpoints_counts = {}
            for job in overview['jobs']:
                data = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/checkpoints'))
                checkpoints_counts[job['name']] = data.get('counts', {})
            record('session_idle_progress', elapsed_seconds=round(time.monotonic() - idle_started, 1),
                   states=states, checkpoints=checkpoints_counts,
                   session_highwatermarks=highwater('session-events'))
            if not jobs_fully_running(overview):
                raise RuntimeError('Flink job left RUNNING state during session idle wait')
        summary['session_idle_wall_seconds'] = time.monotonic() - idle_started
        profiles, profile_hwm = snapshot('profile-updates')
        sessions, session_hwm = snapshot('session-events')
        raw_sessions = collections.Counter(item['session_id'] for _, item, _ in raw)
        actual_sessions = [(item, size) for _, item, size in sessions if item['session_id'] in raw_sessions]
        summary['business_outputs'] = {'profile_records': len(profiles), 'profile_highwatermarks': profile_hwm,
                   'profile_keys_match_canonical_id': all(key == item['canonical_id'] for key, item, _ in profiles),
                   'session_records': len(actual_sessions), 'session_highwatermarks': session_hwm,
                   'session_ids_sha256': hashlib.sha256('\n'.join(sorted(x['session_id'] for x, _ in actual_sessions)).encode()).hexdigest(),
                   'session_event_counts_match_raw': all(item['event_count'] == raw_sessions[item['session_id']] for item, _ in actual_sessions),
                   'database_profiles': sql('SELECT COUNT(*) FROM profiles')[0][0],
                   'database_sessions': sql('SELECT COUNT(*) FROM sessions')[0][0],
                   'database_session_ids_match': set(raw_sessions) <= {row[0] for row in sql('SELECT session_id FROM sessions LIMIT 1000000')},
                   'database_profile_identities_match': {(item['tenant_id'], item['canonical_id']) for _, item, _ in unified} <= {tuple(row) for row in sql('SELECT tenant_id, canonical_id FROM profiles LIMIT 1000000')},
                   'diagnostic_watermark_fixture': None,
                   'per_phase_sessions': {phase: {'raw_unique_sessions': len(ids),
                           'closed_unique_sessions': len(ids & {x['session_id'] for x, _ in actual_sessions}),
                           'unclosed_session_ids': sorted(ids - {x['session_id'] for x, _ in actual_sessions})}
                       for phase, ids in {'backfill': {i['session_id'] for _, i, _ in raw if i['event_id'] in backfill_ids},
                                          'normal': {i['session_id'] for _, i, _ in raw if i['event_id'] in normal_ids}}.items()}}
        overview = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/overview'))
        summary['flink_jobs'] = overview
        for job in overview['jobs']:
            data = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/checkpoints'))
            (output / ('checkpoints-' + job['jid'] + '.json')).write_text(json.dumps(data, indent=2) + '\n')
        current_phase[0] = 'restart'
        before = {topic: highwater(topic) for topic in TOPICS}
        raw_before = {item['event_id'] for _, item, _ in snapshot('raw-events')[0]}
        began = time.monotonic()
        record('broker_restart_started')
        call('restart', '--time', '10', broker)
        ready(lambda: rpk('cluster', 'info'))
        restart_wall = time.monotonic() - began
        record('broker_restart_ready', wall_seconds=restart_wall)
        raw_after = {item['event_id'] for _, item, _ in snapshot('raw-events')[0]}
        record('flaredb_restart_started')
        call('restart', '--time', '10', flare)
        ready(lambda: sql('SELECT 1'))
        after_database = settled(all_ids)
        for process, handle in subscribers:
            process.terminate(); process.wait(timeout=10); handle.close()
        subscribers.clear()
        record('query_restart_started')
        call('restart', '--time', '3', query)
        # TaskManager restart exercises shared checkpoint recovery; JM remains.
        record('taskmanager_restart_started')
        call('restart', '--time', '10', tm)
        stability_started = time.monotonic()
        stability_deadline = stability_started + args.recovery_observation_seconds
        stable_since = None
        observations = []
        while time.monotonic() < stability_deadline:
            after_jobs = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/overview'))
            fully_running = jobs_fully_running(after_jobs)
            observation = {'time_unix_ns': time.time_ns(), 'jobs': after_jobs,
                'cluster': json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/overview')),
                'host_loadavg': list(os.getloadavg())}
            if not fully_running:
                observation['exceptions'] = {job['name']: json.loads(call('exec', jm, 'curl', '-sf',
                    'http://localhost:8081/jobs/' + job['jid'] + '/exceptions')) for job in after_jobs['jobs']}
            observations.append(observation)
            with (output / 'restart-observations.jsonl').open('a') as handle:
                handle.write(json.dumps(observation) + '\n')
            if fully_running:
                stable_since = stable_since or time.monotonic()
            else:
                stable_since = None
            time.sleep(5)
        summary['recovery_stability'] = {'fully_running_for_20_seconds': stable_since is not None and time.monotonic() - stable_since >= 20,
            'fully_running_for_final_120_seconds': stable_since is not None and time.monotonic() - stable_since >= 120,
            'final_contiguous_running_seconds': 0 if stable_since is None else time.monotonic() - stable_since,
            'observation_seconds': time.monotonic() - stability_started, 'observations': observations}
        for role, name in [('jobmanager', jm), ('taskmanager', tm)]:
            (output / (role + '-restart.log')).write_text(call('logs', '--tail', '3000', name))
            (output / (role + '-container.json')).write_text(call('inspect', name))
        exceptions = {}
        for job in after_jobs['jobs']:
            data = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/exceptions'))
            (output / ('post-restart-exceptions-' + job['jid'] + '.json')).write_text(json.dumps(data, indent=2) + '\n')
            text = json.dumps(data)
            exceptions[job['name']] = {'response_sha256': hashlib.sha256(text.encode()).hexdigest(),
                'exception_classes': sorted(set(re.findall(r'[A-Za-z_][\w.$]*(?:Exception|Error)', text))),
                'safe_root_cause_lines': [line.strip()[:500] for line in (data.get('root-exception') or '').splitlines()
                    if re.search(r'ClassNotFoundException|NoClassDefFoundError|FileNotFoundException|IllegalAccessError', line)]}
        (output / 'post-restart-exception-metadata.json').write_text(json.dumps(exceptions, indent=2) + '\n')

        restored_counts = {}
        for job in after_jobs['jobs']:
            data = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/checkpoints'))
            restored_counts[job['name']] = data.get('counts', {})
            (output / ('post-restart-checkpoints-' + job['jid'] + '.json')).write_text(json.dumps(data, indent=2) + '\n')
        summary['restart'] = {'broker_ready_seconds': restart_wall, 'before_highwatermarks': before,
                   'after_highwatermarks': {topic: highwater(topic) for topic in TOPICS},
                   'raw_records_retained': raw_before == raw_after, 'database_ids_retained': all_ids <= after_database,
                   'after_jobs': after_jobs, 'post_restart_checkpoint_counts': restored_counts,
                   'scope': 'same broker/FlareDB volumes, query restart, TaskManager checkpoint recovery; successful WS phase ends before deliberate Query restart; no power-loss proof'}
        current_phase[0] = 'post_restart_input'
        began = time.monotonic()
        resumed = start('resumed', images['event-producer'], [*base, '--seed=43', '--target-daily-events=3200000'])
        record('post_restart_producer_running', duration_seconds=args.normal_seconds)
        time.sleep(args.normal_seconds)
        stop_owned(resumed)
        resumed_wall = time.monotonic() - began
        (output / 'resumed-producer.log').write_text(call('logs', resumed))
        resumed_raw, _ = snapshot('raw-events')
        resumed_ids = {item['event_id'] for _, item, _ in resumed_raw} - all_ids
        observe_phase('post_restart', resumed_ids, resumed_wall)
        resumed_unified, _ = snapshot('unified-events')
        resumed_identities = {(item['tenant_id'], item['canonical_id'])
            for _, item, _ in resumed_unified if item['event_id'] in resumed_ids}
        new_profile_identities = resumed_identities - {(item['tenant_id'], item['canonical_id']) for _, item, _ in profiles}
        profile_deadline = time.monotonic() + 90
        while True:
            resumed_profiles, _ = snapshot('profile-updates')
            profile_identities = {(item['tenant_id'], item['canonical_id']) for _, item, _ in resumed_profiles}
            database_profile_identities = {tuple(row) for row in sql('SELECT tenant_id, canonical_id FROM profiles LIMIT 1000000')}
            if resumed_identities <= profile_identities and resumed_identities <= database_profile_identities:
                break
            if time.monotonic() >= profile_deadline:
                break
            time.sleep(3)
        summary['post_restart_business'] = {'new_raw_ids': len(resumed_ids),
            'previous_raw_ids_retained': all_ids <= {item['event_id'] for _, item, _ in resumed_raw},
            'previous_database_ids_retained': all_ids <= db_ids(),
            'expected_profile_identities': len(resumed_identities),
            'profile_identities_absent_before_restart': len(new_profile_identities),
            'profile_identities_present': resumed_identities <= profile_identities,
            'database_profile_identities_present': resumed_identities <= database_profile_identities,
            'scope': ('fresh unchanged producer through raw/unified/FlareDB events and profiles; no session closure claim' if args.recovery_only else 'fresh unchanged producer through raw/unified/FlareDB events, profiles and genuine processing-time session closure; pre-restart sessions already closed, so no open-session timer replay claim')}
        if not args.recovery_only:
            current_phase[0] = 'post_restart_processing_time_session_idle'
            idle_started = time.monotonic()
            record('post_restart_session_idle_started', seconds=args.session_wait_seconds,
                   no_app_producers_running=True, observed_timer='processing time, 1800000 ms')
            idle_deadline = idle_started + args.session_wait_seconds
            checkpoint_samples = []
            while time.monotonic() < idle_deadline:
                time.sleep(min(30, idle_deadline - time.monotonic()))
                overview = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/overview'))
                checkpoint_sample = {}
                for job in overview['jobs']:
                    data = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/checkpoints'))
                    checkpoint_sample[job['name']] = data
                checkpoint_samples.append(checkpoint_sample)
                record('post_restart_session_idle_progress', elapsed_seconds=round(time.monotonic() - idle_started, 1),
                       jobs=overview, checkpoints=checkpoint_sample,
                       session_highwatermarks=highwater('session-events'))
                if not jobs_fully_running(overview):
                    for job in overview['jobs']:
                        data = call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/exceptions?maxExceptions=100')
                        (output / ('post-restart-idle-failure-exceptions-' + job['jid'] + '.json')).write_text(data)
                    raise RuntimeError('Flink job/task left RUNNING during post-restart genuine timer wait')
            resumed_sessions, _ = snapshot('session-events')
            session_result = session_lineage(resumed_raw, resumed_unified, resumed_sessions,
                sql('SELECT tenant_id, session_id, canonical_id, event_count FROM sessions LIMIT 1000000'), resumed_ids)
            session_result['idle_wall_seconds'] = time.monotonic() - idle_started
            session_result['checkpoint_observation_samples'] = len(checkpoint_samples)
            session_result['all_jobs_restored_and_checkpointed_during_wait'] = bool(checkpoint_samples) and all(
                checkpoint_samples[-1][name].get('counts', {}).get('restored', 0) > 0 and
                checkpoint_samples[-1][name].get('counts', {}).get('completed', 0) >
                checkpoint_samples[0][name].get('counts', {}).get('completed', 0)
                for name in ['Identity Resolution', 'Profile Updater', 'Sessionization'])
            summary['post_restart_business']['sessions'] = session_result
            summary['checks']['fresh_post_restart_sessions'] = session_result['passed']
            summary['checks']['post_restart_continuing_checkpoints'] = session_result['all_jobs_restored_and_checkpointed_during_wait']
        stop_monitor.set()
        ws_events = [json.loads(line) for line in (output / 'subscriptions.jsonl').read_text().splitlines() if line.startswith('{')]
        ws_counts = next((x for x in reversed(ws_events) if x.get('event') == 'subscription_stop'), {})
        summary['websocket'] = ws_counts
        checks = summary['checks']
        checks['fresh_post_restart_business'] = bool(resumed_ids and new_profile_identities) and all(summary['post_restart_business'][key] for key in ['previous_raw_ids_retained', 'previous_database_ids_retained', 'profile_identities_present', 'database_profile_identities_present'])
        checks['nonempty_backfill_and_normal'] = bool(backfill_ids and normal_ids)
        checks['backfill_report_matches_independent_raw_count'] = summary['backfill_reported_count'] == len(backfill_ids)
        checks['all_raw_ids_in_unified_and_database'] = all(x['raw_unique_ids'] == x['verified_unified_ids'] == x['verified_database_ids'] for x in summary['phases'].values())
        checks['raw_keys_timestamps_tenants'] = all(x['raw_keys_match_tenant'] and x['same_event_time_and_tenant'] for x in summary['phases'].values())
        checks['profile_keys'] = bool(profiles) and summary['business_outputs']['profile_keys_match_canonical_id']
        checks['sessions_closed_and_counted'] = bool(actual_sessions) and summary['business_outputs']['session_event_counts_match_raw'] and all(x['raw_unique_sessions'] == x['closed_unique_sessions'] for x in summary['business_outputs']['per_phase_sessions'].values())
        checks['graphql_business_event_count'] = not summary['graphql_business_query'].get('errors') and sum(x['totalEvents'] for x in summary['graphql_business_query'].get('data', {}).get('tenants', [])) == len(all_ids)
        checks['database_sessions_profiles_lineage'] = summary['business_outputs']['database_sessions'] > 0 and summary['business_outputs']['database_profiles'] > 0 and summary['business_outputs']['database_session_ids_match'] and summary['business_outputs']['database_profile_identities_match']
        checks['websocket_events_and_profiles'] = ws_counts.get('events_data_messages', 0) > 0 and ws_counts.get('profiles_data_messages', 0) > 0 and ws_counts.get('graphql_errors', 0) == 0 and ws_counts.get('connection_errors', 0) == 0
        checks['restart_records_and_jobs'] = summary['restart']['raw_records_retained'] and summary['restart']['database_ids_retained'] and len(after_jobs['jobs']) == 3 and all(x['state'] == 'RUNNING' for x in after_jobs['jobs']) and len(restored_counts) == 3 and all(x.get('restored', 0) > 0 for x in restored_counts.values()) and summary['recovery_stability']['fully_running_for_final_120_seconds']
        final_jobs = json.loads(call('exec', jm, 'curl', '-sf', 'http://localhost:8081/jobs/overview'))
        summary['restart']['final_job_observation'] = {'time_unix_ns': time.time_ns(), 'jobs': final_jobs}
        checks['sustained_recovery_through_final_observation'] = jobs_fully_running(final_jobs)
        if args.recovery_only:
            diagnostic_names = ['nonempty_backfill_and_normal', 'backfill_report_matches_independent_raw_count',
                'all_raw_ids_in_unified_and_database', 'raw_keys_timestamps_tenants', 'profile_keys', 'fresh_post_restart_business',
                'graphql_business_event_count', 'websocket_events_and_profiles', 'restart_records_and_jobs', 'sustained_recovery_through_final_observation']
            summary['diagnostic_checks'] = {name: checks[name] for name in diagnostic_names}
            summary['status'] = 'diagnostic_passed' if all(summary['diagnostic_checks'].values()) else 'diagnostic_failed'
        else:
            summary['status'] = 'passed' if all(checks.values()) else 'failed_checks'
        record('pipeline_complete', checks=checks)
    except BaseException as exc:
        summary['status'] = 'error'
        summary['error'] = {'class': type(exc).__name__, 'message': str(exc)}
        record('pipeline_error', error_class=type(exc).__name__, message=str(exc))
        raise
    finally:
        cleaning_up = True
        stop_monitor.set()
        if monitor.is_alive():
            monitor.join(timeout=20)
        diagnostic_errors = []
        for role, name in [('jobmanager', locals().get('jm')), ('taskmanager', locals().get('tm'))]:
            if name not in containers:
                continue
            try:
                (output / (role + '-final.log')).write_text(call('logs', '--tail', '3000', name, timeout=15))
                if role == 'jobmanager':
                    final = json.loads(call('exec', name, 'curl', '-sf', 'http://localhost:8081/jobs/overview', timeout=15))
                    for job in final['jobs']:
                        response = call('exec', name, 'curl', '-sf', 'http://localhost:8081/jobs/' + job['jid'] + '/exceptions', timeout=15)
                        (output / ('final-exceptions-' + job['jid'] + '.json')).write_text(response)
            except Exception as exc:
                diagnostic_errors.append({'role': role, 'error_class': type(exc).__name__})
        summary['diagnostic_capture_errors'] = diagnostic_errors
        if diagnostic_errors and summary['status'] in {'passed', 'diagnostic_passed'}:
            summary['status'] = 'evidence_incomplete'
        cleanup_errors = []
        for process, handle in subscribers:
            try:
                process.terminate(); process.wait(timeout=10)
            except Exception:
                process.kill(); process.wait(timeout=5)
            handle.close()
        try:
            owned = call('ps', '-a', '--filter', 'label=' + label, '--format', '{{.Names}}').splitlines()
            for name in reversed(owned):
                try:
                    call('rm', '-f', name, timeout=45)
                except Exception as exc:
                    cleanup_errors.append(str(exc))
            owned_volumes = call('volume', 'ls', '--filter', 'label=' + label, '--format', '{{.Name}}').splitlines()
            for name in owned_volumes:
                try:
                    call('volume', 'rm', name)
                except Exception as exc:
                    cleanup_errors.append(str(exc))
            for item in json.loads(call('network', 'ls', '--filter', 'label=' + label, '--format', 'json')):
                call('network', 'rm', item.get('name', item.get('Name')))
        except Exception as exc:
            cleanup_errors.append(str(exc))
        summary['cleanup_errors'] = cleanup_errors
        try:
            summary['resource_rollup'] = resource_rollup(output / 'resources.jsonl')
        except Exception as exc:
            summary['resource_rollup_error'] = type(exc).__name__
        (output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
        record('cleanup_complete', errors=cleanup_errors)
        journal.close(); resources.close()
        print('Evidence: ' + str(output), flush=True)
    return 0 if summary['status'] in {'passed', 'diagnostic_passed'} and not summary['cleanup_errors'] else 1

if __name__ == '__main__':
    sys.exit(main())
