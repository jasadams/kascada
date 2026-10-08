#!/usr/bin/env python3
"""Sample an owned benchmark container's cgroup/process/network counters."""
import argparse
import json
import math
from pathlib import Path
import signal
import subprocess
import time


def sample(name):
    info = json.loads(subprocess.check_output(['podman', 'inspect', name], timeout=5))[0]
    pid = info['State']['Pid']
    output = dict(time_unix_ns=time.time_ns(), monotonic_ns=time.monotonic_ns(),
                  status=info['State']['Status'], pid=pid, started_at=info['State'].get('StartedAt'), oom_killed=info['State'].get('OOMKilled'), host_load=Path('/proc/loadavg').read_text().split()[:3])
    if not pid:
        return output
    path = Path('/sys/fs/cgroup') / Path(f'/proc/{pid}/cgroup').read_text().strip().split(':', 2)[2].lstrip('/')
    output['cgroup_path'] = str(path)
    for filename in ['cpu.stat', 'memory.events', 'memory.stat']:
        try:
            output[filename] = {k:int(v) for k,v in (line.split() for line in (path/filename).read_text().splitlines())}
        except OSError as exc:
            output[filename + '_unavailable'] = type(exc).__name__
    for filename in ['memory.current', 'memory.peak', 'memory.max', 'cpu.max', 'io.stat']:
        try:
            output[filename] = (path/filename).read_text().strip()
        except OSError as exc:
            output[filename + '_unavailable'] = type(exc).__name__
    try:
        output['process_status'] = {line.split(':')[0]:line.split(':',1)[1].strip()
                    for line in Path(f'/proc/{pid}/status').read_text().splitlines()
                    if line.startswith(('VmRSS:', 'VmSize:', 'Threads:'))}
        output['net_bytes'] = {'rx':0, 'tx':0}
        output['net_interfaces'] = {}
        for line in Path(f'/proc/{pid}/net/dev').read_text().splitlines()[2:]:
            interface, values = line.split(':',1)
            fields = values.split()
            counters = {'rx':int(fields[0]), 'tx':int(fields[8])}
            output['net_interfaces'][interface.strip()] = counters
            output['net_bytes']['rx'] += counters['rx']
            output['net_bytes']['tx'] += counters['tx']
    except OSError as exc:
        output['process_or_network_unavailable'] = type(exc).__name__
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--container', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--seconds', type=float, default=30)
    parser.add_argument('--interval', type=float, default=1)
    args = parser.parse_args()
    if not args.container.startswith('kascada-kas2-') or not math.isfinite(args.seconds) or not math.isfinite(args.interval) or not 0 < args.seconds <= 3600 or not .25 <= args.interval <= 60:
        parser.error('requires a kascada-kas2 container and positive bounded sampling parameters')
    stopped = False
    def stop(signum, frame):
        nonlocal stopped
        stopped = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    end = time.monotonic() + args.seconds
    with args.output.open('w', buffering=1) as out:
        while not stopped and time.monotonic() < end:
            out.write(json.dumps(sample(args.container)) + '\n')
            time.sleep(min(args.interval, max(0, end-time.monotonic())))


if __name__ == '__main__':
    main()
