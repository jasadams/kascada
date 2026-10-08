#!/usr/bin/env python3
"""Three sequential stock/durable pairs; preserve every process outcome."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[4]
OUT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--client', type=Path, required=True)
args = parser.parse_args()
client = args.client.resolve()
client_hash = hashlib.sha256(client.read_bytes()).hexdigest()
results = []
for pair in range(1, 4):
    for profile in ['stock', 'durable']:
        name = f'pair-{pair}-{profile}'
        output = OUT / name
        command = [sys.executable, str(ROOT / 'tools/benchmark/run_baseline.py'),
                   '--profile', profile, '--repeat', '1', '--client', str(client),
                   '--output', str(output)]
        row = {'pair': pair, 'profile': profile, 'command': command,
               'client_sha256': client_hash, 'start_unix_ns': time.time_ns(),
               'host_loadavg_before': list(os.getloadavg())}
        print('Starting ' + name, flush=True)
        with (OUT / (name + '-process.log')).open('x') as handle:
            process = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT)
        row.update(exit_code=process.returncode, end_unix_ns=time.time_ns(),
                   host_loadavg_after=list(os.getloadavg()))
        results.append(row)
        (OUT / 'process-outcomes.json').write_text(json.dumps(results, indent=2) + '\n')
        print(name + ' exit ' + str(process.returncode), flush=True)
sys.exit(0 if all(row['exit_code'] == 0 for row in results) else 1)
