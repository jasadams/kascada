#!/usr/bin/env python3
"""Bounded unchanged-artifact inventory; each child is awaited before the next."""
import hashlib
import json
import os
import re
from pathlib import Path
import signal
import subprocess
import sys
import time

artifact, expected, driver, destination = sys.argv[1:]
assert hashlib.sha256(Path(artifact).read_bytes()).hexdigest() == expected
assert driver in ('native', 'polling')
root = Path(__file__).resolve().parent
selection = json.loads((root / 'idle-repair-selection-09.json').read_text())
out = Path(destination)
out.mkdir(parents=True, exist_ok=False)
listing = subprocess.run([artifact, "--list"], capture_output=True, text=True, check=True)
(out / "artifact-test-list.log").write_text(listing.stdout)
names = [line.removesuffix(": test") for line in listing.stdout.splitlines() if line.endswith(": test")]
for case in selection["cases"]:
    assert names.count(case["test"]) == 1, case["test"]
rows = []
for index, case in enumerate(selection['cases']):
    command = [artifact, '--exact', case['test'], '--nocapture', '--test-threads=1']
    start = time.monotonic()
    log = out / f'{index:02}.log'
    env = dict(os.environ, KASCADA_TEST_DRIVER=driver, KASCADA_ROLL_EVIDENCE_DIR=str((out / f"{index:02}-roll").resolve()), KASCADA_KAS64_WIRE_EVIDENCE=str((out / f"{index:02}-wire").resolve()))
    with log.open('wb') as stream:
        child = subprocess.Popen(command, env=env, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        timeout = False
        try:
            status = child.wait(timeout=case['external_bound_seconds'])
        except subprocess.TimeoutExpired:
            timeout = True
            os.killpg(child.pid, signal.SIGTERM)
            try:
                status = child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                status = child.wait()
    text = log.read_text(errors="replace")
    single_test_pass = bool(re.search(r"running 1 test\b", text) and re.search(r"test result: ok\. 1 passed; 0 failed; 0 ignored;", text))
    row = dict(case, matched_artifact_tests=names.count(case["test"]), single_test_pass=single_test_pass, command=command, driver=driver, exit=status, timeout=timeout,
               elapsed_seconds=round(time.monotonic()-start, 3), log=log.name,
               log_sha256=hashlib.sha256(log.read_bytes()).hexdigest())
    rows.append(row)
    (out / 'outcomes.json').write_text(json.dumps(rows, indent=2)+'\n')
    print(json.dumps(row), flush=True)
assert len(rows) == selection['case_count']
sys.exit(int(any(row['exit'] != 0 or row['timeout'] or not row['single_test_pass'] for row in rows)))
