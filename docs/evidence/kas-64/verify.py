#!/usr/bin/env python3
"""Read-only final KAS-64 evidence/provenance audit; no Cargo or broker mutation."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def sha(data):
    return hashlib.sha256(data).hexdigest()


def load(name):
    return json.loads((HERE/name).read_text())


def normalize(data):
    body = b'\n'.join(line.rstrip(b' \t\r') for line in data.split(b'\n')).rstrip(b'\n')
    return body+b'\n' if body and data.endswith(b'\n') else body


def main():
    proof = load('idle-repair-provenance-09.json')
    manifest = load(proof['source_manifest'])
    assert sha((HERE/proof['source_manifest']).read_bytes()) == proof['source_manifest_sha256']
    entries = {entry['path']:entry['sha256'] for entry in manifest['entries']}
    for path, digest in entries.items():
        assert sha((ROOT/path).read_bytes()) == digest, path
    current = subprocess.check_output(['git','ls-files','--cached','--others','--exclude-standard','-z'],cwd=ROOT).decode().split('\0')
    expected = {p for p in current if p and not p.startswith('docs/') and (ROOT/p).is_file()}
    expected |= {'docs/evidence/kas-64/run-focused.py','docs/evidence/kas-64/focused-selection.json', 'docs/evidence/kas-64/run-idle-repair.py','docs/evidence/kas-64/idle-repair-selection-09.json'}
    assert set(entries) == expected, (set(entries)^expected)
    assert len([p for p in entries if p.startswith('vendor/')]) == 145
    assert not subprocess.check_output(['git','diff','HEAD','--','vendor/'],cwd=ROOT)
    assert sha(Path(proof['artifact']).read_bytes()) == proof['artifact_sha256']
    assert len(proof['java_pins']) == 3
    for jar in proof['java_pins']:
        assert sha(Path(jar['path']).read_bytes()) == jar['sha256'], jar['path']
    assert all(row['exit'] == 0 for row in proof['checks'])
    focused = {}
    for driver in ('native','polling'):
        rows = load(f'idle-repair-focused-{driver}-09/outcomes.json')
        assert len(rows) == 63
        assert all(row['exit']==0 and not row['timeout'] and row['single_test_pass'] and row['matched_artifact_tests']==1 for row in rows)
        focused[driver] = len(rows)
    matrices = {}
    for driver in ('native','polling'):
        outcome = load(f'idle-repair-matrix-{driver}-09-outcome.json')
        assert outcome['exit'] == 0 and '--no-fail-fast' in outcome['command']
        assert outcome['artifact_sha256'] == proof['artifact_sha256']
        assert '--test-threads' not in outcome['command']
        text = (HERE/outcome['log']).read_text()
        summaries = re.findall(r'test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored;', text)
        assert len(summaries) == 29
        assert all(status=='ok' and int(failed)==0 for status,passed,failed,ignored in summaries)
        result = dict(targets=len(summaries),passed=sum(int(s[1]) for s in summaries),failed=sum(int(s[2]) for s in summaries),ignored=sum(int(s[3]) for s in summaries))
        assert result['ignored'] == 4
        assert result == outcome['counts']
        matrices[driver] = result
    archive = load('idle-repair-raw-log-archive-09.json')
    assert sha((HERE/archive['archive']).read_bytes()) == archive['archive_sha256']
    raw_pins = {row['path']:row['raw_sha256'] for row in archive['logs']}
    for check in proof['checks']:
        assert raw_pins[check['log']] == check['raw_log_sha256']
    for cycle in ('09',):
        for driver in ('native','polling'):
            folder = f'idle-repair-focused-{driver}-{cycle}'
            for row in load(folder+'/outcomes.json'):
                assert raw_pins[folder+'/'+row['log']] == row['log_sha256'], 'original journal raw pin'
    with tarfile.open(HERE/archive['archive'],'r:gz') as raw:
        for row in archive['logs']:
            data = raw.extractfile(row['path']).read()
            assert sha(data) == row['raw_sha256']
            presented = (HERE/row['path']).read_bytes()
            assert presented == normalize(data)
            assert sha(presented) == row['presentation_sha256']
    for red in load('idle-red-outcomes-08.json'):
        assert red['actual_exit'] == 101 and red['passed'] == 0 and red['failed'] == 1
        assert red['signal'] is None and not red['external_timeout']
        assert raw_pins[red['raw_log']] == red['raw_log_sha256']
    historical = load('raw-log-archive.json')
    assert sha((HERE/historical['archive']).read_bytes()) == historical['archive_sha256']
    with tarfile.open(HERE/historical['archive'],'r:gz') as raw:
        for row in historical['logs']:
            data = raw.extractfile(row['path']).read()
            assert sha(data) == row['raw_sha256']
            assert (HERE/row['path']).read_bytes() == normalize(data)
    sys.path.insert(0,str(ROOT/'tools/consume'))
    from assigned_offsets_wire_oracle import ledger
    wire = {}
    for driver in ('native','polling'):
        paths = [HERE/f'idle-repair-focused-{driver}-09/02-wire'/boot for boot in ('boot10','boot12')]
        values, commands, authorities = ledger(paths)
        assert [a['incarnation'] for a in authorities] == [2,3]
        wire[driver] = dict(successful_vectors=len(commands),final_offsets=len(values),incarnations=[a['incarnation'] for a in authorities])
    missing = []
    for source in [HERE/'README.md',ROOT/'docs/design/kas-64-assigned-offsets.md',ROOT/'docs/planning.md']:
        for link in re.findall(r'\]\(([^)]+)\)', source.read_text()):
            if '://' in link or link.startswith('#'):
                continue
            target = link.split('#')[0]
            if target and not (source.parent/target).exists():
                missing.append([str(source.relative_to(ROOT)),link])
    assert not missing, missing
    subprocess.run(['git','diff','--cached','--check'],cwd=ROOT,check=True)
    return dict(source_files=len(entries),vendor_files=145,java_pins_checked=len(proof['java_pins']),artifact_sha256=proof['artifact_sha256'],focused=focused,matrices=matrices,raw_logs=len(archive['logs']),historical_raw_logs=len(historical['logs']),wire=wire,missing_links=missing)


if __name__ == '__main__':
    print(json.dumps(main(),indent=2,sort_keys=True))
