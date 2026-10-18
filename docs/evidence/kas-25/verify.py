#!/usr/bin/env python3
"""Read-only reconciliation of inherited KAS-25 evidence; never executes Rust."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tarfile

ROOT = Path(__file__).resolve().parents[3]
CHILD = ROOT / 'docs/evidence/kas-63'
BASE = '3663d03733069b38c58cd1e58b06ba50df84f605'
HEAD = '40da64b1427d66186ccffe64b86c8b3003a59c29'

def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT, text=True).strip()

def digest(data):
    return hashlib.sha256(data).hexdigest()

def file_hash(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1048576), b''):
            h.update(block)
    return h.hexdigest()

assert git('rev-parse', BASE + '^{tree}') == git('rev-parse', HEAD + '^{tree}')
allowed = {'docs/planning.md', 'docs/evidence/kas-25/README.md',
           'docs/evidence/kas-25/verify.py', 'docs/evidence/kas-25/audit.json'}
changed = git('diff', '--name-only', BASE).splitlines()
untracked = git('ls-files', '--others', '--exclude-standard').splitlines()
assert set(changed + untracked) <= allowed, (changed, untracked)
provenance = json.loads((CHILD / 'ci-repair-provenance.json').read_text())
rows = provenance['files']
assert len(rows) == 589
for row in rows:
    assert file_hash(ROOT / row['path']) == row['sha256'], row['path']
manifest_hash = digest(json.dumps(rows, sort_keys=True, separators=(',', ':')).encode())
assert manifest_hash == provenance['source_runtime_sha256']
vendor = set(git('ls-files', 'vendor').splitlines())
assert len(vendor) == 145 and vendor <= {r['path'] for r in rows}
artifact = Path('/home/jason/.cache/kascada-kas63-target-20261018/debug/deps/kascada-07c43374dd3a3027')
artifact_hash = file_hash(artifact)
assert artifact_hash == '3484585c4af0b1da06ad9532bb81048162de24e574a44cf80819abf3f0eaeded'

# Named tests tie each criterion to passing execution, rather than child prose.
cases = {
 'atomic': 'coordinator_canonical_later_entry_refusal_is_atomic_and_fence_receipt_is_exact',
 'lost_interest': 'coordinator_canonical_delayed_sync_lost_interest_pending_versions_and_committed_queries',
 'identity': 'coordinator_canonical_source_operation_and_frame_substitution_refuse_after_actual_sync',
 'reorder': 'coordinator_canonical_reordered_and_duplicate_actual_completions_never_publish_wrong_prefix',
 'snapshot_model': 'coordinator_complete_snapshot_capture_and_restore_match_independent_native_model',
 'restart_history': 'coordinator_snapshot_later_commands_repeated_roll_and_real_reopen_match_model',
 'crash_exclusion': 'coordinator_recovery_qualified_final_exclusion_reclaims_present_old_source_and_checkpoint',
 'held_read': 'internal_snapshot_excluded_source_held_read_keeps_paid_custody_and_exact_captured_view',
 'bounded_groups': 'coordinator_canonical_maximum_group_shared_prefix_and_single_key_work',
 'bounded_offsets': 'coordinator_canonical_largest_admitted_offset_state_and_single_key_work',
 'omitted_snapshot': 'coordinator_recovery_refuses_checkpoint_anchor_without_snapshot',
}
matrices = {}
for driver in ('native', 'polling'):
    log = (CHILD / f'ci-repair-{driver}-default-parallel.log').read_text()
    summaries = re.findall(r'test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored;', log)
    totals = [sum(int(s[i]) for s in summaries) for i in range(3)]
    outcome = json.loads((CHILD / f'ci-repair-{driver}-outcome.json').read_text())
    assert len(summaries) == 29 and totals == [792, 0, 4]
    assert outcome['exit'] == 0 and outcome['targets'] == 29
    assert [outcome[k] for k in ('passed', 'failed', 'ignored')] == totals
    for name in cases.values():
        assert re.search(r'test [^\n]*::' + name + r' \.\.\. ok', log), name
    matrices[driver] = outcome

archives = []
for name in ('original-log-bytes-manifest.json', 'ci-repair-rawlogs-manifest.json'):
    manifest = json.loads((CHILD / name).read_text())
    archive = CHILD / manifest['archive']
    assert file_hash(archive) == manifest['archive_sha256']
    presentations = {r['path']: r for r in manifest.get('normalized', manifest.get('presentations', []))}
    with tarfile.open(archive, 'r:gz') as tar:
        assert set(tar.getnames()) == {r['path'] for r in manifest['files']}
        for row in manifest['files']:
            raw = tar.extractfile(row['path']).read()
            assert len(raw) == row['bytes'] and digest(raw) == row['sha256']
            lines = [line.rstrip(b' \t\r') for line in raw.split(b'\n')]
            while lines and not lines[-1]:
                lines.pop()
            display = b'\n'.join(lines) + (b'\n' if lines else b'')
            assert display == (CHILD / row['path']).read_bytes(), row['path']
            assert digest(display) == presentations[row['path']]['sha256']
    archives.append({'archive': manifest['archive'], 'sha256': manifest['archive_sha256'],
                     'raw_and_presentation_files_verified': len(manifest['files'])})

# Source assertions remain manually assessed; this inventory pins exact source
# locations and shows that the decisive test bodies have not changed.
source_files = ['src/storage/append/coordinator_tests.rs',
                'src/storage/append/coordinator_recovery_tests.rs',
                'src/storage/append/coordinator_snapshot_tests.rs',
                'src/storage/recovery/tests.rs']
locations = {}
for name in cases.values():
    found = []
    for path in source_files:
        for line, text in enumerate((ROOT / path).read_text().splitlines(), 1):
            if 'fn ' + name + '(' in text:
                found.append(f'{path}:{line}')
    assert len(found) == 1, (name, found)
    locations[name] = found[0]
missing = []
for path in ('docs/evidence/kas-25/README.md', 'docs/planning.md'):
    for link in re.findall(r'\]\(([^)]+)\)', (ROOT / path).read_text()):
        if '://' in link or link.startswith('#'):
            continue
        target = link.split('#')[0]
        if target and not (ROOT / path).parent.joinpath(target).exists():
            missing.append([path, link])
assert not missing, missing
ci = json.loads(subprocess.check_output(
    ['gh', 'run', 'view', '39088743691', '--repo', 'jasadams/kascada',
     '--json', 'headSha,status,conclusion,jobs'], text=True))
assert ci['headSha'] == HEAD and ci['status'] == 'completed'
assert ci['conclusion'] == 'success' and len(ci['jobs']) == 2
assert all(j['conclusion'] == 'success' for j in ci['jobs'])
ci_summary = {'run': 39088743691, 'head': ci['headSha'], 'conclusion': ci['conclusion'],
              'jobs': {j['name']: j['conclusion'] for j in ci['jobs']}}
print(json.dumps({'base': BASE, 'qualified_child_head': HEAD,
 'equal_tree': git('rev-parse', BASE + '^{tree}'),
 'tracked_runtime_fixture_binding': 'whole child/base tree equality; only owned documentation changes allowed',
 'source_paths_verified': len(rows), 'vendor_paths_verified': len(vendor),
 'source_runtime_sha256': manifest_hash, 'artifact_sha256_hash_only': artifact_hash,
 'artifact_not_executed': True, 'matrices': matrices, 'decisive_source_locations': locations,
 'archives': archives, 'ci': ci_summary, 'missing_links': missing, 'new_runtime_checks': 0}, indent=2))
